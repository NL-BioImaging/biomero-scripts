"""Every first-use annotation save survives the namespace race.

The first annotation with a new namespace makes the OMERO database insert the
namespace row through a check-then-insert trigger. Two writers saving their
first annotation at once can both insert, and the second fails on the unique
``namespace_name`` constraint. The scripts wrap those saves in
``retry_namespace_race``, which retries once. OMERO downloads scripts
independently, so each script carries its own identical copy.

Merge order: the cases need the production fix (the helper in the four
scripts; the Image Transfer cases also need it in
``_SLURM_Image_Transfer.py``). Until that is on master they skip, so this
suite stays green against current master.
"""
import ast
import os
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Dict, List, Optional, Tuple

import pytest

import biomero.constants as biomero_constants

from script_output_names import OUTPUT_NAMES, module_constant
import test_canonical_zarr_transfer as canonical
from test_canonical_zarr_transfer import pixel_identity  # noqa: F401 (fixture)


SOURCE_ROOT = Path(os.environ.get(
    "BIOMERO_SCRIPTS_ROOT", Path(__file__).parents[1]
))
HELPER = "retry_namespace_race"
SCRIPTS = {
    "Remote_Conversion": SOURCE_ROOT / "_data" / "SLURM_Remote_Conversion.py",
    "Run_Workflow": SOURCE_ROOT / "__workflows" / "SLURM_Run_Workflow.py",
    "Get_Results": SOURCE_ROOT / "_data" / "SLURM_Get_Results.py",
    "Import_Results": SOURCE_ROOT / "_data" / "SLURM_Import_Results.py",
}
# The Image Transfer script: its canonical registration writes are wrapped
# too. Kept apart from SCRIPTS so the four-script gate below stays as it was.
TRANSFER = SOURCE_ROOT / "_data" / "_SLURM_Image_Transfer.py"

CONSTRAINT_ERROR = (
    "ValidationException: could not execute statement; constraint "
    "[namespace_name]"
)


def _functions(path):
    tree = ast.parse(path.read_text(encoding="utf-8"))
    return tree, {node.name: node for node in tree.body
                  if isinstance(node, ast.FunctionDef)}


def _has_helper():
    return all(f"def {HELPER}" in path.read_text(encoding="utf-8")
               for path in SCRIPTS.values())


def _transfer_has_helper():
    return f"def {HELPER}" in TRANSFER.read_text(encoding="utf-8")


transfer_fix = pytest.mark.skipif(
    not _transfer_has_helper(),
    reason="needs the namespace-race fix in _SLURM_Image_Transfer.py")

pytestmark = pytest.mark.skipif(
    not _has_helper(),
    reason="needs the namespace-race fix in the four scripts")


class ServerError(Exception):
    def __init__(self, message, stack=""):
        super().__init__(message)
        self.serverStackTrace = stack


class Logger:
    def __init__(self):
        self.warnings = []

    def info(self, *_args, **_kwargs):
        pass

    debug = info

    def warning(self, message, *args, **_kwargs):
        self.warnings.append(message % args if args else message)


def load(script, *names, **extra):
    """Exec the named top-level functions (and the helper) of a script."""
    path = SCRIPTS[script]
    _, functions = _functions(path)
    # The helper is optional here so that the cases fail on behaviour, not on
    # a missing name, against a source without the fix.
    nodes = [functions[name] for name in (HELPER, *names)
             if name in functions]
    logger = Logger()
    namespace = {
        "Any": Any, "Dict": Dict, "List": List, "Optional": Optional,
        "Tuple": Tuple, "logger": logger, "constants": biomero_constants,
        "BlitzGateway": object, "SlurmClient": object,
        "NSCREATED": "openmicroscopy.org/omero/client",
    }
    namespace.update(extra)
    exec(compile(ast.Module(body=nodes, type_ignores=[]), str(path), "exec"),
         namespace)
    return namespace, logger


class Flaky:
    """A save that raises the given errors, then returns ``result``."""

    def __init__(self, errors, result="saved"):
        self.errors = list(errors)
        self.result = result
        self.calls = 0

    def __call__(self, *_args, **_kwargs):
        self.calls += 1
        if self.errors:
            raise self.errors.pop(0)
        return self.result


# The helper itself -----------------------------------------------------

def test_helper_is_textually_identical_in_every_script():
    sources = {}
    for script, path in SCRIPTS.items():
        tree, functions = _functions(path)
        sources[script] = ast.get_source_segment(
            path.read_text(encoding="utf-8"), functions[HELPER])
    if _transfer_has_helper():
        tree, functions = _functions(TRANSFER)
        sources["Image_Transfer"] = ast.get_source_segment(
            TRANSFER.read_text(encoding="utf-8"), functions[HELPER])
    assert len(set(sources.values())) == 1, (
        "keep the helper identical: OMERO downloads scripts independently")
    reference = next(iter(sources.values()))
    assert "Keep this helper identical in every script" in reference
    assert "save: Any) -> Any" in reference


def test_helper_returns_the_save_result_without_retry():
    ns, _ = load("Get_Results")
    save = Flaky([])
    assert ns[HELPER](save) == "saved"
    assert save.calls == 1


def test_helper_retries_once_on_the_constraint_error():
    ns, _ = load("Get_Results")
    save = Flaky([ServerError(CONSTRAINT_ERROR)])
    assert ns[HELPER](save) == "saved"
    assert save.calls == 2


def test_helper_matches_the_server_stack_trace():
    ns, _ = load("Get_Results")
    save = Flaky([ServerError("InternalException", CONSTRAINT_ERROR)])
    assert ns[HELPER](save) == "saved"
    assert save.calls == 2


def test_helper_gives_up_after_one_retry():
    ns, _ = load("Get_Results")
    save = Flaky([ServerError(CONSTRAINT_ERROR)] * 2)
    with pytest.raises(ServerError):
        ns[HELPER](save)
    assert save.calls == 2


def test_helper_does_not_retry_other_errors():
    ns, _ = load("Get_Results")
    save = Flaky([ServerError("disk full")])
    with pytest.raises(ServerError, match="disk full"):
        ns[HELPER](save)
    assert save.calls == 1


# SLURM_Run_Workflow: failed job log ------------------------------------

class Annotation:
    _obj = "annotation-object"

    def getFile(self):
        return SimpleNamespace(getId=lambda: 99)


class ServiceOptions:
    group = -1

    def getOmeroGroup(self):
        return self.group

    def setOmeroGroup(self, group):
        self.group = group


class Connection:
    def __init__(self, errors=()):
        self.SERVICE_OPTS = ServiceOptions()
        self.errors = list(errors)
        self.calls = 0

    def createFileAnnfromLocalFile(self, *_args, **_kwargs):
        self.calls += 1
        if self.errors:
            raise self.errors.pop(0)
        return Annotation()

    def getConfigService(self):
        return SimpleNamespace(getConfigValue=lambda _key: "https://omero.test")


class Client:
    def __init__(self):
        self.outputs = {}

    def setOutput(self, name, value):
        self.outputs[name] = value


def run_job_log(conn):
    path = SCRIPTS["Run_Workflow"]
    ns, logger = load(
        "Run_Workflow", "upload_job_log_to_omero",
        constants=SimpleNamespace(results=OUTPUT_NAMES),
        JOB_LOG_OUTPUT=module_constant(path, "JOB_LOG_OUTPUT"),
        robject=lambda value: value, wrap=lambda value: value,
        unwrap=lambda value: getattr(value, "val", value))
    slurm = SimpleNamespace(
        get_logfile_from_slurm=lambda _job: ("log", "omero-7.log", None))
    message = ns["upload_job_log_to_omero"](
        Client(), conn, slurm, 7, "wf-id", 17)
    return message, logger


def test_job_log_upload_retries_the_namespace_race():
    conn = Connection([ServerError(CONSTRAINT_ERROR)])

    message, _ = run_job_log(conn)

    assert conn.calls == 2
    assert "Uploaded log for SLURM job 7" in message


def test_job_log_failure_gives_a_fixed_note_and_logs_the_detail():
    conn = Connection([ServerError(CONSTRAINT_ERROR)] * 2)

    message, logger = run_job_log(conn)

    assert message == " (failed to upload log for job 7; see the script log)"
    assert any("namespace_name" in warning for warning in logger.warnings)


# SLURM_Get_Results: result log and provenance ---------------------------

def test_get_results_log_upload_retries_the_namespace_race():
    ns, _ = load(
        "Get_Results", "upload_log_to_omero",
        constants=SimpleNamespace(results=OUTPUT_NAMES),
        wrap=lambda value: value)
    conn = Connection([ServerError(CONSTRAINT_ERROR)])
    linked = []
    project = SimpleNamespace(linkAnnotation=linked.append)

    message = ns["upload_log_to_omero"](
        Client(), conn, "", "7", [project], "omero-7.log")

    assert conn.calls == 2
    assert "Attached omero-7.log" in message
    assert len(linked) == 1


def test_get_results_log_upload_still_raises_other_errors():
    ns, _ = load(
        "Get_Results", "upload_log_to_omero",
        constants=SimpleNamespace(results=OUTPUT_NAMES),
        wrap=lambda value: value)
    conn = Connection([ServerError("disk full")])

    with pytest.raises(RuntimeError, match="disk full"):
        ns["upload_log_to_omero"](
            Client(), conn, "", "7", [], "omero-7.log")
    assert conn.calls == 1


# SLURM_Import_Results: file annotation, both branches --------------------

class FileAnnotationI:
    def __init__(self):
        self.file = None

    def setFile(self, value):
        self.file = value

    def setNs(self, _value):
        pass

    def setDescription(self, _value):
        pass


class Updater:
    def __init__(self, errors):
        self.save = Flaky(errors, result="saved-annotation")

    def saveAndReturnObject(self, annotation):
        return self.save(annotation)


def import_namespace(inplace, conn_errors=(), save_errors=()):
    uploads = []
    ns, _ = load(
        "Import_Results", "create_file_annotation_inplace",
        INPLACE_ATTACHMENTS_AVAILABLE=inplace, USE_INPLACE_ATTACHMENTS=inplace,
        os=os, rstring=lambda value: value,
        upload_ln_s=lambda *args: uploads.append(args) or SimpleNamespace(
            _obj="file-object"),
        omero=SimpleNamespace(
            model=SimpleNamespace(FileAnnotationI=FileAnnotationI),
            gateway=SimpleNamespace(
                FileAnnotationWrapper=lambda _conn, fa: ("wrapped", fa))))
    updater = Updater(save_errors)

    class Conn(Connection):
        c = "omero-client"

        def getConfigService(self):
            return SimpleNamespace(getConfigValue=lambda _key: "/OMERO")

        def getUpdateService(self):
            return updater

    return ns["create_file_annotation_inplace"], Conn(conn_errors), updater, \
        uploads


def test_inplace_annotation_retries_only_the_save():
    create, conn, updater, uploads = import_namespace(
        True, save_errors=[ServerError(CONSTRAINT_ERROR)])

    result = create(conn, "/data/a.csv", "text/csv", "ns", "desc")

    assert result == ("wrapped", "saved-annotation")
    assert updater.save.calls == 2
    assert len(uploads) == 1, "the file must be registered only once"


def test_inplace_annotation_does_not_retry_other_errors():
    create, conn, updater, _ = import_namespace(
        True, save_errors=[ServerError("disk full")])

    with pytest.raises(ServerError):
        create(conn, "/data/a.csv", "text/csv", "ns", "desc")
    assert updater.save.calls == 1


def test_fallback_annotation_retries_the_namespace_race():
    create, conn, _, uploads = import_namespace(
        False, conn_errors=[ServerError(CONSTRAINT_ERROR)])

    result = create(conn, "/data/a.csv", "text/csv", "ns", "desc")

    assert isinstance(result, Annotation)
    assert conn.calls == 2
    assert not uploads


# Provenance map annotations, both result routes --------------------------

def provenance(route):
    ns, logger = load(
        f"{route}_Results", "post_provenance_map_annotation",
        ezomero=SimpleNamespace(post_map_annotation=None),
        format_large_field_reference=lambda csv_name, size, digest: (
            f"Large field; full value in {csv_name} "
            f"(utf8_bytes={size}; sha256={digest})"))
    return ns, logger


@pytest.mark.parametrize("route", ["Get", "Import"])
def test_provenance_retries_the_namespace_race(route):
    ns, _ = provenance(route)
    post = Flaky([ServerError(CONSTRAINT_ERROR)], result=19)
    ns["ezomero"].post_map_annotation = post

    result = ns["post_provenance_map_annotation"](
        object(), "Image", 5, {"Workflow_ID": "wf"}, "biomero/workflow")

    assert result == (19, "complete")
    assert post.calls == 2


@pytest.mark.parametrize("route", ["Get", "Import"])
def test_provenance_index_size_error_still_reduces(route):
    ns, _ = provenance(route)
    calls = []

    def post(**kwargs):
        calls.append(dict(kwargs["kv_dict"]))
        if len(calls) == 1:
            raise RuntimeError(
                "index row size 2800 exceeds btree version 4 maximum 2704")
        return 21

    ns["ezomero"].post_map_annotation = post

    result = ns["post_provenance_map_annotation"](
        object(), "Image", 5,
        {"Workflow_ID": "wf", "Param_schema": "x" * 3000}, "biomero/workflow")

    assert result == (21, "reduced")
    assert len(calls) == 2
    assert calls[1]["Param_schema"].startswith("Large field")


@pytest.mark.parametrize("route", ["Get", "Import"])
def test_provenance_other_errors_are_not_retried(route):
    ns, _ = provenance(route)
    post = Flaky([ServerError("disk full")])
    ns["ezomero"].post_map_annotation = post

    result = ns["post_provenance_map_annotation"](
        object(), "Image", 5, {"Workflow_ID": "wf"}, "biomero/workflow")

    assert result == (None, "failed")
    assert post.calls == 1


# _SLURM_Image_Transfer: canonical registration, first use ----------------

def transfer_functions():
    ns = canonical._load_canonical_functions()
    return ns


def write_image_source(pixel_identity, writer):
    ns = transfer_functions()
    return ns["attach_canonical_source"](
        "connection", canonical.Object(7, []), "Image",
        canonical.source(pixel_identity), annotation_writer=writer)


def write_plate_source(pixel_identity, writer):
    ns = transfer_functions()
    ns["load_group_storage_roots"] = lambda: {}
    ns["resolve_managed_source_path"] = lambda *_args: Path("/plate.zarr")
    ns["load_canonical_marker"] = (
        lambda _path, **_kwargs: canonical.plate_source(pixel_identity))
    return ns["attach_canonical_plate_source"](
        "connection", canonical.Object(9, []),
        canonical.plate_source(pixel_identity), annotation_writer=writer)


WRITERS = pytest.mark.parametrize(
    "write", [write_image_source, write_plate_source],
    ids=["image", "plate"])


@transfer_fix
@WRITERS
def test_canonical_registration_retries_the_namespace_race(
        pixel_identity, write):
    writer = Flaky([ServerError(CONSTRAINT_ERROR)], result=99)

    assert write(pixel_identity, writer) == 99
    assert writer.calls == 2


@transfer_fix
@WRITERS
def test_canonical_registration_does_not_retry_other_errors(
        pixel_identity, write):
    writer = Flaky([ServerError("disk full")])

    with pytest.raises(ServerError, match="disk full"):
        write(pixel_identity, writer)
    assert writer.calls == 1


@transfer_fix
@WRITERS
def test_canonical_registration_gives_up_after_one_retry(
        pixel_identity, write):
    writer = Flaky([ServerError(CONSTRAINT_ERROR)] * 2)

    with pytest.raises(ServerError):
        write(pixel_identity, writer)
    assert writer.calls == 2
