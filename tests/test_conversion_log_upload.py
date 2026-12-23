"""The conversion log upload survives the first-use namespace race.

The first annotation with a new namespace makes the OMERO database insert the
namespace row through a check-then-insert trigger. Two batch children saving
their first conversion log at once can both insert, and the second fails on
the unique ``namespace_name`` constraint. The upload must retry once, and a
failed upload must not put an exception text in the child's message, because
SLURM_Run_Workflow treats that as a failed conversion.

Merge order: the behaviour cases need the production fix (the
``create_log_annotation`` helper in SLURM_Remote_Conversion.py). Until that is
on master they skip, so this suite stays green against current master.
"""
import ast
import os
from pathlib import Path
from types import SimpleNamespace
from typing import Any, List, Optional
from uuid import UUID

import pytest

from script_output_names import OUTPUT_NAMES, module_constant


SOURCE_ROOT = Path(os.environ.get(
    "BIOMERO_SCRIPTS_ROOT", Path(__file__).parents[1]
))
SCRIPT_PATH = SOURCE_ROOT / "_data" / "SLURM_Remote_Conversion.py"
HELPER = "create_log_annotation"

CONSTRAINT_ERROR = (
    "ValidationException: could not execute statement; constraint "
    "[namespace_name]"
)


def _has_helper():
    tree = ast.parse(SCRIPT_PATH.read_text(encoding="utf-8"))
    return any(isinstance(node, ast.FunctionDef) and node.name == HELPER
               for node in tree.body)


requires_fix = pytest.mark.skipif(
    not _has_helper(),
    reason="needs the namespace-race fix in SLURM_Remote_Conversion.py")


def load_upload():
    tree = ast.parse(SCRIPT_PATH.read_text(encoding="utf-8"))
    wanted = {"upload_conversion_log_to_omero", HELPER}
    functions = [
        node for node in tree.body
        if isinstance(node, ast.FunctionDef) and node.name in wanted
    ]
    messages = []
    namespace = {
        "Any": Any, "List": List, "Optional": Optional, "UUID": UUID,
        "BlitzGateway": object, "SlurmClient": object,
        "NSCREATED": "openmicroscopy.org/omero/client",
        "logger": SimpleNamespace(
            info=lambda *_a, **_k: None,
            warning=lambda *args, **_k: messages.append(args[0]),
        ),
        "constants": SimpleNamespace(results=OUTPUT_NAMES),
        "CONVERSION_LOG_OUTPUT": module_constant(
            SCRIPT_PATH, "CONVERSION_LOG_OUTPUT"),
        "robject": lambda value: value,
        "wrap": lambda value: value,
    }
    exec(compile(ast.Module(body=functions, type_ignores=[]),
                 str(SCRIPT_PATH), "exec"), namespace)
    return namespace["upload_conversion_log_to_omero"], messages


class Annotation:
    _obj = "annotation-object"

    def getFile(self):
        return SimpleNamespace(getId=lambda: 99)


class ServerError(Exception):
    def __init__(self, message, stack=""):
        super().__init__(message)
        self.serverStackTrace = stack


class Connection:
    def __init__(self, errors):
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


def slurm_client():
    return SimpleNamespace(
        get_conversion_logfile_from_slurm=lambda _job_id, logfile=None: (
            "log", "omero-7_1.log", None))


def run(conn):
    upload, messages = load_upload()
    client = Client()
    message = upload(client, conn, slurm_client(),
                     SimpleNamespace(job_id=7, log_file="omero-7_*.log"),
                     "wf-id")
    return message, client, messages


@requires_fix
def test_upload_retries_once_after_the_namespace_constraint_error():
    conn = Connection([ServerError(CONSTRAINT_ERROR)])

    message, client, _ = run(conn)

    assert conn.calls == 2
    assert "Uploaded conversion log" in message
    assert client.outputs["Conversion_Log"] == "annotation-object"


@requires_fix
def test_retry_also_matches_the_server_stack_trace():
    conn = Connection([ServerError("InternalException", CONSTRAINT_ERROR)])

    message, _, _ = run(conn)

    assert conn.calls == 2
    assert "Uploaded conversion log" in message


@requires_fix
def test_constraint_error_twice_gives_the_note_and_does_not_raise():
    conn = Connection([ServerError(CONSTRAINT_ERROR)] * 2)

    message, client, _ = run(conn)

    assert conn.calls == 2
    assert message == " (conversion log not uploaded; see the script log)"
    assert "Conversion_Log" not in client.outputs


@requires_fix
def test_other_errors_are_not_retried():
    conn = Connection([ServerError("disk full")])

    message, _, _ = run(conn)

    assert conn.calls == 1
    assert "not uploaded" in message


@requires_fix
def test_failure_note_has_no_exception_text():
    conn = Connection([ServerError(CONSTRAINT_ERROR)] * 2)

    message, _, warnings = run(conn)

    assert "Exception" not in message
    assert "constraint" not in message
    # The detail still reaches the script log.
    assert warnings
