"""The results zip is downloaded straight into the results folder.

Earlier sources downloaded it to the worker's temporary folder and copied it
into ``.analyzed/<workflow>/<timestamp>/`` before extracting it there: one
extra full write and read of the archive, and a temporary copy that was never
removed. These tests pin that the download target is the results folder,
that nothing is written elsewhere, and that the folder ends up with the same
content as before: the archive, its extracted files and the retrieval marker.

They activate when the source no longer copies the archive into permanent
storage; set ``BIOMERO_TEST_DIRECT_RESULT_ARCHIVE=1`` to force their red run
against an older source.
"""
import ast
import datetime
import inspect
import io
import json
import logging
import os
import shutil
import time
import uuid
import zipfile
from pathlib import Path
from types import SimpleNamespace
from typing import Tuple
from unittest.mock import Mock
from uuid import UUID, uuid4

import pytest

ROOT = Path(os.environ.get("BIOMERO_SCRIPTS_ROOT", Path(__file__).parents[1]))
SCRIPT = ROOT / "_data" / "SLURM_Import_Results.py"
SOURCE = SCRIPT.read_text(encoding="utf-8")
# Sources that stage the download in local temporary storage, before and
# after the staging copy moved into copy_result_archive. The direct download
# is step 4 of the plan on BIOMERO.shallower#23 and comes back only once the
# download can resume; tests/test_staged_result_archive.py covers staging.
STAGING_COPY = "shutil.copy2(existing_zip_path, target_zip_path)"
STAGED_COPY_STEP = "def copy_result_archive("
pytestmark = pytest.mark.skipif(
    (STAGING_COPY in SOURCE or STAGED_COPY_STEP in SOURCE)
    and os.getenv("BIOMERO_TEST_DIRECT_RESULT_ARCHIVE") != "1",
    reason="selected source still copies the results zip via a staging folder",
)

FUNCTIONS = (
    "extract_slurm_results_zip",
    "download_result_archive",
    "validate_result_archive",
    "discard_result_archive",
    "extract_result_archive",
    "write_result_retrieval_marker",
    "log_retrieval_step_timing",
)
# The function an older source used instead; loaded when present so the
# forced red run fails on behaviour, not on a missing name.
LEGACY_FUNCTIONS = ("move_results_to_permanent_storage",)
MARKER = ".biomero-results-retrieved.json"
RESULT_FILES = {
    "cells.ome.zarr/zarr.json": b'{"zarr_format": 3}',
    "cells.ome.zarr/0/c/0/0": bytes(range(256)) * 4,
    "measurements.csv": b"label,area\n1,42\n",
}


def load_functions(results_path):
    tree = ast.parse(SOURCE)
    nodes = [node for node in tree.body if isinstance(node, ast.FunctionDef)
             and node.name in FUNCTIONS + LEGACY_FUNCTIONS]
    namespace = dict(
        SlurmClient=object, UUID=UUID, Tuple=Tuple, os=os, zipfile=zipfile,
        json=json, uuid=uuid, datetime=datetime.datetime, shutil=shutil,
        time=time,
        logger=logging.getLogger(__name__), shallow_remote_results=Mock(),
        RESULTS_RETRIEVED_MARKER=MARKER,
        get_workflow_results_path=Mock(return_value=str(results_path)),
    )
    exec(compile(ast.Module(body=nodes, type_ignores=[]), str(SCRIPT), "exec"),
         namespace)
    return namespace


class FakeSlurm(SimpleNamespace):
    """Slurm client whose download behaves like ``ssh_recovery.atomic_get``.

    ``copy_zip_locally(directory, remote)`` stores ``<remote>.zip`` under its
    remote name in ``directory`` and nowhere else; that placement is what the
    caller relies on to find the archive.
    """

    def __init__(self, archive_bytes=None, failure=None):
        super().__init__(
            extract_data_location_from_log=Mock(return_value="/scratch/job"),
            run_commands=Mock(return_value=SimpleNamespace(ok=True, stdout="1\n")),
            zip_data_on_slurm_server=Mock(
                return_value=SimpleNamespace(ok=True, stdout="Everything is Ok")),
            downloads=[],
        )
        self.archive_bytes = archive_bytes
        self.failure = failure

    def copy_zip_locally(self, directory, remote):
        self.downloads.append((directory, remote))
        if self.failure is not None:
            raise self.failure
        if self.archive_bytes is None:
            return  # a download that reported success but wrote nothing
        name = remote.rsplit("/", 1)[-1] + ".zip"
        Path(directory, name).write_bytes(self.archive_bytes)


def make_archive(entries):
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w", zipfile.ZIP_DEFLATED) as archive:
        for name, payload in entries.items():
            archive.writestr(name, payload)
    return buffer.getvalue()


def tree(root):
    return sorted(p.relative_to(root).as_posix()
                  for p in Path(root).rglob("*") if p.is_file())


@pytest.fixture
def retrieval(tmp_path):
    results = tmp_path / "group" / ".analyzed" / "wf" / "20261215_120000"
    elsewhere = tmp_path / "worker-tmp"
    elsewhere.mkdir()
    namespace = load_functions(results)

    def run(slurm, workflow_id=None):
        retrieve = namespace["extract_slurm_results_zip"]
        legacy = {"local_tmp_storage": str(elsewhere) + "/"}
        if "local_tmp_storage" not in inspect.signature(retrieve).parameters:
            legacy = {}
        return retrieve(slurmClient=slurm, slurm_job_id="123",
                        group_name="group", wf_id=workflow_id or uuid4(),
                        message="", **legacy)

    return SimpleNamespace(results=results, elsewhere=elsewhere, run=run,
                           tmp_path=tmp_path, namespace=namespace)


def test_archive_is_downloaded_into_the_results_folder(retrieval, monkeypatch):
    monkeypatch.chdir(retrieval.elsewhere)
    copies = Mock(side_effect=AssertionError("no staging copy expected"))
    monkeypatch.setattr(shutil, "copy2", copies)
    monkeypatch.setattr(shutil, "copyfile", copies)
    archive_bytes = make_archive(RESULT_FILES)
    slurm = FakeSlurm(archive_bytes)

    _, storage, archive, filename, _ = retrieval.run(slurm)

    assert slurm.downloads == [(str(retrieval.results), "/scratch/job/123_out")]
    assert storage == str(retrieval.results)
    assert Path(archive) == retrieval.results / "123_out.zip"
    assert filename == "123_out"
    assert list(retrieval.elsewhere.iterdir()) == []
    copies.assert_not_called()


def test_results_folder_content_is_unchanged(retrieval):
    workflow_id = uuid4()
    archive_bytes = make_archive(RESULT_FILES)

    retrieval.run(FakeSlurm(archive_bytes), workflow_id)

    assert tree(retrieval.results) == sorted(
        [*RESULT_FILES, "123_out.zip", MARKER])
    for name, payload in RESULT_FILES.items():
        assert (retrieval.results / name).read_bytes() == payload
    assert (retrieval.results / "123_out.zip").read_bytes() == archive_bytes
    marker = json.loads((retrieval.results / MARKER).read_text("utf-8"))
    assert marker["status"] == "complete"
    assert marker["workflowId"] == str(workflow_id)
    assert marker["slurmJobId"] == "123"


@pytest.mark.parametrize("contents,message", [
    ("empty", "contains no files"),
    ("directories", "only directories"),
    ("corrupt", "not a valid zip"),
])
def test_unusable_archive_leaves_no_results_folder(retrieval, contents, message):
    archive_bytes = {
        "empty": make_archive({}),
        "directories": make_archive({"empty/": b""}),
        "corrupt": b"not a ZIP archive",
    }[contents]

    with pytest.raises(RuntimeError, match=message):
        retrieval.run(FakeSlurm(archive_bytes))

    assert not retrieval.results.exists()


def test_small_valid_archive_is_accepted(retrieval):
    """A compressible result can zip to well under 1 KB; that is not an error."""
    payload = b"II*\x00" + bytes(6144)
    archive_bytes = make_archive({"result.tif": payload})
    assert len(archive_bytes) < 1024

    retrieval.run(FakeSlurm(archive_bytes))

    assert (retrieval.results / "result.tif").read_bytes() == payload


def test_missing_archive_after_download_leaves_no_results_folder(retrieval):
    with pytest.raises(RuntimeError, match="not found"):
        retrieval.run(FakeSlurm())

    assert not retrieval.results.exists()


def test_failed_download_leaves_no_results_folder(retrieval):
    slurm = FakeSlurm(failure=OSError("connection lost"))

    with pytest.raises(RuntimeError, match="connection lost"):
        retrieval.run(slurm)

    assert not retrieval.results.exists()


def test_unusable_archive_keeps_other_files_in_the_results_folder(retrieval):
    retrieval.results.mkdir(parents=True)
    (retrieval.results / "omero-123.log").write_text("log", encoding="utf-8")

    with pytest.raises(RuntimeError, match="not a valid zip"):
        retrieval.run(FakeSlurm(b"not a ZIP archive"))

    assert tree(retrieval.results) == ["omero-123.log"]


def test_failed_extraction_writes_no_retrieval_marker(retrieval, monkeypatch):
    archive_bytes = make_archive(RESULT_FILES)
    monkeypatch.setattr(zipfile.ZipFile, "extractall",
                        Mock(side_effect=OSError("disk full")))

    with pytest.raises(RuntimeError, match="disk full"):
        retrieval.run(FakeSlurm(archive_bytes))

    assert not (retrieval.results / MARKER).exists()


@pytest.mark.skipif(
    "def log_retrieval_step_timing(" not in SOURCE
    and os.getenv("BIOMERO_TEST_RETRIEVAL_TIMING") != "1",
    reason="selected source does not log result retrieval timings",
)
def test_each_retrieval_step_logs_its_timing(retrieval, caplog, monkeypatch):
    """biomero-scripts#129 measured archive copy and extraction as one block.

    Each step logs its own duration, with the bytes and files it handled
    where the worker knows them, so a large run shows where the time goes.
    A fake clock moves on by a different amount inside each step (and in the
    output poll before them), so a timer around the wrong step is caught.
    """
    clock = SimpleNamespace(now=1000.0)

    def advance(seconds, result=None):
        def step(*args, **kwargs):
            clock.now += seconds
            return result
        return step

    retrieval.namespace["time"] = SimpleNamespace(
        monotonic=lambda: clock.now,
        sleep=Mock(side_effect=AssertionError("no poll wait expected")))
    archive_bytes = make_archive(RESULT_FILES)
    extracted_bytes = sum(len(payload) for payload in RESULT_FILES.values())
    file_count = len(RESULT_FILES)
    slurm = FakeSlurm(archive_bytes)
    slurm.run_commands.side_effect = advance(
        100.0, SimpleNamespace(ok=True, stdout="1\n"))
    slurm.zip_data_on_slurm_server.side_effect = advance(
        7.0, SimpleNamespace(ok=True, stdout="Everything is Ok"))
    download = slurm.copy_zip_locally

    def timed_download(directory, remote):
        advance(11.0)()
        return download(directory, remote)

    slurm.copy_zip_locally = timed_download
    extractall = zipfile.ZipFile.extractall

    def timed_extractall(self, *args, **kwargs):
        advance(13.0)()
        return extractall(self, *args, **kwargs)

    monkeypatch.setattr(zipfile.ZipFile, "extractall", timed_extractall)
    caplog.set_level(logging.INFO)

    retrieval.run(slurm)

    timings = [(record.levelno, record.getMessage()) for record in caplog.records
               if record.getMessage().startswith("Result retrieval timing: ")]
    archive_counts = f"({len(archive_bytes)} bytes, {file_count} files)"
    assert timings == [
        (logging.INFO, "Result retrieval timing: remote archive build took 7.0 s"),
        (logging.INFO, f"Result retrieval timing: download took 11.0 s {archive_counts}"),
        (logging.INFO, f"Result retrieval timing: validation took 0.0 s {archive_counts}"),
        (logging.INFO, "Result retrieval timing: extraction took 13.0 s "
                       f"({extracted_bytes} bytes, {file_count} files)"),
    ]
