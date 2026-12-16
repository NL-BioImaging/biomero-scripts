"""The results zip is staged in local temporary storage, copied, then removed.

The download goes to the worker's temporary folder, so the SSH session to
the cluster does not depend on the speed of group storage. The archive is
then copied into ``.analyzed/<workflow>/<timestamp>/`` and extracted there.
Earlier sources never removed the staged archive; these tests pin that it
is removed once the copy is done, that the results folder holds the same
content as before, and that each retrieval step logs its duration
(step 1 of the plan on BIOMERO.shallower#23).

They activate when the source has the separate copy step; set
``BIOMERO_TEST_STAGED_RESULT_ARCHIVE=1`` to force their red run against an
older source.
"""
import ast
import datetime
import io
import json
import logging
import os
import shutil
import uuid
import zipfile
from pathlib import Path
from types import SimpleNamespace
from typing import Optional, Tuple
from unittest.mock import Mock
from uuid import UUID, uuid4

import pytest

ROOT = Path(os.environ.get("BIOMERO_SCRIPTS_ROOT", Path(__file__).parents[1]))
SCRIPT = ROOT / "_data" / "SLURM_Import_Results.py"
SOURCE = SCRIPT.read_text(encoding="utf-8")
pytestmark = pytest.mark.skipif(
    "def copy_result_archive(" not in SOURCE
    and os.getenv("BIOMERO_TEST_STAGED_RESULT_ARCHIVE") != "1",
    reason="selected source has no separate copy step for the results zip",
)

FUNCTIONS = (
    "extract_slurm_results_zip",
    "download_result_archive",
    "validate_result_archive",
    "copy_result_archive",
    "remove_staged_result_archive",
    "extract_result_archive",
    "write_result_retrieval_marker",
    "log_retrieval_step_timing",
    # The function older sources used instead; loaded when present so the
    # forced red run fails on behaviour, not on a missing name.
    "move_results_to_permanent_storage",
)
MARKER = ".biomero-results-retrieved.json"
RESULT_FILES = {
    "cells.ome.zarr/zarr.json": b'{"zarr_format": 3}',
    "cells.ome.zarr/0/c/0/0": bytes(range(256)) * 4,
    "measurements.csv": b"label,area\n1,42\n",
}


def load_functions(results_path):
    tree = ast.parse(SOURCE)
    nodes = [node for node in tree.body if isinstance(node, ast.FunctionDef)
             and node.name in FUNCTIONS]
    namespace = dict(
        SlurmClient=object, UUID=UUID, Tuple=Tuple, Optional=Optional, os=os,
        zipfile=zipfile, json=json, uuid=uuid, datetime=datetime.datetime,
        shutil=shutil, time=__import__("time"),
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
    remote name in ``directory`` and nowhere else.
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
    results = tmp_path / "group" / ".analyzed" / "wf" / "20261216_120000"
    staging = tmp_path / "worker-tmp"
    staging.mkdir()
    namespace = load_functions(results)

    def run(slurm, workflow_id=None):
        return namespace["extract_slurm_results_zip"](
            slurmClient=slurm, slurm_job_id="123",
            local_tmp_storage=str(staging), group_name="group",
            wf_id=workflow_id or uuid4(), message="")

    return SimpleNamespace(results=results, staging=staging, run=run,
                           namespace=namespace)


def test_archive_is_staged_copied_and_removed_from_staging(retrieval, caplog):
    archive_bytes = make_archive(RESULT_FILES)
    slurm = FakeSlurm(archive_bytes)
    caplog.set_level(logging.INFO)

    _, storage, archive, filename, _ = retrieval.run(slurm)

    assert slurm.downloads == [(str(retrieval.staging), "/scratch/job/123_out")]
    assert storage == str(retrieval.results)
    assert Path(archive) == retrieval.results / "123_out.zip"
    assert filename == "123_out"
    assert list(retrieval.staging.iterdir()) == []
    staged = str(retrieval.staging / "123_out.zip")
    assert (logging.INFO, f"Removed staged result archive: {staged}") in [
        (record.levelno, record.getMessage()) for record in caplog.records]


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
def test_unusable_archive_is_removed_before_any_copy(retrieval, contents, message):
    archive_bytes = {
        "empty": make_archive({}),
        "directories": make_archive({"empty/": b""}),
        "corrupt": b"not a ZIP archive",
    }[contents]

    with pytest.raises(RuntimeError, match=message):
        retrieval.run(FakeSlurm(archive_bytes))

    assert list(retrieval.staging.iterdir()) == []
    assert not retrieval.results.exists()


def test_small_valid_archive_is_accepted(retrieval):
    """A compressible result can zip to well under 1 KB; that is not an error."""
    payload = b"II*\x00" + bytes(6144)
    archive_bytes = make_archive({"result.tif": payload})
    assert len(archive_bytes) < 1024

    retrieval.run(FakeSlurm(archive_bytes))

    assert (retrieval.results / "result.tif").read_bytes() == payload


@pytest.mark.parametrize("slurm,message", [
    (FakeSlurm(), "not found"),
    (FakeSlurm(failure=OSError("connection lost")), "connection lost"),
], ids=["nothing-written", "connection-lost"])
def test_failed_download_creates_no_results_folder(retrieval, slurm, message):
    with pytest.raises(RuntimeError, match=message):
        retrieval.run(slurm)

    assert list(retrieval.staging.iterdir()) == []
    assert not retrieval.results.exists()


def test_failed_copy_removes_the_staged_archive(retrieval, monkeypatch):
    monkeypatch.setattr(shutil, "copy2", Mock(side_effect=OSError("disk full")))

    with pytest.raises(RuntimeError, match="disk full"):
        retrieval.run(FakeSlurm(make_archive(RESULT_FILES)))

    assert list(retrieval.staging.iterdir()) == []
    assert not (retrieval.results / MARKER).exists()


def test_failed_removal_of_the_staged_archive_does_not_fail_retrieval(
        retrieval, caplog, monkeypatch):
    staged = str(retrieval.staging / "123_out.zip")
    remove = os.remove

    def remove_except_staged(path, *args, **kwargs):
        if str(path) == staged:
            raise PermissionError("read-only")
        return remove(path, *args, **kwargs)

    monkeypatch.setattr(os, "remove", remove_except_staged)
    caplog.set_level(logging.INFO)

    _, storage, _, _, _ = retrieval.run(FakeSlurm(make_archive(RESULT_FILES)))

    assert storage == str(retrieval.results)
    assert (retrieval.results / MARKER).exists()
    assert (logging.WARNING,
            "Could not remove staged result archive: read-only") in [
        (record.levelno, record.getMessage()) for record in caplog.records]


def test_failed_extraction_writes_no_retrieval_marker(retrieval, monkeypatch):
    monkeypatch.setattr(zipfile.ZipFile, "extractall",
                        Mock(side_effect=OSError("disk full")))

    with pytest.raises(RuntimeError, match="disk full"):
        retrieval.run(FakeSlurm(make_archive(RESULT_FILES)))

    assert not (retrieval.results / MARKER).exists()
    assert list(retrieval.staging.iterdir()) == []


def test_each_retrieval_step_logs_its_timing(retrieval, caplog, monkeypatch):
    """biomero-scripts#129 measured archive copy and extraction as one block.

    Each step logs its own duration, with the bytes and files it handled
    where the worker knows them. A fake clock moves on by a different amount
    inside each step (and in the output poll before them), so a timer around
    the wrong step is caught.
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
    # A directory entry must not count as a file or add bytes.
    archive_bytes = make_archive({"cells.ome.zarr/": b"", **RESULT_FILES})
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
    copy2 = shutil.copy2

    def timed_copy(*args, **kwargs):
        advance(5.0)()
        return copy2(*args, **kwargs)

    monkeypatch.setattr(shutil, "copy2", timed_copy)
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
        (logging.INFO, f"Result retrieval timing: copy took 5.0 s ({len(archive_bytes)} bytes)"),
        (logging.INFO, "Result retrieval timing: extraction took 13.0 s "
                       f"({extracted_bytes} bytes, {file_count} files)"),
    ]
