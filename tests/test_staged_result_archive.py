"""The results zip is staged in local temporary storage, copied, then removed.

The download goes to the worker's temporary folder, so the SSH session to
the cluster does not depend on the speed of group storage. The archive is
then copied into ``.analyzed/<workflow>/<timestamp>/`` and extracted there.
Earlier sources never removed the staged archive; these tests pin that it
is removed once the copy is done, that the results folder holds the same
content as before, and that each retrieval step logs its start and end, so
the log timestamps show where the time goes (step 1 of the plan on
BIOMERO.shallower#23).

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


def test_each_retrieval_step_logs_its_start_and_end(
        retrieval, caplog, monkeypatch):
    """biomero-scripts#129 measured archive copy and extraction as one block.

    The log timestamps give each step's duration once every step logs its
    start and its end, with the bytes or files it handled. The fakes log
    when the archive build, download, copy and extraction really finish, so
    an end line logged before its step is done is caught.
    """
    fake_log = logging.getLogger("fake-steps")

    def logs_when_done(action, name):
        def run(*args, **kwargs):
            result = action(*args, **kwargs)
            fake_log.info(name)
            return result
        return run

    monkeypatch.setattr(shutil, "copy2", logs_when_done(shutil.copy2, "copy done"))
    monkeypatch.setattr(zipfile.ZipFile, "extractall", logs_when_done(
        zipfile.ZipFile.extractall, "extraction done"))
    # A directory entry must not count as a file or add bytes.
    archive_bytes = make_archive({"cells.ome.zarr/": b"", **RESULT_FILES})
    extracted_bytes = sum(len(payload) for payload in RESULT_FILES.values())
    staged = retrieval.staging / "123_out.zip"
    copied = retrieval.results / "123_out.zip"
    caplog.set_level(logging.DEBUG)

    slurm = FakeSlurm(archive_bytes)
    slurm.zip_data_on_slurm_server = logs_when_done(
        slurm.zip_data_on_slurm_server, "build done")
    slurm.copy_zip_locally = logs_when_done(slurm.copy_zip_locally, "download done")

    retrieval.run(slurm)

    steps = [
        (logging.INFO, "Zipping data from /scratch/job as 123_out"),
        (logging.INFO, "build done"),
        (logging.INFO, "Successfully zipped data on SLURM server"),
        (logging.INFO,
         f"Downloading result archive to local storage: {retrieval.staging}"),
        (logging.INFO, "download done"),
        (logging.INFO, f"Download of result archive finished: {staged}, "
                       f"{len(archive_bytes)} bytes"),
        (logging.DEBUG, f"Validating result archive: {staged}"),
        (logging.INFO, f"Zip validation successful: {len(RESULT_FILES)} files "
                       f"found, {len(archive_bytes)} bytes"),
        (logging.INFO,
         f"Copying result archive to permanent storage: {retrieval.results}"),
        (logging.INFO, "copy done"),
        (logging.INFO, f"Copied result archive to permanent storage: {copied}, "
                       f"{len(archive_bytes)} bytes"),
        (logging.INFO, "Extracting ALL workflow results in PERMANENT storage: "
                       f"{retrieval.results}"),
        (logging.INFO, "extraction done"),
        (logging.INFO, "ALL workflow results extracted in PERMANENT storage: "
                       f"{retrieval.results}, {len(RESULT_FILES)} files, "
                       f"{extracted_bytes} bytes"),
    ]
    logged = [(record.levelno, record.getMessage()) for record in caplog.records]
    positions = [logged.index(step) if step in logged else None for step in steps]
    assert None not in positions, [
        step for step, at in zip(steps, positions) if at is None]
    assert positions == sorted(positions)
