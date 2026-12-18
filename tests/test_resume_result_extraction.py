"""A retry completes the extraction in an unfinished attempt folder.

Step 3 of the plan on BIOMERO.shallower#23. Under the finalize lock of a
workflow and job, a retry finds an attempt folder with this job's archive but
no retrieval marker, extracts only the missing members and writes the marker.
It downloads nothing. Without the lock nothing is resumed.

They activate when the source has ``resume_result_extraction``; set
``BIOMERO_TEST_RESUME_EXTRACTION=1`` to force their red run against an older
source.
"""
import ast
import datetime
import io
import json
import logging
import os
import re
import stat
import time
import uuid
import zipfile
from pathlib import Path, PurePosixPath
from types import SimpleNamespace
from typing import List, Optional, Tuple
from unittest.mock import Mock
from uuid import UUID, uuid4

import pytest

ROOT = Path(os.environ.get("BIOMERO_SCRIPTS_ROOT", Path(__file__).parents[1]))
SCRIPT = ROOT / "_data" / "SLURM_Import_Results.py"
SOURCE = SCRIPT.read_text(encoding="utf-8")
pytestmark = pytest.mark.skipif(
    "def resume_result_extraction(" not in SOURCE
    and os.getenv("BIOMERO_TEST_RESUME_EXTRACTION") != "1",
    reason="selected source cannot resume an unfinished extraction",
)

FUNCTIONS = (
    "extract_slurm_results_zip",
    "extract_or_reuse_slurm_results",
    "list_result_attempt_folders",
    "find_unfinished_result_attempt",
    "extract_missing_result_members",
    "resume_result_extraction",
    "validate_result_archive",
    "has_result_retrieval_marker",
    "write_result_retrieval_marker",
)
MARKER = ".biomero-results-retrieved.json"
WINDOW = int(re.search(r"^RESUME_REWRITE_WINDOW_SECONDS = (\d+)", SOURCE, re.M).group(1)) if "RESUME_REWRITE_WINDOW_SECONDS" in SOURCE else 60
FILES = {f"store.ome.zarr/0/c/0/{i}": bytes([i]) * 64 for i in range(10)}
FILES["measurements.csv"] = b"label,area\n1,42\n"


def make_archive(entries):
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w", zipfile.ZIP_DEFLATED) as archive:
        for name, payload in entries.items():
            archive.writestr(name, payload)
    return buffer.getvalue()


@pytest.fixture
def world(tmp_path):
    workflow_id = uuid4()
    workflow = tmp_path / "group" / ".analyzed" / str(workflow_id)
    workflow.mkdir(parents=True)
    namespace = dict(
        UUID=UUID, Tuple=Tuple, Optional=Optional, List=List, os=os,
        zipfile=zipfile, stat=stat, json=json, uuid=uuid, datetime=datetime.datetime,
        PurePosixPath=PurePosixPath, time=time, logger=logging.getLogger(__name__),
        RESULTS_RETRIEVED_MARKER=MARKER, RESULTS_FOLDER=".analyzed",
        RESUME_REWRITE_WINDOW_SECONDS=WINDOW,
        get_importer_group_base_path=lambda group: str(tmp_path / group),
        shallow_remote_results=Mock(),
    )
    tree = ast.parse(SOURCE)
    nodes = [n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name in FUNCTIONS]
    exec(compile(ast.Module(body=nodes, type_ignores=[]), str(SCRIPT), "exec"), namespace)

    def attempt(name, entries=None, job="123", extracted=(), age=None, raw=None):
        """Create an attempt folder with an archive and some members already extracted."""
        folder = workflow / name
        folder.mkdir()
        entries = FILES if entries is None else entries
        (folder / f"{job}_out.zip").write_bytes(raw if raw is not None else make_archive(entries))
        for position, member in enumerate(extracted):
            target = folder / member
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(entries[member])
            if age is not None:
                # Members were written one after the other, each beyond the rewrite window of the previous.
                written = time.time() - age + position * 2 * WINDOW
                os.utime(target, (written, written))
        return folder

    return SimpleNamespace(ns=namespace, workflow=workflow, attempt=attempt, wf=workflow_id)


def resume(world, job="123"):
    return world.ns["resume_result_extraction"]("group", world.wf, job)


def test_missing_members_are_extracted_and_marker_written(world):
    done = sorted(FILES)[:6]
    folder = world.attempt("20261216_100000", extracted=done, age=3600)

    assert resume(world) == str(folder)

    for name, payload in FILES.items():
        assert (folder / name).read_bytes() == payload
    marker = json.loads((folder / MARKER).read_text("utf-8"))
    assert marker["status"] == "complete" and marker["slurmJobId"] == "123"
    assert marker["workflowId"] == str(world.wf)


def test_existing_members_are_skipped_and_logged(world, caplog):
    folder = world.attempt("20261216_100000", extracted=sorted(FILES)[:6], age=3600)
    # Equal size, other content, old mtime: proves the member was skipped, not rewritten.
    target = folder / sorted(FILES)[1]
    target.write_bytes(b"\xff" * len(FILES[sorted(FILES)[1]]))
    os.utime(target, (time.time() - 3600,) * 2)
    caplog.set_level(logging.INFO)

    resume(world)

    assert target.read_bytes() == b"\xff" * 64
    assert any("5 files skipped, 6 files extracted" in r.getMessage() for r in caplog.records)


def test_members_written_just_before_the_interruption_are_extracted_again(world):
    names = sorted(FILES)
    folder = world.attempt("20261216_100000", extracted=names[:6], age=3600)
    last = folder / names[5]
    last.write_bytes(b"\x00" * len(FILES[names[5]]))  # right size, content never reached the storage

    resume(world)

    assert last.read_bytes() == FILES[names[5]]


def test_rewrite_window_is_respected_on_both_sides(world):
    names = sorted(FILES)
    folder = world.attempt("20261216_100000", extracted=names[:6], age=3600)
    newest = os.path.getmtime(folder / names[5])
    near, far = folder / names[3], folder / names[2]
    for member, behind in ((near, WINDOW // 2), (far, WINDOW + WINDOW // 2)):
        member.write_bytes(b"\x00" * len(FILES[member.relative_to(folder).as_posix()]))
        os.utime(member, (newest - behind,) * 2)

    resume(world)

    assert near.read_bytes() == FILES[near.relative_to(folder).as_posix()]  # within the window: extracted again
    assert far.read_bytes() == b"\x00" * 64  # beyond it: kept


def test_member_of_the_wrong_size_is_extracted_again(world):
    names = sorted(FILES)
    folder = world.attempt("20261216_100000", extracted=names[:6], age=3600)
    (folder / names[1]).write_bytes(b"short")
    os.utime(folder / names[1], (time.time() - 3600,) * 2)

    resume(world)

    assert (folder / names[1]).read_bytes() == FILES[names[1]]


def test_corrupt_member_is_not_resumed_forever(world, caplog):
    """A retry must not fail on the same corrupt archive again and again."""
    folder = world.attempt("20261216_100000", entries={"a.bin": os.urandom(4096)})
    raw = bytearray((folder / "123_out.zip").read_bytes())
    raw[30 + len("a.bin") + 10] ^= 0xFF  # inside the member data, after its local header
    (folder / "123_out.zip").write_bytes(bytes(raw))
    caplog.set_level(logging.WARNING)

    assert resume(world) is None  # the caller then starts a new attempt

    assert not (folder / MARKER).exists()
    assert (folder / "123_out.zip").exists()
    assert any("failed the check" in r.getMessage() for r in caplog.records)


def test_resume_creates_no_symlink_and_nothing_outside_the_folder(world):
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as archive:
        archive.writestr("ok.txt", b"ok")
        link = zipfile.ZipInfo("link")
        link.external_attr = (stat.S_IFLNK | 0o777) << 16
        archive.writestr(link, "ok.txt")
        archive.writestr("../escape.txt", b"no")
        archive.writestr("/abs-escape.txt", b"no")
        archive.writestr("empty-dir/", b"")
    folder = world.attempt("20261216_100000", raw=buffer.getvalue())

    resume(world)

    assert not (folder / "link").is_symlink()
    assert not (folder.parent / "escape.txt").exists()
    assert not (folder.parent.parent / "escape.txt").exists()
    assert (folder / "empty-dir").is_dir()
    assert (folder / MARKER).exists()


def test_cut_off_archive_is_not_reused_and_not_removed(world):
    full = make_archive(FILES)
    folder = world.attempt("20261216_100000", raw=full[: len(full) // 2])

    assert resume(world) is None

    assert (folder / "123_out.zip").exists()
    assert not (folder / MARKER).exists()


def test_other_jobs_folder_is_left_alone(world):
    folder = world.attempt("20261216_100000", job="999")

    assert resume(world) is None

    assert not (folder / MARKER).exists()
    assert sorted(p.name for p in folder.iterdir()) == ["999_out.zip"]


def test_completed_folder_is_not_resumed(world):
    folder = world.attempt("20261216_100000")
    world.ns["write_result_retrieval_marker"](str(folder), world.wf, "123")

    assert resume(world) is None


def test_newest_unfinished_folder_is_chosen(world):
    world.attempt("20261215_100000")
    newest = world.attempt("20261216_100000")

    assert resume(world) == str(newest)


def test_no_workflow_folder_means_nothing_to_resume(world):
    world.workflow.rmdir()
    assert resume(world) is None


def run_retrieval(world, resume_enabled):
    slurm = SimpleNamespace(
        extract_data_location_from_log=Mock(return_value="/scratch/job"),
        run_commands=Mock(return_value=SimpleNamespace(ok=True, stdout="1\n")),
        zip_data_on_slurm_server=Mock(return_value=SimpleNamespace(ok=True, stdout="ok")),
        copy_zip_locally=Mock(side_effect=RuntimeError("no download expected")),
    )
    world.ns["get_workflow_results_path"] = Mock(side_effect=RuntimeError("fresh attempt"))
    try:
        result = world.ns["extract_slurm_results_zip"](
            slurm, "123", "/tmp/x", "group", world.wf, "", resume_enabled=resume_enabled)
    except RuntimeError as e:
        result = e
    return slurm, result


def test_retry_with_lock_downloads_and_zips_nothing(world):
    folder = world.attempt("20261216_100000", extracted=sorted(FILES)[:3], age=3600)

    slurm, result = run_retrieval(world, resume_enabled=True)

    assert result[:3] == ("/scratch/job", str(folder), str(folder / "123_out.zip"))
    slurm.copy_zip_locally.assert_not_called()
    slurm.zip_data_on_slurm_server.assert_not_called()
    world.ns["shallow_remote_results"].assert_not_called()
    assert (folder / MARKER).exists()


def test_lock_flag_is_passed_from_the_import_to_the_extraction(world):
    folder = world.attempt("20261216_100000")
    slurm = SimpleNamespace(
        extract_data_location_from_log=Mock(return_value="/scratch/job"),
        run_commands=Mock(return_value=SimpleNamespace(ok=True, stdout="1\n")),
        copy_zip_locally=Mock(side_effect=RuntimeError("no download expected")))

    result = world.ns["extract_or_reuse_slurm_results"](
        slurm, "123", "/tmp/x", "group", world.wf, "", None, resume_enabled=True)

    assert result[1] == str(folder)
    assert "resume_enabled=result_recovery" in SOURCE  # the finalize-lock flag reaches it from the import


def test_without_lock_nothing_is_resumed(world):
    folder = world.attempt("20261216_100000", extracted=sorted(FILES)[:3], age=3600)

    slurm, result = run_retrieval(world, resume_enabled=False)

    # The retry starts a fresh attempt (stubbed here to stop at the folder lookup).
    assert isinstance(result, RuntimeError) and "fresh attempt" in str(result)
    assert not (folder / MARKER).exists()
    assert not (folder / sorted(FILES)[-1]).exists()
