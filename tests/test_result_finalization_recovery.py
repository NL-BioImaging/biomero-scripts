"""Failure-boundary tests against the selected deployable script revision."""
import ast
import errno
import json
import logging
import os
import stat
from datetime import datetime
from contextlib import ExitStack, contextmanager
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Dict, List, Optional, Tuple
from unittest.mock import Mock
import uuid

import pytest


SOURCE_ROOT = Path(os.environ.get(
    "BIOMERO_SCRIPTS_ROOT", Path(__file__).parents[1]))
SCRIPT = SOURCE_ROOT / "_data" / "SLURM_Import_Results.py"
pytestmark = pytest.mark.skipif(
    "def write_result_import_state(" not in SCRIPT.read_text(encoding="utf-8"),
    reason="result recovery implementation is not present in selected source",
)
requires_automatic_recovery = pytest.mark.skipif(
    "def probe_result_recovery_storage(" not in SCRIPT.read_text(encoding="utf-8"),
    reason="selected source predates automatic recovery",
)
requires_image_skip = pytest.mark.skipif(
    "other_outputs_requested" not in SCRIPT.read_text(encoding="utf-8"),
    reason="selected source predates skipping the image import without images",
)
requires_lock_fallback = pytest.mark.skipif(
    "def result_import_recovery(" not in SCRIPT.read_text(encoding="utf-8"),
    reason="selected source predates unsupported-lock fallback",
)


class Names:
    def __getattr__(self, name):
        return name


def load_functions():
    names = {
        "process_importer_workflow", "ResultFinalizationBusy",
        "read_result_import_state", "write_result_import_state",
        "result_import_request", "ensure_result_import_orders",
        "create_upload_orders_for_results", "cleanup_resources",
        "acquire_result_import_lock", "result_recovery_enabled",
        "result_import_recovery", "ResultFinalizationLockUnsupported",
        "probe_result_recovery_storage", "ResultRecoveryUnsupported",
        "_write_result_import_json", "_sync_result_import_directory",
        "_sync_result_import_fd",
        "_process_importer_workflow_locked", "_skip_import_without_images",
        "UserError",
    }
    tree = ast.parse(SCRIPT.read_text(encoding="utf-8"))
    body = [node for node in tree.body
            if isinstance(node, (ast.FunctionDef, ast.ClassDef)) and node.name in names]
    namespace = dict(
        Any=Any, Dict=Dict, List=List, Optional=Optional, Tuple=Tuple,
        UUID=uuid.UUID, Path=Path, SlurmClient=object, BlitzGateway=object,
        os=os, json=json, uuid=uuid, datetime=datetime, errno=errno,
        logger=logging.getLogger(__name__),
        constants=SimpleNamespace(results=Names(), CLEANUP="CLEANUP"),
        unwrap=lambda value: value, IMPORTER_AVAILABLE=True,
        IMPORT_POLL_TIMEOUT_SECONDS=86400, IMPORT_POLL_INTERVAL_SECONDS=5,
        RESULT_IMPORT_STATE=".biomero-result-import.json",
        STAGE_NEW_ORDER="Import Pending",
        contextmanager=contextmanager, ExitStack=ExitStack,
    )
    exec(compile(ast.Module(body=body, type_ignores=[]), str(SCRIPT), "exec"), namespace)
    return namespace


@pytest.fixture
def flow(tmp_path, monkeypatch):
    # Older remote revisions still need opt-in; the new source must work without it.
    if "def probe_result_recovery_storage(" in SCRIPT.read_text(encoding="utf-8"):
        monkeypatch.delenv("BIOMERO_RESULT_RECOVERY", raising=False)
    else:
        monkeypatch.setenv("BIOMERO_RESULT_RECOVERY", "true")
    namespace = load_functions()
    values = {
        "OUTPUT_ATTACH_NEW_DATASET": True,
        "OUTPUT_ATTACH_NEW_DATASET_NAME": "Results",
        "OUTPUT_ATTACH_NEW_DATASET_ID": 42,
    }
    client = SimpleNamespace(getInput=lambda name: values.get(name))
    destination = SimpleNamespace(getId=lambda: 42)
    conn = SimpleNamespace(
        getObject=Mock(return_value=destination), getObjects=Mock(return_value=[]),
        getUpdateService=Mock())
    slurm = SimpleNamespace(remote_shallow_zarr=False)
    submissions = []
    stored_orders = {}

    def submit(order):
        submissions.append(order)
        stored_orders[order["UUID"]] = dict(order)

    namespace.update(
        build_shallow_import_options=lambda *args, **kwargs: {"schema": 2},
        select_lifecycle_import_paths=lambda _: [str(tmp_path / "result.zarr")],
        create_upload_order=submit,
        get_existing_import_order=lambda order_id: stored_orders.get(order_id),
        find_previous_result_import_orders=lambda *_: [],
        find_supported_image_paths=lambda _: [str(tmp_path / "result.zarr")],
        wait_for_import_completion=Mock(return_value=(True, "1/1 imported", [])),
        add_metadata_to_imported_images=Mock(return_value="metadata complete"),
        rename_label_images_in_omero=Mock(return_value=""),
        rename_files_in_importer_storage=Mock(return_value=("", {})),
    )

    def run(**kwargs):
        return namespace["process_importer_workflow"](
            client, conn, slurm, "490", "group", "user", str(tmp_path),
            "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa", **kwargs)

    return SimpleNamespace(
        run=run, namespace=namespace, submissions=submissions,
        stored_orders=stored_orders, values=values, directory=tmp_path,
        conn=conn)


@pytest.mark.parametrize("summary", ["Import failed", "Import polling timed out"])
def test_failed_or_unknown_import_cannot_finalize_successfully(flow, summary):
    flow.namespace["wait_for_import_completion"].return_value = (
        False, summary, ["order-id"])
    with pytest.raises(RuntimeError, match="order-id"):
        flow.run()
    flow.namespace["add_metadata_to_imported_images"].assert_not_called()


@requires_automatic_recovery
@pytest.mark.parametrize("value", [None, "", "false", "TRUE"])
@pytest.mark.parametrize("successful", [True, False])
def test_supported_storage_uses_recovery_without_a_feature_flag(
    flow, monkeypatch, value, successful,
):
    if value is None:
        monkeypatch.delenv("BIOMERO_RESULT_RECOVERY", raising=False)
    else:
        monkeypatch.setenv("BIOMERO_RESULT_RECOVERY", value)
    flow.namespace["wait_for_import_completion"].return_value = (
        successful, "import status", [] if successful else ["failed-order"])
    if successful:
        flow.run()
    else:
        with pytest.raises(RuntimeError, match="failed-order"):
            flow.run()
    assert len(flow.submissions) == 1
    record = json.loads((flow.directory / ".biomero-result-import.json").read_text())
    assert record["orders"][0]["UUID"] == flow.submissions[0]["UUID"]
    assert not list(flow.directory.glob(".biomero-recovery-probe-*"))


@requires_automatic_recovery
def test_obsolete_flag_does_not_disable_saved_order_recovery(flow, monkeypatch):
    flow.run()
    monkeypatch.setenv("BIOMERO_RESULT_RECOVERY", "false")
    flow.run()
    assert len(flow.submissions) == 1


def fail_durable_operation(monkeypatch, operation, code):
    if operation == "replace":
        monkeypatch.setattr(os, "replace", Mock(side_effect=OSError(code, "unsupported replacement")))
        return
    original = os.fsync

    def fsync(fd):
        is_directory = stat.S_ISDIR(os.fstat(fd).st_mode)
        if is_directory == (operation == "directory-sync"):
            raise OSError(code, "unsupported synchronization")
        return original(fd)

    monkeypatch.setattr(os, "fsync", fsync)


durable_operations = [
    "file-sync", "replace",
    pytest.param("directory-sync", marks=pytest.mark.skipif(os.name == "nt", reason="POSIX directory sync")),
]


@requires_automatic_recovery
@pytest.mark.parametrize("operation", durable_operations)
def test_unsupported_durable_write_uses_legacy_import_before_queueing(
    flow, monkeypatch, caplog, operation,
):
    fail_durable_operation(monkeypatch, operation, errno.EOPNOTSUPP)
    flow.namespace["find_previous_result_import_orders"] = Mock(
        side_effect=AssertionError("legacy path does not use recovery database checks"))
    flow.run()
    assert len(flow.submissions) == 1
    assert "legacy" in caplog.text.lower()
    assert not (flow.directory / ".biomero-result-import.json").exists()
    assert not list(flow.directory.glob(".biomero-recovery-probe-*"))


@requires_automatic_recovery
@pytest.mark.parametrize("operation", durable_operations)
def test_unsupported_durable_write_never_bypasses_a_saved_plan(flow, monkeypatch, operation):
    flow.run()
    original = (flow.directory / ".biomero-result-import.json").read_bytes()
    fail_durable_operation(monkeypatch, operation, errno.EOPNOTSUPP)
    with pytest.raises(RuntimeError, match="recovery record"):
        flow.run()
    assert len(flow.submissions) == 1
    assert (flow.directory / ".biomero-result-import.json").read_bytes() == original


@requires_automatic_recovery
@pytest.mark.parametrize("code", [errno.EACCES, errno.EIO, errno.ENOSPC])
def test_durable_write_failure_does_not_downgrade_or_enqueue(flow, monkeypatch, code):
    fail_durable_operation(monkeypatch, "file-sync", code)
    with pytest.raises(OSError):
        flow.run()
    assert not flow.submissions
    assert not list(flow.directory.glob(".biomero-recovery-probe-*"))


@requires_automatic_recovery
@pytest.mark.parametrize("operation", [durable_operations[0], durable_operations[2]])
def test_filesystem_rejecting_sync_with_einval_uses_legacy_import(flow, monkeypatch, operation):
    fail_durable_operation(monkeypatch, operation, errno.EINVAL)
    flow.run()
    assert len(flow.submissions) == 1
    assert not (flow.directory / ".biomero-result-import.json").exists()


@requires_automatic_recovery
def test_einval_during_replace_does_not_mean_sync_is_unsupported(flow, monkeypatch):
    fail_durable_operation(monkeypatch, "replace", errno.EINVAL)
    with pytest.raises(OSError):
        flow.run()
    assert not flow.submissions


def fail_lock(monkeypatch, error):
    if os.name == "nt":
        import msvcrt
        monkeypatch.setattr(msvcrt, "locking", Mock(side_effect=error))
    else:
        import fcntl
        monkeypatch.setattr(fcntl, "flock", Mock(side_effect=error))


@requires_lock_fallback
@pytest.mark.parametrize("code", [errno.ENOSYS, errno.EOPNOTSUPP])
@pytest.mark.parametrize("successful", [True, False])
def test_unsupported_lock_uses_legacy_import_before_creating_a_plan(
    flow, monkeypatch, caplog, code, successful,
):
    fail_lock(monkeypatch, OSError(code, "unsupported lock"))
    flow.namespace["wait_for_import_completion"].return_value = (
        successful, "import status", [] if successful else ["failed-order"])
    if successful:
        flow.run()
    else:
        with pytest.raises(RuntimeError, match="failed-order"):
            flow.run()
    assert len(flow.submissions) == 1
    assert not (flow.directory / ".biomero-result-import.json").exists()
    assert "legacy" in caplog.text.lower()


@requires_lock_fallback
@pytest.mark.parametrize("code", [errno.EACCES, errno.EIO, errno.ENOLCK])
def test_other_lock_errors_never_downgrade_recovery(flow, monkeypatch, code):
    fail_lock(monkeypatch, OSError(code, "lock failed"))
    with pytest.raises((RuntimeError, OSError)):
        flow.run()
    assert not flow.submissions


@requires_lock_fallback
def test_unsupported_lock_cannot_bypass_existing_plan(flow, monkeypatch):
    flow.run()
    fail_lock(monkeypatch, OSError(errno.EOPNOTSUPP, "unsupported lock"))
    with pytest.raises(RuntimeError, match="recovery record"):
        flow.run()
    assert len(flow.submissions) == 1


@requires_lock_fallback
def test_workflow_lock_fallback_disables_result_recovery_for_same_attempt(flow, monkeypatch):
    fail_lock(monkeypatch, OSError(errno.EOPNOTSUPP, "unsupported lock"))
    with flow.namespace["result_import_recovery"](flow.directory) as recovery:
        assert recovery is False
        flow.namespace["acquire_result_import_lock"] = Mock(
            side_effect=AssertionError("retried unsupported lock"))
        flow.run(recovery=recovery)
    assert len(flow.submissions) == 1
    assert not (flow.directory / ".biomero-result-import.json").exists()


@requires_lock_fallback
def test_unsupported_operation_after_acquiring_lock_never_restarts_import(flow):
    poll = flow.namespace["wait_for_import_completion"]
    poll.side_effect = OSError(errno.EOPNOTSUPP, "operation failed after enqueue")
    with pytest.raises(OSError):
        flow.run()
    poll.assert_called_once()
    assert len(flow.submissions) == 1
    assert (flow.directory / ".biomero-result-import.json").exists()


def test_retry_after_poll_interruption_reuses_the_submitted_order(flow):
    poll = flow.namespace["wait_for_import_completion"]
    poll.side_effect = KeyboardInterrupt()
    with pytest.raises(KeyboardInterrupt):
        flow.run()
    first_id = flow.submissions[0]["UUID"]
    poll.side_effect = None
    flow.run()
    assert [order["UUID"] for order in flow.submissions] == [first_id]
    assert poll.call_args.args[0][0]["UUID"] == first_id


def test_retry_after_completed_import_does_not_register_again(flow):
    flow.run()
    flow.run()
    assert len(flow.submissions) == 1


def test_lost_submission_acknowledgement_does_not_duplicate_order(flow):
    submit = flow.namespace["create_upload_order"]

    def lost_ack(order):
        submit(order)
        raise ConnectionError("Database commit acknowledged too late")

    flow.namespace["create_upload_order"] = lost_ack
    with pytest.raises(ConnectionError):
        flow.run()
    flow.namespace["create_upload_order"] = submit
    flow.run()
    assert len(flow.submissions) == 1


def test_retry_cannot_redirect_an_existing_import_to_another_destination(flow):
    flow.run()
    flow.values["OUTPUT_ATTACH_NEW_DATASET_ID"] = 99
    with pytest.raises(RuntimeError, match="settings"):
        flow.run()
    assert len(flow.submissions) == 1


def test_database_uncertainty_prevents_new_registration(flow):
    flow.run()
    flow.namespace["get_existing_import_order"] = Mock(
        side_effect=ConnectionError("Database unavailable"))
    with pytest.raises(ConnectionError):
        flow.run()
    assert len(flow.submissions) == 1


def test_registered_order_missing_from_database_is_not_requeued(flow):
    flow.run()
    flow.stored_orders.clear()
    with pytest.raises(RuntimeError, match="missing"):
        flow.run()
    assert len(flow.submissions) == 1


def test_failed_finalization_retains_remote_and_local_recovery_material(tmp_path):
    namespace = load_functions()
    client = SimpleNamespace(getInput=lambda _: True)
    slurm = SimpleNamespace(cleanup_tmp_files=Mock())
    local_cleanup = Mock(return_value="removed")
    namespace["cleanup_tmp_files_locally"] = local_cleanup
    message = namespace["cleanup_resources"](
        client, slurm, "490", "/remote/results", str(tmp_path), "job.log")
    slurm.cleanup_tmp_files.assert_not_called()
    local_cleanup.assert_not_called()
    assert "preserved" in message.lower()


def test_successful_finalization_still_honors_requested_cleanup(tmp_path):
    namespace = load_functions()
    client = SimpleNamespace(getInput=lambda _: True)
    slurm = SimpleNamespace(cleanup_tmp_files=Mock())
    namespace["cleanup_tmp_files_locally"] = Mock(return_value="removed")
    namespace["cleanup_resources"](
        client, slurm, "490", "/remote/results", None, None,
        completed=True)
    slurm.cleanup_tmp_files.assert_called_once()


def test_saved_order_cannot_change_the_owner(flow):
    flow.run()
    record = flow.directory / ".biomero-result-import.json"
    state = json.loads(record.read_text(encoding="utf-8"))
    state["orders"][0]["Group"] = "another-group"
    record.write_text(json.dumps(state), encoding="utf-8")
    flow.stored_orders.clear()
    with pytest.raises(RuntimeError, match="recovery record"):
        flow.run()
    assert len(flow.submissions) == 1


def test_destination_lookup_failure_never_creates_a_replacement(flow):
    flow.values["OUTPUT_ATTACH_NEW_DATASET_ID"] = None
    flow.conn.getObjects = Mock(side_effect=ConnectionError("OMERO unavailable"))
    with pytest.raises(ConnectionError, match="OMERO unavailable"):
        flow.run()
    assert not flow.submissions


@pytest.mark.parametrize("payload", ["{broken", '{"schema": 999}',
                                    '{"schema": 1, "request": {}, "phase": "preparing"}'])
def test_unreadable_or_incomplete_recovery_state_never_submits(flow, payload):
    (flow.directory / ".biomero-result-import.json").write_text(payload, encoding="utf-8")
    with pytest.raises(RuntimeError, match="recovery record"):
        flow.run()
    assert not flow.submissions


def test_saved_state_is_required_before_any_order_is_submitted(flow):
    flow.namespace["write_result_import_state"] = Mock(side_effect=OSError("disk full"))
    with pytest.raises(OSError, match="disk full"):
        flow.run()
    assert not flow.submissions


def test_legacy_result_orders_require_review_instead_of_duplicate_import(flow):
    flow.namespace["find_previous_result_import_orders"] = lambda *_: ["legacy-order"]
    with pytest.raises(RuntimeError, match="legacy-order"):
        flow.run()
    assert not flow.submissions


def test_retry_does_not_rename_results_or_create_destination_again(flow):
    flow.values["OUTPUT_ATTACH_NEW_DATASET_RENAME"] = True
    rename = Mock(return_value=("renamed", {"new.zarr": "old.zarr"}))
    flow.namespace["rename_files_in_importer_storage"] = rename
    flow.run()
    flow.run()
    rename.assert_called_once()
    assert len(flow.submissions) == 1


def test_concurrent_finalization_is_rejected_without_submitting(flow):
    with flow.namespace["acquire_result_import_lock"](flow.directory):
        with pytest.raises(RuntimeError, match="lock|running"):
            flow.run()
    assert not flow.submissions
    flow.run()
    assert len(flow.submissions) == 1


def test_conflicting_committed_order_is_not_replaced(flow):
    flow.run()
    flow.stored_orders[flow.submissions[0]["UUID"]]["DestinationID"] = 99
    with pytest.raises(RuntimeError, match="conflict"):
        flow.run()
    assert len(flow.submissions) == 1


def without_images(flow):
    flow.namespace["find_supported_image_paths"] = lambda _: []


def assert_no_side_effects(flow):
    assert not flow.submissions
    assert not (flow.directory / ".biomero-result-import.json").exists()
    flow.conn.getUpdateService.assert_not_called()
    flow.namespace["rename_files_in_importer_storage"].assert_not_called()


@pytest.fixture
def screen_or_dataset(flow, request):
    flow.values["OUTPUT_ATTACH_NEW_DATASET_RENAME"] = True
    if request.param == "Screen":
        flow.values.update(
            OUTPUT_ATTACH_NEW_DATASET=False, OUTPUT_ATTACH_NEW_SCREEN=True,
            OUTPUT_ATTACH_NEW_SCREEN_NAME="Results")
    flow.values.pop("OUTPUT_ATTACH_NEW_DATASET_ID")
    return flow


@requires_image_skip
@pytest.mark.parametrize("screen_or_dataset", ["Dataset", "Screen"], indirect=True)
def test_results_without_images_skip_the_import_when_other_outputs_are_requested(
    screen_or_dataset,
):
    flow = screen_or_dataset
    without_images(flow)
    message, rename_map, destination = flow.run(other_outputs_requested=True)
    assert "No image results found" in message
    assert rename_map == {}
    assert destination is None
    assert_no_side_effects(flow)
    flow.namespace["wait_for_import_completion"].assert_not_called()


@requires_image_skip
@pytest.mark.parametrize("screen_or_dataset", ["Dataset", "Screen"], indirect=True)
def test_results_without_images_fail_cleanly_when_the_import_was_the_only_output(
    screen_or_dataset,
):
    flow = screen_or_dataset
    without_images(flow)
    with pytest.raises(RuntimeError, match="No image results found"):
        flow.run(other_outputs_requested=False)
    with pytest.raises(RuntimeError, match="No image results found"):
        flow.run()
    assert_no_side_effects(flow)


@requires_image_skip
@pytest.mark.parametrize("other_outputs", [True, False])
def test_results_with_images_are_still_imported(flow, other_outputs):
    message, _, destination = flow.run(other_outputs_requested=other_outputs)
    assert len(flow.submissions) == 1
    assert destination is not None
    assert "No image results found" not in message


@requires_image_skip
def test_saved_recovery_record_wins_over_the_image_check(flow):
    flow.run()
    without_images(flow)
    flow.run(other_outputs_requested=True)
    assert len(flow.submissions) == 1


@requires_image_skip
def test_previous_orders_win_over_the_image_check(flow):
    without_images(flow)
    flow.namespace["find_previous_result_import_orders"] = lambda *_: ["old-order"]
    with pytest.raises(RuntimeError, match="old-order"):
        flow.run(other_outputs_requested=True)
    assert not flow.submissions


@requires_image_skip
def test_results_without_images_skip_the_import_on_unsupported_recovery_storage(flow):
    without_images(flow)
    _, _, destination = flow.run(recovery=False, other_outputs_requested=True)
    assert destination is None
    assert_no_side_effects(flow)
    with pytest.raises(RuntimeError, match="No image results found"):
        flow.run(recovery=False)


@requires_image_skip
def test_run_script_requests_other_outputs_from_the_table_file_and_attachment_switches():
    tree = ast.parse(SCRIPT.read_text(encoding="utf-8"))
    run_script = next(node for node in tree.body
                      if isinstance(node, ast.FunctionDef) and node.name == "runScript")
    calls = [node for node in ast.walk(run_script)
             if isinstance(node, ast.Call)
             and getattr(node.func, "id", None) == "process_importer_workflow"]
    assert len(calls) == 1
    keyword = next(kw for kw in calls[0].keywords if kw.arg == "other_outputs_requested")
    switches = {node.id for node in ast.walk(keyword.value)
                if isinstance(node, ast.Name) and node.id != "bool"}
    assert switches == {
        "process_csv_tables", "process_file_outputs", "process_attachments"}
