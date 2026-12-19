"""An inline batched parent judges each batch by its own workflow's outcome.

A batch script returns normally even when its workflow failed or was cancelled,
so the parent reads the batch's workflow status (the batch reports its ID as an
output) instead of trusting the return code. These tests run the real source
functions; the status read is a stand-in except in its own tests.
"""
import ast
import logging
from datetime import datetime
from types import SimpleNamespace
from typing import Optional
from unittest.mock import Mock
from uuid import UUID, uuid4

import pytest

from test_batched_launcher_and_cancel_script import BATCHED, source_nodes
from test_detached_resume_cancel import (  # noqa: F401 (fixtures)
    EngineManager, SOURCE, biomero_constants, tracker, tracking_database)
from test_inline_batched_cancel import (  # noqa: F401 (fixtures)
    Batch, cancel_request, parent_id, task_failures)

if 'read_batch_status' not in BATCHED.read_text(encoding='utf-8'):
    pytest.skip('Source does not read the batch outcome yet',
                allow_module_level=True)

from biomero.database import WorkflowProgressView  # noqa: E402

WORKFLOW_UUID = biomero_constants.results.WORKFLOW_UUID_OUTPUT


class ReportingBatch(Batch):
    """A batch that reports the ID of its own workflow, like the real script."""

    def __init__(self, workflow_id, rounds=1, code=0):
        super().__init__(rounds, code)
        self.workflow_id = workflow_id

    def getResults(self, timeout):
        results = super().getResults(timeout)
        results[WORKFLOW_UUID] = SimpleNamespace(
            getValue=lambda: self.workflow_id)
        return results


def run_parent(tracker, parent_id, batches, statuses, on_sleep=lambda: None):
    """Run await_batches; ``statuses`` maps a batch workflow ID to its status."""
    node, = source_nodes(BATCHED, {'await_batches'})
    read_status = Mock(side_effect=lambda slurm, wf_id: statuses.get(wf_id))
    annotate = Mock()
    namespace = dict(
        constants=biomero_constants, logger=logging.getLogger('batched'),
        timesleep=SimpleNamespace(sleep=lambda seconds: on_sleep()),
        add_batch_supervisor_metadata_for_batch=annotate,
        read_batch_status=read_status)
    exec(compile(ast.Module(body=[node], type_ignores=[]), str(BATCHED),
                 'exec'), namespace)
    task_ids = {i: tracker.add_task_to_workflow(parent_id, 's', 'v1', [], {})
                for i in batches}
    messages = {'Message': [], 'File_Annotation': []}
    reason = namespace['await_batches'](
        SimpleNamespace(keepAlive=lambda: None),
        SimpleNamespace(workflowTracker=tracker), parent_id, batches,
        task_ids, {i: [i] for i in batches}, list(batches), {}, 'Image',
        messages)
    return SimpleNamespace(reason=reason, tasks=task_failures(tracker, task_ids),
                           messages=messages['Message'], annotate=annotate,
                           read_status=read_status)


# ------------------------------- the parent -------------------------------- #

@pytest.mark.parametrize('status', ['FAILED', 'CANCELLED'])
def test_batch_whose_workflow_did_not_finish_is_failed_despite_return_code_0(
        tracker, parent_id, status):
    run = run_parent(tracker, parent_id, {0: ReportingBatch('b0')},
                     {'b0': status})

    assert run.reason == 'One or more workflow batches failed'
    assert run.tasks == {0: 'Batch failed'}
    assert any('failed!' in message for message in run.messages)
    run.annotate.assert_not_called()


def test_batch_that_completed_after_the_cancel_stays_finished(tracker,
                                                              parent_id):
    batches = {0: ReportingBatch('b0', rounds=2), 1: ReportingBatch('b1', 2)}
    run = run_parent(tracker, parent_id, batches, {'b0': 'DONE', 'b1': 'DONE'},
                     cancel_request(tracker, parent_id))

    assert run.reason is None
    assert run.tasks == {0: None, 1: None}
    assert run.annotate.call_count == 2


def test_cancel_counts_only_the_batches_that_did_not_complete(tracker,
                                                              parent_id):
    batches = {0: ReportingBatch('b0', rounds=2), 1: ReportingBatch('b1', 2)}
    run = run_parent(tracker, parent_id, batches,
                     {'b0': 'DONE', 'b1': 'FAILED'},
                     cancel_request(tracker, parent_id))

    assert run.reason == 'Cancelled: 1 of 2 batches ended without completing'
    assert run.tasks == {0: None, 1: 'Batch cancelled.'}


def test_batch_with_unknown_status_is_judged_by_its_return_code(tracker,
                                                                parent_id):
    batches = {0: ReportingBatch('b0'), 1: ReportingBatch('b1', code=1)}
    run = run_parent(tracker, parent_id, batches, {})

    assert run.reason == 'One or more workflow batches failed'
    assert run.tasks == {0: None, 1: 'Batch failed'}
    # a batch that did not return 0 has no outcome worth reading
    assert [call.args[1] for call in run.read_status.call_args_list] == ['b0']


# --------------------------- the batch and its reader ---------------------- #

def test_runscript_reports_its_workflow_only_as_a_batch():
    runscript, = source_nodes(SOURCE, {'runScript'})
    start, = [n for n in ast.walk(runscript) if isinstance(n, ast.Call)
              and ast.unparse(n.func).endswith('initiate_workflow')]
    reports = [n for n in ast.walk(runscript) if isinstance(n, ast.Call)
               and ast.unparse(n.func) == 'client.setOutput'
               and ast.unparse(n.args[0]) == 'constants.results.WORKFLOW_UUID_OUTPUT']
    report, = reports
    guard, = [n for n in ast.walk(runscript) if isinstance(n, ast.If)
              and report in ast.walk(n)]
    assert ast.unparse(guard.test) == 'parent_wf_id'
    assert report.lineno > start.lineno
    assert ast.unparse(report.args[1]) == 'rstring(str(wf_id))'


def status_reader(track_workflows=True, engine=EngineManager):
    node, = source_nodes(BATCHED, {'read_batch_status'})
    namespace = dict(
        constants=biomero_constants, logger=logging.getLogger('batched'),
        UUID=UUID, Optional=Optional, EngineManager=engine,
        WorkflowProgressView=WorkflowProgressView)
    exec(compile(ast.Module(body=[node], type_ignores=[]), str(BATCHED),
                 'exec'), namespace)
    slurm = SimpleNamespace(track_workflows=track_workflows)
    return lambda given: namespace['read_batch_status'](slurm, given)


def record_status(status):
    workflow_id = uuid4()
    with EngineManager.get_session() as session:
        session.add(WorkflowProgressView(
            workflow_id=workflow_id, status=status, name='batch', user=1,
            start_time=datetime(2026, 12, 1)))
        session.commit()
    return str(workflow_id)


@pytest.mark.parametrize('status', ['DONE', 'FAILED'])
def test_final_status_of_the_reported_workflow_is_read(status):
    assert status_reader()(record_status(status)) == status


def test_status_that_is_not_final_is_unknown():
    assert status_reader()(record_status('RUNNING')) is None


@pytest.mark.parametrize('given', ['not-a-uuid', str(uuid4())])
def test_malformed_or_unknown_workflow_is_unknown(given):
    assert status_reader()(given) is None


def test_status_is_not_read_when_tracking_is_disabled():
    engine = SimpleNamespace(get_session=Mock())
    reader = status_reader(track_workflows=False, engine=engine)
    assert reader(record_status('DONE')) is None
    engine.get_session.assert_not_called()


def test_failing_read_is_unknown_and_not_raised():
    engine = SimpleNamespace(get_session=Mock(side_effect=RuntimeError('db')))
    assert status_reader(engine=engine)(record_status('DONE')) is None
