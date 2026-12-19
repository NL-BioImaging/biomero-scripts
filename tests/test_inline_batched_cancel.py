"""An inline batched run stops when its parent workflow is cancelled.

The parent passes its ID to every batch; a batch turns the parent's cancel
into a cancel of its own run, and the parent waits for the batches and ends
cancelled. These tests run the real source functions against a real tracker.
"""
import ast
import logging
from types import SimpleNamespace
from unittest.mock import Mock
from uuid import UUID, uuid4

import pytest
from eventsourcing.application import AggregateNotFoundError

import test_detached_resume_cancel as detached
from test_detached_resume_cancel import (  # noqa: F401 (fixtures)
    SOURCE, add_task, biomero_constants, pipeline_namespace, run_pipeline,
    tracker, tracking_database, workflow_id)
from test_batched_launcher_and_cancel_script import BATCHED, source_nodes

if 'parent_wf_id' not in SOURCE.read_text(encoding='utf-8'):
    pytest.skip('Source has no inline batched cancel yet',
                allow_module_level=True)

PARENT_ID_KEY = biomero_constants.conversion.PARENT_WORKFLOW_ID
USER = 1  # the owner of the workflow_id fixture


@pytest.fixture
def parent_id(tracker):
    return tracker.initiate_workflow('batched', '', user=USER, group=2)


def run_child(tracker, workflow_id, parent_id, poll=None):
    names, slurm, export, _, import_results = pipeline_namespace(tracker)
    if poll:
        names['poll_slurm_jobs'] = poll
    client = SimpleNamespace(getInput=lambda name: True)
    message = names['execute_workflow_pipeline'](
        client, SimpleNamespace(keepAlive=lambda: None), slurm, workflow_id,
        [detached.WORKFLOW], {}, {detached.WORKFLOW: {}},
        {detached.WORKFLOW: {}}, '', 3, True, '0.4',
        zipfile='input-folder', parent_wf_id=parent_id)
    return message, slurm, export, import_results


def last_event(tracker, wf_id):
    return tracker.recorder.select_events(wf_id)[-1].topic.rsplit('.', 1)[-1]


# ------------------------------- the child -------------------------------- #

def test_child_of_a_cancelled_parent_does_no_work_and_cancels_itself(
        tracker, workflow_id, parent_id):
    tracker.request_workflow_cancel(parent_id, 'user asked')

    message, slurm, export, _ = run_child(tracker, workflow_id, parent_id)

    export.assert_not_called()
    slurm.cancel_slurm_jobs.assert_called_once_with([])
    assert tracker.is_workflow_cancel_requested(workflow_id)
    assert f'Parent {parent_id} cancelled' in message
    assert last_event(tracker, workflow_id) == 'WorkflowFailed'


def test_child_cancels_its_slurm_job_when_the_parent_is_cancelled_meanwhile(
        tracker, workflow_id, parent_id):
    polls = []

    def poll(slurm_client, job_ids):
        polls.append(job_ids)
        assert len(polls) == 1, 'the run kept polling after the cancel'
        tracker.request_workflow_cancel(parent_id, 'user asked')
        return {42: 'RUNNING'}

    message, slurm, _, import_results = run_child(
        tracker, workflow_id, parent_id, poll=Mock(side_effect=poll))

    slurm.cancel_slurm_jobs.assert_called_once_with([42])
    import_results.assert_not_called()
    assert f'Parent {parent_id} cancelled' in message


def test_child_of_a_running_parent_runs_to_the_end(tracker, workflow_id,
                                                   parent_id):
    _, slurm, export, import_results = run_child(
        tracker, workflow_id, parent_id,
        poll=Mock(return_value={42: 'COMPLETED'}))

    export.assert_called_once()
    import_results.assert_called_once()
    slurm.cancel_slurm_jobs.assert_not_called()
    assert not tracker.is_workflow_cancel_requested(workflow_id)


def test_child_without_a_parent_never_reads_one(tracker, workflow_id):
    tracker.is_workflow_cancel_requested = Mock(return_value=False)
    _, slurm, _, _ = run_child(tracker, workflow_id, None,
                               poll=Mock(return_value={42: 'COMPLETED'}))
    # only the child's own cancel flag is read, never a parent's
    assert {call.args[0] for call in
            tracker.is_workflow_cancel_requested.call_args_list} <= {
                workflow_id}


# --------------------------- the parent ID input --------------------------- #

def parent_id_reader(tracker, track_workflows=True):
    node, = source_nodes(SOURCE, {'read_parent_workflow_id'})
    namespace = dict(
        constants=biomero_constants, logger=logging.getLogger('runner'),
        unwrap=lambda value: value, UUID=UUID, Optional=None,
        AggregateNotFoundError=AggregateNotFoundError)
    exec(compile(ast.Module(body=[node], type_ignores=[]), str(SOURCE),
                 'exec'), namespace)
    slurm = SimpleNamespace(
        track_workflows=track_workflows,
        get_workflow=lambda given: tracker.repository.get(UUID(str(given))))
    return lambda given, user=USER: namespace['read_parent_workflow_id'](
        SimpleNamespace(getInput=lambda name: given), slurm, user)


def test_parent_id_of_the_callers_workflow_is_read(tracker, parent_id):
    assert parent_id_reader(tracker)(str(parent_id)) == parent_id


def test_empty_parent_id_means_no_parent(tracker):
    assert parent_id_reader(tracker)('') is None


def test_parent_id_is_ignored_when_tracking_is_disabled(tracker, parent_id):
    # the no-op tracker has no repository to look the parent up in
    assert parent_id_reader(tracker, track_workflows=False)(
        str(parent_id)) is None


def test_runscript_passes_the_parent_id_to_the_pipeline():
    runscript, = source_nodes(SOURCE, {'runScript'})
    source = ast.unparse(runscript)
    assert 'parent_wf_id = read_parent_workflow_id(client, slurmClient, user)' in source
    pipeline_call, = [n for n in ast.walk(runscript)
                      if isinstance(n, ast.Call)
                      and ast.unparse(n.func) == 'execute_workflow_pipeline']
    assert 'parent_wf_id=parent_wf_id' in [ast.unparse(k)
                                           for k in pipeline_call.keywords]


def test_other_users_unknown_and_malformed_ids_give_the_same_error(
        tracker, parent_id):
    read = parent_id_reader(tracker)
    messages = set()
    for given, user in [(str(parent_id), USER + 1), (str(uuid4()), USER),
                        ('not-a-uuid', USER)]:
        with pytest.raises(ValueError) as error:
            read(given, user)
        messages.add(str(error.value))
    assert len(messages) == 1


# ------------------------------- the parent -------------------------------- #

class Batch:
    """A batch's OMERO process: running for ``rounds`` polls, then ``code``."""

    def __init__(self, rounds, code=0):
        self.rounds, self.code = rounds, code

    def poll(self):
        self.rounds -= 1
        if self.rounds > 0:
            return None
        return SimpleNamespace(getValue=lambda: self.code)

    def getResults(self, timeout):
        return {biomero_constants.results.MESSAGE_OUTPUT:
                SimpleNamespace(getValue=lambda: 'out. ')}

    def close(self, wait):
        pass


def wait_for_batches(tracker, parent_id, batches, on_sleep=lambda: None):
    node, = source_nodes(BATCHED, {'await_batches'})
    namespace = dict(
        constants=biomero_constants, logger=logging.getLogger('batched'),
        timesleep=SimpleNamespace(sleep=lambda seconds: on_sleep()),
        add_batch_supervisor_metadata_for_batch=Mock())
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
    return reason, task_ids, messages['Message']


def cancel_request(tracker, parent_id):
    def cancel():
        tracker.request_workflow_cancel(parent_id, 'asked')
    return cancel


def task_failures(tracker, task_ids):
    outcomes = {}
    for i, task_id in task_ids.items():
        task = tracker.repository.get(task_id)
        outcomes[i] = task.result_message if task.failed else None
    return outcomes


def test_batches_ending_after_the_cancel_are_cancelled_and_fail_the_parent(
        tracker, parent_id):
    cancel = cancel_request(tracker, parent_id)
    reason, task_ids, messages = wait_for_batches(
        tracker, parent_id, {0: Batch(2), 1: Batch(2, code=1)}, cancel)

    assert reason == 'Cancelled: 2 of 2 batches ended without completing'
    assert task_failures(tracker, task_ids) == {0: 'Batch cancelled.',
                                                1: 'Batch cancelled.'}
    assert any('cancelled.' in message for message in messages)


def test_batch_that_ended_before_the_cancel_still_completes(tracker,
                                                            parent_id):
    cancel = cancel_request(tracker, parent_id)
    reason, task_ids, _ = wait_for_batches(
        tracker, parent_id, {0: Batch(1), 1: Batch(2)}, cancel)

    assert reason == 'Cancelled: 1 of 2 batches ended without completing'
    assert task_failures(tracker, task_ids) == {0: None,
                                                1: 'Batch cancelled.'}


def test_batch_that_failed_before_the_cancel_counts_as_not_completed(
        tracker, parent_id):
    reason, _, _ = wait_for_batches(
        tracker, parent_id, {0: Batch(1, code=1), 1: Batch(2)},
        cancel_request(tracker, parent_id))

    assert reason == 'Cancelled: 2 of 2 batches ended without completing'


def test_cancel_after_every_batch_ended_leaves_the_parent_complete(
        tracker, parent_id):
    cancel_late = cancel_request(tracker, parent_id)
    reason, _, _ = wait_for_batches(
        tracker, parent_id, {0: Batch(1), 1: Batch(1)}, cancel_late)

    assert reason is None


def test_without_a_cancel_the_outcomes_are_as_before(tracker, parent_id):
    reason, task_ids, _ = wait_for_batches(
        tracker, parent_id, {0: Batch(1), 1: Batch(1, code=1)})

    assert reason == 'One or more workflow batches failed'
    assert task_failures(tracker, task_ids) == {0: None, 1: 'Batch failed'}


def inline_batch_inputs_assignment():
    tree = ast.parse(BATCHED.read_text(encoding='utf-8'))
    runscript, = [n for n in tree.body
                  if isinstance(n, ast.FunctionDef) and n.name == 'runScript']
    lines = {}
    for node in ast.walk(runscript):
        if (isinstance(node, ast.Assign) and ast.unparse(node.targets[0])
                == 'inputs[constants.conversion.PARENT_WORKFLOW_ID]'):
            lines['assign'] = node.lineno
        if isinstance(node, ast.If) and 'detached_mode_enabled' in (
                ast.unparse(node.test)):
            lines['detached_end'] = node.end_lineno
        if (isinstance(node, ast.Call) and ast.unparse(node.func) ==
                'svc.runScript'):
            lines['start'] = node.lineno
    return lines


def test_parent_passes_its_id_to_inline_batches_only():
    """The ID is set after the detached hand-over and before the batches start,
    so the detached launcher params never carry it."""
    lines = inline_batch_inputs_assignment()
    assert lines['detached_end'] < lines['assign'] < lines['start']
