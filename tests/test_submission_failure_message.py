"""A failed workflow shows a short sentence, not the sbatch command or error.

The Message output of the run scripts is shown to every user. Only text
written for the user (``UserError``) goes out as is; the command, the
scheduler's output and any other exception text stay in the log
(biomero-scripts#188).
"""
import ast
import logging
import os
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock
from uuid import uuid4

import pytest
from invoke.exceptions import UnexpectedExit
from invoke.runners import Result
from paramiko import SSHException

from biomero import constants

# omero-py is not a harness dependency: the run script only needs these two
# helpers, and the tests pass plain strings through them.
rstring = unwrap = lambda value: value

ROOT = Path(os.environ.get('BIOMERO_SCRIPTS_ROOT', Path(__file__).parents[1]))
RUN = ROOT / '__workflows' / 'SLURM_Run_Workflow.py'
BATCHED = ROOT / '__workflows' / 'SLURM_Run_Workflow_Batched.py'

if 'SUBMISSION_REFUSED_MESSAGE' not in RUN.read_text(encoding='utf-8'):
    pytest.skip('Source does not shorten failure messages yet',
                allow_module_level=True)

NEEDED = ('SUBMISSION_REFUSED_MESSAGE', 'SUBMISSION_FAILED_MESSAGE',
          'WORKFLOW_FAILED_MESSAGE', 'JOB_SCRIPT_MISSING_MESSAGE',
          'UserError', 'submission_failure_message', 'failure_message',
          'read_hpc_command', 'run_workflow')
RAW = ('MARKER-CMD', 'MARKER-ERR', 'MARKER')


def load():
    """Execute the module-level names this feature needs, from the source."""
    body = []
    for node in ast.parse(RUN.read_text(encoding='utf-8')).body:
        if isinstance(node, (ast.FunctionDef, ast.ClassDef)):
            names = [node.name]
        elif isinstance(node, ast.Assign):
            names = [t.id for t in node.targets if isinstance(t, ast.Name)]
        else:
            continue
        if any(name in NEEDED for name in names):
            body.append(node)
    namespace = dict(
        constants=constants, unwrap=unwrap, UnexpectedExit=UnexpectedExit,
        SSHException=SSHException, inspect=__import__('inspect'),
        logger=logging.getLogger('run-workflow-under-test'),
        Optional=__import__('typing').Optional, UUID=__import__('uuid').UUID,
        Any=object, Dict=dict, Tuple=tuple)
    exec(compile(ast.Module(body=body, type_ignores=[]), str(RUN), 'exec'),
         namespace)
    return SimpleNamespace(**namespace)


@pytest.fixture(scope='module')
def run():
    return load()


def refusal(exited=constants.SUBMISSION_REJECTED_EXIT_CODE):
    return UnexpectedExit(Result(command='MARKER-CMD', stderr='MARKER-ERR',
                                 exited=exited))


def test_core_reports_a_refusal_with_exit_code_201():
    assert constants.SUBMISSION_REJECTED_EXIT_CODE == 201


def test_a_scheduler_refusal_gets_the_refused_sentence(run):
    assert (run.submission_failure_message(refusal())
            == run.SUBMISSION_REFUSED_MESSAGE)


@pytest.mark.parametrize('error', [refusal(exited=1), RuntimeError('MARKER')],
                         ids=['other-exit-code', 'other-exception'])
def test_any_other_submission_failure_gets_the_generic_sentence(run, error):
    assert (run.submission_failure_message(error)
            == run.SUBMISSION_FAILED_MESSAGE)


def test_no_submission_sentence_holds_the_command_or_its_output(run):
    for error in (refusal(), refusal(exited=1), RuntimeError('MARKER')):
        message = run.submission_failure_message(error)
        assert not any(raw in message for raw in RAW)


def test_the_refused_sentence_is_the_contract_with_omero_biomero(run):
    # OMERO.biomero matches this text (workflow_history.FAILURE_REASONS).
    assert run.SUBMISSION_REFUSED_MESSAGE.startswith(
        'The cluster refused the job')


def submit(run, error):
    """Call run_workflow with a client whose submission raises ``error``."""
    slurm = Mock()
    slurm.slurm_model_jobs = {}
    slurm.slurm_script_path = '/data/scripts'
    slurm.run.return_value = SimpleNamespace(exited=0)
    slurm.run_workflow.side_effect = error
    client = Mock()
    client.getInput.return_value = rstring('1.0')
    return run.run_workflow(
        slurm, {}, {}, client, Mock(), 'Uploaded. ', 'input.zip',
        'user@example.org', 'Cellpose', uuid4())


def test_a_refused_submission_raises_the_refused_sentence(run):
    original = refusal()
    with pytest.raises(ValueError) as raised:
        submit(run, original)
    assert type(raised.value).__name__ == 'UserError'
    assert str(raised.value) == run.SUBMISSION_REFUSED_MESSAGE
    assert raised.value.__cause__ is original
    assert not any(raw in str(raised.value) for raw in RAW)


def test_another_submission_error_raises_the_generic_sentence(run):
    with pytest.raises(ValueError) as raised:
        submit(run, RuntimeError('MARKER'))
    assert str(raised.value) == run.SUBMISSION_FAILED_MESSAGE


def test_the_submission_details_go_to_the_log_with_the_traceback(run, caplog):
    with caplog.at_level(logging.ERROR, logger='run-workflow-under-test'):
        with pytest.raises(ValueError):
            submit(run, refusal())
    record, = [r for r in caplog.records if r.exc_info]
    assert 'MARKER-CMD' in record.getMessage() + repr(record.exc_info[1])


def test_a_missing_job_script_raises_the_fixed_sentence_and_logs_the_path(
        run, caplog):
    slurm = Mock()
    slurm.slurm_model_jobs = {}
    slurm.slurm_script_path = '/data/scripts'
    slurm.run.return_value = SimpleNamespace(exited=1)
    client = Mock()
    client.getInput.return_value = rstring('1.0')
    with caplog.at_level(logging.ERROR, logger='run-workflow-under-test'):
        with pytest.raises(ValueError) as raised:
            run.run_workflow(slurm, {}, {}, client, Mock(), '', 'in.zip',
                             'a@b.c', 'Cellpose', uuid4())
    assert str(raised.value) == run.JOB_SCRIPT_MISSING_MESSAGE
    assert '/data/scripts/jobs/Cellpose.sh' in caplog.text
    assert '/data/scripts' not in str(raised.value)
    slurm.run_workflow.assert_not_called()


def test_the_text_of_a_user_error_is_shown_as_is(run):
    assert run.failure_message(run.UserError('x'), None) == 'x'


def test_any_other_exception_gets_the_fixed_sentence_without_its_text(run):
    message = run.failure_message(RuntimeError('MARKER'), None)
    assert message == run.WORKFLOW_FAILED_MESSAGE
    assert 'MARKER' not in message


def test_a_plain_value_error_is_not_user_text(run):
    # Only UserError is written for the user; any other ValueError can hold
    # paths or commands.
    message = run.failure_message(ValueError('MARKER'), None)
    assert message == run.WORKFLOW_FAILED_MESSAGE


def test_a_user_error_inside_run_workflow_is_not_turned_into_a_submission_failure(run):
    class Attached(run.UserError):
        pass
    with pytest.raises(ValueError) as raised:
        submit(run, Attached('Required file attachment has no annotation ID'))
    assert str(raised.value) == 'Required file attachment has no annotation ID'


def test_the_run_script_handler_sets_the_message_from_failure_message():
    tree = ast.parse(RUN.read_text(encoding='utf-8'))
    handler = [n for n in ast.walk(tree) if isinstance(n, ast.ExceptHandler)
               and n.name == 'e' and any(
                   isinstance(c, ast.Call) and getattr(c.func, 'id', '') == 'failure_message'
                   for c in ast.walk(n))]
    assert len(handler) == 1
    assert 'fail_workflow' in ast.unparse(handler[0])


def test_the_workflow_id_ends_the_message(run):
    wf_id = uuid4()
    for error in (run.UserError('x'), RuntimeError('MARKER')):
        assert run.failure_message(error, wf_id).endswith(
            f' Workflow ID: {wf_id}.')


def test_a_user_error_is_a_value_error(run):
    # Callers and tests that catch ValueError keep working.
    assert issubclass(run.UserError, ValueError)


def message_arguments(path):
    """Yield (line, argument) of every setOutput(<Message output>, argument)."""
    tree = ast.parse(path.read_text(encoding='utf-8'))
    for node in ast.walk(tree):
        if (isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)
                and node.func.attr == 'setOutput' and len(node.args) == 2
                and ast.unparse(node.args[0]).endswith('MESSAGE_OUTPUT')):
            yield node.lineno, node.args[1]


def caught_names(path):
    tree = ast.parse(path.read_text(encoding='utf-8'))
    return {n.name for n in ast.walk(tree)
            if isinstance(n, ast.ExceptHandler) and n.name}


@pytest.mark.parametrize('path', [pytest.param(RUN, id='run_workflow'),
                                  pytest.param(BATCHED, id='batched')])
def test_no_caught_exception_is_written_into_the_message(path):
    caught = caught_names(path)
    leaks = []
    for line, argument in message_arguments(path):
        for node in ast.walk(argument):
            formatted = isinstance(node, ast.FormattedValue)
            converted = (isinstance(node, ast.Call)
                         and getattr(node.func, 'id', '') in ('str', 'repr'))
            inner = node.value if formatted else (
                node.args[0] if converted and node.args else None)
            if inner is not None and any(
                    isinstance(n, ast.Name) and n.id in caught
                    for n in ast.walk(inner)):
                leaks.append(line)
    assert not leaks, f'{path.name} line(s) {leaks}'
