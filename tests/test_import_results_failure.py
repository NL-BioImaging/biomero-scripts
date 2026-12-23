"""A failed importer result import fails the task with a short message.

``SLURM_Import_Results.py`` used to put all progress text and the repr of the
error into the Message output. Now the user gets a fixed sentence and the
workflow ID, the details stay in the script log, and text that was written for
the user (``UserError``) passes through unchanged (biomero-scripts#199).
"""
import ast
import logging
import os
import uuid
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

ROOT = Path(os.environ.get('BIOMERO_SCRIPTS_ROOT', Path(__file__).parents[1]))
SCRIPT = ROOT / '_data' / 'SLURM_Import_Results.py'
GET_RESULTS = ROOT / '_data' / 'SLURM_Get_Results.py'

if 'IMPORT_FAILED_MESSAGE' not in SCRIPT.read_text(encoding='utf-8'):
    pytest.skip('Source does not shorten the importer failure message yet',
                allow_module_level=True)


class Names:
    def __getattr__(self, name):
        return name


constants = SimpleNamespace(results=Names(), workflow_status=Names())
SECRET = 'MARKER-RAW-ERROR /srv/private/path'
WF_ID = str(uuid.uuid4())


def source_sentence(path):
    """The failure sentence as written in the script, so wording can change."""
    for node in ast.parse(path.read_text(encoding='utf-8')).body:
        if (isinstance(node, ast.Assign) and any(
                isinstance(t, ast.Name) and t.id == 'IMPORT_FAILED_MESSAGE'
                for t in node.targets)):
            return ast.literal_eval(node.value)
    raise AssertionError('IMPORT_FAILED_MESSAGE not found in ' + str(path))


SENTENCE = source_sentence(SCRIPT)
assert SENTENCE.startswith('The results could not be imported into OMERO.')
NEEDED = {'IMPORT_FAILED_MESSAGE', 'import_failure_message', 'failure_output',
          'UserError', 'ResultFinalizationBusy', '_skip_import_without_images'}


def parse(path):
    return ast.parse(path.read_text(encoding='utf-8'))


def definitions(tree, names):
    found = {}
    for node in tree.body:
        if isinstance(node, (ast.FunctionDef, ast.ClassDef)):
            key = [node.name]
        elif isinstance(node, ast.Assign):
            key = [t.id for t in node.targets if isinstance(t, ast.Name)]
        else:
            continue
        for name in key:
            if name in names:
                found[name] = node
    return found


def load(names=NEEDED):
    body = list(definitions(parse(SCRIPT), names).values())
    namespace = dict(logger=logging.getLogger('import-results-under-test'))
    exec(compile(ast.Module(body=body, type_ignores=[]), str(SCRIPT), 'exec'),
         namespace)
    return namespace


def handler_body():
    """The statements of ``except BaseException`` in runScript."""
    run_script = definitions(parse(SCRIPT), {'runScript'})['runScript']
    handlers = [h for node in ast.walk(run_script)
                if isinstance(node, ast.Try) for h in node.handlers
                if isinstance(h.type, ast.Name) and h.type.id == 'BaseException']
    assert len(handlers) == 1
    return handlers[0].body


def run_handler(error, tracked=True, message='progress', wf_id=WF_ID):
    """Run the real handler body; the OMERO and Slurm edges are fakes.

    ``error`` is an exception, or ``(class name, text)`` of one of the script's
    own classes, which must come from the namespace the handler runs in.
    """
    args = ('e', 'message', 'wf_id', 'client', 'slurmClient', 'task_id',
            'log_uploaded', 'log_to_upload', 'log_file', '_log_targets',
            'projects', 'slurm_job_id', 'conn')
    function = ast.parse(f'def handle({", ".join(args)}): pass').body[0]
    function.body = handler_body()
    tree = ast.fix_missing_locations(ast.Module(body=[function], type_ignores=[]))
    namespace = load()
    outputs = {}
    client = SimpleNamespace(
        setOutput=lambda name, value: outputs.__setitem__(name, value))
    tracker = Mock()
    slurm = SimpleNamespace(track_workflows=tracked, workflowTracker=tracker)
    namespace.update(constants=constants, rstring=lambda value: value,
                     upload_log_to_omero=Mock(), resolve_log_fallback_target=Mock())
    exec(compile(tree, str(SCRIPT), 'exec'), namespace)
    if isinstance(error, tuple):
        error = namespace[error[0]](error[1])
    raised = None
    try:
        namespace['handle'](error, message, wf_id, client, slurm,
                            uuid.uuid4(), True, None, None, [], [], '7', None)
    except BaseException as caught:  # the handler re-raises to show a red X
        raised = caught
    return SimpleNamespace(raised=raised, tracker=tracker, outputs=outputs,
                           message=outputs.get(constants.results.MESSAGE_OUTPUT))


def test_the_failure_text_is_identical_to_get_results():
    if 'IMPORT_FAILED_MESSAGE' not in GET_RESULTS.read_text(encoding='utf-8'):
        pytest.skip('SLURM_Get_Results.py has no shortened failure message yet')
    names = {'IMPORT_FAILED_MESSAGE', 'import_failure_message'}
    ours = definitions(parse(SCRIPT), names)
    theirs = definitions(parse(GET_RESULTS), names)

    assert set(ours) == set(theirs) == names
    for name in names:
        assert ast.dump(ours[name]) == ast.dump(theirs[name]), name


def test_an_unexpected_error_gets_the_fixed_sentence_and_workflow_id():
    failure_output = load()['failure_output']

    assert failure_output(RuntimeError(SECRET), WF_ID) == (
        f'FAILED: {SENTENCE} Workflow ID: {WF_ID}.')
    assert failure_output(ValueError(SECRET), None) == f'FAILED: {SENTENCE}'


def test_a_user_error_passes_its_own_text_through():
    namespace = load()
    error = namespace['UserError']('Write access check failed for /data')

    assert isinstance(error, RuntimeError)
    assert namespace['failure_output'](error, WF_ID) == (
        f'FAILED: Write access check failed for /data Workflow ID: {WF_ID}.')
    assert namespace['failure_output'](error, None) == (
        'FAILED: Write access check failed for /data')


def test_the_handler_sets_the_fixed_message_without_the_raw_error(caplog):
    error = RuntimeError(SECRET)
    with caplog.at_level(logging.DEBUG):
        result = run_handler(error, message=f'\nprogress {SECRET}')

    assert result.raised is error
    assert result.message == f'FAILED: {SENTENCE} Workflow ID: {WF_ID}.'
    assert 'MARKER' not in result.message
    assert 'progress' not in result.message
    errors = [r for r in caplog.records
              if r.levelno >= logging.ERROR and r.exc_info]
    assert errors and SECRET in errors[-1].getMessage()
    assert 'progress' in errors[-1].getMessage()
    result.tracker.fail_task.assert_called_once()


def test_the_handler_keeps_a_user_error_readable():
    result = run_handler(('UserError', 'Write access is missing on /data'))

    assert type(result.raised).__name__ == 'UserError'
    assert result.message == (
        f'FAILED: Write access is missing on /data Workflow ID: {WF_ID}.')


def test_a_busy_finalizer_does_not_fail_the_task():
    result = run_handler(('ResultFinalizationBusy', 'busy'))

    result.tracker.fail_task.assert_not_called()
    assert result.message.startswith(f'FAILED: {SENTENCE}')


def test_the_no_images_failure_keeps_the_phrase_omero_biomero_matches():
    namespace = load()
    with pytest.raises(namespace['UserError']) as caught:
        namespace['_skip_import_without_images']('/results', False)

    message = namespace['failure_output'](caught.value, WF_ID)
    # OMERO.biomero FAILURE_REASONS "no_image_results" matches this phrase.
    assert 'No image results found to import' in message
    assert 'MARKER' not in message


def test_the_dry_run_write_check_raises_its_own_text():
    run_script = definitions(parse(SCRIPT), {'runScript'})['runScript']
    raises = [n for n in ast.walk(run_script) if isinstance(n, ast.Raise)
              and isinstance(n.exc, ast.Call)
              and getattr(n.exc.func, 'id', '') == 'UserError'
              and ast.unparse(n.exc.args[0]) == 'result_message']

    assert len(raises) == 1


def test_no_orders_for_the_results_raises_a_user_error():
    function = definitions(
        parse(SCRIPT), {'_process_importer_workflow_locked'}
    )['_process_importer_workflow_locked']
    raises = [n for n in ast.walk(function) if isinstance(n, ast.Raise)
              and isinstance(n.exc, ast.Call)
              and getattr(n.exc.func, 'id', '') == 'UserError'
              and 'No image files found' in ast.unparse(n.exc.args[0])]

    assert len(raises) == 1
