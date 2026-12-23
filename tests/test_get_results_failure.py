"""A failed classic result import fails the task with a short message.

``SLURM_Get_Results.py`` used to swallow any error of the import itself into
the Message output, so the workflow ended DONE with results missing. Now the
error reaches the outer handler: the user gets a fixed sentence and the
workflow ID, the details stay in the script log, and nothing is removed from
the cluster. A job log that cannot be attached and a failed cleanup after a
complete import are only notes (biomero-scripts#196).
"""
import ast
import logging
import os
import uuid
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from biomero import constants

ROOT = Path(os.environ.get('BIOMERO_SCRIPTS_ROOT', Path(__file__).parents[1]))
SCRIPT = ROOT / '_data' / 'SLURM_Get_Results.py'

if 'IMPORT_FAILED_MESSAGE' not in SCRIPT.read_text(encoding='utf-8'):
    pytest.skip('Source does not fail a broken result import yet',
                allow_module_level=True)

NEEDED = ('runScript', 'import_failure_message', 'IMPORT_FAILED_MESSAGE',
          'LOG_NOT_UPLOADED_NOTE', 'CLEANUP_FAILED_NOTE')
# Position of the message among the arguments of the helpers that return it.
MESSAGE_ARGUMENT = {
    'unzip_zip_locally': 0, 'upload_contents_to_omero': 3,
    'attach_provenance_csv': 2, 'upload_zip_to_omero': 2,
    'upload_log_to_omero': 2, 'cleanup_tmp_files_locally': 0}
SECRET = 'MARKER-RAW-ERROR /srv/private/path'
WF_ID = str(uuid.uuid4())
SENTENCE = 'The results could not be imported into OMERO.'


def source_sentence(path):
    """The failure sentence as written in the script, so wording can change."""
    for node in ast.parse(path.read_text(encoding='utf-8')).body:
        if (isinstance(node, ast.Assign) and any(
                isinstance(t, ast.Name) and t.id == 'IMPORT_FAILED_MESSAGE'
                for t in node.targets)):
            return ast.literal_eval(node.value)
    raise AssertionError('IMPORT_FAILED_MESSAGE not found in ' + str(path))


FULL_SENTENCE = source_sentence(SCRIPT)
assert FULL_SENTENCE.startswith(SENTENCE)


class FakeClient:
    """The script client: inputs in, Message out."""

    def __init__(self, cleanup=True):
        self.inputs = {
            constants.results.OUTPUT_COMPLETED_JOB: True,
            constants.results.OUTPUT_SLURM_JOB_ID: '7',
            constants.results.WORKFLOW_UUID: WF_ID,
            constants.CLEANUP: cleanup,
        }
        self.outputs = {}
        self.closed = False

    def getInputs(self, unwrap=False):
        return dict(self.inputs)

    def getInput(self, name):
        return self.inputs.get(name)

    def setOutput(self, name, value):
        self.outputs[name] = value

    def closeSession(self):
        self.closed = True


class FakeSlurm:
    """The Slurm side of a finished job; each step can be made to fail."""

    track_workflows = False

    def __init__(self, zip_ok=True, data_location='/data/out'):
        self.calls = []
        self.zip_ok = zip_ok
        self.data_location = data_location
        self.fail = {}

    def __enter__(self):
        return self

    def __exit__(self, *exc_info):
        return False

    def _step(self, name, result=None):
        self.calls.append(name)
        if name in self.fail:
            raise self.fail[name]
        return result

    def list_completed_jobs(self):
        return []

    def check_job_status(self, job_ids):
        return None, SimpleNamespace(stdout='COMPLETED')

    def get_logfile_from_slurm(self, job_id):
        return self._step('get_logfile_from_slurm',
                          ('/tmp/local', 'omero-7.log', SimpleNamespace()))

    def extract_data_location_from_log(self, job_id):
        return self._step('extract_data_location_from_log',
                          self.data_location)

    def zip_data_on_slurm_server(self, data_location, filename):
        return self._step('zip', SimpleNamespace(
            ok=self.zip_ok, stdout='', stderr='MARKER zip stderr'))

    def copy_zip_locally(self, local, remote):
        return self._step('copy_zip_locally', 'copied')

    def cleanup_tmp_files(self, job_id, filename, data_location):
        return self._step('cleanup_tmp_files', 'cleaned')


def load_run_script(slurm, client, gateway_error=None):
    """Execute the real runScript with fakes at the OMERO and Slurm edges."""
    tree = ast.parse(SCRIPT.read_text(encoding='utf-8'))
    body = []
    for node in tree.body:
        if isinstance(node, ast.FunctionDef):
            names = [node.name]
        elif isinstance(node, ast.Assign):
            names = [t.id for t in node.targets if isinstance(t, ast.Name)]
        else:
            continue
        if any(name in NEEDED for name in names):
            body.append(node)
    calls = []

    def stub(name, result=None):
        def call(*args, **kwargs):
            calls.append(name)
            if name in fail_steps:
                raise fail_steps[name]
            # The helpers that extend the message return it.
            return args[MESSAGE_ARGUMENT[name]] if name in MESSAGE_ARGUMENT \
                else result
        return call

    fail_steps = {}
    namespace = dict(
        __name__='get_results_under_test', uuid=uuid, VERSION='test', constants=constants,
        logger=logging.getLogger('get-results-under-test'),
        omero=SimpleNamespace(constants=SimpleNamespace(
            namespaces=SimpleNamespace(NSDYNAMIC='dynamic'))),
        scripts=Mock(client=Mock(return_value=client)),
        rstring=lambda value: value, unwrap=lambda value: value,
        rlong=int, rbool=bool, rlist=list, wrap=lambda value: value,
        BlitzGateway=(Mock(side_effect=gateway_error) if gateway_error
                      else Mock(return_value=object())),
        SlurmClient=SimpleNamespace(from_config=lambda: slurm),
        getUserProjects=lambda: [], getUserPlates=lambda: [],
        getUserDatasets=lambda: [],
        resolve_workflow_id=lambda script_wf_id, slurm_client, job_id:
            script_wf_id,
        resolve_log_fallback_target=lambda *args: [],
        get_images_by_ids=lambda conn, ids: [],
        create_metadata_csv=stub('create_metadata_csv', []),
        **{name: stub(name) for name in (
            'unzip_zip_locally', 'upload_contents_to_omero',
            'attach_provenance_csv', 'upload_zip_to_omero',
            'upload_log_to_omero', 'cleanup_tmp_files_locally')})
    exec(compile(ast.Module(body=body, type_ignores=[]), str(SCRIPT), 'exec'),
         namespace)
    namespace['fail_steps'] = fail_steps
    namespace['calls'] = calls
    return namespace


def run(fail=None, cleanup=True, zip_ok=True, data_location='/data/out',
        slurm_fail=None, gateway_error=None):
    slurm = FakeSlurm(zip_ok=zip_ok, data_location=data_location)
    slurm.fail.update(slurm_fail or {})
    client = FakeClient(cleanup=cleanup)
    namespace = load_run_script(slurm, client, gateway_error)
    namespace['fail_steps'].update(fail or {})
    error = None
    try:
        namespace['runScript']()
    except Exception as caught:  # the script re-raises to show a red X
        error = caught
    message = client.outputs.get(constants.results.MESSAGE_OUTPUT)
    return SimpleNamespace(slurm=slurm, client=client, error=error,
                           message=message, calls=namespace['calls'])


FAILING_STEPS = [
    pytest.param({}, {'get_logfile_from_slurm': RuntimeError(SECRET)},
                 id='log-copy'),
    pytest.param({}, {'copy_zip_locally': RuntimeError(SECRET)},
                 id='zip-copy'),
    pytest.param({'unzip_zip_locally': RuntimeError(SECRET)}, {},
                 id='unzip'),
    pytest.param({'create_metadata_csv': RuntimeError(SECRET)}, {},
                 id='metadata'),
    pytest.param({'upload_contents_to_omero': RuntimeError(SECRET)}, {},
                 id='upload'),
]


@pytest.mark.parametrize('fail, slurm_fail', FAILING_STEPS)
def test_a_failed_step_fails_the_task_with_the_fixed_message(
        fail, slurm_fail, caplog):
    with caplog.at_level(logging.DEBUG):
        result = run(fail=fail, slurm_fail=slurm_fail)

    assert isinstance(result.error, RuntimeError)
    assert result.message == (
        f'FAILED: {FULL_SENTENCE} Workflow ID: {WF_ID}.')
    assert 'MARKER' not in result.message
    assert '/srv' not in result.message
    assert 'cleanup_tmp_files' not in result.slurm.calls
    assert result.client.closed


def test_a_failed_import_still_removes_the_local_files():
    result = run(fail={'upload_contents_to_omero': RuntimeError(SECRET)})

    assert 'cleanup_tmp_files_locally' in result.calls


def test_a_failed_import_keeps_the_local_files_when_cleanup_is_off():
    result = run(fail={'upload_contents_to_omero': RuntimeError(SECRET)},
                 cleanup=False)

    assert 'cleanup_tmp_files_locally' not in result.calls
    assert result.message.startswith(f'FAILED: {SENTENCE}')


@pytest.mark.parametrize('fail, slurm_fail', FAILING_STEPS)
def test_the_log_holds_the_error_and_its_traceback(fail, slurm_fail, caplog):
    with caplog.at_level(logging.DEBUG):
        run(fail=fail, slurm_fail=slurm_fail)

    errors = [record for record in caplog.records
              if record.levelno >= logging.ERROR and record.exc_info]
    assert errors
    assert SECRET in str(errors[-1].exc_info[1])


def test_an_archive_that_is_not_ok_fails_the_task():
    result = run(zip_ok=False)

    assert isinstance(result.error, RuntimeError)
    assert result.message.startswith(f'FAILED: {SENTENCE}')
    assert 'MARKER' not in result.message
    assert 'cleanup_tmp_files' not in result.slurm.calls
    assert 'copy_zip_locally' not in result.slurm.calls


@pytest.mark.parametrize('location', [None, ''])
def test_no_data_location_fails_the_task(location):
    result = run(data_location=location)

    assert isinstance(result.error, RuntimeError)
    assert result.message.startswith(f'FAILED: {SENTENCE}')
    assert 'zip' not in result.slurm.calls
    assert 'cleanup_tmp_files' not in result.slurm.calls


def test_an_error_before_the_import_block_keeps_its_own_type():
    result = run(gateway_error=ValueError('no gateway'))

    # Not a NameError for the message or workflow ID the handler uses.
    assert isinstance(result.error, ValueError)
    assert result.message.startswith(f'FAILED: {SENTENCE}')
    assert 'Workflow ID' not in result.message


def test_a_job_log_that_cannot_be_uploaded_is_only_a_note(caplog):
    with caplog.at_level(logging.DEBUG):
        result = run(fail={'upload_log_to_omero': RuntimeError(SECRET)})

    assert result.error is None
    assert not result.message.startswith('FAILED:')
    assert 'job log not uploaded; see the script log' in result.message
    assert 'MARKER' not in result.message
    assert 'upload_contents_to_omero' in result.calls
    assert 'cleanup_tmp_files' in result.slurm.calls
    assert SECRET in caplog.text


def test_a_failed_cluster_cleanup_after_the_import_is_only_a_note(caplog):
    with caplog.at_level(logging.DEBUG):
        result = run(slurm_fail={'cleanup_tmp_files': RuntimeError(SECRET)})

    assert result.error is None
    assert not result.message.startswith('FAILED:')
    assert ('temporary files on the cluster were not removed; '
            'see the script log') in result.message
    assert 'MARKER' not in result.message
    assert SECRET in caplog.text


def test_a_complete_import_succeeds_and_cleans_up():
    result = run()

    assert result.error is None
    assert not result.message.startswith('FAILED:')
    assert 'Succesfully cleaned up tmp files on SLURM' in result.message
    assert result.slurm.calls.count('cleanup_tmp_files') == 1
    assert 'cleanup_tmp_files_locally' in result.calls
    assert result.client.closed
