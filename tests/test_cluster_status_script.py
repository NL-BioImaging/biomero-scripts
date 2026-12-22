"""The cluster check script, and where scripts mark the stored check stale.

``admin/SLURM_Cluster_Status.py`` builds a light client, stores the snapshot
of ``check_cluster`` and prints nothing on success. Slurm Init and the Run
Workflow scripts mark the stored check stale on change events, through core's
``SlurmClient.mark_cluster_check_stale``; core owns that helper and the
tracking database URL lookup and tests them. They need the cluster check of
core (biomero#190), so the module skips until the installed core has it.
"""
import ast
import contextlib
import logging
import os
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import pytest
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

ROOT = Path(os.environ.get('BIOMERO_SCRIPTS_ROOT', Path(__file__).parents[1]))
STATUS = ROOT / 'admin' / 'SLURM_Cluster_Status.py'
RUN_WORKFLOW = ROOT / '__workflows' / 'SLURM_Run_Workflow.py'
BATCHED = ROOT / '__workflows' / 'SLURM_Run_Workflow_Batched.py'
INIT = ROOT / 'admin' / 'SLURM_Init_environment.py'
if not STATUS.exists():
    pytest.skip('Source has no cluster status script',
                allow_module_level=True)

try:
    from biomero import SlurmClient as CoreSlurmClient
    from biomero import database, ssh_recovery
    from biomero.cluster_load import (FAILURE_UNREACHABLE, ClusterSnapshot)
    from biomero.constants import slurm_env
except ImportError:
    pytest.skip('Installed biomero has no cluster check',
                allow_module_level=True)
if not (hasattr(database, 'store_cluster_snapshot')
        and hasattr(CoreSlurmClient, 'read_tracking_database_url')
        and hasattr(CoreSlurmClient, 'mark_cluster_check_stale')):
    pytest.skip('Installed biomero has no cluster check',
                allow_module_level=True)

NOW = datetime(2026, 12, 22, 12, 0, 0, tzinfo=timezone.utc)


def snapshot(reachable=True, failure=None):
    return ClusterSnapshot(
        reachable=reachable, failure=failure,
        versions={'cellpose': ['v1.10.0', 'v1.9.0']} if reachable else {},
        checked_at=NOW)


def load(source, names, **extra):
    """Execute the named top-level functions of a script in a namespace."""
    tree = ast.parse(source.read_text(encoding='utf-8'))
    body = [node for node in tree.body
            if isinstance(node, ast.FunctionDef) and node.name in names]
    assert {node.name for node in body} == set(names)
    namespace = dict(os=os, logger=logging.getLogger('cluster-status-test'),
                     **extra)
    exec(compile(ast.Module(body=body, type_ignores=[]), str(source), 'exec'),
         namespace)
    return namespace


class FakeClient:
    """A light client whose check gives ``result``; remembers its use."""

    def __init__(self, result):
        self.result = result
        self.timeouts = []

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def check_cluster(self, timeout):
        self.timeouts.append(timeout)
        return self.result


def fake_slurm_client(result, ini=None, timeout=7):
    client = FakeClient(result)
    calls = []

    def from_config(configfile='', **kwargs):
        calls.append(dict(configfile=configfile, **kwargs))
        return client

    config = SimpleNamespace(
        get=lambda section, option, fallback=None:
        (ini or {}).get((section, option), fallback))
    def read_tracking_database_url(configfile=''):
        # Core's own lookup, on this test's ini values.
        with patch.object(CoreSlurmClient, 'load_config',
                          return_value=config):
            return CoreSlurmClient.read_tracking_database_url(configfile)

    slurm = SimpleNamespace(
        from_config=from_config,
        read_tracking_database_url=read_tracking_database_url,
        read_cluster_check_settings=lambda configfile='': SimpleNamespace(
            timeout=timeout, interval=60),
        load_config=lambda configfile='': config)
    return slurm, client, calls


@pytest.fixture
def tracking_db(tmp_path, monkeypatch):
    url = f"sqlite:///{(tmp_path / 'tracking.db').as_posix()}"
    monkeypatch.setenv(slurm_env.SQLALCHEMY_URL, url)
    monkeypatch.setenv('PERSISTENCE_MODULE', 'eventsourcing_sqlalchemy')
    yield url
    database.EngineManager.close_engine()


@contextlib.contextmanager
def reading(url):
    engine = create_engine(url)
    session = sessionmaker(bind=engine)()
    try:
        yield session
    finally:
        session.close()
        engine.dispose()


def status_script(result, ini=None, timeout=7):
    slurm, client, calls = fake_slurm_client(result, ini, timeout)
    namespace = load(
        STATUS, ['check_and_store'], SlurmClient=slurm,
        EngineHolder=database.EngineHolder,
        EngineManager=database.EngineManager,
        store_cluster_snapshot=database.store_cluster_snapshot)
    return namespace, client, calls


def test_stores_an_online_check(tracking_db):
    namespace, client, calls = status_script(snapshot())
    namespace['check_and_store']()
    with reading(tracking_db) as session:
        stored = database.read_cluster_snapshot(session)
    assert stored.reachable and stored.failure is None
    assert stored.versions == {'cellpose': ['v1.10.0', 'v1.9.0']}
    assert not stored.stale


def test_stores_an_offline_check_as_a_result_not_an_error(tracking_db):
    namespace, _, _ = status_script(
        snapshot(reachable=False, failure=FAILURE_UNREACHABLE))
    namespace['check_and_store']()
    with reading(tracking_db) as session:
        stored = database.read_cluster_snapshot(session)
    assert not stored.reachable
    assert stored.failure == FAILURE_UNREACHABLE
    assert stored.versions == {}


def test_uses_the_light_client_and_the_configured_timeout(tracking_db):
    namespace, client, calls = status_script(snapshot(), timeout=7)
    namespace['check_and_store']('extra.ini')
    assert calls == [dict(configfile='extra.ini', config_only=True,
                          resolve_workflow_images=False)]
    assert client.timeouts == [7]


def test_storing_ends_the_claim_that_started_the_check(tracking_db):
    with reading(tracking_db) as session:
        assert database.claim_cluster_snapshot_refresh(
            session, min_age=60, claim_ttl=90)
        assert database.cluster_refresh_claimed_at(session) is not None
    namespace, _, _ = status_script(snapshot())
    namespace['check_and_store']()
    with reading(tracking_db) as session:
        assert database.cluster_refresh_claimed_at(session) is None


def test_without_a_tracking_database_it_fails_before_asking_the_cluster(
        monkeypatch):
    monkeypatch.delenv(slurm_env.SQLALCHEMY_URL, raising=False)
    namespace, client, calls = status_script(snapshot())
    with pytest.raises(ValueError, match='No tracking database'):
        namespace['check_and_store']()
    assert calls == [] and client.timeouts == []


def test_releases_the_database_engine(tracking_db):
    namespace, _, _ = status_script(snapshot())
    namespace['check_and_store']()
    assert database.EngineManager._engine is None
    assert len(database.EngineManager._holders) == 0


def test_prints_nothing_on_success(tracking_db, capsys):
    namespace, _, _ = status_script(snapshot())
    namespace['check_and_store']()
    captured = capsys.readouterr()
    assert captured.out == '' and captured.err == ''


def test_the_script_has_no_inputs_no_admin_check_and_no_stream_output():
    source = STATUS.read_text(encoding='utf-8')
    tree = ast.parse(source)
    clients = [node for node in ast.walk(tree)
               if isinstance(node, ast.Call)
               and ast.unparse(node.func) == 'omscripts.client']
    assert len(clients) == 1
    # Name and description only: no omscripts.String / Bool / ... input.
    assert len(clients[0].args) == 2
    description = ' '.join(clients[0].args[1].value.split())
    assert description.startswith(
        'Checks whether the Slurm cluster is reachable; started automatically')
    for forbidden in ('isAdmin', 'is_admin', 'print(', 'StreamHandler',
                      'setOutput', 'sys.stdout'):
        assert forbidden not in source, forbidden
    # A dynamic script is run by OMERO once more, as a parameter job, before
    # every run; that job leaves a stdout and a stderr file (the ParseExit
    # trace of omscripts.client) per check.
    assert 'NSDYNAMIC' not in source
    assert not any(keyword.arg == 'namespaces'
                   for keyword in clients[0].keywords)


RUNNER = """
import logging, runpy, sys, types
from datetime import datetime, timezone
from types import SimpleNamespace

if {pollute!r}:
    # An imported module that configured the root logger before the script.
    logging.getLogger().addHandler(logging.StreamHandler(sys.stdout))

# Only the OMERO client is faked; the logging setup, imports and the
# check-and-store path are the script's own.
omero = types.ModuleType('omero')
scripts = types.ModuleType('omero.scripts')
class Client:
    def closeSession(self):
        pass
scripts.client = lambda *args, **kwargs: Client()
omero.scripts = scripts
omero.constants = SimpleNamespace(
    namespaces=SimpleNamespace(NSDYNAMIC='dynamic'))
sys.modules['omero'] = omero
sys.modules['omero.scripts'] = scripts

import biomero
from biomero.cluster_load import ClusterSnapshot

class Light:
    def __enter__(self):
        return self
    def __exit__(self, *exc):
        return False
    def check_cluster(self, timeout):
        # Chatter at every level, as the libraries do during a check.
        for name in ('paramiko.transport', 'urllib3', 'fabric', 'biomero'):
            logging.getLogger(name).info('chatter')
            logging.getLogger(name).warning('chatter')
        return ClusterSnapshot(
            reachable=True, failure=None, versions={{}},
            checked_at=datetime(2026, 12, 22, tzinfo=timezone.utc))

biomero.SlurmClient.from_config = classmethod(lambda cls, **kw: Light())
runpy.run_path({script!r}, run_name='__main__')
"""


@pytest.mark.parametrize('pollute', [False, True],
                         ids=['clean_root', 'root_already_has_a_handler'])
def test_a_real_run_writes_nothing_to_stdout_or_stderr(
        tmp_path, tracking_db, pollute):
    """The script's own ``__main__`` setup, with the real streams.

    OMERO stores a non-empty stdout or stderr of a run as an OriginalFile
    linked to its job, so any byte here is a file per check. Everything must
    go to ``var/log/biomero.log``.
    """
    log_dir = tmp_path / 'var' / 'log'
    log_dir.mkdir(parents=True)
    env = dict(os.environ, OMERODIR=str(tmp_path), PYTHONWARNINGS='ignore')
    env.pop('PYTHONSTARTUP', None)
    result = subprocess.run(
        [sys.executable, '-c',
         RUNNER.format(pollute=pollute, script=str(STATUS))],
        env=env, capture_output=True, text=True, timeout=120)
    assert result.returncode == 0, result.stderr
    assert result.stdout == ''
    assert result.stderr == ''
    log = (log_dir / 'biomero.log').read_text(encoding='utf-8')
    assert 'Stored cluster check: reachable=True' in log


# --- Change events -----------------------------------------------------------

CLUSTER_SCRIPTS = [RUN_WORKFLOW, BATCHED]
CLUSTER_IDS = ['run_workflow', 'batched']


def test_a_change_event_marks_the_stored_check_stale(tracking_db):
    """Core's helper, as the scripts call it (core tests the details)."""
    status, _, _ = status_script(snapshot())
    status['check_and_store']()
    with reading(tracking_db) as session:
        assert not database.read_cluster_snapshot(session).stale
    assert CoreSlurmClient.mark_cluster_check_stale('a version was installed')
    with reading(tracking_db) as session:
        stored = database.read_cluster_snapshot(session)
    assert stored.stale
    assert stored.reachable  # the last answer stays readable


@pytest.mark.parametrize('script', [STATUS, RUN_WORKFLOW, BATCHED, INIT],
                         ids=['status', 'run_workflow', 'batched', 'init'])
def test_scripts_do_not_keep_their_own_copy_of_the_core_helpers(script):
    text = script.read_text(encoding='utf-8')
    for copy in ('def mark_cluster_check_stale', 'def tracking_database_url',
                 'mark_cluster_snapshot_stale', 'slurm_env.SQLALCHEMY_URL', 'EngineHolder()'):
        if script == STATUS and copy == 'EngineHolder()':
            continue  # it stores the snapshot itself
        assert copy not in text, copy


@pytest.mark.parametrize('script', CLUSTER_SCRIPTS, ids=CLUSTER_IDS)
def test_run_workflow_tells_an_unreachable_cluster_from_other_errors(script):
    unreachable = load(
        script, ['cluster_unreachable'],
        ssh_recovery=ssh_recovery)['cluster_unreachable']
    assert unreachable(ssh_recovery.SSHRecoveryTimeout('no answer'))
    assert unreachable(ConnectionResetError('lost'))
    assert not unreachable(ValueError('bad input'))
    assert not unreachable(PermissionError('not yours'))


def run_main_handler(script, error, slurm):
    """Execute the ``__main__`` try/except of a script with a failing start."""
    tree = ast.parse(script.read_text(encoding='utf-8'))
    main = next(node for node in tree.body if isinstance(node, ast.If)
                and ast.unparse(node.test) == "__name__ == '__main__'")
    block = next(node for node in main.body if isinstance(node, ast.Try))

    def runScript():
        raise error

    namespace = load(script, ['cluster_unreachable'],
                     ssh_recovery=ssh_recovery)
    namespace.update(runScript=runScript, SlurmClient=slurm)
    exec(compile(ast.Module(body=[block], type_ignores=[]), str(script),
                 'exec'), namespace)


class RecordingSlurm:
    def __init__(self):
        self.marked = []

    def mark_cluster_check_stale(self, reason, configfile=''):
        self.marked.append(reason)


@pytest.mark.parametrize('script', CLUSTER_SCRIPTS, ids=CLUSTER_IDS)
def test_a_start_that_cannot_connect_marks_the_check_stale_and_reraises(
        script):
    slurm = RecordingSlurm()
    error = ssh_recovery.SSHRecoveryTimeout('no answer')
    with pytest.raises(ssh_recovery.SSHRecoveryTimeout) as raised:
        run_main_handler(script, error, slurm)
    assert raised.value is error
    assert len(slurm.marked) == 1


@pytest.mark.parametrize('script', CLUSTER_SCRIPTS, ids=CLUSTER_IDS)
def test_other_start_errors_are_not_change_events(script):
    slurm = RecordingSlurm()
    with pytest.raises(ValueError):
        run_main_handler(script, ValueError('bad input'), slurm)
    assert slurm.marked == []


@pytest.mark.parametrize('script', CLUSTER_SCRIPTS, ids=CLUSTER_IDS)
def test_an_older_core_without_the_helper_keeps_the_original_error(script):
    error = ssh_recovery.SSHRecoveryTimeout('no answer')
    with pytest.raises(ssh_recovery.SSHRecoveryTimeout) as raised:
        run_main_handler(script, error, SimpleNamespace())
    assert raised.value is error


def test_init_marks_the_check_stale_after_submitting_the_images():
    text = INIT.read_text(encoding='utf-8')
    submit = text.index('slurmClient.setup_container_images(')
    call = text.index('SlurmClient.mark_cluster_check_stale(', submit)
    assert call > submit
    assert 'hasattr(SlurmClient, "mark_cluster_check_stale")' in text[
        submit:call]
