"""The cluster check script, and where scripts mark the stored check stale.

``admin/SLURM_Cluster_Status.py`` builds a light client, stores the snapshot
of ``check_cluster`` and prints nothing on success. Slurm Init and the Run
Workflow script mark the stored check stale on change events. They need the
cluster check of core (biomero#190), so the module skips until the installed
core has it.
"""
import ast
import contextlib
import logging
import os
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from typing import Optional

import pytest
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

ROOT = Path(os.environ.get('BIOMERO_SCRIPTS_ROOT', Path(__file__).parents[1]))
STATUS = ROOT / 'admin' / 'SLURM_Cluster_Status.py'
RUN_WORKFLOW = ROOT / '__workflows' / 'SLURM_Run_Workflow.py'
INIT = ROOT / 'admin' / 'SLURM_Init_environment.py'
if not STATUS.exists():
    pytest.skip('Source has no cluster status script',
                allow_module_level=True)

try:
    from biomero import database, ssh_recovery
    from biomero.cluster_load import (FAILURE_UNREACHABLE, ClusterSnapshot)
    from biomero.constants import slurm_env
except ImportError:
    pytest.skip('Installed biomero has no cluster check',
                allow_module_level=True)
if not hasattr(database, 'store_cluster_snapshot'):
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
                     Optional=Optional, **extra)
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
    slurm = SimpleNamespace(
        from_config=from_config,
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
        STATUS, ['tracking_database_url', 'check_and_store'],
        SlurmClient=slurm, constants=SimpleNamespace(slurm_env=slurm_env),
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


def test_database_url_comes_from_the_environment_then_the_ini(monkeypatch):
    ini = {('ANALYTICS', 'sqlalchemy_url'): 'sqlite:///from-ini.db'}
    namespace, _, _ = status_script(snapshot(), ini=ini)
    url = namespace['tracking_database_url']
    monkeypatch.delenv(slurm_env.SQLALCHEMY_URL, raising=False)
    assert url() == 'sqlite:///from-ini.db'
    monkeypatch.setenv(slurm_env.SQLALCHEMY_URL, 'sqlite:///from-env.db')
    assert url() == 'sqlite:///from-env.db'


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


# --- Change events -----------------------------------------------------------

def stale_helpers(source):
    slurm, _, _ = fake_slurm_client(snapshot())
    return load(
        source, ['mark_cluster_check_stale'] + (
            ['cluster_unreachable'] if source == RUN_WORKFLOW else []),
        SlurmClient=slurm, constants=SimpleNamespace(slurm_env=slurm_env),
        ssh_recovery=ssh_recovery)


@pytest.mark.parametrize('source', [RUN_WORKFLOW, INIT],
                         ids=['run_workflow', 'init'])
def test_a_change_event_marks_the_stored_check_stale(source, tracking_db):
    namespace = stale_helpers(source)
    status, _, _ = status_script(snapshot())
    status['check_and_store']()
    with reading(tracking_db) as session:
        assert not database.read_cluster_snapshot(session).stale
    namespace['mark_cluster_check_stale']('a version was installed')
    with reading(tracking_db) as session:
        stored = database.read_cluster_snapshot(session)
    assert stored.stale
    assert stored.reachable  # the last answer stays readable


@pytest.mark.parametrize('source', [RUN_WORKFLOW, INIT],
                         ids=['run_workflow', 'init'])
def test_marking_never_raises(source, monkeypatch, tmp_path, caplog):
    namespace = stale_helpers(source)
    # A database that cannot be opened (a directory), not a missing driver.
    monkeypatch.setenv(slurm_env.SQLALCHEMY_URL,
                       f"sqlite:///{tmp_path.as_posix()}")
    with caplog.at_level(logging.WARNING, logger='cluster-status-test'):
        namespace['mark_cluster_check_stale']('the database is down')
    assert 'Could not mark the cluster check stale' in caplog.text
    assert database.EngineManager._engine is None
    monkeypatch.delenv(slurm_env.SQLALCHEMY_URL)
    namespace['mark_cluster_check_stale']('no database configured')


def test_run_workflow_tells_an_unreachable_cluster_from_other_errors():
    unreachable = stale_helpers(RUN_WORKFLOW)['cluster_unreachable']
    assert unreachable(ssh_recovery.SSHRecoveryTimeout('no answer'))
    assert unreachable(ConnectionResetError('lost'))
    assert not unreachable(ValueError('bad input'))
    assert not unreachable(PermissionError('not yours'))


def test_run_workflow_marks_the_check_stale_when_the_start_cannot_connect():
    tree = ast.parse(RUN_WORKFLOW.read_text(encoding='utf-8'))
    main = next(node for node in tree.body if isinstance(node, ast.If)
                and ast.unparse(node.test) == "__name__ == '__main__'")
    handlers = [node for node in ast.walk(main)
                if isinstance(node, ast.ExceptHandler)]
    assert len(handlers) == 1
    text = ast.unparse(handlers[0])
    assert 'cluster_unreachable' in text
    assert 'mark_cluster_check_stale' in text
    assert text.rstrip().endswith('raise')


def test_init_marks_the_check_stale_after_submitting_the_images():
    text = INIT.read_text(encoding='utf-8')
    submit = text.index('slurmClient.setup_container_images(')
    assert text.index('mark_cluster_check_stale(', submit) > submit
