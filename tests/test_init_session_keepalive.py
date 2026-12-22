"""Slurm Init and the workflow runners keep their OMERO session alive.

Init rebuilds the analytics views in one long step, and a workflow run can
inherit that catch-up in its first tracker save. Both outlast OMERO's
10-minute session timeout on a long history, so the scripts must enable the
background keepalive before that step and read their inputs before it.
"""
import ast
import logging
import os
import uuid
from datetime import datetime, timedelta
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from types import SimpleNamespace
from typing import List, Optional
from unittest.mock import Mock

import pytest

import biomero.constants as biomero_constants
from biomero.database import WorkflowProgressView
from sqlalchemy import create_engine, or_
from sqlalchemy.orm import Session


SOURCE_ROOT = Path(os.environ.get(
    "BIOMERO_SCRIPTS_ROOT", Path(__file__).parents[1]
))
INIT_SCRIPT = SOURCE_ROOT / "admin" / "SLURM_Init_environment.py"
CHECK_SCRIPT = SOURCE_ROOT / "admin" / "SLURM_check_setup.py"
RUN_SCRIPT = SOURCE_ROOT / "__workflows" / "SLURM_Run_Workflow.py"
BATCHED_SCRIPT = SOURCE_ROOT / "__workflows" / "SLURM_Run_Workflow_Batched.py"
SCRIPT_DIRECTORIES = ("admin", "_data", "__workflows")

# Capability gate until the source with the Init keepalive reaches master;
# set BIOMERO_TEST_INIT_KEEPALIVE=1 to run these tests against older source.
pytestmark = pytest.mark.skipif(
    "def enable_script_client_keepalive" not in INIT_SCRIPT.read_text(encoding="utf-8")
    and not os.environ.get("BIOMERO_TEST_INIT_KEEPALIVE"),
    reason="Init session keepalive is not present on this source revision",
)

# OMERO's default session timeout.
SESSION_TIMEOUT_SECONDS = 600
# The rebuild duration measured on the local release test (about 30,000 events).
SLOW_REBUILD_SECONDS = 34 * 60
REBUILD_INPUT = "Rebuild Analytics Views (skip if only adding new workflows!)"
METADATA_INPUTS = {
    "Refresh OMERO Metadata": True,
    "Metadata Dry Run": True,
    "Metadata View Version": "v0",
    "Metadata Workers": 1,
    "Save Metadata Backups": False,
    "Filter Metadata by Workflow UUIDs": False,
}


class ConnectionLostException(Exception):
    """Stand-in for Ice.ConnectionLostException on an expired session."""


class SessionClock:
    """Monotonic clock that only moves when a fake step takes time."""

    def __init__(self):
        self.now = 0.0

    def __call__(self):
        return self.now

    def advance(self, seconds):
        self.now += seconds


class ExpiringSession:
    """An OMERO session that expires after the timeout without a keepalive.

    OMERO's background keepalive (client.enableKeepAlive) pings the session
    from its own thread, so a session with a keepalive period below the
    timeout never expires; without one, the next call after a long idle
    step fails.
    """

    def __init__(self, clock, events):
        self.clock = clock
        self.events = events
        self.last_activity = clock()
        self.keepalive_seconds = None

    def use(self, call):
        self.events.append(call)
        kept_alive = (self.keepalive_seconds is not None
                      and self.keepalive_seconds < SESSION_TIMEOUT_SECONDS)
        idle_seconds = self.clock() - self.last_activity
        if not kept_alive and idle_seconds > SESSION_TIMEOUT_SECONDS:
            raise ConnectionLostException(f"session expired before {call}")
        self.last_activity = self.clock()


class FakeScriptClient:
    def __init__(self, session, inputs):
        self.session = session
        self.inputs = inputs
        self.outputs = {}
        self.closed = False

    def getInput(self, name):
        self.session.use(("getInput", name))
        return self.inputs.get(name)

    def enableKeepAlive(self, seconds):
        self.session.use(("enableKeepAlive", seconds))
        self.session.keepalive_seconds = seconds

    def setOutput(self, name, value):
        self.session.use(("setOutput", name))
        self.outputs[name] = value

    def getSessionId(self):
        return "session"

    def closeSession(self):
        self.closed = True


class FakeGateway:
    def __init__(self, session, admin=True):
        self.session = session
        self.admin = admin

    def getUser(self):
        self.session.use(("getUser",))
        return SimpleNamespace(isAdmin=lambda: self.admin)

    def getUserId(self):
        return 7

    def isAdmin(self):
        self.session.use(("isAdmin",))
        return self.admin

    def keepAlive(self):
        # On an expired session the gateway call fails like any other call.
        self.session.use(("keepAlive",))
        return True


class FakeSlurmClient:
    """Init's Slurm side; the analytics rebuild takes the given time."""

    def __init__(self, clock, events, rebuild_seconds):
        self.clock = clock
        self.events = events
        self.rebuild_seconds = rebuild_seconds
        self.remote_shallow_zarr = False
        self.track_workflows = True
        self.analytics_rebuild_days_ago = None
        self.analytics_rebuild_start_time = None

    def __enter__(self):
        return self

    def __exit__(self, *exc_info):
        return False

    def validate(self):
        return True

    def setup_directories(self):
        pass

    def setup_job_scripts(self):
        pass

    def prepare_converters(self):
        return []

    def setup_container_images(self, extra_image_specs):
        return 12345

    def initialize_analytics_system(self, reset_tables):
        self.events.append(("initialize_analytics_system", reset_tables))
        self.clock.advance(self.rebuild_seconds)

    def get_image_pull_status(self):
        return {"counts": {"READY": 2, "RUNNING": 0, "FAILED": 0}, "images": []}

    def get_all_image_versions_and_data_files(self):
        return {"cellpose": ["v1"]}, []


class AnalyticsDatabase:
    """Stand-in for core's EngineManager over an in-memory progress view."""

    def __init__(self, workflow_statuses=()):
        self.engine = create_engine("sqlite://")
        WorkflowProgressView.__table__.create(self.engine)
        self.workflow_ids = []
        started = datetime(2026, 12, 1)
        with Session(self.engine) as session:
            for index, status in enumerate(workflow_statuses):
                workflow_id = uuid.uuid4()
                self.workflow_ids.append(workflow_id)
                session.add(WorkflowProgressView(
                    workflow_id=workflow_id, status=status, name=f"workflow-{index}",
                    user=3, start_time=started + timedelta(minutes=index)))
            session.commit()

    def get_session(self):
        return Session(self.engine)


def load_init_script(clock, events, rebuild_seconds, inputs, admin=True,
                     workflow_statuses=(), track_workflows=True):
    """Run Init's runScript with fake OMERO, Slurm and tracker boundaries."""
    tree = ast.parse(INIT_SCRIPT.read_text(encoding="utf-8"))
    definitions = [node for node in tree.body
                   if isinstance(node, (ast.FunctionDef, ast.ClassDef, ast.Assign))]
    namespace = {"__name__": "slurm_init_under_test", "logging": logging,
                 "os": os, "Path": Path, "contextmanager": contextmanager,
                 "dataclass": dataclass, "List": List, "Optional": Optional}
    exec(compile(ast.Module(body=definitions, type_ignores=[]),
                 str(INIT_SCRIPT), "exec"), namespace)

    session = ExpiringSession(clock, events)
    client = FakeScriptClient(session, inputs)
    slurm_client = FakeSlurmClient(clock, events, rebuild_seconds)
    slurm_client.track_workflows = track_workflows

    def from_config(configfile=""):
        events.append(("SlurmClient.from_config",))
        return slurm_client

    tracker_context = Mock(__enter__=Mock(return_value=Mock()),
                           __exit__=Mock(return_value=False))
    metadata_report = {"view_version": "v0", "dry_run": True, "discovered": 0,
                       "results": [], "counts": {"skipped": 0, "failed": 0}}
    namespace.update(
        scripts=Mock(client=Mock(return_value=client)),
        omero=SimpleNamespace(constants=SimpleNamespace(
            namespaces=SimpleNamespace(NSDYNAMIC="dynamic"))),
        rstring=lambda value: value,
        unwrap=lambda value: value,
        BlitzGateway=Mock(return_value=FakeGateway(session, admin)),
        SlurmClient=SimpleNamespace(
            from_config=from_config,
            # Core's best-effort change event; Init calls it after submitting.
            mark_cluster_check_stale=lambda reason, configfile="": events.append(
                ("SlurmClient.mark_cluster_check_stale", reason)) or True),
        constants=biomero_constants,
        WorkflowTracker=Mock(return_value=tracker_context),
        detached_mode_enabled=lambda: False,
        refresh_all_metadata=Mock(return_value=metadata_report),
        get_metadata_workflow_choices=Mock(return_value=[]),
        logger=logging.getLogger(__name__),
        monotonic=clock,
        EngineManager=AnalyticsDatabase(workflow_statuses),
        WorkflowProgressView=WorkflowProgressView,
        or_=or_,
    )
    return namespace, client


def run_init(monkeypatch, rebuild_seconds, inputs, workflow_statuses=()):
    monkeypatch.delenv("IMPORTER_ENABLED", raising=False)
    monkeypatch.delenv("BIOMERO_SHALLOW_ZARR", raising=False)
    clock, events = SessionClock(), []
    namespace, client = load_init_script(clock, events, rebuild_seconds, inputs,
                                         workflow_statuses=workflow_statuses)
    namespace["runScript"]()
    return client, events, namespace


def init_inputs(rebuild=True):
    return {"Init Slurm": True, REBUILD_INPUT: rebuild, **METADATA_INPUTS}


def first_index(events, name):
    return next(index for index, event in enumerate(events) if event[0] == name)


def test_init_finishes_a_rebuild_longer_than_the_session_timeout(monkeypatch):
    client, events, _ = run_init(monkeypatch, SLOW_REBUILD_SECONDS, init_inputs())

    message = client.outputs[biomero_constants.results.MESSAGE_OUTPUT]
    assert "Analytics views rebuilt in 34 min 0 s" in message
    assert "Metadata refresh (v0, dry run)" in message
    assert ("initialize_analytics_system", True) in events
    assert client.closed


def test_init_without_rebuild_says_the_views_are_kept(monkeypatch):
    # Without a rebuild the views catch up at the next workflow event, not in
    # Init, so Init claims no update and no duration.
    client, events, _ = run_init(monkeypatch, 65, init_inputs(rebuild=False))

    message = client.outputs[biomero_constants.results.MESSAGE_OUTPUT]
    assert "Analytics views kept; they catch up at the next workflow event." in message
    assert " in 1 min 5 s" not in message
    assert ("initialize_analytics_system", True) not in events


def test_init_enables_keepalive_before_building_the_slurm_client(monkeypatch):
    _, events, _ = run_init(monkeypatch, 0, init_inputs())

    keepalive_index = first_index(events, "enableKeepAlive")
    assert events[keepalive_index] == ("enableKeepAlive", 60)
    assert first_index(events, "getUser") < keepalive_index
    assert keepalive_index < first_index(events, "SlurmClient.from_config")


def test_init_reads_every_input_before_the_rebuild(monkeypatch):
    _, events, _ = run_init(monkeypatch, 0, init_inputs())

    rebuild_index = first_index(events, "initialize_analytics_system")
    inputs_read_after_rebuild = [
        event[1] for event in events[rebuild_index:] if event[0] == "getInput"]
    inputs_read_before_rebuild = {
        event[1] for event in events[:rebuild_index] if event[0] == "getInput"}
    assert inputs_read_after_rebuild == []
    assert set(METADATA_INPUTS) <= inputs_read_before_rebuild


def test_init_rejects_invalid_metadata_inputs_without_slurm_setup(monkeypatch):
    monkeypatch.delenv("IMPORTER_ENABLED", raising=False)
    clock, events = SessionClock(), []
    inputs = {**init_inputs(), "Metadata Workers": 9}
    namespace, client = load_init_script(clock, events, 0, inputs)

    with pytest.raises(ValueError, match="workers"):
        namespace["runScript"]()

    assert ("SlurmClient.from_config",) not in events
    assert client.closed


def test_init_refreshes_metadata_without_slurm(monkeypatch):
    client, events, _ = run_init(monkeypatch, 0, {**init_inputs(), "Init Slurm": False})

    message = client.outputs[biomero_constants.results.MESSAGE_OUTPUT]
    assert "Metadata refresh (v0, dry run)" in message
    assert "Analytics views" not in message
    assert ("SlurmClient.from_config",) not in events
    assert first_index(events, "enableKeepAlive") < first_index(events, "setOutput")


FORCE_INPUT = "Rebuild Views Even With Unfinished Workflows"
FINISHED = ("DONE", "FAILED")


def message_of(client):
    return client.outputs[biomero_constants.results.MESSAGE_OUTPUT]


def test_init_rebuilds_the_views_when_every_workflow_finished(monkeypatch):
    client, events, _ = run_init(monkeypatch, 0, init_inputs(),
                                 workflow_statuses=FINISHED)

    assert ("initialize_analytics_system", True) in events
    assert "Analytics views rebuilt in" in message_of(client)
    assert "unfinished" not in message_of(client)


def test_init_skips_the_rebuild_while_workflows_are_unfinished(monkeypatch):
    statuses = FINISHED + ("RUNNING", None)
    client, events, namespace = run_init(monkeypatch, 0, init_inputs(),
                                         workflow_statuses=statuses)

    message = message_of(client)
    unfinished_ids = namespace["EngineManager"].workflow_ids[2:]
    assert ("initialize_analytics_system", False) in events
    assert ("initialize_analytics_system", True) not in events
    assert "Analytics views kept" in message
    assert "if none of them still runs" in message
    assert "Analytics view rebuild skipped: 2 workflows are unfinished" in message
    assert FORCE_INPUT in message
    assert f"{unfinished_ids[0]} (workflow-2, RUNNING, user 3)" in message
    assert f"{unfinished_ids[1]} (workflow-3, starting, user 3)" in message
    # Adding workflows still works: the other Init steps ran.
    assert "Image pull array ID: 12345" in message


def test_init_lists_a_few_unfinished_workflows_and_counts_the_rest(monkeypatch):
    client, _, _ = run_init(monkeypatch, 0, init_inputs(),
                            workflow_statuses=("RUNNING",) * 12)

    message = message_of(client)
    assert message.count("(workflow-") == 10
    assert "- and 2 more; see the activity log" in message


def test_init_rebuilds_with_unfinished_workflows_when_forced(monkeypatch):
    client, events, _ = run_init(monkeypatch, 0, {**init_inputs(), FORCE_INPUT: True},
                                 workflow_statuses=("RUNNING",))

    assert ("initialize_analytics_system", True) in events
    assert "Rebuilt although 1 workflows were unfinished (forced)." in message_of(client)


def test_init_rebuilds_without_a_workflow_check_when_tracking_is_off(monkeypatch):
    monkeypatch.delenv("IMPORTER_ENABLED", raising=False)
    clock, events = SessionClock(), []
    namespace, client = load_init_script(clock, events, 0, init_inputs(),
                                         workflow_statuses=("RUNNING",),
                                         track_workflows=False)
    database = namespace["EngineManager"]
    database.get_session = Mock(side_effect=AssertionError("no view to query"))

    namespace["runScript"]()

    assert ("initialize_analytics_system", True) in events
    database.get_session.assert_not_called()
    assert "Analytics views rebuilt in" in message_of(client)


def test_init_logs_why_it_skips_the_rebuild(monkeypatch, caplog):
    with caplog.at_level(logging.WARNING):
        run_init(monkeypatch, 0, init_inputs(), workflow_statuses=("RUNNING",))

    assert "Skipping the analytics view rebuild: 1 workflows are unfinished" in caplog.text


def test_init_denies_a_non_admin_before_opening_slurm(monkeypatch):
    clock, events = SessionClock(), []
    namespace, client = load_init_script(clock, events, 0, init_inputs(),
                                         admin=False)

    namespace["runScript"]()

    assert "ACCESS DENIED" in client.outputs[
        biomero_constants.results.MESSAGE_OUTPUT]
    assert ("SlurmClient.from_config",) not in events


def load_keepalive_helper(script):
    tree = ast.parse(script.read_text(encoding="utf-8"))
    selected = [
        node for node in tree.body
        if (isinstance(node, ast.FunctionDef)
            and node.name == "enable_script_client_keepalive")
        or (isinstance(node, ast.Assign) and any(
            isinstance(target, ast.Name)
            and target.id == "SCRIPT_CLIENT_KEEPALIVE_SECONDS"
            for target in node.targets))
    ]
    namespace = {"logger": logging.getLogger(__name__)}
    exec(compile(ast.Module(body=selected, type_ignores=[]),
                 str(script), "exec"), namespace)
    return namespace["enable_script_client_keepalive"]


class RecordingClient:
    def __init__(self):
        self.keepalive_periods = []

    def enableKeepAlive(self, seconds):
        self.keepalive_periods.append(seconds)


@pytest.mark.parametrize("script", [INIT_SCRIPT, CHECK_SCRIPT, RUN_SCRIPT,
                                    BATCHED_SCRIPT], ids=lambda path: path.name)
def test_script_keepalive_pings_well_within_the_session_timeout(script):
    client = RecordingClient()

    load_keepalive_helper(script)(client)

    assert client.keepalive_periods == [60]


@pytest.mark.parametrize("script", [INIT_SCRIPT, CHECK_SCRIPT],
                         ids=lambda path: path.name)
def test_admin_scripts_name_their_keepalive_period(script):
    tree = ast.parse(script.read_text(encoding="utf-8"))
    literal_periods = [
        node.lineno for node in ast.walk(tree)
        if isinstance(node, ast.Call)
        and isinstance(node.func, ast.Attribute)
        and node.func.attr == "enableKeepAlive"
        and any(isinstance(argument, ast.Constant) for argument in node.args)
    ]
    assert literal_periods == []


def _run_script_function(tree):
    return next(node for node in tree.body
                if isinstance(node, ast.FunctionDef) and node.name == "runScript")


@pytest.mark.parametrize("script", [RUN_SCRIPT, BATCHED_SCRIPT],
                         ids=lambda path: path.name)
def test_workflow_runner_enables_keepalive_before_its_first_tracker_save(script):
    run_script = _run_script_function(
        ast.parse(script.read_text(encoding="utf-8")))
    client_creation_end = max(
        node.end_lineno for node in ast.walk(run_script)
        if isinstance(node, ast.Call)
        and isinstance(node.func, ast.Attribute)
        and isinstance(node.func.value, ast.Name)
        and node.func.value.id == "omscripts"
        and node.func.attr == "client"
    )
    keepalive_lines = [
        node.lineno for node in ast.walk(run_script)
        if isinstance(node, ast.Call)
        and isinstance(node.func, ast.Name)
        and node.func.id == "enable_script_client_keepalive"
    ]
    first_tracker_use = min(
        node.lineno for node in ast.walk(run_script)
        if isinstance(node, ast.Attribute) and node.attr == "workflowTracker"
    )

    assert keepalive_lines, "runScript never enables the session keepalive"
    assert client_creation_end < min(keepalive_lines) < first_tracker_use


def _stdout_handler_levels(script):
    """Return the level each stdout StreamHandler of a script is set to."""
    tree = ast.parse(script.read_text(encoding="utf-8"))
    handler_names = {
        target.id
        for node in ast.walk(tree) if isinstance(node, ast.Assign)
        and isinstance(node.value, ast.Call)
        and isinstance(node.value.func, ast.Attribute)
        and node.value.func.attr == "StreamHandler"
        for target in node.targets if isinstance(target, ast.Name)
    }
    return [
        node.args[0].attr
        for node in ast.walk(tree)
        if isinstance(node, ast.Call)
        and isinstance(node.func, ast.Attribute)
        and node.func.attr == "setLevel"
        and isinstance(node.func.value, ast.Name)
        and node.func.value.id in handler_names
        and node.args and isinstance(node.args[0], ast.Attribute)
    ]


SCRIPTS_WITH_STDOUT_LOGGING = sorted(
    path
    for directory in SCRIPT_DIRECTORIES
    for path in (SOURCE_ROOT / directory).glob("*.py")
    if "StreamHandler(sys.stdout)" in path.read_text(encoding="utf-8")
)


def test_init_logs_to_stdout():
    assert INIT_SCRIPT in SCRIPTS_WITH_STDOUT_LOGGING


@pytest.mark.parametrize("script", SCRIPTS_WITH_STDOUT_LOGGING,
                         ids=lambda path: path.name)
def test_script_stdout_stays_at_info(script):
    # Stdout becomes the activity log stored in OMERO; DEBUG stays in biomero.log.
    assert _stdout_handler_levels(script) == ["INFO"]
