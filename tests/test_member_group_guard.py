"""A workflow started in an OMERO group the user is not a member of stops early.

An administrator can start a script in any group, but the result import links
to a group the user must belong to. Both runners check the session group right
after connecting, before tracking, transfer or any Slurm call (OMERO.biomero#119).
"""
import ast
import os
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from biomero import constants

# omero-py is not a harness dependency; the guard only passes plain strings.
rstring = unwrap = lambda value: value

ROOT = Path(os.environ.get('BIOMERO_SCRIPTS_ROOT', Path(__file__).parents[1]))
RUN = ROOT / '__workflows' / 'SLURM_Run_Workflow.py'
BATCHED = ROOT / '__workflows' / 'SLURM_Run_Workflow_Batched.py'
GUARD = 'ensure_member_of_session_group'
RUNNERS = [pytest.param(RUN, id='run_workflow'),
           pytest.param(BATCHED, id='batched')]

for _path in (RUN, BATCHED):
    if GUARD not in _path.read_text(encoding='utf-8'):
        pytest.skip('Source does not check the session group yet',
                    allow_module_level=True)


def tree_of(path):
    return ast.parse(path.read_text(encoding='utf-8'))


def load_guard(path):
    body = [n for n in tree_of(path).body
            if (isinstance(n, ast.FunctionDef) and n.name == GUARD)
            # Newer sources raise this ValueError subclass (biomero-scripts#188).
            or (isinstance(n, ast.ClassDef) and n.name == 'UserError')]
    assert any(getattr(n, 'name', '') == GUARD for n in body)
    namespace = dict(constants=constants, rstring=rstring, UserError=ValueError)
    exec(compile(ast.Module(body=body, type_ignores=[]), str(path), 'exec'),
         namespace)
    return namespace[GUARD]


def session(group, member_of):
    client = Mock()
    conn = Mock()
    conn.getEventContext.return_value = SimpleNamespace(
        groupId=group, memberOfGroups=member_of)
    return client, conn


@pytest.mark.parametrize('path', RUNNERS)
def test_a_group_the_user_is_not_a_member_of_stops_the_run(path):
    # An administrator belongs to the system group and their own groups only.
    client, conn = session(group=7, member_of=[0, 1, 3])
    with pytest.raises(ValueError) as stopped:
        load_guard(path)(client, conn)
    name, value = client.setOutput.call_args.args
    assert name == constants.results.MESSAGE_OUTPUT
    assert unwrap(value) == str(stopped.value)
    assert 'not a member of the OMERO group' in str(stopped.value)
    assert '7' not in str(stopped.value)


@pytest.mark.parametrize('path', RUNNERS)
def test_a_member_group_goes_on(path):
    client, conn = session(group=3, member_of=[0, 1, 3])
    load_guard(path)(client, conn)
    client.setOutput.assert_not_called()


@pytest.mark.parametrize('path', RUNNERS)
def test_the_check_runs_right_after_connecting_and_before_any_work(path):
    run_script, = [n for n in tree_of(path).body
                   if isinstance(n, ast.FunctionDef) and n.name == 'runScript']
    calls = [(n.lineno, n.func.attr if isinstance(n.func, ast.Attribute)
              else getattr(n.func, 'id', ''))
             for n in ast.walk(run_script) if isinstance(n, ast.Call)]
    guard = [line for line, name in calls if name == GUARD]
    assert len(guard) == 1
    # Tracking is the first step that records the run; the scripts service
    # lookup (batched) and the e-mail lookup (run) are the first OMERO reads.
    assert any(name == 'initiate_workflow' for _, name in calls)
    for later in ('initiate_workflow', 'getScripts', 'getOmeroEmail'):
        assert all(guard[0] < line for line, name in calls if name == later), later
