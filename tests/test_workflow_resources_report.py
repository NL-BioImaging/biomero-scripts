# -*- coding: utf-8 -*-
#
# Copyright 2026 Torec Luik, Amsterdam UMC
# Licensed under the GNU General Public License version 2; see LICENSE.
#
"""The resources report of the Slurm setup check (OMERO.biomero#76).

The table text, the report that must survive a failing client, and the wiring
of the report into ``runScript``. Gated on the report being in the source
revision under test, like the other capability-gated tests.
"""
import ast
import logging
import os
from pathlib import Path
from typing import NamedTuple, Optional
from types import SimpleNamespace

import pytest

SOURCE_ROOT = Path(os.environ.get(
    "BIOMERO_SCRIPTS_ROOT", Path(__file__).parents[1]
))
CHECK_SCRIPT = SOURCE_ROOT / "admin" / "SLURM_check_setup.py"
REPORT_FUNCTIONS = {"describe_job_resources", "format_workflow_resources",
                    "workflow_resources_message"}
pytestmark = pytest.mark.skipif(
    "def format_workflow_resources" not in CHECK_SCRIPT.read_text(
        encoding="utf-8"),
    reason="the resources report is not in this source revision",
)


class JobResources(NamedTuple):
    """Stand-in with the fields of ``biomero.cluster_load.JobResources``."""

    partition: Optional[str]
    gres: Optional[str]
    gpus: Optional[str]
    requests_gpu: bool


def parse_check_script() -> ast.Module:
    """The syntax tree of the check script."""
    return ast.parse(CHECK_SCRIPT.read_text(encoding="utf-8"))


def load_report_functions() -> dict:
    """Run the report functions of the script in a small namespace.

    Fails, instead of skipping, when one of them is missing: the gate above
    already decided the report is part of this source revision.
    """
    functions = [node for node in parse_check_script().body
                 if isinstance(node, ast.FunctionDef)
                 and node.name in REPORT_FUNCTIONS]
    assert {f.name for f in functions} == REPORT_FUNCTIONS
    namespace = {"logger": logging.getLogger("check_setup_under_test")}
    exec(compile(ast.Module(body=functions, type_ignores=[]),
                 str(CHECK_SCRIPT), "exec"), namespace)
    return namespace


def resources(partition=None, gres=None, gpus=None, requests_gpu=False):
    """A job's resources, with no flags set unless given."""
    return JobResources(partition, gres, gpus, requests_gpu)


@pytest.fixture
def format_resources():
    return load_report_functions()["format_workflow_resources"]


@pytest.fixture
def resources_message():
    return load_report_functions()["workflow_resources_message"]


def fake_client(inject_gpu_flag=True, **per_workflow):
    """A client whose runs resolve to ``per_workflow[name][use_gpu]``."""
    return SimpleNamespace(
        slurm_model_paths={name: "path" for name in per_workflow},
        inject_gpu_flag=inject_gpu_flag,
        get_workflow_resources=lambda name, use_gpu:
            per_workflow[name][use_gpu])


def test_cpu_and_gpu_runs_are_listed_per_workflow(format_resources):
    text = format_resources({"cellpose": (
        resources("batch"), resources("gpu", "gpu:a100:1", None, True))}, True)

    assert "cellpose: batch | gpu gres gpu:a100:1" in text
    assert "!" not in text


def test_no_partition_flag_reads_as_scheduler_default(format_resources):
    text = format_resources({"wf": (resources(), resources())}, True)

    assert "wf: (scheduler default) | (scheduler default)" in text


def test_cpu_run_that_requests_a_gpu_is_flagged(format_resources):
    gpu = resources("gpu-old", "gpu:1", None, True)

    text = format_resources({"stardist": (gpu, gpu)}, True)

    assert "CPU runs also request a GPU" in text


def test_run_choice_without_effect_is_flagged(format_resources):
    text = format_resources({"a": (resources("p"), resources("p")),
                             "b": (resources("p"), resources("p"))}, False)

    assert text.count(
        "per-run CPU/GPU choice does not change Slurm resources") == 1


def test_gpus_are_listed(format_resources):
    text = format_resources({"zeta": (
        resources("p"), resources("g", None, "a100:1", True))}, True)

    assert "zeta: p | g gpus a100:1" in text


def test_workflows_are_listed_in_name_order(format_resources):
    text = format_resources({"zeta": (resources("p"), resources("p")),
                             "alpha": (resources("p"), resources("p"))}, True)

    assert text.index("alpha:") < text.index("zeta:")


def test_message_asks_the_cpu_run_first_and_the_gpu_run_second(
        resources_message):
    client = fake_client(wf={False: resources("cpu-part"),
                             True: resources("gpu-part", None, None, True)})

    text = resources_message(client)

    assert "wf: cpu-part | gpu-part" in text


def test_message_passes_inject_gpu_flag_on(resources_message):
    client = fake_client(inject_gpu_flag=False,
                         wf={False: resources("p"), True: resources("p")})

    assert "inject_gpu_flag is off" in resources_message(client)


def test_failing_client_gives_a_notice_and_is_logged(
        resources_message, caplog):
    def failing(name, use_gpu):
        raise KeyError(name)

    client = fake_client(wf={})
    client.slurm_model_paths = {"wf": "path"}
    client.get_workflow_resources = failing

    with caplog.at_level(logging.ERROR, logger="check_setup_under_test"):
        text = resources_message(client)

    assert text == "Resources per workflow: unavailable; see activity log."
    assert "Could not resolve the workflow resources" in caplog.text


def test_run_script_adds_the_report_to_the_message():
    run_script = next(node for node in parse_check_script().body
                      if isinstance(node, ast.FunctionDef)
                      and node.name == "runScript")
    calls = [node.func.id for node in ast.walk(run_script)
             if isinstance(node, ast.Call)
             and isinstance(node.func, ast.Name)]

    assert "workflow_resources_message" in calls
