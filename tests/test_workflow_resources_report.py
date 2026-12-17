# -*- coding: utf-8 -*-
#
# Copyright 2026 Torec Luik, Amsterdam UMC
# Licensed under the GNU General Public License version 2; see LICENSE.
#
import ast
import os
from pathlib import Path

import pytest

SOURCE_ROOT = Path(os.environ.get(
    "BIOMERO_SCRIPTS_ROOT", Path(__file__).parents[1]
))
CHECK_SCRIPT = SOURCE_ROOT / "admin" / "SLURM_check_setup.py"


def load_formatter():
    tree = ast.parse(CHECK_SCRIPT.read_text(encoding="utf-8"))
    names = {"describe_job_resources", "format_workflow_resources"}
    functions = [node for node in tree.body
                 if isinstance(node, ast.FunctionDef) and node.name in names]
    if len(functions) != len(names):
        pytest.skip("the resources report is not in this source revision")
    namespace = {}
    exec(compile(ast.Module(body=functions, type_ignores=[]),
                 str(CHECK_SCRIPT), "exec"), namespace)
    return namespace["format_workflow_resources"]


def resources(partition=None, gres=None, gpus=None, requests_gpu=False):
    from biomero.cluster_load import JobResources
    return JobResources(partition, gres, gpus, requests_gpu)


@pytest.fixture
def format_resources():
    pytest.importorskip("biomero.cluster_load")
    return load_formatter()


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


def test_gpus_and_workflow_order(format_resources):
    text = format_resources({"zeta": (resources("p"), resources("g", None, "a100:1", True)),
                             "alpha": (resources("p"), resources("p"))}, True)

    assert "zeta: p | g gpus a100:1" in text
    assert text.index("alpha:") < text.index("zeta:")
