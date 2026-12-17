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
    function = next((
        node for node in tree.body
        if isinstance(node, ast.FunctionDef)
        and node.name == "format_workflow_resources"
    ), None)
    if function is None:
        pytest.skip("format_workflow_resources is not in this source revision")
    namespace = {}
    exec(compile(ast.Module(body=[function], type_ignores=[]),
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
    text = format_resources({"wf": (resources("a"), resources("a"))}, False)

    assert "per-run CPU/GPU choice does not change Slurm resources" in text
