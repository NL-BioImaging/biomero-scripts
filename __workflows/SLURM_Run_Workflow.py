#!/usr/bin/env python
# -*- coding: utf-8 -*-
#
# Original work Copyright (C) 2014 University of Dundee
#                                   & Open Microscopy Environment.
#                    All Rights Reserved.
# Modified work Copyright 2022 Torec Luik, Amsterdam UMC
# Licensed under the GNU General Public License version 2; see LICENSE.

"""
BIOMERO SLURM Workflow Runner.

This script provides a comprehensive OMERO interface for running computational
workflows on SLURM clusters. It supports both traditional TIFF and modern ZARR
data formats, with automatic data transfer, conversion, and result import.

The script orchestrates the complete workflow lifecycle from data export
through result import, with intelligent optimization for ZARR format handling
and automatic cleanup of temporary artifacts.

Workflow Process:
    1. Export selected data (Images/Datasets/Plates) to SLURM cluster
    2. Convert data format if needed (with ZARR bypass option)
    3. Execute selected computational workflows on SLURM
    4. Monitor job completion and retrieve results
    5. Import results back to OMERO with specified organization
    6. Clean up temporary artifacts

Key Features:
    - Multi-format support: TIFF, OME-TIFF, and ZARR
    - Smart format conversion with no-op optimization
    - Configurable workflow execution with parameter validation
    - Comprehensive workflow tracking and logging
    - Automatic temporary file cleanup
    - Dynamic import script selection via IMPORTER_ENABLED environment variable

Import Script Selection:
    - If IMPORTER_ENABLED=true: Uses SLURM_Import_Results.py (biomero-importer integration)
    - If IMPORTER_ENABLED=false or unset: Uses SLURM_Get_Results.py (standard import)
    - Both scripts support the same API including workflow UUID tracking

Usage:
    Select data in OMERO, choose workflows and parameters, then run the script.
    Results are automatically imported based on selected output options and
    environment configuration.

Authors:
    Torec Luik (Amsterdam UMC)
    OMERO Team (University of Dundee)

License:
    GNU GPL version 2 (see LICENSE)
"""

from __future__ import print_function
import sys
import os
from pathlib import Path
import json
import re
from uuid import UUID, uuid4
import omero
from omero.grid import JobParams
from omero.rtypes import rstring, unwrap, rlong, rbool, rlist, robject, wrap
from omero.constants.namespaces import NSCREATED
from omero.sys import Parameters
from omero.gateway import BlitzGateway
import omero.scripts as omscripts
import datetime
import inspect
from biomero import SlurmClient, constants, ssh_recovery
from biomero.detached import detached_mode_enabled
from biomero.eventsourcing import (Task, WorkflowCancelled,
                                   WorkflowInterrupted, WorkflowTracker,
                                   is_launcher_task)
from eventsourcing.application import AggregateNotFoundError
from biomero.metadata_views import WF_FILE_PARAMS_PREFIX, WF_PARAMS_PREFIX
from biomero.slurm_client import REQUEUEABLE_JOB_STATES, SlurmJob
from dataclasses import dataclass
from enum import Enum
from typing import (Any, Callable, ContextManager, Dict, List, Optional,
                    Tuple, Union)
import logging
import time as timesleep
from invoke.exceptions import UnexpectedExit
from biomero_schema.zarr import CanonicalInput

logger = logging.getLogger(__name__)


def cluster_unreachable(error: BaseException) -> bool:
    """Tell whether an error means the Slurm cluster could not be reached.

    Args:
        error (BaseException): The error that ended the script.

    Returns:
        bool: True for a connection that did not recover in time or a lost
            connection; False for anything else.
    """
    return (isinstance(error, ssh_recovery.SSHRecoveryTimeout)
            or ssh_recovery.is_transient(error))


# Check if importer is enabled via environment variable
IMPORTER_ENABLED = os.getenv("IMPORTER_ENABLED", "false").lower() == "true"
SHALLOW_ZARR_ENABLED = (
    os.getenv(constants.slurm_env.BIOMERO_SHALLOW_ZARR, "false").lower() == "true"
)
if IMPORTER_ENABLED and SHALLOW_ZARR_ENABLED:
    from biomero_schema.zarr import TRANSFER_INPUT_MARKER
# The transfer writes input markers only when both are on.
SHALLOW_ZARR_STORAGE_ENABLED = IMPORTER_ENABLED and SHALLOW_ZARR_ENABLED

EXPORT_SCRIPTS = [constants.IMAGE_EXPORT_SCRIPT]
# Dynamically choose import script based on IMPORTER_ENABLED
if IMPORTER_ENABLED:
    IMPORT_SCRIPTS = [constants.IMPORT_RESULTS_SCRIPT]
    logger.info(f"Using {constants.IMPORT_RESULTS_SCRIPT} "
                f"(importer-enabled workflow)")
else:
    IMPORT_SCRIPTS = [constants.IMAGE_IMPORT_SCRIPT]
    logger.info("Using SLURM_Get_Results.py (standard workflow)")
CONVERSION_SCRIPTS = [constants.CONVERSION_SCRIPT]
DATATYPES = [rstring(constants.transfer.DATA_TYPE_DATASET),
             rstring(constants.transfer.DATA_TYPE_IMAGE),
             rstring(constants.transfer.DATA_TYPE_PLATE),
             rstring(constants.transfer.DATA_TYPE_SCREEN)]
OUTPUT_OPTIONS = [constants.workflow.OUTPUT_RENAME,
                  constants.workflow.OUTPUT_PARENT,
                  constants.workflow.OUTPUT_NEW_DATASET,
                  constants.workflow.OUTPUT_NEW_SCREEN,
                  constants.workflow.OUTPUT_ATTACH,
                  constants.workflow.OUTPUT_CSV_TABLE,
                  constants.workflow.OUTPUT_ATTACH_FILE_OUTPUTS,
                  constants.workflow.OUTPUT_CREATE_ROIS]
# Blueprint qualitative color scheme, used for the ROIs of a workflow. Keep
# these values in Python because OMERO scripts do not load the Blueprint
# JavaScript package.
# https://blueprintjs.com/docs/#core/colors.qualitative-color-schemes
QUALITATIVE_COLOR_SCHEME = (
    "#147EB3",  # cerulean3
    "#29A634",  # forest3
    "#D1980B",  # gold3
    "#D33D17",  # vermilion3
    "#9D3F9D",  # violet3
    "#00A396",  # turquoise3
    "#DB2C6F",  # rose3
    "#8EB125",  # lime3
    "#946638",  # sepia3
    "#7961DB",  # indigo3
)
# Output of this script that shows the uploaded Slurm job log; no other script
# reads it, so it is defined here.
JOB_LOG_OUTPUT = "Job_Log"
# The runner validates the color before any work starts, so a bad value fails
# early; Labels2Rois validates it again for standalone runs.
ROI_COLOR_PATTERN = re.compile(r"#[0-9A-F]{6}")

# What the user sees when a run fails. Only text written for the user is shown
# as is (UserError); the details stay in the activity log and biomero.log.
# SUBMISSION_REFUSED_MESSAGE is a contract with OMERO.biomero, which recognises
# the cluster-refused failure by this sentence (workflow_history.py,
# workflowFailureHints.js): change them together.
SUBMISSION_REFUSED_MESSAGE = (
    "The cluster refused the job. Ask your administrator to check the "
    "workflow's resource settings.")
SUBMISSION_FAILED_MESSAGE = (
    "The workflow could not be submitted to the cluster. Contact your "
    "administrator if this repeats.")
WORKFLOW_FAILED_MESSAGE = (
    "The workflow failed. Contact your administrator if this repeats; the "
    "details are in the script log.")
JOB_SCRIPT_MISSING_MESSAGE = (
    "The job script of this workflow is missing on the cluster. Ask your "
    "administrator to run Slurm Init.")

# Keys of the launcher params that only this script writes
# (``register_detached_launcher`` via ``runScript``) and reads back
# (``resolve_pipeline_inputs``). The Slurm-task keys of the workflow parameters
# are core's ``WF_PARAMS_PREFIX`` and ``WF_FILE_PARAMS_PREFIX``, which the
# metadata views also read. The params are persisted, so the values must not
# change.
LAUNCHER_ZIPFILE = "zipfile"
LAUNCHER_EMAIL = "email"
LAUNCHER_USE_ZARR_FORMAT = "use_zarr_format"
LAUNCHER_OME_ZARR_VERSION = "ome_zarr_version"
LAUNCHER_ROI_LABEL_PATTERN = "roi_label_pattern"
VERSION = "2.10.0b11"
# Ping interval of the OMERO session keepalive; stays well below OMERO's
# default 10-minute session timeout.
SCRIPT_CLIENT_KEEPALIVE_SECONDS = 60


def enable_script_client_keepalive(
    client: omero.client,
    seconds: int = SCRIPT_CLIENT_KEEPALIVE_SECONDS,
) -> None:
    """Keep the OMERO script session alive during long steps.

    OMERO pings the session from a background thread, so the session also
    survives a single step that runs longer than the session timeout.
    A run's first tracker save can catch the analytics views up after a
    rebuild, which takes as long as the rebuild itself.

    Args:
        client (omero.client): The script client that owns the session.
        seconds (int): Interval between keepalive pings.
    """
    client.enableKeepAlive(seconds)
    logger.info(f"Enabled OMERO script-client keepalive every {seconds} seconds")


def ensure_tracking_uuid(value):
    """Keep tracker UUIDs or create one for tracking-disabled deployments."""
    if value is None:
        return uuid4()
    if isinstance(value, UUID):
        return value
    return UUID(str(value))


def is_result_folder_of_workflow(results_root: str, workflow_id: UUID) -> bool:
    """Tell whether the parent folder of a path is named like this workflow.

    ``get_workflow_results_path`` in SLURM_Import_Results.py makes
    ``<...>/<workflow id>/<timestamp>``; this checks only the workflow id
    part, so the result folder of another workflow, a workflow folder and
    most unrelated paths are not accepted.

    Args:
        results_root (str): Resolved path to check.
        workflow_id (UUID): Workflow UUID of this run.

    Returns:
        bool: True if the name of the parent folder is the workflow id.
    """
    return Path(results_root).parent.name == str(workflow_id)


def log_walk_error(walk_error: OSError) -> None:
    """Warn about a folder the marker search could not read."""
    logger.warning(f"Input marker search skipped a folder: {walk_error}")


def remove_input_markers(
        results_path: str, marker_name: str, workflow_id: UUID) -> int:
    """Remove the transfer input markers from one BIOMERO result folder.

    The workflow runner owns this cleanup: the marker is only a working file
    of the transfer, and the importer needs it until the result is imported.
    Only files named exactly like the marker are removed, and only below one
    import's result folder of this workflow. Links are not
    followed, and the search stops at the stores: the result folder holds the
    exported stores directly, and the marker sits at the root of each.

    Args:
        results_path (str): Result folder of one import,
            ``<...>/<workflow id>/<timestamp>``.
        marker_name (str): File name of the input marker; the caller passes
            ``TRANSFER_INPUT_MARKER``, which only loads with shallow Zarr.
        workflow_id (UUID): Workflow UUID of this run; the result folder
            must belong to it.

    Returns:
        int: Number of markers removed.
    """
    results_root = os.path.realpath(results_path)
    if not is_result_folder_of_workflow(results_root, workflow_id):
        logger.warning(
            f"Not removing input markers: {results_root} is not a result "
            f"folder of the form <...>/{workflow_id}/<timestamp>")
        return 0
    if not os.path.isdir(results_root):
        logger.warning(
            f"Not removing input markers: result folder {results_root} "
            "does not exist")
        return 0
    removed = 0
    for directory, subdirectories, file_names in os.walk(
            results_root, onerror=log_walk_error, followlinks=False):
        if directory == results_root:
            continue  # the stores are its subfolders; no marker sits here
        if marker_name in file_names:
            marker_path = os.path.join(directory, marker_name)
            try:
                os.remove(marker_path)
                removed += 1
                logger.info(f"Removed input marker {marker_path}")
            except OSError as remove_error:
                logger.warning(
                    f"Could not remove input marker {marker_path}: "
                    f"{remove_error}")
        subdirectories.clear()  # nothing below a store root is a marker
    logger.info(
        f"Removed {removed} input marker(s) below {results_root}")
    return removed


def remove_input_markers_after_import(
        import_outputs: dict, workflow_id: UUID) -> int:
    """Remove the input markers from the result that was just imported.

    Call this only after the result import succeeded: the importer reads the
    marker during import, and removes it itself only after a local evaluation
    or when the helper kept the full result. It stays in a result that was
    shallowed on the HPC, and in a result the importer did not evaluate.
    This one step covers all of those paths: the importer's removal is
    consume-on-use, this one is the final sweep.

    Args:
        import_outputs (dict): Outputs of the result import script.
        workflow_id (UUID): Workflow UUID of this run.

    Returns:
        int: Number of markers removed.
    """
    if not SHALLOW_ZARR_STORAGE_ENABLED:
        logger.debug(
            "Not removing input markers: shallow Zarr storage is off, so "
            "the transfer wrote none")
        return 0
    results_path_output = constants.results.RESULTS_PATH_OUTPUT
    if not import_outputs or results_path_output not in import_outputs:
        logger.warning(
            f"Cannot remove input markers: the import script returned no "
            f"{constants.results.RESULTS_PATH_OUTPUT} output")
        return 0
    results_path = unwrap(import_outputs[results_path_output])
    if not results_path:
        logger.warning(
            f"Cannot remove input markers: empty "
            f"{constants.results.RESULTS_PATH_OUTPUT} output")
        return 0
    logger.info(
        f"Result import is done; removing input markers from {results_path}")
    return remove_input_markers(
        results_path, TRANSFER_INPUT_MARKER, workflow_id)


def parse_canonical_inputs_output(
        results: Optional[Dict[str, Any]]) -> Tuple[CanonicalInput, ...]:
    """Validate canonical input records returned by Image Transfer.

    Args:
        results (Optional[Dict[str, Any]]): Outputs of the Image Transfer
            script.

    Returns:
        Tuple[CanonicalInput, ...]: The recorded inputs; empty when the
        script returned none.

    Raises:
        ValueError: If the output is not a JSON list.
    """
    if not results or constants.results.CANONICAL_INPUTS_OUTPUT not in results:
        logger.debug(
            f"Image Transfer returned no "
            f"{constants.results.CANONICAL_INPUTS_OUTPUT} output")
        return ()
    raw_value = unwrap(results[constants.results.CANONICAL_INPUTS_OUTPUT])
    if not raw_value:
        logger.debug(
            f"Image Transfer returned an empty "
            f"{constants.results.CANONICAL_INPUTS_OUTPUT} "
            "output")
        return ()
    payload = json.loads(raw_value)
    if not isinstance(payload, list):
        raise ValueError(
            f"{constants.results.CANONICAL_INPUTS_OUTPUT} must contain a "
            f"JSON list")
    return tuple(CanonicalInput.from_dict(item) for item in payload)


def record_canonical_input_snapshot(
    slurm_client,
    workflow_id,
    export_task_id,
    canonical_inputs,
    zarr_workflow=True,
):
    """Record the immutable canonical input snapshot in workflow tracking."""
    if not canonical_inputs:
        # Only Zarr workflows are expected to have a snapshot; without one
        # the result import skips shallowing and keeps full results.
        logger.log(
            logging.WARNING if zarr_workflow else logging.DEBUG,
            "Image Transfer returned no complete canonical input snapshot "
            f"for workflow {workflow_id} (Zarr workflow: {zarr_workflow}); "
            "result import will not shallow and results stay full",
        )
        return False
    if not slurm_client.track_workflows:
        logger.info(
            "Workflow tracking is disabled for %s; the canonical input "
            "snapshot is not recorded and result processing will use returned "
            "pixel identity matching",
            workflow_id,
        )
        return False
    logger.info(
        "Image Transfer returned %s canonical input record(s) for workflow %s; "
        "persisting the immutable task snapshot",
        len(canonical_inputs),
        workflow_id,
    )
    slurm_client.workflowTracker.record_canonical_inputs(
        workflow_id,
        export_task_id,
        tuple(canonical_inputs),
    )
    logger.info(
        "Recorded canonical input snapshot in the workflow event store for %s",
        workflow_id,
    )
    return True

# ---------------------------------------------------------------------------
# Detached execution
# ---------------------------------------------------------------------------
# A workflow run can outlive the OMERO session that started it: transfer,
# conversion, Slurm monitoring and result import together take longer than a
# browser tab (or an OMERO session timeout) can be relied on to stay open.
#
# When detached mode is enabled this script does the validation and bookkeeping
# only, records everything the run needs in a "launcher" task, and returns.
# A supervisor thread in the OMERO processor (see NL-BIOMERO's processor.py)
# picks the launcher task up and calls execute_workflow_pipeline() below in a
# background thread, so the very same pipeline code runs either way.
#
# Detached mode is opt-in because it needs that supervisor to be present: on a
# deployment with a stock processor the launcher task would never be executed.
# Core provides the mechanisms (the launcher marker, the atomic claim, the
# cancel request); what a launcher records and how a run resumes is decided
# here, in this script.


# The detached runner cannot use omero.scripts.ProcessCallbackI: it has no
# script session of its own to receive the callback on. The supervisor installs
# a polling runner here instead; every sub-script launch in this module goes
# through run_omero_script() so that both modes share one code path.
SCRIPT_RUNNER = None


def run_omero_script(client, svc, script_id, inputs, **kwargs):
    """Run a sub-script through the runner this process was given."""
    runner = SCRIPT_RUNNER or runOMEROScript
    return runner(client, svc, script_id, inputs, **kwargs)


def register_detached_launcher(client: Any,
                               slurmClient: SlurmClient,
                               wf_id: UUID,
                               task_name: str,
                               selected_workflow_names: List[str],
                               derived_params: Dict[str, Any]) -> UUID:
    """Record everything a detached run needs, as a launcher task.

    The task's params are the hand-over to the supervisor: every input of this
    script (so the pipeline can read them back through a stand-in client) plus
    the values the script derived from them. They stay in the event store with
    the workflow, which anyone who can read the event store can read anyway.

    Args:
        client (Any): OMERO script client (or a stand-in) whose inputs are
            recorded.
        slurmClient (SlurmClient): Active SLURM client, whose tracker records
            the task.
        wf_id (UUID): Workflow the launcher belongs to.
        task_name (str): Name of the launching script, from
            constants.LAUNCHER_TASK_NAMES.
        selected_workflow_names (List[str]): Workflows the user actually
            chose.
        derived_params (Dict[str, Any]): Derived values the pipeline needs
            (zipfile, group, ...).

    Returns:
        UUID: The launcher task ID.
    """
    launcher_params = {**(client.getInputs(unwrap=True) or {}),
                       **derived_params,
                       constants.launcher_params.WORKFLOWS: list(selected_workflow_names)}
    task_id = slurmClient.workflowTracker.add_launcher_task(
        wf_id, task_name, VERSION,
        launcher_params.get(constants.transfer.IDS), launcher_params)
    logger.info(f"Queued detached workflow {wf_id} (launcher task {task_id}) "
                f"for {list(selected_workflow_names)}")
    return task_id


def resolve_selected_output(client) -> dict:
    """Which result outputs the user asked for.

    An output counts as selected when it has a value other than "No", and a
    new Dataset / Screen also counts when an explicit target ID was given
    instead of a name.

    Args:
        client: OMERO script client, or a stand-in serving recorded inputs.

    Returns:
        dict: One boolean per entry in OUTPUT_OPTIONS.
    """
    selected_output = {}
    dataset_id_override = unwrap(client.getInput(
        constants.results.OUTPUT_ATTACH_NEW_DATASET_ID))
    screen_id_override = unwrap(client.getInput(
        constants.results.OUTPUT_ATTACH_NEW_SCREEN_ID))
    for output_option in OUTPUT_OPTIONS:
        selected_op = unwrap(client.getInput(output_option))
        if (not selected_op) or (
            selected_op == constants.workflow.NO) or (
                type(selected_op) == list and constants.workflow.NO in selected_op):
            # Still treat as selected if an explicit ID override was given
            if output_option == constants.workflow.OUTPUT_NEW_DATASET and dataset_id_override:
                selected_output[output_option] = True
            elif output_option == constants.workflow.OUTPUT_NEW_SCREEN and screen_id_override:
                selected_output[output_option] = True
            else:
                selected_output[output_option] = False
        else:
            selected_output[output_option] = True
            logger.debug(
                f"Selected: {output_option} >> [{selected_op}]")
    return selected_output


def resolve_pipeline_inputs(client: Any,
                            conn: BlitzGateway,
                            slurmClient: SlurmClient,
                            params: Dict[str, Any]) -> Dict[str, Any]:
    """Rebuild execute_workflow_pipeline()'s arguments from a launcher task.

    What the launching script recorded is used as-is. Anything missing is
    derived the way runScript() derives it, which is what lets a batch child
    inherit only its parent's raw inputs.

    Args:
        client (Any): Stand-in client serving the launcher task's recorded
            inputs.
        conn (BlitzGateway): OMERO connection for the requesting user.
        slurmClient (SlurmClient): Active SLURM client.
        params (Dict[str, Any]): The launcher task's params.

    Returns:
        Dict[str, Any]: Keyword arguments for execute_workflow_pipeline().
    """
    workflows = list(params.get(constants.launcher_params.WORKFLOWS) or [])
    selected_output = params.get(constants.launcher_params.SELECTED_OUTPUT)
    if selected_output is None:
        selected_output = resolve_selected_output(client)
    workflow_params = {}
    workflow_file_params = {}
    for name in workflows:
        recorded = params.get(f"{WF_PARAMS_PREFIX}{name}")
        recorded_files = params.get(f"{WF_FILE_PARAMS_PREFIX}{name}")
        if recorded is None or recorded_files is None:
            all_params = slurmClient.get_workflow_parameters(name)
            recorded = {k: v for k, v in all_params.items()
                        if not v['file_attachment']}
            recorded_files = {k: v for k, v in all_params.items()
                              if v['file_attachment']}
        workflow_params[name] = recorded
        workflow_file_params[name] = recorded_files
    roi_label_pattern = params.get(LAUNCHER_ROI_LABEL_PATTERN)
    if roi_label_pattern is None:
        descriptors = [slurmClient.generic_descriptor_from_github(name)
                       for name in workflows]
        roi_label_pattern, roi_warning = validate_roi_output_request(
            client, conn, selected_output, descriptors)
        if roi_warning:
            logger.warning(roi_warning)
    use_zarr_format = params.get(LAUNCHER_USE_ZARR_FORMAT)
    if use_zarr_format is None:
        use_zarr_format = unwrap(client.getInput(
            constants.workflow.USE_ZARR_FORMAT))
    ome_zarr_version = (
        params.get(LAUNCHER_OME_ZARR_VERSION)
        or unwrap(client.getInput(constants.transfer.OME_VERSION))
        or constants.transfer.OME_ZARR_VERSION_0_4
    ) if use_zarr_format else constants.transfer.OME_ZARR_VERSION_0_4
    return {
        constants.launcher_params.WORKFLOWS: workflows,
        constants.launcher_params.SELECTED_OUTPUT: selected_output,
        "_workflow_params": workflow_params,
        "_workflow_file_params": workflow_file_params,
        LAUNCHER_EMAIL: params.get(LAUNCHER_EMAIL) or getOmeroEmail(client, conn),
        constants.launcher_params.GROUP: (
            params.get(constants.launcher_params.GROUP)
            or conn.getGroupFromContext().id),
        LAUNCHER_USE_ZARR_FORMAT: use_zarr_format,
        LAUNCHER_OME_ZARR_VERSION: ome_zarr_version,
        LAUNCHER_ROI_LABEL_PATTERN: roi_label_pattern or "",
        constants.launcher_params.OUTPUT_SETTINGS: (
            params.get(constants.launcher_params.OUTPUT_SETTINGS)
            or build_output_settings(client, selected_output)),
        LAUNCHER_ZIPFILE: params.get(LAUNCHER_ZIPFILE),
    }


def build_output_settings(client, selected_output) -> dict:
    """Collect the resolved output choices, for provenance on the Slurm task.

    Recorded alongside the Slurm job parameters so that a run's result
    destinations can be read back from the event store later on.
    """
    settings = {constants.transfer.DATA_TYPE: unwrap(
                    client.getInput(constants.transfer.DATA_TYPE)),
                constants.transfer.IDS: unwrap(
                    client.getInput(constants.transfer.IDS)),
                constants.CLEANUP: unwrap(client.getInput(constants.CLEANUP)),
                "original_pixels_not_required": unwrap(client.getInput(
                    constants.workflow.SKIP_ORIGINAL_PIXEL_COMPARISON)) is True}
    for option in OUTPUT_OPTIONS:
        settings[option] = unwrap(client.getInput(option))
        settings[f"{option}_selected"] = selected_output.get(option, False)
    for override in (constants.results.OUTPUT_ATTACH_NEW_DATASET_ID,
                     constants.results.OUTPUT_ATTACH_NEW_SCREEN_ID):
        settings[override] = unwrap(client.getInput(override))
    return settings


def resolve_workflow_color(color_override: Optional[str],
                           workflow_id: Union[str, UUID]) -> str:
    """Return the ROI color of a workflow.

    The result import scripts and Labels2Rois receive this resolved value, so
    the color is decided once, here.

    Args:
        color_override (Optional[str]): Optional ``#RRGGBB`` color chosen by
            the user.
        workflow_id (Union[str, UUID]): UUID of the workflow, used to pick a
            palette color deterministically when there is no override.

    Returns:
        The override in upper case, or the palette color of the workflow.

    Raises:
        ValueError: If the override is not in ``#RRGGBB`` format.
    """
    color = str(color_override or "").strip().upper()
    if color:
        if not ROI_COLOR_PATTERN.fullmatch(color):
            raise UserError(
                "Workflow color must be empty or use #RRGGBB format")
        return color
    return QUALITATIVE_COLOR_SCHEME[
        UUID(str(workflow_id)).int % len(QUALITATIVE_COLOR_SCHEME)
    ]


def get_roi_script_capability(conn: BlitzGateway) -> dict:
    """Ask OMERO whether its optional Labels2Rois script is installed."""
    svc = conn.getScriptService()
    matches = [script for script in svc.getScripts()
               if unwrap(script.getName()) == constants.LABELS_TO_ROIS_SCRIPT]
    if not matches:
        return {"available": False,
                "reason": "The Labels2Rois utility script is not installed."}
    return {"available": True, "reason": None,
            "script_id": int(unwrap(matches[0].id))}


def validate_roi_output_request(client, conn, selected_output,
                                selected_descriptors):
    """Validate and normalize ROI output settings before expensive work."""
    if not selected_output.get(constants.workflow.OUTPUT_CREATE_ROIS, False):
        return "", None

    data_type = unwrap(client.getInput(constants.transfer.DATA_TYPE))
    if data_type == constants.transfer.DATA_TYPE_PLATE:
        selected_output[constants.workflow.OUTPUT_CREATE_ROIS] = False
        return "", (
            "ROI postprocessing for Plate workflows is not yet supported; "
            "the Plate result will still be imported."
        )

    # An optional integration must remain backward compatible. Check for the
    # utility first so older deployments merely ignore this requested output,
    # even if they cannot validate its remaining settings.
    capability = get_roi_script_capability(conn)
    if not capability["available"]:
        selected_output[constants.workflow.OUTPUT_CREATE_ROIS] = False
        return "", (
            "ROI postprocessing was requested but will be skipped: "
            f"{capability['reason']}"
        )

    imports_images = (
        selected_output.get(constants.workflow.OUTPUT_NEW_DATASET, False)
        or selected_output.get(constants.workflow.OUTPUT_NEW_SCREEN, False)
    )
    if not imports_images:
        raise UserError(
            "ROI creation requires importing result images into a Dataset or Screen."
        )

    roi_shape = unwrap(client.getInput(constants.workflow.ROI_SHAPE)) or "Polygon"
    if roi_shape not in ("Polygon", "Mask"):
        raise UserError("ROI shape must be Polygon or Mask")

    pattern = (unwrap(client.getInput(constants.workflow.ROI_LABEL_PATTERN))
               or "").strip()
    if not pattern:
        image_outputs = [
            output
            for descriptor in selected_descriptors
            for output in descriptor.get("outputs", [])
            if str(output.get("type", "")).lower() == "image"
        ]
        all_images_are_labels = bool(image_outputs) and all(
            "label" in [str(value).lower() for value in
                        (output.get("sub-type") or output.get("subtype") or [])]
            for output in image_outputs
        )
        # A label-only descriptor is definitive. Otherwise leave the selector
        # empty: result import performs conservative best-effort selection per
        # matched source image instead of asking users to predict filenames.
        if all_images_are_labels:
            pattern = "*"

    return pattern, None


def validate_importer_write_access(slurmClient: SlurmClient, conn: BlitzGateway, client: omscripts.client) -> None:
    """
    Check if we have write access to importer storage before starting workflow.
    
    This performs an early validation to ensure we can write to the permanent
    storage location that will be needed if using the importer workflow. This
    allows us to fail fast with a clear error message before doing expensive
    SLURM operations.
    
    Args:
        slurmClient: Active SLURM client connection
        conn: OMERO BlitzGateway connection
        client: OMERO script client needed for script execution
        
    Raises:
        RuntimeError: If write access validation fails
    """
    if not IMPORTER_ENABLED:
        logger.info("Importer not enabled, skipping write access check")
        return
        
    logger.info("Validating importer write access before starting workflow")
    
    try:
        group_name = conn.getGroupFromContext().getName()
        
        # Call the import results script with write access check enabled
        svc = conn.getScriptService()
        scripts = svc.getScripts()
        
        # Find the import script
        script_matches = [(unwrap(s.id), unwrap(s.getVersion()), unwrap(s.getName()))
                         for s in scripts if unwrap(s.getName()) in IMPORT_SCRIPTS]
        
        if not script_matches:
            raise RuntimeError(f"Import script not found: {IMPORT_SCRIPTS}")
            
        script_id, script_version, script_name = script_matches[0]
        
        # Get a valid job ID from the list instead of using a dummy value
        # We need this because the script validates job IDs against completed jobs
        try:
            # Get list of completed jobs to find a valid job ID for validation
            dummy_job_id = "validation_check"
            
            # Try to get available job list from slurmClient
            if hasattr(slurmClient, 'list_completed_jobs'):
                completed_jobs_list = slurmClient.list_completed_jobs()
                if completed_jobs_list:
                    # Use the first available job ID for validation
                    dummy_job_id = completed_jobs_list[0]
                    logger.info(f"Using job ID '{dummy_job_id}' for write access validation")
                else:
                    logger.warning("No completed jobs found, using fallback job ID")
                    dummy_job_id = "1"  # Basic fallback
            
        except Exception as job_list_error:
            logger.warning(f"Could not get completed jobs list for validation: {job_list_error}")
            # If we can't get the job list, we'll have to skip this validation
            # or use a very basic fallback
            dummy_job_id = "1"
        
        # Prepare inputs for write access validation (DRY-RUN ONLY)
        # The import script declares several of its switches as
        # non-optional, so spell them out rather than relying on the
        # defaults being filled in for a dry run.
        inputs = {
            constants.results.TEST_WRITE_PERMISSIONS_ONLY: rbool(True),
            constants.results.OUTPUT_SLURM_JOB_ID: rstring(dummy_job_id),
            constants.results.OUTPUT_COMPLETED_JOB: rbool(True),
            constants.results.OUTPUT_ATTACH_PROJECT: rbool(False),
            constants.results.OUTPUT_ATTACH_DATASET: rbool(False),
            constants.results.OUTPUT_ATTACH_PLATE: rbool(False),
            constants.results.OUTPUT_ATTACH_OG_IMAGES: rbool(False),
            constants.results.OUTPUT_ATTACH_NEW_DATASET: rbool(False),
            constants.results.OUTPUT_ATTACH_NEW_SCREEN: rbool(False),
            constants.results.OUTPUT_ATTACH_TABLE: rbool(False)
        }
        
        logger.info(f"Calling {script_name} for write access validation with job ID: {dummy_job_id}")
        
        try:
            rv, job = run_omero_script(client, svc, script_id, inputs)
            
            # Check if the script executed successfully
            if rv is None or job is None:
                raise RuntimeError("No response from write access validation script")
            
            # Get job status ID for logging
            job_status_id = None
            try:
                job_status = job.getStatus()
                job_status_id = unwrap(job_status.getId())
                logger.debug(f"Write access validation job status ID: {job_status_id}")
            except Exception as job_error:
                logger.warning(f"Could not get job status: {job_error}")
            
            # Get message content
            message = ""
            if constants.results.MESSAGE_OUTPUT in rv:
                message = unwrap(rv[constants.results.MESSAGE_OUTPUT])
                if message:
                    logger.info(f"Write access validation message: {message}")
            
            # Check for any failure indicators
            failure_indicators = [
                "Script execution failed:",
                "Permission denied", 
                "FAILED:",
                "RuntimeError:",
                "Exception:",
                "ERROR:"
            ]
            
            # Fail if: status indicates error (6=Error, 9=Cancelled) OR message contains failure indicators
            if (job_status_id in [6, 9] or 
                any(indicator in message for indicator in failure_indicators)):
                error_message = message or f"Script failed with status ID: {job_status_id}"
                raise RuntimeError(error_message)
            
            # If we got here without failures, treat as success
            logger.info("Write access validation completed successfully")
            return
                
        except RuntimeError:
            # Re-raise RuntimeError as-is (these are our validation failure messages)
            raise
        except Exception as script_error:
            # Handle unexpected script execution errors
            raise RuntimeError(f"Unexpected error during write access validation: {str(script_error)}")
            
    except Exception as e:
        # The validation worked, but found an issue that prevents workflow execution
        error_msg = f"Write access validation failed - workflow cannot proceed.\\n" + \
                   f"{str(e)}"
        logger.error(error_msg)
        raise RuntimeError(error_msg)


def validate_remote_shallower_ready(slurmClient: SlurmClient,
                                    use_zarr_format: bool) -> None:
    """Warn before workflow submission when remote shallowing cannot run.

    A missing helper image is not fatal: the results stay full. An installed
    image that fails validation still stops the workflow.
    """
    if not (SHALLOW_ZARR_STORAGE_ENABLED and use_zarr_format
            and slurmClient.remote_shallow_zarr):
        logger.debug(
            "Remote shallower readiness check skipped: "
            f"importer={IMPORTER_ENABLED}, "
            f"BIOMERO_SHALLOW_ZARR={SHALLOW_ZARR_ENABLED}, "
            f"use_zarr_format={use_zarr_format}, "
            f"remote_shallow_zarr={slurmClient.remote_shallow_zarr}"
        )
        return

    from biomero.remote_shallower import (
        image_spec,
        resolve_helper_image,
        validate_installed_tool,
    )

    # A missing helper image warns here (preflight) and again when the result
    # stage runs; the second is intended, the first lets an admin see it early.
    shallower_image = resolve_helper_image()
    if shallower_image is None:
        return
    spec = image_spec(slurmClient, shallower_image)
    ready, pending = slurmClient._partition_existing_images([spec])
    if pending or not ready:
        logger.warning(
            f"Remote shallower image missing or invalid: {spec['destination']}. "
            "Ask an administrator to run SLURM Init Environment and verify "
            "the image with SLURM Check Setup; this workflow keeps its full "
            "results.")
        return
    validate_installed_tool(slurmClient, spec["destination"])
    destination = spec["destination"]
    logger.info(f"Remote shallower image {destination} is ready; results "
                "will be shallowed remotely on Slurm")


class UserError(ValueError):
    """A failure whose text is written for the user and is shown as is.

    Any other exception stays in the log: its text can hold commands, paths
    and the scheduler's own output, which users should not see.
    """


def submission_failure_message(error: BaseException) -> str:
    """Return the sentence to show when submitting a workflow failed.

    Args:
        error: What the submission raised.

    Returns:
        str: The refused sentence when the scheduler rejected the job (core's
            ``SUBMISSION_REJECTED_EXIT_CODE``), the generic submission
            sentence otherwise. Neither holds the command or its output.
    """
    if (isinstance(error, UnexpectedExit)
            and error.result.exited == constants.SUBMISSION_REJECTED_EXIT_CODE):
        return SUBMISSION_REFUSED_MESSAGE
    return SUBMISSION_FAILED_MESSAGE


def failure_message(error: BaseException, wf_id: Optional[UUID]) -> str:
    """Return the Message output for a failed run.

    Args:
        error: What the run raised.
        wf_id: The workflow ID, when the run was recorded.

    Returns:
        str: The text of a ``UserError`` as is, a fixed sentence for anything
            else, followed by the workflow ID when there is one.
    """
    text = str(error) if isinstance(error, UserError) else WORKFLOW_FAILED_MESSAGE
    return f"{text} Workflow ID: {wf_id}." if wf_id else text


def ensure_member_of_session_group(client, conn) -> None:
    """Refuse to run in an OMERO group the user is not a member of.

    An administrator can start a script in any group, but the import links
    the results to a group the user must belong to, so a run in another group
    fails after the transfer and the analysis. Stop before any of that.
    """
    context = conn.getEventContext()
    if context.groupId in context.memberOfGroups:
        return
    errormsg = ("ERROR: You are not a member of the OMERO group this "
                "workflow was started in. Join the group, or switch to one "
                "of your own groups, and start the workflow again.")
    client.setOutput(constants.results.MESSAGE_OUTPUT, rstring(errormsg))
    raise UserError(errormsg)


def runScript() -> None:
    """Main entry point for the SLURM workflow execution script.

    Orchestrates the complete workflow lifecycle including SLURM client setup,
    OMERO script parameter configuration, user input validation, and the full
    data processing pipeline from export through import.

    The processing pipeline includes:
        - Export data from OMERO to SLURM
        - Convert data formats if needed (with ZARR optimization)
        - Execute selected computational workflows
        - Monitor job completion
        - Import results back to OMERO
        - Handle cleanup and error recovery

    Uses the biomero framework to maintain persistent connections to both
    OMERO and SLURM for robust data transfer and job management.

    Raises:
        Exception: Various exceptions during workflow execution, all logged
            and handled gracefully.
    """
    shallow_state = ("enabled by flags"
                     if SHALLOW_ZARR_STORAGE_ENABLED
                     else "disabled, results stay full")
    logger.info(
        f"Shallow Zarr results: BIOMERO_SHALLOW_ZARR={SHALLOW_ZARR_ENABLED}, "
        f"IMPORTER_ENABLED={IMPORTER_ENABLED}; shallowing is {shallow_state}"
    )
    # --------------------------------------------
    # :: Slurm Client ::
    # --------------------------------------------
    # Start by setting up the Slurm Client from configuration files.
    # We will use the client to connect via SSH to Slurm to send data and
    # commands.
    with SlurmClient.from_config() as slurmClient:
        # --------------------------------------------
        # :: Script definition ::
        # --------------------------------------------
        # Script name, description and parameters are defined here.
        # These parameters will be recognised by the Insight and web clients
        # and populated with the currently selected Image(s)/Dataset(s)
        params = JobParams()
        params.authors = ["Torec Luik"]
        params.version = VERSION
        params.description = f'''Script to run a workflow on the Slurm cluster.

        This runs a script remotely on your Slurm cluster.
        Connection ready? << {slurmClient.validate()} >>

        Select one or more of the workflows below to run them on the given
        Datasets / Images / Plates.

        Parameters for workflows are automatically generated from their Github.
        Versions are only those currently available on your Slurm cluster.

        Results will be imported back into OMERO with the selected settings.

        If you need different Slurm settings (like memory increase), ask your
        OMERO admin.
        '''
        params.name = 'Slurm Workflow'
        params.contact = 'cellularimaging@amsterdamumc.nl'
        params.institutions = ["Amsterdam UMC"]
        params.authorsInstitutions = [[1]]
        # Default script parameters that we want to know for all workflows:
        # input and output.
        email_descr = "Do you want an email if your job is done or cancelled?"

        ome_zarr_versions = [rstring(constants.transfer.OME_ZARR_VERSION_0_4),
                             rstring(constants.transfer.OME_ZARR_VERSION_0_5)]

        input_list = [
            omscripts.String(
                constants.transfer.DATA_TYPE, optional=False, grouping="01.1",
                description="The data you want to work with.",
                values=DATATYPES,
                default=constants.transfer.DATA_TYPE_DATASET),
            omscripts.List(
                constants.transfer.IDS, optional=False, grouping="01.2",
                description="List of Dataset IDs or Image IDs").ofType(
                    rlong(0)),
            omscripts.Bool(constants.workflow.EMAIL, grouping="01.3",
                           description=email_descr,
                           default=True),
            omscripts.Bool(constants.workflow.USE_ZARR_FORMAT, grouping="01.4",
                           description="Skip TIFF conversion and run "
                           "workflows directly on ZARR data (experimental). "
                           "Use this for workflows that support ZARR input.",
                           default=False),
            omscripts.String(
                            constants.transfer.OME_VERSION, grouping="01.4.1",
                            description="Ome-zarr version", values=ome_zarr_versions,
                            default=constants.transfer.OME_ZARR_VERSION_0_4),
            omscripts.Bool(constants.workflow.SKIP_ORIGINAL_PIXEL_COMPARISON,
                           optional=True, grouping="01.4.2", default=False,
                           description="Trust that this workflow does not need to return original pixels when shallow storage is enabled."),
            omscripts.Bool(constants.workflow.SELECT_IMPORT,
                           optional=False,
                           grouping="02",
                           description="Select one or more options below:",
                           default=True),
            omscripts.String(constants.workflow.OUTPUT_RENAME,
                             optional=True,
                             grouping="02.7",
                             description="A new name for the imported images. You can use variables {original_file}, {original_ext}, {file}, and {ext}. E.g. {original_file}_nuclei_mask.{ext} or {file}_processed.{original_ext}",
                             default=constants.workflow.NO),
            omscripts.Bool(constants.workflow.OUTPUT_PARENT,
                           optional=True, grouping="02.2",
                           description="Attach zip to parent project/plate",
                           default=True),
            omscripts.Bool(constants.workflow.OUTPUT_ATTACH,
                           optional=True,
                           grouping="02.4",
                           description="Attach all resulting images to original images as attachments",
                           default=False),
            omscripts.String(constants.workflow.OUTPUT_NEW_DATASET, optional=True,
                             grouping="02.5",
                             description="Name for the new dataset w/ result images",
                             default=constants.workflow.NO),
            omscripts.String(constants.workflow.OUTPUT_NEW_SCREEN, optional=True,
                             grouping="02.5.1",
                             description="Name for the new screen w/ result images",
                             default=constants.workflow.NO),
            omscripts.Bool(
                constants.results.IMPORT_PLATE_LABEL_PREVIEW,
                optional=True,
                grouping="02.5.2",
                description=(
                    "For Plate workflows imported into a Screen, also register "
                    "a separate Plate whose pixels show one common result label "
                    "at every image position. Requires importer-backed shallow "
                    "Zarr storage."
                ),
                default=False),
            omscripts.String(
                constants.results.PLATE_LABEL_PREVIEW_NAME,
                optional=True,
                grouping="02.5.3",
                description=(
                    "Optional exact OME-Zarr label name for the Plate preview. "
                    "Leave empty to use the only label common to every image; "
                    "ambiguous results skip the optional preview."
                ),
                default=""),
            omscripts.Bool(constants.workflow.OUTPUT_DUPLICATES,
                           optional=True,
                           grouping="02.6",
                           description="If a dataset already matches this name, still make a new one?",
                           default=False),
            omscripts.Long(constants.results.OUTPUT_ATTACH_NEW_DATASET_ID,
                           optional=True,
                           grouping="02.61",
                           description="Pinpoint an exact Dataset by OMERO ID. If provided, this ID wins over name lookup and Allow duplicate settings."),
            omscripts.Long(constants.results.OUTPUT_ATTACH_NEW_SCREEN_ID,
                           optional=True,
                           grouping="02.62",
                           description="Pinpoint an exact Screen by OMERO ID. If provided, this ID wins over name lookup and Allow duplicate settings."),
            omscripts.Bool(constants.workflow.OUTPUT_CSV_TABLE,
                           optional=False,
                           grouping="02.8",
                           description="Any resulting csv files will be added as OMERO.table to parent dataset/plate",
                           default=True),
            omscripts.Bool(constants.workflow.OUTPUT_ATTACH_FILE_OUTPUTS,
                           optional=True,
                           grouping="02.85",
                           description="Attach individual non-image output files (arrays, model weights, configs) as OMERO file annotations. Useful for bilayers workflows with 'array', 'file', or 'executable' output types.",
                           default=False),
            omscripts.String(
                constants.workflow.OUTPUT_ATTACH_FILE_OUTPUTS_TARGET,
                optional=True,
                grouping="02.85",
                description=(
                    "Where to link individual file annotations. Auto uses the "
                    "selected result destination when present, otherwise the "
                    "input Dataset or Plate."
                ),
                values=[rstring(value) for value in
                        constants.file_output_targets.USER_VALUES],
                default=constants.file_output_targets.INPUT_CONTAINER),
            omscripts.Bool(constants.workflow.OUTPUT_CREATE_ROIS,
                           optional=True,
                           grouping="02.86",
                           description="After importing label images, create ROIs on their original source images. Requires Dataset or Screen image import.",
                           default=False),
            omscripts.String(constants.workflow.ROI_LABEL_PATTERN,
                             optional=True,
                             grouping="02.87",
                             description="Optional advanced glob override for label result basenames, e.g. *_cp_masks.tif. Leave empty for automatic best-effort selection.",
                             default=""),
            omscripts.String(constants.workflow.ROI_SHAPE,
                             optional=True,
                             grouping="02.88",
                             description="OMERO ROI representation",
                             values=[rstring("Polygon"), rstring("Mask")],
                             default="Polygon"),
            omscripts.String(constants.workflow.ROI_COLOR,
                             optional=True,
                             grouping="02.885",
                             description="Optional #RRGGBB ROI color override. Leave empty to derive a stable color from the workflow run UUID.",
                             default=""),
            omscripts.Bool(constants.workflow.ROI_DELETE_LABEL_IMAGES,
                           optional=True,
                           grouping="02.89",
                           description="Delete converted label images from OMERO after successful ROI creation. Workflow files remain in result storage.",
                           default=False),
            omscripts.Bool(constants.workflow.ROI_CLEAR_EXISTING,
                           optional=True,
                           grouping="02.90",
                           description="Delete existing ROIs from the original images before adding this workflow's ROIs.",
                           default=False),
            omscripts.String(constants.workflow.ROI_CLEAR_FILTER,
                             optional=True,
                             grouping="02.91",
                             description="Optional case-sensitive text filter for ROI names to delete. Empty deletes all existing ROIs when clearing is enabled.",
                             default=""),
            omscripts.Bool(constants.CLEANUP,
                           optional=True,
                           grouping="02.9", 
                           description="Cleanup temporary files after completion (default: True). Turn off for debugging.",
                           default=True),
            omscripts.String(constants.conversion.PARENT_WORKFLOW_ID,
                             optional=True,
                             grouping="99",
                             description="Set by the batched workflow script; leave empty.")

        ]
        # Generate script parameters for all our workflows
        (wf_versions, _) = slurmClient.get_all_image_versions_and_data_files()
        na = ["Not Available!"]
        _workflow_params = {}
        _workflow_file_params = {}  # file-attachment params keyed by param_id
        _workflow_available_versions = {}
        _workflow_descriptors = {}
        # All currently configured workflows
        workflows = wf_versions.keys()
        for group_incr, wf in enumerate(workflows):
            # increment per wf, determines UI order
            new_position = group_incr+3
            if new_position > 9:
                parameter_group = f"{new_position}"
            else:
                parameter_group = f"0{new_position}"
            _workflow_available_versions[wf] = wf_versions.get(
                wf, na)
            # Get the workflow parameters (dynamically) from their repository
            _all_wf_params = slurmClient.get_workflow_parameters(wf)
            _workflow_params[wf] = {k: v for k, v in _all_wf_params.items() if not v['file_attachment']}
            _workflow_file_params[wf] = {k: v for k, v in _all_wf_params.items() if v['file_attachment']}
            descriptor = slurmClient.generic_descriptor_from_github(wf)
            _workflow_descriptors[wf] = descriptor
            wf_descr = descriptor['description']
            # Build value-choices lookup from the descriptor (scoped per wf,
            # so param name collisions across workflows are not an issue)
            value_choices_map = {
                inp['id']: [rstring(v) for v in inp['value-choices']]
                for inp in descriptor.get('inputs', [])
                if inp.get('value-choices')
            }
            # Main parameter to select this workflow for execution
            wf_ = omscripts.Bool(wf, grouping=parameter_group, default=False,
                                 description=wf_descr)
            input_list.append(wf_)
            # Select an available container image version to execute on Slurm
            version_descr = f"Version of the container of {wf}"
            wf_v = omscripts.String(f"{wf}_Version",
                                    grouping=f"{parameter_group}.0",
                                    description=version_descr,
                                    values=_workflow_available_versions[wf])
            input_list.append(wf_v)
            # Create a script parameter for all workflow parameters
            for param_incr, (k, param) in enumerate(_workflow_params[
                    wf].items()):
                # Convert the parameter type to om(ero)type
                omtype_param = slurmClient.convert_param_type_to_omtype(
                    param["type"],
                    param["default"],
                    param["name"],
                    description=param["description"],
                    default=param["default"],
                    grouping=f"{parameter_group}.{param_incr+1}",
                    optional=True,  # always optional: params from other workflows must not block this one
                    **({"values": value_choices_map[k]} if k in value_choices_map else {})
                )
                # To allow 'duplicate' params, add the wf to uniqueify them
                # we have to remove this prefix later again, before passing
                # them to BIOMERO (as the wf will not understand these params)
                omtype_param._name = f"{wf}_|_{omtype_param._name}"
                input_list.append(omtype_param)
            # File-attachment params: exposed as List(Long) of OMERO FileAnnotation IDs
            # They live under a FILE_ prefix so run_workflow can tell them apart.
            num_reg = len(_workflow_params[wf])
            for fp_incr, (k, fp) in enumerate(_workflow_file_params[wf].items()):
                fmt_str = ", ".join(fp['format']) if fp['format'] else "any"
                fp_param = omscripts.List(
                    f"{wf}_|_FILE_{k}",
                    optional=True,  # required-ness is enforced per selected workflow at runtime
                    grouping=f"{parameter_group}.{num_reg + fp_incr + 1}",
                    description=(
                        f"[{fp['type'].capitalize()} attachment] {fp['description']}"
                        f" Accepted formats: {fmt_str}."
                        f" Provide one or more OMERO FileAnnotation IDs."
                    ),
                ).ofType(rlong(0))
                input_list.append(fp_param)
        # Finish setting up the Omero script UI
        inputs = {
            f"{p._name}": p for p in input_list
        }
        params.inputs = inputs
        # Reload instead of caching
        params.namespaces = [omero.constants.namespaces.NSDYNAMIC]
        client = omscripts.client(params)
        enable_script_client_keepalive(client)

        # --------------------------------------------
        # :: Workflow execution ::
        # --------------------------------------------
        # Here we actually run the chosen workflows on the chosen data
        # on Slurm.
        # Steps:
        # 1. Push selected data to Slurm
        # 2. Unpack data on Slurm
        # 3. Create Slurm jobs for all workflows
        # 4. Check Slurm job statuses
        # 5. When completed, pull and upload data to Omero
        try:

            # Display startup banner - only shown during actual execution
            # Dynamic centering for version string to handle varying lengths
            version_text = f"SLURM Workflow Runner {VERSION}"
            total_width = 62  # Inner width of the box
            padding = (total_width - len(version_text)) // 2
            right_pad = total_width - len(version_text) - padding
            padded_version = f"{' ' * padding}{version_text}{' ' * right_pad}"

            logger.info(f"""
            ╔══════════════════════════════════════════════════════════════╗
            ║  ██████  ██  ██████  ███    ███ ███████ ██████   ██████      ║
            ║  ██   ██ ██ ██    ██ ████  ████ ██      ██   ██ ██    ██     ║
            ║  ██████  ██ ██    ██ ██ ████ ██ █████   ██████  ██    ██     ║
            ║  ██   ██ ██ ██    ██ ██  ██  ██ ██      ██   ██ ██    ██     ║
            ║  ██████  ██  ██████  ██      ██ ███████ ██   ██  ██████      ║
            ║                                                              ║
            ║{padded_version}║
            ╚══════════════════════════════════════════════════════════════╝
            """)

            # log_string will be output in the Omero Web UI
            UI_messages = ""
            errormsg = None
            wf_id = None  # Define wf_id early
            # Check if user actually selected (a version of) a workflow to run
            selected_workflows = {wf_name: unwrap(
                client.getInput(wf_name)) for wf_name in workflows}
            if not any(selected_workflows.values()):
                errormsg = "ERROR: Please select at least 1 workflow!"
                client.setOutput(constants.results.MESSAGE_OUTPUT,
                                 rstring(errormsg))
                raise UserError(errormsg)
            version_errors = ""
            for wf, selected in selected_workflows.items():
                selected_version = unwrap(client.getInput(f"{wf}_Version"))
                logger.debug(f"{wf}, {selected}, {selected_version}")
                if selected and not selected_version:
                    version_errors += f"ERROR: No version for '{wf}'! \n"
            if version_errors:
                raise UserError(version_errors)
            # Check if user actually selected the output option
            selected_output = resolve_selected_output(client)
            if not any(selected_output.values()):
                errormsg = "ERROR: Please select at least 1 output method!"
                client.setOutput(constants.results.MESSAGE_OUTPUT,
                                 rstring(errormsg))
                raise UserError(errormsg)
            else:
                logger.info(f"Output options chosen: {selected_output}")

            # Connect to Omero
            conn = BlitzGateway(client_obj=client)
            conn.SERVICE_OPTS.setOmeroGroup(-1)
            ensure_member_of_session_group(client, conn)
            # retrieve user data: email for Slurm, user, group
            email = getOmeroEmail(client, conn)
            user = conn.getUserId()
            group = conn.getGroupFromContext().id
            # The web app passes its format choice through the existing input.
            use_zarr_format = unwrap(client.getInput(constants.workflow.USE_ZARR_FORMAT))
            ome_zarr_version = (
                unwrap(client.getInput(constants.transfer.OME_VERSION))
                or constants.transfer.OME_ZARR_VERSION_0_4
            ) if use_zarr_format else constants.transfer.OME_ZARR_VERSION_0_4

            logger.debug(f"User: {user} - Group: {group} - Email: {email}")
            logger.debug(f"Use ZARR format: {use_zarr_format}")
            selected_descriptors = [
                _workflow_descriptors[name]
                for name, selected in selected_workflows.items()
                if selected
            ]
            roi_label_pattern, roi_warning = validate_roi_output_request(
                client, conn, selected_output, selected_descriptors)
            if roi_warning:
                logger.warning(roi_warning)
                UI_messages += roi_warning + " "
            # Validate hard result-import dependencies before tracking or
            # starting any expensive transfer or analysis work.
            validate_remote_shallower_ready(slurmClient, use_zarr_format)

            parent_wf_id = read_parent_workflow_id(client, slurmClient, user)
            # Start tracking the workflow on a unique ID
            wf_id = ensure_tracking_uuid(
                slurmClient.workflowTracker.initiate_workflow(
                    params.name,
                    "\n".join([params.description, VERSION]),
                    user,
                    group
                )
            )
            if parent_wf_id:
                # The batched parent reads the outcome of this workflow
                client.setOutput(constants.results.WORKFLOW_UUID_OUTPUT,
                                 rstring(str(wf_id)))
            # Early validation: Check importer write access if needed
            # This prevents expensive SLURM operations if we can't write results
            validate_importer_write_access(slurmClient, conn, client)

            output_settings = build_output_settings(client, selected_output)
            selected_workflow_names = [name for name, selected
                                       in selected_workflows.items()
                                       if selected]

            if detached_mode_enabled():
                # Record the run and hand it to the supervisor, so the user is
                # not kept waiting on transfer, Slurm and import.
                register_detached_launcher(
                    client, slurmClient, wf_id, constants.RUN_WF_SCRIPT,
                    selected_workflow_names,
                    {LAUNCHER_ZIPFILE: createFileName(client, conn, wf_id),
                     LAUNCHER_EMAIL: email,
                     constants.launcher_params.GROUP: group,
                     LAUNCHER_USE_ZARR_FORMAT: use_zarr_format,
                     LAUNCHER_OME_ZARR_VERSION: ome_zarr_version,
                     LAUNCHER_ROI_LABEL_PATTERN: roi_label_pattern,
                     constants.launcher_params.SELECTED_OUTPUT: selected_output,
                     constants.launcher_params.OUTPUT_SETTINGS: output_settings,
                     **{f"{WF_PARAMS_PREFIX}{name}": _workflow_params[name]
                        for name in selected_workflow_names},
                     **{f"{WF_FILE_PARAMS_PREFIX}{name}": _workflow_file_params[name]
                        for name in selected_workflow_names}})
                UI_messages += (
                    "Your workflow is queued and runs in the background: you "
                    "can close this tab. Results are imported into OMERO "
                    "automatically and progress is shown in the BIOMERO "
                    "workflow overview.")
            else:
                UI_messages = execute_workflow_pipeline(
                    client, conn, slurmClient, wf_id, workflows,
                    selected_output, _workflow_params, _workflow_file_params,
                    email, group, use_zarr_format, ome_zarr_version,
                    roi_label_pattern=roi_label_pattern,
                    output_settings=output_settings,
                    UI_messages=UI_messages, parent_wf_id=parent_wf_id)

            client.setOutput(constants.results.MESSAGE_OUTPUT,
                             rstring(UI_messages))

        except Exception as e:
            # Only mark workflow as failed if we actually started one
            logger.error("Exception in wf: ", exc_info=True)
            if UI_messages:
                logger.info(f"Progress before the failure: {UI_messages}")
            if 'wf_id' in locals() and wf_id is not None:
                logger.debug(
                    f"Workflow failed {wf_id} {slurmClient.workflowTracker.repository.get(wf_id)}")
                try:
                    slurmClient.workflowTracker.fail_workflow(wf_id, str(e) or repr(e))
                except Exception as db_e:
                    logger.error(
                        f"Database error marking workflow {wf_id} as failed: {db_e}")
            client.setOutput(constants.results.MESSAGE_OUTPUT, rstring(
                failure_message(e, wf_id)))
            raise  # Re-raise the exception after handling

        finally:
            client.closeSession()


def read_hpc_command(slurm_client, command, **kwargs):
    """Use core's declared read-only recovery route when it is available."""
    reader = (slurm_client.run_read_only if callable(getattr(
        type(slurm_client), "run_read_only", None)) else slurm_client.run)
    return reader(command, **kwargs)


def hpc_recovery_scope(slurm_client: SlurmClient,
                       heartbeat: Callable[[], Any]) -> ContextManager:
    """Keep caller-owned sessions alive during nested core transport retries.

    Args:
        slurm_client (SlurmClient): Active SLURM client.
        heartbeat (Callable[[], Any]): Called to keep the caller's session
            alive while core retries.

    Returns:
        ContextManager: Core's recovery scope for the client.
    """
    return ssh_recovery.scope(slurm_client, heartbeat)


def poll_slurm_jobs(slurm_client, job_ids):
    """Let core own bounded recovery; retain legacy polling for older clients."""
    try:
        states, _ = slurm_client.check_job_status(job_ids)
        return states
    except Exception as error:
        window = getattr(slurm_client, "ssh_recovery_timeout", 0)
        if isinstance(window, (int, float)) and window > 0:
            # Core already waited out retryable transport errors. Do not turn
            # an expired deadline or a permanent failure into an infinite wait.
            raise
        logger.warning("Error checking job status; retrying legacy poll: %s",
                       error)
        return {}


# ---------------------------------------------------------------------------
# Resuming an interrupted run
# ---------------------------------------------------------------------------
# A detached run that was interrupted (worker crash, container restart) is
# picked up again by the supervisor, with resume=True. The history of the
# workflow's tasks tells what already happened, so that the data is neither
# transferred again nor a second Slurm job submitted for work that is already
# on the cluster. Everything is read from the task aggregates, which say
# themselves whether they completed or failed.

class WorkflowResume(Enum):
    """What to do with one workflow when an interrupted run is picked up."""
    SUBMIT = "submit"  # nothing usable on Slurm yet
    MONITOR = "monitor"  # a Slurm job of an earlier attempt is still good
    ALREADY_IMPORTED = "already imported"  # its results are in OMERO


@dataclass
class ResumeDecision:
    """The resume decision for one workflow, with the job to monitor.

    Attributes:
        action (WorkflowResume): What to do with the workflow.
        slurm_job_id (Optional[int]): The Slurm job to monitor, or whose
            results were already imported; None when submitting.
        task_id (Optional[UUID]): The task that submitted that job; None when
            submitting.
    """
    action: WorkflowResume
    slurm_job_id: Optional[int] = None
    task_id: Optional[UUID] = None


def load_task_history(slurmClient: SlurmClient, wf_id: UUID) -> List[Task]:
    """Read the tasks of a workflow to resume it.

    An unreadable history is not an empty one: starting over could submit the
    workflow's Slurm jobs a second time, so a read error fails the resume.

    Args:
        slurmClient (SlurmClient): Active SLURM client.
        wf_id (UUID): Workflow whose tasks to read.

    Returns:
        List[Task]: The workflow's Task aggregates, in the order they were
            added.

    Raises:
        RuntimeError: If the history cannot be read.
    """
    try:
        return slurmClient.get_workflow_tasks(wf_id)
    except Exception as e:
        raise RuntimeError(
            f"Cannot resume workflow {wf_id}: its task history could not be "
            f"read, and starting over could submit its Slurm jobs again: "
            f"{e}") from e


def task_completed(history: List[Task], task_names: List[str]) -> bool:
    """Whether one of the named tasks already completed in this history.

    Args:
        history (List[Task]): Task history from load_task_history().
        task_names (List[str]): Names of the scripts that count.

    Returns:
        bool: True if a task with one of these names completed.
    """
    return any(task.completed and task.task_name in task_names
               for task in history)


def slurm_job_failed(task: Task) -> bool:
    """Whether the Slurm job of a workflow task ended without success.

    The task records the last Slurm state it saw, and is failed when the run
    saw the job FAILED, CANCELLED or TIMEOUT. Core says which states ended
    without success (``SlurmJob.ended_without_success``).

    Args:
        task (Task): A workflow task that submitted a Slurm job.

    Returns:
        bool: True if the task failed or its job ended without success.
    """
    return task.failed or SlurmJob.ended_without_success(task.status)


def results_imported(history: List[Task],
                     slurm_job_id: int,
                     import_task_names: List[str]) -> bool:
    """Whether the results of a Slurm job were already imported into OMERO.

    Args:
        history (List[Task]): Task history from load_task_history().
        slurm_job_id (int): The Slurm job whose results are looked for.
        import_task_names (List[str]): Names of the result-import scripts.

    Returns:
        bool: True if a completed import task recorded this job.
    """
    for task in history:
        if not (task.completed and task.task_name in import_task_names):
            continue
        imported_job_ids = SlurmClient.positive_job_ids(
            [(task.params or {}).get(constants.results.OUTPUT_SLURM_JOB_ID)])
        if slurm_job_id in imported_job_ids:
            return True
    return False


def decide_workflow_resume(history: List[Task],
                           wf_name: str,
                           import_task_names: List[str] = IMPORT_SCRIPTS
                           ) -> ResumeDecision:
    """Decide how to pick a workflow up again: monitor, skip or submit.

    A Slurm job that FAILED, was CANCELLED or timed out is never picked up
    again; the workflow is submitted anew.

    Args:
        history (List[Task]): Task history from load_task_history().
        wf_name (str): Workflow whose Slurm job is wanted.
        import_task_names (List[str]): Names of the result-import scripts.

    Returns:
        ResumeDecision: SUBMIT when no earlier attempt is still good; else
            MONITOR with the newest good attempt's job and task, or
            ALREADY_IMPORTED when that job's results are already in OMERO.
    """
    if not history:
        logger.debug(f"Fresh run: submitting {wf_name}.")
        return ResumeDecision(WorkflowResume.SUBMIT)
    submitted_attempts = [task for task in history
                          if task.task_name == wf_name
                          and SlurmClient.positive_job_ids(task.job_ids)]
    good_attempts = [task for task in submitted_attempts
                     if not slurm_job_failed(task)]
    if not good_attempts:
        logger.info(f"Resume: {wf_name} has no usable Slurm job "
                    f"({len(submitted_attempts)} failed earlier attempts); "
                    f"submitting it.")
        return ResumeDecision(WorkflowResume.SUBMIT)
    newest_attempt = good_attempts[-1]
    slurm_job_id = SlurmClient.positive_job_ids(newest_attempt.job_ids)[-1]
    if results_imported(history, slurm_job_id, import_task_names):
        logger.info(f"Resume: results of Slurm job {slurm_job_id} were "
                    f"already imported; nothing left to do for {wf_name}.")
        return ResumeDecision(WorkflowResume.ALREADY_IMPORTED, slurm_job_id,
                              newest_attempt.id)
    logger.info(f"Resume: {wf_name} is Slurm job {slurm_job_id}; "
                f"monitoring it.")
    return ResumeDecision(WorkflowResume.MONITOR, slurm_job_id,
                          newest_attempt.id)


def read_ended_job_states(slurmClient: SlurmClient,
                          job_ids: List[int]) -> Dict[int, str]:
    """Ask Slurm which of these jobs already ended, and in which state.

    Args:
        slurmClient (SlurmClient): Active SLURM client.
        job_ids (List[int]): The jobs to look up.

    Returns:
        Dict[int, str]: The final state of every job Slurm reports as ended;
            empty when Slurm cannot tell (jobs not final, unknown or an
            error), so that those jobs count as not confirmed.
    """
    try:
        states, _ = slurmClient.check_job_status(job_ids)
    except Exception as e:
        logger.error(f"Could not read the state of Slurm jobs {job_ids}: {e}",
                     exc_info=True)
        return {}
    return {job_id: state for job_id, state in states.items()
            if SlurmJob.is_terminal(state)}


def close_cancelled_task(tracker: Any, task: Task, jobs_cancelled: bool,
                         ended_states: Dict[int, str], reason: str) -> None:
    """Close one open task of a cancelled run with what happened to its job.

    Args:
        tracker (WorkflowTracker): Records the task.
        task (Task): The open task.
        jobs_cancelled (bool): Whether Slurm accepted the cancel (or there was
            nothing to cancel).
        ended_states (Dict[int, str]): Final states of the jobs that ended
            before the cancel reached them.
        reason (str): Why the task fails.
    """
    job_ids = SlurmClient.positive_job_ids(task.job_ids)
    ended_state = ended_states.get(job_ids[-1]) if job_ids else None
    if ended_state and SlurmJob.state_name(ended_state) == "COMPLETED":
        # The job finished before the cancel: its step is done, but the
        # results of a cancelled run are not imported.
        logger.info(f"Task {task.id} is done: its Slurm job {job_ids[-1]} "
                    f"completed before the cancel")
        tracker.update_task_status(task.id, ended_state)
        tracker.complete_task(task.id, f"Job {job_ids[-1]} is COMPLETED.")
        return
    if jobs_cancelled or not job_ids:
        # Slurm accepted the cancel, or there is no job: the task was
        # cancelled.
        tracker.update_task_status(
            task.id, constants.workflow_status.CANCELLED)
    elif ended_state:
        logger.info(f"Task {task.id} records Slurm job {job_ids[-1]} as "
                    f"{ended_state}: it ended before the cancel")
        tracker.update_task_status(
            task.id,
            constants.workflow_status.CANCELLED
            if SlurmJob.state_name(ended_state) == "CANCELLED"
            else ended_state)
    else:
        # The real state is unknown: keep the last one.
        logger.info(f"Task {task.id} keeps its last status {task.status}: "
                    f"its Slurm jobs were not cancelled")
    tracker.fail_task(task.id, reason)


def add_sentence(reason: str, sentence: str) -> str:
    """Append a sentence to a cancel reason, ending the reason's own first.

    The reason is typed by the user and may end without punctuation ("Admin
    stops the import"); the sentence is added after a full stop then. The
    sentence itself is never changed: OMERO.biomero matches it exactly.

    Args:
        reason (str): The reason so far.
        sentence (str): The sentence to add, without leading space.

    Returns:
        str: The reason, a sentence break if it had none, and the sentence.
    """
    reason = reason.rstrip()
    if reason and reason[-1] not in '.!?':
        reason += '.'
    return f"{reason} {sentence}"


def cancel_workflow_run(slurmClient: SlurmClient,
                        wf_id: UUID,
                        reason: str,
                        UI_messages: str) -> str:
    """Stop a cancelled run: cancel its Slurm jobs, close its tasks, fail it.

    Every task of the workflow that did not finish is failed with the reason,
    whatever stage it belongs to; the Slurm jobs to cancel are the ones those
    tasks submitted. The launcher task is bookkeeping and is left alone. Tasks
    whose jobs Slurm cancelled, or that have none, get the status CANCELLED
    before they fail. When Slurm refuses the cancel, a job that had already
    ended is recorded as Slurm reports it (a completed job completes its task,
    its results are not imported) and the reason names it. For the other jobs
    the workflow and their tasks are failed anyway, keeping their last status,
    and the failure reason says which jobs to cancel by hand. When the tasks
    cannot be read, the workflow is failed and the reason says that its jobs
    are unknown. When the run was importing its results, the reason says that
    the import was stopped and that results already imported or queued for
    import stay in OMERO.

    Args:
        slurmClient (SlurmClient): Active SLURM client.
        wf_id (UUID): The cancelled workflow.
        reason (str): Why the run stopped, from the WorkflowCancelled
            exception.
        UI_messages (str): Messages accumulated by the run so far.

    Returns:
        str: The UI messages, ending with the reason.
    """
    tracker = slurmClient.workflowTracker
    try:
        open_tasks = [task for task in slurmClient.get_workflow_tasks(wf_id)
                      if not (task.completed or task.failed)
                      and not is_launcher_task(task)]
    except Exception as e:
        # The workflow is failed anyway, but its open tasks and Slurm jobs
        # are unknown: only the operator can look for them.
        logger.error(f"Could not read the tasks of workflow {wf_id}: {e}",
                     exc_info=True)
        reason = add_sentence(
            reason, f"The tasks and Slurm jobs of workflow {wf_id} are "
                    f"unknown because its tasks could not be read; check "
                    f"Slurm for its jobs and cancel them manually.")
        tracker.fail_workflow(wf_id, reason)
        return f"{UI_messages}{reason}"
    slurm_job_ids = [
        job_id for task in open_tasks
        for job_id in SlurmClient.positive_job_ids(task.job_ids)]
    logger.info(f"{reason}; cancelling Slurm jobs {slurm_job_ids} and "
                f"{len(open_tasks)} open tasks")
    ended_states: Dict[int, str] = {}
    try:
        result = slurmClient.cancel_slurm_jobs(slurm_job_ids)
        jobs_cancelled = result is None or bool(result.ok)
        if not jobs_cancelled:
            # A job that ended before the cancel reached it is refused too.
            ended_states = read_ended_job_states(slurmClient, slurm_job_ids)
    except Exception as e:
        # The tasks and the workflow are failed anyway; the jobs may still be
        # running on Slurm.
        jobs_cancelled = False
        logger.error(f"Could not cancel Slurm jobs {slurm_job_ids} of "
                     f"workflow {wf_id}: {e}", exc_info=True)
    for job_id, state in ended_states.items():
        reason = add_sentence(
            reason, f"Slurm job {job_id} had already ended "
                    f"({SlurmJob.state_name(state)}); its results were not "
                    f"imported.")
    unconfirmed_job_ids = [job_id for job_id in slurm_job_ids
                           if job_id not in ended_states]
    if not jobs_cancelled and unconfirmed_job_ids:
        reason = add_sentence(
            reason, f"Slurm jobs {unconfirmed_job_ids} could not be "
                    f"cancelled; cancel them manually.")
    if any(task.task_name in IMPORT_SCRIPTS for task in open_tasks):
        # The import script is stopped where it is; its orders to the
        # importer are not withdrawn.
        logger.info(f"Workflow {wf_id} was aborted during the import of "
                    f"its results; imported and queued results stay in OMERO")
        reason = add_sentence(
            reason, "The import of the results was stopped; results already "
                    "imported or queued for import stay in OMERO.")
    for task in open_tasks:
        close_cancelled_task(
            tracker, task, jobs_cancelled, ended_states, reason)
    tracker.fail_workflow(wf_id, reason)
    return f"{UI_messages}{reason}"


def read_parent_workflow_id(client: Any, slurmClient: SlurmClient,
                            user: int) -> Optional[UUID]:
    """Read the batched workflow that started this run, if any.

    Args:
        client (Any): OMERO script client.
        slurmClient (SlurmClient): Active SLURM client.
        user (int): OMERO user ID of the caller.

    Returns:
        Optional[UUID]: The parent workflow ID, or None when none was given
            or workflow tracking is disabled.

    Raises:
        ValueError: When the ID is not a workflow of the caller. One message
            for every reason, so nothing is revealed about other workflows.
    """
    given = unwrap(client.getInput(constants.conversion.PARENT_WORKFLOW_ID))
    if not given:
        logger.debug("No parent workflow given; running standalone")
        return None
    if not slurmClient.track_workflows:
        logger.debug("Workflow tracking is disabled; ignoring the parent workflow")
        return None
    try:
        parent_wf_id = UUID(str(given))
        parent_is_callers = slurmClient.get_workflow(parent_wf_id).user == user
    except (ValueError, AggregateNotFoundError):
        parent_is_callers = False
    if not parent_is_callers:
        raise ValueError(f"{constants.conversion.PARENT_WORKFLOW_ID} must be "
                         f"one of your own workflows, or empty.")
    logger.info(f"Running as a batch of parent workflow {parent_wf_id}")
    return parent_wf_id


def execute_workflow_pipeline(client: Any,
                              conn: BlitzGateway,
                              slurmClient: SlurmClient,
                              wf_id: UUID,
                              workflows: List[str],
                              selected_output: Dict[str, Any],
                              _workflow_params: Dict[str, Any],
                              _workflow_file_params: Dict[str, Any],
                              email: str,
                              group: int,
                              use_zarr_format: bool,
                              ome_zarr_version: str,
                              roi_label_pattern: str = "",
                              output_settings: Optional[Dict[str, Any]] = None,
                              UI_messages: str = "",
                              zipfile: Optional[str] = None,
                              resume: bool = False,
                              stop_check: Optional[Callable[[], None]] = None,
                              parent_wf_id: Optional[UUID] = None
                              ) -> str:
    """Run one workflow request end to end: transfer, convert, submit, import.

    This is the whole of the work that used to sit inline in runScript(). It is
    a function so that a detached run can execute the identical pipeline from
    the supervisor's background thread (see the detached execution notes at the
    top of this module), with a stand-in client serving the recorded inputs.

    Marks the workflow DONE or FAILED in the tracker before returning. When a
    cancel was requested for the workflow
    (WorkflowTracker.request_workflow_cancel), the run stops at the next step,
    cancels the Slurm jobs it submitted and marks the workflow FAILED with the
    reason.

    Args:
        client (Any): OMERO script client, or a stand-in serving recorded
            inputs.
        conn (BlitzGateway): OMERO connection for the requesting user.
        slurmClient (SlurmClient): Active SLURM client.
        wf_id (UUID): Workflow UUID to run under (already initiated by the
            caller).
        workflows (List[str]): Workflow names to consider; each is run when
            its input is set, so this may be the full configured list or just
            the selection.
        selected_output (Dict[str, Any]): Resolved output options, as computed
            by runScript.
        _workflow_params (Dict[str, Any]): Per-workflow parameter metadata,
            keyed by name.
        _workflow_file_params (Dict[str, Any]): Per-workflow file-attachment
            params, by name.
        email (str): User email for Slurm job notifications.
        group (int): Caller's active concrete OMERO group ID.
        use_zarr_format (bool): Whether to keep data as ZARR instead of TIFF.
        ome_zarr_version (str): OME-ZARR version to export.
        roi_label_pattern (str): Glob for label results, from ROI validation.
        output_settings (Optional[Dict[str, Any]]): Resolved output choices,
            recorded on the Slurm task.
        UI_messages (str): Messages accumulated by the caller so far.
        zipfile (Optional[str]): Input folder name on SLURM; generated when
            not given.
        resume (bool): Whether to pick up an interrupted run instead of
            starting over.
        stop_check (Optional[Callable[[], None]]): Callable that raises a
            WorkflowInterrupted when this run must stop for a reason of the
            caller's (for example a detached worker that lost its claim).
            Called between the steps, next to the cancel check. Such an
            interruption leaves the workflow and its tasks as they are and
            propagates to the caller.
        parent_wf_id (Optional[UUID]): The batched workflow that started this
            run inline. When its cancel is requested, this run is cancelled
            too, as a cancel of its own.

    Returns:
        str: The accumulated UI messages, for the script output.

    Raises:
        RuntimeError: When resuming and the task history cannot be read.
        WorkflowInterrupted: When ``stop_check`` stops the run.
    """
    pipeline = PipelineRun(client, conn, slurmClient, wf_id, stop_check,
                           parent_wf_id)
    try:
        return run_pipeline_stages(
            pipeline, workflows, selected_output,
            _workflow_params, _workflow_file_params, email, group,
            use_zarr_format, ome_zarr_version,
            roi_label_pattern=roi_label_pattern,
            output_settings=output_settings, UI_messages=UI_messages,
            zipfile=zipfile, resume=resume)
    except WorkflowCancelled as cancelled:
        return cancel_workflow_run(slurmClient, wf_id, str(cancelled),
                                   UI_messages)


@dataclass
class PipelineRun:
    """What every stage of one pipeline run needs, in one place.

    ``stop_check`` is an optional callable of the caller that runs the
    pipeline (the detached worker passes one): it raises a
    ``WorkflowInterrupted`` when this run must stop, for a reason of its own,
    such as having lost its claim on the workflow.

    Attributes:
        client (Any): OMERO script client, or a stand-in serving recorded
            inputs.
        conn (BlitzGateway): OMERO connection for the requesting user.
        slurmClient (SlurmClient): Active SLURM client.
        wf_id (UUID): Workflow UUID the run executes under.
        stop_check (Optional[Callable[[], None]]): The caller's own check;
            None when the caller has none.
        parent_wf_id (Optional[UUID]): The batched workflow that started this
            run inline; None for any other run.
    """
    client: Any
    conn: BlitzGateway
    slurmClient: SlurmClient
    wf_id: UUID
    stop_check: Optional[Callable[[], None]] = None
    parent_wf_id: Optional[UUID] = None

    @property
    def tracker(self) -> WorkflowTracker:
        """The workflow tracker of the Slurm client."""
        return self.slurmClient.workflowTracker

    def raise_if_claim_lost(self) -> None:
        """Stop when the caller's own check says so (a lost claim).

        Used before writes that only the owner of the run may make; a cancel
        that arrives that late does not stop them (the run completes).
        """
        if self.stop_check is not None:
            self.stop_check()

    def raise_if_stopped(self) -> None:
        """Stop between steps: on the caller's own check, or on a cancel.

        A cancel of the parent batched workflow becomes a cancel request of
        this run, so it stops like any cancelled run: its Slurm jobs are
        cancelled and the reason says why.
        """
        self.raise_if_claim_lost()
        if (self.parent_wf_id is not None
                and self.tracker.is_workflow_cancel_requested(self.parent_wf_id)):
            logger.info(f"Parent workflow {self.parent_wf_id} was cancelled; "
                        f"cancelling workflow {self.wf_id}")
            self.tracker.request_workflow_cancel(
                self.wf_id, f"Parent {self.parent_wf_id} cancelled")
        self.tracker.raise_if_cancel_requested(self.wf_id)


@dataclass
class JobUpdate:
    """What one poll of a Slurm job meant for the run.

    Attributes:
        finished (bool): Whether the job is done being tracked.
        failed (bool): Whether the job (or its import) failed.
        message (str): The message for the user.
    """
    finished: bool = False
    failed: bool = False
    message: str = ""


def run_pipeline_stages(pipeline: PipelineRun,
                        workflows: List[str],
                        selected_output: Dict[str, Any],
                        _workflow_params: Dict[str, Any],
                        _workflow_file_params: Dict[str, Any],
                        email: str,
                        group: int,
                        use_zarr_format: bool,
                        ome_zarr_version: str,
                        roi_label_pattern: str = "",
                        output_settings: Optional[Dict[str, Any]] = None,
                        UI_messages: str = "",
                        zipfile: Optional[str] = None,
                        resume: bool = False) -> str:
    """The stages of execute_workflow_pipeline(), without the cancel handling.

    Calls ``pipeline.raise_if_stopped`` between the stages and between polls;
    the caller handles the resulting WorkflowCancelled. Takes the arguments of
    execute_workflow_pipeline(), with its client, connection, Slurm client,
    workflow ID and stop check grouped in ``pipeline``.

    Args:
        pipeline (PipelineRun): The client, connection, Slurm client, workflow
            ID and stop check of this run.
        workflows (List[str]): Workflow names to consider.
        selected_output (Dict[str, Any]): Resolved output options.
        _workflow_params (Dict[str, Any]): Per-workflow parameter metadata,
            keyed by name.
        _workflow_file_params (Dict[str, Any]): Per-workflow file-attachment
            params, by name.
        email (str): User email for Slurm job notifications.
        group (int): Caller's active concrete OMERO group ID.
        use_zarr_format (bool): Whether to keep data as ZARR instead of TIFF.
        ome_zarr_version (str): OME-ZARR version to export.
        roi_label_pattern (str): Glob for label results, from ROI validation.
        output_settings (Optional[Dict[str, Any]]): Resolved output choices,
            recorded on the Slurm task.
        UI_messages (str): Messages accumulated by the caller so far.
        zipfile (Optional[str]): Input folder name on SLURM; generated when
            not given.
        resume (bool): Whether to pick up an interrupted run.

    Returns:
        str: The accumulated UI messages, for the script output.

    Raises:
        RuntimeError: When resuming and the task history cannot be read.
        WorkflowCancelled: When a cancel was requested for the workflow.
        WorkflowInterrupted: When the caller's stop check stops the run.
    """
    # Read back what an interrupted attempt already did (see "Resuming an
    # interrupted run" above); a read error fails the resume, never starts
    # over.
    history = (load_task_history(pipeline.slurmClient, pipeline.wf_id)
               if resume else [])
    pipeline.raise_if_stopped()
    # Generate a filename for the input data. A resumed run reuses the name
    # recorded at launch time, so it points at the same folder on Slurm.
    if not zipfile:
        zipfile = createFileName(pipeline.client, pipeline.conn,
                                 pipeline.wf_id)
    UI_messages = export_data_stage(
        pipeline, history, zipfile, ome_zarr_version, use_zarr_format,
        UI_messages)
    pipeline.raise_if_stopped()
    UI_messages = convert_data_stage(
        pipeline, history, zipfile, use_zarr_format, UI_messages)
    pipeline.raise_if_stopped()
    UI_messages, slurm_job_ids, task_ids = submit_workflow_jobs(
        pipeline, history, workflows, _workflow_params, _workflow_file_params,
        email, zipfile, output_settings, UI_messages)
    wf_failed, UI_messages = monitor_slurm_jobs(
        pipeline, slurm_job_ids, task_ids, selected_output, roi_label_pattern,
        group, UI_messages)

    # 7. Script output: only the owner of the run writes its outcome.
    pipeline.raise_if_claim_lost()
    if wf_failed:
        pipeline.tracker.fail_workflow(pipeline.wf_id,
                                       "Workflow execution failed")
    else:
        pipeline.tracker.complete_workflow(pipeline.wf_id)
    return UI_messages


def export_data_stage(pipeline: PipelineRun,
                      history: List[Task],
                      zipfile: str,
                      ome_zarr_version: str,
                      use_zarr_format: bool,
                      UI_messages: str) -> str:
    """Stage 1: push the selected data to Slurm, unless a resume found it done.

    Args:
        pipeline (PipelineRun): The run this stage belongs to.
        history (List[Task]): Task history of a resumed run; empty otherwise.
        zipfile (str): Input folder name on SLURM.
        ome_zarr_version (str): OME-ZARR version to export.
        use_zarr_format (bool): Whether to keep data as ZARR instead of TIFF.
        UI_messages (str): Messages accumulated so far.

    Returns:
        str: The UI messages, extended.
    """
    logger.info("""
    # --------------------------------------------
    # :: 1. Push selected data to Slurm ::
    # --------------------------------------------
    """)
    if task_completed(history, EXPORT_SCRIPTS):
        logger.info("Resuming: data was already exported to Slurm, skipping.")
        return UI_messages + "Data was already exported to Slurm. "
    # Send data to Slurm, zipped, over SSH
    # Uses _SLURM_Image_Transfer script from Omero
    rv, _ = exportImageToSLURM(
        pipeline.client,
        pipeline.conn,
        pipeline.slurmClient,
        zipfile,
        pipeline.wf_id,
        ome_zarr_version,
        reconstruct_shallow_zarr=use_zarr_format,
    )
    logger.debug(f"Ran data export: {rv.keys()}, {rv}")
    if constants.results.MESSAGE_OUTPUT in rv:
        logger.info(rv[constants.results.MESSAGE_OUTPUT].getValue())  # log
    return UI_messages + "Exported data to Slurm. "


def convert_data_stage(pipeline: PipelineRun,
                       history: List[Task],
                       zipfile: str,
                       use_zarr_format: bool,
                       UI_messages: str) -> str:
    """Stage 2: convert the data on Slurm, unless a resume found it done.

    Args:
        pipeline (PipelineRun): The run this stage belongs to.
        history (List[Task]): Task history of a resumed run; empty otherwise.
        zipfile (str): Input folder name on SLURM.
        use_zarr_format (bool): Whether to keep data as ZARR instead of TIFF.
        UI_messages (str): Messages accumulated so far.

    Returns:
        str: The UI messages, extended.
    """
    logger.info("""
    # --------------------------------------------
    # :: 2. Convert data on Slurm ::
    # --------------------------------------------
    """)
    # Note: Moved unzipping data to transfer script, removed from here
    # Quick git pull on Slurm for latest version of job scripts
    with hpc_recovery_scope(pipeline.slurmClient, pipeline.conn.keepAlive):
        update_result = pipeline.slurmClient.update_slurm_scripts()
    logger.debug(update_result.__dict__)

    # Determine conversion format based on ZARR preference
    if use_zarr_format:
        # No-op conversion: zarr to zarr (skipped in conversion script)
        source_format = 'zarr'
        target_format = 'zarr'
        UI_messages += "Using ZARR format (no conversion needed). "
    else:
        # Traditional conversion: zarr to tiff
        source_format = 'zarr'
        target_format = 'tiff'
        UI_messages += "Converting ZARR to TIFF. "

    # Run conversion using the SLURM_Remote_Conversion script
    if task_completed(history, CONVERSION_SCRIPTS):
        logger.info("Resuming: data was already converted on Slurm, skipping.")
        return UI_messages + "Data was already converted on Slurm. "
    rv_conv, _ = convertDataOnSLURM(
        pipeline.client, pipeline.conn, pipeline.slurmClient, zipfile,
        source_format, target_format, pipeline.wf_id)
    logger.debug(f"Ran data conversion: {rv_conv.keys()}, {rv_conv}")
    if constants.results.MESSAGE_OUTPUT in rv_conv:
        conversion_message = (
            rv_conv[constants.results.MESSAGE_OUTPUT].getValue())
        logger.info(conversion_message)  # log
        UI_messages += conversion_message + " "
    return UI_messages


def submit_workflow_jobs(pipeline: PipelineRun,
                         history: List[Task],
                         workflows: List[str],
                         _workflow_params: Dict[str, Any],
                         _workflow_file_params: Dict[str, Any],
                         email: str,
                         zipfile: str,
                         output_settings: Optional[Dict[str, Any]],
                         UI_messages: str
                         ) -> Tuple[str, Dict[str, int], Dict[int, UUID]]:
    """Stage 3: submit each selected workflow, or pick up an earlier job.

    Args:
        pipeline (PipelineRun): The run this stage belongs to.
        history (List[Task]): Task history of a resumed run; empty otherwise.
        workflows (List[str]): Workflow names to consider; each is submitted
            when its input is set.
        _workflow_params (Dict[str, Any]): Per-workflow parameter metadata,
            keyed by name.
        _workflow_file_params (Dict[str, Any]): Per-workflow file-attachment
            params, by name.
        email (str): User email for Slurm job notifications.
        zipfile (str): Input folder name on SLURM.
        output_settings (Optional[Dict[str, Any]]): Resolved output choices,
            recorded on the Slurm task.
        UI_messages (str): Messages accumulated so far.

    Returns:
        Tuple[str, Dict[str, int], Dict[int, UUID]]: The UI messages, the
            Slurm job ID per workflow name, and the task ID per Slurm job ID.

    Raises:
        WorkflowCancelled: When a cancel was requested for the workflow.
        WorkflowInterrupted: When the caller's stop check stops the run.
    """
    logger.info("""
    # --------------------------------------------
    # :: 3. Create Slurm jobs for all workflows ::
    # --------------------------------------------
    """)
    slurm_job_ids = {}
    task_ids = {}
    for wf_name in workflows:
        if not unwrap(pipeline.client.getInput(wf_name)):
            continue
        pipeline.raise_if_stopped()
        resume_decision = decide_workflow_resume(history, wf_name)
        if resume_decision.action == WorkflowResume.ALREADY_IMPORTED:
            UI_messages += (f"Results of Slurm job "
                            f"{resume_decision.slurm_job_id} were "
                            f"already imported. ")
            continue
        if resume_decision.action == WorkflowResume.MONITOR:
            # Already on Slurm from the interrupted attempt: pick the
            # job back up instead of submitting it twice.
            slurm_job_id = resume_decision.slurm_job_id
            task_id = resume_decision.task_id
            UI_messages += (f"Resumed monitoring of Slurm job "
                            f"{slurm_job_id}. ")
        else:
            UI_messages, slurm_job_id, _, task_id = run_workflow(
                pipeline.slurmClient,
                _workflow_params[wf_name],
                _workflow_file_params[wf_name],
                pipeline.client,
                pipeline.conn,
                UI_messages,
                zipfile,
                email,
                wf_name,
                pipeline.wf_id,
                output_settings=output_settings)
        slurm_job_ids[wf_name] = slurm_job_id
        task_ids[slurm_job_id] = task_id
    return UI_messages, slurm_job_ids, task_ids


def monitor_slurm_jobs(pipeline: PipelineRun,
                       slurm_job_ids: Dict[str, int],
                       task_ids: Dict[int, UUID],
                       selected_output: Dict[str, Any],
                       roi_label_pattern: str,
                       group: int,
                       UI_messages: str) -> Tuple[bool, str]:
    """Stage 4-6: poll the Slurm jobs and import the results of finished ones.

    Checks whether the run must stop before every poll.

    Args:
        pipeline (PipelineRun): The run this stage belongs to.
        slurm_job_ids (Dict[str, int]): Slurm job ID per workflow name.
        task_ids (Dict[int, UUID]): Task ID per Slurm job ID.
        selected_output (Dict[str, Any]): Resolved output options.
        roi_label_pattern (str): Glob for label results, from ROI validation.
        group (int): Caller's active concrete OMERO group ID.
        UI_messages (str): Messages accumulated so far.

    Returns:
        Tuple[bool, str]: Whether the workflow failed, and the UI messages.

    Raises:
        WorkflowCancelled: When a cancel was requested for the workflow.
        WorkflowInterrupted: When the caller's stop check stops the run.
    """
    wf_failed = False  # wf state
    # 4. Poll SLURM results
    pending_job_ids = [
        x for x in slurm_job_ids.values() if x >= 0]

    while pending_job_ids:
        pipeline.raise_if_stopped()
        # Query all jobids we care about
        with hpc_recovery_scope(pipeline.slurmClient, pipeline.conn.keepAlive):
            job_status_dict = poll_slurm_jobs(pipeline.slurmClient,
                                              pending_job_ids)

        for slurm_job_id, job_state in job_status_dict.items():
            update = process_job_state(
                pipeline, slurm_job_id, job_state, task_ids[slurm_job_id],
                slurm_job_ids, selected_output, roi_label_pattern, group)
            UI_messages += update.message
            wf_failed = wf_failed or update.failed
            if update.finished:
                pending_job_ids.remove(slurm_job_id)
        if pending_job_ids:
            # Keep the connection alive between polls.
            pipeline.conn.keepAlive()
            timesleep.sleep(10)
    return wf_failed, UI_messages


def process_job_state(pipeline: PipelineRun,
                      slurm_job_id: int,
                      job_state: str,
                      task_id: UUID,
                      slurm_job_ids: Dict[str, int],
                      selected_output: Dict[str, Any],
                      roi_label_pattern: str,
                      group: int) -> JobUpdate:
    """Record one polled Slurm state and act on it.

    Args:
        pipeline (PipelineRun): The run this job belongs to.
        slurm_job_id (int): The polled Slurm job.
        job_state (str): The Slurm state it was seen in.
        task_id (UUID): The task that tracks the job.
        slurm_job_ids (Dict[str, int]): Slurm job ID per workflow name.
        selected_output (Dict[str, Any]): Resolved output options.
        roi_label_pattern (str): Glob for label results, from ROI validation.
        group (int): Caller's active concrete OMERO group ID.

    Returns:
        JobUpdate: Whether the job is done being tracked, whether it failed,
            and the message for the user.

    Raises:
        SSHException: When Slurm cannot tell whether a NODE_FAIL or PREEMPTED
            job was requeued.
        Exception: Whatever the tracker raises when the task status or
            progress cannot be recorded (a database error); it propagates to
            the caller, which reports it.
        WorkflowInterrupted: When the caller's stop check stops the run.
    """
    logger.debug(f"Job {slurm_job_id} is {job_state}.")
    ended_state = SlurmJob.state_name(job_state)
    if ended_state in REQUEUEABLE_JOB_STATES:
        # Slurm can requeue the job under the same ID; core owns that check.
        with hpc_recovery_scope(pipeline.slurmClient, pipeline.conn.keepAlive):
            requeued_state = pipeline.slurmClient.find_requeued_job_state(
                slurm_job_id)
        if requeued_state is None:
            return end_failed_job(
                pipeline, slurm_job_id, task_id, job_state, group,
                f"Slurm job {slurm_job_id} ended in {ended_state} and was "
                f"not requeued.")
        logger.info(f"Slurm job {slurm_job_id} was requeued after "
                    f"{ended_state}; still tracking (now {requeued_state}).")
        job_state = requeued_state
    with hpc_recovery_scope(pipeline.slurmClient, pipeline.conn.keepAlive):
        progress = pipeline.slurmClient.get_active_job_progress(slurm_job_id)
    # Nothing below may be written by a run that lost its claim during the
    # poll.
    pipeline.raise_if_claim_lost()
    pipeline.tracker.update_task_status(task_id, job_state)
    pipeline.tracker.update_task_progress(task_id, progress)
    if job_state == "COMPLETED":
        workflow_name = next(name for name, job_id in slurm_job_ids.items()
                             if job_id == slurm_job_id)
        return import_completed_job(
            pipeline, slurm_job_id, task_id, workflow_name, selected_output,
            roi_label_pattern)
    if job_state in ("PENDING", "RUNNING"):
        logger.debug(f"Job {slurm_job_id} is busy...")
        return JobUpdate()
    if job_state == "TIMEOUT":
        # TODO resubmit with longer timeout? add an option?
        return end_failed_job(
            pipeline, slurm_job_id, task_id, job_state, group,
            f"Job {slurm_job_id} is TIMEOUT.")
    if job_state.startswith("CANCELLED") or job_state == "FAILED":
        return end_failed_job(
            pipeline, slurm_job_id, task_id, job_state, group,
            f"Job {slurm_job_id} is {job_state}."
            f"You can get the logfile using `Slurm Get Update` on job "
            f"{slurm_job_id}")
    return end_failed_job(
        pipeline, slurm_job_id, task_id, job_state, group,
        f"Oops! State of job {slurm_job_id} is unknown: {job_state}. "
        f"Stop tracking.")


def end_failed_job(pipeline: PipelineRun,
                   slurm_job_id: int,
                   task_id: UUID,
                   job_state: str,
                   group: int,
                   message: str) -> JobUpdate:
    """Stop tracking a job that did not succeed: fail its task, keep its log.

    The job log is uploaded so the user can see why it ended, even though the
    import step is skipped on failure.

    Args:
        pipeline (PipelineRun): The run this job belongs to.
        slurm_job_id (int): The Slurm job that did not succeed.
        task_id (UUID): The task that tracks the job.
        job_state (str): The Slurm state the job ended in.
        group (int): Caller's active concrete OMERO group ID.
        message (str): Why tracking stops, for the user.

    Returns:
        JobUpdate: Finished and failed, with the message and the outcome of
            the log upload.
    """
    logger.warning(message)
    pipeline.tracker.fail_task(task_id, f"Slurm job state {job_state}")
    log_upload_message = upload_job_log_to_omero(
        pipeline.client, pipeline.conn, pipeline.slurmClient, slurm_job_id,
        pipeline.wf_id, group)
    return JobUpdate(finished=True, failed=True,
                     message=message + log_upload_message)


def import_completed_job(pipeline: PipelineRun,
                         slurm_job_id: int,
                         task_id: UUID,
                         workflow_name: str,
                         selected_output: Dict[str, Any],
                         roi_label_pattern: str) -> JobUpdate:
    """Stage 5-6: retrieve the results of a COMPLETED job and store them.

    Args:
        pipeline (PipelineRun): The run this job belongs to.
        slurm_job_id (int): The COMPLETED Slurm job.
        task_id (UUID): The task that tracks the job.
        workflow_name (str): Workflow the job ran.
        selected_output (Dict[str, Any]): Resolved output options.
        roi_label_pattern (str): Glob for label results, from ROI validation.

    Returns:
        JobUpdate: Finished; failed when the import reported a failure.
    """
    log_msg = f"Job {slurm_job_id} is COMPLETED."
    pipeline.tracker.complete_task(task_id, log_msg)
    rv_imp = importResultsToOmero(
        pipeline.client, pipeline.conn, pipeline.slurmClient, slurm_job_id,
        selected_output, pipeline.wf_id, roi_label_pattern=roi_label_pattern,
        workflow_name=workflow_name)
    import_failed = False
    if rv_imp:
        try:
            if rv_imp[constants.results.MESSAGE_OUTPUT]:
                log_msg = rv_imp[constants.results.MESSAGE_OUTPUT].getValue()
        except KeyError:
            log_msg += "Data import status unknown."
        # Guard: importResultsToOmero may have returned without raising (e.g.
        # due to an isinstance type mismatch on the FAILED: check). Catch that
        # here so the workflow is never marked DONE when import failed.
        if log_msg.startswith("FAILED:"):
            import_failed = True
            logger.error(f"Import returned failure message (workflow will "
                         f"be marked failed): {log_msg}")
        try:
            if rv_imp[constants.results.URL_OUTPUT]:
                pipeline.client.setOutput(
                    constants.results.URL_OUTPUT,
                    rv_imp[constants.results.URL_OUTPUT])
        except KeyError:
            log_msg += "|No URL|"
        try:
            if rv_imp[constants.results.FILE_ANNOTATION_OUTPUT]:
                pipeline.client.setOutput(
                    constants.results.FILE_ANNOTATION_OUTPUT,
                    rv_imp[constants.results.FILE_ANNOTATION_OUTPUT])
        except KeyError:
            log_msg += "|No Annotation|"
    else:
        log_msg = "Attempted to import images to Omero."
    logger.info(log_msg)
    return JobUpdate(finished=True, failed=import_failed, message=log_msg)


def retry_namespace_race(save: Any) -> Any:
    """Call ``save()``, retrying once when it loses the first-use namespace race.

    The first annotation with a new namespace makes the OMERO database insert
    the namespace row through a check-then-insert trigger. Two writers saving
    their first annotation at once can both insert, and the second fails on
    the unique ``namespace_name`` constraint. That happens at most once per
    namespace per database, so a single retry succeeds. Other errors are not
    retried. Keep this helper identical in every script: OMERO downloads
    scripts independently.
    """
    try:
        return save()
    except Exception as error:
        detail = (str(error) + " " + str(
            getattr(error, "serverStackTrace", ""))).lower()
        if "namespace_name" not in detail:
            raise
        logger.info(
            "Namespace was created concurrently; retrying the save once")
        return save()


def upload_job_log_to_omero(client: Any,
                            conn: BlitzGateway,
                            slurmClient: SlurmClient,
                            slurm_job_id: int,
                            wf_id: UUID,
                            group_id: int) -> str:
    """Fetch a workflow job's Slurm log and attach it to OMERO (best-effort).

    Normally the workflow log is uploaded by the result-import step, but that
    only runs when the job COMPLETED. When a job FAILED / CANCELLED / TIMEOUT
    the import step is skipped, yet the log is exactly what the user needs to
    diagnose the failure. This pulls ``omero-<jobid>.log`` from Slurm and
    attaches it as a file annotation with a download URL.

    Best-effort: never raises, so it cannot mask the original failure.

    Args:
        client: OMERO script client (for setOutput).
        conn: OMERO BlitzGateway connection.
        slurmClient: Active SLURM client.
        slurm_job_id: The Slurm job ID whose log should be uploaded.
        wf_id: Workflow UUID for the description.
        group_id: Caller's active concrete OMERO group ID.

    Returns:
        str: A short status string to append to the UI messages.
    """
    try:
        if slurm_job_id is None or int(slurm_job_id) < 0:
            return ""
        _, local_path, _ = slurmClient.get_logfile_from_slurm(
            str(slurm_job_id))
        mimetype = "text/plain"
        namespace = NSCREATED + "/SLURM/SLURM_RUN_WORKFLOW"
        description = f"Log from SLURM job {slurm_job_id}"
        if wf_id:
            description += f" (Workflow {wf_id})"
        group_id = int(unwrap(group_id))
        if group_id < 0:
            raise ValueError(
                f"Cannot upload a job log to OMERO group {group_id}")
        previous_group = conn.SERVICE_OPTS.getOmeroGroup()
        conn.SERVICE_OPTS.setOmeroGroup(group_id)
        try:
            annotation = retry_namespace_race(
                lambda: conn.createFileAnnfromLocalFile(
                    local_path, mimetype=mimetype, ns=namespace,
                    desc=description))
        finally:
            conn.SERVICE_OPTS.setOmeroGroup(previous_group)
        obj_id = annotation.getFile().getId()
        try:
            config = conn.getConfigService()
            web_host = (config.getConfigValue(
                "omero.client.web.host") or "").rstrip("/")
        except Exception:
            web_host = ""
        url = f"{web_host}/webclient/get_original_file/{obj_id}/"
        client.setOutput(JOB_LOG_OUTPUT, robject(annotation._obj))
        client.setOutput(constants.results.URL_OUTPUT,
                         wrap({"type": "URL", "href": url}))
        logger.info(
            f"Uploaded log for failed job {slurm_job_id} to OMERO "
            f"(file {obj_id})")
        return f" Uploaded log for SLURM job {slurm_job_id}."
    except Exception as e:
        logger.warning(
            f"Failed to upload job log {slurm_job_id} to OMERO: {e}")
        # Fixed note: the raw error would read as a failed job to the caller,
        # and the detail is in the script log.
        return (f" (failed to upload log for job {slurm_job_id}; "
                "see the script log)")


def run_workflow(slurmClient: SlurmClient,
                 workflow_params: Dict[str, Any],
                 file_params: Dict[str, Any],
                 client: Any,
                 conn: BlitzGateway,
                 UI_messages: str,
                 zipfile: str,
                 email: str,
                 name: str,
                 wf_id: UUID,
                 output_settings: Optional[Dict[str, Any]] = None
                 ) -> Tuple[str, int, UUID, UUID]:
    """Execute a specific workflow on the SLURM cluster.

    Submits a named workflow to SLURM with user-specified parameters and
    monitors initial job submission status. Handles parameter extraction
    from OMERO UI inputs, file-attachment transfers to HPC, and workflow
    tracking state.

    Args:
        slurmClient (SlurmClient): Active SLURM client connection.
        workflow_params: Dictionary of regular workflow parameters.
        file_params: Dictionary of file-attachment params (annotation IDs).
        client: OMERO script client for parameter access.
        conn: OMERO BlitzGateway connection (needed for file transfers).
        UI_messages (str): Accumulated user interface messages.
        zipfile: Name of input data file on SLURM (determines data_path).
        email: User email for job notifications.
        name: Workflow name to execute.
        wf_id: Workflow UUID for tracking.
        output_settings: Resolved output choices to record on the Slurm task,
            when the installed biomero supports it.

    Returns:
        tuple: (UI_messages, slurm_job_id, wf_id, task_id) containing
            updated messages, SLURM job ID, workflow ID, and task ID.

    Raises:
        UserError: If the job script is missing on Slurm or the submission
            fails. The text is a fixed sentence; the details are logged and
            the original exception is its ``__cause__``.
    """
    global wf_failed  # Declare global at the top of the function
    logger.info(f"Submitting workflow: {name}")
    workflow_version = unwrap(client.getInput(f"{name}_Version"))

    # Extract regular workflow parameters
    kwargs = {}
    for k in workflow_params:
        kwargs[k] = unwrap(client.getInput(f"{name}_|_{k}"))

    # Transfer file-attachment inputs to HPC and resolve their Slurm paths
    if file_params:
        logger.info('''
        # ------------------------------------------------
        # :: 1b. Transfer file attachments to Slurm ::
        # ------------------------------------------------
        ''')
        svc = conn.getScriptService()
        scripts = svc.getScripts()
        file_transfer_scripts = [constants.FILE_TRANSFER_SCRIPT]
        ft_matches = [(unwrap(s.id), unwrap(s.getName()))
                      for s in scripts if unwrap(s.getName()) in file_transfer_scripts]
        if not ft_matches:
            logger.warning(
                f"File transfer script {file_transfer_scripts} not found — "
                f"skipping file-attachment transfer for {name}."
            )
        else:
            ft_script_id, ft_script_name = ft_matches[0]
            for slot_index, (param_id, fp) in enumerate(file_params.items(), start=1):
                param_slot = f"p{slot_index}"
                raw = unwrap(client.getInput(f"{name}_|_FILE_{param_id}"))
                # Normalise: single int or list of ints → always a list
                if raw is None:
                    ann_ids = []
                elif isinstance(raw, (list, tuple)):
                    ann_ids = [int(v) for v in raw if v is not None]
                else:
                    ann_ids = [int(raw)]

                if not ann_ids:
                    if not fp['optional']:
                        err = f"Required file attachment '{param_id}' has no annotation ID — cannot run workflow."
                        logger.error(err)
                        raise UserError(err)
                    logger.debug(f"No annotation ID supplied for optional param '{param_id}', skipping.")
                    continue

                collected_paths = []
                for ann_id in ann_ids:
                    logger.info(
                        f"Transferring file attachment {ann_id} for "
                        f"param slot '{param_slot}'"
                    )
                    ft_inputs = {
                        constants.file_transfer.FILE_ANNOTATION_ID: rlong(ann_id),
                        constants.file_transfer.FOLDER: rstring(zipfile),
                        constants.file_transfer.PARAM_SLOT: rstring(param_slot),
                        constants.CLEANUP: client.getInput(constants.CLEANUP) or rbool(True),
                    }
                    if fp.get('format'):
                        ft_inputs[constants.file_transfer.FORMAT] = rstring(
                            ",".join(fp['format'])
                        )
                    try:
                        ft_task_id = slurmClient.workflowTracker.add_task_to_workflow(
                            wf_id, ft_script_name, VERSION,
                            ann_id, {k: unwrap(v) for k, v in ft_inputs.items()}
                        )
                        slurmClient.workflowTracker.start_task(ft_task_id)
                    except Exception as db_e:
                        logger.error(f"DB error adding file-transfer task: {db_e}")
                        raise
                    ft_rv, _ = run_omero_script(client, svc, ft_script_id, ft_inputs,
                                               slurmClient=slurmClient)
                    slurm_path = (unwrap(ft_rv.get(
                        constants.file_transfer.SLURM_PATH_OUTPUT))
                        if ft_rv else None)
                    ft_msg = (
                        unwrap(ft_rv.get(constants.results.MESSAGE_OUTPUT,
                                         None))
                        if ft_rv else "")
                    if slurm_path:
                        collected_paths.append(slurm_path)
                        UI_messages += (
                            f"Transferred {fp['type']} '{param_id}' "
                            f"as {param_slot} to {slurm_path}. "
                        )
                        slurmClient.workflowTracker.complete_task(ft_task_id, ft_msg or slurm_path)
                    else:
                        err = (
                            f"File transfer for '{param_id}' "
                            f"({param_slot}, ann {ann_id}) returned no path: {ft_msg}"
                        )
                        logger.warning(err)
                        slurmClient.workflowTracker.fail_task(ft_task_id, err)
                        raise UserError(err)

                if collected_paths:
                    # Attachments are routed into param-specific dirs on SLURM
                    # (e.g. .../data/in/<param_id>/). Pass that directory to
                    # the workflow CLI flag for consistent handling across
                    # single and multiple file-count params.
                    kwargs[param_id] = os.path.dirname(collected_paths[0])

    logger.debug(f"Workflow parameters (incl. file paths): {kwargs}")
    try:
        # Pre-flight: verify the job script exists on Slurm before submitting
        configured_job = slurmClient.slurm_model_jobs.get(name.lower())
        job_script = (
            f"{slurmClient.slurm_script_path}/{configured_job}"
            if configured_job
            else f"{slurmClient.slurm_script_path}/jobs/{name}.sh"
        )
        check_result = read_hpc_command(
            slurmClient, f'test -f "{job_script}"', warn=True)
        if check_result.exited != 0:
            logger.error(
                f"Job script not found on Slurm: {job_script}. "
                f"Please generate the job script for '{name}' first "
                f"(use 'Validate Slurm Setup' or check your slurm-scripts repo).")
            raise UserError(JOB_SCRIPT_MISSING_MESSAGE)

        # Older biomero releases forward unknown keywords to Slurm as
        # workflow parameters, so only pass this where it is understood.
        if output_settings and "output_settings" in inspect.signature(
                slurmClient.run_workflow).parameters:
            kwargs["output_settings"] = dict(output_settings)
        cp_result, slurm_job_id, wf_id, task_id = slurmClient.run_workflow(
            workflow_name=name,
            workflow_version=workflow_version,
            input_data=zipfile,
            email=email,
            time=None,
            wf_id=wf_id,
            **kwargs)
        logger.debug(cp_result.stdout)
        if not cp_result.ok:
            logger.warning(f"Error running {name} job: {cp_result.stderr}")
            slurmClient.workflowTracker.fail_task(
                task_id, "Job submission failed")
            wf_failed = True
        else:
            UI_messages += f"Submitted {name} to Slurm\
                as batch job {slurm_job_id}."

            job_status_dict, poll_result = slurmClient.check_job_status(
                [slurm_job_id])
            job_state = job_status_dict[slurm_job_id]
            logger.debug(
                f"{job_state}, {poll_result.stdout}")
            if not poll_result.ok:
                logger.warning(
                    f"Error checking job status: {poll_result.stderr}")
            else:
                log_msg = f"\n{job_state}"
                logger.info(log_msg)
                try:
                    slurmClient.workflowTracker.update_task_status(task_id,
                                                                   job_state)
                except Exception as db_e:
                    logger.error(
                        f"Database error updating task {task_id} status: {db_e}")
                    raise
    except UserError:
        raise
    except Exception as e:
        logger.error(f"Failed to submit workflow {name}: {e!r}", exc_info=True)
        raise UserError(submission_failure_message(e)) from e
    return UI_messages, slurm_job_id, wf_id, task_id


def getOmeroEmail(client, conn):
    """Retrieve the authenticated user's email address from OMERO.

    Attempts to get the email address of the currently authenticated OMERO
    user if email notifications are enabled in the script parameters.

    Args:
        client: OMERO script client for parameter access.
        conn: OMERO BlitzGateway connection.

    Returns:
        str or None: User's email address if available and enabled,
            None otherwise.
    """
    if unwrap(client.getInput(constants.workflow.EMAIL)):
        try:
            # Retrieve information about the authenticated user
            user = conn.getUser()
            use_email = user.getEmail()
            if use_email == "None":
                logger.debug("No email given for this user")
                use_email = None
        except omero.gateway.OMEROError as e:
            logger.warning(f"Error retrieving email {e}")
            use_email = None
    else:
        use_email = None
    logger.info(f"Using email {use_email}")
    return use_email


def convertDataOnSLURM(client: omscripts.client,
                       conn: BlitzGateway,
                       slurmClient: SlurmClient,
                       zipfile: str,
                       source_format: str,
                       target_format: str,
                       wf_id: UUID) -> Tuple[Dict[str, Any], UUID]:
    """
    Convert data format on SLURM cluster using the remote conversion script.

    This function delegates format conversion to the SLURM_Remote_Conversion.py
    script, which includes smart no-op logic for same-format conversions
    (e.g., zarr->zarr operations are skipped for efficiency).

    Args:
        client: OMERO script client for parameter access
        conn: OMERO BlitzGateway connection
        slurmClient: Active SLURM client connection
        zipfile: Name of the data file on SLURM to convert
        source_format: Input data format (e.g., 'zarr', 'tiff')
        target_format: Desired output format (e.g., 'zarr', 'tiff')
        wf_id: Workflow UUID for tracking

    Returns:
        tuple: (conversion_result_dict, task_id) containing script results
        and the ID of the conversion task

    Raises:
        Exception: If conversion script not found or conversion fails
    """
    svc = conn.getScriptService()
    scripts = svc.getScripts()
    # force just one script, why is it an array?
    script_id, biomero, script_name = [(unwrap(s.id), unwrap(s.getVersion()), unwrap(s.getName()))
                                       for s in scripts if unwrap(s.getName()) in CONVERSION_SCRIPTS][0]
    if not script_id:
        raise Exception(f"Conversion script not found: {CONVERSION_SCRIPTS}")

    # Compute the parent container for the conversion log — same logic as
    # importResultsToOmero so the log is always linked to a findable container.
    first_id = unwrap(client.getInput(constants.transfer.IDS))[0]
    data_type = unwrap(client.getInput(constants.transfer.DATA_TYPE))
    parent_id = first_id
    parent_data_type = data_type
    if data_type == constants.transfer.DATA_TYPE_IMAGE:
        q = conn.getQueryService()
        _img_params = Parameters()
        _img_params.map = {"image_id": rlong(first_id)}
        _resultPlates = q.projection(
            "SELECT DISTINCT p.id FROM Plate p"
            " JOIN p.wells w JOIN w.wellSamples ws JOIN ws.image i"
            " WHERE i.id = :image_id",
            _img_params, conn.SERVICE_OPTS)
        _resultDatasets = q.projection(
            "SELECT DISTINCT d.id FROM Dataset d"
            " JOIN d.imageLinks dil JOIN dil.child i"
            " WHERE i.id = :image_id",
            _img_params, conn.SERVICE_OPTS)
        if len(_resultPlates) > len(_resultDatasets):
            parent_id = _resultPlates[0][0]
            parent_data_type = constants.transfer.DATA_TYPE_PLATE
        elif _resultDatasets:
            parent_id = _resultDatasets[0][0]
            parent_data_type = constants.transfer.DATA_TYPE_DATASET
    _conv_fallback_id = unwrap(parent_id)
    inputs = {
        constants.conversion.INPUT_DATA: rstring(zipfile),
        constants.conversion.SOURCE_FORMAT: rstring(source_format),
        constants.conversion.TARGET_FORMAT: rstring(target_format),
        constants.CLEANUP: client.getInput(constants.CLEANUP) or rbool(True),
        constants.conversion.PARENT_WORKFLOW_ID: rstring(str(wf_id)),
        constants.results.LOG_FALLBACK_TARGET: rstring(
            f"{parent_data_type}:{_conv_fallback_id}"),
    }
    persist_dict = {key: unwrap(value) for key, value in inputs.items()}
    logger.debug(f"{inputs}, {script_id}")
    try:
        task_id = slurmClient.workflowTracker.add_task_to_workflow(
            wf_id,
            script_name,
            VERSION,
            zipfile,
            persist_dict
        )
        slurmClient.workflowTracker.start_task(task_id)
    except Exception as db_e:
        raise
    # Execute the conversion script with comprehensive error detection
    try:
        rv, job = run_omero_script(client, svc, script_id, inputs)

        # Determine if the script actually succeeded using job status
        success = False
        msg = ""
        
        # Get job status
        job_status_id = None
        if job:
            try:
                job_status = job.getStatus()
                job_status_id = unwrap(job_status.getId())
                logger.debug(f"Conversion script job status ID: {job_status_id}")
                # Success if job finished (status ID 8)
                success = job_status_id in (7, 8)
            except Exception as job_error:
                logger.warning(f"Could not get job status: {job_error}")
                success = False

        if rv and isinstance(rv, dict):
            # Extract the Message content if available
            if constants.results.MESSAGE_OUTPUT in rv:
                try:
                    message_content = (
                        rv[constants.results.MESSAGE_OUTPUT].getValue())

                    # Check for error indicators in the message
                    error_indicators = [
                        'ERROR WITH CONVERTING DATA', 'Error converting data', 'Conversion failed', 'Exception']
                    if any(indicator in message_content for indicator in error_indicators):
                        success = False
                        msg = f"Conversion failed - error in message: {message_content}"
                    else:
                        success = True
                        msg = message_content
                except Exception as msg_e:
                    success = False
                    msg = f"Failed to extract message from result: {msg_e}"
                    logger.error(f"Error extracting message: {msg_e}")
            else:
                # No Message key — the sub-script raised an unhandled exception.
                # OMERO returns {'stdout': RObject, 'stderr': RObject} in that
                # case; there is never a legitimate success without a Message.
                success = False
                stdout_id = unwrap(rv.get('stdout')) if rv else None
                stderr_id = unwrap(rv.get('stderr')) if rv else None
                msg = (
                    f"Conversion script raised an unhandled exception "
                    f"(no 'Message' in result). "
                    f"Check OMERO script stdout file {stdout_id} / "
                    f"stderr file {stderr_id} for the root cause."
                )
                logger.error(msg)
        else:
            # Empty or None result typically indicates failure
            success = False
            msg = f"Conversion script returned empty/invalid result: {rv}"
            logger.error(f"Empty/invalid result: {rv}")

        if success:
            try:
                slurmClient.workflowTracker.complete_task(task_id, msg)
            except Exception as db_e:
                logger.error(
                    f"Database error completing conversion task {task_id}: {db_e}")
                raise
        else:
            try:
                slurmClient.workflowTracker.fail_task(task_id, msg)
            except Exception as db_e:
                logger.error(
                    f"Database error failing conversion task {task_id}: {db_e}")
                raise
            raise Exception(f"Conversion script failed: {msg}")

    except WorkflowInterrupted:
        raise  # not a failure of this task: the run decides what to do
    except Exception as script_e:
        # Script execution failed entirely
        error_msg = f"Conversion script execution failed: {str(script_e) or repr(script_e)}"
        try:
            slurmClient.workflowTracker.fail_task(task_id, error_msg)
        except Exception as db_e:
            logger.error(
                f"Database error failing conversion task {task_id}: {db_e}")
        raise Exception(error_msg)
    return rv, task_id


def exportImageToSLURM(client: omscripts.client,
                       conn: BlitzGateway,
                       slurmClient: SlurmClient,
                       zipfile: str,
                       wf_id: UUID,
                       ome_zarr_version: str,
                       reconstruct_shallow_zarr: bool = True
                       ) -> Tuple[Dict[str, Any], UUID]:
    """
    Export selected OMERO data to SLURM cluster for processing.

    This function delegates to the _SLURM_Image_Transfer.py script to export
    selected images, datasets, or plates from OMERO to the SLURM cluster.
    The exported data is automatically transferred and unpacked on SLURM,
    with temporary file annotations cleaned up after successful transfer.

    Args:
        client: OMERO script client for accessing user inputs
        conn: OMERO BlitzGateway connection
        slurmClient: Active SLURM client connection
        zipfile: Target filename for the exported data
        wf_id: Workflow UUID for tracking
        ome_zarr_version: Version of OME-Zarr format to use
        reconstruct_shallow_zarr: Reconstruct managed original pixels and
            labels for a Zarr-consuming workflow. False preserves the exact
            selected OMERO Image pixels for later conversion to TIFF.
    Returns:
        tuple: (export_result_dict, task_id) containing script results and task ID

    Raises:
        ValueError: If export script not found
        Exception: If export process fails
    """
    svc = conn.getScriptService()
    scripts = svc.getScripts()
    # force just one script, why is it an array?
    script_id, biomero, script_name = [(unwrap(s.id), unwrap(s.getVersion()), unwrap(s.getName()))
                                       for s in scripts if unwrap(s.getName()) in EXPORT_SCRIPTS][0]
    if not script_id:
        raise ValueError(
            f"Cannot export images to Slurm: scripts ({EXPORT_SCRIPTS})\
                not found in ({[unwrap(s.getName()) for s in scripts]}) ")
    # TODO: export nucleus channel only? that is individual channels,
    # but filtered...
    # Might require metadata: what does the WF want? What is in which channel?
    inputs = {
        constants.transfer.DATA_TYPE: client.getInput(
            constants.transfer.DATA_TYPE),
        constants.transfer.IDS: client.getInput(constants.transfer.IDS),
        constants.transfer.SETTINGS: rbool(True),
        constants.transfer.CHANNELS: rbool(False),
        constants.transfer.CHANNELS_GREY: rbool(False),
        constants.transfer.MERGED: rbool(True),
        constants.transfer.Z: rstring(constants.transfer.Z_MAXPROJ),
        constants.transfer.T: rstring(constants.transfer.T_DEFAULT),
        constants.transfer.FORMAT: rstring(
            constants.transfer.FORMAT_OMEZARR),
        constants.transfer.OME_VERSION: rstring(ome_zarr_version),
        constants.transfer.RECONSTRUCT_SHALLOW_ZARR: rbool(
            reconstruct_shallow_zarr),
        constants.transfer.FOLDER: rstring(zipfile),
        constants.CLEANUP: client.getInput(constants.CLEANUP) or rbool(True)
    }
    persist_dict = {key: unwrap(value) for key, value in inputs.items()}
    logger.debug(f"{inputs}, {script_id}")
    try:
        task_id = ensure_tracking_uuid(
            slurmClient.workflowTracker.add_task_to_workflow(
                wf_id,
                script_name,
                VERSION,
                persist_dict[constants.transfer.IDS],
                persist_dict
            )
        )
        slurmClient.workflowTracker.start_task(task_id)
    except Exception as db_e:
        logger.error(
            f"Database error adding export task to workflow {wf_id}: {db_e}")
        raise
    try:
        rv, job = run_omero_script(client, svc, script_id, inputs)

        success = False
        msg = ""

        # Check job status for success/failure.
        # OMERO uses 8 for finished, 6 for error, 9 for cancelled.
        job_status_id = None
        if job:
            try:
                job_status = job.getStatus()
                job_status_id = unwrap(job_status.getId())
                logger.debug(f"Export script job status ID: {job_status_id}")
                success = job_status_id in (7, 8)
            except Exception as job_error:
                logger.warning(f"Could not get job status: {job_error}")
                success = False

        if rv and isinstance(rv, dict):
            if constants.results.MESSAGE_OUTPUT in rv:
                try:
                    message_content = (
                        rv[constants.results.MESSAGE_OUTPUT].getValue())
                    error_indicators = [
                        'ERROR:',
                        'FAILED:',
                        'Critical error:',
                        'ZARR export failed',
                        'Data transfer to SLURM failed',
                        'Data unpacking on SLURM failed',
                        'No files exported',
                    ]
                    if any(indicator in message_content for indicator in error_indicators):
                        success = False
                        msg = f"Export failed - error in message: {message_content}"
                    else:
                        msg = message_content
                except Exception as msg_error:
                    success = False
                    msg = f"Failed to extract export message: {msg_error}"
                    logger.error(msg)
            else:
                success = False
                msg = f"Export script returned no Message output: {rv}"
        else:
            success = False
            msg = f"Export script returned empty/invalid result: {rv}"

        if not success:
            raise RuntimeError(msg or f"Export script failed with status {job_status_id}")

        # The export sub-script can report success before a later consumer proves
        # the target folder is actually discoverable on SLURM. Validate that the
        # expected folder is present now so the workflow fails at the transfer step.
        # Refresh the shared data-folder listing without assuming that a
        # workflow named "cellpose" exists in this deployment.
        _, available_data_files = slurmClient.get_all_image_versions_and_data_files()
        if zipfile not in available_data_files:
            error_msg = (
                f"Exported data folder '{zipfile}' is not available on SLURM after transfer. "
                f"Export message: {msg}"
            )
            logger.error(error_msg)
            raise RuntimeError(error_msg)

        if SHALLOW_ZARR_STORAGE_ENABLED:
            logger.info(
                "Shallow Zarr enabled: reading canonical inputs returned by "
                f"Image Transfer for workflow {wf_id}")
            canonical_inputs = parse_canonical_inputs_output(rv)
            record_canonical_input_snapshot(
                slurmClient,
                wf_id,
                task_id,
                canonical_inputs,
                zarr_workflow=reconstruct_shallow_zarr,
            )

        try:
            slurmClient.workflowTracker.complete_task(task_id, msg)
        except Exception as db_e:
            logger.error(
                f"Database error completing export task {task_id}: {db_e}")
            raise
    except WorkflowInterrupted:
        raise  # not a failure of this task: the run decides what to do
    except Exception as export_error:
        error_msg = f"Export script execution failed: {str(export_error) or repr(export_error)}"
        try:
            slurmClient.workflowTracker.fail_task(task_id, error_msg)
        except Exception as db_e:
            logger.error(
                f"Database error failing export task {task_id}: {db_e}")
        raise RuntimeError(error_msg)
    return rv, task_id


def runOMEROScript(client: omscripts.client, svc, script_id, inputs,
                   slurmClient=None):
    """
    Execute an OMERO script and return its results and job information.

    Args:
        client: OMERO script client
        svc: OMERO script service
        script_id: ID of the script to execute
        inputs: Dictionary of input parameters for the script
        slurmClient: Optional SlurmClient; when provided, polls wfProgress
            on each iteration so IMPORTING/IMPORTED events written by the
            sub-script are visible in real time.

    Returns:
        tuple: (results_dict, job_info) where job_info contains status information
    """
    rv = None
    job = None

    script_id = int(script_id)
    # params = svc.getParams(script_id) # we can dynamically get them

    # The last parameter is how long to wait as an RInt
    proc = svc.runScript(script_id, inputs, None)
    try:
        cb = omero.scripts.ProcessCallbackI(client, proc)
        # Snapshot the last processed notification ID. pull_and_process() treats
        # ``start`` as exclusive, so passing this ID processes the next event.
        next_position = 0
        if slurmClient is not None and slurmClient.wfProgress is not None:
            try:
                next_position = slurmClient.wfProgress.recorder.max_tracking_id(
                    application_name='WorkflowTracker'
                ) or 0
            except Exception:
                next_position = 0
        while not cb.block(1000):  # ms.
            if slurmClient is not None and slurmClient.wfProgress is not None:
                try:
                    slurmClient.bring_listener_uptodate(
                        slurmClient.wfProgress, start=next_position
                    )
                except Exception as e:
                    logger.debug(f"wfProgress poll skipped (events already processed by runner): {e}")
                finally:
                    try:
                        new_position = slurmClient.wfProgress.recorder.max_tracking_id(
                            application_name='WorkflowTracker'
                        ) or 0
                        if new_position > next_position:
                            logger.debug(f"Import subscript progress: picked up {new_position - next_position} new workflow event(s) (events {next_position + 1}-{new_position})")
                        next_position = new_position
                    except Exception:
                        pass
        cb.close()
        rv = proc.getResults(0)
        job = proc.getJob()  # Get job status information
    finally:
        proc.close(False)
    return rv, job


def get_roi_target_image_ids(conn, data_type, object_ids):
    """Expand the selected OMERO objects to source image IDs for ROI mapping."""
    image_ids = []

    def add_image(image):
        if image is not None:
            image_id = int(image.getId())
            if image_id not in image_ids:
                image_ids.append(image_id)

    def add_plate(plate):
        if plate is None:
            return
        for well in plate.listChildren():
            for well_sample in well.listChildren():
                add_image(well_sample.getImage())

    for object_id in object_ids:
        if data_type == constants.transfer.DATA_TYPE_IMAGE:
            add_image(conn.getObject("Image", int(object_id)))
        elif data_type == constants.transfer.DATA_TYPE_DATASET:
            dataset = conn.getObject("Dataset", int(object_id))
            if dataset is not None:
                for image in dataset.listChildren():
                    add_image(image)
        elif data_type == constants.transfer.DATA_TYPE_PLATE:
            add_plate(conn.getObject("Plate", int(object_id)))
        elif data_type == constants.transfer.DATA_TYPE_SCREEN:
            screen = conn.getObject("Screen", int(object_id))
            if screen is not None:
                for plate in screen.listChildren():
                    add_plate(plate)
    return image_ids


def importResultsToOmero(client: omscripts.client,
                         conn: BlitzGateway,
                         slurmClient: SlurmClient,
                         slurm_job_id: int,
                         selected_output: list,
                         wf_id: UUID,
                         roi_label_pattern: str = "",
                         workflow_name: str = "workflow") -> str:
    """
    Import workflow results from SLURM back into OMERO.

    This function dynamically delegates to either SLURM_Get_Results.py or 
    SLURM_Import_Results.py based on the IMPORTER_ENABLED environment variable
    to retrieve completed workflow results from SLURM and import them into OMERO
    according to the user's selected output options.

    Import Script Selection:
        - If IMPORTER_ENABLED=true: Uses SLURM_Import_Results.py (biomero-importer)
        - If IMPORTER_ENABLED=false/unset: Uses SLURM_Get_Results.py (standard)

    Args:
        client: OMERO script client for accessing user inputs
        conn: OMERO BlitzGateway connection
        slurmClient: Active SLURM client connection
        slurm_job_id: SLURM job ID of the completed workflow
        selected_output: Dictionary of selected output organization options
        wf_id: Workflow UUID for tracking

    Returns:
        str: Import result message

    Raises:
        Exception: If import script not found or import fails
    """
    global wf_failed  # Declare global at the top of the function
    if conn.keepAlive():
        svc = conn.getScriptService()
        scripts = svc.getScripts()
    else:
        msg = f"Lost connection with OMERO. Slurm done @ {slurm_job_id}"
        logger.error(msg)
        raise ConnectionError(msg)
    # Force one script
    script_id, script_version, script_name = [(unwrap(s.id), unwrap(s.getVersion()), unwrap(s.getName()))
                                              for s in scripts if unwrap(s.getName()) in IMPORT_SCRIPTS][0]
    first_id = unwrap(client.getInput(constants.transfer.IDS))[0]
    data_type = unwrap(client.getInput(constants.transfer.DATA_TYPE))
    logger.debug(f"{script_id}, {first_id}, {data_type}")
    inputs = {
        constants.results.OUTPUT_COMPLETED_JOB: rbool(True),
        constants.results.OUTPUT_SLURM_JOB_ID: rstring(str(slurm_job_id)),
        constants.CLEANUP: client.getInput(constants.CLEANUP) or rbool(True),
        constants.results.WORKFLOW_UUID: rstring(str(wf_id))
    }

    # Get a 'parent' dataset or plate of input images
    parent_id = first_id
    parent_data_type = data_type
    if data_type == constants.transfer.DATA_TYPE_IMAGE:
        q = conn.getQueryService()
        params = Parameters()
        params.map = {"image_id": rlong(first_id)}
        logger.debug(params)
        resultPlates = q.projection(
            "SELECT DISTINCT p.id FROM Plate p "
            " JOIN p.wells w "
            " JOIN w.wellSamples ws "
            " JOIN ws.image i "
            " WHERE i.id = :image_id",
            params,
            conn.SERVICE_OPTS
        )
        resultDatasets = q.projection(
            "SELECT DISTINCT d.id FROM Dataset d "
            " JOIN d.imageLinks dil "
            " JOIN dil.child i "
            " WHERE i.id = :image_id",
            params,
            conn.SERVICE_OPTS
        )
        logger.debug(f"Projects:{resultDatasets} Plates:{resultPlates}")
        if len(resultPlates) > len(resultDatasets):
            parent_id = resultPlates[0][0]
            parent_data_type = constants.transfer.DATA_TYPE_PLATE
        else:
            parent_id = resultDatasets[0][0]
            parent_data_type = constants.transfer.DATA_TYPE_DATASET

    logger.debug(f"Determined parent to be {parent_data_type}:{parent_id}")

    # Always forward the input's parent container as a guaranteed fallback target
    # for the job log, independent of the chosen output option. The import scripts
    # force-link the log here when no richer target resolves, so it is never left
    # as an unlinked (invisible) annotation. parent_data_type is already the input
    # container itself for Plate/Screen/Dataset inputs, or the resolved parent for
    # Image inputs.
    # parent_id may be a plain int (direct container input) or an RLong returned
    # by the projection query above; unwrap so the forwarded string is numeric.
    _fallback_parent_id = unwrap(parent_id)
    inputs[constants.results.LOG_FALLBACK_TARGET] = rstring(
        f"{parent_data_type}:{_fallback_parent_id}")

    if selected_output[constants.workflow.OUTPUT_PARENT]:
        # For now, there is no attaching to Dataset or Screen...
        # If we need that, build it ;) (in Get_Result script)
        if (parent_data_type == constants.transfer.DATA_TYPE_DATASET or
                parent_data_type == constants.transfer.DATA_TYPE_PROJECT):
            logger.debug(f"Adding to dataset {parent_id}")
            projects = get_project_name_ids(conn, parent_id)
            if projects:
                inputs[constants.results.OUTPUT_ATTACH_PROJECT] = rbool(True)
                inputs[constants.results.OUTPUT_ATTACH_PROJECT_ID] = rlist(projects)
                inputs[constants.results.OUTPUT_ATTACH_DATASET] = rbool(False)
            else:
                logger.warning(
                    f"Dataset {parent_id} has no parent project; "
                    "falling back to attaching directly to the dataset")
                datasets = get_dataset_name_ids(conn, parent_id)
                inputs[constants.results.OUTPUT_ATTACH_PROJECT] = rbool(False)
                inputs[constants.results.OUTPUT_ATTACH_DATASET] = rbool(True)
                inputs[constants.results.OUTPUT_ATTACH_DATASET_ID] = rlist(datasets)
            inputs[constants.results.OUTPUT_ATTACH_PLATE] = rbool(False)
        elif parent_data_type == constants.transfer.DATA_TYPE_PLATE:
            logger.debug(f"Adding to plate {parent_id}")
            plates = get_plate_name_ids(conn, parent_id)
            inputs[constants.results.OUTPUT_ATTACH_PROJECT] = rbool(
                False)
            inputs[constants.results.OUTPUT_ATTACH_PLATE] = rbool(
                True)
            inputs[constants.results.OUTPUT_ATTACH_PLATE_ID] = rlist(
                plates)
        else:
            raise ValueError(f"Cannot handle {parent_data_type}")
    else:
        inputs[constants.results.OUTPUT_ATTACH_PROJECT] = rbool(
            False)
        inputs[constants.results.OUTPUT_ATTACH_PLATE] = rbool(
            False)

    if selected_output[constants.workflow.OUTPUT_RENAME]:
        inputs[
            constants.results.OUTPUT_ATTACH_NEW_DATASET_RENAME
        ] = rbool(True)
        inputs[
            constants.results.OUTPUT_ATTACH_NEW_DATASET_RENAME_NAME
        ] = client.getInput(constants.workflow.OUTPUT_RENAME)
    else:
        inputs[
            constants.results.OUTPUT_ATTACH_NEW_DATASET_RENAME
        ] = rbool(False)

    if selected_output[constants.workflow.OUTPUT_NEW_DATASET]:
        inputs[constants.results.OUTPUT_ATTACH_NEW_DATASET] = rbool(
            True)
        inputs[
            constants.results.OUTPUT_ATTACH_NEW_DATASET_NAME
        ] = client.getInput(constants.workflow.OUTPUT_NEW_DATASET)
        # duplicate dataset name check
        inputs[
            constants.results.OUTPUT_ATTACH_NEW_DATASET_DUPLICATE
        ] = client.getInput(constants.workflow.OUTPUT_DUPLICATES)
        # Forward explicit dataset ID if provided (wins over name lookup)
        dataset_id_override = client.getInput(constants.results.OUTPUT_ATTACH_NEW_DATASET_ID)
        if dataset_id_override is not None:
            inputs[constants.results.OUTPUT_ATTACH_NEW_DATASET_ID] = dataset_id_override

    else:
        inputs[constants.results.OUTPUT_ATTACH_NEW_DATASET] = rbool(
            False)

    if selected_output[constants.workflow.OUTPUT_NEW_SCREEN]:
        inputs[constants.results.OUTPUT_ATTACH_NEW_SCREEN] = rbool(
            True)
        inputs[
            constants.results.OUTPUT_ATTACH_NEW_SCREEN_NAME
        ] = client.getInput(constants.workflow.OUTPUT_NEW_SCREEN)
        # duplicate screen name check
        inputs[
            constants.results.OUTPUT_ATTACH_NEW_SCREEN_DUPLICATE
        ] = client.getInput(constants.workflow.OUTPUT_DUPLICATES)
        # Forward explicit screen ID if provided (wins over name lookup)
        screen_id_override = client.getInput(constants.results.OUTPUT_ATTACH_NEW_SCREEN_ID)
        if screen_id_override is not None:
            inputs[constants.results.OUTPUT_ATTACH_NEW_SCREEN_ID] = screen_id_override

    else:
        inputs[constants.results.OUTPUT_ATTACH_NEW_SCREEN] = rbool(
            False)

    # A label-backed Plate is an optional additional view of the authoritative
    # shallow result Plate. Keep this importer-specific contract away from the
    # legacy Get Results script, and enforce its valid context even when a
    # caller submits stale or hand-crafted parameters.
    if IMPORTER_ENABLED:
        requested_plate_preview = bool(unwrap(client.getInput(
            constants.results.IMPORT_PLATE_LABEL_PREVIEW)))
        plate_preview_enabled = bool(
            requested_plate_preview
            and SHALLOW_ZARR_ENABLED
            and data_type == constants.transfer.DATA_TYPE_PLATE
            and selected_output[constants.workflow.OUTPUT_NEW_SCREEN]
        )
        inputs[constants.results.IMPORT_PLATE_LABEL_PREVIEW] = rbool(
            plate_preview_enabled)
        if plate_preview_enabled:
            requested_label_name = (unwrap(client.getInput(
                constants.results.PLATE_LABEL_PREVIEW_NAME)) or "").strip()
            inputs[constants.results.PLATE_LABEL_PREVIEW_NAME] = rstring(
                requested_label_name)
            logger.info(
                "Plate label preview requested%s",
                (f" for exact label '{requested_label_name}'"
                 if requested_label_name else " with automatic label selection"),
            )
        elif requested_plate_preview:
            logger.warning(
                "Ignoring Plate label preview outside importer-backed shallow "
                "Plate-to-Screen result import")

    if selected_output[constants.workflow.OUTPUT_ATTACH]:
        inputs[
            constants.results.OUTPUT_ATTACH_OG_IMAGES
        ] = rbool(True)
    else:
        inputs[
            constants.results.OUTPUT_ATTACH_OG_IMAGES
        ] = rbool(False)

    if selected_output[constants.workflow.OUTPUT_CSV_TABLE]:
        inputs[
            constants.results.OUTPUT_ATTACH_TABLE
        ] = rbool(True)
        if parent_data_type == constants.transfer.DATA_TYPE_DATASET:
            inputs[
                constants.results.OUTPUT_ATTACH_TABLE_DATASET
            ] = rbool(True)
            inputs[
                constants.results.OUTPUT_ATTACH_TABLE_DATASET_ID
            ] = rlist(get_dataset_name_ids(conn, parent_id))
        else:
            inputs[
                constants.results.OUTPUT_ATTACH_TABLE_DATASET
            ] = rbool(False)
        if parent_data_type == constants.transfer.DATA_TYPE_PLATE:
            inputs[
                constants.results.OUTPUT_ATTACH_TABLE_PLATE
            ] = rbool(True)
            inputs[
                constants.results.OUTPUT_ATTACH_TABLE_PLATE_ID
            ] = rlist(get_plate_name_ids(conn, parent_id))
        else:
            inputs[
                constants.results.OUTPUT_ATTACH_TABLE_PLATE
            ] = rbool(False)
    else:
        inputs[
            constants.results.OUTPUT_ATTACH_TABLE
        ] = rbool(False)

    # Explicitly set all import params for provenance/reproducibility.
    # These match the defaults in the import scripts but are forwarded here
    # so they are always recorded in task metadata regardless of how the
    # import script is invoked. Run_Workflow owns the canonical values.
    inputs[constants.results.IMPORT_LABEL_ZARRS] = rbool(True)
    inputs[constants.results.IMPORT_ONLY_LABELS] = rbool(True)
    inputs[constants.results.TEST_WRITE_PERMISSIONS_ONLY] = rbool(False)

    # Forward file-output annotation flag + destinations (mirrors CSV table wiring exactly)
    if selected_output.get(constants.workflow.OUTPUT_ATTACH_FILE_OUTPUTS, False):
        inputs[constants.results.OUTPUT_ATTACH_FILE_OUTPUTS] = rbool(True)
        if parent_data_type == constants.transfer.DATA_TYPE_DATASET:
            inputs[constants.results.OUTPUT_ATTACH_FILE_OUTPUTS_DATASET] = rbool(True)
            inputs[constants.results.OUTPUT_ATTACH_FILE_OUTPUTS_DATASET_ID] = rlist(get_dataset_name_ids(conn, parent_id))
        else:
            inputs[constants.results.OUTPUT_ATTACH_FILE_OUTPUTS_DATASET] = rbool(False)
        if parent_data_type == constants.transfer.DATA_TYPE_PLATE:
            inputs[constants.results.OUTPUT_ATTACH_FILE_OUTPUTS_PLATE] = rbool(True)
            inputs[constants.results.OUTPUT_ATTACH_FILE_OUTPUTS_PLATE_ID] = rlist(get_plate_name_ids(conn, parent_id))
        else:
            inputs[constants.results.OUTPUT_ATTACH_FILE_OUTPUTS_PLATE] = rbool(False)
    else:
        inputs[constants.results.OUTPUT_ATTACH_FILE_OUTPUTS] = rbool(False)

    file_output_target = unwrap(client.getInput(
        constants.workflow.OUTPUT_ATTACH_FILE_OUTPUTS_TARGET))
    if file_output_target not in constants.file_output_targets.USER_VALUES:
        file_output_target = constants.file_output_targets.INPUT_CONTAINER
    inputs[constants.results.OUTPUT_ATTACH_FILE_OUTPUTS_TARGET] = rstring(
        file_output_target)

    if selected_output.get(constants.workflow.OUTPUT_CREATE_ROIS, False):
        inputs[constants.results.OUTPUT_CREATE_ROIS] = rbool(True)
        inputs[constants.results.ROI_LABEL_PATTERN] = rstring(
            roi_label_pattern)
        inputs[constants.results.ROI_SHAPE] = (
            client.getInput(constants.workflow.ROI_SHAPE)
            or rstring("Polygon"))
        inputs[constants.results.ROI_NAME_PREFIX] = rstring(
            f"{workflow_name}__{wf_id}")
        roi_color = resolve_workflow_color(
            unwrap(client.getInput(constants.workflow.ROI_COLOR)), wf_id)
        inputs[constants.results.ROI_COLOR] = rstring(roi_color)
        logger.info(f"Using ROI color {roi_color} for workflow {wf_id}")
        clear_existing_rois = bool(unwrap(client.getInput(
            constants.workflow.ROI_CLEAR_EXISTING)))
        clear_roi_filter = (unwrap(client.getInput(
            constants.workflow.ROI_CLEAR_FILTER)) or "").strip()
        inputs[constants.results.ROI_CLEAR_EXISTING] = rbool(
            clear_existing_rois)
        inputs[constants.results.ROI_CLEAR_FILTER] = rstring(
            clear_roi_filter if clear_existing_rois else "")
        delete_label_images = bool(unwrap(client.getInput(
            constants.workflow.ROI_DELETE_LABEL_IMAGES)))
        if delete_label_images:
            inputs[constants.results.ROI_DELETE_LABEL_IMAGES] = rbool(True)
        try:
            target_image_ids = get_roi_target_image_ids(
                conn,
                data_type,
                unwrap(client.getInput(constants.transfer.IDS)) or [],
            )
            inputs[constants.results.ROI_TARGET_IMAGE_IDS] = rlist(
                [rlong(image_id) for image_id in target_image_ids])
            logger.info(
                f"Forwarding {len(target_image_ids)} source images for ROI mapping")
        except Exception as roi_target_error:
            logger.warning(
                "Could not expand workflow inputs to ROI target images; "
                f"postprocessing will be skipped: {roi_target_error}")
    else:
        inputs[constants.results.OUTPUT_CREATE_ROIS] = rbool(False)

    # Wait for Slurm Accounting to update
    wait_for_job_completion(slurmClient, slurm_job_id)

    logger.info(f"Running import script {script_id} with inputs: {inputs}")
    persist_dict = {key: unwrap(value) for key, value in inputs.items()}
    task_id = slurmClient.workflowTracker.add_task_to_workflow(
        wf_id,
        script_name,
        VERSION,
        {constants.transfer.IDS: unwrap(
            client.getInput(constants.transfer.IDS))},
        persist_dict
    )
    # Add task_id to inputs so Import_Results can update task status during import
    inputs[constants.results.TASK_ID] = rstring(str(task_id))
    slurmClient.workflowTracker.start_task(task_id)
    rv, job = run_omero_script(client, svc, script_id, inputs, slurmClient=slurmClient)
    
    # Check job status for success/failure
    job_status_id = None
    script_failed = False
    if job:
        try:
            job_status = job.getStatus()
            job_status_id = unwrap(job_status.getId())
            logger.debug(f"Import script job status ID: {job_status_id}")
            # Script failed if status is Error (6) or Cancelled (9)
            script_failed = job_status_id in [6, 9]
        except Exception as job_error:
            logger.warning(f"Could not get job status: {job_error}")
            script_failed = True  # Assume failure if we can't get status
    
    try:
        msg = unwrap(rv[constants.results.MESSAGE_OUTPUT])

        # When a sub-script raises an exception, OMERO's runner catches it and
        # still completes the job (status != 6), but the script sets the Message
        # to "FAILED: ...".  Check both the job status flag AND the message prefix.
        # Use str() conversion to guard against unwrap() returning an OMERO
        # RStringI object instead of a plain Python str (which would make
        # isinstance(msg, str) silently return False).
        msg_str = str(msg) if msg is not None else ""
        message_failed = msg_str.startswith("FAILED:")
        if script_failed or message_failed:
            logger.error(f"Import script failed (status={job_status_id}, msg_prefix={'FAILED' if message_failed else 'ok'}): {msg_str}")
            slurmClient.workflowTracker.fail_task(task_id, f"Import failed: {msg_str}")
            wf_failed = True
            raise RuntimeError(f"Import script failed: {msg_str}")
        else:
            logger.info(f"Import script succeeded: {msg_str}")
            slurmClient.workflowTracker.complete_task(task_id, msg_str)
    except KeyError as e:
        error_msg = "No message returned from import script"
        logger.error(error_msg)
        slurmClient.workflowTracker.fail_task(task_id, error_msg)
        wf_failed = True
        raise RuntimeError(error_msg)
    # Reached only after a successful import: the importer needed the markers.
    try:
        remove_input_markers_after_import(rv, wf_id)
    except Exception as cleanup_error:
        # The result is imported; a cleanup problem must not fail the run.
        logger.warning(
            f"Input marker cleanup failed, leaving the markers: "
            f"{cleanup_error}", exc_info=True)
    return rv


def wait_for_job_completion(slurmClient, slurm_job_id, timeout=500, interval=15):
    """Wait for SLURM job completion by polling at regular intervals.

    Continuously polls the SLURM accounting system to determine when a job
    has completed, with configurable timeout and polling intervals.

    Args:
        slurmClient: SLURM client used to query job status.
        slurm_job_id: ID of the SLURM job to wait for.
        timeout (int): Maximum wait time in seconds. Defaults to 500.
        interval (int): Polling interval in seconds. Defaults to 15.

    Raises:
        TimeoutError: If job does not complete within timeout period.
    """
    start_time = timesleep.time()

    while True:
        # Check if the job is completed
        if str(slurm_job_id) in slurmClient.list_completed_jobs():
            return  # Job is complete, exit the function

        # Check if we've hit the timeout
        elapsed_time = timesleep.time() - start_time
        if elapsed_time > timeout:
            raise TimeoutError(
                f"Job {slurm_job_id} not found in Slurm Accounting within {timeout} seconds.")

        # Wait for the next interval before checking again
        timesleep.sleep(interval)


def get_project_name_ids(conn, parent_id):
    """Get formatted project name/ID strings for a given dataset.

    Args:
        conn: OMERO BlitzGateway connection.
        parent_id: Dataset ID to find parent projects for.

    Returns:
        list: Formatted strings of "ID: Name" for each project.
    """
    # Note different implementation XD
    # Call it 'legacy code', at version 1 already ;)
    projects = [rstring('%d: %s' % (d.id, d.getName()))
                for d in conn.getObjects(constants.transfer.DATA_TYPE_PROJECT,
                                         opts={'dataset': parent_id})]
    logger.debug(projects)
    return projects


def get_dataset_name_ids(conn, parent_id):
    """Get formatted dataset name/ID strings for given dataset IDs.

    Args:
        conn: OMERO BlitzGateway connection.
        parent_id: Dataset ID to retrieve information for.

    Returns:
        list: Formatted strings of "ID: Name" for each dataset.
    """
    dataset = [rstring('%d: %s' % (d.id, d.getName()))
               for d in conn.getObjects(constants.transfer.DATA_TYPE_DATASET,
                                        [parent_id])]
    logger.debug(dataset)
    return dataset


def get_plate_name_ids(conn, parent_id):
    """Get formatted plate name/ID strings for given plate IDs.

    Args:
        conn: OMERO BlitzGateway connection.
        parent_id: Plate ID to retrieve information for.

    Returns:
        list: Formatted strings of "ID: Name" for each plate.
    """
    plates = [rstring('%d: %s' % (d.id, d.getName()))
              for d in conn.getObjects(constants.transfer.DATA_TYPE_PLATE,
                                       [parent_id])]
    logger.debug(plates)
    return plates


def createFileName(client: omscripts.client, conn: BlitzGateway,
                   wf_id: UUID) -> str:
    """Generate a unique filename for workflow data transfer.

    Creates a compact folder name with a BIOMERO prefix and workflow UUID.

    Args:
        client: OMERO script client for parameter access.
        conn: OMERO BlitzGateway connection.
        wf_id: Workflow UUID for filename uniqueness.

    Returns:
        str: Generated filename in the form ``biomero_<uuid>``.

    """
    full_filename = f"biomero_{wf_id}"
    logger.debug("Filename: " + full_filename)
    return full_filename


if __name__ == '__main__':
    # Some defaults from OMERO; don't feel like reading ice files.
    # Retrieve the value of the OMERODIR environment variable
    OMERODIR = os.environ.get('OMERODIR', '/opt/omero/server/OMERO.server')
    LOGDIR = os.path.join(OMERODIR, 'var', 'log')
    LOGFORMAT = "%(asctime)s %(levelname)-5.5s [%(name)40s] " \
                "[%(process)d] (%(threadName)-10s) %(message)s"
    # Added the process id
    LOGSIZE = 500000000
    LOGNUM = 9
    log_filename = 'biomero.log'
    # Create a stream handler with INFO level (for OMERO.web output)
    stream_handler = logging.StreamHandler(sys.stdout)
    stream_handler.setLevel(logging.INFO)
    # Create DEBUG logging to rotating logfile at var/log
    logging.basicConfig(level=logging.DEBUG,
                        format=LOGFORMAT,
                        handlers=[
                            stream_handler,
                            logging.handlers.RotatingFileHandler(
                                os.path.join(LOGDIR, log_filename),
                                maxBytes=LOGSIZE,
                                backupCount=LOGNUM)
                        ])

    # Silence some of the DEBUG - Extended for cleaner BIOMERO logs
    logging.getLogger('omero.gateway.utils').setLevel(logging.WARNING)
    logging.getLogger('omero.gateway').setLevel(
        logging.WARNING)  # Silences proxy creation spam
    logging.getLogger('omero.client').setLevel(logging.WARNING)
    logging.getLogger('paramiko.transport').setLevel(logging.WARNING)
    logging.getLogger('paramiko.sftp').setLevel(logging.WARNING)
    logging.getLogger('urllib3').setLevel(logging.WARNING)
    logging.getLogger('requests').setLevel(logging.WARNING)
    logging.getLogger('requests_cache').setLevel(logging.WARNING)  # Cache logs
    logging.getLogger('requests-cache').setLevel(logging.WARNING)  # Alt naming
    logging.getLogger('requests_cache.core').setLevel(
        logging.WARNING)  # Core module
    logging.getLogger('requests_cache.backends').setLevel(logging.WARNING)
    logging.getLogger('requests_cache.backends.base').setLevel(logging.WARNING)
    logging.getLogger('requests_cache.backends.sqlite').setLevel(
        logging.WARNING)
    logging.getLogger('requests_cache.policy').setLevel(logging.WARNING)
    logging.getLogger('requests_cache.policy.actions').setLevel(
        logging.WARNING)
    logging.getLogger('invoke').setLevel(logging.WARNING)
    logging.getLogger('fabric').setLevel(logging.WARNING)  # SSH operations
    logging.getLogger('Ice').setLevel(logging.ERROR)
    logging.getLogger('ZeroC').setLevel(logging.ERROR)

    try:
        runScript()
    except Exception as start_error:
        # A start that fails because the cluster cannot be reached is a
        # change event: the next status read makes a fresh check.
        # (core before the cluster check has no such helper; remove the
        # guard when the minimum core has biomero#190)
        if (cluster_unreachable(start_error)
                and hasattr(SlurmClient, "mark_cluster_check_stale")):
            SlurmClient.mark_cluster_check_stale(
                "a workflow start could not reach the cluster")
        raise
