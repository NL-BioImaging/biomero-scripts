#!/usr/bin/env python
# -*- coding: utf-8 -*-
#
# Original work Copyright (C) 2014 University of Dundee
#                                   & Open Microscopy Environment.
#                    All Rights Reserved.
# Modified work Copyright 2022 Torec Luik, Amsterdam UMC
# Licensed under the GNU General Public License version 2; see LICENSE.

"""
BIOMERO SLURM Results Import Script

This script handles the import of completed workflow results from SLURM
clusters back into OMERO with flexible organization options and metadata
preservation.

Key Features:
- Import results from completed SLURM jobs
- Flexible result organization (attach to original data, new datasets, etc.)  
- Support for multiple file formats (TIFF, OME-TIFF, PNG)
- CSV data import as OMERO tables
- Metadata preservation and linking
- Configurable naming and dataset organization
- Comprehensive error handling and logging
- Automatic workflow UUID extraction from SLURM logs

NEW: Importer-Only Dataset Import Workflow:
- Dataset imports: Requires biomero-importer and IMPORTER_ENABLED=true
- CSV tables: Direct OMERO table import
- File attachments, zip uploads: Standard attachment workflows
- Script will fail if dataset import is requested but importer is not enabled/available

Workflow ID Handling:
- If workflow_id is provided and valid: Uses provided UUID
- If not provided or invalid: Automatically extracts from SLURM log file 
- Final fallback: Generates random UUID
- UUIDs enable proper metadata linking and workflow tracking

Import Options:
- Attach results to original images as attachments
- Create new datasets with custom naming
- Import into parent dataset/plate structure  
- Convert CSV files to OMERO tables
- Rename imported images with custom patterns

File Support:
- Images: TIFF, OME-TIFF, PNG formats (importer-enabled for dataset imports)
- Tables: CSV files converted to OMERO.tables
- Metadata: Preserved through import process and exported to CSV for importer

CLEANUP BEHAVIOR:
When cleanup is enabled, this script removes:
- SLURM server: Original job results directory, temporary zip files, job logs
- Local: Temporary files from zip operations (if any were created). The staged
  results zip is removed from local temporary storage right after it is copied
  into ``.analyzed``, whether or not cleanup is enabled.
- Permanent storage: The bulk ``{job_id}_out.zip`` is deleted from the ``.analyzed``
  directory once import completes **unless** it was attached to OMERO (in which case
  OMERO may reference the file directly via an in-place symlink and it must remain).

OUTPUTS:
- Message: concise summary of the import.
- Workflow_UUID: the workflow the results belong to.
- Results_Path: the ``.analyzed/uuid/timestamp`` folder that was imported from;
  SLURM_Run_Workflow.py uses it to remove the transfer input markers afterwards.

PERMANENT STORAGE (otherwise preserved):
- Permanent storage: .analyzed/uuid/timestamp/ directories and extracted contents
- Complete workflow preservation: images, CSVs, metadata, logs, analysis results
- Enables both data preservation and biomero-importer access to image files
- This is completely separate from temporary SLURM files

This script is typically called automatically by SLURM_Run_Workflow.py
but can be used standalone for manual result importing.

Authors: Torec Luik, OMERO Team
Institution: Amsterdam UMC, University of Dundee
License: GNU GPL version 2 (see LICENSE)
"""

import csv
import difflib
import errno
import fnmatch
import glob
import json
import logging
import os
import re
import shutil
import stat
import sys
import tempfile
import time
import uuid
import zipfile
from contextlib import contextmanager, ExitStack
from datetime import datetime
from pathlib import Path, PurePosixPath
from typing import Any, Dict, List, Optional, Tuple, Union
from pydantic import ValidationError
from uuid import UUID

import omero
import omero.gateway
from omero import scripts
from omero.constants.namespaces import NSCREATED
from omero.gateway import BlitzGateway
from omero.rtypes import rlong, rstring, robject, unwrap, wrap
from omero_metadata.populate import ParsingContext
import ezomero

from biomero import SlurmClient, constants
from biomero.metadata_views import (
    format_large_field_reference, render_workflow_metadata)
from biomero_schema.imports import (
    IMPORT_STORAGE_FILENAME,
    IMPORT_STORAGE_FULL,
    IMPORT_STORAGE_SCHEMA,
    IMPORT_STORAGE_SHALLOW,
    parse_import_storage_record,
)
from biomero_schema.zarr import (
    SHALLOW_COLLECTION_MANIFEST,
    SHALLOW_COLLECTION_NAMESPACE,
    ShallowManifest,
)
from biomero_shallower.discovery import (
    discover_ngff_nodes,
    find_returned_zarr_stores,
)
from biomero_shallower.ngff import PixelIdentityError, node_directory
try:
    from omero_upload import upload_ln_s
    INPLACE_ATTACHMENTS_AVAILABLE = True
except ImportError:
    INPLACE_ATTACHMENTS_AVAILABLE = False

USE_INPLACE_ATTACHMENTS = os.getenv("USE_INPLACE_ATTACHMENTS", "true").lower() == "true"

logger = logging.getLogger(__name__)

# BIOMERO's result folder under the group folder; configurability is tracked
# in NL-BIOMERO#111.
RESULTS_FOLDER = ".analyzed"
RESULTS_RETRIEVED_MARKER = ".biomero-results-retrieved.json"
RESULT_IMPORT_STATE = ".biomero-result-import.json"
# A resumed extraction writes the members again that were written this close
# to the newest one: their content may not have reached the storage.
RESUME_REWRITE_WINDOW_SECONDS = 60
IMPORT_POLL_TIMEOUT_SECONDS = 24 * 60 * 60
IMPORT_POLL_INTERVAL_SECONDS = 5
IMPORT_POLL_BACKOFF_AFTER_SECONDS = 60
IMPORT_POLL_MAX_INTERVAL_SECONDS = 60
SCRIPT_CLIENT_KEEPALIVE_SECONDS = 60


def enable_script_client_keepalive(
    client,
    seconds: int = SCRIPT_CLIENT_KEEPALIVE_SECONDS,
) -> None:
    """Keep the OMERO script session alive during long local I/O stages."""
    client.enableKeepAlive(seconds)
    logger.info(
        "Enabled OMERO script-client keepalive every %s seconds", seconds)

# OMERO processors download only the selected script into an isolated working
# directory. Keep this integration self-contained for remote workers.
def matches_roi_label_output(path, pattern):
    if not pattern or not pattern.strip():
        return False
    normalized = str(path).replace(chr(92), "/")
    pattern = pattern.strip()
    return (fnmatch.fnmatchcase(os.path.basename(normalized), pattern)
            or fnmatch.fnmatchcase(normalized, pattern))


ROI_LABEL_NAME_HINTS = ("mask", "label", "segment", "instance", "prediction")


def select_roi_image_pairs(image_candidates, pattern=""):
    """Select label/source pairs explicitly or by conservative best effort."""
    candidates = []
    seen = set()
    for candidate in image_candidates or []:
        result_id, source_id = int(candidate[0]), int(candidate[1])
        result_name = str(candidate[2]) if len(candidate) > 2 else ""
        source_name = str(candidate[3]) if len(candidate) > 3 else ""
        key = (result_id, source_id)
        if key not in seen:
            candidates.append((result_id, source_id, result_name, source_name))
            seen.add(key)

    if pattern and pattern.strip():
        return ([(result_id, source_id)
                 for result_id, source_id, result_name, _ in candidates
                 if matches_roi_label_output(result_name, pattern)], 0)

    grouped = {}
    for candidate in candidates:
        grouped.setdefault(candidate[1], []).append(candidate)

    selected = []
    ambiguous_sources = 0
    for source_candidates in grouped.values():
        if len(source_candidates) == 1:
            selected.append(source_candidates[0][:2])
            continue

        hinted = []
        for candidate in source_candidates:
            result_name = os.path.basename(candidate[2]).lower()
            source_stem = os.path.basename(candidate[3]).lower()
            while os.path.splitext(source_stem)[1] in (
                    ".tif", ".tiff", ".ome", ".png", ".zarr"):
                source_stem = os.path.splitext(source_stem)[0]
            distinguishing_name = result_name.replace(source_stem, "")
            if any(hint in distinguishing_name
                   for hint in ROI_LABEL_NAME_HINTS):
                hinted.append(candidate[:2])
        if hinted:
            selected.extend(hinted)
        else:
            ambiguous_sources += 1

    return selected, ambiguous_sources


def _get_roi_script_capability(script_service):
    matches = [script for script in script_service.getScripts()
               if unwrap(script.getName()) == constants.LABELS_TO_ROIS_SCRIPT]
    if not matches:
        return {"available": False,
                "reason": "The Labels2Rois utility script is not installed."}
    return {"available": True, "script_id": int(unwrap(matches[0].id))}


def execute_roi_postprocessing(client: Any,
                               script_service: Any,
                               image_pairs: List[Tuple[int, int]],
                               roi_shape: str = "Polygon",
                               roi_label_pattern: str = "",
                               delete_label_images: bool = False,
                               roi_name_prefix: str = "",
                               roi_color: str = "",
                               clear_existing_rois: bool = False,
                               clear_roi_filter: str = "") -> Dict[str, Any]:
    """Run Labels2Rois with exact imported-label/source-image ID pairs.

    Args:
        client (Any): OMERO script client.
        script_service (Any): OMERO script service.
        image_pairs (List[Tuple[int, int]]): Imported label image ID and the
            source image ID it belongs to.
        roi_shape (str): "Polygon" or "Mask".
        roi_label_pattern (str): Pattern selecting the label images.
        delete_label_images (bool): Delete the label images afterwards.
        roi_name_prefix (str): Prefix of the created ROI names.
        roi_color (str): ``#RRGGBB`` color of the ROIs; empty for the default.
        clear_existing_rois (bool): Clear existing ROIs first.
        clear_roi_filter (str): Filter for the existing ROIs to clear.

    Returns:
        Dict[str, Any]: The ``status`` ("skipped" or "completed") and a
        ``message``; "completed" also has the number of ``pairs``.

    Raises:
        ValueError: If the ROI shape is not Polygon or Mask.
    """
    pairs, ambiguous_sources = select_roi_image_pairs(
        image_pairs, roi_label_pattern)
    if not pairs:
        return {"status": "skipped",
                "message": (
                    "No unambiguous label images could be selected "
                    "automatically; imported results were preserved.")}
    if roi_shape not in ("Polygon", "Mask"):
        raise ValueError("ROI shape must be Polygon or Mask")
    capability = _get_roi_script_capability(script_service)
    if not capability["available"]:
        return {"status": "skipped", "message": capability["reason"]}

    from omero.rtypes import rbool, rlist, rlong
    roi_inputs = {
        "Mapping_Mode": rstring("Explicit Image IDs"),
        "Label_Image_IDs": rlist([rlong(label) for label, _ in pairs]),
        "Target_Image_IDs": rlist([rlong(target) for _, target in pairs]),
        "ROI_type": rstring(roi_shape),
        constants.results.ROI_NAME_PREFIX: rstring(roi_name_prefix),
        constants.results.ROI_COLOR: rstring(roi_color),
        "Clear_Existing_ROIs": rbool(clear_existing_rois),
        "Clear_ROI_Filter": rstring(clear_roi_filter),
        "Delete_Label_Image": rbool(delete_label_images),
    }
    process = script_service.runScript(
        capability["script_id"], roi_inputs, None)
    try:
        callback = scripts.ProcessCallbackI(client, process)
        try:
            while not callback.block(1000):
                pass
        finally:
            callback.close()
        results = process.getResults(0) or {}
        job = process.getJob()
        status_id = (int(unwrap(job.getStatus().getId()))
                     if job is not None else None)
        returned_message = unwrap(
            results.get(constants.results.MESSAGE_OUTPUT))
        message = str(returned_message or "ROI postprocessing completed")
        if status_id in (6, 9) or message.startswith("FAILED:"):
            raise RuntimeError(
                message if returned_message else
                f"Labels2Rois failed with OMERO job status {status_id}")
        if ambiguous_sources:
            message += (f"; skipped {ambiguous_sources} source image(s) "
                        "with ambiguous result images")
        return {"status": "completed", "message": message,
                "pairs": len(pairs)}
    finally:
        process.close(False)

# Check if importer is enabled via environment variable
IMPORTER_ENABLED = os.getenv("IMPORTER_ENABLED", "false").lower() == "true"
SHALLOW_ZARR_ENABLED = (
    os.getenv(constants.slurm_env.BIOMERO_SHALLOW_ZARR, "false").lower() == "true"
)
UUID_PATTERN = r'^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$'

try:
    from biomero_importer.utils.ingest_tracker import (
        initialize_ingest_tracker,
        log_ingestion_step,
        STAGE_NEW_ORDER,
        _mask_url,
        IngestionTracking,
        get_ingest_tracker,
        STAGE_IMPORTED,
        STAGE_INGEST_FAILED,
        STAGE_INGEST_STARTED
    )
    IMPORTER_AVAILABLE = True
except ImportError:
    IMPORTER_AVAILABLE = False
    def _mask_url(url): return url  # Fallback function if import fails

# Check both environment setting and module availability
if IMPORTER_ENABLED and not IMPORTER_AVAILABLE:
    logger.error(
        "IMPORTER_ENABLED is true but biomero-importer module is not available")
    raise RuntimeError(
        "IMPORTER_ENABLED is true but biomero-importer is not installed or available")

if not IMPORTER_ENABLED:
    logger.warning(
        "IMPORTER_ENABLED is false - dataset imports will not be supported")

IMPORTER_ORDER_API_AVAILABLE = False
SHALLOW_ZARR_OPERATION_AVAILABLE = False
if IMPORTER_ENABLED and SHALLOW_ZARR_ENABLED:
    try:
        from biomero_importer import (
            get_importer_capabilities,
            submit_import_order,
        )
        from biomero_schema.imports import (
            SHALLOW_ZARR_OPERATION,
            ImportOptionsEnvelope,
            ShallowZarrImportOperation,
        )
        IMPORTER_ORDER_API_AVAILABLE = True
        SHALLOW_ZARR_OPERATION_AVAILABLE = (
            SHALLOW_ZARR_OPERATION
            in get_importer_capabilities().get("lifecycleOperations", ())
        )
        if not SHALLOW_ZARR_OPERATION_AVAILABLE:
            logger.warning(
                "BIOMERO_SHALLOW_ZARR is enabled, but the importer does not "
                f"advertise the {SHALLOW_ZARR_OPERATION} lifecycle operation; "
                "legacy full-result imports remain active")
    except ImportError as exc:
        logger.warning(
            "BIOMERO_SHALLOW_ZARR is enabled, but the importer lifecycle API "
            "is unavailable; legacy full-result imports remain active: %s",
            exc,
        )

# Version constant for easy version management
VERSION = "2.10.0b11"


def load_canonical_input_snapshot(slurm_client: SlurmClient,
                                  workflow_id: Union[str, UUID]
                                  ) -> Optional[Any]:
    """Resolve the exact workflow input snapshot from workflow tracking.

    Args:
        slurm_client (SlurmClient): Active SLURM client, whose tracker holds
            the snapshot.
        workflow_id (Union[str, UUID]): Workflow whose inputs to resolve.

    Returns:
        Optional[Any]: The workflow's ``CanonicalInputManifest``, with the
        executed workflow's output policy when it is unambiguous; None when
        tracking is disabled or the snapshot is missing, corrupt or
        unreadable (the caller then matches on the returned pixel identity).
    """
    workflow_id = UUID(str(workflow_id))
    if not slurm_client.track_workflows:
        logger.info(
            "Workflow tracking is disabled for %s; canonical matching must "
            "fall back to the returned pixel identity",
            workflow_id,
        )
        return None
    tracker = slurm_client.workflowTracker
    try:
        manifest = tracker.get_canonical_input_manifest(
            workflow_id
        )
    # ValidationError subclasses ValueError, so it must be caught first.
    except ValidationError as exc:
        logger.warning(
            f"Canonical input snapshot for workflow {workflow_id} is "
            "corrupt; falling back to the returned pixel identity and full "
            f"results: {exc}"
        )
        return None
    except ValueError as exc:
        # The tracker raises ValueError when no snapshot was recorded.
        logger.info(
            "No tracked canonical input snapshot for workflow %s; canonical "
            "matching must fall back to the returned pixel identity: %s",
            workflow_id,
            exc,
        )
        return None
    except Exception as exc:
        logger.warning(
            f"Canonical input snapshot lookup failed for workflow "
            f"{workflow_id}; falling back to the returned pixel identity and "
            f"full results: {exc}"
        )
        return None
    try:
        workflow = tracker.repository.get(workflow_id)
        tasks = [tracker.repository.get(task_id) for task_id in workflow.tasks]
        analyses = [task for task in tasks
                    if task.job_ids and isinstance(
                        task.params.get(constants.launcher_params.OUTPUT_SETTINGS),
                        dict)]
        if len(analyses) == 1:
            task = analyses[0]
            settings = task.params[constants.launcher_params.OUTPUT_SETTINGS]
            return manifest.model_copy(update={
                "original_pixels_not_required": (
                    settings.get("original_pixels_not_required") is True),
                "workflow_name": task.task_name,
                "workflow_version": task.task_version,
            })
    except (AttributeError, KeyError, ValueError) as exc:
        logger.info(
            "No unambiguous executed workflow output policy for workflow "
            f"{workflow_id}; using the snapshot without it: {exc}")
    return manifest


def shallow_remote_results(slurm_client, data_path, workflow_id, omero_conn=None):
    """Administrator-only filesystem stage before result archiving."""
    if not (getattr(slurm_client, "remote_shallow_zarr", False)
            and IMPORTER_ENABLED and SHALLOW_ZARR_ENABLED):
        remote_shallow = getattr(slurm_client, "remote_shallow_zarr", False)
        logger.debug(
            f"Remote shallowing not used for workflow {workflow_id}: "
            f"remote_shallow_zarr={remote_shallow}, "
            f"importer={IMPORTER_ENABLED}, "
            f"BIOMERO_SHALLOW_ZARR={SHALLOW_ZARR_ENABLED}")
        return None
    if not (IMPORTER_ORDER_API_AVAILABLE and SHALLOW_ZARR_OPERATION_AVAILABLE):
        logger.warning(
            f"Remote shallowing is enabled but not run for workflow "
            f"{workflow_id}: importer order API={IMPORTER_ORDER_API_AVAILABLE}"
            f", shallow operation available="
            f"{SHALLOW_ZARR_OPERATION_AVAILABLE}; results stay full")
        return None
    canonical = load_canonical_input_snapshot(slurm_client, workflow_id)
    if canonical is None or not canonical.inputs:
        logger.info(
            f"No canonical snapshot for workflow {workflow_id}; remote "
            "shallowing skipped, results stay full")
        return None
    # The helper image Slurm Init installed comes from the installed
    # shallower; core runs the image it is given. A missing image therefore
    # warns twice by design: once in the Run Workflow preflight and once here.
    from biomero.remote_shallower import resolve_helper_image
    shallower_image = resolve_helper_image()
    if shallower_image is None:
        return None
    logger.info(f"Remote shallowing on Slurm requested for workflow "
                f"{workflow_id} in {data_path} with helper image "
                f"{shallower_image}")
    kwargs = {}
    if omero_conn is not None:
        def heartbeat():
            if omero_conn.keepAlive() is False:
                raise RuntimeError('OMERO connection is no longer active')
        kwargs['heartbeat'] = heartbeat
    return slurm_client.shallow_results_on_slurm(
        data_path, workflow_id, canonical, helper_image=shallower_image,
        **kwargs)


def build_shallow_import_options(canonical_inputs, client=None, remote_receipts=()):
    """Build an importer-owned shallow operation or preserve legacy import."""
    if not (IMPORTER_ENABLED and SHALLOW_ZARR_ENABLED):
        logger.debug(
            "Shallow Zarr importer operation not requested: "
            f"importer={IMPORTER_ENABLED}, "
            f"BIOMERO_SHALLOW_ZARR={SHALLOW_ZARR_ENABLED}")
        return None
    if not (IMPORTER_ORDER_API_AVAILABLE and SHALLOW_ZARR_OPERATION_AVAILABLE):
        logger.warning(
            "Shallow Zarr is enabled but the importer operation is not "
            f"requested: importer order API={IMPORTER_ORDER_API_AVAILABLE}, "
            f"shallow operation available={SHALLOW_ZARR_OPERATION_AVAILABLE}; "
            "importing full results")
        return None
    if canonical_inputs is None or not canonical_inputs.inputs:
        logger.info(
            "Shallow Zarr importer operation not requested: no canonical "
            "workflow input snapshot is available; importing full results"
        )
        return None
    import_plate_preview = bool(unwrap(client.getInput(
        constants.results.IMPORT_PLATE_LABEL_PREVIEW
    ))) if client else False
    plate_label_name = (unwrap(client.getInput(
        constants.results.PLATE_LABEL_PREVIEW_NAME
    )) or "").strip() if client else ""
    extra = {"remoteReceipts": remote_receipts} if remote_receipts else {}
    operation = ShallowZarrImportOperation(
        canonicalInputs=canonical_inputs,
        importImageLabelViews=True,
        importPlateLabelPreview=import_plate_preview,
        plateLabelName=(plate_label_name or None),
        **extra,
    )
    envelope = ImportOptionsEnvelope(operations=(operation,))
    logger.info(
        "Prepared importer-owned %s operation for workflow %s with %s "
        "canonical input record(s)",
        operation.kind,
        canonical_inputs.workflow_id,
        len(canonical_inputs.inputs),
    )
    return envelope.to_dict()


def select_lifecycle_import_paths(results_path):
    """Keep regular images and only the outermost returned Zarr stores."""
    candidates = [Path(path) for path in find_supported_image_paths(results_path)]
    zarrs = [
        path.resolve() for path in candidates
        if path.is_dir() and path.name.lower().endswith(".zarr")
    ]
    outermost = {
        path for path in zarrs
        if not any(path != parent and path.is_relative_to(parent)
                   for parent in zarrs)
    }
    selected = []
    for candidate in candidates:
        resolved = candidate.resolve()
        if resolved in zarrs and resolved not in outermost:
            continue
        if any(resolved != root and resolved.is_relative_to(root)
               for root in outermost):
            continue
        selected.append(str(candidate))
    return selected


def get_images_by_ids(conn, image_ids):
    """Load OMERO Images without issuing an invalid empty IN query."""
    normalized_ids = [int(image_id) for image_id in (image_ids or [])]
    if not normalized_ids:
        return []
    return [
        image for image in conn.getObjects("Image", ids=normalized_ids)
        if image
    ]


def load_group_mappings(config_file_path=None, group_mappings_file_path=None):
    """Load legacy and dedicated group mappings with dedicated values winning.

    Both files are optional. The legacy file stores mappings under its
    ``group_mappings`` key, while the dedicated file contains the mapping
    object directly. Invalid or non-object sources are ignored independently
    so one valid source remains usable.
    """
    config_file_path = config_file_path or os.getenv(
        'OMERO_BIOMERO_CONFIG_FILE',
        '/opt/omero/server/biomero-config.json',
    )
    group_mappings_file_path = group_mappings_file_path or os.getenv(
        'OMERO_BIOMERO_GROUP_MAPPINGS_FILE',
        '/opt/omero/server/group-mappings.json',
    )

    def load_json_object(path):
        if not path or not os.path.exists(path):
            return {}
        try:
            with open(path, 'r', encoding='utf-8') as json_file:
                data = json.load(json_file)
            return data if isinstance(data, dict) else {}
        except (OSError, ValueError):
            logger.warning(
                "Could not load group mappings from %s",
                path,
                exc_info=True,
            )
            return {}

    legacy_config = load_json_object(config_file_path)
    legacy_mappings = legacy_config.get('group_mappings', {})
    if not isinstance(legacy_mappings, dict):
        legacy_mappings = {}

    dedicated_mappings = load_json_object(group_mappings_file_path)
    merged_mappings = legacy_mappings.copy()
    merged_mappings.update(dedicated_mappings)
    return merged_mappings


OBJECT_TYPES = (
    'Plate',
    'Screen',
    'Dataset',
    'Project',
    'Image',
)

_LOGFILE_PATH_PATTERN_GROUP = "DATA_PATH"
_LOGFILE_PATH_PATTERN = "Running [\w-]+? Job w\/ .+? \| .+? \| (?P<DATA_PATH>.+?) \|.*"
SUPPORTED_IMAGE_EXTENSIONS = [
    # TIFF formats
    '.tif', '.tiff', '.ome.tif', '.ome.tiff',
    # Common formats
    '.png', '.jpg', '.jpeg', '.gif', '.bmp',
    # Microscopy formats
    '.lsm', '.czi', '.nd2', '.oib', '.oif', '.vsi', '.scn',
    '.svs', '.ims', '.lif', '.pic', '.flex', '.zvi',
    # Zarr and OME formats
    '.zarr', '.ome.zarr',
    # Other scientific formats
    '.dm3', '.dm4', '.ser', '.img', '.hdr', '.sdt',
    '.psd', '.fits', '.dcm', '.dicom',
    # Multi-page formats
    '.stk', '.lei', '.mrc', '.rec', '.st',
    # Proprietary formats
    '.mvd2', '.afi', '.exp', '.ipw', '.raw',
    '.nrrd', '.nhdr', '.am', '.amiramesh',
    # Video formats that Bio-Formats supports
    '.avi', '.mov', '.flv', '.swf'
]
SUPPORTED_TABLE_EXTENSIONS = ['.csv']

# Importer integration configuration - use importer APIs instead of env vars
if IMPORTER_ENABLED:
    try:
        from biomero_importer.utils.initialize import load_settings
        IMPORTER_CONFIG = load_settings(
            "/opt/omero/server/config-importer/settings.yml")
    except (ImportError, Exception):
        IMPORTER_CONFIG = None
else:
    IMPORTER_CONFIG = None


def find_supported_image_paths(base_path: str, recursive: bool = True) -> List[str]:
    """Find all supported image files and directories (e.g., ZARR) in a path.
    
    Some image formats like ZARR are stored as directories, while others are files.
    This function handles both cases for any supported extension.
    
    Args:
        base_path: Base directory to search.
        recursive: Whether to search recursively. Defaults to True.
        
    Returns:
        List of paths to supported image files and directories.
    """
    image_paths = []
    supported_extensions = tuple(
        extension.lower() for extension in SUPPORTED_IMAGE_EXTENSIONS
    )
    logger.debug(f"Scanning for image files in: {base_path}")
    checked_paths = 0

    if not recursive:
        paths = sorted(glob.glob(os.path.join(base_path, "*")))
        checked_paths = len(paths)
        for path in paths:
            if (
                path.lower().endswith(supported_extensions)
                and (os.path.isfile(path) or os.path.isdir(path))
            ):
                logger.debug(f"Found supported image: {path}")
                image_paths.append(path)
    else:
        # Zarr stores can contain hundreds of thousands of chunks and nested
        # label arrays. Treat the outermost store as one image result and do
        # not enumerate its implementation details. Other supported formats
        # remain recursively discoverable anywhere outside a Zarr store.
        for root, dirs, files in os.walk(base_path):
            dirs.sort()
            files.sort()

            retained_dirs = []
            for name in dirs:
                path = os.path.join(root, name)
                checked_paths += 1
                if name.lower().endswith(".zarr"):
                    logger.debug(f"Found supported image: {path}")
                    image_paths.append(path)
                    continue
                if name.lower().endswith(supported_extensions):
                    logger.debug(f"Found supported image: {path}")
                    image_paths.append(path)
                retained_dirs.append(name)
            dirs[:] = retained_dirs

            for name in files:
                checked_paths += 1
                if name.lower().endswith(supported_extensions):
                    path = os.path.join(root, name)
                    logger.debug(f"Found supported image: {path}")
                    image_paths.append(path)

    logger.debug(f"Found {checked_paths} total paths to check")
    
    logger.info(f"Found {len(image_paths)} supported image files/directories in {base_path}")            
    return image_paths


def find_label_zarr_paths(base_path: str) -> List[str]:
    """Find the label images of returned OME-Zarr stores from their metadata.

    Finds the outermost ``*.zarr`` stores without walking their chunks, then
    reads the labels a single image declares in its metadata (``.zattrs`` on
    Zarr v2, ``zarr.json`` on v3), ``<store>/labels/<name>``. Paths and
    metadata are not changed.

    Args:
        base_path (str): Base directory to search for Zarr stores.

    Returns:
        List[str]: Paths to the label image directories.
    """
    logger.debug(f"Scanning for label zarr directories in: {base_path}")
    label_zarrs = []
    for store in find_returned_zarr_stores(base_path):
        label_zarrs.extend(find_store_label_paths(store))
    logger.info(f"Found {len(label_zarrs)} label zarr directories in {base_path}")
    return label_zarrs


def find_store_label_paths(store: Path) -> List[str]:
    """Find the label images of a single-image OME-Zarr store.

    Uses the image or Plate structure the store declares, read by
    BIOMERO.shallower's ``discover_ngff_nodes``. That reader is strict: it
    rejects metadata it cannot interpret exactly, such as a labels group
    without a ``labels`` list or consolidated Zarr v3 metadata. Such a store
    falls back to listing ``<store>/labels``, as label discovery did before it
    read the metadata, so a single image keeps its labels.

    The labels of Plate fields are left out: ``Import_Only_Labels`` would
    replace the Plate import with one label image per field, which the
    importer cannot place in the Screen destination (see
    NL-BioImaging/biomero-scripts#149).

    Args:
        store (Path): The store directory.

    Returns:
        List[str]: Paths to the label image directories of the store.
    """
    try:
        ngff_nodes = discover_ngff_nodes(store)
    except PixelIdentityError as exc:
        logger.warning(
            f"Cannot read the OME-Zarr structure of {store}: {exc}. Looking "
            f"for label images in {store / 'labels'} only")
        return list_label_directories(store)
    # The importer recognizes Zarr through the containing *.zarr path.
    # Renaming internal nodes breaks NGFF and RO-Crate references, even when
    # pixel data is unchanged, so label paths are returned as they are.
    label_nodes = [node for node in ngff_nodes if node.role == "label"]
    image_label_nodes = [
        node for node in label_nodes if node.parent_image_node_path == "."]
    plate_field_label_count = len(label_nodes) - len(image_label_nodes)
    if plate_field_label_count:
        logger.info(
            f"Not importing {plate_field_label_count} label image(s) of "
            f"Plate fields in {store}: the Plate itself is imported instead")
    label_paths = [
        str(node_directory(store, node.node_path))
        for node in image_label_nodes
    ]
    for label_path in label_paths:
        logger.debug(f"Found label zarr: {label_path}")
    return label_paths


def list_label_directories(store: Path) -> List[str]:
    """List the Zarr directories in ``<store>/labels`` without its labels list.

    Args:
        store (Path): The store directory.

    Returns:
        List[str]: Paths to the subdirectories of ``<store>/labels`` that
            have Zarr metadata (``.zattrs``, ``.zgroup`` or ``zarr.json``).
    """
    labels_dir = store / "labels"
    if not labels_dir.is_dir():
        return []
    label_paths = []
    for candidate in sorted(labels_dir.iterdir()):
        has_zarr_metadata = any(
            (candidate / name).exists()
            for name in (".zattrs", ".zgroup", "zarr.json"))
        if candidate.is_dir() and has_zarr_metadata:
            logger.debug(f"Found label zarr: {candidate}")
            label_paths.append(str(candidate))
    return label_paths


def getOriginalFilename(name: str) -> str:
    """Extract original filename from processed file path.

    Extracts the base filename from a processed file path by removing workflow
    processing suffixes. Handles zarr directories and regular files.

    Args:
        name: Path/name of processed file.

    Returns:
        Original filename if pattern matches, otherwise input name.

    Examples:
        >>> getOriginalFilename("/../../Cells Apoptotic.png_merged_z01_t01.tiff")
        "Cells Apoptotic.png"
        >>> getOriginalFilename("/out/Cell-Granules.tif.zarr")
        "Cell-Granules.tif"
    """
    # Handle zarr directories - extract original filename by removing .zarr extension
    if name.endswith('.zarr'):
        basename = os.path.basename(name)
        # Remove .zarr extension to get original filename
        return basename.replace('.zarr', '')
    
    # Handle standard processed files (original logic for backward compatibility)
    match = re.match(pattern=".+\/(.+\.[A-Za-z]+).+\.[tiff|png]", string=name)
    if match:
        return match.group(1)

    return name


def saveCSVToOmeroAsTable(
    conn: BlitzGateway,
    folder: str,
    client: Any,
    data_type: str,
    object_id: int,
    wf_id: Optional[str] = None
) -> str:
    """Save CSV files from folder to OMERO as OMERO.tables.

    Searches for CSV files in the specified folder and converts them to
    OMERO.tables attached to the specified OMERO object. Falls back to
    file attachments if table creation fails.

    Args:
        conn: OMERO BlitzGateway connection.
        folder: Path to folder containing CSV files.
        client: OMERO script client for job ID access.
        data_type: Type of OMERO object ('Dataset', 'Plate', etc.).
        object_id: ID of OMERO object to attach tables to.
        wf_id: Workflow ID for metadata. Defaults to None.

    Returns:
        Status message describing import results.
    """
    message = ""

    # Get a list of all CSV files in the folder
    all_files = glob.iglob(folder+'**/**', recursive=True)
    csv_files = [f for f in all_files if os.path.isfile(f)
                 and any(f.endswith(ext) for ext in SUPPORTED_TABLE_EXTENSIONS)]
    logger.info(f"Found the following table files in {folder}: {csv_files}")
    # namespace = NSCREATED + "/BIOMERO/SLURM_GET_RESULTS"
    job_id = unwrap(client.getInput(
        constants.results.OUTPUT_SLURM_JOB_ID)).strip()

    if not csv_files:
        return "No table files found in the folder."

    for csv_file in csv_files:
        try:
            # We use the omero-metadata plugin to populate a table
            # See https://pypi.org/project/omero-metadata/
            # It has ways to automatically detect types based on column names
            # or a "# header" line.
            # That is up to the user to format their csv.
            #
            # Default is StringColumn for everything.
            # d: DoubleColumn, for floating point numbers
            # l: LongColumn, for integer numbers
            # s: StringColumn, for text
            # b: BoolColumn, for true/false
            # plate, well, image, dataset, roi to specify objects
            #
            # e.g. # header image,dataset,d,l,s
            # e.g. # header s,s,d,l,s
            # e.g. # header well,plate,s,d,l,d
            csv_name = os.path.basename(csv_file)
            csv_path = os.path.join(folder, csv_file)

            objecti = getattr(omero.model, data_type + 'I')
            omero_object = objecti(int(object_id), False)

            # Split name and extension
            name_parts = os.path.splitext(csv_name)
            table_name = f"{name_parts[0]}"
            if job_id:
                table_name += f"_{job_id}"
            if wf_id:
                table_name += f"_{wf_id}"
            # Add back extension
            table_name += name_parts[1]

            # ParsingContext could be provided with 'column_types' kwarg here,
            # if you know them already somehow.
            ctx = ParsingContext(client, omero_object, "",
                                 table_name=table_name)

            with open(csv_path, 'rt', encoding='utf-8-sig') as f1:
                ctx.preprocess_from_handle(f1)
                with open(csv_path, 'rt', encoding='utf-8-sig') as f2:
                    ctx.parse_from_handle_stream(f2)

            # Add the FileAnnotation to the script message
            message += f"\nCSV file {csv_name} data added as table for {data_type}: {object_id}"
        except Exception as e:
            logger.warning(f"Error processing CSV file {csv_name}: {e}")
            # If an exception is caught, attach the CSV file as an attachment
            try:
                mimetype = "text/csv"
                namespace = NSCREATED + "/SLURM/SLURM_GET_RESULTS"
                description = f"File output from SLURM job {job_id}"
                if wf_id:
                    description += f" (Workflow {wf_id})"
                origFName = os.path.join(folder, table_name)
                csv_file_attachment = create_file_annotation_inplace(
                    conn, csv_path, mimetype, namespace, description)

                # Ensure the OMERO object is fully loaded
                if data_type == 'Dataset':
                    omero_object = conn.getObject("Dataset", int(object_id))
                elif data_type == 'Project':
                    omero_object = conn.getObject("Project", int(object_id))
                elif data_type == 'Plate':
                    omero_object = conn.getObject("Plate", int(object_id))
                else:
                    raise ValueError(f"Unsupported data_type: {data_type}")
                omero_object.linkAnnotation(csv_file_attachment)
                message += f"\nCSV file {csv_name} failed to attach as table."
                message += f"\nCSV file {csv_name} instead attached as an attachment to {data_type}: {object_id}"
            except Exception as attachment_error:
                message += f"\nError attaching CSV file {csv_name} as an attachment to OMERO: {attachment_error}"
                message += f"\nOriginal error: {e}"

    return message


def find_best_matching_image(
    og_name: str,
    input_images: List[Any],
    threshold: float = 0.5
) -> Optional[Any]:
    """Find the best matching OMERO image for a result filename by name similarity.

    Uses SequenceMatcher to compare the extracted original filename against
    each input image's OMERO name. This is a best-effort approach that handles
    workflows that rename output files (e.g. NucleiLabels -> CellsLabels).

    Args:
        og_name: Extracted original filename from the result file.
        input_images: List of OMERO Image objects (workflow input images).
        threshold: Minimum similarity ratio to consider a match. Defaults to 0.5.

    Returns:
        Best matching image if ratio >= threshold, else None.
    """
    if not input_images:
        return None
    best_image = None
    best_ratio = 0.0
    og_lower = og_name.lower()
    for image in input_images:
        img_name = image.getName()
        ratio = difflib.SequenceMatcher(None, og_lower, img_name.lower()).ratio()
        logger.debug(f"Similarity '{og_name}' vs '{img_name}': {ratio:.2f}")
        if ratio > best_ratio:
            best_ratio = ratio
            best_image = image
    if best_ratio >= threshold:
        logger.info(
            f"Best match for '{og_name}': '{best_image.getName()}' (ratio={best_ratio:.2f})")
        return best_image
    logger.info(
        f"No good match for '{og_name}' among input images (best={best_ratio:.2f}), "
        f"falling back to name lookup")
    return None


def get_images_in_id_order(
    conn: BlitzGateway,
    image_ids: List[int],
) -> List[Any]:
    """Load images while preserving the caller's requested ID order."""
    requested_ids = [int(image_id) for image_id in image_ids]
    if not requested_ids:
        return []
    images_by_id = {
        int(image.getId()): image
        for image in conn.getObjects("Image", ids=requested_ids)
        if image is not None
    }
    missing_ids = [
        image_id for image_id in requested_ids
        if image_id not in images_by_id
    ]
    if missing_ids:
        logger.warning(
            f"Could not load source images with IDs: {missing_ids}")
    return [
        images_by_id[image_id]
        for image_id in requested_ids
        if image_id in images_by_id
    ]


def match_results_to_inputs(
    result_keys: List[str],
    input_images: List[Any],
    og_name_map: Optional[Dict[str, str]] = None,
) -> List[Optional[Any]]:
    """Map each result file (or imported image name) to its source input OMERO image.

    Single source of truth for parent-matching used by ALL output paths
    (file attachments and biomero-importer dataset imports).

    Matching priority per result, in order:

    1. Single input  — trivially attach everything to it.
    2. Prefix match  — input name is a proper prefix of the result name.
                       E.g. input "base" produced result "base.0.tif"; the
                       workflow appended ".0.tif".  Longest prefix wins when
                       multiple inputs share a common prefix ("base" vs "base.0.tif"
                       both being inputs → "base.0.tif" grabs "base.0.tif.0.tif").
    3. Similarity    — difflib ratio against remaining inputs (threshold 0.5).
                       Handles workflows that rename outputs (e.g. Nuclei→Cells).
    4. Positional    — similarity failed, all remaining inputs share the same
                       name (OMERO exports them as base.tif / base_(1).tif …).
                       Results are sorted by pre-rename basename so their order
                       matches the original submission order of input_images.

    Scenario 4 (renamed files): og_name_map[file_path] = pre-rename basename.
    resolve_match_name() does a reverse-lookup so imported image names (stored
    by OMERO as the post-rename filename) still resolve to the original stem
    before any matching is attempted.

    Args:
        result_keys: File paths or OMERO image names — one entry per result.
        input_images: Workflow input images in original submission order. NOT sorted.
        og_name_map: {current_file_path: pre_rename_basename} from
            rename_files_in_importer_storage. Pass None when no rename ran.

    Returns:
        Source Image matches aligned with result_keys by occurrence. A list is
        required because multiple imported images may have the same name.
    """
    if not input_images:
        return [None for _ in result_keys]

    # Scenario 4 prep: reverse-lookup so post-rename basenames resolve to pre-rename names.
    # og_name_map keys are full paths; basename(key) → pre_rename covers imported image names.
    reverse_og: Dict[str, str] = {}
    if og_name_map:
        for path, pre_rename in og_name_map.items():
            reverse_og[os.path.basename(path)] = pre_rename

    def resolve_match_name(key: str) -> str:
        """Pre-rename name for this key, used for sorting and similarity matching."""
        if og_name_map and key in og_name_map:   # full file path hit
            return og_name_map[key]
        bn = os.path.basename(key)
        if bn in reverse_og:                     # imported image name (post-rename basename)
            return reverse_og[bn]
        return getOriginalFilename(bn)            # no rename: extract stem from workflow suffix

    # Scenario 4 / positional: sort results by pre-rename name so order matches submission order.
    indexed_keys = list(enumerate(result_keys))
    sorted_keys = (sorted(indexed_keys,
                          key=lambda item: resolve_match_name(item[1]))
                   if len(input_images) > 1 else indexed_keys)
    logger.debug(
        "Results sorted for source matching: "
        f"{[os.path.basename(key) for _, key in sorted_keys]}")

    remaining = list(input_images)  # consumed — each input claimed at most once
    matches: List[Optional[Any]] = [None for _ in result_keys]

    for result_index, key in sorted_keys:
        if not remaining:
            continue

        match_name = resolve_match_name(key)

        if len(remaining) == 1:  # scenario 1
            matched = remaining.pop(0)
        else:
            # Scenario 2a — prefix match (higher priority than similarity).
            # Finds the input whose name is the longest proper prefix of match_name.
            # Needed when inputs are "base" and "base.0.tif": similarity would
            # incorrectly score result "base.0.tif" as 1.0 against input "base.0.tif",
            # but "base" is the true parent (the workflow appended ".0.tif").
            mn_lower = match_name.lower()
            prefix_match = None
            prefix_len = -1
            for img in remaining:
                img_lower = img.getName().lower()
                if mn_lower.startswith(img_lower) and len(img_lower) < len(mn_lower):
                    if len(img_lower) > prefix_len:  # longest prefix wins
                        prefix_len = len(img_lower)
                        prefix_match = img

            if prefix_match:
                remaining.remove(prefix_match)
                matched = prefix_match
                logger.info(
                    f"Prefix match for '{match_name}': '{matched.getName()}' (id={matched.getId()})")
            else:
                # Scenario 2b — similarity match for uniquely-named inputs.
                matched = find_best_matching_image(match_name, remaining)
                if matched:
                    remaining.remove(matched)
                else:
                    # Scenario 3 — same-name inputs: positional fallback.
                    # Results were sorted by pre-rename name above, so pop order
                    # mirrors the original submission order of input_images.
                    matched = remaining.pop(0)
                    logger.info(
                        f"No name match for '{match_name}'; positional fallback → id={matched.getId()}")
        matches[result_index] = matched

    return matches


def saveImagesToOmeroAsAttachments(
    conn: BlitzGateway,
    folder: str,
    client: Any,
    metadata_files: Optional[List[str]] = None,
    wf_id: Optional[str] = None,
    input_images: Optional[List[Any]] = None,
    og_name_map: Optional[Dict[str, str]] = None
) -> str:
    """Attach regular image files without moving registered result data.

    Directory-backed stores are handled by result registration or a bulk ZIP
    attachment. Workflow-qualified attachment names are OMERO metadata only.

    Args:
        conn: Connection to OMERO.
        folder: Unzipped folder path.
        client: OMERO client to attach output.
        metadata_files: List of metadata CSV file paths to attach. Defaults to None.
        wf_id: Workflow ID for metadata. Defaults to None.
        input_images: Known workflow input images for attachment matching. Defaults to None.
        og_name_map: Pre-rename filename map from rename_files_in_importer_storage.
            Keys are current file paths, values are the original filenames before
            any rename pattern was applied. Used so similarity matching still works
            when files have been renamed to an arbitrary pattern. Defaults to None.

    Returns:
        Message to add to script output.
    """
    # A FileAnnotation accepts a file, while Zarr stores are registered in
    # place. Filter before source matching so directories cannot consume a
    # regular file's input match.
    files = []
    skipped_directories = 0
    for path in find_supported_image_paths(folder):
        if os.path.isfile(path):
            files.append(path)
        elif os.path.isdir(path):
            skipped_directories += 1
            logger.info(
                "Skipping directory-backed result for file attachment: %s",
                path)
    logger.info(f"Found the following files in {folder}: {files}")
    namespace = NSCREATED + "/SLURM/SLURM_GET_RESULTS"
    job_id = unwrap(client.getInput(
        constants.results.OUTPUT_SLURM_JOB_ID)).strip()
    msg = ""
    message = ""

    # Build result → source mapping once; used for both attachment and legacy paths.
    # match_results_to_inputs owns all scenario logic (prefix, similarity, positional).
    source_matches = (match_results_to_inputs(
        files, input_images, og_name_map) if input_images else [])

    for result_index, name in enumerate(files):
        # og_name only needed for the legacy (no input_images) OMERO name-search path.
        og_name = (og_name_map.get(name) if og_name_map else None) or getOriginalFilename(os.path.basename(name))

        if input_images is not None:
            matched = (source_matches[result_index]
                       if result_index < len(source_matches) else None)
            if matched is None:  # no remaining inputs or genuinely unmatched
                logger.info(f"No source mapped for '{og_name}'; skipping attachment")
                continue
            images = [matched]
        else:
            # Legacy path (no workflow tracking): search OMERO by extracted name.
            images = list(conn.getObjects("Image", attributes={"name": og_name}))

        if images:
            try:
                # The source may already back an OMERO image, and an in-place
                # annotation also retains this path. Keep it stable throughout
                # creation, linking, and any failure.
                ext = os.path.splitext(name)[1][1:]
                source_img = images[0] if images else None
                file_ann = create_file_annotation_inplace(
                    conn, name, mimetype=f"image/{ext}",
                    namespace=namespace,
                    description=f"Result from job {job_id}" + (f" (Workflow {wf_id})" if wf_id else "") + f" | analysis {folder}" + (f" | source: {source_img.getName()} (id: {source_img.getId()})" if source_img else ""))

                if wf_id:
                    filename = os.path.basename(name)
                    first_dot = filename.find('.')
                    if first_dot != -1:
                        original_file = file_ann.getFile()
                        original_file.setName(
                            f"{filename[:first_dot]}.{wf_id}"
                            f"{filename[first_dot:]}")
                        original_file.save()

                logger.info(f"Attaching {name} to image {og_name}")
                # image = load_image(conn, image_id)
                for image in images:
                    image.linkAnnotation(file_ann)
                    if metadata_files:
                        message = upload_metadata_csv_to_omero(
                            client, conn, message, job_id, [image], metadata_files, wf_id)

                client.setOutput(constants.results.FILE_ANNOTATION_OUTPUT,
                                 robject(file_ann._obj))
            except Exception as e:
                msg = f"Issue attaching file {name} to OMERO {og_name}: {e}"
                logger.warning(msg)
        else:
            msg = f"No images ({og_name}) found to attach {name} to: {images}"
            logger.info(msg)

    message = f"\nTried attaching result images to OMERO original images!\n{msg}"
    if skipped_directories:
        message += (
            f"\nSkipped {skipped_directories} directory-backed result(s) "
            "for file attachment.")

    return message


def rename_import_file(client: Any, name: str, og_name: str) -> str:
    """Rename import file using pattern substitution.

    Generates a new filename using the rename pattern from client input,
    supporting variables for original and result file components.

    Args:
        client: OMERO script client for accessing rename settings.
        name: Result file path/name.
        og_name: Original file path/name.

    Returns:
        New formatted filename.

    Note:
        Supports variables: {original_file}, {original_ext}, {file}, {ext}
        Handles double extensions like '.ome.tiff' correctly.
    """
    pattern = unwrap(client.getInput(
        constants.results.OUTPUT_ATTACH_NEW_DATASET_RENAME_NAME))

    # Handle double extensions (e.g., .ome.tiff, .ome.zarr)
    from pathlib import PurePath

    # Get result file info (name parameter)
    result_filename = os.path.basename(name)
    # e.g. ['.ome', '.tiff']
    result_suffixes = PurePath(result_filename).suffixes
    result_ext_combo = ''.join(result_suffixes)  # e.g. '.ome.tiff'
    if result_ext_combo:
        result_file_base = result_filename[:-len(result_ext_combo)]
        ext = result_ext_combo[1:]  # Remove leading dot for {ext}
    else:
        result_file_base = os.path.splitext(result_filename)[0]
        ext = os.path.splitext(result_filename)[
            1][1:]  # Fallback for no extension

    # Get original file info (og_name parameter) - clean up any trailing dots
    original_filename = os.path.basename(
        og_name).rstrip('.')  # Remove trailing dots
    original_suffixes = PurePath(original_filename).suffixes
    original_ext_combo = ''.join(original_suffixes)
    if original_ext_combo:
        original_file = original_filename[:-len(original_ext_combo)]
        # Remove leading dot for {original_ext}
        original_ext = original_ext_combo[1:]
    else:
        original_file = os.path.splitext(original_filename)[0]
        original_ext = os.path.splitext(original_filename)[
            1][1:]  # Fallback for no extension

    # Create variables for pattern formatting
    variables = {
        'original_file': original_file,      # Original file basename without extension
        # Original file extension (handles double extensions)
        'original_ext': original_ext,
        'file': result_file_base,            # Result file basename without extension
        # Result file extension (handles double extensions)
        'ext': ext
    }

    name = pattern.format(**variables)
    logger.info(f"New name: {name}")
    return name


def getUserPlates() -> List[Any]:
    """Get OMERO Plates that user has access to.

    Returns:
        List of plate IDs and names formatted as strings.

    Raises:
        Exception: If connection or query fails.
    """
    try:
        client = omero.client()
        client.createSession()
        conn = omero.gateway.BlitzGateway(client_obj=client)
        conn.SERVICE_OPTS.setOmeroGroup(-1)
        objparams = [rstring('%d: %s' % (d.id, d.getName()))
                     for d in conn.getObjects('Plate')
                     if type(d) == omero.gateway.PlateWrapper]
        #  if type(d) == omero.model.ProjectI
        if not objparams:
            objparams = [rstring('<No objects found>')]
        return objparams
    except Exception as e:
        return ['Exception: %s' % e]
    finally:
        client.closeSession()


def getUserDatasets() -> List[Any]:
    """Get OMERO Datasets that user has access to.

    Returns:
        List of dataset IDs and names formatted as strings.

    Raises:
        Exception: If connection or query fails.
    """
    try:
        client = omero.client()
        client.createSession()
        conn = omero.gateway.BlitzGateway(client_obj=client)
        conn.SERVICE_OPTS.setOmeroGroup(-1)
        objparams = [rstring('%d: %s' % (d.id, d.getName()))
                     for d in conn.getObjects('Dataset')
                     if type(d) == omero.gateway.DatasetWrapper]
        #  if type(d) == omero.model.ProjectI
        if not objparams:
            objparams = [rstring('<No objects found>')]
        return objparams
    except Exception as e:
        return ['Exception: %s' % e]
    finally:
        client.closeSession()


def getUserProjects() -> List[Any]:
    """Get OMERO Projects that user has access to.

    Returns:
        List of project IDs and names formatted as strings.

    Raises:
        Exception: If connection or query fails.
    """
    try:
        client = omero.client()
        client.createSession()
        conn = omero.gateway.BlitzGateway(client_obj=client)
        conn.SERVICE_OPTS.setOmeroGroup(-1)
        objparams = [rstring('%d: %s' % (d.id, d.getName()))
                     for d in conn.getObjects('Project')
                     if type(d) == omero.gateway.ProjectWrapper]
        #  if type(d) == omero.model.ProjectI
        if not objparams:
            objparams = [rstring('<No objects found>')]
        return objparams
    except Exception as e:
        return ['Exception: %s' % e]
    finally:
        client.closeSession()


def getUserScreens() -> List[Any]:
    """Get OMERO Screens that user has access to.

    Returns:
        List of screen IDs and names formatted as strings.

    Raises:
        Exception: If connection or query fails.
    """
    try:
        client = omero.client()
        client.createSession()
        conn = omero.gateway.BlitzGateway(client_obj=client)
        conn.SERVICE_OPTS.setOmeroGroup(-1)
        objparams = [rstring('%d: %s' % (d.id, d.getName()))
                     for d in conn.getObjects('Screen')
                     if type(d) == omero.gateway.ScreenWrapper]
        if not objparams:
            objparams = [rstring('<No objects found>')]
        return objparams
    except Exception as e:
        return ['Exception: %s' % e]
    finally:
        client.closeSession()


def get_current_user_groups(conn: BlitzGateway) -> List[str]:
    """Get OMERO groups that the current user belongs to.
    
    Args:
        conn: Existing OMERO BlitzGateway connection.
    
    Returns:
        List of group names the current user belongs to.
        
    Raises:
        Exception: If connection or query fails.
    """
    try:
        user_groups = []
        
        # Get current group from connection context
        current_group = conn.getGroupFromContext()
        if current_group:
            user_groups.append(current_group.getName())
        
        # Get admin service to query group memberships
        admin_service = conn.getAdminService()
        user = conn.getUser()
        user_id = user.getId()
        
        # Get all groups the user belongs to
        group_list = admin_service.containedGroups(user_id)
        for group in group_list:
            # Extract group name (handle both string and RString cases)
            if hasattr(group, 'getName'):
                group_name_obj = group.getName()
                if hasattr(group_name_obj, 'getValue'):
                    group_name = group_name_obj.getValue()
                else:
                    group_name = str(group_name_obj)
            else:
                group_name = str(group)
                
            if group_name and group_name not in user_groups:
                user_groups.append(group_name)
        
        return user_groups
        
    except Exception as e:
        logger.warning(f"Failed to get user groups: {e}")
        return []


def cleanup_tmp_files_locally(message: str, folder: str, log_file: str) -> str:
    """ Cleanup zip and unzipped files/folders

    Args:
        message (String): Script output
        folder (String): Path of folder/zip to remove
        log_file (String): Path to the logfile to remove

    Returns
        String: Script output
    """
    try:
        # Cleanup
        os.remove(log_file)
        os.remove(f"{folder}.zip")
        shutil.rmtree(folder)

    except Exception as e:
        logger.error(f"Failed to cleanup tmp files: {e}")
        message += f" Failed to cleanup tmp files: {e}"

    return message


def create_file_annotation_inplace(
    conn: BlitzGateway,
    file_path: str,
    mimetype: str,
    namespace: str,
    description: str,
) -> Any:
    """Create a FileAnnotation using in-place (symlink) import if available.

    When ``omero_upload`` is installed and ``USE_INPLACE_ATTACHMENTS`` is
    enabled, the file is registered via a symlink inside the OMERO managed
    repository so no data is copied.  The managed repository root is read
    from OMERO's own ``omero.data.dir`` config value; the ``OMERO_DATA_DIR``
    environment variable is used only as a last-resort fallback.
    Falls back to a regular byte-copy upload when in-place is unavailable.

    Args:
        conn: Open OMERO BlitzGateway connection.
        file_path: Absolute path to the file to register.
        mimetype: MIME type string (e.g. ``"text/csv"``).
        namespace: OMERO annotation namespace.
        description: Human-readable description stored on the annotation.

    Returns:
        A :class:`omero.gateway.FileAnnotationWrapper` for the new annotation.
    """
    if INPLACE_ATTACHMENTS_AVAILABLE and USE_INPLACE_ATTACHMENTS:
        # Resolve OMERO data dir from server config, fall back to env var
        try:
            omero_data_dir = conn.getConfigService().getConfigValue("omero.data.dir")
        except Exception:
            omero_data_dir = None
        if not omero_data_dir:
            omero_data_dir = os.getenv("OMERO_DATA_DIR", "/OMERO")
        logger.debug(f"Creating in-place file annotation for {file_path} (data dir: {omero_data_dir})")
        fo = upload_ln_s(conn.c, file_path, omero_data_dir, mimetype)
        fa = omero.model.FileAnnotationI()
        fa.setFile(fo._obj)
        fa.setNs(rstring(namespace))
        fa.setDescription(rstring(description))
        # Retry only the save: upload_ln_s above already registered the file.
        fa = retry_namespace_race(
            lambda: conn.getUpdateService().saveAndReturnObject(fa))
        return omero.gateway.FileAnnotationWrapper(conn, fa)
    else:
        logger.debug(f"Creating regular (upload) file annotation for {file_path}")
        return retry_namespace_race(
            lambda: conn.createFileAnnfromLocalFile(
                file_path, mimetype=mimetype, ns=namespace,
                desc=description))


def resolve_log_fallback_target(
    client: Any,
    conn: BlitzGateway,
    slurmClient: SlurmClient,
    slurm_job_id: str,
    wf_id: Optional[str] = None,
) -> List[Any]:
    """Resolve a guaranteed container to force-link the job log to.

    The job log must always be linked to at least one container, otherwise the
    user cannot find it in OMERO (unlinked annotations are effectively invisible).
    Every workflow has at least an input container (or one derivable from the
    input objects), so this never needs to return empty in practice.

    Resolution order:

    1. ``LOG_FALLBACK_TARGET`` script parameter — a ``"DataType:id"`` string
       forwarded by SLURM_Run_Workflow (e.g. ``"Plate:123"``). This is the input's
       parent container computed up-front for every input data type, so it already
       handles Plate/Screen/Dataset inputs natively.
    2. Derive from the workflow input objects when the parameter is absent
       (standalone manual runs). The task's ``input_data['IDs']`` are tried as
       Image (→ navigate to parent Dataset/Plate), then Plate, then Dataset, then
       Screen — returning the first linkable container found.

    Args:
        client: OMERO script client for parameter access.
        conn: OMERO BlitzGateway connection.
        slurmClient: Active BIOMERO SlurmClient.
        slurm_job_id: SLURM job ID (used to resolve the task when needed).
        wf_id: Workflow UUID, used to walk tasks for input IDs. Defaults to None.

    Returns:
        A list with a single linkable OMERO container object, or an empty list
        if nothing could be resolved (should not happen for real workflows).
    """
    # 1. Explicit forwarded target wins.
    raw = unwrap(client.getInput(constants.results.LOG_FALLBACK_TARGET))
    if raw and ":" in str(raw):
        data_type, _, obj_id = str(raw).partition(":")
        data_type = data_type.strip()
        obj_id = obj_id.strip()
        if data_type and obj_id:
            try:
                obj = conn.getObject(data_type, obj_id)
                if obj is not None:
                    logger.info(
                        f"Log fallback target from parameter: {data_type}:{obj_id}")
                    return [obj]
                logger.warning(
                    f"Log fallback target {data_type}:{obj_id} not found in OMERO")
            except Exception as e:
                logger.warning(
                    f"Could not load log fallback target '{raw}': {e}")

    # 2. Derive from the workflow input objects.
    image_ids: List[int] = []
    try:
        _lookup_task_id = None
        if slurmClient.track_workflows and slurm_job_id:
            try:
                _lookup_task_id = slurmClient.jobAccounting.get_task_id(slurm_job_id)
            except Exception as _te:
                logger.debug(f"Could not resolve task ID for log fallback: {_te}")
        if slurmClient.track_workflows and _lookup_task_id:
            _task = slurmClient.workflowTracker.repository.get(_lookup_task_id)
            _input_data = _task.input_data if _task else None
            if isinstance(_input_data, dict):
                image_ids = _input_data.get('IDs', []) or []
            elif isinstance(_input_data, list):
                image_ids = _input_data
        if not image_ids and wf_id and slurmClient.track_workflows:
            _wf = slurmClient.workflowTracker.repository.get(wf_id)
            for _tid in _wf.tasks:
                _t = slurmClient.workflowTracker.repository.get(_tid)
                _td = _t.input_data if _t else None
                if isinstance(_td, dict) and _td.get('IDs'):
                    image_ids = _td['IDs']
                    break
                if isinstance(_td, list) and all(isinstance(x, int) for x in _td) and _td:
                    image_ids = _td
                    break
    except Exception as e:
        logger.debug(f"Could not resolve input IDs for log fallback: {e}")

    if not image_ids:
        logger.warning("No input IDs available to derive a log fallback target")
        return []

    # Input IDs may be Images, or already-container types (Plate workflows).
    # Try each type in turn and navigate to the first linkable container.
    for cand_type in ("Image", "Plate", "Dataset", "Screen"):
        try:
            objs = [o for o in conn.getObjects(
                cand_type, ids=[int(i) for i in image_ids]) if o]
        except Exception:
            objs = []
        if not objs:
            continue

        if cand_type == "Image":
            # Navigate Image -> parent Dataset or Plate.
            for img in objs:
                parent = None
                try:
                    parent = img.getParent()  # Dataset, or WellSample->...->Plate
                except Exception:
                    parent = None
                # For plate-bound images getParent() may not yield the Plate;
                # walk ancestry to find a linkable container.
                if parent is None:
                    try:
                        for anc in img.getAncestry():
                            if anc.canLink():
                                parent = anc
                                break
                    except Exception:
                        parent = None
                if parent is not None and parent.canLink():
                    logger.info(
                        f"Derived log fallback target from input image: "
                        f"{parent.OMERO_CLASS}:{parent.getId()}")
                    return [parent]
            continue

        # Plate / Dataset / Screen inputs are containers themselves.
        for obj in objs:
            if obj.canLink():
                logger.info(
                    f"Derived log fallback target from input: "
                    f"{cand_type}:{obj.getId()}")
                return [obj]

    logger.warning("Could not derive any linkable log fallback target from inputs")
    return []


def upload_log_to_omero(
    client: Any,
    conn: BlitzGateway,
    message: str,
    slurm_job_id: str,
    projects: List[Any],
    file: str,
    wf_id: Optional[str] = None
) -> str:
    """Upload a log/text file to OMERO.

    Creates a file annotation and links it to the specified OMERO objects.
    When ``projects`` is empty (e.g. screen-only workflow with no direct
    project/plate attachment) the function skips linking silently — callers
    should pass ``file_output_targets`` as a fallback so the log is never
    left as an orphan.

    Args:
        client: OMERO client.
        conn: Open connection to OMERO.
        message: Current script output message.
        slurm_job_id: ID of the SLURM job the file came from.
        projects: OMERO objects (projects/plates/datasets) to attach file to.
            May be empty, in which case the annotation is created but not linked.
        file: Path to file to upload.
        wf_id: Workflow ID for metadata. Defaults to None.

    Returns:
        Updated message with operation results.

    Raises:
        RuntimeError: If upload fails.
    """
    try:
        # upload log and link to project(s)
        logger.info(f"Uploading {file} and attaching to {projects}")
        mimetype = "text/plain"
        namespace = NSCREATED + "/SLURM/SLURM_GET_RESULTS"
        description = f"Log from SLURM job {slurm_job_id}"
        if wf_id:
            description += f" (Workflow {wf_id})"
        annotation = create_file_annotation_inplace(
            conn, file, mimetype, namespace, description)
        # Build a fully-qualified URL so it works from any browser location.
        # omero.client.web.host (e.g. "https://omero.example.com/omero/") is
        # the canonical absolute base; fall back to omero.web.prefix for a
        # path-absolute URL, then bare path as last resort.
        obj_id = annotation.getFile().getId()
        try:
            config = conn.getConfigService()
            web_host = (config.getConfigValue("omero.client.web.host") or "").rstrip("/")
            if not web_host:
                web_prefix = (config.getConfigValue("omero.web.prefix") or "").rstrip("/")
                web_host = web_prefix  # may still be empty → path-absolute
        except Exception:
            web_host = ""
        url = f"{web_host}/webclient/get_original_file/{obj_id}/"
        client.setOutput(constants.results.URL_OUTPUT,
                         wrap({"type": "URL", "href": url}))

        for project in projects:
            project.linkAnnotation(annotation)  # link it to project.
        message += f"Attached {file} to {projects}"
    except Exception as e:
        message += f" Uploading file failed: {e}"
        logger.warning(message)
        raise RuntimeError(message)

    return message


def attach_provenance_csv(client, conn, message, job_id, targets,
                          metadata_files, wf_id=None):
    """Attach full provenance independently of optional result attachments."""
    if not metadata_files or not targets:
        warning = "Provenance warning: no metadata CSV or attachment target available"
        logger.warning(warning)
        return message + "\n" + warning
    try:
        return upload_metadata_csv_to_omero(
            client, conn, message, job_id, targets, metadata_files, wf_id)
    except Exception as error:
        logger.warning("Provenance CSV attachment failed: %s", error)
        return message + "\nProvenance warning: metadata CSV attachment failed: {}".format(error)


def upload_metadata_csv_to_omero(
    client: Any,
    conn: BlitzGateway,
    message: str,
    slurm_job_id: str,
    projects: List[Any],
    metadata_files: List[str],
    wf_id: Optional[str] = None
) -> str:
    """Upload metadata CSV to OMERO as file attachments.

    Creates file annotation for metadata CSV and attaches to specified projects.
    Renames the file to include workflow ID for better organization.

    Args:
        client: OMERO client.
        conn: Open connection to OMERO.
        message: Current script output message.
        slurm_job_id: ID of the SLURM job the metadata came from.
        projects: OMERO projects to attach metadata to.
        metadata_files: List of metadata CSV file paths.
        wf_id: Workflow ID for metadata. Defaults to None.

    Returns:
        Updated message with operation results.

    Raises:
        RuntimeError: If upload fails.
    """
    if not metadata_files or not projects:
        return message

    try:
        # Use the first metadata file (they should all have the same content)
        source_metadata_file = metadata_files[0]

        # Create a renamed copy with workflow ID
        source_dir = os.path.dirname(source_metadata_file)
        if wf_id:
            renamed_metadata_file = os.path.join(
                source_dir, f"metadata_{wf_id}.csv")
        else:
            renamed_metadata_file = os.path.join(
                source_dir, f"metadata_{slurm_job_id}.csv")

        # Copy file with new name only if it doesn't already exist (don't modify original that importer might use)
        if not os.path.exists(renamed_metadata_file):
            import shutil
            shutil.copy2(source_metadata_file, renamed_metadata_file)
            logger.debug(
                f"Created renamed metadata copy: {renamed_metadata_file}")
        else:
            logger.debug(
                f"Using existing renamed metadata copy: {renamed_metadata_file}")

        # Upload metadata CSV and link to project(s)
        logger.info(
            f"Uploading {renamed_metadata_file} and attaching to {projects}")
        mimetype = "text/csv"
        namespace = NSCREATED + "/SLURM/SLURM_GET_RESULTS"
        description = f"Workflow metadata from SLURM job {slurm_job_id}"
        if wf_id:
            description += f" (Workflow {wf_id})"

        annotation = create_file_annotation_inplace(
            conn, renamed_metadata_file, mimetype, namespace, description)

        linked = 0
        failed = 0
        seen = set()
        for obj in projects:
            try:
                if obj is None:
                    raise RuntimeError("Provenance target is unavailable")
                object_type = obj.OMERO_CLASS
                identity = (object_type, obj.getId())
                if identity in seen:
                    continue
                seen.add(identity)
                refreshed_obj = conn.getObject(*identity)
                if refreshed_obj is None:
                    raise RuntimeError("Provenance target could not be refreshed")
                refreshed_obj.linkAnnotation(annotation)
                linked += 1
            except Exception as link_error:
                failed += 1
                logger.warning("Metadata CSV link failed: %s", link_error)

        message += "\nAttached metadata CSV {} to {}/{} targets".format(
            os.path.basename(renamed_metadata_file), linked, linked + failed)
        if failed:
            message += " (provenance warning: {} links failed)".format(failed)
        logger.info(message)

    except Exception as e:
        message += f" Uploading metadata CSV failed: {e}"
        logger.warning(f"Metadata CSV upload failed: {e}")
        raise RuntimeError(f"Metadata CSV upload failed: {e}")

    return message


def upload_zip_to_omero(
    client: Any,
    conn: BlitzGateway,
    message: str,
    slurm_job_id: str,
    projects: List[Any],
    folder: str,
    wf_id: Optional[str] = None
) -> str:
    """Upload a zip to OMERO (without unpacking).

    Creates zip file annotation and attaches to specified projects.

    Args:
        client: OMERO client.
        conn: Open connection to OMERO.
        message: Current script output message.
        slurm_job_id: ID of the SLURM job the zip came from.
        projects: OMERO projects to attach zip to.
        folder: Path/name of zip (without zip extension).
        wf_id: Workflow ID for metadata. Defaults to None.

    Returns:
        Updated message with operation results.

    Raises:
        RuntimeError: If upload fails.
    """
    try:
        # upload zip and link to project(s)
        logger.info(f"Uploading {folder}.zip and attaching to {projects}")
        mimetype = "application/zip"
        namespace = NSCREATED + "/SLURM/SLURM_GET_RESULTS"
        description = f"Results from SLURM job {slurm_job_id}"
        if wf_id:
            description += f" (Workflow {wf_id})"
        zip_annotation = create_file_annotation_inplace(
            conn, f"{folder}.zip", mimetype, namespace, description)

        client.setOutput(constants.results.FILE_ANNOTATION_OUTPUT,
                         robject(zip_annotation._obj))

        for project in projects:
            project.linkAnnotation(zip_annotation)  # link it to project.
        message += f"Attached zip {folder} to {projects}"
    except Exception as e:
        message += f" Uploading zip failed: {e}"
        logger.warning(message)
        raise RuntimeError(message)

    return message


def get_importer_group_base_path(group_name: str) -> str:
    """Get the base path for a group in importer storage.

    Uses merged frontend group mappings from the legacy config and optional
    dedicated mappings file, falling back to base_dir + group_name if no
    specific mapping exists.

    Args:
        group_name: Name of the OMERO group.

    Returns:
        Base path for the group in importer storage.

    Raises:
        RuntimeError: If importer configuration is not available or improperly configured.
    """
    if not IMPORTER_CONFIG:
        logger.error(f"IMPORTER_CONFIG is None for group '{group_name}'")
        raise RuntimeError(
            f"Importer configuration not available for group '{group_name}'. "
            "Please ensure biomero-importer is properly configured."
        )

    # Get base_dir from settings.yml as fallback
    base_dir = IMPORTER_CONFIG.get('base_dir', '/data')

    try:
        group_mappings = load_group_mappings()

        # Look up group by groupName to get folder mapping
        for group_id, mapping in group_mappings.items():
            if not isinstance(mapping, dict):
                continue
            if mapping.get('groupName') == group_name:
                folder_name = mapping.get('folder')
                if folder_name:
                    logger.info(
                        f"Found group mapping: {group_name} -> {folder_name}")
                    return os.path.join(base_dir, folder_name)

        # No specific mapping found - group has access to everything under base_dir/group_name
        fallback_path = os.path.join(base_dir, group_name)
        logger.info(
            f"No group mapping found for '{group_name}', using fallback: {fallback_path}")
        return fallback_path

    except (FileNotFoundError, json.JSONDecodeError, KeyError) as e:
        logger.warning(f"Could not load frontend group mappings: {e}")
        # Final fallback to base_dir + group_name
        final_fallback = os.path.join(base_dir, group_name)
        logger.info(
            f"Using base_dir fallback for group '{group_name}': {final_fallback}")
        return final_fallback


def get_workflow_results_path(group_name: str, wf_id: Optional[str]) -> str:
    """Get the full path for workflow results in PERMANENT comprehensive storage.

    Creates path structure: /base_path/.analyzed/uuid/timestamp/
    - .analyzed: Marker directory for analyzed workflow results 
    - uuid: Workflow ID for organization
    - timestamp: Ensures uniqueness for multiple imports from same workflow

    IMPORTANT: This creates PERMANENT storage for ALL workflow data (images, CSVs,
    metadata, logs, etc.) that should NEVER be cleaned up. This serves both data
    preservation and enables importer access to image files.

    Args:
        group_name: Name of the OMERO group.
        wf_id: Workflow ID. Can be None for unknown workflows.

    Returns:
        Full path for storing complete workflow results with timestamp for uniqueness.

    Raises:
        ValueError: If wf_id is invalid or contains illegal characters.
    """

    # Validate workflow ID before using it as directory name
    if not wf_id:
        logger.error("Empty wf_id provided")
        raise ValueError("wf_id cannot be empty")

    # Check for invalid characters that shouldn't be in directory names
    import re
    # Windows and general invalid chars + spaces and brackets
    invalid_chars = r'[<>:"/\\|?*\s\[\]]'
    if re.search(invalid_chars, wf_id):
        logger.error(
            f"Invalid characters detected in wf_id: '{wf_id}'")
        logger.error(
            "This appears to contain log content rather than a valid UUID")
        raise ValueError(
            f"wf_id contains invalid directory name characters: '{wf_id[:100]}...'")

    # Additional length check
    if len(wf_id) > 255:  # Typical max filename length
        logger.error(
            f"wf_id suspiciously long ({len(wf_id)} chars): '{wf_id[:100]}...'")
        raise ValueError(
            f"wf_id too long for directory name: {len(wf_id)} characters")

    base_path = get_importer_group_base_path(group_name)

    if not base_path:
        logger.error(f"No base path returned for group: {group_name}")
        raise ValueError(
            f"No importer path configured for group: {group_name}")

    # Add timestamp directory to ensure uniqueness for multiple imports from same workflow
    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")

    results_path = os.path.join(
        base_path, RESULTS_FOLDER, wf_id, timestamp)
    return results_path


def list_result_attempt_folders(group_name: str, wf_id: UUID) -> List[os.DirEntry]:
    """List the attempt folders of a workflow in ``.analyzed``, newest first.

    Args:
        group_name (str): Name of the OMERO group.
        wf_id (UUID): Workflow ID.

    Returns:
        List[os.DirEntry]: One entry per ``<timestamp>`` folder; empty when the workflow has none.
    """
    base_path = get_importer_group_base_path(group_name)
    workflow_path = os.path.join(
        base_path, RESULTS_FOLDER, str(wf_id)) if base_path else None
    if not workflow_path or not os.path.isdir(workflow_path):
        return []
    return sorted(
        (entry for entry in os.scandir(workflow_path) if entry.is_dir()),
        key=lambda entry: entry.name,
        reverse=True,
    )


def find_existing_result_storage(
    group_name: str,
    wf_id: UUID,
    slurm_job_id: str,
) -> Tuple[Optional[str], Optional[str]]:
    """Find durable results left by an earlier import attempt.

    Result retrieval happens before importer registration. If registration
    fails, the ``.analyzed`` copy must be reusable without retransferring the
    same Slurm output or requiring its temporary remote job log.
    """
    for candidate in list_result_attempt_folders(group_name, wf_id):
        marker_valid = has_result_retrieval_marker(
            candidate.path, wf_id, slurm_job_id)
        legacy_archive_valid = (
            not marker_valid
            and extracted_results_match_archive(
                candidate.path, slurm_job_id)
        )
        if not marker_valid and not legacy_archive_valid:
            logger.info(
                "Not reusing staged result directory without proof of a "
                "complete retrieval: %s",
                candidate.path,
            )
            continue
        log_path = os.path.join(
            candidate.path, f"omero-{slurm_job_id}.log")
        return candidate.path, log_path if os.path.isfile(log_path) else None

    return None, None


def has_result_retrieval_marker(
    storage_path: str,
    wf_id: UUID,
    slurm_job_id: str,
) -> bool:
    """Return whether storage has a matching successful-retrieval marker."""
    marker_path = os.path.join(storage_path, RESULTS_RETRIEVED_MARKER)
    try:
        with open(marker_path, "r", encoding="utf-8") as marker_file:
            marker = json.load(marker_file)
    except (OSError, ValueError, TypeError):
        return False
    return (
        marker.get("schema") == 1
        and marker.get("workflowId") == str(wf_id)
        and marker.get("slurmJobId") == str(slurm_job_id)
        and marker.get("status") == "complete"
    )


def extracted_results_match_archive(
    storage_path: str,
    slurm_job_id: str,
) -> bool:
    """Validate a pre-marker staged result against its retained ZIP archive.

    This compatibility path is intentionally strict. It checks the ZIP CRCs
    and requires every archived file to exist at its extracted size. Partial
    copies therefore fall back to the normal Slurm retrieval path.
    """
    archive_path = os.path.join(storage_path, f"{slurm_job_id}_out.zip")
    if not os.path.isfile(archive_path):
        return False
    try:
        with zipfile.ZipFile(archive_path, "r") as archive:
            if archive.testzip() is not None:
                return False
            file_count = 0
            for info in archive.infolist():
                member = PurePosixPath(info.filename)
                if info.is_dir():
                    continue
                if member.is_absolute() or ".." in member.parts:
                    return False
                target = os.path.join(storage_path, *member.parts)
                if not os.path.isfile(target):
                    return False
                if os.path.getsize(target) != info.file_size:
                    return False
                file_count += 1
            return file_count > 0
    except (OSError, zipfile.BadZipFile, RuntimeError):
        return False


def find_unfinished_result_attempt(
    group_name: str,
    wf_id: UUID,
    slurm_job_id: str,
) -> Optional[str]:
    """Find the newest attempt folder that holds this job's archive but no retrieval marker.

    Only a folder with a readable archive of this job qualifies. A cut-off
    copy fails ``validate_result_archive`` (a ZIP's member list is at its
    end), so it is skipped and never deleted.

    Args:
        group_name (str): Name of the OMERO group.
        wf_id (UUID): Workflow ID.
        slurm_job_id (str): Slurm job ID.

    Returns:
        Optional[str]: Path of the unfinished attempt folder, or None.
    """
    for candidate in list_result_attempt_folders(group_name, wf_id):
        if has_result_retrieval_marker(candidate.path, wf_id, slurm_job_id):
            continue
        archive_path = os.path.join(candidate.path, f"{slurm_job_id}_out.zip")
        if not os.path.isfile(archive_path):
            logger.debug(f"Not resuming {candidate.path}: no archive of job {slurm_job_id}")
            continue
        try:
            validate_result_archive(archive_path)
        except RuntimeError as e:
            logger.info(f"Not resuming {candidate.path}: archive is not usable: {e}")
            continue
        return candidate.path
    return None


def extract_missing_result_members(
    target_path: str,
    archive_path: str,
    rewrite_window_seconds: int = RESUME_REWRITE_WINDOW_SECONDS,
) -> Tuple[int, int]:
    """Extract the members of the archive that an interrupted extraction did not finish.

    A member that exists with its archived size is skipped, unless it was
    written within ``rewrite_window_seconds`` of the newest member, because
    its content may not have reached the storage. Every other member is
    extracted with ``ZipFile.extract``, which checks its CRC and never
    creates symlinks or paths outside ``target_path``.

    Args:
        target_path (str): Attempt folder that holds the archive.
        archive_path (str): Path of the zip in ``target_path``.
        rewrite_window_seconds (int): Members written this close to the newest one are extracted again.

    Returns:
        Tuple[int, int]: Number of members skipped and number extracted.

    Raises:
        zipfile.BadZipFile: If an extracted member fails the CRC check.
        OSError: If a member cannot be written.
    """
    with zipfile.ZipFile(archive_path, "r") as zip_file:
        members = zip_file.infolist()
        written_at = {}
        for member in members:
            member_path = PurePosixPath(member.filename)
            if member.is_dir() or member_path.is_absolute() or ".." in member_path.parts:
                # Directories are cheap to recreate; extract() sanitises unsafe names itself.
                continue
            try:
                target_stat = os.stat(os.path.join(target_path, *member_path.parts))
            except OSError:
                continue
            if stat.S_ISREG(target_stat.st_mode) and target_stat.st_size == member.file_size:
                written_at[member.filename] = target_stat.st_mtime
        rewrite_from = max(written_at.values(), default=0) - rewrite_window_seconds
        skipped = 0
        for member in members:
            if written_at.get(member.filename, rewrite_from) < rewrite_from:
                skipped += 1
                continue
            zip_file.extract(member, target_path)
    return skipped, len(members) - skipped


def resume_result_extraction(
    group_name: str,
    wf_id: UUID,
    slurm_job_id: str,
) -> Optional[str]:
    """Complete the extraction in an unfinished attempt folder of this job.

    The caller holds the finalize lock of this workflow and job, so no other
    process writes to the folder. The retrieval marker is written only when
    every member is present.

    Args:
        group_name (str): Name of the OMERO group.
        wf_id (UUID): Workflow ID.
        slurm_job_id (str): Slurm job ID.

    Returns:
        Optional[str]: The completed results folder, or None when there is nothing to resume
            or its archive is corrupt (the retrieval then starts a new attempt).

    Raises:
        RuntimeError: If the folder cannot be written; it stays for the next retry.
    """
    attempt_path = find_unfinished_result_attempt(group_name, wf_id, slurm_job_id)
    if not attempt_path:
        logger.debug(f"No unfinished result attempt to resume for job {slurm_job_id}")
        return None
    archive_path = os.path.join(attempt_path, f"{slurm_job_id}_out.zip")
    logger.info(f"Resuming extraction of the result archive in {attempt_path}")
    try:
        skipped, extracted = extract_missing_result_members(attempt_path, archive_path)
        logger.info(
            f"Resumed extraction finished in {attempt_path}: {skipped} files skipped, "
            f"{extracted} files extracted")
        marker_path = write_result_retrieval_marker(attempt_path, wf_id, slurm_job_id)
        logger.info(f"Recorded completed result retrieval marker: {marker_path}")
    except zipfile.BadZipFile as e:
        # A retry would fail on the same archive forever: leave the folder alone and start a new attempt.
        logger.warning(f"Not resuming {attempt_path}: its archive failed the check ({e}); starting a new attempt")
        return None
    except Exception as e:
        raise RuntimeError(f"Failed to resume extraction in {attempt_path}: {e}") from e
    return attempt_path


def write_result_retrieval_marker(
    storage_path: str,
    wf_id: UUID,
    slurm_job_id: str,
) -> str:
    """Atomically record that retrieval and extraction fully completed."""
    marker_path = os.path.join(storage_path, RESULTS_RETRIEVED_MARKER)
    temporary_path = f"{marker_path}.{uuid.uuid4().hex}.tmp"
    marker = {
        "schema": 1,
        "status": "complete",
        "workflowId": str(wf_id),
        "slurmJobId": str(slurm_job_id),
        "completedAt": datetime.now().astimezone().isoformat(),
    }
    try:
        with open(temporary_path, "w", encoding="utf-8") as marker_file:
            json.dump(marker, marker_file, sort_keys=True)
            marker_file.write("\n")
        os.replace(temporary_path, marker_path)
    finally:
        if os.path.exists(temporary_path):
            os.remove(temporary_path)
    return marker_path


def extract_or_reuse_slurm_results(
    slurmClient: SlurmClient,
    slurm_job_id: str,
    local_tmp_storage: Optional[str],
    group_name: str,
    wf_id: UUID,
    message: str,
    permanent_storage_path: Optional[str],
    omero_conn=None,
    resume_enabled: bool = False,
) -> Tuple[Optional[str], str, Optional[str], str, str]:
    """Reuse durable staged results or perform the initial Slurm retrieval."""
    if permanent_storage_path:
        filename = f"{slurm_job_id}_out"
        zip_path = os.path.join(permanent_storage_path, f"{filename}.zip")
        message += (
            "\nReusing results already retrieved into permanent storage: "
            f"{permanent_storage_path}")
        return (
            None,
            permanent_storage_path,
            zip_path if os.path.isfile(zip_path) else None,
            filename,
            message,
        )
    return extract_slurm_results_zip(
        slurmClient,
        slurm_job_id,
        local_tmp_storage,
        group_name,
        wf_id,
        message,
        omero_conn=omero_conn,
        resume_enabled=resume_enabled,
    )


def extract_slurm_results_zip(
    slurmClient: SlurmClient,
    slurm_job_id: str,
    local_tmp_storage: str,
    group_name: str,
    wf_id: UUID,
    message: str,
    omero_conn=None,
    resume_enabled: bool = False,
) -> Tuple[str, str, str, str, str]:
    """Retrieve the SLURM results zip into permanent storage and extract it there.

    Performs the expensive network operations (data location extraction, zipping on SLURM,
    downloading) exactly once to avoid duplication. The archive is downloaded
    to local temporary storage first, so the SSH session does not depend on
    the speed of group storage, then copied into the results folder.

    Args:
        slurmClient: BIOMERO SlurmClient instance.
        slurm_job_id: SLURM job ID.
        local_tmp_storage: Local temporary folder that stages the download.
        group_name: Name of the OMERO group.
        wf_id: Workflow ID.
        message: Message to be returned in the tuple.
        omero_conn: Workflow connection kept alive while remote shallowing runs.
        resume_enabled: Whether the caller holds the finalize lock, so an
            unfinished attempt folder of this job can be completed instead of
            retrieving the archive again.

    Returns:
        slurm_data_path, permanent_storage_path, archive_path, filename, message

    Raises:
        RuntimeError: If any extraction step fails.
    """
    # These probes are read-only and can be replayed after a disconnect.
    read_commands = slurmClient.run_commands
    if callable(getattr(type(slurmClient), "run_commands_read_only", None)):
        read_commands = slurmClient.run_commands_read_only
    # Extract data location from SLURM log
    logger.info("Extracting data location from SLURM logfile...")
    slurm_data_path = slurmClient.extract_data_location_from_log(slurm_job_id)
    if not slurm_data_path:
        logger.error(
            f"Failed to extract data location from job {slurm_job_id}")
        raise RuntimeError(
            f"Could not extract data location from SLURM job {slurm_job_id}")

    logger.info(f"Extracted data location: {slurm_data_path}")

    # Normalize to absolute path - log may contain a relative path (e.g. "my-scratch/...")
    # which would break the 7z zip command (cd changes CWD, making relative paths wrong)
    if not slurm_data_path.startswith('/'):
        abs_result = read_commands([f'realpath "{slurm_data_path}"'])
        if abs_result.ok and abs_result.stdout.strip():
            slurm_data_path = abs_result.stdout.strip()
            logger.info(f"Resolved to absolute path: {slurm_data_path}")
        else:
            logger.warning(f"Could not resolve absolute path for '{slurm_data_path}', proceeding with relative path")

    filename = f"{slurm_job_id}_out"
    if resume_enabled:
        resumed_path = resume_result_extraction(group_name, wf_id, slurm_job_id)
        if resumed_path:
            message += f"\nALL results extracted in permanent storage: {resumed_path}"
            return (slurm_data_path, resumed_path,
                    os.path.join(resumed_path, f"{filename}.zip"), filename, message)
    else:
        logger.debug("Not looking for an unfinished result attempt: no finalize lock")

    # Poll SLURM until data/out contains files (NFS flush lag after job COMPLETED)
    out_dir = f"{slurm_data_path}/data/out"
    poll_interval = 15  # seconds
    poll_max_attempts = 20  # 20 * 15s = 5 minutes max
    for attempt in range(1, poll_max_attempts + 1):
        check_result = read_commands(
            [f"ls \"{out_dir}\" 2>/dev/null | wc -l"])
        file_count = 0
        if check_result.ok:
            try:
                file_count = int(check_result.stdout.strip())
            except (ValueError, AttributeError):
                file_count = 0
        if file_count > 0:
            logger.info(
                f"Output directory ready: {out_dir} has {file_count} file(s) (attempt {attempt})")
            break
        logger.warning(
            f"Output directory empty on SLURM (attempt {attempt}/{poll_max_attempts}): "
            f"{out_dir} — waiting {poll_interval}s for filesystem flush...")
        time.sleep(poll_interval)
    else:
        raise RuntimeError(
            f"SLURM output directory still empty after {poll_max_attempts * poll_interval}s: "
            f"{out_dir}. Job may have failed to write output.")

    shallow_remote_results(slurmClient, slurm_data_path, wf_id,
                           omero_conn=omero_conn)

    # Archive-format extension point: shallowing is independent of ZIP.
    # Create and copy zip archive from SLURM
    logger.info("Creating and copying data archive from SLURM...")
    logger.info(f"Zipping data from {slurm_data_path} as {filename}")

    # Zip data on SLURM server
    zip_result = slurmClient.zip_data_on_slurm_server(
        slurm_data_path, filename)
    if not zip_result.ok:
        logger.error(f"SLURM zip failed. stderr: {zip_result.stderr}")
        raise RuntimeError(
            f"Failed to zip data on SLURM server: {zip_result.stderr}")

    # Validate zip content on SLURM
    zip_output = zip_result.stdout or ""
    if ("No files to process" in zip_output or
        "Files: 0" in zip_output or
            "Size:       0" in zip_output):
        error_msg = ("SLURM data transfer failed: No files were transferred to SLURM (zip contains no data). "
                     "This usually indicates the original image export failed - check SLURM_Image_Transfer logs for ZARR/OME-TIFF export errors.")
        logger.error(error_msg)
        logger.error(f"Zip output indicates empty transfer: {zip_output}")
        raise RuntimeError(error_msg)

    logger.info("Successfully zipped data on SLURM server")

    # Resolve the results folder first: a configuration error then fails
    # before the download, not after it.
    permanent_storage_path = get_workflow_results_path(group_name, wf_id)
    staged_archive_path = download_result_archive(
        slurmClient, slurm_data_path, filename, local_tmp_storage)
    try:
        archive_path = copy_result_archive(
            staged_archive_path, permanent_storage_path)
    finally:
        # No retry reuses the staged archive: a failed copy downloads again.
        remove_staged_result_archive(staged_archive_path)
    extract_result_archive(
        permanent_storage_path, archive_path, wf_id, slurm_job_id)
    message += f"\nALL results extracted in permanent storage: {permanent_storage_path}"
    return slurm_data_path, permanent_storage_path, archive_path, filename, message


def download_result_archive(
    slurmClient: SlurmClient,
    slurm_data_path: str,
    filename: str,
    staging_path: str,
) -> str:
    """Download and check the results zip into local temporary storage.

    The download goes through a temporary file in ``staging_path`` and appears
    under its final name only when complete. An archive that fails the
    download or the content check is removed again.

    Args:
        slurmClient: BIOMERO SlurmClient instance.
        slurm_data_path: Folder on Slurm that holds the zip.
        filename: Name of the zip, without ``.zip`` extension.
        staging_path: Local temporary folder to download into.

    Returns:
        Path of the downloaded zip.

    Raises:
        RuntimeError: If the download fails or the archive holds no files.
    """
    archive_path = os.path.join(staging_path, f"{filename}.zip")
    logger.info(f"Downloading result archive to local storage: {staging_path}")
    try:
        slurmClient.copy_zip_locally(
            staging_path, f"{slurm_data_path}/{filename}")
        # A missing archive is reported by the validation below.
        if os.path.isfile(archive_path):
            logger.info(
                f"Download of result archive finished: {archive_path}, "
                f"{os.path.getsize(archive_path)} bytes")
        validate_result_archive(archive_path)
    except Exception as e:
        remove_staged_result_archive(archive_path)
        raise RuntimeError(f"Copy zip failed: {e}") from e
    logger.info("Successfully copied and validated zip from SLURM server")
    return archive_path


def validate_result_archive(archive_path: str) -> None:
    """Check that a downloaded results zip is readable and holds files.

    Small or highly compressible results can form a valid sub-KB ZIP, so the
    contents are checked instead of a minimum compressed size.

    Args:
        archive_path: Path of the downloaded zip.

    Raises:
        RuntimeError: If the zip is missing, unreadable or holds no files.
    """
    logger.debug(f"Validating result archive: {archive_path}")
    if not os.path.exists(archive_path):
        raise RuntimeError(f"Copied zip file not found: {archive_path}")
    try:
        with zipfile.ZipFile(archive_path, "r") as zip_ref:
            file_list = zip_ref.namelist()
    except zipfile.BadZipFile as zip_e:
        raise RuntimeError(
            f"SLURM transfer failed: Copied file is not a valid zip: {zip_e}")
    if not file_list:
        raise RuntimeError(
            "SLURM transfer failed: Zip file contains no files. Check if the "
            "original image export completed successfully.")
    meaningful_files = [
        f for f in file_list if not f.endswith("/") and f.strip()]
    if not meaningful_files:
        raise RuntimeError(
            "SLURM transfer failed: Zip contains only directories, no actual "
            "files. Check if the original image export completed successfully.")
    logger.info(
        f"Zip validation successful: {len(meaningful_files)} files found, "
        f"{os.path.getsize(archive_path)} bytes")


def copy_result_archive(staged_archive_path: str, results_path: str) -> str:
    """Copy the staged results zip into the permanent results folder.

    Args:
        staged_archive_path: Path of the zip in local temporary storage.
        results_path: Permanent results folder to copy into.

    Returns:
        Path of the zip in ``results_path``.

    Raises:
        RuntimeError: If the copy fails.
    """
    archive_path = os.path.join(
        results_path, os.path.basename(staged_archive_path))
    logger.info(f"Copying result archive to permanent storage: {results_path}")
    try:
        os.makedirs(results_path, exist_ok=True)
        shutil.copy2(staged_archive_path, archive_path)
    except OSError as e:
        raise RuntimeError(
            f"Failed to copy results to PERMANENT storage: {e}") from e
    logger.info(
        f"Copied result archive to permanent storage: {archive_path}, "
        f"{os.path.getsize(archive_path)} bytes")
    return archive_path


def remove_staged_result_archive(staged_archive_path: str) -> None:
    """Remove a results zip from local temporary storage.

    Args:
        staged_archive_path: Path of the zip in local temporary storage.
    """
    try:
        if os.path.isfile(staged_archive_path):
            os.remove(staged_archive_path)
            logger.info(f"Removed staged result archive: {staged_archive_path}")
        else:
            logger.debug(
                f"No staged result archive to remove: {staged_archive_path}")
    except OSError as e:
        # Never hide the result or the failure of the retrieval.
        logger.warning(f"Could not remove staged result archive: {e}")


def extract_result_archive(
    target_path: str,
    archive_path: str,
    wf_id: UUID,
    slurm_job_id: str,
) -> None:
    """Extract the results zip in PERMANENT storage for preservation and importer access.

    IMPORTANT: This fills PERMANENT storage for ALL workflow results (images, CSVs,
    metadata, etc.) that should NEVER be cleaned up. This serves dual purposes:
    1. Data preservation: Complete workflow results archived permanently
    2. Importer access: Images available for biomero-importer processing

    Structure: /storage/group/.analyzed/uuid/timestamp/
    - .analyzed: Marker directory for analyzed/processed results
    - uuid: Workflow UUID for organization
    - timestamp: Ensures uniqueness for multiple imports from same workflow
    - Contents: ALL result files including images, CSVs, metadata, logs, etc.

    This permanent storage preserves the complete scientific record and enables
    future analysis while providing importer access to image data. The
    retrieval marker is written only after the extraction completed.

    Args:
        target_path: Permanent results folder that holds the zip.
        archive_path: Path of the zip in ``target_path``.
        wf_id: Workflow UUID.
        slurm_job_id: SLURM job ID.

    Raises:
        RuntimeError: If the extraction fails.
    """
    logger.info(
        f"Extracting ALL workflow results in PERMANENT storage: {target_path}")
    try:
        with zipfile.ZipFile(archive_path, "r") as zip_file:
            zip_file.extractall(target_path)
            extracted_files = [
                member for member in zip_file.infolist() if not member.is_dir()]

        logger.info(
            f"ALL workflow results extracted in PERMANENT storage: {target_path}, "
            f"{len(extracted_files)} files, "
            f"{sum(member.file_size for member in extracted_files)} bytes")
        marker_path = write_result_retrieval_marker(
            target_path, wf_id, slurm_job_id)
        logger.info(
            f"Recorded completed result retrieval marker: {marker_path}")

    except Exception as e:
        raise RuntimeError(
            f"Failed to extract results in PERMANENT storage: {e}") from e


def create_metadata_csv(
    conn: BlitzGateway,
    slurmClient: SlurmClient,
    target_path: str,
    job_id: str,
    wf_id: Optional[str] = None
) -> List[str]:
    """Create metadata.csv file for importer with workflow and job metadata.

    The metadata.csv file is created in the same directory as the image files
    to ensure the importer can find it during processing.

    Args:
        conn: OMERO BlitzGateway connection.
        slurmClient: BIOMERO SlurmClient instance.
        target_path: Base path where results were extracted.
        job_id: SLURM job ID.
        wf_id: Workflow ID. Defaults to None.

    Returns:
        List of metadata.csv file paths created.
    """
    metadata_rows = []

    # Add basic job metadata
    metadata_rows.append([constants.metadata_keys.JOB_ID, str(job_id)])
    metadata_rows.append(['Import_Type', 'SLURM_Results'])
    metadata_rows.append(['Import_User', conn.getUser().getName()])
    metadata_rows.append(
        ['Import_Group', conn.getGroupFromContext().getName()])

    if slurmClient.track_workflows and wf_id:
        try:
            wf = slurmClient.workflowTracker.repository.get(wf_id)

            # Extract version from description
            version_match = re.search(r'\d+\.\d+\.\d+', wf.description)
            workflow_version = version_match.group(
                0) if version_match else "Unknown"

            # Add workflow metadata
            metadata_rows.extend([
                [constants.metadata_keys.WORKFLOW_ID, str(wf_id)],
                ['Workflow_Name', wf.name],
                ['Workflow_Version', str(workflow_version)],
                ['Workflow_Created_On', wf._created_on.isoformat()],
                ['Workflow_Modified_On', wf._modified_on.isoformat()],
                ['Workflow_Task_IDs', ", ".join(
                    [str(tid) for tid in wf.tasks])]
            ])

            # Add task metadata
            for tid in wf.tasks:
                task = slurmClient.workflowTracker.repository.get(tid)
                task_prefix = f"Task_{task.task_name}_"

                if getattr(task, 'storage_provenance', None):
                    metadata_rows.append([
                        f'{task_prefix}Storage_Provenance',
                        json.dumps(task.storage_provenance, sort_keys=True)])

                metadata_rows.extend([
                    [f'{task_prefix}ID', str(task._id)],
                    [f'{task_prefix}Name', task.task_name],
                    [f'{task_prefix}Version', task.task_version],
                    [f'{task_prefix}Status', task.status],
                    [f'{task_prefix}Input_Data', task.input_data],
                    [f'{task_prefix}Job_IDs', ", ".join(
                        [str(jid) for jid in task.job_ids])]
                ])

                # Add task parameters
                if task.params:
                    for key, value in task.params.items():
                        metadata_rows.append(
                            [f'{task_prefix}Param_{key}', str(value)])

                # Add job-specific metadata
                for jid in task.job_ids:
                    job_prefix = f"{task_prefix}Job_{jid}_"
                    metadata_rows.append(
                        [f'{job_prefix}Result_Message', task.result_message or ''])

                    if task.results and len(task.results) > 0:
                        if "command" in task.results[0]:
                            metadata_rows.append(
                                [f'{job_prefix}Command', task.results[0]['command']])
                        if "env" in task.results[0]:
                            for env_key, env_value in task.results[0]['env'].items():
                                metadata_rows.append(
                                    [f'{job_prefix}Env_{env_key}', str(env_value)])
        except Exception as e:
            logger.error(f"Failed to extract detailed workflow metadata: {e}")
            # Add minimal workflow info
            metadata_rows.append([constants.metadata_keys.WORKFLOW_ID, str(wf_id)])

    # Use the same file discovery logic as upload orders to find where to put metadata.csv
    image_files = find_supported_image_paths(target_path)

    # Create metadata.csv in same directories as image files
    created_files = []
    if image_files:
        # Group image files by directory
        directories_with_images = {}
        for img_file in image_files:
            img_dir = os.path.dirname(img_file)
            if img_dir not in directories_with_images:
                directories_with_images[img_dir] = []
            directories_with_images[img_dir].append(img_file)

        # Create metadata.csv in each directory containing images
        for img_dir, files_in_dir in directories_with_images.items():
            metadata_file = os.path.join(img_dir, 'metadata.csv')

            with open(metadata_file, 'w', newline='', encoding='utf-8') as csvfile:
                writer = csv.writer(csvfile)
                # Skip header - importer treats it as data
                writer.writerows(metadata_rows)

            created_files.append(metadata_file)
            logger.info(f"Created metadata CSV: {metadata_file}")
    else:
        # Fallback to base directory if no images found
        metadata_file = os.path.join(target_path, 'metadata.csv')
        logger.warning(
            f"No image files found, creating metadata.csv in base directory: {metadata_file}")

        with open(metadata_file, 'w', newline='', encoding='utf-8') as csvfile:
            writer = csv.writer(csvfile)
            # Skip header - importer treats it as data
            writer.writerows(metadata_rows)

        created_files = [metadata_file]

    logger.info(
        f"Metadata CSV written successfully with {len(metadata_rows)} data rows to {len(created_files)} locations")
    return created_files


def initialize_importer_integration() -> bool:
    """Initialize biomero-importer integration if available.

    Returns:
        True if initialization successful.

    Raises:
        RuntimeError: If importer is not enabled, not available, or initialization fails.
    """
    if not IMPORTER_ENABLED:
        logger.error(
            "IMPORTER_ENABLED is false - cannot initialize importer integration")
        raise RuntimeError(
            "Importer is not enabled. Set IMPORTER_ENABLED=true to use dataset import functionality.")

    if not IMPORTER_AVAILABLE:
        logger.error("biomero-importer module is not available")
        raise RuntimeError(
            "biomero-importer not available. Please ensure it is properly installed.")

    # Check environment variables
    import os
    db_url = os.getenv("INGEST_TRACKING_DB_URL")
    logger.info(
        f"Environment check - INGEST_TRACKING_DB_URL present: {bool(db_url)}")
    if db_url:
        logger.info(f"Database URL: {_mask_url(db_url)}")

    try:
        # Use importer's own initialization
        from biomero_importer.utils.initialize import initialize_db

        init_result = initialize_db()

        if init_result:
            logger.info("IngestTracker initialized successfully")
            return True
        else:
            logger.error("Failed to initialize IngestTracker")
            raise RuntimeError("Failed to initialize importer database")
    except (ImportError, AttributeError) as import_error:
        # Fallback to manual initialization
        if not db_url:
            logger.error(
                "Environment variable 'INGEST_TRACKING_DB_URL' not set")
            raise RuntimeError(
                "INGEST_TRACKING_DB_URL not set and importer initialization failed")

        config = {"ingest_tracking_db": db_url}

        try:
            init_result = initialize_ingest_tracker(config)
            if init_result:
                logger.info("IngestTracker initialized successfully")
                return True
            else:
                logger.error("Failed to initialize IngestTracker")
                raise RuntimeError(
                    "Failed to initialize IngestTracker manually")
        except Exception as e:
            logger.error(
                f"Unexpected error during IngestTracker initialization: {e}", exc_info=True)
            raise RuntimeError(
                f"Unexpected error during IngestTracker initialization: {e}")


def create_upload_order(order_dict: Dict[str, Any]) -> None:
    """Create upload order in importer database.

    Args:
        order_dict: Upload order information containing UUID, files, and metadata.

    Raises:
        RuntimeError: If importer is not enabled/available or order creation fails.
    """
    if not IMPORTER_ENABLED:
        logger.error("Cannot create upload order: IMPORTER_ENABLED is false")
        raise RuntimeError(
            "Cannot create upload order: Importer is not enabled")

    if not IMPORTER_AVAILABLE:
        logger.error(
            "Cannot create upload order: biomero-importer not available")
        raise RuntimeError(
            "Cannot create upload order: biomero-importer not available")

    try:
        import_options = order_dict.get("ImportOptions", {})
        if import_options.get("schema") == 2:
            if not IMPORTER_ORDER_API_AVAILABLE:
                raise RuntimeError(
                    "Importer lifecycle order API is not available"
                )
            if submit_import_order(order_dict) != str(order_dict["UUID"]):
                raise RuntimeError("Importer did not acknowledge the upload order")
        else:
            # Preserve the established database writer for legacy importers.
            if not log_ingestion_step(order_dict, STAGE_NEW_ORDER):
                raise RuntimeError("Could not persist the upload order")
        logger.info(f"Created upload order: {order_dict['UUID']}")
    except Exception as e:
        logger.error(f"Failed to create upload order: {e}")
        raise


def poll_import_status(
    uuid: str,
    conn: BlitzGateway = None,
    timeout: int = IMPORT_POLL_TIMEOUT_SECONDS,
    poll_interval: int = IMPORT_POLL_INTERVAL_SECONDS,
    backoff_after: int = IMPORT_POLL_BACKOFF_AFTER_SECONDS,
    max_poll_interval: int = IMPORT_POLL_MAX_INTERVAL_SECONDS,
) -> Tuple[bool, str]:
    """Poll the importer database for import completion status.

    Args:
        uuid: The UUID of the import order to monitor
        conn: OMERO BlitzGateway connection (optional, for keepAlive in long polls)
        timeout: Maximum time to wait in seconds (default: 24 hours)
        poll_interval: Initial time between polls in seconds (default: 5)
        backoff_after: Seconds without a stage change before polling backs off
        max_poll_interval: Maximum time between polls in seconds (default: 60)

    Returns:
        Tuple of (success: bool, message: str)
        success=True if import completed successfully
        success=False if import failed or timed out
    """
    if not IMPORTER_ENABLED or not IMPORTER_AVAILABLE:
        return False, "Importer not available for status polling"

    # Ensure uuid is always a string to avoid PostgreSQL type casting issues
    uuid_str = str(uuid)
    logger.info(
        "Starting import status polling for UUID %s (timeout=%ss, "
        "initial interval=%ss, maximum interval=%ss)",
        uuid_str,
        timeout,
        poll_interval,
        max_poll_interval,
    )

    try:
        if timeout <= 0 or poll_interval <= 0 or backoff_after < 0:
            raise ValueError(
                "Polling timeout and interval must be positive, and "
                "backoff_after cannot be negative"
            )
        if max_poll_interval < poll_interval:
            raise ValueError(
                "Maximum poll interval cannot be shorter than the initial "
                "poll interval"
            )

        start_time = time.monotonic()
        last_stage_change = start_time
        last_observed_stage = object()
        current_interval = float(poll_interval)
        tracker = get_ingest_tracker()

        if not tracker:
            return False, "Could not get ingest tracker instance"

        Session = tracker.Session

        while (time.monotonic() - start_time) < timeout:
            observed_stage = None
            try:
                with Session() as session:
                    # Get the latest status for this UUID
                    latest_entry = session.query(IngestionTracking)\
                        .filter(IngestionTracking.uuid == uuid_str)\
                        .order_by(IngestionTracking.timestamp.desc())\
                        .first()

                    if not latest_entry:
                        logger.warning(
                            f"No import entries found for UUID {uuid_str}")
                    else:
                        observed_stage = latest_entry.stage
                        logger.debug(
                            f"Current import stage for {uuid_str}: "
                            f"{observed_stage}")

                        if observed_stage == STAGE_IMPORTED:
                            elapsed = time.monotonic() - start_time
                            return True, (
                                "Import completed successfully after "
                                f"{elapsed:.1f} seconds"
                            )

                        if observed_stage == STAGE_INGEST_FAILED:
                            error_msg = (
                                latest_entry.description
                                or "Import failed with unknown error"
                            )
                            return False, f"Import failed: {error_msg}"

                        # Still in progress (STAGE_NEW_ORDER,
                        # STAGE_INGEST_STARTED, etc.).

            except Exception as db_error:
                logger.warning(
                    f"Database query error during polling: {db_error}")

            # Keep OMERO connection alive during long waits (similar to batched script)
            if conn:
                try:
                    conn.keepAlive()
                except Exception as keepalive_error:
                    logger.warning(
                        f"Failed to keep OMERO connection alive: {keepalive_error}")

            now = time.monotonic()
            if observed_stage != last_observed_stage:
                # Be responsive again whenever the importer advances.
                last_observed_stage = observed_stage
                last_stage_change = now
                current_interval = float(poll_interval)
            elif now - last_stage_change >= backoff_after:
                current_interval = min(
                    float(max_poll_interval),
                    current_interval * 2,
                )

            remaining = timeout - (time.monotonic() - start_time)
            if remaining <= 0:
                break
            sleep_for = min(current_interval, remaining)
            logger.debug(
                "Next importer status poll for %s in %.1f seconds",
                uuid_str,
                sleep_for,
            )
            time.sleep(sleep_for)

        # Timeout reached
        elapsed = time.monotonic() - start_time
        return False, f"Import polling timed out after {elapsed:.1f} seconds"

    except Exception as e:
        logger.error(f"Error during import status polling: {e}", exc_info=True)
        return False, f"Error during polling: {str(e)}"


def wait_for_import_completion(upload_orders: List[Dict[str, Any]],
                               conn: BlitzGateway = None,
                               timeout: int = IMPORT_POLL_TIMEOUT_SECONDS,
                               poll_interval: int = IMPORT_POLL_INTERVAL_SECONDS,
                               task_id: UUID = None,
                               slurmClient: SlurmClient = None) -> Tuple[bool, str, List[str]]:
    """Wait for completion of multiple import orders.

    Args:
        upload_orders: List of upload order dictionaries
        conn: OMERO BlitzGateway connection (optional, for keepAlive during long waits)
        timeout: Maximum time to wait per order in seconds
        poll_interval: Time between polls in seconds
        task_id: Task ID for workflow tracking (optional)
        slurmClient: SLURM client for task status updates (optional)

    Returns:
        Tuple of (all_success: bool, summary_message: str, failed_uuids: List[str])
    """
    if not upload_orders:
        return True, "No upload orders to wait for", []

    logger.info(
        f"Waiting for completion of {len(upload_orders)} import orders")

    # Note: Removed unnecessary IMPORTING_DATA status update to reduce noise

    successful_imports = []
    failed_imports = []

    for order in upload_orders:
        uuid = order.get('UUID')
        if not uuid:
            failed_imports.append("Unknown UUID")
            continue

        # Ensure uuid is always a string to avoid PostgreSQL type casting issues
        uuid_str = str(uuid)
        logger.info(f"Polling import status for UUID {uuid_str}")
        success, message = poll_import_status(
            uuid_str, conn, timeout, poll_interval)

        if success:
            successful_imports.append(uuid_str)
            logger.info(f"Import successful for {uuid_str}: {message}")
        else:
            failed_imports.append(uuid_str)
            logger.error(f"Import failed for {uuid_str}: {message}")

    total_orders = len(upload_orders)
    success_count = len(successful_imports)
    failed_count = len(failed_imports)

    summary = f"Import results: {success_count}/{total_orders} successful"
    if failed_count > 0:
        summary += f", {failed_count} failed"

    all_successful = failed_count == 0

    return all_successful, summary, failed_imports


def create_upload_orders_for_results(
    group_name: str,
    username: str,
    destination_type: str,
    destination_id: int,
    results_path: str,
    wf_id: UUID,
    client: Any = None,
    canonical_inputs=None,
    remote_receipts=(),
    submit=True,
) -> List[Dict[str, Any]]:
    """Build orders for SLURM results (images and optionally label zarrs).

    With ``submit=False``, return the complete plan without enqueueing it.
    Finalization persists this plan before submitting any of its orders.

    Args:
        group_name: OMERO group name.
        username: Username creating the order.
        destination_type: Destination type ('Dataset', 'Screen', etc.).
        destination_id: Destination ID in OMERO.
        results_path: Path to results in importer storage.
        wf_id: Workflow UUID for tracking.
        client: OMERO script client for accessing input parameters (optional).

    Returns:
        List of created upload orders.
    """

    if not IMPORTER_AVAILABLE:
        logger.error(
            "Cannot create upload orders: biomero-importer not available")
        return []

    orders = []

    lifecycle_options = build_shallow_import_options(
        canonical_inputs,
        client,
        **({"remote_receipts": remote_receipts} if remote_receipts else {}),
    )
    if lifecycle_options is not None:
        image_files = select_lifecycle_import_paths(results_path)
        if not image_files:
            logger.warning(
                "No image files found for importer lifecycle processing in %s",
                results_path,
            )
            return []
        order = {
            "Group": group_name,
            "Username": username,
            "DestinationID": destination_id,
            "DestinationType": destination_type,
            "UUID": str(uuid.uuid4()),
            "Files": image_files,
            "ImportOptions": lifecycle_options,
            "wf_id": wf_id,
            "source": "SLURM_Results_Lifecycle",
        }
        if submit:
            create_upload_order(order)
        logger.info(
            "Prepared %s result path(s) for BIOMERO.importer asynchronous "
            "shallow evaluation, normalization, and registration planning",
            len(image_files),
        )
        return [order]

    # From here down, retain the established user-controlled import behavior.
    import_label_zarrs = (
        unwrap(client.getInput(constants.results.IMPORT_LABEL_ZARRS))
        if client else True
    )
    import_only_labels = (
        unwrap(client.getInput(constants.results.IMPORT_ONLY_LABELS))
        if client else True
    )
    label_zarr_files = (
        find_label_zarr_paths(results_path) if import_label_zarrs else []
    )
    image_files = find_supported_image_paths(results_path)

    if not image_files and not label_zarr_files:
        logger.warning(
            f"No image files matched extensions {SUPPORTED_IMAGE_EXTENSIONS}")

    # Determine if we should skip main image import (only when both label options are true AND labels exist)
    skip_main_images = import_label_zarrs and import_only_labels and len(label_zarr_files) > 0
    
    # Safety check: if Import_Only_Labels=true but no label zarrs found, warn and import main images
    if import_label_zarrs and import_only_labels and len(label_zarr_files) == 0:
        logger.warning("Import_Only_Labels=true but no label zarr directories found. Falling back to main image import to avoid empty import.")
        skip_main_images = False

    # Create order for image files if any exist (unless we're only importing labels)
    if image_files and not skip_main_images:
        image_order = {
            "Group": group_name,
            "Username": username,
            "DestinationID": destination_id,
            "DestinationType": destination_type,
            # Generate unique order ID (importer needs string)
            "UUID": str(uuid.uuid4()),
            "Files": image_files,
            "wf_id": wf_id,
            "source": "SLURM_Results"
        }
        if submit:
            create_upload_order(image_order)
        orders.append(image_order)
        logger.info(f"Created image upload order for {len(image_files)} files")
    elif image_files and skip_main_images:
        logger.info(f"Skipping main image import for {len(image_files)} files (Import_Only_Labels=true, {len(label_zarr_files)} label zarr directories found)")

    # Create orders for label zarr directories if enabled and found
    if import_label_zarrs and label_zarr_files:
        label_order = {
            "Group": group_name,
            "Username": username,
            "DestinationID": destination_id,
            "DestinationType": destination_type,
            # Generate unique order ID (importer needs string)
            "UUID": str(uuid.uuid4()),
            "Files": label_zarr_files,
            "wf_id": wf_id,
            "source": "SLURM_Results_Labels"
        }
        if submit:
            create_upload_order(label_order)
        orders.append(label_order)
        logger.info(f"Created label zarr upload order for {len(label_zarr_files)} label zarr directories")
    elif import_label_zarrs:
        logger.info("No label zarr directories found (Import_Label_Zarrs=true but workflow likely produced non-zarr results)")
    else:
        logger.info("Label zarr import is disabled")

    return orders


def rename_files_in_importer_storage(client: Any, results_path: str) -> Tuple[str, Dict[str, str]]:
    """Rename files and directories in importer storage according to rename pattern.

    Handles both regular image files and zarr directories. Zarr directories
    are renamed as complete units while preserving their internal structure.

    Args:
        client: OMERO script client for accessing rename settings.
        results_path: Path to results in importer storage.

    Returns:
        Tuple of (status message, og_name_map) where og_name_map maps each
        new file path to its pre-rename original filename. Callers should pass
        this to saveImagesToOmeroAsAttachments so attachment matching still
        works even when files have been renamed to an arbitrary pattern.
    """

    # Check if renaming is enabled
    rename_enabled = unwrap(client.getInput(
        constants.results.OUTPUT_ATTACH_NEW_DATASET_RENAME))
    if not rename_enabled:
        return "\\nFile renaming skipped (disabled)", {}

    # Find all image files and zarr directories in results path
    all_files = []
    zarr_dirs = []
    
    for root, dirs, files in os.walk(results_path):
        # Check for zarr directories - collect them but do NOT descend into them.
        # Label zarrs (*.zarr/labels/*/zarr) are internal zarr structure and should
        # not be treated as independent rename targets. Walking into zarr dirs also
        # causes a path-invalidation bug: after the parent zarr is renamed, any
        # child zarr paths collected earlier no longer exist.
        zarr_subdirs = [d for d in dirs if d.endswith('.zarr')]
        for dir_name in zarr_subdirs:
            zarr_path = os.path.join(root, dir_name)
            zarr_dirs.append(zarr_path)
        # Prune zarr dirs so os.walk does not descend into them
        dirs[:] = [d for d in dirs if not d.endswith('.zarr')]

        # Check for regular image files
        for file in files:
            file_path = os.path.join(root, file)
            if any(file_path.endswith(ext) for ext in SUPPORTED_IMAGE_EXTENSIONS):
                all_files.append(file_path)
    
    # Process zarr directories first (they take precedence)
    for zarr_path in zarr_dirs:
        all_files.append(zarr_path)

    renamed_count = 0
    message = ""
    og_name_map: Dict[str, str] = {}  # new_path -> pre-rename basename

    for file_path in all_files:
        try:
            # The pre-rename basename is the actual result filename before the user
            # pattern is applied — e.g. "fractal_cellpose_sam_segmentation_merged_z01_t01.tiff".
            # This is stored in og_name_map so similarity matching in
            # saveImagesToOmeroAsAttachments still works after files are renamed.
            # Do NOT use getOriginalFilename(file_path) here: its regex requires a dot
            # in the stem and produces garbage (e.g. "coreKrawczyk/.analyzed") for
            # common result filenames that lack an embedded extension in the stem.
            pre_rename_basename = os.path.basename(file_path)

            # Extract original filename for rename pattern substitution.
            # Pass only the basename — getOriginalFilename's regex can match
            # directory components (e.g. ".analyzed") if given a full path.
            original_filename = getOriginalFilename(pre_rename_basename)

            # Generate new filename using rename pattern
            new_filename = rename_import_file(
                client, file_path, original_filename)

            # Create new file path
            file_dir = os.path.dirname(file_path)
            new_file_path = os.path.join(file_dir, new_filename)

            # Only rename if the names are actually different
            if os.path.basename(file_path) != new_filename:
                logger.info(
                    f"Renaming: {os.path.basename(file_path)} -> {new_filename}")

                # Ensure target is unique — add a counter suffix if names collide
                # (e.g. a static rename pattern applied to multiple result files)
                if os.path.exists(new_file_path):
                    first_dot = new_filename.find('.')
                    name_base = new_filename[:first_dot] if first_dot != -1 else new_filename
                    name_rest = new_filename[first_dot:] if first_dot != -1 else ''
                    counter = 2
                    while os.path.exists(os.path.join(file_dir, f"{name_base}_{counter}{name_rest}")):
                        counter += 1
                    new_filename = f"{name_base}_{counter}{name_rest}"
                    new_file_path = os.path.join(file_dir, new_filename)
                    logger.info(f"Name collision; using unique name: {new_filename}")

                # For zarr directories, add small delay and permission check
                if file_path.endswith('.zarr'):
                    import time
                    time.sleep(1)  # Brief delay to let any file handles settle
                    
                    # Check basic permissions
                    try:
                        # Test if we can write to the parent directory
                        parent_dir = os.path.dirname(file_path)
                        test_file = os.path.join(parent_dir, '.test_write_permission')
                        with open(test_file, 'w') as f:
                            f.write('test')
                        os.remove(test_file)
                    except Exception as perm_e:
                        logger.error(f"Permission check failed for {parent_dir}: {perm_e}")
                        message += f"\nWarning: No write permission for zarr rename in {parent_dir}: {perm_e}"
                        continue

                # Perform the rename (works for both files and directories)
                os.rename(file_path, new_file_path)
                renamed_count += 1
                file_type = "directory" if os.path.isdir(new_file_path) else "file"
                logger.info(f"Successfully renamed {file_type}: {new_file_path}")
                og_name_map[new_file_path] = pre_rename_basename

            else:
                logger.debug(
                    f"No rename needed for: {os.path.basename(file_path)}")
                og_name_map[file_path] = pre_rename_basename

        except PermissionError as pe:
            logger.error(f"Permission denied renaming {file_path}: {pe}")
            logger.error(f"Source exists: {os.path.exists(file_path)}, Source is dir: {os.path.isdir(file_path)}")
            logger.error(f"Parent dir writable: {os.access(os.path.dirname(file_path), os.W_OK)}")
            if file_path.endswith('.zarr'):
                message += f"\\nWarning: Permission denied renaming zarr directory {os.path.basename(file_path)}. This is often due to filesystem permissions or the directory being in use. The zarr will be imported with its original name."
            else:
                message += f"\\nWarning: Permission denied renaming {os.path.basename(file_path)}: {pe}"
        except Exception as e:
            logger.error(f"Failed to rename file/directory {file_path}: {e}")
            message += f"\\nWarning: Failed to rename {os.path.basename(file_path)}: {e}"

    if renamed_count > 0:
        message += f"\\nRenamed {renamed_count} files/directories in importer storage"
        logger.info(f"Completed renaming {renamed_count} files/directories")
    else:
        message += "\\nNo files/directories needed renaming"
        logger.info("No files/directories required renaming")

    return message, og_name_map


def add_metadata_to_imported_images(
    conn: BlitzGateway,
    slurmClient: SlurmClient,
    destination_id: int,
    order_uuids: List[str],
    wf_id: str,
    job_id: str,
    destination_type: str = "Dataset",
    input_images: Optional[List[Any]] = None,
    og_name_map: Optional[Dict[str, str]] = None,
    roi_label_pattern: str = "",
    roi_pairs: Optional[List[Tuple[int, int]]] = None,
    provenance_targets=None,
) -> str:
    """Add metadata to images/plates imported by biomero-importer using UUID search.

    For Dataset workflows: Searches for images and adds metadata to individual images.
    For Screen workflows: Searches for plates and adds metadata to plates themselves.

    Args:
        conn: OMERO BlitzGateway connection
        slurmClient: SlurmClient instance
        destination_id: ID of the dataset/screen containing imported images/plates
        order_uuids: List of upload order UUIDs to search for
        wf_id: Workflow UUID for metadata
        job_id: SLURM job ID for metadata
        destination_type: Type of destination ("Dataset" or "Screen")

    Returns:
        Status message describing metadata addition results
    """
    try:
        messages = []
        # For Screen destinations (plate workflows), retain plate-level metadata,
        # then continue discovering imported images for exact ROI source pairs.
        if destination_type.lower() == "screen":
            plate_message = add_metadata_to_imported_plates(
                conn, slurmClient, destination_id, order_uuids, wf_id, job_id,
                provenance_targets=provenance_targets)
            if plate_message:
                messages.append(plate_message)
        
        # For Dataset destinations (image workflows), add metadata to images
        if not order_uuids:
            messages.append("No upload order UUIDs provided for image search")
            return "\n".join(messages)

        logger.info(f"Searching for images imported with UUIDs: {order_uuids}")

        # Search for images with any of the import order UUIDs in their annotations
        # biomero-importer adds the order UUID as metadata to each imported image
        query_service = conn.getQueryService()

        imported_images = []

        for uuid in order_uuids:
            # HQL to find images with this specific UUID in map annotations
            hql = """
            SELECT DISTINCT img.id, img.name
            FROM Image img
            JOIN img.annotationLinks ial
            JOIN ial.child ann
            JOIN ann.mapValue mv
            WHERE TYPE(ann) = MapAnnotation
            AND mv.value = :uuid
            """

            import omero.sys
            params = omero.sys.ParametersI()
            params.addString("uuid", uuid)

            results = query_service.projection(hql, params, conn.SERVICE_OPTS)

            if results:
                image_ids = [result[0].val for result in results]
                uuid_images = [conn.getObject("Image", img_id)
                               for img_id in image_ids]
                uuid_images = [img for img in uuid_images if img is not None]
                imported_images.extend(uuid_images)
                logger.info(f"Found {len(uuid_images)} images for UUID {uuid}")
            else:
                logger.warning(f"No images found with UUID {uuid}")

        # Remove duplicates (shouldn't happen but just in case)
        seen_ids = set()
        unique_images = []
        for img in imported_images:
            if img.getId() not in seen_ids:
                unique_images.append(img)
                seen_ids.add(img.getId())
        imported_images = unique_images

        if not imported_images and destination_type.lower() == "dataset":
            # Fallback for datasets: search images directly (dataset workflows only)
            logger.info(f"No images found with order UUIDs, checking dataset {destination_id}")
            dataset_obj = conn.getObject("Dataset", destination_id)
            if dataset_obj:
                imported_images = list(dataset_obj.listChildren())
                logger.info(f"Fallback: found {len(imported_images)} images in dataset")

        if not imported_images:
            messages.append("No imported images found for metadata addition")
            return "\n".join(messages)

        logger.info(f"Adding metadata to {len(imported_images)} imported images")

        # Build result → source mapping using the same helper as the attachment path.
        # Imported image names are post-rename; og_name_map reverse-lookup resolves them
        # back to pre-rename basenames so similarity matching works correctly.
        source_matches = match_results_to_inputs(
            [img.getName() for img in imported_images],
            input_images or [],
            og_name_map
        ) if input_images else []

        # Add metadata to each imported image (same pattern as SLURM_Get_Results.py)
        metadata_added = 0
        metadata_reduced = 0
        for result_index, img in enumerate(imported_images):
            if destination_type.lower() == "dataset":
                try:
                    annotation_status = add_image_annotations(
                        conn, slurmClient, img.getId(), job_id, wf_id=wf_id)
                    if annotation_status == "complete":
                        metadata_added += 1
                    elif annotation_status == "reduced":
                        metadata_reduced += 1
                except Exception as img_error:
                    logger.warning(f"Failed to add metadata to image {img.getId()}: {img_error}")

            if input_images:
                try:
                    source_img = (source_matches[result_index]
                                  if result_index < len(source_matches)
                                  else None)
                    if source_img:
                        match_name = img.getName()
                        if og_name_map:
                            for current_path, pre_rename in og_name_map.items():
                                if os.path.basename(current_path) == img.getName():
                                    match_name = pre_rename
                                    break
                        if roi_pairs is not None:
                            roi_pairs.append((
                                int(img.getId()), int(source_img.getId()),
                                match_name, source_img.getName()))
                            logger.info(
                                f"Queued imported result image {img.getId()} for "
                                f"automatic ROI selection against source "
                                f"{source_img.getId()}")
                        source_tag = f"source: {source_img.getName()} (id: {source_img.getId()})"
                        existing_desc = img.getDescription() or ""
                        if source_tag not in existing_desc:
                            new_desc = (existing_desc + " | " + source_tag).strip(" |")
                            img._obj.setDescription(rstring(new_desc))
                            conn.getUpdateService().saveAndReturnObject(img._obj)
                            logger.debug(
                                f"Updated description of image {img.getId()} with source: "
                                f"{source_img.getName()} (id={source_img.getId()})")
                except Exception as desc_error:
                    logger.warning(
                        f"Could not update description for image {img.getId()}: {desc_error}")

        if destination_type.lower() == "dataset":
            if metadata_added == len(imported_images):
                message = f"Added workflow metadata to {metadata_added}/{len(imported_images)} imported images"
            else:
                message = (
                    f"WARNING: Workflow metadata for {len(imported_images)} imported images: "
                    f"{metadata_added} complete, {metadata_reduced} reduced, "
                    f"{len(imported_images) - metadata_added - metadata_reduced} incomplete. "
                    "Imported data remains available. Details: activity log (i button).")
        else:
            message = f"Matched {len(imported_images)} imported screen images to workflow inputs"
        messages.append(message)
        logger.info(message)

        return "\n".join(messages)

    except Exception as e:
        error_msg = (
            f"WARNING: Could not complete metadata for imported images: {e}. "
            "Details: activity log (i button).")
        logger.error(error_msg, exc_info=True)
        return error_msg


def add_metadata_to_imported_plates(
    conn: BlitzGateway,
    slurmClient: SlurmClient,
    destination_id: int,
    order_uuids: List[str],
    wf_id: str,
    job_id: str,
    provenance_targets=None,
) -> str:
    """Add metadata to plates imported by biomero-importer using UUID search.
    
    For plate workflows, add metadata to the plate itself rather than individual images.
    This is more appropriate as the workflow operates on the plate level.
    
    Args:
        conn: OMERO BlitzGateway connection
        slurmClient: SlurmClient instance
        destination_id: Screen ID containing imported plates
        order_uuids: List of upload order UUIDs to search for
        wf_id: Workflow UUID for metadata
        job_id: SLURM job ID for metadata
        
    Returns:
        Status message describing metadata addition results
    """
    try:
        if not order_uuids:
            return "No upload order UUIDs provided for plate search"

        logger.info(f"Searching for plates imported with UUIDs: {order_uuids}")

        # Search for plates with any of the import order UUIDs in their annotations
        query_service = conn.getQueryService()
        imported_plates = []

        for uuid in order_uuids:
            # HQL to find plates with this specific UUID in map annotations
            hql = """
            SELECT DISTINCT plate.id, plate.name
            FROM Plate plate
            JOIN plate.annotationLinks pal
            JOIN pal.child ann
            JOIN ann.mapValue mv
            WHERE TYPE(ann) = MapAnnotation
            AND mv.value = :uuid
            """

            import omero.sys
            params = omero.sys.ParametersI()
            params.addString("uuid", uuid)

            results = query_service.projection(hql, params, conn.SERVICE_OPTS)

            if results:
                plate_ids = [result[0].val for result in results]
                uuid_plates = [conn.getObject("Plate", plate_id)
                              for plate_id in plate_ids]
                uuid_plates = [plate for plate in uuid_plates if plate is not None]
                imported_plates.extend(uuid_plates)
                logger.info(f"Found {len(uuid_plates)} plates for UUID {uuid}")
            else:
                logger.warning(f"No plates found with UUID {uuid}")

        # Remove duplicates
        seen_ids = set()
        unique_plates = []
        for plate in imported_plates:
            if plate.getId() not in seen_ids:
                unique_plates.append(plate)
                seen_ids.add(plate.getId())
        imported_plates = unique_plates

        if not imported_plates:
            # Fallback: check screen for recently imported plates
            logger.info(f"No plates found with order UUIDs, checking screen {destination_id}")
            screen_obj = conn.getObject("Screen", destination_id)
            if screen_obj:
                # Get all plates and try to find ones with import UUIDs
                all_plates = list(screen_obj.listChildren())
                for plate in all_plates:
                    # Check if this plate has any of our UUIDs in its metadata
                    annotations = plate.listAnnotations()
                    for ann in annotations:
                        if hasattr(ann, 'getMapValue') and ann.getMapValue():
                            for key, value in ann.getMapValue():
                                if value in order_uuids:
                                    imported_plates.append(plate)
                                    break
                            if plate in imported_plates:
                                break
                logger.info(f"Fallback: found {len(imported_plates)} plates in screen with matching UUIDs")

        if not imported_plates:
            return "No imported plates found for metadata addition"

        logger.info(f"Adding metadata to {len(imported_plates)} imported plates")

        # Add metadata to each imported plate
        if provenance_targets is not None:
            provenance_targets.extend(imported_plates)
        metadata_added = 0
        metadata_reduced = 0
        for plate in imported_plates:
            try:
                # Add annotations to the plate (using same pattern but for plate objects)
                annotation_status = add_plate_annotations(
                    conn, slurmClient, plate.getId(), job_id, wf_id=wf_id)
                if annotation_status == "complete":
                    metadata_added += 1
                elif annotation_status == "reduced":
                    metadata_reduced += 1
            except Exception as plate_error:
                logger.warning(f"Failed to add metadata to plate {plate.getId()}: {plate_error}")

        message = (
            f"Workflow metadata for {len(imported_plates)} imported plates: "
            f"{metadata_added} complete, {metadata_reduced} reduced, "
            f"{len(imported_plates) - metadata_added - metadata_reduced} incomplete")
        if metadata_added != len(imported_plates):
            message = (
                f"WARNING: {message}. Imported data remains available. "
                "Details: activity log (i button).")
        logger.info(message)
        return message

    except Exception as e:
        error_msg = (
            f"WARNING: Could not complete metadata for imported plates: {e}. "
            "Details: activity log (i button).")
        logger.error(error_msg, exc_info=True)
        return error_msg


def rename_label_images_in_omero(
    conn: BlitzGateway,
    orders: List[Dict[str, Any]]
) -> str:
    """Rename label zarr images in OMERO to include their parent zarr name.

    When importing label zarrs, all labels from one workflow run share the same
    name (e.g. 'fractal_cellpose_sam_segmentation') with no way to tell which
    parent image they belong to. This function renames them in OMERO to:
        'ParentStem [label_name]'
    e.g. 'Cell-Granules_result.tif [fractal_cellpose_sam_segmentation]'

    This follows the same convention as multi-series files:
        'Swiss Rolls GM1748.lif [TileScan_Day10_730]'

    The path structure in the order is:
        /.../ParentName.zarr/labels/label_name.zarr

    Args:
        conn: OMERO BlitzGateway connection.
        orders: List of upload orders (only label orders are processed).

    Returns:
        Status message describing renames performed.
    """
    label_orders = [o for o in orders if o.get('source') == 'SLURM_Results_Labels']
    if not label_orders:
        return ""

    import omero.sys
    update_service = conn.getUpdateService()
    query_service = conn.getQueryService()
    renamed_count = 0
    message = ""

    for order in label_orders:
        order_uuid = order.get('UUID')
        files = order.get('Files', [])
        if not order_uuid or not files:
            continue

        # Build filepath -> new OMERO name from path structure
        filepath_to_name = {}
        for fpath in files:
            if '/labels/' not in fpath:
                continue
            parent_part, label_part = fpath.split('/labels/', 1)
            parent_stem = os.path.basename(parent_part)
            if parent_stem.endswith('.zarr'):
                parent_stem = parent_stem[:-5]
            label_stem = os.path.basename(label_part)
            if label_stem.endswith('.zarr'):
                label_stem = label_stem[:-5]
            filepath_to_name[fpath] = f"{parent_stem} [{label_stem}]"

        if not filepath_to_name:
            logger.warning(f"No label paths with /labels/ structure in order {order_uuid}")
            continue

        # Find images biomero-importer tagged with this order UUID
        hql = """
            SELECT DISTINCT img.id
            FROM Image img
            JOIN img.annotationLinks ial
            JOIN ial.child ann
            JOIN ann.mapValue mv
            WHERE TYPE(ann) = MapAnnotation
            AND mv.value = :uuid
        """
        params_i = omero.sys.ParametersI()
        params_i.addString("uuid", order_uuid)
        results = query_service.projection(hql, params_i, conn.SERVICE_OPTS)
        if not results:
            logger.warning(f"No images found for label order UUID {order_uuid}")
            continue

        image_ids = [r[0].val for r in results]
        new_names = list(filepath_to_name.values())

        if len(image_ids) == len(files):
            # 1-to-1 match by order position
            for img_id, fpath in zip(image_ids, files):
                new_name = filepath_to_name.get(fpath)
                if not new_name:
                    continue
                img = conn.getObject("Image", img_id)
                if img and img.getName() != new_name:
                    img_obj = img._obj
                    img_obj.name = rstring(new_name)
                    update_service.saveObject(img_obj, conn.SERVICE_OPTS)
                    renamed_count += 1
                    logger.info(f"Renamed label image {img_id}: '{img.getName()}' -> '{new_name}'")
        else:
            # Count mismatch: match by label stem in current image name
            logger.warning(
                f"Image count ({len(image_ids)}) != file count ({len(files)}) "
                f"for label order {order_uuid}, falling back to name-based matching")
            for img_id in image_ids:
                img = conn.getObject("Image", img_id)
                if not img:
                    continue
                current_name = img.getName()
                matched_name = None
                for fpath, new_name in filepath_to_name.items():
                    label_stem = os.path.basename(fpath.split('/labels/')[-1])
                    if label_stem.endswith('.zarr'):
                        label_stem = label_stem[:-5]
                    if label_stem and label_stem in current_name:
                        matched_name = new_name
                        break
                if matched_name and current_name != matched_name:
                    img_obj = img._obj
                    img_obj.name = rstring(matched_name)
                    update_service.saveObject(img_obj, conn.SERVICE_OPTS)
                    renamed_count += 1
                    logger.info(f"Renamed label image {img_id}: '{current_name}' -> '{matched_name}'")

    if renamed_count > 0:
        message = f"\nRenamed {renamed_count} label image(s) in OMERO to include parent zarr name"
    logger.info(f"Label image OMERO rename: {renamed_count} image(s) renamed")
    return message


def add_plate_annotations(conn, slurmClient, plate_id, job_id, wf_id=None):
    """Add workflow metadata annotations to a plate"""
    return add_object_annotations(conn, slurmClient, "Plate", plate_id, job_id, wf_id)


def add_image_annotations(conn, slurmClient, object_id, job_id, wf_id=None):
    """Add workflow metadata annotations to an image"""
    return add_object_annotations(conn, slurmClient, "Image", object_id, job_id, wf_id)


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


def post_provenance_map_annotation(
    conn: BlitzGateway,
    object_type: str,
    object_id: int,
    kv_dict: Dict[str, str],
    ns: str,
    across_groups: bool = False,
) -> Tuple[Optional[int], str]:
    """Try the historical full view, reducing it only on an index-size error.

    Full values remain in the workflow CSV and event store. Keep this helper
    identical in both result scripts: OMERO downloads scripts independently.

    Args:
        conn (BlitzGateway): Open OMERO connection.
        object_type (str): OMERO object type to annotate, such as "Image".
        object_id (int): ID of the object to annotate.
        kv_dict (Dict[str, str]): Key-value pairs of the full provenance view.
        ns (str): Namespace of the MapAnnotation.
        across_groups (bool): Whether to look for the object in all groups.

    Returns:
        Tuple[Optional[int], str]: The annotation ID (None when saving
        failed) and the outcome ("complete", "reduced" or "failed").
    """
    import hashlib

    def write(values: Dict[str, str]) -> int:
        annotation_id = retry_namespace_race(
            lambda: ezomero.post_map_annotation(
                conn=conn, object_type=object_type, object_id=object_id,
                kv_dict=values, ns=ns, across_groups=across_groups))
        if not annotation_id:
            raise RuntimeError("MapAnnotation save returned no ID")
        return annotation_id

    try:
        return write(kv_dict), "complete"
    except Exception as error:
        detail = (str(error) + " " + str(
            getattr(error, "serverStackTrace", ""))).lower()
        index_size_error = (
            ("index row" in detail or "index entry" in detail)
            and ("maximum" in detail or "too large" in detail
                 or "exceeds" in detail))
        if not index_size_error:
            logger.warning("Provenance annotation failed for %s %s (%s): %s",
                           object_type, object_id, ns, error)
            return None, "failed"

    reference = "metadata_{}.csv".format(
        kv_dict.get(constants.metadata_keys.WORKFLOW_ID)
        or kv_dict.get(constants.metadata_keys.JOB_ID)
        or "workflow")
    # Bound the combined key/value bytes conservatively; do not depend on
    # compression, page size, or the failing server's index tuple overhead.
    reduced = {}
    for key, value in kv_dict.items():
        raw_key = str(key).encode("utf-8")
        raw_value = str(value).encode("utf-8")
        if len(raw_key) + len(raw_value) <= 1024:
            reduced[key] = value
            continue
        safe_key = key
        if len(raw_key) > 512:
            safe_key = "Long_key_sha256_" + hashlib.sha256(raw_key).hexdigest()
            while safe_key in kv_dict or safe_key in reduced:
                safe_key += "_"
        reduced[safe_key] = format_large_field_reference(
            reference, len(raw_value), hashlib.sha256(raw_value).hexdigest())
    if reduced == kv_dict:
        logger.warning("Index-size rejection for %s %s (%s); no large fields "
                       "could be reduced", object_type, object_id, ns)
        return None, "failed"
    try:
        annotation_id = write(reduced)
        logger.warning("Reduced provenance view saved for %s %s (%s); "
                       "full values are in %s and workflow history",
                       object_type, object_id, ns, reference)
        return annotation_id, "reduced"
    except Exception as error:
        logger.warning("Reduced provenance annotation failed for %s %s (%s): %s",
                       object_type, object_id, ns, error)
        return None, "failed"




def collect_import_storage_provenance(conn, object_type, object_id, wf_id):
    """Read the imported result's managed storage evidence, never feature flags."""
    import hashlib

    target = conn.getObject(object_type, object_id)
    if target is None:
        raise ValueError('Imported result target not found')
    refs, paths = [], set()
    other_workflow_reference = False
    for ann in target.listAnnotations():
        ns = ann.getNs()
        if ns not in (SHALLOW_COLLECTION_NAMESPACE,
                      (IMPORTER_CONFIG or {}).get('annotation_namespace', 'biomero.import')):
            continue
        values = dict(ann.getValue())
        if ns == SHALLOW_COLLECTION_NAMESPACE:
            if values.get('workflowId') == str(wf_id):
                refs.append(values)
            else:
                other_workflow_reference = True
        else:
            path = values.get('Imported_from') or values.get('Filepath')
            if path:
                paths.add(path)
    mount = Path(os.getenv('IMPORT_MOUNT_PATH', '/data')).resolve()
    reference = None
    if refs:
        if len(refs) != 1 or refs[0].get('storageRoot') != 'import-mount-data':
            raise ValueError('Ambiguous or unsupported shallow storage reference')
        reference = refs[0]
        root = (mount / reference['relativePath']).resolve()
        root.relative_to(mount)
    else:
        if other_workflow_reference:
            raise ValueError('Shallow reference belongs to another workflow')
        roots = set()
        for path in paths:
            candidate = Path(path).resolve()
            if not candidate.is_relative_to(mount):
                continue
            nearest = None
            for parent in (candidate, *candidate.parents):
                if not parent.is_relative_to(mount):
                    break
                if (parent / SHALLOW_COLLECTION_MANIFEST).is_file():
                    nearest = parent
                    break
                if nearest is None and any((parent / name).is_file()
                                           for name in ('.zgroup', 'zarr.json')):
                    nearest = parent
            if nearest:
                roots.add(nearest)
        if not roots:
            return None  # Non-Zarr or unavailable evidence; do not invent an outcome.
        if len(roots) != 1:
            raise ValueError('Ambiguous imported storage paths')
        root = roots.pop()
    manifest = root / SHALLOW_COLLECTION_MANIFEST
    shallow = manifest.is_file()
    if reference and not shallow:
        raise ValueError('Shallow reference has no readable manifest')
    evidence = {'schema': IMPORT_STORAGE_SCHEMA,
                'storage': IMPORT_STORAGE_SHALLOW if shallow else IMPORT_STORAGE_FULL}
    outcome = root / IMPORT_STORAGE_FILENAME
    if outcome.is_file():
        recorded = parse_import_storage_record(
            json.loads(outcome.read_text(encoding='utf-8')))
        if (str(recorded.workflow_id) != str(wf_id)
                or recorded.storage != evidence['storage']):
            raise ValueError('Storage outcome does not match imported result')
        # exclude_unset keeps the evidence to the keys the file holds, so a
        # record from an earlier beta (no decision_basis) yields the same
        # evidence as before.
        evidence.update(
            recorded.model_dump(by_alias=True, mode='json', exclude_unset=True))
    elif shallow:
        evidence['location'] = 'unknown'
    if shallow:
        raw = manifest.read_bytes()
        collection = ShallowManifest.from_dict(json.loads(raw))
        if str(collection.workflow_id) != str(wf_id):
            raise ValueError('Shallow manifest belongs to another workflow')
        images = collection.collection.images
        if reference and 'imageNodePath' in reference:
            images = [image for image in images
                      if image.node_path == reference['imageNodePath']]
        elif object_type == 'Image':
            # Older imports may only have biomero.import/Filepath. Select the
            # exact image node it identifies; a Plate root cannot identify one
            # of its fields. Never assign all Plate biocodes to one Image.
            image_paths = {Path(path).resolve() for path in paths}
            images = [image for image in images
                      if (root / image.node_path).resolve() in image_paths]
        if object_type == 'Image' and len(images) != 1:
            raise ValueError('Cannot identify a unique image in shallow manifest')
        if not images:
            raise ValueError('Result missing from shallow manifest')
        evidence.update(
            manifest='import-mount-data/' + manifest.relative_to(mount).as_posix(),
            manifest_sha256=hashlib.sha256(raw).hexdigest(),
            source_biocodes=sorted({collection.image_binding(image.node_id)
                                   .source.pixel_identity.iscc_code
                                   for image in images
                                   if collection.image_binding(image.node_id)
                                   .source.pixel_identity is not None}),
            decision_basis=sorted({collection.image_binding(image.node_id)
                                   .decision_basis for image in images}))
    return evidence


def storage_provenance_import_task(tracker, wf_id):
    """Resolve one import task from durable workflow history."""
    workflow = tracker.repository.get(uuid.UUID(str(wf_id)))
    tasks = [tracker.repository.get(tid) for tid in workflow.tasks]
    imports = [task for task in tasks if task.task_name == constants.IMPORT_RESULTS_SCRIPT]
    if len(imports) != 1:
        raise ValueError('Cannot identify a unique import task for storage provenance')
    return imports[0]


def record_import_storage_provenance(conn, slurm_client, object_type, object_id, wf_id):
    """Persist observed result facts before the import-task metadata snapshot."""
    evidence = collect_import_storage_provenance(conn, object_type, object_id, wf_id)
    if evidence is None:
        return
    tracker = slurm_client.workflowTracker
    task = storage_provenance_import_task(tracker, wf_id)
    tracker.record_storage_provenance(
        task.id, f'{object_type}:{object_id}', evidence)


def backfill_import_storage_provenance(
        conn, slurm_client, object_type, object_id, wf_id, *, dry_run=True):
    """Preview or append missing storage evidence for an existing result.

    Administrator-only, using the target's group context. Reads managed
    metadata files, not pixel arrays. After apply, use the administrative
    metadata refresh with refresh_storage=True to expose the new evidence.
    Repeating either step is safe after interruption.
    """
    if not conn.isAdmin():
        raise ValueError('Storage provenance backfill requires an administrator')
    if object_type not in ('Image', 'Plate'):
        raise ValueError('Only Image and Plate result targets are supported')
    wf_id = str(uuid.UUID(str(wf_id)))
    target = conn.getObject(object_type, int(object_id))
    if target is None:
        raise ValueError('Imported result target not found')
    if not any(
            ann.getNs() == 'biomero/workflow'
            and [constants.metadata_keys.WORKFLOW_ID, wf_id]
            in [list(pair) for pair in ann.getValue()]
            for ann in target.listAnnotations()):
        raise ValueError('Target has no workflow metadata matching this workflow')
    evidence = collect_import_storage_provenance(
        conn, object_type, int(object_id), wf_id)
    if evidence is None:
        raise ValueError('No managed storage evidence is available for this result')
    tracker = slurm_client.workflowTracker
    task = storage_provenance_import_task(tracker, wf_id)
    target_key = f'{object_type}:{int(object_id)}'
    previous = getattr(task, 'storage_provenance', {}).get(target_key)
    if previous is not None and previous != evidence:
        raise ValueError('Import task already contains different storage evidence')
    unchanged = previous == evidence
    status = 'unchanged' if unchanged else 'planned'
    if not dry_run and not unchanged:
        tracker.record_storage_provenance(task.id, target_key, evidence)
        status = 'recorded'
    return {'target_key': target_key, 'workflow_id': wf_id,
            'task_id': str(task.id), 'dry_run': dry_run, 'status': status,
            'evidence': evidence, 'metadata_refresh_required': True}


def add_object_annotations(conn, slurmClient, object_type, object_id, job_id, wf_id=None):
    """Generic function to add workflow metadata annotations to any OMERO object (Image, Plate, etc.)"""
    outcomes = []

    def write_map(**kwargs):
        annotation_id, status = post_provenance_map_annotation(**kwargs)
        outcomes.append(status)
        return annotation_id

    ns_wf = "biomero/workflow"
    if slurmClient.track_workflows and wf_id:
        try:
            try:
                record_import_storage_provenance(
                    conn, slurmClient, object_type, object_id, wf_id)
            except Exception as error:
                outcomes.append('failed')
                logger.warning('Storage provenance unavailable for %s %s: %s',
                               object_type, object_id, error)
            for annotation in render_workflow_metadata(
                    slurmClient.workflowTracker, wf_id,
                    target_key=f'{object_type}:{object_id}'):
                write_map(
                    conn=conn, object_type=object_type, object_id=object_id,
                    kv_dict=annotation.values, ns=annotation.namespace,
                    across_groups=False)

        except Exception as e:
            outcomes.append("failed")
            logger.error(
                f"Failed to add annotations to {object_type} ID: {object_id}. Error: {str(e)}")
    else:  # We have no access to workflow tracking, log very limited metadata
        ns_task = ns_wf + "/task"
        ns_task_job = ns_task + "/job"
        job_dict = {
            constants.metadata_keys.JOB_ID: str(job_id),
        }
        # job metadata
        logger.debug(
            f"Track workflows is off. Adding only limited metadata: {job_dict}")
        map_ann_id = write_map(
            conn=conn,
            object_type=object_type,
            object_id=object_id,
            kv_dict=job_dict,
            ns=ns_task_job,
            across_groups=False  # Set to False if you don't want cross-group behavior
        )

    status = ("failed" if "failed" in outcomes else
              "reduced" if "reduced" in outcomes else "complete")
    logger.info("Provenance view for %s %s: %s (%s complete, %s reduced, "
                "%s failed annotations)", object_type, object_id, status,
                outcomes.count("complete"), outcomes.count("reduced"),
                outcomes.count("failed"))
    return status


class ResultFinalizationBusy(RuntimeError):
    """A competing finalizer must not change the active task's status."""


class ResultRecoveryUnsupported(RuntimeError):
    """The filesystem explicitly cannot implement a recovery requirement."""


@contextmanager
def acquire_result_import_lock(results_path, name=".biomero-result-import.lock"):
    """Serialize finalization; kernel locks are released if a worker dies."""
    root = Path(results_path)
    root.mkdir(parents=True, exist_ok=True)
    with (root / name).open("a+b") as stream:
        try:
            if os.name == "nt":
                import msvcrt
                stream.seek(0)
                stream.write(b"0")
                stream.flush()
                stream.seek(0)
                msvcrt.locking(stream.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl
                fcntl.flock(stream, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as exc:
            if exc.errno in (errno.ENOSYS, errno.ENOTSUP, errno.EOPNOTSUPP):
                raise ResultRecoveryUnsupported(
                    "Filesystem locking is unsupported") from exc
            if exc.errno not in (errno.EACCES, errno.EAGAIN):
                raise
            raise ResultFinalizationBusy(
                "Result finalization is already running or its lock is "
                "unavailable; no new import was submitted"
            ) from exc
        try:
            yield
        finally:
            if os.name == "nt":
                stream.seek(0)
                msvcrt.locking(stream.fileno(), msvcrt.LK_UNLCK, 1)
            else:
                fcntl.flock(stream, fcntl.LOCK_UN)


@contextmanager
def result_import_recovery(results_path, name=".biomero-result-import.lock", *, enabled=True):
    """Choose recovery before side effects; never retry the body on lock errors."""
    if not enabled:
        yield False
        return
    with ExitStack() as stack:
        try:
            stack.enter_context(acquire_result_import_lock(results_path, name))
            probe_result_recovery_storage(results_path)
        except ResultRecoveryUnsupported as exc:
            if (Path(results_path) / RESULT_IMPORT_STATE).exists():
                raise RuntimeError(
                    "These results have a recovery record and need supported recovery storage "
                    "to resume; no replacement import was submitted")
            logger.warning(
                "Recovery storage is unsupported for %s (%s); using the legacy "
                "import path without saved-order recovery",
                results_path, exc)
            yield False
            return
        yield True


def _sync_result_import_fd(descriptor):
    try:
        os.fsync(descriptor)
    except OSError as exc:
        # Valid regular-file/directory descriptors can still reject fsync.
        if exc.errno == errno.EINVAL:
            raise ResultRecoveryUnsupported(
                "Filesystem synchronization is unsupported") from exc
        raise


def _sync_result_import_directory(root):
    if os.name != "nt":
        descriptor = os.open(root, os.O_RDONLY | os.O_DIRECTORY)
        try:
            _sync_result_import_fd(descriptor)
        finally:
            os.close(descriptor)


def _write_result_import_json(path, state):
    root = path.parent
    temporary = root / f"{path.name}.{uuid.uuid4().hex}.tmp"
    try:
        with temporary.open("w", encoding="utf-8") as stream:
            json.dump(state, stream, indent=2, sort_keys=True, default=str)
            stream.flush()
            _sync_result_import_fd(stream.fileno())
        os.replace(temporary, path)
        _sync_result_import_directory(root)
    finally:
        temporary.unlink(missing_ok=True)


def probe_result_recovery_storage(results_path):
    """Check new durable-write requirements using only disposable metadata."""
    probe = Path(results_path) / f".biomero-recovery-probe-{uuid.uuid4().hex}.json"
    try:
        # Exercise replacement of an existing file, as later plan updates do.
        with probe.open("x", encoding="utf-8"):
            pass
        _write_result_import_json(probe, {"probe": True})
    except OSError as exc:
        if exc.errno in (errno.ENOSYS, errno.ENOTSUP, errno.EOPNOTSUPP):
            raise ResultRecoveryUnsupported(
                "Durable recovery writes are unsupported") from exc
        raise
    finally:
        probe.unlink(missing_ok=True)


def write_result_import_state(results_path, state):
    """Commit the order plan before submitting anything to the importer."""
    _write_result_import_json(Path(results_path) / RESULT_IMPORT_STATE, state)


def read_result_import_state(results_path):
    path = Path(results_path) / RESULT_IMPORT_STATE
    if not path.exists():
        return None
    try:
        state = json.loads(path.read_text(encoding="utf-8"))
        if (not isinstance(state, dict) or state.get("schema") != 1
                or not isinstance(state.get("request"), dict)):
            raise ValueError("Unsupported recovery record")
        if state.get("phase") not in ("orders-ready", "registered"):
            raise ValueError("Preparation was interrupted before orders were saved")
        if not isinstance(state.get("orders"), list) or not state["orders"]:
            raise ValueError("Missing saved import orders")
        if not isinstance(state.get("rename_map"), dict):
            raise ValueError("Missing rename mapping")
        destination = state["destination"]
        if (destination["type"] not in ("Dataset", "Screen")
                or int(destination["id"]) <= 0):
            raise ValueError("Invalid saved destination")
        seen = set()
        for order in state["orders"]:
            ident = str(UUID(order["UUID"]))
            if ident in seen:
                raise ValueError("Duplicate saved order")
            seen.add(ident)
            if (order["Group"] != state["request"]["group"]
                    or order["Username"] != state["request"]["user"]
                    or str(order["wf_id"]) != state["request"]["workflow"]
                    or order["DestinationType"] != destination["type"]
                    or int(order["DestinationID"]) != int(destination["id"])
                    or not isinstance(order["Files"], list) or not order["Files"]):
                raise ValueError("Saved order does not match its destination")
            for filename in order["Files"]:
                Path(filename).resolve().relative_to(Path(results_path).resolve())
        return state
    except (OSError, ValueError, KeyError, TypeError) as exc:
        raise RuntimeError(
            f"Result import recovery record needs review: {path}. "
            "Files and existing registrations were preserved; no new orders "
            "will be submitted."
        ) from exc


def result_import_request(client, group_name, username, wf_id, job_id):
    settings = (
        "OUTPUT_ATTACH_NEW_DATASET", "OUTPUT_ATTACH_NEW_SCREEN",
        "OUTPUT_ATTACH_NEW_DATASET_NAME", "OUTPUT_ATTACH_NEW_SCREEN_NAME",
        "OUTPUT_ATTACH_NEW_DATASET_ID", "OUTPUT_ATTACH_NEW_SCREEN_ID",
        "OUTPUT_ATTACH_NEW_DATASET_DUPLICATE", "OUTPUT_ATTACH_NEW_SCREEN_DUPLICATE",
        "OUTPUT_ATTACH_NEW_DATASET_RENAME", "OUTPUT_ATTACH_NEW_DATASET_RENAME_NAME",
        "IMPORT_LABEL_ZARRS", "IMPORT_ONLY_LABELS",
        "IMPORT_PLATE_LABEL_PREVIEW", "PLATE_LABEL_PREVIEW_NAME",
    )
    values = {name: unwrap(client.getInput(getattr(constants.results, name)))
              for name in settings if hasattr(constants.results, name)}
    return {"group": group_name, "user": username, "workflow": str(wf_id),
            "job": str(job_id), "settings": values}


def get_existing_import_order(order_id):
    """Read the original committed order; uncertainty must stop a retry."""
    tracker = get_ingest_tracker()
    if tracker is None:
        raise RuntimeError("Importer database unavailable; cannot safely resume")
    with tracker.Session() as session:
        entry = session.query(IngestionTracking).filter(
            IngestionTracking.uuid == str(order_id)
        ).order_by(IngestionTracking.id.asc()).first()
        if entry is None:
            return None
        return {"UUID": entry.uuid, "Group": entry.group_name,
                "Username": entry.user_name, "DestinationID": entry.destination_id,
                "DestinationType": entry.destination_type, "Files": entry.files,
                "ImportOptions": entry.import_options}


def find_previous_result_import_orders(results_path, group_name, username):
    """Do not unknowingly duplicate an older import without a recovery record."""
    tracker = get_ingest_tracker()
    if tracker is None:
        raise RuntimeError("Importer database unavailable; cannot safely submit")
    root = Path(results_path).resolve()
    with tracker.Session() as session:
        entries = session.query(IngestionTracking).filter(
            IngestionTracking.group_name == group_name,
            IngestionTracking.user_name == username,
            IngestionTracking._files.contains(
                json.dumps(str(root))[1:-1], autoescape=True),
        ).all()
        return sorted({entry.uuid for entry in entries
                       if any(root == Path(filename).resolve()
                              or root in Path(filename).resolve().parents
                              for filename in entry.files)})


def ensure_result_import_orders(orders, *, allow_submit=True):
    for order in orders:
        existing = get_existing_import_order(order["UUID"])
        if existing is None:
            if not allow_submit:
                raise RuntimeError(
                    f"Completed import order {order['UUID']} is missing from "
                    "the database; review registrations before retrying")
            create_upload_order(order)
            continue
        fields = ("UUID", "Group", "Username", "DestinationType", "Files")
        if (any(existing.get(key) != order.get(key) for key in fields)
                or str(existing.get("DestinationID")) != str(order["DestinationID"])
                or (existing.get("ImportOptions") or {}) != (order.get("ImportOptions") or {})):
            raise RuntimeError(
                f"Saved import settings conflict with order {order['UUID']}; "
                "no replacement order was submitted")
        logger.info("Resuming existing import order %s", order["UUID"])


def _skip_import_without_images(permanent_storage_path, other_outputs_requested):
    """Skip the image import for results without images, or fail when it was the only output."""
    logger.warning("No image files found in %s", permanent_storage_path)
    if not other_outputs_requested:
        raise RuntimeError(
            "No image results found to import and no other output was "
            "requested; results preserved")
    message = ("\nNo image results found; nothing was imported into the "
               "selected destination. The other requested outputs are processed.")
    return message, {}, None


def process_importer_workflow(*args, **kwargs):
    results_path = kwargs.get("permanent_storage_path")
    if results_path is None:
        results_path = args[6]
    with result_import_recovery(
            results_path, enabled=kwargs.pop("recovery", True)) as recovery:
        return _process_importer_workflow_locked(*args, recovery=recovery, **kwargs)


def _process_importer_workflow_locked(
    client: Any,
    conn: BlitzGateway,
    slurmClient: SlurmClient,
    slurm_job_id: str,
    group_name: str,
    username: str,
    permanent_storage_path: str,
    wf_id: Optional[str],
    task_id: Optional[UUID] = None,
    input_images: Optional[List[Any]] = None,
    roi_pairs: Optional[List[Tuple[int, int]]] = None,
    canonical_inputs=None,
    provenance_targets=None,
    recovery=True,
    other_outputs_requested=False,
) -> Tuple[str, Dict[str, str], Optional[Any]]:
    """Process dataset or screen image imports via biomero-importer from comprehensive permanent storage.

    This function processes image imports using the biomero-importer while ALL workflow
    results (images, CSVs, metadata, etc.) are preserved in permanent storage for
    complete data archival and future analysis. Supports both dataset and screen destinations.

    Args:
        client: OMERO script client.
        conn: OMERO BlitzGateway connection.
        slurmClient: BIOMERO SlurmClient instance.
        slurm_job_id: SLURM job ID.
        group_name: OMERO group name.
        username: Username for upload orders.
        permanent_storage_path: Path to permanent storage location.
        wf_id: Workflow ID for metadata. Defaults to None.
        task_id: Task ID for workflow tracking. Defaults to None.
        other_outputs_requested: Whether tables, file outputs or attachments
            were also requested. Results without images then skip the image
            import instead of failing.

    Returns:
        Tuple of status message, rename map, and importer destination object
        (None when the image import was skipped).
    """
    message = ""
    og_name_map: Dict[str, str] = {}
    logger.info("Processing importer workflow...")

    if not recovery and (Path(permanent_storage_path) / RESULT_IMPORT_STATE).exists():
        raise RuntimeError(
            "These results have a recovery record. Restore supported recovery "
            "storage to resume their saved orders; no replacement import was submitted")
    request = (result_import_request(
        client, group_name, username, wf_id, slurm_job_id) if recovery else None)
    state = read_result_import_state(permanent_storage_path) if recovery else None
    if state is not None:
        if state["request"] != request:
            raise RuntimeError(
                "Import settings differ from the saved attempt; existing "
                "orders and result files were preserved")
        destination_type = state["destination"]["type"]
        destination_id = state["destination"]["id"]
        destination_wrapper = conn.getObject(destination_type, destination_id)
        if destination_wrapper is None:
            raise RuntimeError("Saved import destination is unavailable")
        og_name_map = state["rename_map"]
        orders = state["orders"]
    else:
        if recovery:
            previous = find_previous_result_import_orders(
                permanent_storage_path, group_name, username)
            if previous:
                raise RuntimeError(
                    "These staged results already have importer orders but no "
                    "recovery record. Review existing registrations before retrying: "
                    + ", ".join(previous))
        if not find_supported_image_paths(permanent_storage_path):
            return _skip_import_without_images(permanent_storage_path, other_outputs_requested)
        if recovery:
            # A crash during renaming or OMERO destination creation is ambiguous.
            # Preserve that fact instead of repeating those side effects blindly.
            write_result_import_state(permanent_storage_path, {
                "schema": 1, "phase": "preparing", "request": request})
        # Determine destination type (dataset or screen)
        use_dataset = unwrap(client.getInput(constants.results.OUTPUT_ATTACH_NEW_DATASET))
        use_screen = unwrap(client.getInput(constants.results.OUTPUT_ATTACH_NEW_SCREEN))
    
        if use_dataset and use_screen:
            logger.warning("Both dataset and screen output selected - using dataset")
            use_screen = False
        elif not use_dataset and not use_screen:
            logger.error("Neither dataset nor screen output selected")
            raise RuntimeError("No valid import destination type selected")
    
        destination_type = "Screen" if use_screen else "Dataset"
        logger.info(f"Selected destination type: {destination_type}")

        # Handle file renaming if enabled (only for datasets, skip for screens)
        if use_dataset:
            rename_enabled = unwrap(client.getInput(
                constants.results.OUTPUT_ATTACH_NEW_DATASET_RENAME))

            if rename_enabled:
                logger.info("Renaming files in importer storage...")
                rename_message, og_name_map = rename_files_in_importer_storage(client,
                                                                                permanent_storage_path)
                message += rename_message
                logger.info("File renaming completed")
            else:
                og_name_map = {}
                logger.info("Skipping file renaming (not enabled)")
        else:
            og_name_map = {}
            logger.info("Skipping file renaming for screen destination")

        # Get destination info from parameters
        if use_screen:
            destination_name = unwrap(client.getInput(
                constants.results.OUTPUT_ATTACH_NEW_SCREEN_NAME))
            create_new_destination = unwrap(client.getInput(
                constants.results.OUTPUT_ATTACH_NEW_SCREEN_DUPLICATE))
            explicit_destination_id = unwrap(client.getInput(constants.results.OUTPUT_ATTACH_NEW_SCREEN_ID))
        else:
            destination_name = unwrap(client.getInput(
                constants.results.OUTPUT_ATTACH_NEW_DATASET_NAME))
            create_new_destination = unwrap(client.getInput(
                constants.results.OUTPUT_ATTACH_NEW_DATASET_DUPLICATE))
            explicit_destination_id = unwrap(client.getInput(constants.results.OUTPUT_ATTACH_NEW_DATASET_ID))

        logger.info(f"Setting up {destination_type.lower()} '{destination_name}'...")
        destination_id = None
        destination_wrapper = None

        # If an explicit ID is provided, use it directly — skip name lookup entirely
        if explicit_destination_id:
            destination_id = int(explicit_destination_id)
            create_new_destination = False
            logger.info(
                f"Using explicit {destination_type}_ID: {destination_id} (skipping name lookup)")
        # Check if destination exists or create new one
        elif not create_new_destination:
            try:
                existing_objects_w_name = [d.id for d in conn.getObjects(
                    destination_type, attributes={"name": destination_name})]
                if existing_objects_w_name:
                    destination_id = existing_objects_w_name[0]
                    create_new_destination = False
                    logger.info(f"Using existing {destination_type.lower()} ID: {destination_id}")
                else:
                    create_new_destination = True
                    logger.info(f"{destination_type} not found, will create new one")
            except Exception:
                logger.error("Cannot resolve existing import destination")
                raise

        if create_new_destination:
            logger.info(f"Creating new {destination_type.lower()}...")
            if use_screen:
                destination_obj = omero.model.ScreenI()
            else:
                destination_obj = omero.model.DatasetI()

            destination_obj.name = rstring(destination_name)
            desc = f"Images from SLURM job {slurm_job_id}"
            if wf_id:
                desc += f" (Workflow {wf_id})"
            destination_obj.description = rstring(desc)
            update_service = conn.getUpdateService()
            destination_obj = update_service.saveAndReturnObject(destination_obj)
            destination_id = destination_obj.id.val
            logger.info(f"Created new {destination_type.lower()} ID: {destination_id}")
        
        destination_wrapper = conn.getObject(destination_type, destination_id)
        if destination_wrapper is None:
            raise RuntimeError("Import destination is unavailable")

        # Create upload order for images only
        logger.info("Creating upload orders for biomero-importer...")
        remote_receipts = ()
        if getattr(slurmClient, "remote_shallow_zarr", False) and canonical_inputs is not None:
            remote_receipts = slurmClient.get_remote_shallower_receipts(wf_id, canonical_inputs)
            logger.info(
                f"Found {len(remote_receipts)} remote shallower receipt(s) "
                f"for workflow {wf_id}")
        orders = create_upload_orders_for_results(
            group_name, username, destination_type, destination_id,
            permanent_storage_path, wf_id, client, canonical_inputs,
            submit=not recovery,
            **({"remote_receipts": remote_receipts} if remote_receipts else {}))

        if not orders:
            raise RuntimeError(
                "No image files found for importer processing; results preserved")
        state = {
            "schema": 1, "phase": "orders-ready", "request": request,
            "destination": {"type": destination_type, "id": destination_id},
            "rename_map": og_name_map, "orders": orders,
        }
        if recovery:
            write_result_import_state(permanent_storage_path, state)
    if provenance_targets is not None and destination_type.lower() == "dataset":
        provenance_targets.append(destination_wrapper)
    if recovery:
        ensure_result_import_orders(orders, allow_submit=state["phase"] != "registered")

    if orders:
        message += f"\nUsing {len(orders)} upload orders for biomero-importer ({destination_type.lower()}):"
        for order in orders:
            file_count = len(order.get('Files', []))
            message += f"\n  - Order {order['UUID']}: {file_count} files"
            logger.info(
                f"Created upload order {order['UUID']} with {file_count} files")

        # NEW: Wait for import completion instead of returning immediately
        logger.info("Waiting for import completion...")
        message += f"\nWaiting for import completion of {len(orders)} orders..."

        all_successful, summary, failed_uuids = wait_for_import_completion(
            orders, conn,
            timeout=IMPORT_POLL_TIMEOUT_SECONDS,
            poll_interval=IMPORT_POLL_INTERVAL_SECONDS,
            task_id=task_id, slurmClient=slurmClient)

        message += f"\n{summary}"

        if all_successful:
            if recovery:
                state["phase"] = "registered"
                write_result_import_state(permanent_storage_path, state)
            logger.info("All imports completed successfully")
            message += f"\nAll {destination_type.lower()} imports completed successfully!"

            # Post-processing: Add metadata to newly imported images/plates using UUID search
            logger.info(f"Adding metadata to imported {destination_type.lower()}s...")
            order_uuids = [order.get('UUID')
                           for order in orders if order.get('UUID')]
            post_processing_message = add_metadata_to_imported_images(
                conn, slurmClient, destination_id, order_uuids, wf_id, slurm_job_id, destination_type,
                input_images=input_images, og_name_map=og_name_map,
                roi_label_pattern=(unwrap(client.getInput(
                    constants.results.ROI_LABEL_PATTERN)) or ""),
                roi_pairs=roi_pairs, provenance_targets=provenance_targets)
            if post_processing_message:
                message += f"\n{post_processing_message}"

            # Rename label zarr images in OMERO: 'label_name' -> 'ParentZarr [label_name]'
            rename_msg = rename_label_images_in_omero(conn, orders)
            if rename_msg:
                message += rename_msg
        else:
            logger.error(f"Some imports failed: {failed_uuids}")
            message += f"\nSome imports failed for UUIDs: {failed_uuids}"
            retry_advice = (
                "Retry finalization on supported storage to resume these orders. "
                if recovery else "Review existing orders before retrying. "
            )
            raise RuntimeError(
                f"{summary}. Import orders not confirmed complete: "
                + ", ".join(failed_uuids)
                + ". Result files were preserved. " + retry_advice
                + "Failed or partial registrations need review.")
    else:
        error_msg = "CRITICAL: No image files found for importer processing - workflow failed!"
        logger.error(error_msg)
        logger.error(f"Searched in: {permanent_storage_path}")
        logger.error(f"Supported extensions: {SUPPORTED_IMAGE_EXTENSIONS}")
        raise RuntimeError(error_msg)

    return message, og_name_map, destination_wrapper


def process_slurm_tables(
    client: Any,
    conn: BlitzGateway,
    process_csv: bool,
    permanent_storage_path: str,
    wf_id: Optional[str]
) -> str:
    """Process SLURM results tables (CSV files) and create OMERO tables.

    Args:
        client: OMERO script client.
        conn: OMERO BlitzGateway connection.
        process_csv: Whether to process CSV files as OMERO.tables.
        permanent_storage_path: Path to permanent storage location.
        wf_id: Workflow ID for metadata. Defaults to None.

    Returns:
        Status message describing processing results.  
    """
    message = ""

    # Process CSV files as OMERO.tables if requested
    if process_csv:
        logger.info("Processing CSV files as OMERO.tables...")

        try:
            # This is EXACTLY the same as Get_Results - using the right parameters!
            if unwrap(client.getInput(constants.results.OUTPUT_ATTACH_TABLE_DATASET)):
                data_type = 'Dataset'
                dataset_ids = unwrap(client.getInput(
                    constants.results.OUTPUT_ATTACH_TABLE_DATASET_ID))
                logger.debug(dataset_ids)
                for d_id in dataset_ids:
                    object_id = d_id.split(":")[0]
                    msg = saveCSVToOmeroAsTable(
                        conn, permanent_storage_path, client,
                        data_type=data_type, object_id=object_id, wf_id=wf_id)
                    message += msg

            if unwrap(client.getInput(constants.results.OUTPUT_ATTACH_TABLE_PLATE)):
                data_type = 'Plate'
                plate_ids = unwrap(client.getInput(
                    constants.results.OUTPUT_ATTACH_TABLE_PLATE_ID))
                logger.debug(plate_ids)
                for p_id in plate_ids:
                    object_id = p_id.split(":")[0]
                    msg = saveCSVToOmeroAsTable(
                        conn, permanent_storage_path, client,
                        data_type=data_type, object_id=object_id, wf_id=wf_id)
                    message += msg

        except Exception as csv_e:
            message += f"\nFailed to process CSV files: {csv_e}"
            logger.error(f"CSV processing failed: {csv_e}", exc_info=True)
    else:
        logger.info("Skipping CSV processing (not requested)")

    return message


def process_zip_attachments(
    client: Any,
    conn: BlitzGateway,
    permanent_storage_path: str,
    filename: str,
    projects: List[Any],
    slurm_job_id: str,
    metadata_files: List[str],
    wf_id: Optional[str],
    input_images: Optional[List[Any]] = None,
    og_name_map: Optional[Dict[str, str]] = None
) -> Tuple[str, Optional[str]]:
    """Process project/plate zip file attachments.

    Args:
        client: OMERO script client.
        conn: OMERO BlitzGateway connection.
        permanent_storage_path: Path to permanent storage location.
        filename: Base name of the bulk results zip (without ``.zip`` extension).
        projects: List of OMERO projects/plates for attachments.
        slurm_job_id: SLURM job ID for metadata.
        metadata_files: List of metadata CSV file paths to attach.
        wf_id: Workflow ID for metadata.
        input_images: Known workflow input images for attachment matching. Defaults to None.
        og_name_map: Mapping of renamed file paths to their pre-rename original filenames.
            Produced by rename_files_in_importer_storage. Defaults to None.

    Returns:
        Tuple of (status message, attached_zip_path).
        ``attached_zip_path`` is the full on-disk path of the bulk results zip if it was
        successfully attached to OMERO, or ``None`` if it was not attached (option not
        selected, or upload failed).  Callers use this to decide whether to clean up the
        zip from permanent storage: ``None`` → not attached → safe to remove;
        non-``None`` → OMERO references the file (possibly in-place) → must not be deleted.
    """
    message = ""
    attached_zip_path: Optional[str] = None  # set below if bulk zip is actually attached to OMERO

    if unwrap(client.getInput(constants.results.OUTPUT_ATTACH_OG_IMAGES)):
        # upload and link individual images
        msg = saveImagesToOmeroAsAttachments(conn=conn,
                                             folder=permanent_storage_path,
                                             client=client,
                                             metadata_files=metadata_files,
                                             wf_id=wf_id,
                                             input_images=input_images,
                                             og_name_map=og_name_map)
        message += msg

    # Process project and plate zip attachments - EXACTLY like Get_Results
    if (unwrap(client.getInput(constants.results.OUTPUT_ATTACH_PROJECT)) or
            unwrap(client.getInput(constants.results.OUTPUT_ATTACH_DATASET)) or
            unwrap(client.getInput(constants.results.OUTPUT_ATTACH_PLATE))):
        zip_path = os.path.join(permanent_storage_path, filename)
        message = upload_zip_to_omero(
            client, conn, message, slurm_job_id, projects, zip_path, wf_id)
        # Record the exact path that was attached so the caller can skip cleanup.
        # upload_zip_to_omero appends .zip internally, so match that here.
        attached_zip_path = f"{zip_path}.zip"

    return message, attached_zip_path


def resolve_non_image_output_targets(
        target_mode, configured_input_targets, importer_destination_target,
        input_container_fallback):
    """Choose where individually attached workflow files should be linked.

    A missing mode preserves the historic input-container behavior. ``auto``
    and ``result_destination`` prefer the Dataset or Screen used by the
    importer. ``input_parent`` resolves Dataset -> Project and Plate -> Screen
    through the typed OMERO wrappers. Unavailable requested targets safely
    fall back to the input container so file outputs remain findable.
    """
    input_targets = list(
        configured_input_targets or input_container_fallback or [])
    mode = target_mode or constants.file_output_targets.LEGACY

    if mode in (constants.file_output_targets.AUTO,
                constants.file_output_targets.RESULT_DESTINATION) \
            and importer_destination_target is not None:
        return [importer_destination_target]

    if mode == constants.file_output_targets.INPUT_PARENT:
        parents = []
        seen = set()
        for target in input_targets:
            try:
                target_parents = list(target.listParents())
            except Exception:
                target_parents = []
            for parent in target_parents:
                try:
                    identity = (parent.__class__.__name__, parent.getId())
                except Exception:
                    identity = id(parent)
                if identity not in seen:
                    parents.append(parent)
                    seen.add(identity)
        if parents:
            return parents

    return input_targets


def process_non_image_file_outputs(
    conn: BlitzGateway,
    permanent_storage_path: str,
    projects: List[Any],
    slurm_job_id: str,
    metadata_files: Optional[List[str]] = None,
    wf_id: Optional[str] = None,
) -> str:
    """Attach individual non-image, non-CSV output files as OMERO file annotations.

    Scans *permanent_storage_path* for files that are neither images (handled
    by the importer), nor CSV tables (handled by process_slurm_tables), nor the
    bulk zip archive, nor SLURM job logs.  Every remaining file — e.g. NumPy
    arrays (.npy/.npz), model weights (.pt/.h5/.pkl), JSON/YAML configs — is
    registered as a :class:`omero.model.FileAnnotation` (in-place when the
    importer is available) and linked to every object in *projects*.

    This enables bilayers-style workflows that declare ``array``, ``file``, or
    ``executable`` output types to surface those artefacts directly in OMERO
    without relying solely on the bulk zip.

    Args:
        conn: Open OMERO BlitzGateway connection.
        permanent_storage_path: Path to the permanent workflow storage directory
            (the ``.analyzed/{uuid}/{timestamp}`` directory).
        projects: List of OMERO projects/plates/datasets to link annotations to.
        slurm_job_id: SLURM job ID used in annotation descriptions.
        metadata_files: File paths that were already attached as metadata CSVs
            (skipped to avoid duplication). Defaults to None.
        wf_id: Workflow UUID used in annotation descriptions. Defaults to None.

    Returns:
        Status message describing what was attached.
    """
    if not projects:
        logger.warning("process_non_image_file_outputs: no OMERO objects provided; skipping")
        return "\nNo OMERO objects available for file annotation."

    # Build set of paths to skip (already handled by other processors)
    skip_paths: set = set(metadata_files or [])

    # Extensions that are handled by other processors.
    # NOTE: .log is intentionally NOT in this list — workflow-generated log files
    # (e.g. run.log) are attached as file annotations just like any other output.
    # The SLURM job log (omero-{job_id}.log) is excluded via skip_paths at the
    # call site, since upload_log_to_omero already handled it.
    skip_extensions = (
        tuple(SUPPORTED_IMAGE_EXTENSIONS)
        + ('.csv',)
    )

    namespace = NSCREATED + "/SLURM/SLURM_GET_RESULTS"
    import mimetypes
    message = ""
    attached_count = 0
    skipped_count = 0

    for dirpath, dirnames, filenames in os.walk(permanent_storage_path):
        # Prune zarr store directories — chunk files inside have no extension and
        # would otherwise be picked up as file annotations. Zarr outputs are
        # image-type outputs handled by the importer, not this function.
        dirnames[:] = [d for d in dirnames
                       if not d.lower().endswith(('.zarr', '.ome.zarr'))]
        for fname in filenames:
            file_path = os.path.join(dirpath, fname)

            # Skip already-handled paths
            if file_path in skip_paths:
                skipped_count += 1
                continue

            # Skip by extension
            lower = fname.lower()
            if any(lower.endswith(ext) for ext in skip_extensions):
                skipped_count += 1
                continue

            # Skip hidden/system files
            if fname.startswith('.'):
                skipped_count += 1
                continue

            mimetype, _ = mimetypes.guess_type(file_path)
            if mimetype is None:
                mimetype = "application/octet-stream"

            description = (
                f"File output from SLURM job {slurm_job_id}"
                + (f" (Workflow {wf_id})" if wf_id else "")
            )

            try:
                file_ann = create_file_annotation_inplace(
                    conn, file_path, mimetype, namespace, description)
                logger.info(f"Created file annotation for {file_path} (id={file_ann.getId()})")
            except Exception as e:
                logger.error(f"Failed to create file annotation for {file_path}: {e}")
                message += f"\nFailed to annotate {fname}: {e}"
                continue

            # Link annotation to all target OMERO objects
            for obj in projects:
                try:
                    obj.linkAnnotation(file_ann)
                    logger.debug(f"Linked annotation {file_ann.getId()} ({fname}) to {obj.getId()} ({type(obj).__name__}) ")
                    message += f"\nAttached {fname} (id={file_ann.getId()}) as annotation to {type(obj).__name__} (id={obj.getId()})"
                except Exception as e:
                    logger.error(f"Failed to link annotation for {file_path} to {obj}: {e}")
                    message += f"\nFailed to link {fname} to {type(obj).__name__} {obj.getId()}: {e}"

            attached_count += 1

    summary = f"\nAttached {attached_count} non-image output file(s) as annotations (skipped {skipped_count} already-handled files)."
    logger.info(summary)
    return message + summary


def cleanup_resources(
    client: Any,
    slurmClient: SlurmClient,
    slurm_job_id: str,
    data_location: Optional[str],
    folder: Optional[str],
    log_file: Optional[str],
    *,
    completed: bool = False,
) -> str:
    """Handle cleanup of SLURM and local resources.

    IMPORTANT: This function only cleans up temporary files. The permanent storage
    (.analyzed directories) is NEVER touched by cleanup operations.

    What gets cleaned when cleanup is enabled:
    - SLURM server: Original job results directory, temporary zip files, job logs  
    - Local: Zip workflow temporary files (folder, log_file) if they exist

    What is NEVER cleaned (preserved permanently):
    - Permanent storage: .analyzed/uuid/timestamp/ directories and ALL contents
    - This includes complete workflow results: images, CSVs, metadata, logs, etc.
    - Enables both data preservation and biomero-importer processing

    Args:
        client: OMERO script client.
        slurmClient: BIOMERO SlurmClient instance.
        slurm_job_id: SLURM job ID.
        data_location: Path to SLURM data location.
        folder: Path to local folder to clean.
        log_file: Path to local log file to clean.
        completed: True only after result finalization succeeds.

    Returns:
        Status message describing cleanup results.
    """
    message = ""

    if not completed:
        logger.warning("Finalization incomplete; preserving all recovery material")
        return ("\nFinalization incomplete: SLURM results, archives and local "
                "files preserved for recovery.")

    # Cleanup SLURM files if requested
    if unwrap(client.getInput(constants.CLEANUP)):
        logger.info(
            "=== CLEANUP: Removing temporary files (PRESERVING importer storage) ===")

        # SLURM server cleanup: removes original data + temp zip, preserves importer storage
        try:
            if data_location:
                filename = f"{slurm_job_id}_out"
                logger.info(
                    f"Cleaning SLURM temporary files: {data_location}, {filename}.zip, job logs")
                clean_result = slurmClient.cleanup_tmp_files(
                    slurm_job_id, filename, data_location)
                message += f"\nCleaned SLURM temporary files: {data_location} + logs"
                logger.info("SLURM temporary files cleaned successfully")
            else:
                logger.warning("No SLURM data location available for cleanup")
                message += "\nNo SLURM data location found for cleanup"
        except Exception as cleanup_e:
            logger.error(f"SLURM cleanup failed: {cleanup_e}")
            message += f"\nSLURM cleanup failed: {cleanup_e}"

        # Local files cleanup: removes zip workflow temp files only
        if folder and log_file:
            logger.info(
                f"Cleaning zip workflow temporary files: {folder}, {log_file}")
            message = cleanup_tmp_files_locally(message, folder, log_file)
            message += "\nTemporary files cleaned"
            logger.info("Temporary files cleaned")
        else:
            logger.info("No temporary files to clean")

        # Explicit confirmation of what's preserved
        message += "\nPermanent storage (.analyzed directories) preserved with ALL workflow data"
        logger.info(
            "CLEANUP COMPLETE: Comprehensive permanent storage preserved, temporary files removed")

    else:
        message += "\nCleanup disabled: All files preserved"
        logger.info("Cleanup disabled: All SLURM and local files preserved")
        if folder:
            message += f"\nFiles preserved at: {folder}"
        if data_location:
            message += f"\nSLURM data preserved at: {data_location}"
        message += "\n Permanent storage with complete workflow data naturally preserved"

    return message


def resolve_workflow_id(
    script_wf_id: Optional[str],
    slurmClient: SlurmClient,
    slurm_job_id: str
) -> str:
    """Validate and resolve workflow ID from available sources with consistency checking.

    Validation steps (fail-fast):
    1. Validate script parameter (if provided) - exception if invalid
    2. Extract from SLURM log - exception if fails
    3. Get from job tracker - exception if fails  
    4. Verify all sources match - exception if inconsistent
    5. Generate fallback only if no sources available

    Args:
        script_wf_id: Workflow ID from script parameter (can be None).
        slurmClient: BIOMERO SlurmClient instance.
        slurm_job_id: SLURM job ID.

    Returns:
        Validated workflow ID to use throughout the script.

    Raises:
        ValueError: If script parameter is invalid UUID.
        RuntimeError: If extraction fails or sources are inconsistent.
    """
    validated_sources = {}

    # Step 1: Validate script parameter (fail immediately if invalid)
    if script_wf_id:
        if not re.match(UUID_PATTERN, script_wf_id, re.IGNORECASE):
            raise ValueError(
                f"Script parameter validation failed: '{script_wf_id[:50]}...' is not a valid UUID")
        validated_sources['script_parameter'] = script_wf_id
        logger.info(f"Script parameter workflow ID validated: {script_wf_id}")

    # Step 2: Extract from SLURM log
    try:
        slurm_wf_id = extract_workflow_uuid_from_log_file(
            slurmClient, slurm_job_id)
        if slurm_wf_id:
            validated_sources['slurm_log'] = slurm_wf_id
            logger.info(f"SLURM log workflow ID extracted: {slurm_wf_id}")
    except Exception as e:
        logger.warning(f"SLURM log extraction failed: {e}")

    # Step 3: Get from job tracker
    if slurmClient.track_workflows:
        try:
            task_id = slurmClient.jobAccounting.get_task_id(slurm_job_id)
            task = slurmClient.workflowTracker.repository.get(task_id)
            tracker_wf_id = str(task.workflow_id)
            validated_sources['job_tracker'] = tracker_wf_id
            logger.info(f"Job tracker workflow ID found: {tracker_wf_id}")
        except Exception as e:
            logger.warning(f"Job tracker lookup failed: {e}")

    # Step 4: Consistency validation
    # job_tracker can return stale data when SLURM recycles job IDs, so it is
    # treated as a lower-priority source.  If the authoritative sources
    # (script_parameter and/or slurm_log) agree with each other, trust them
    # and only warn about a job_tracker mismatch instead of failing hard.
    if validated_sources:
        unique_ids = set(validated_sources.values())
        if len(unique_ids) > 1:
            authoritative = {k: v for k, v in validated_sources.items()
                             if k in ('script_parameter', 'slurm_log')}
            authoritative_ids = set(authoritative.values())
            if len(authoritative_ids) <= 1 and authoritative:
                # Authoritative sources agree; job_tracker is likely stale
                # (SLURM recycles job IDs across workflows)
                logger.warning(
                    f"Workflow ID mismatch in job_tracker (likely stale SLURM job ID reuse). "
                    f"Trusting authoritative sources. All sources: {dict(validated_sources)}")
                wf_id = list(authoritative.values())[0]
            else:
                raise RuntimeError(
                    f"Workflow ID inconsistency: {dict(validated_sources)}")
        else:
            wf_id = list(validated_sources.values())[0]

        sources = list(validated_sources.keys())
        logger.info(f"Workflow ID validated across {sources}: {wf_id}")
        return wf_id

    # Step 5: Generate fallback (only if no sources were available)
    # Convert UUID to string to avoid PostgreSQL type casting issues
    wf_id = str(uuid.uuid4())
    logger.warning(
        f"No workflow ID sources available - generated fallback: {wf_id}")
    return wf_id


def extract_workflow_uuid_from_log_file(
    slurmClient: SlurmClient,
    slurm_job_id: str
) -> Optional[str]:
    """Extract workflow UUID from SLURM job logfile using SlurmClient.

    Uses SlurmClient's existing data location extraction, then extracts the UUID from
    the directory name. UUIDs in the data path typically appear as suffixes.

    Args:
        slurmClient: BIOMERO SlurmClient instance.
        slurm_job_id: SLURM job ID.

    Returns:
        Workflow UUID if found and valid, None otherwise.

    Example:
        >>> extract_workflow_uuid_from_log_file(client, "151")
        "82f53736-278b-4d9a-a6ef-485fc0758993"

    Note:
        Example path: /data/my-scratch/data/151_mask_test_82f53736-278b-4d9a-a6ef-485fc0758993
        Extracts: 82f53736-278b-4d9a-a6ef-485fc0758993
    """

    try:
        # Use existing SlurmClient method to get data location
        data_location = slurmClient.extract_data_location_from_log(
            slurm_job_id)
        if not data_location:
            logger.warning(
                f"No data location found in logfile for job {slurm_job_id}")
            return None

        # Extract directory name from the path
        dir_name = os.path.basename(data_location.rstrip('/'))

        # Look for UUID in the directory name using a more flexible approach
        # UUIDs are 32 hex chars with 4 hyphens in specific positions: xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx
        uuid_regex = r'[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}'
        potential_uuids = re.findall(uuid_regex, dir_name, re.IGNORECASE)

        for potential_uuid in potential_uuids:
            try:
                # Validate using standard library - more reliable than regex
                validated_uuid = uuid.UUID(potential_uuid)
                extracted_uuid = str(validated_uuid).lower()
                logger.info(
                    f"Extracted workflow UUID from directory '{dir_name}': {extracted_uuid}")
                return extracted_uuid
            except ValueError:
                # Not a valid UUID, continue searching
                continue

        logger.warning(f"No valid UUID found in directory name: {dir_name}")
        return None

    except Exception as e:
        logger.error(
            f"Failed to extract workflow UUID from SLURM job {slurm_job_id}: {e}")
        return None


def check_write_access_for_importer(group_name: str, test_wf_id: str = None, conn: BlitzGateway = None) -> Tuple[bool, str]:
    """
    Check if we have write access to create importer storage directories.
    
    This function validates that we can create the required directory structure
    and write files to the permanent storage location that will be needed for
    the importer workflow. This allows us to fail fast if there are permission
    issues before starting expensive SLURM operations.
    
    Args:
        group_name: Name of the OMERO group
        test_wf_id: Test workflow ID to use for path creation (optional)
        conn: Existing OMERO BlitzGateway connection (optional)
        
    Returns:
        Tuple of (success: bool, message: str) indicating if write access works
    """
    if not IMPORTER_ENABLED:
        return True, "Importer not enabled, write check not needed"
        
    if not IMPORTER_AVAILABLE:
        return False, "Importer is enabled but biomero-importer module is not available"
    
    try:
        # Use a test workflow ID if none provided
        if test_wf_id is None:
            import uuid
            test_wf_id = str(uuid.uuid4())
            
        # Get the path where we would need to write
        test_results_path = get_workflow_results_path(group_name, test_wf_id)
        
        # Try to create the directory structure
        os.makedirs(test_results_path, exist_ok=True)
        
        # Try to write a test file
        test_file_path = os.path.join(test_results_path, "write_access_test.txt")
        with open(test_file_path, 'w') as f:
            f.write("BIOMERO write access test")
            
        # Verify we can read it back
        with open(test_file_path, 'r') as f:
            content = f.read()
            if content != "BIOMERO write access test":
                return False, f"Write test failed: file content mismatch in {test_results_path}"
                
        # Clean up test file and directory
        os.remove(test_file_path)
        
        # Try to remove the test directory structure (only if empty)
        try:
            # Remove the timestamp directory if it's empty
            os.rmdir(test_results_path)
            # Try to remove the workflow ID directory if it's empty
            workflow_dir = os.path.dirname(test_results_path)
            try:
                os.rmdir(workflow_dir)
            except OSError:
                pass  # Directory not empty, that's fine
            # Try to remove the .analyzed directory if it's empty
            analyzed_dir = os.path.dirname(workflow_dir)
            try:
                os.rmdir(analyzed_dir)
            except OSError:
                pass  # Directory not empty, that's fine
        except OSError:
            pass  # Directories not empty or other issues, that's fine for cleanup
            
        return True, f"Write access confirmed for {test_results_path}"
        
    except PermissionError as e:
        # Handle permission errors with specific admin guidance
        try:
            base_path = get_importer_group_base_path(group_name)
        except Exception:
            base_path = "path determination failed"
            
        # Get user groups for security filtering (only show groups the user belongs to)
        user_groups = get_current_user_groups(conn) if conn else []
        
        # Simplify accessible mappings display 
        accessible_mappings = []
        try:
            group_mappings = load_group_mappings()

            for group_id, mapping in group_mappings.items():
                if not isinstance(mapping, dict):
                    continue
                group_name_mapped = mapping.get('groupName', 'unknown')
                if group_name_mapped in user_groups:
                    folder_mapped = mapping.get('folder', 'default')
                    accessible_mappings.append(f"  - {group_name_mapped} -> {folder_mapped}")
        except Exception as config_e:
            pass  # Config issues handled in resolution
        
        mappings_text = "\n".join(accessible_mappings) if accessible_mappings else "  (no configured mappings found for your groups)"
        
        error_message = f"""Permission denied writing to '{base_path}' for group '{group_name}'.

Your groups with configured storage mappings:
{mappings_text}

Resolution:
1) User: Try switching to a different group above (if write access works there)
2) Admin: Add or change storage mapping for '{group_name}' group in the biomero importer admin page.  
3) IT: Grant write permissions on '{base_path}' for the biomero user account"""
        
        return False, error_message
    except Exception as e:
        # Handle all other errors with simple, clear message
        error_message = f"Write access check failed: {str(e)}"
        if test_results_path:
            error_message += f"\nAttempted path: {test_results_path}"
        
        error_message += "\n\nContact your BIOMERO administrator to investigate this error."
        
        return False, error_message


def runScript() -> None:
    """Main entry point for SLURM results import with comprehensive data handling.

    Orchestrates the complete import workflow including data extraction, permanent
    storage setup, and execution of requested import operations (attachments,
    dataset imports, tables, etc.).

    The workflow handles both standard OMERO import workflows and importer-enabled
    dataset imports based on configuration.
    """
    logger.info(
        f"Shallow Zarr results: BIOMERO_SHALLOW_ZARR={SHALLOW_ZARR_ENABLED}, "
        f"IMPORTER_ENABLED={IMPORTER_ENABLED}"
    )
    with SlurmClient.from_config() as slurmClient:

        _oldjobs = slurmClient.list_completed_jobs()
        _projects = getUserProjects()
        _plates = getUserPlates()
        _datasets = getUserDatasets()

        client = scripts.client(
            'BIOMERO.SLURM_Import_Results',
            '''Import workflow results from SLURM via biomero-importer.

            Process completed SLURM job results using biomero-importer for scalable remote processing.
            ''',
            scripts.Bool(constants.results.OUTPUT_COMPLETED_JOB,
                         optional=False, grouping="01",
                         default=True),
            scripts.String(constants.results.OUTPUT_SLURM_JOB_ID,
                           optional=False, grouping="01.1",
                           values=_oldjobs),
            scripts.String(constants.results.WORKFLOW_UUID,
                           optional=True, grouping="01.2",
                           description="UUID of the workflow that generated these results (auto-extracted from SLURM log if not provided)"),
            scripts.String(constants.results.TASK_ID,
                           optional=True, grouping="01.3",
                           description="Task ID for biomero workflow tracking and status updates"),
            scripts.String(constants.results.LOG_FALLBACK_TARGET,
                           optional=True, grouping="01.4",
                           description="Guaranteed container (\"DataType:id\", e.g. \"Plate:123\") to force-link the job log to when no other attachment target is selected, so the log is always findable in OMERO. Auto-derived from the workflow input if not provided."),
            scripts.List(constants.results.ROI_TARGET_IMAGE_IDS,
                         optional=True, grouping="01.5",
                         description="Original image IDs available as ROI targets").ofType(rlong(0)),
            scripts.Bool(constants.results.OUTPUT_ATTACH_PROJECT,
                         optional=False,
                         grouping="02",
                         description="Attach a bulk zip archive of all results to a project (backup/download-all). Use the individual file annotations option to access specific output files without downloading the full archive.",
                         default=False),
            scripts.List(constants.results.OUTPUT_ATTACH_PROJECT_ID,
                         optional=True, grouping="02.1",
                         description="Project to attach workflow results to",
                         values=_projects),
            scripts.Bool(constants.results.OUTPUT_ATTACH_DATASET,
                         optional=False,
                         grouping="03",
                         description="Attach a bulk zip archive of all results to a dataset (used when dataset has no parent project). Use the individual file annotations option to access specific output files without downloading the full archive.",
                         default=False),
            scripts.List(constants.results.OUTPUT_ATTACH_DATASET_ID,
                         optional=True, grouping="03.1",
                         description="Dataset to attach workflow results to",
                         values=getUserDatasets()),
            scripts.Bool(constants.results.OUTPUT_ATTACH_PLATE,
                         optional=False,
                         grouping="04",
                         description="Attach a bulk zip archive of all results to a plate. Use the individual file annotations option to access specific output files without downloading the full archive.",
                         default=False),
            scripts.List(constants.results.OUTPUT_ATTACH_PLATE_ID,
                         optional=True, grouping="04.1",
                         description="Plate to attach workflow results to",
                         values=_plates),
            scripts.Bool(constants.results.OUTPUT_ATTACH_OG_IMAGES,
                         optional=False,
                         grouping="05",
                         description="Attach all results to original images as attachments",
                         default=False),
            scripts.Bool(constants.results.OUTPUT_ATTACH_NEW_DATASET,
                         optional=False,
                         grouping="05",
                         description="Import all result as a new dataset via biomero-importer",
                         default=True),
            scripts.String(constants.results.OUTPUT_ATTACH_NEW_DATASET_NAME,
                           optional=True,
                           grouping="05.1",
                           description="Name for the new dataset w/ results",
                           default="Imported_Results"),
            scripts.Bool(constants.results.OUTPUT_ATTACH_NEW_DATASET_DUPLICATE,
                         optional=True,
                         grouping="05.2",
                         description="If there is already a dataset with this name, still create new one? (True) or add to it? (False) ",
                         default=False),
            scripts.Long(constants.results.OUTPUT_ATTACH_NEW_DATASET_ID,
                         optional=True,
                         grouping="05.25",
                         description="Pinpoint an exact Dataset by OMERO ID. If provided, this ID wins over name lookup and Allow duplicate settings."),
            scripts.Bool(constants.results.OUTPUT_ATTACH_NEW_DATASET_RENAME,
                         optional=True,
                         grouping="05.3",
                         description="Rename all imported files as below. You can use variables {original_file}, {original_ext}, {file}, and {ext}. E.g. {original_file}_IMPORTED.{ext}",
                         default=True),
            scripts.String(constants.results.OUTPUT_ATTACH_NEW_DATASET_RENAME_NAME,
                           optional=True,
                           grouping="05.4",
                           description="A new name for the imported images.",
                           default="{original_file}_IMPORTED.{ext}"),
            scripts.Bool(constants.results.OUTPUT_ATTACH_NEW_SCREEN,
                         optional=False,
                         grouping="06",
                         description="Import all result as a new screen via biomero-importer",
                         default=False),
            scripts.String(constants.results.OUTPUT_ATTACH_NEW_SCREEN_NAME,
                           optional=True,
                           grouping="06.1",
                           description="Name for the new screen w/ results",
                           default="Imported_Results"),
            scripts.Bool(constants.results.OUTPUT_ATTACH_NEW_SCREEN_DUPLICATE,
                         optional=True,
                         grouping="06.2",
                         description="If there is already a screen with this name, still create new one? (True) or add to it? (False) ",
                         default=False),
            scripts.Long(constants.results.OUTPUT_ATTACH_NEW_SCREEN_ID,
                         optional=True,
                         grouping="06.25",
                         description="Pinpoint an exact Screen by OMERO ID. If provided, this ID wins over name lookup and Allow duplicate settings."),
            scripts.Bool(constants.results.IMPORT_LABEL_ZARRS,
                         optional=True,
                         grouping="07",
                         description="Also import label zarr directories (segmentation results) as separate datasets",
                         default=True),
            scripts.Bool(constants.results.IMPORT_ONLY_LABELS,
                         optional=True,
                         grouping="07.1",
                         description="Import ONLY label zarr directories (requires Import_Label_Zarrs=true). Skips main image import.",
                         default=True),
            scripts.Bool(constants.results.IMPORT_PLATE_LABEL_PREVIEW,
                         optional=True,
                         grouping="07.2",
                         description="Also create one Plate view whose WellSample pixels use a common image-level label. Off by default and only applies to shallow Plate results.",
                         default=False),
            scripts.String(constants.results.PLATE_LABEL_PREVIEW_NAME,
                           optional=True,
                           grouping="07.3",
                           description="Exact common NGFF label name for the optional label-backed Plate. Leave empty only when exactly one label name exists on every Plate image.",
                           default=""),
            scripts.Bool(constants.results.OUTPUT_ATTACH_TABLE,
                         optional=False,
                         grouping="08",
                         description="Add all csv files as OMERO.tables to the chosen dataset",
                         default=True),
            scripts.Bool(constants.results.OUTPUT_ATTACH_TABLE_DATASET,
                         optional=True,
                         grouping="08.1",
                         description="Attach to the dataset chosen below",
                         default=True),
            scripts.List(constants.results.OUTPUT_ATTACH_TABLE_DATASET_ID,
                         optional=True,
                         grouping="08.2",
                         description="Dataset to attach workflow results to",
                         values=_datasets),
            scripts.Bool(constants.results.OUTPUT_ATTACH_TABLE_PLATE,
                         optional=True,
                         grouping="08.3",
                         description="Attach to the plate chosen below",
                         default=False),
            scripts.List(constants.results.OUTPUT_ATTACH_TABLE_PLATE_ID,
                         optional=True,
                         grouping="08.4",
                         description="Plate to attach workflow results to",
                         values=_plates),
            scripts.Bool(constants.results.OUTPUT_ATTACH_FILE_OUTPUTS,
                         optional=True,
                         grouping="09",
                         description="Attach individual non-image output files (e.g. NumPy arrays, model weights, JSON/YAML configs) as OMERO file annotations. Bilayers workflows with 'array', 'file', or 'executable' output types benefit most from this option. Images and CSVs are handled separately.",
                         default=False),
            scripts.String(
                constants.results.OUTPUT_ATTACH_FILE_OUTPUTS_TARGET,
                optional=True,
                grouping="09",
                description="Container selection policy for non-image file outputs.",
                values=[rstring(value) for value in
                        constants.file_output_targets.USER_VALUES],
                default=constants.file_output_targets.INPUT_CONTAINER),
            scripts.Bool(constants.results.OUTPUT_ATTACH_FILE_OUTPUTS_DATASET,
                         optional=True,
                         grouping="09.1",
                         description="Attach to the dataset chosen below",
                         default=True),
            scripts.List(constants.results.OUTPUT_ATTACH_FILE_OUTPUTS_DATASET_ID,
                         optional=True,
                         grouping="09.2",
                         description="Dataset to attach non-image file outputs to",
                         values=_datasets),
            scripts.Bool(constants.results.OUTPUT_ATTACH_FILE_OUTPUTS_PLATE,
                         optional=True,
                         grouping="09.3",
                         description="Attach to the plate chosen below",
                         default=False),
            scripts.List(constants.results.OUTPUT_ATTACH_FILE_OUTPUTS_PLATE_ID,
                         optional=True,
                         grouping="09.4",
                         description="Plate to attach non-image file outputs to",
                         values=_plates),
            scripts.Bool(constants.results.OUTPUT_CREATE_ROIS,
                         optional=True,
                         grouping="09.5",
                         description="Create ROIs on original images from selected imported label images. Requires dataset or screen image import.",
                         default=False),
            scripts.String(constants.results.ROI_LABEL_PATTERN,
                           optional=True,
                           grouping="09.6",
                           description="Optional advanced glob override for label result basenames. Leave empty for automatic best-effort selection.",
                           default=""),
            scripts.String(constants.results.ROI_SHAPE,
                           optional=True,
                           grouping="09.7",
                           description="OMERO ROI shape representation",
                           values=[rstring("Polygon"), rstring("Mask")],
                           default="Polygon"),
            scripts.Bool(constants.results.ROI_DELETE_LABEL_IMAGES,
                         optional=True,
                         grouping="09.8",
                         description="Delete converted label images from OMERO after successful ROI creation. Workflow files remain in result storage.",
                         default=False),
            scripts.String(constants.results.ROI_NAME_PREFIX,
                           optional=True,
                           grouping="09.9",
                           description="Optional provenance prefix for created ROI names. Run Workflow supplies workflow_name__workflow_uuid automatically.",
                           default=""),
            scripts.String(constants.results.ROI_COLOR,
                           optional=True,
                           grouping="09.95",
                           description="Optional #RRGGBB ROI color. The workflow runner resolves it before starting this script; if left empty, the ROI script uses its own default color.",
                           default=""),
            scripts.Bool(constants.results.ROI_CLEAR_EXISTING,
                         optional=True,
                         grouping="09.10",
                         description="Delete existing ROIs from the original images before adding new ROIs.",
                         default=False),
            scripts.String(constants.results.ROI_CLEAR_FILTER,
                           optional=True,
                           grouping="09.11",
                           description="Optional case-sensitive ROI name filter. Empty deletes all existing ROIs when clearing is enabled.",
                           default=""),
            scripts.Bool(constants.CLEANUP,
                         optional=True,
                         grouping="10",
                         description="Cleanup temporary files after completion (default: True). Turn off for debugging.",
                         default=True),
            scripts.Bool(constants.results.TEST_WRITE_PERMISSIONS_ONLY,
                         optional=True,
                         grouping="10.1",
                         description="DRY-RUN ONLY: Test write permissions to importer storage and exit (no actual import). " + \
                                    "Use this to validate storage configuration before running expensive workflows.",
                         default=False),


            namespaces=[omero.constants.namespaces.NSDYNAMIC],
            version=VERSION,
            authors=["Torec Luik"],
            institutions=["Amsterdam UMC"],
            contact='cellularimaging@amsterdamumc.nl',
            authorsInstitutions=[[1]]
        )
        enable_script_client_keepalive(client)

        try:
            # Initialize all variables that could be used in exception handling/cleanup
            # This prevents UnboundLocalError if an early exception occurs
            task_id = None
            slurm_job_id = None
            wf_id = None
            slurm_data_path = None
            permanent_storage_path = None
            folder = None
            log_file = None
            script_failed = False
            finalization_completed = False
            recovery_locks = ExitStack()
            # Log-upload bookkeeping for the outer-except fallback below.
            # projects: attachment targets, referenced by the fallback if the
            #   happy-path upload never ran.
            # _log_targets: best-available link targets for the log, computed in
            #   the try as projects -> file-output targets -> importer destination.
            #   Hoisted here so the except can reuse whatever was resolved before
            #   the failure (so the log is linked to a container, not orphaned).
            # log_to_upload: best on-disk path of the job log (tmp or permanent).
            # log_uploaded: True once the log has been attached to OMERO, so the
            #   fallback never double-uploads on a genuine partial success.
            projects = []
            _log_targets = []
            log_to_upload = None
            log_uploaded = False
            
            scriptParams = client.getInputs(unwrap=True)
            conn = BlitzGateway(client_obj=client)

            message = ""
            logger.info(f"Import Results: {scriptParams}\n")

            # Check if this is a write access validation request (DRY-RUN ONLY)
            test_write_only = unwrap(client.getInput(constants.results.TEST_WRITE_PERMISSIONS_ONLY)) or False
            if test_write_only:
                logger.info("DRY-RUN: Testing write access for importer storage only")
                
                # Get group name for path resolution
                group_name = conn.getGroupFromContext().getName()
                
                # Perform the write access check with existing connection
                success, result_message = check_write_access_for_importer(group_name, conn=conn)
                client.setOutput(constants.results.MESSAGE_OUTPUT,
                                 rstring(result_message))
                if not success:
                    raise RuntimeError(result_message)
                logger.info(f"Write access check successful: {result_message}")
                return

            # Get task_id if provided for status updates
            task_id = None
            try:
                task_id_input = unwrap(client.getInput(constants.results.TASK_ID))
                if task_id_input and task_id_input.strip():
                    # Convert to UUID object
                    task_id = uuid.UUID(task_id_input.strip())
                    logger.info(f"Using task ID {task_id} for status updates")
                else:
                    logger.debug(
                        "No task ID provided - status updates disabled")
            except (ValueError, TypeError, AttributeError) as e:
                logger.debug(
                    f"No valid task ID provided - status updates disabled: {e}")

            # Job id
            slurm_job_id = unwrap(client.getInput(
                constants.results.OUTPUT_SLURM_JOB_ID)).strip()

            # Get and validate workflow ID using proper UUID parsing
            script_wf_id = None
            try:
                wf_uuid_input = unwrap(client.getInput(constants.results.WORKFLOW_UUID))
                if wf_uuid_input and wf_uuid_input.strip():
                    # Validate UUID format immediately (keep as string for re.match compatibility)
                    script_wf_id = str(uuid.UUID(wf_uuid_input.strip()))
                    logger.info(
                        f"Workflow UUID parameter validated: {script_wf_id}")
            except (ValueError, TypeError, AttributeError) as e:
                logger.warning(f"Invalid workflow UUID format: {e}")
                script_wf_id = None

            # Resolve workflow ID from all available sources with validation
            wf_id = resolve_workflow_id(
                script_wf_id, slurmClient, slurm_job_id)

            # Get group and user info
            group_name = conn.getGroupFromContext().getName()
            username = conn.getUser().getName()

            # Determine which operations are requested
            use_importer_for_datasets = unwrap(client.getInput(
                constants.results.OUTPUT_ATTACH_NEW_DATASET))
            use_importer_for_screens = unwrap(client.getInput(
                constants.results.OUTPUT_ATTACH_NEW_SCREEN))
            process_csv_tables = unwrap(client.getInput(
                constants.results.OUTPUT_ATTACH_TABLE))
            process_file_outputs = unwrap(client.getInput(
                constants.results.OUTPUT_ATTACH_FILE_OUTPUTS)) or False
            file_output_target_mode = unwrap(client.getInput(
                constants.results.OUTPUT_ATTACH_FILE_OUTPUTS_TARGET))
            if not file_output_target_mode:
                file_output_target_mode = (
                    constants.file_output_targets.LEGACY)
            process_attachments = (unwrap(client.getInput(constants.results.OUTPUT_ATTACH_OG_IMAGES)) or
                                   unwrap(client.getInput(constants.results.OUTPUT_ATTACH_PROJECT)) or
                                   unwrap(client.getInput(constants.results.OUTPUT_ATTACH_DATASET)) or
                                   unwrap(client.getInput(constants.results.OUTPUT_ATTACH_PLATE)))

            # Debug the workflow decisions
            logger.info(
                f"Workflow decisions: use_importer_for_datasets={use_importer_for_datasets}, use_importer_for_screens={use_importer_for_screens}, process_csv_tables={process_csv_tables}, process_attachments={process_attachments}, process_file_outputs={process_file_outputs}")

            # Initialize importer only if needed for dataset or screen imports
            importer_initialized = False
            if use_importer_for_datasets or use_importer_for_screens:
                importer_initialized = initialize_importer()

            # Ask job State
            if unwrap(client.getInput(constants.results.OUTPUT_COMPLETED_JOB)):
                _, result = slurmClient.check_job_status([slurm_job_id])
                message += f"\n{result.stdout}"

            # Pull project from OMERO for import operations
            projects = []  # note, can also be plate or dataset now
            if unwrap(client.getInput(
                    constants.results.OUTPUT_ATTACH_PROJECT)):
                project_ids = unwrap(client.getInput(
                    constants.results.OUTPUT_ATTACH_PROJECT_ID))
                projects = [conn.getObject("Project", p.split(":")[0])
                            for p in project_ids]
            if unwrap(client.getInput(constants.results.OUTPUT_ATTACH_DATASET)):
                dataset_ids = unwrap(client.getInput(constants.results.OUTPUT_ATTACH_DATASET_ID))
                projects = [conn.getObject("Dataset", p.split(":")[0])
                            for p in dataset_ids]
            if unwrap(client.getInput(constants.results.OUTPUT_ATTACH_PLATE)):
                plate_ids = unwrap(client.getInput(
                    constants.results.OUTPUT_ATTACH_PLATE_ID))
                projects = [conn.getObject("Plate", p.split(":")[0])
                            for p in plate_ids]

            # MAIN WORKFLOW EXECUTION - runs regardless of project/plate attachment settings
            folder = None
            log_file = None
            slurm_data_path = None

            # Extract project/plate info
            project_info = [
                f"{p.getId()}:{p.getName()}" for p in projects] if projects else []

            # Collect all workflow configuration info
            workflow_config = {
                "ID": wf_id,
                "SLURM_Job": slurm_job_id,
                "User": username,
                "Group": group_name,
                "Importer_initialized": importer_initialized,
                "Projects/Plates": project_info,
                "Use_importer_for_datasets": use_importer_for_datasets,
                "Process_CSV_tables": process_csv_tables,
                "Process_attachments": process_attachments
            }

            logger.info(f"Starting import: {workflow_config}")

            # Serialize retrieval and finalization for the same workflow/job,
            # including concurrent first attempts before a result folder exists.
            result_recovery = recovery_locks.enter_context(result_import_recovery(
                os.path.join(get_importer_group_base_path(group_name),
                             RESULTS_FOLDER, str(wf_id)),
                name=f".biomero-finalize-{uuid.uuid5(uuid.NAMESPACE_URL, str(slurm_job_id))}.lock"))
            # Update task status to IMPORTING if task_id is available
            if task_id and slurmClient.track_workflows:
                try:
                    slurmClient.workflowTracker.update_task_status(
                        task_id, constants.workflow_status.IMPORTING)
                    logger.info(f"Updated task {task_id} status to IMPORTING")
                except Exception as db_e:
                    logger.warning(f"Failed to update task status: {db_e}")
            permanent_storage_path, staged_log_file = (
                find_existing_result_storage(
                    group_name, wf_id, slurm_job_id))
            if permanent_storage_path:
                log_file = staged_log_file
                logger.info(
                    "Reusing staged results from an earlier import attempt: %s",
                    permanent_storage_path)
                if log_file:
                    logger.info("Reusing staged workflow log: %s", log_file)
                else:
                    logger.warning(
                        "No staged workflow log found for job %s; continuing "
                        "with durable result content", slurm_job_id)
            else:
                logger.info("Copying logfile from SLURM...")
            local_tmp_storage = None
            _logfile_max_retries = 5
            _logfile_retry_delay = 10  # seconds between retries
            _logfile_attempts = (
                () if permanent_storage_path
                else range(1, _logfile_max_retries + 1))
            for _logfile_attempt in _logfile_attempts:
                try:
                    tup = slurmClient.get_logfile_from_slurm(slurm_job_id)
                    local_tmp_storage, log_file, _ = tup
                    logger.info(
                        f"Logfile copied successfully on attempt {_logfile_attempt}: {log_file}")
                    break
                except FileNotFoundError as _logfile_err:
                    if _logfile_attempt < _logfile_max_retries:
                        logger.warning(
                            f"Logfile omero-{slurm_job_id}.log not yet available on SLURM "
                            f"(attempt {_logfile_attempt}/{_logfile_max_retries}), "
                            f"retrying in {_logfile_retry_delay}s...")
                        time.sleep(_logfile_retry_delay)
                    else:
                        logger.error(
                            f"Logfile omero-{slurm_job_id}.log not found after "
                            f"{_logfile_max_retries} attempts: {_logfile_err}")
                        raise
            if permanent_storage_path:
                message += "\nReusing previously retrieved workflow results."
            else:
                message += "\nSuccessfully copied logfile."
                logger.info(f"Logfile copied successfully: {log_file}")

            logger.info("Extracting SLURM results...")
            slurm_data_path, filename = None, None
            _bulk_zip_perm: Optional[str] = None  # set once after extraction; used for skip-list and cleanup
            extraction_error = None
            canonical_input_manifest = None
            try:
                slurm_data_path, permanent_storage_path, _, filename, message = extract_or_reuse_slurm_results(
                    slurmClient, slurm_job_id, local_tmp_storage, group_name,
                    wf_id, message, permanent_storage_path, omero_conn=conn,
                    resume_enabled=result_recovery)
                message += f"\nSuccessfully extracted SLURM results: {permanent_storage_path}"
                logger.info(
                    f"SLURM results extracted and available: {permanent_storage_path}")
                # Compute the bulk zip path once from what extraction actually returned.
                # Every later reference uses this variable — no guessing from job ID.
                _bulk_zip_perm = os.path.join(permanent_storage_path, f"{filename}.zip")
            except Exception as e:
                logger.error(f"Failed to extract SLURM results: {e}")
                message += f"\nFailed to extract SLURM results: {e}"
                extraction_error = e  # defer raise so log is still uploaded below

            if (
                IMPORTER_ENABLED and SHALLOW_ZARR_ENABLED
                and SHALLOW_ZARR_OPERATION_AVAILABLE
                and not extraction_error
                and permanent_storage_path
            ):
                canonical_input_manifest = load_canonical_input_snapshot(
                    slurmClient,
                    wf_id,
                )
                if canonical_input_manifest is not None:
                    logger.info(
                        "Loaded %s canonical input record(s) from workflow "
                        "tracking for result processing",
                        len(canonical_input_manifest.inputs),
                    )
                logger.info(
                    "Returned Zarr inspection is delegated to "
                    "BIOMERO.importer after the import order is committed"
                )

            # Copy log to permanent storage (only possible when extraction succeeded),
            # then upload from the best available path so the in-place symlink stays valid.
            # If extraction failed we fall back to the /tmp path so the log is still
            # attached to OMERO before we re-raise.
            log_to_upload = log_file  # fallback: tmp path
            if permanent_storage_path and log_file and os.path.exists(log_file):
                try:
                    log_dest = os.path.join(
                        permanent_storage_path, os.path.basename(log_file))
                    if os.path.abspath(log_file) != os.path.abspath(log_dest):
                        shutil.copy2(log_file, log_dest)
                    log_to_upload = log_dest  # prefer permanent path for in-place import
                    logger.info(f"Workflow log available in permanent storage: {log_dest}")
                    message += "\nLog file available in permanent storage."
                except Exception as _log_copy_err:
                    logger.warning(
                        f"Failed to copy log file to permanent storage: {_log_copy_err}")

            # Pre-build file output targets so the log can be linked there as a fallback
            # when no direct project/plate attachment is configured (e.g. screen-only workflow).
            # The log belongs alongside the metadata CSV — same targets, never an orphan.
            _file_output_targets_for_log = []
            if process_file_outputs:
                if unwrap(client.getInput(constants.results.OUTPUT_ATTACH_FILE_OUTPUTS_DATASET)):
                    _fot_dataset_ids = unwrap(client.getInput(constants.results.OUTPUT_ATTACH_FILE_OUTPUTS_DATASET_ID))
                    if _fot_dataset_ids:
                        _file_output_targets_for_log += [conn.getObject("Dataset", d.split(":")[0]) for d in _fot_dataset_ids]
                if unwrap(client.getInput(constants.results.OUTPUT_ATTACH_FILE_OUTPUTS_PLATE)):
                    _fot_plate_ids = unwrap(client.getInput(constants.results.OUTPUT_ATTACH_FILE_OUTPUTS_PLATE_ID))
                    if _fot_plate_ids:
                        _file_output_targets_for_log += [conn.getObject("Plate", p.split(":")[0]) for p in _fot_plate_ids]
                _file_output_targets_for_log = [t for t in _file_output_targets_for_log if t is not None]

            importer_destination_target = None
            provenance_targets = []
            # Explicit, user-chosen log targets (project/plate/dataset attachment,
            # else file-output targets). May be empty when the user picked an
            # output option that implies no direct container (e.g. importer-only
            # dataset import, or attach-to-original-images).
            _explicit_log_targets = projects if projects else _file_output_targets_for_log
            # Guaranteed input-container floor, resolved lazily and used only when
            # no better target exists. Computed now so the extraction-error path
            # (which runs before the importer step) can still link the log.
            _log_floor = _explicit_log_targets or resolve_log_fallback_target(
                client, conn, slurmClient, slurm_job_id, wf_id)
            _log_targets = _log_floor

            # If extraction failed we still upload the log immediately using the
            # best targets we currently have, then re-raise.
            if extraction_error:
                logger.info("Uploading logfile to OMERO...")
                try:
                    message = upload_log_to_omero(
                        client, conn, message, slurm_job_id,
                        _log_targets, log_to_upload, wf_id=wf_id)
                    log_uploaded = True
                except Exception as _log_upload_err:
                    logger.warning(f"Log upload failed: {_log_upload_err}")

            # Always propagate extraction failure, even if log upload also failed
            if extraction_error:
                raise extraction_error

            # Load input images once — used for both importer description tagging
            # and attachment matching (scenarios 1-3 + 4 with rename).
            _roi_target_ids = unwrap(client.getInput(
                constants.results.ROI_TARGET_IMAGE_IDS)) or []
            input_images = get_images_in_id_order(conn, _roi_target_ids)
            _lookup_task_id = task_id
            if not _lookup_task_id and slurmClient.track_workflows and slurm_job_id:
                try:
                    _lookup_task_id = slurmClient.jobAccounting.get_task_id(slurm_job_id)
                    logger.info(f"Resolved task ID from job accounting: {_lookup_task_id}")
                except Exception as _te:
                    logger.debug(f"Could not resolve task ID from job accounting: {_te}")
            if (not input_images
                    and not unwrap(client.getInput(
                        constants.results.OUTPUT_CREATE_ROIS))
                    and slurmClient.track_workflows
                    and _lookup_task_id):
                try:
                    _task = slurmClient.workflowTracker.repository.get(_lookup_task_id)
                    _input_data = _task.input_data if _task else None
                    if isinstance(_input_data, dict):
                        _image_ids = _input_data.get('IDs', [])
                    elif isinstance(_input_data, list):
                        _image_ids = _input_data
                    else:
                        _image_ids = []
                    if not _image_ids and wf_id and slurmClient.track_workflows:
                        try:
                            _wf = slurmClient.workflowTracker.repository.get(wf_id)
                            for _tid in _wf.tasks:
                                _t = slurmClient.workflowTracker.repository.get(_tid)
                                _td = _t.input_data if _t else None
                                if isinstance(_td, dict):
                                    _ids = _td.get('IDs', [])
                                elif isinstance(_td, list) and all(isinstance(x, int) for x in _td):
                                    _ids = _td
                                else:
                                    _ids = []
                                if _ids:
                                    _image_ids = _ids
                                    logger.info(
                                        f"Found image IDs in task '{_t.task_name}' ({_tid}): {_image_ids}")
                                    break
                        except Exception as _we:
                            logger.debug(f"Could not walk workflow tasks for image IDs: {_we}")
                    if _image_ids:
                        input_images = get_images_in_id_order(
                            conn, _image_ids)
                        logger.info(
                            f"Loaded {len(input_images)} input images for matching: "
                            f"{[img.getId() for img in input_images]}")
                except Exception as _ie:
                    logger.warning(f"Could not load input images from task for matching: {_ie}")

            # IMPORTER WORKFLOW - Dataset and screen image imports
            og_name_map = {}
            roi_pairs = []
            if use_importer_for_datasets or use_importer_for_screens:
                importer_message, og_name_map, importer_destination_target = process_importer_workflow(
                    client, conn, slurmClient, slurm_job_id,
                    group_name, username,
                    permanent_storage_path, wf_id, task_id,
                    input_images=input_images, roi_pairs=roi_pairs,
                    canonical_inputs=canonical_input_manifest,
                    provenance_targets=provenance_targets,
                    recovery=result_recovery,
                    other_outputs_requested=bool(
                        process_csv_tables or process_file_outputs
                        or process_attachments))
                message += importer_message

            if unwrap(client.getInput(constants.results.OUTPUT_CREATE_ROIS)):
                try:
                    if task_id and slurmClient.track_workflows:
                        slurmClient.workflowTracker.update_task_status(
                            task_id,
                            constants.workflow_status.POSTPROCESSING)
                except Exception as status_error:
                    logger.warning(
                        f"Could not publish ROI postprocessing status: {status_error}")
                try:
                    roi_result = execute_roi_postprocessing(
                        client,
                        conn.getScriptService(),
                        roi_pairs,
                        unwrap(client.getInput(constants.results.ROI_SHAPE))
                        or "Polygon",
                        unwrap(client.getInput(
                            constants.results.ROI_LABEL_PATTERN)) or "",
                        delete_label_images=(unwrap(client.getInput(
                            constants.results.ROI_DELETE_LABEL_IMAGES))
                            or False),
                        roi_name_prefix=(unwrap(client.getInput(
                            constants.results.ROI_NAME_PREFIX)) or ""),
                        roi_color=(unwrap(client.getInput(
                            constants.results.ROI_COLOR)) or ""),
                        clear_existing_rois=(unwrap(client.getInput(
                            constants.results.ROI_CLEAR_EXISTING)) or False),
                        clear_roi_filter=(unwrap(client.getInput(
                            constants.results.ROI_CLEAR_FILTER)) or ""),
                    )
                    if roi_result["status"] == "completed":
                        message += f"\nROI postprocessing: {roi_result['message']}"
                    else:
                        message += f"\nROI postprocessing warning: {roi_result['message']}"
                except Exception as roi_error:
                    logger.warning(
                        f"ROI postprocessing failed without failing import: {roi_error}",
                        exc_info=True)
                    message += (
                        "\nROI postprocessing warning: "
                        f"{roi_error}. Imported result images were preserved."
                    )

            # Prefer the importer destination (where images actually landed) over
            # the derived input-container floor, but never over an explicit
            # user-chosen target. So precedence is:
            #   explicit targets > importer destination > input-container floor.
            if not _explicit_log_targets and importer_destination_target:
                _log_targets = [importer_destination_target]

            logger.info("Uploading logfile to OMERO...")
            try:
                message = upload_log_to_omero(
                    client, conn, message, slurm_job_id,
                    _log_targets, log_to_upload, wf_id=wf_id)
                log_uploaded = True
            except Exception as _log_upload_err:
                logger.warning(f"Log upload failed: {_log_upload_err}")

            # Create metadata CSV (after import, to avoid duplicate metadata in import dir)
            logger.info("Creating metadata CSV...")
            metadata_files = create_metadata_csv(
                conn, slurmClient, permanent_storage_path, slurm_job_id, wf_id)
            message += f"\nCreated metadata files: {metadata_files}"
            logger.info(f"Metadata files created: {metadata_files}")
            # Full provenance belongs to result Plates/Datasets even when the
            # user requested no ZIP or individual file attachments. Retain
            # explicitly selected legacy attachment targets too.
            csv_targets = provenance_targets or (
                [importer_destination_target] if importer_destination_target else _log_targets)
            message = attach_provenance_csv(
                client, conn, message, slurm_job_id,
                list(csv_targets) + list(projects), metadata_files, wf_id)

            # SLURM TABLES PROCESSING
            if process_csv_tables:
                zip_message = process_slurm_tables(
                    client, conn, process_csv_tables,
                    permanent_storage_path, wf_id)
                message += zip_message

            # ZIP ATTACHMENT OPERATIONS
            # attached_zip_path: the exact on-disk path of the bulk results zip if it was
            # successfully attached to OMERO; None otherwise.  Used below to decide
            # whether the zip can be removed from permanent storage.
            attached_zip_path: Optional[str] = None
            if process_attachments:
                attachment_message, attached_zip_path = process_zip_attachments(
                    client, conn, permanent_storage_path,
                    filename, projects, slurm_job_id,
                    metadata_files, wf_id, input_images=input_images,
                    og_name_map=og_name_map)
                message += attachment_message

            # NON-IMAGE FILE OUTPUT ANNOTATIONS (bilayers array/file/executable outputs)
            if process_file_outputs:
                file_output_targets = resolve_non_image_output_targets(
                    file_output_target_mode,
                    _file_output_targets_for_log,
                    importer_destination_target,
                    _log_floor,
                )
                if (file_output_target_mode in (
                        constants.file_output_targets.AUTO,
                        constants.file_output_targets.RESULT_DESTINATION)
                        and importer_destination_target is not None):
                    logger.info(
                        "Attaching non-image workflow outputs to the importer "
                        "destination container"
                    )
                elif (file_output_target_mode
                      == constants.file_output_targets.INPUT_PARENT):
                    logger.info(
                        "Attaching non-image workflow outputs to the input "
                        "container parent(s)"
                    )
                elif not _file_output_targets_for_log and _log_floor:
                    logger.info(
                        "No forwarded non-image attachment target was available; "
                        "using the input-container fallback"
                    )
                # Exclude the SLURM job log from file-annotation attachment —
                # upload_log_to_omero already attached it. All other .log files
                # (e.g. workflow run.log) are processed normally.
                # Also exclude the bulk results zip ({job_id}_out.zip) — it is the
                # full archive of all results and is handled by process_zip_attachments;
                # workflow-produced zips inside subdirectories attach normally.
                _file_skip = list(metadata_files or [])
                if metadata_files:
                    _file_skip.append(os.path.join(
                        os.path.dirname(metadata_files[0]),
                        f"metadata_{wf_id or slurm_job_id}.csv"))
                if log_to_upload:
                    _file_skip.append(log_to_upload)
                # Exclude the bulk results zip — handled by process_zip_attachments.
                # Workflow-produced zips inside subdirectories are not affected.
                if _bulk_zip_perm and os.path.exists(_bulk_zip_perm):
                    _file_skip.append(_bulk_zip_perm)
                file_outputs_message = process_non_image_file_outputs(
                    conn, permanent_storage_path, file_output_targets,
                    slurm_job_id, metadata_files=_file_skip, wf_id=wf_id)
                message += file_outputs_message

            # Remove the bulk results zip from permanent storage if it was not attached to OMERO.
            # _bulk_zip_perm was set right after extraction — it is the definitive path, not
            # reconstructed here.  attached_zip_path is non-None only when upload_zip_to_omero
            # succeeded; if the zip is referenced by OMERO (in-place) we must not delete it.
            if _bulk_zip_perm and os.path.exists(_bulk_zip_perm) and not attached_zip_path:
                try:
                    os.remove(_bulk_zip_perm)
                    message += f"\nRemoved bulk zip from permanent storage (not attached, content already imported)"
                    logger.info(f"Removed bulk zip from permanent storage: {_bulk_zip_perm}")
                except Exception as _zip_del_e:
                    logger.warning(f"Could not remove bulk zip from permanent storage: {_zip_del_e}")
                    message += f"\nCould not remove bulk zip: {_zip_del_e}"

            logger.info("Results imported successfully")
            finalization_completed = True
            message += "\nWorkflow execution completed successfully."

            # Update task status to IMPORTED on successful import
            if task_id and slurmClient and slurmClient.track_workflows:
                try:
                    slurmClient.workflowTracker.update_task_status(
                        task_id, constants.workflow_status.IMPORTED)
                    logger.info(f"Updated task {task_id} status to IMPORTED")
                except Exception as db_e:
                    logger.warning(
                        f"Failed to update task completion status: {db_e}")

        except BaseException as e:
            script_failed = True
            logger.error(f"Script execution failed: {e!r}", exc_info=True)
            message += f"\nScript execution failed: {e!r}"

            # Best-effort log upload: if the import failed AFTER the job log was
            # copied from SLURM but BEFORE the happy-path upload ran (e.g. the
            # importer step raised), the log would otherwise never reach OMERO.
            # The log is exactly what the user needs to diagnose the failure, so
            # attach it here. Guarded by log_uploaded to avoid double-uploads.
            # Reuse the richest targets resolved before the failure (projects ->
            # file-output targets -> importer destination) so the log is linked
            # to a container the user can actually find, falling back to projects
            # and finally to the guaranteed input-container floor.
            if not log_uploaded:
                _fallback_log = log_to_upload or log_file
                _fallback_targets = _log_targets if _log_targets else projects
                if not _fallback_targets:
                    try:
                        _fallback_targets = resolve_log_fallback_target(
                            client, conn, slurmClient, slurm_job_id, wf_id)
                    except Exception as _resolve_err:
                        logger.warning(
                            f"Could not resolve log fallback target on failure: {_resolve_err}")
                        _fallback_targets = []
                if _fallback_log and os.path.exists(_fallback_log):
                    try:
                        message = upload_log_to_omero(
                            client, conn, message, slurm_job_id,
                            _fallback_targets, _fallback_log, wf_id=wf_id)
                        log_uploaded = True
                        logger.info("Uploaded job log to OMERO on failure path")
                    except Exception as _fallback_err:
                        logger.warning(
                            f"Best-effort log upload on failure failed: {_fallback_err}")

            # Update task status to FAILED if task_id is available
            if (task_id and slurmClient and slurmClient.track_workflows
                    and not isinstance(e, ResultFinalizationBusy)):
                try:
                    slurmClient.workflowTracker.update_task_status(
                        task_id, constants.workflow_status.FAILED)
                    slurmClient.workflowTracker.fail_task(
                        task_id, f"Import failed: {str(e) or repr(e)}")
                    logger.info(f"Updated task {task_id} status to FAILED")
                except Exception as db_e:
                    logger.warning(
                        f"Failed to update task failure status: {db_e}")

            # Set failure output and re-raise to show red X in OMERO
            try:
                client.setOutput(constants.results.MESSAGE_OUTPUT,
                                 rstring(f"FAILED: {message}"))
            except Exception:
                pass

            # Critical errors should cause script failure
            raise e
        finally:
            # Cleanup is allowed only after successful finalization.
            # Be defensive - don't let cleanup errors mask the original failure
            # Only run cleanup if we have the required variables
            if slurm_job_id is not None and slurmClient is not None:
                try:
                    cleanup_message = cleanup_resources(
                        client, slurmClient, slurm_job_id,
                        slurm_data_path, folder, log_file,
                        completed=finalization_completed)
                    message += cleanup_message
                except Exception as cleanup_error:
                    logger.error(f"Cleanup failed: {cleanup_error}", exc_info=True)
                    # Don't add cleanup errors to message if script already failed
            else:
                logger.debug("Skipping cleanup - required variables not initialized")

            try:
                recovery_locks.close()
            except Exception as lock_error:
                logger.warning("Could not release finalization lock: %s", lock_error)

            # Always try to set outputs - but don't overwrite failure messages
            try:
                if wf_id is not None:
                    client.setOutput(constants.results.WORKFLOW_UUID_OUTPUT, rstring(str(wf_id)))
                # Tell the workflow runner which result folder was imported,
                # so it can clean up the transfer's working files there.
                if permanent_storage_path:
                    client.setOutput(
                        constants.results.RESULTS_PATH_OUTPUT,
                        rstring(str(permanent_storage_path)))
                # Only set success message if we haven't already set a failure message
                if not script_failed:
                    client.setOutput(constants.results.MESSAGE_OUTPUT,
                                     rstring(str(message)))
            except Exception as output_error:
                logger.error(f"Failed to set output: {output_error}")

            try:
                logger.info(
                    f"Completed biomero-importer workflow for job {slurm_job_id} with workflow ID {wf_id}")
            except Exception:
                logger.info("Completed biomero-importer workflow execution")

            try:
                client.closeSession()
            except Exception as close_error:
                logger.error(f"Failed to close session: {close_error}")


def initialize_importer():
    importer_initialized = False
    error_msg = "Failed to initialize biomero-importer"
    try:
        if initialize_importer_integration():
            importer_initialized = True
            logger.info(
                "Successfully initialized biomero-importer for dataset imports")
        else:
            logger.error(error_msg)
            raise RuntimeError(error_msg)
    except Exception as e:
        logger.error(f"{error_msg}: {str(e)}")
        raise RuntimeError(f"{error_msg}: {str(e)}")
    return importer_initialized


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

    runScript()
