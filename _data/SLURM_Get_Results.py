#!/usr/bin/env python
# -*- coding: utf-8 -*-
#
# Original work Copyright (C) 2014 University of Dundee
#                                   & Open Microscopy Environment.
#                    All Rights Reserved.
# Modified work Copyright 2022 Torec Luik, Amsterdam UMC
# Licensed under the GNU General Public License version 2; see LICENSE.

"""
BIOMERO SLURM Results Import Script — Pixel Upload Path

This script handles the import of completed workflow results from SLURM
clusters back into OMERO via pixel data upload (ezomero.post_image) and
file attachments.  Unlike SLURM_Import_Results.py it does NOT use the
biomero-importer or in-place file registration; every image is re-encoded
and uploaded through the standard OMERO pixel pipeline.

Key Features:
- Import results from completed SLURM jobs
- Flexible result organization (attach to original data, new datasets, etc.)
- Support for multiple file formats (TIFF, OME-TIFF, PNG)
- CSV data import as OMERO tables
- Metadata preservation and linking
- Configurable naming and dataset organization
- Comprehensive error handling and logging

Import Options:
- Attach results to original images as file annotations
- Create new datasets via pixel upload (ezomero.post_image)
- Import into parent dataset/plate structure
- Convert CSV files to OMERO tables
- Rename imported images with custom patterns

File Support:
- Images: TIFF, OME-TIFF, PNG formats (pixel upload only)
- Tables: CSV files converted to OMERO.tables
- Metadata: Preserved and attached as key-value map annotations

Source-image matching (same logic as SLURM_Import_Results.py):
- Single input  → trivially map every result to it
- Prefix match  → input name is a proper prefix of result name (priority over similarity)
- Similarity    → difflib ratio; handles renamed outputs (e.g. Nuclei→Cells)
- Positional    → fallback for same-name inputs (OMERO exports as base / base_(1).tif)

This script is typically called automatically by SLURM_Run_Workflow.py
but can be used standalone for manual result importing.

Authors: Torec Luik, OMERO Team
Institution: Amsterdam UMC, University of Dundee
License: GNU GPL version 2 (see LICENSE)
"""

import difflib
import json
import fnmatch
import shutil
import sys
import uuid
from typing import Any, Dict, List, Optional, Tuple
import omero
import omero.gateway
from omero import scripts
from omero.constants.namespaces import NSCREATED
from omero.gateway import BlitzGateway
from omero.rtypes import rlong, rstring, robject, unwrap, wrap
import os
import re
import zipfile
import glob
from biomero import SlurmClient, constants
from biomero.metadata_views import (
    format_large_field_reference, render_workflow_metadata)
import logging
import ezomero
# from aicsimageio import AICSImage
from tifffile import imread, TiffFile
import numpy as np
from omero_metadata.populate import ParsingContext

# Version constant for easy version management
VERSION = "2.10.0b9"


def get_images_by_ids(conn, image_ids):
    """Load source images without querying OMERO for an empty ID list."""
    requested_ids = [int(image_id) for image_id in image_ids]
    if not requested_ids:
        return []
    return [img for img in conn.getObjects("Image", ids=requested_ids) if img]


OBJECT_TYPES = (
    'Plate',
    'Screen',
    'Dataset',
    'Project',
    'Image',
)

logger = logging.getLogger(__name__)

# OMERO processors download only the selected script into an isolated working
# directory. Keep this small integration self-contained instead of importing a
# sibling module which would be absent on a remote worker.
def matches_roi_label_output(path, pattern):
    """Match a user glob against either the basename or normalized path."""
    if not pattern or not pattern.strip():
        return False
    normalized = str(path).replace(chr(92), "/")
    pattern = pattern.strip()
    return (fnmatch.fnmatchcase(os.path.basename(normalized), pattern)
            or fnmatch.fnmatchcase(normalized, pattern))


ROI_LABEL_NAME_HINTS = ("mask", "label", "segment", "instance", "prediction")


def select_roi_image_pairs(image_candidates, pattern=""):
    """Select label/source pairs explicitly or by conservative best effort.

    Candidates are ``(result_id, source_id, result_name, source_name)`` tuples.
    With no advanced glob, a sole result for a source is unambiguous. When a
    source has several results, only names with common label-image hints are
    selected; unresolved groups are skipped without failing result import.
    """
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

_LOGFILE_PATH_PATTERN_GROUP = "DATA_PATH"
_LOGFILE_PATH_PATTERN = "Running [\w-]+? Job w\/ .+? \| .+? \| (?P<DATA_PATH>.+?) \|.*"
SUPPORTED_IMAGE_EXTENSIONS = ['.tif', '.tiff', '.png', '.ome.tif']
SUPPORTED_TABLE_EXTENSIONS = ['.csv']
UUID_PATTERN = r'^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$'


def load_image(conn, image_id):
    """Load OMERO Image object by ID.

    Args:
        conn: Open OMERO BlitzGateway connection.
        image_id (str): ID of the image to load.

    Returns:
        Image: OMERO Image wrapper object.
    """
    return conn.getObject('Image', image_id)


def getOriginalFilename(name: str) -> str:
    """Extract original filename from a workflow-processed filename.

    Parses the embedded original name from the workflow output filename suffix.
    IMPORTANT: pass only the basename, not a full path — directory components
    (e.g. ".analyzed") contain dots and will confuse the regex.

    Args:
        name: Basename of processed file (not a full path).

    Returns:
        Original filename if suffix pattern matches, otherwise the input unchanged.

    Examples:
        >>> getOriginalFilename("Cells Apoptotic.png_merged_z01_t01.tiff")
        "Cells Apoptotic.png"
        >>> getOriginalFilename("Cell-Granules.tif_output.tiff")
        "Cell-Granules.tif"
    """
    match = re.match(pattern=".+\/(.+\.[A-Za-z]+).+\.[tiff|png]", string=name)
    if match:
        name = match.group(1)

    return name


def saveCSVToOmeroAsTable(conn, folder, client,
                          data_type='Dataset', object_id=651, wf_id=None):
    """Save CSV files from folder to OMERO as OMERO.tables.

    Searches for CSV files in the specified folder and converts them to
    OMERO.tables attached to the specified OMERO object. Falls back to
    file attachments if table creation fails.

    Args:
        conn: OMERO BlitzGateway connection.
        folder (str): Path to folder containing CSV files.
        client: OMERO script client for job ID access.
        data_type (str): Type of OMERO object ('Dataset', 'Plate', etc.).
            Defaults to 'Dataset'.
        object_id (int): ID of OMERO object to attach tables to.
            Defaults to 651.
        wf_id (str, optional): Workflow ID for metadata. Defaults to None.

    Returns:
        str: Status message describing import results.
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
                logger.debug(
                    f"Creating FileAnnotation for CSV file: {csv_path}")
                origFName = os.path.join(folder, table_name)
                csv_file_attachment = conn.createFileAnnfromLocalFile(
                    csv_path, origFilePathAndName=origFName,
                    mimetype=mimetype,
                    ns=namespace, desc=description)

                logger.debug(f"FileAnnotation created: {csv_file_attachment}")
                # Ensure the OMERO object is fully loaded
                if data_type == 'Dataset':
                    omero_object = conn.getObject("Dataset", int(object_id))
                elif data_type == 'Project':
                    omero_object = conn.getObject("Project", int(object_id))
                elif data_type == 'Plate':
                    omero_object = conn.getObject("Plate", int(object_id))
                else:
                    raise ValueError(f"Unsupported data_type: {data_type}")
                logger.debug(
                    f"Linking FileAnnotation to OMERO object: {omero_object}")
                omero_object.linkAnnotation(csv_file_attachment)
                logger.debug("FileAnnotation linked successfully.")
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


def match_results_to_inputs(
    result_keys: List[str],
    input_images: List[Any],
) -> Dict[str, Optional[Any]]:
    """Map each result file path to its source input OMERO image.

    Single source of truth for parent-matching used by ALL output paths
    (file attachments and pixel-upload dataset imports).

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
                       Results are sorted by extracted original name so their order
                       matches the original submission order of input_images.

    Unlike SLURM_Import_Results.py there is no og_name_map here: files are
    not renamed on disk in this path, so getOriginalFilename(basename) is
    always the authoritative match key.

    Args:
        result_keys: File paths — one entry per result.
        input_images: Workflow input images in original submission order. NOT sorted.

    Returns:
        Dict mapping each result_key to its matched source Image (or None).
    """
    if not input_images:
        return {k: None for k in result_keys}

    def resolve_match_name(key: str) -> str:
        """Extracted original name for this result path, used for sorting and matching."""
        return getOriginalFilename(os.path.basename(key))

    # Scenario 4 / positional: sort results by extracted name so order matches submission order.
    sorted_keys = sorted(result_keys, key=resolve_match_name) if len(input_images) > 1 else list(result_keys)
    logger.debug(f"Results sorted for source matching: {[os.path.basename(k) for k in sorted_keys]}")

    remaining = list(input_images)  # consumed — each input claimed at most once
    mapping: Dict[str, Optional[Any]] = {}

    for key in sorted_keys:
        if not remaining:
            mapping[key] = None
            continue

        match_name = resolve_match_name(key)

        if len(remaining) == 1:  # scenario 1
            mapping[key] = remaining.pop(0)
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
                    # Results were sorted by extracted name above, so pop order
                    # mirrors the original submission order of input_images.
                    matched = remaining.pop(0)
                    logger.info(
                        f"No name match for '{match_name}'; positional fallback → id={matched.getId()}")
            mapping[key] = matched

    return mapping


def saveImagesToOmeroAsAttachments(conn: BlitzGateway,
                                   folder: str,
                                   client: Any,
                                   metadata_files: List[str],
                                   wf_id: Optional[str] = None,
                                   input_images: Optional[List[Any]] = None
                                   ) -> str:
    """Save image from a (unzipped) folder to OMERO as file attachments.

    Args:
        conn: Connection to OMERO.
        folder: Unzipped folder path.
        client: OMERO client to attach output.
        metadata_files: List of metadata CSV file paths to attach.
        wf_id: Workflow ID for metadata. Defaults to None.
        input_images: Known workflow input images for attachment matching. Defaults to None.

    Returns:
        Message to add to script output.
    """
    all_files = glob.iglob(folder+'**/**', recursive=True)
    files = [f for f in all_files if os.path.isfile(f)
             and any(f.endswith(ext) for ext in SUPPORTED_IMAGE_EXTENSIONS)]
    logger.info(f"Found the following files in {folder}: {files}")
    namespace = NSCREATED + "/SLURM/SLURM_GET_RESULTS"
    job_id = unwrap(client.getInput(
        constants.results.OUTPUT_SLURM_JOB_ID)).strip()
    msg = ""
    message = ""

    # Build result → source mapping once; used for both attachment and legacy paths.
    # match_results_to_inputs owns all scenario logic (prefix, similarity, positional).
    source_map = match_results_to_inputs(files, input_images) if input_images else {}

    for name in files:
        # og_name only needed for the legacy (no input_images) OMERO name-search path.
        og_name = getOriginalFilename(os.path.basename(name))

        if input_images is not None:
            matched = source_map.get(name)
            if matched is None:  # no remaining inputs or genuinely unmatched
                logger.info(f"No source mapped for '{og_name}'; skipping attachment")
                continue
            images = [matched]
        else:
            # Legacy path (no workflow tracking): search OMERO by extracted name.
            images = list(conn.getObjects("Image", attributes={"name": og_name}))
        logger.debug(images)

        if images:
            try:
                original_name = name  # Store original name
                # Rename file with workflow ID before first extension
                if wf_id:
                    filename = os.path.basename(name)
                    first_dot = filename.find('.')
                    if first_dot != -1:
                        # Insert wf_id before the first dot
                        new_name = os.path.join(
                            os.path.dirname(name),
                            f"{filename[:first_dot]}.{wf_id}{filename[first_dot:]}"
                        )
                        try:
                            os.rename(name, new_name)
                            name = new_name  # Update name for the rest of the process
                            logger.debug(f"Renamed file to: {name}")
                        except OSError as e:
                            logger.warning(
                                f"Could not rename file {name}: {e}")

                # Create annotation with renamed file
                source_img = images[0] if images else None
                ext = os.path.splitext(name)[1][1:]
                file_ann = conn.createFileAnnfromLocalFile(
                    name, mimetype=f"image/{ext}",
                    ns=namespace, desc=f"Result from job {job_id}" + (f" (Workflow {wf_id})" if wf_id else "") + f" | analysis {folder}" + (f" | source: {source_img.getName()} (id: {source_img.getId()})" if source_img else ""))

                # Restore original filename after annotation is created
                if name != original_name:
                    try:
                        os.rename(name, original_name)
                        logger.debug(
                            f"Restored original filename: {original_name}")
                    except OSError as e:
                        logger.warning(
                            f"Could not restore original filename {original_name}: {e}")

                logger.info(f"Attaching {name} to image {og_name}")
                for image in images:
                    image.linkAnnotation(file_ann)
                    if metadata_files:
                        message = upload_metadata_csv_to_omero(
                            client, conn, message, job_id, [image], metadata_files, wf_id)
                        
                logger.debug(
                    f"Attaching FileAnnotation to Image: File ID: {file_ann.getId()}, {file_ann.getFile().getName()}, Size: {file_ann.getFile().getSize()}")

                client.setOutput(constants.results.FILE_ANNOTATION_OUTPUT,
                                 robject(file_ann._obj))
            except Exception as e:
                msg = f"Issue attaching file {name} to OMERO {og_name}: {e}"
                logger.warning(msg)
        else:
            msg = f"No images ({og_name}) found to attach {name} to: {images}"
            logger.info(msg)

    logger.debug(files)
    message = f"\nTried attaching result images to OMERO original images!\n{msg}"

    return message


def to_5d(*arys, axes):
    '''
    Convert arrays to 5D format (x,y,z,c,t) handling various input dimensions.

    Parameters:
    -----------
    *arys : numpy.ndarray
        One or more input arrays to be converted to 5D
    axes : str, required
        String indicating the order of dimensions (e.g., 'CYX')

    Returns:
    --------
    numpy.ndarray or list
        Single 5D array or list of 5D arrays in XYZCT order
    '''
    if not arys:
        return None

    target_axes = 'XYZCT'  # Target order
    res = []

    for ary in arys:
        if not isinstance(ary, np.ndarray):
            continue

        # Validate we have axes specified
        if axes is None:
            raise ValueError(
                "The 'axes' parameter is required - dimension order cannot be guessed")

        # Standardize to uppercase and validate
        current_axes = axes.upper()
        if len(current_axes) != ary.ndim:
            raise ValueError(
                f"Axes string '{current_axes}' does not match array dimensions {ary.ndim}")

        # Create a 5D array by adding missing dimensions
        img_5d = ary
        current_order = current_axes

        # Add missing dimensions
        for dim in "XYZCT":
            if dim not in current_order:
                img_5d = np.expand_dims(img_5d, axis=-1)
                current_order += dim

        # Reorder dimensions if needed
        if current_order != target_axes:
            # Create list of current positions for each dimension
            current_positions = []
            for dim in target_axes:
                current_positions.append(current_order.index(dim))

            # Rearrange dimensions
            img_5d = np.moveaxis(img_5d, current_positions,
                                 range(len(target_axes)))

        res.append(img_5d)

    return res[0] if len(res) == 1 else res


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


def add_image_annotations(conn, slurmClient, object_id, job_id, wf_id=None):
    object_type = "Image"  # Set to Image when it's a dataset
    outcomes = []

    def write_map(**kwargs):
        annotation_id, status = post_provenance_map_annotation(**kwargs)
        outcomes.append(status)
        return annotation_id

    ns_wf = "biomero/workflow"
    if slurmClient.track_workflows and wf_id:
        try:
            for annotation in render_workflow_metadata(
                    slurmClient.workflowTracker, wf_id):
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


def saveImagesToOmeroAsDataset(conn, slurmClient, folder, client, dataset_id,
                               new_dataset=True, wf_id=None, input_images=None,
                               roi_label_pattern="", roi_pairs=None):
    """Save images from a (unzipped) folder to OMERO as a dataset via pixel upload.

    Reads each image with tifffile, reshapes to 5D XYZCT, and posts via
    ezomero.post_image. Source image is matched using the same prefix/similarity/
    positional logic as the attachment path.

    Args:
        conn: OMERO BlitzGateway connection.
        slurmClient: BIOMERO SlurmClient instance.
        folder: Path to unzipped folder containing result images.
        client: OMERO script client for job ID and rename settings.
        dataset_id: ID of the destination OMERO Dataset.
        new_dataset: Whether to link the new dataset to the source project. Defaults to True.
        wf_id: Workflow ID for metadata annotations. Defaults to None.
        input_images: Known workflow input images for source matching. Defaults to None.

    Returns:
        Message to add to script output.
    """
    all_files = glob.iglob(folder+'**/**', recursive=True)
    files = [f for f in all_files if os.path.isfile(f)
             and any(f.endswith(ext) for ext in SUPPORTED_IMAGE_EXTENSIONS)]
    logger.info(f"Found the following files in {folder}: {files}")
    msg = ""
    job_id = unwrap(client.getInput(
        constants.results.OUTPUT_SLURM_JOB_ID)).strip()
    images = None
    if files:
        # Build result → source mapping once; shared by all files in this folder.
        # match_results_to_inputs owns all scenario logic (prefix, similarity, positional).
        source_map = match_results_to_inputs(files, input_images) if input_images else {}

        for name in files:
            # og_name only needed for the legacy (no input_images) OMERO name-search path.
            og_name = getOriginalFilename(os.path.basename(name))
            if input_images is not None:
                source_img = source_map.get(name)
                images = [source_img] if source_img else []
            else:
                images = list(conn.getObjects("Image", attributes={
                    "name": f"{og_name}"}))
                source_img = images[0] if images else None
            logger.debug(images)
            try:
                # import the masked image for now
                with TiffFile(name) as tif:
                    img_data = tif.asarray()
                    axes = tif.series[0].axes
                source_image_id = source_img.getId() if source_img else None
                logger.debug(
                    f"{img_data.shape}, {dataset_id}, {source_image_id}, {img_data.dtype}")
                logger.debug(
                    f"B4 turning to yxzct -- Number of unique values: {np.unique(img_data)} | shape: {img_data.shape}"
                )

                logger.debug("axes: " + str(axes))
                img_data = to_5d(img_data, axes=axes)
                logger.debug(f"Reshaped:{img_data.shape}")

                if unwrap(client.getInput(
                        constants.results.OUTPUT_ATTACH_NEW_DATASET_RENAME)):
                    renamed = rename_import_file(client, name, og_name)
                else:
                    # only keep filename not entire filepath
                    renamed = os.path.basename(name)

                logger.debug(
                    f"B4 posting to Omero -- Number of unique values: {np.unique(img_data)} | shape: {img_data.shape} | dtype: {img_data.dtype}"
                )
                img_id = ezomero.post_image(conn, img_data,
                                            renamed,
                                            dataset_id=dataset_id,
                                            dim_order="xyzct",
                                            # source_image_id=source_image_id,
                                            description=f"Result from job {job_id}" + (f" (Workflow {wf_id})" if wf_id else "") + f" | analysis {folder}" + (f" | source: {source_img.getName()} (id: {source_img.getId()})" if source_img else ""))

                if roi_pairs is not None and source_img is not None:
                    roi_pairs.append((
                        int(img_id), int(source_img.getId()), name,
                        source_img.getName()))
                    logger.info(
                        f"Queued imported result image {img_id} for automatic "
                        f"ROI selection against source {source_img.getId()}")

                # Add metadata
                annotation_status = add_image_annotations(
                    conn, slurmClient, img_id, job_id, wf_id)
                if annotation_status != "complete":
                    msg += f"\nProvenance warning for image {img_id}: {annotation_status} view"

                del img_data
                omero_img, img_data = ezomero.get_image(
                    conn, img_id, pyramid_level=0, xyzct=True)
                logger.debug(
                    f"Retrieving from EZOmero --Number of unique values: {np.unique(img_data)} | shape: {img_data.shape}")

                # omero_pix = omero_img.getPrimaryPixels()
                # size_x = omero_pix.getSizeX()
                # size_y = omero_pix.getSizeY()
                # size_c = omero_img.getSizeC()
                # size_z = omero_img.getSizeZ()
                # size_t = omero_img.getSizeT()

                default_z = omero_img.getDefaultZ()+1
                t = omero_img.getDefaultT()+1
                plane = omero_img.renderImage((default_z,)[0]-1, t-1)

                logger.debug(
                    f"Render from Omero object --Number of unique values: {np.unique(plane)} ")

                logger.info(
                    f"Uploaded {name} as {renamed} (from image {og_name}): {img_id}")
                # os.remove(name)
            except Exception as e:
                msg = f"Issue uploading file {name} to OMERO {og_name}: {e}"
                logger.warning(msg)
                raise RuntimeError(e)

        if images and new_dataset:  # link new dataset to OG project
            parent_dataset = images[0].getParent()
            parent_project = None
            if parent_dataset is not None:
                parent_project = parent_dataset.getParent()
            if parent_project and parent_project.canLink():
                # and put it in the current project
                logger.debug(
                    f"{parent_dataset}, {parent_project}, {parent_project.getId()}, {dataset_id}")
                project_link = omero.model.ProjectDatasetLinkI()
                project_link.parent = omero.model.ProjectI(
                    parent_project.getId(), False)
                project_link.child = omero.model.DatasetI(
                    dataset_id, False)
                update_service = conn.getUpdateService()
                update_service.saveAndReturnObject(project_link)

        logger.debug(files)
        message = f"\nTried importing images to dataset {dataset_id}!\n{msg}"
    else:
        message = f"\nNo files found to upload in {folder}"

    return message


def rename_import_file(client, name, og_name):
    pattern = unwrap(client.getInput(constants.results.OUTPUT_ATTACH_NEW_DATASET_RENAME_NAME))
    logger.debug(f"Overwriting name {name} with pattern: {pattern}")
    
    # Handle double extensions (e.g., .ome.tiff, .ome.zarr)
    from pathlib import PurePath
    
    # Get result file info (name parameter)
    result_filename = os.path.basename(name)
    result_suffixes = PurePath(result_filename).suffixes  # e.g. ['.ome', '.tiff']
    result_ext_combo = ''.join(result_suffixes)  # e.g. '.ome.tiff'
    if result_ext_combo:
        result_file_base = result_filename[:-len(result_ext_combo)]
        ext = result_ext_combo[1:]  # Remove leading dot for {ext}
    else:
        result_file_base = os.path.splitext(result_filename)[0]
        ext = os.path.splitext(result_filename)[1][1:]  # Fallback for no extension
    
    # Get original file info (og_name parameter) - clean up any trailing dots
    original_filename = os.path.basename(og_name).rstrip('.')  # Remove trailing dots
    original_suffixes = PurePath(original_filename).suffixes
    original_ext_combo = ''.join(original_suffixes)
    if original_ext_combo:
        original_file = original_filename[:-len(original_ext_combo)]
        original_ext = original_ext_combo[1:]  # Remove leading dot for {original_ext}
    else:
        original_file = os.path.splitext(original_filename)[0]
        original_ext = os.path.splitext(original_filename)[1][1:]  # Fallback for no extension
    
    # Create variables for pattern formatting
    variables = {
        'original_file': original_file,      # Original file basename without extension
        'original_ext': original_ext,        # Original file extension (handles double extensions)
        'file': result_file_base,            # Result file basename without extension  
        'ext': ext                           # Result file extension (handles double extensions)
    }
    
    logger.debug(f"Rename variables: original_filename='{original_filename}', original_suffixes={original_suffixes}, variables={variables}")
    name = pattern.format(**variables)
    logger.info(f"New name: {name}")
    return name


def getUserPlates():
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


def getUserDatasets():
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


def getUserProjects():
    """ Get (OMERO) Projects that user has access to.

    Returns:
        List: List of project ids and names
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
        message += f" Failed to cleanup tmp files: {e}"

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


def upload_metadata_csv_to_omero(client, conn, message, slurm_job_id, attachment_targets, metadata_files, wf_id=None):
    """Upload metadata CSV to OMERO as file attachments.

    Creates file annotation for metadata CSV and attaches to specified OMERO objects.
    Renames the file to include workflow ID for better organization.

    Args:
        client: OMERO client.
        conn: Open connection to OMERO.
        message: Current script output message.
        slurm_job_id: ID of the SLURM job the metadata came from.
        attachment_targets: OMERO objects to attach metadata to.
        metadata_files: List of metadata CSV file paths.
        wf_id: Workflow ID for metadata. Defaults to None.

    Returns:
        Updated message with operation results.

    Raises:
        RuntimeError: If upload fails.
    """
    if not metadata_files or not attachment_targets:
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
            logger.debug(f"Created renamed metadata copy: {renamed_metadata_file}")
        else:
            logger.debug(f"Using existing renamed metadata copy: {renamed_metadata_file}")
        
        # Upload metadata CSV and link to target objects
        logger.info(f"Uploading {renamed_metadata_file} and attaching to {attachment_targets}")
        mimetype = "text/csv"
        namespace = NSCREATED + "/SLURM/SLURM_GET_RESULTS"
        description = f"Workflow metadata from SLURM job {slurm_job_id}"
        if wf_id:
            description += f" (Workflow {wf_id})"
        
        annotation = conn.createFileAnnfromLocalFile(
            renamed_metadata_file, mimetype=mimetype,
            ns=namespace, desc=description)

        linked = 0
        failed = 0
        seen = set()
        for obj in attachment_targets:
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


def create_metadata_csv(conn, slurmClient, target_path, job_id, wf_id=None):
    """Create metadata.csv file with workflow and job metadata.

    The metadata.csv file is created in the same directory as the image files.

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
    metadata_rows.append(['Import_Group', conn.getGroupFromContext().getName()])

    if slurmClient.track_workflows and wf_id:
        try:
            wf = slurmClient.workflowTracker.repository.get(wf_id)

            # Extract version from description
            version_match = re.search(r'\d+\.\d+\.\d+', wf.description)
            workflow_version = version_match.group(0) if version_match else "Unknown"

            # Add workflow metadata
            metadata_rows.extend([
                [constants.metadata_keys.WORKFLOW_ID, str(wf_id)],
                ['Workflow_Name', wf.name],
                ['Workflow_Version', str(workflow_version)],
                ['Workflow_Created_On', wf._created_on.isoformat()],
                ['Workflow_Modified_On', wf._modified_on.isoformat()],
                ['Workflow_Task_IDs', ", ".join([str(tid) for tid in wf.tasks])]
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
                    [f'{task_prefix}Job_IDs', ", ".join([str(jid) for jid in task.job_ids])]
                ])

                # Add task parameters
                if task.params:
                    for param_key, param_value in task.params.items():
                        metadata_rows.append([f'{task_prefix}Param_{param_key}', str(param_value)])

                # Preserve the job values that also appear in the searchable
                # view, including any command/environment that needs fallback.
                for jid in task.job_ids:
                    job_prefix = f"{task_prefix}Job_{jid}_"
                    metadata_rows.append(
                        [f'{job_prefix}Result_Message', task.result_message or ''])
                    if task.results:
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

    # Find where to put metadata.csv - same logic as images
    all_files = glob.iglob(target_path + '**/**', recursive=True)
    image_files = [f for f in all_files if os.path.isfile(f)
                   and any(f.endswith(ext) for ext in SUPPORTED_IMAGE_EXTENSIONS)]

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
        for img_dir in directories_with_images.keys():
            if wf_id:
                metadata_file = os.path.join(img_dir, f"metadata_{wf_id}.csv")
            else:
                metadata_file = os.path.join(img_dir, f"metadata_{job_id}.csv")

            with open(metadata_file, 'w', newline='', encoding='utf-8') as csvfile:
                import csv
                writer = csv.writer(csvfile)
                writer.writerows(metadata_rows)

            created_files.append(metadata_file)
            logger.info(f"Created metadata CSV: {metadata_file}")
    else:
        # Fallback to base directory if no images found
        if wf_id:
            metadata_file = os.path.join(target_path, f"metadata_{wf_id}.csv")
        else:
            metadata_file = os.path.join(target_path, f"metadata_{job_id}.csv")
        logger.warning(f"No image files found, creating metadata.csv in base directory: {metadata_file}")

        with open(metadata_file, 'w', newline='', encoding='utf-8') as csvfile:
            import csv
            writer = csv.writer(csvfile)
            writer.writerows(metadata_rows)

        created_files = [metadata_file]

    logger.info(f"Metadata CSV written successfully with {len(metadata_rows)} data rows to {len(created_files)} locations")
    return created_files


def upload_contents_to_omero(client, conn, slurmClient, message, folder,
                             metadata_files, wf_id=None, input_images=None,
                             roi_pairs=None, provenance_targets=None):
    """Upload contents of folder to OMERO

    Args:
        client (_type_): OMERO client
        conn (_type_): Open connection to OMERO
        slurmClient (SlurmClient): BIOMERO client
        message (String): Script output
        folder (String): Path to folder with content
        metadata_files (List[str]): List of metadata CSV file paths
        wf_id (str, optional): Workflow ID if available. Defaults to None.
        input_images (list, optional): Known workflow input images for attachment matching.
    """
    try:
        if unwrap(client.getInput(constants.results.OUTPUT_ATTACH_OG_IMAGES)):
            # upload and link individual images
            msg = saveImagesToOmeroAsAttachments(conn=conn, folder=folder,
                                                 client=client,
                                                 metadata_files=metadata_files,
                                                 wf_id=wf_id,
                                                 input_images=input_images)
            message += msg
        if unwrap(client.getInput(constants.results.OUTPUT_ATTACH_TABLE)):
            if unwrap(client.getInput(
                    constants.results.OUTPUT_ATTACH_TABLE_DATASET)):
                data_type = 'Dataset'
                dataset_ids = unwrap(client.getInput(
                    constants.results.OUTPUT_ATTACH_TABLE_DATASET_ID))
                logger.debug(dataset_ids)
                for d_id in dataset_ids:
                    object_id = d_id.split(":")[0]
                    msg = saveCSVToOmeroAsTable(
                        conn=conn, folder=folder, client=client,
                        data_type=data_type, object_id=object_id, wf_id=wf_id)
                    message += msg
            if unwrap(client.getInput(
                    constants.results.OUTPUT_ATTACH_TABLE_PLATE)):
                data_type = 'Plate'
                plate_ids = unwrap(client.getInput(
                    constants.results.OUTPUT_ATTACH_TABLE_PLATE_ID))
                logger.debug(plate_ids)
                for p_id in plate_ids:
                    object_id = p_id.split(":")[0]
                    msg = saveCSVToOmeroAsTable(
                        conn=conn, folder=folder, client=client,
                        data_type=data_type, object_id=object_id, wf_id=wf_id)
                    message += msg
        if unwrap(client.getInput(
                constants.results.OUTPUT_ATTACH_NEW_DATASET)):
            # create a new dataset for new images
            dataset_name = unwrap(client.getInput(constants.results.OUTPUT_ATTACH_NEW_DATASET_NAME))

            # If an explicit Dataset_ID is provided, use it directly — skip name lookup entirely
            explicit_dataset_id = unwrap(client.getInput(constants.results.OUTPUT_ATTACH_NEW_DATASET_ID))
            if explicit_dataset_id:
                dataset_id = int(explicit_dataset_id)
                create_new_dataset = False
                logger.info(f"Using explicit {constants.results.OUTPUT_ATTACH_NEW_DATASET_ID}: {dataset_id} (skipping name lookup)")
            else:
                create_new_dataset = unwrap(client.getInput(constants.results.OUTPUT_ATTACH_NEW_DATASET_DUPLICATE))
                if not create_new_dataset:  # check the named dataset first
                    try:
                        existing_datasets_w_name = [d.id for d in conn.getObjects(
                            'Dataset',
                            attributes={"name": dataset_name})]
                        #  if type(d) == omero.model.ProjectI
                        if not existing_datasets_w_name:
                            create_new_dataset = True
                        else:
                            dataset_id = existing_datasets_w_name[0]
                    except Exception:
                        create_new_dataset = True

            if create_new_dataset:  # just create a new dataset
                dataset = omero.model.DatasetI()
                dataset.name = rstring(dataset_name)
                desc = "Images in this Dataset are label masks of job:\n"\
                    "  Id: %s" % (unwrap(client.getInput(
                        constants.results.OUTPUT_SLURM_JOB_ID)))
                if wf_id:
                    desc += f"\n  Workflow: {wf_id}"
                dataset.description = rstring(desc)
                update_service = conn.getUpdateService()
                dataset = update_service.saveAndReturnObject(dataset)
                dataset_id = dataset.id.val

            if provenance_targets is not None:
                provenance_targets.append(conn.getObject("Dataset", dataset_id))

            msg = saveImagesToOmeroAsDataset(conn=conn,
                                             slurmClient=slurmClient,
                                             folder=folder,
                                             client=client,
                                             dataset_id=dataset_id,
                                             new_dataset=create_new_dataset,
                                             wf_id=wf_id,
                                             input_images=input_images,
                                             roi_label_pattern=(unwrap(client.getInput(
                                                 constants.results.ROI_LABEL_PATTERN)) or ""),
                                             roi_pairs=roi_pairs)
            message += msg

    except Exception as e:
        message += f" Failed to upload contents to OMERO: {e}"
        raise RuntimeError(message)

    return message


def unzip_zip_locally(message, folder):
    """ Unzip a zipfile

    Args:
        message (String): Script output
        folder (String): zipfile name/path (w/out zip ext)
    """
    try:
        # unzip locally
        with zipfile.ZipFile(f"{folder}.zip", "r") as zip:
            zip.extractall(folder)
        logger.debug(f"Unzipped {folder} on the server")
    except Exception as e:
        message += f" Unzip failed: {e}"
        raise RuntimeError(message)

    return message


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


def upload_log_to_omero(client: Any,
                        conn: BlitzGateway,
                        message: str,
                        slurm_job_id: str,
                        projects: List[Any],
                        file: str,
                        wf_id: Optional[str] = None) -> str:
    """ Upload a (log/text)file to omero 

    Args:
        client (_type_): OMERO client
        conn (_type_): Open connection to OMERO
        message (String): Script output
        slurm_job_id (String): ID of the SLURM job the log came from
        projects (List): OMERO projects to attach log to
        file (String): path to / name of log file
        wf_id (str, optional): Workflow ID if available. Defaults to None.
    """
    try:
        # upload log and link to project(s)
        logger.info(f"Uploading {file} and attaching to {projects}")
        mimetype = "text/plain"
        namespace = NSCREATED + "/SLURM/SLURM_GET_RESULTS"
        description = f"Log from SLURM job {slurm_job_id}"
        if wf_id:
            description += f" (Workflow {wf_id})"
        # Only this first log upload can be the first use of its namespace in
        # a run, so only it needs the retry; later uploads cannot lose the race.
        annotation = retry_namespace_race(
            lambda: conn.createFileAnnfromLocalFile(
                file, mimetype=mimetype,
                ns=namespace, desc=description))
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


def upload_zip_to_omero(client: Any,
                        conn: BlitzGateway,
                        message: str,
                        slurm_job_id: str,
                        projects: List[Any],
                        folder: str,
                        wf_id: Optional[str] = None) -> str:
    """ Upload a zip to omero (without unpacking)

    Args:
        client (_type_): OMERO client
        conn (_type_): Open connection to OMERO
        message (String): Script output
        slurm_job_id (String): ID of the SLURM job the zip came from
        projects (List): OMERO projects to attach zip to
        folder (String): path to / name of zip (w/o zip extension)
    """
    try:
        # upload zip and link to project(s)
        logger.info(f"Uploading {folder}.zip and attaching to {projects}")
        mimetype = "application/zip"
        namespace = NSCREATED + "/SLURM/SLURM_GET_RESULTS"
        description = f"Results from SLURM job {slurm_job_id}"
        if wf_id:
            description += f" (Workflow {wf_id})"
        zip_annotation = conn.createFileAnnfromLocalFile(
            f"{folder}.zip", mimetype=mimetype,
            ns=namespace, desc=description)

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


def resolve_non_image_output_targets(
        target_mode, configured_input_targets, result_destination_target,
        input_container_fallback=None):
    """Resolve file-annotation containers for the classic result route."""
    input_targets = list(
        configured_input_targets or input_container_fallback or [])
    mode = target_mode or constants.file_output_targets.LEGACY
    if mode in (constants.file_output_targets.AUTO,
                constants.file_output_targets.RESULT_DESTINATION) \
            and result_destination_target is not None:
        return [result_destination_target]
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


def resolve_classic_result_destination(client, conn):
    """Return the Dataset selected or created for classic image results."""
    if not unwrap(client.getInput(
            constants.results.OUTPUT_ATTACH_NEW_DATASET)):
        return None
    explicit_id = unwrap(client.getInput(
        constants.results.OUTPUT_ATTACH_NEW_DATASET_ID))
    if explicit_id:
        return conn.getObject("Dataset", int(explicit_id))
    name = unwrap(client.getInput(
        constants.results.OUTPUT_ATTACH_NEW_DATASET_NAME))
    if not name:
        return None
    return next(iter(conn.getObjects(
        "Dataset", attributes={"name": name})), None)


def process_non_image_file_outputs(
    conn,
    folder: str,
    projects: list,
    slurm_job_id: str,
    metadata_files=None,
    wf_id=None,
) -> str:
    """Attach individual non-image, non-CSV output files as OMERO file annotations.

    Scans *folder* for files that are neither images nor CSV tables nor SLURM
    job logs.  Each remaining file (e.g. NumPy arrays, model weights,
    JSON/YAML configs) is uploaded as a
    :class:`omero.model.FileAnnotation` and linked to every object in *projects*.

    Args:
        conn: Open OMERO BlitzGateway connection.
        folder: Path to the extracted workflow output directory.
        projects: List of OMERO projects/plates/datasets to link annotations to.
        slurm_job_id: SLURM job ID used in annotation descriptions.
        metadata_files: File paths already attached as metadata CSVs (skipped).
        wf_id: Workflow UUID used in annotation descriptions.

    Returns:
        Status message describing what was attached.
    """
    import mimetypes

    if not projects:
        logger.warning("process_non_image_file_outputs: no OMERO objects provided; skipping")
        return "\nNo OMERO objects available for file annotation."

    skip_paths = set(metadata_files or [])
    skip_extensions = (
        '.tif', '.tiff', '.ome.tif', '.ome.tiff',
        '.png', '.jpg', '.jpeg', '.gif', '.bmp',
        '.lsm', '.czi', '.nd2', '.oib', '.oif', '.vsi', '.scn',
        '.svs', '.ims', '.lif', '.pic', '.flex', '.zvi',
        '.zarr', '.ome.zarr',
        '.dm3', '.dm4', '.ser', '.img', '.hdr', '.sdt',
        '.psd', '.fits', '.dcm', '.dicom',
        '.stk', '.lei', '.mrc', '.rec', '.st',
        '.mvd2', '.afi', '.exp', '.ipw', '.raw',
        '.nrrd', '.nhdr', '.am', '.amiramesh',
        '.avi', '.mov', '.flv', '.swf',
        '.csv',
        # NOTE: .log is intentionally omitted — workflow-generated log files
        # (e.g. run.log) are attached as individual file annotations. The SLURM
        # job log lives in local_tmp_storage, not in the scanned folder, so
        # there is no risk of double-attachment in Get_Results.
    )

    namespace = NSCREATED + "/SLURM/SLURM_GET_RESULTS"
    message = ""
    attached_count = 0
    skipped_count = 0

    for dirpath, dirnames, filenames in os.walk(folder):
        # Prune zarr store directories — chunk files inside have no extension and
        # would otherwise be picked up as file annotations. Zarr outputs are
        # image-type outputs handled by the importer, not this function.
        dirnames[:] = [d for d in dirnames
                       if not d.lower().endswith(('.zarr', '.ome.zarr'))]
        for fname in filenames:
            file_path = os.path.join(dirpath, fname)

            if file_path in skip_paths:
                skipped_count += 1
                continue

            lower = fname.lower()
            if any(lower.endswith(ext) for ext in skip_extensions):
                skipped_count += 1
                continue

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
                file_ann = conn.createFileAnnfromLocalFile(
                    file_path, mimetype=mimetype,
                    ns=namespace, desc=description)
                logger.info(f"Created file annotation for {file_path} (id={file_ann.getId()})")
            except Exception as e:
                logger.error(f"Failed to create file annotation for {file_path}: {e}")
                message += f"\nFailed to annotate {fname}: {e}"
                continue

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


def extract_data_location_from_log(export_file):
    """Read SLURM job logfile to find location of the data

    Args:
        export_file (String): Path to the logfile

    Returns:
        String: Data location according to the log
    """
    # TODO move to SlurmClient? makes more sense to read this remotely? Can we?
    with open(export_file, 'r', encoding='utf-8') as log:
        data_location = None
        for line in log:
            try:
                logger.debug(f"logline: {line}")
            except UnicodeEncodeError as e:
                logger.error(f"Unicode error: {e}")
                line = line.encode(
                    'ascii', 'ignore').decode('ascii')
                logger.debug(f"logline: {line}")
            match = re.match(pattern=_LOGFILE_PATH_PATTERN, string=line)
            if match:
                data_location = match.group(_LOGFILE_PATH_PATTERN_GROUP)
                break
    return data_location


def resolve_workflow_id(
    script_wf_id: str,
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
        try:
            uuid.UUID(script_wf_id)
        except ValueError:
            raise ValueError(f"Invalid UUID format in script parameter: {script_wf_id}")
        validated_sources['script_parameter'] = script_wf_id
        logger.info(f"Script parameter workflow ID validated: {script_wf_id}")

    # Step 2: Extract from SLURM log
    try:
        slurm_wf_id = extract_workflow_uuid_from_log_file(slurmClient, slurm_job_id)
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
            if tracker_wf_id:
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
    wf_id = uuid.uuid4()
    logger.warning(f"No workflow ID sources available - generated fallback: {wf_id}")
    return wf_id


def extract_workflow_uuid_from_log_file(
    slurmClient: SlurmClient,
    slurm_job_id: str
) -> str:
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
        data_location = slurmClient.extract_data_location_from_log(slurm_job_id)
        if not data_location:
            logger.warning(f"No data location found in SLURM log for job {slurm_job_id}")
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
                logger.info(f"Extracted workflow UUID from directory '{dir_name}': {extracted_uuid}")
                return extracted_uuid
            except ValueError:
                # Not a valid UUID, continue searching
                continue
        
        logger.warning(f"No valid UUID found in directory name: {dir_name}")
        return None

    except Exception as e:
        logger.error(f"Failed to extract workflow UUID from SLURM job {slurm_job_id}: {e}")
        return None


IMPORT_FAILED_MESSAGE = (
    "The results could not be imported into OMERO. Nothing was removed from "
    "the cluster; contact your administrator. The details are in the script "
    "log.")
LOG_NOT_UPLOADED_NOTE = "job log not uploaded; see the script log"
CLEANUP_FAILED_NOTE = (
    "temporary files on the cluster were not removed; see the script log")


def import_failure_message(wf_id) -> str:
    """Return the Message output for a failed import.

    The exception text and traceback stay in the script log; the user gets a
    fixed sentence and the workflow ID, when known.

    Args:
        wf_id: The workflow ID, when it was resolved.

    Returns:
        str: ``FAILED:`` and the fixed sentence, then the workflow ID.
    """
    text = f"FAILED: {IMPORT_FAILED_MESSAGE}"
    return f"{text} Workflow ID: {wf_id}." if wf_id else text


def runScript() -> None:
    """Main entry point of the script: build the UI and import the results.

    Reads the script parameters from the OMERO client, retrieves the selected
    completed job from Slurm and attaches its results to OMERO. The outcome is
    reported through the ``Message`` output.
    """
    with SlurmClient.from_config() as slurmClient:

        _oldjobs = slurmClient.list_completed_jobs()
        _projects = getUserProjects()
        _plates = getUserPlates()
        _datasets = getUserDatasets()

        client = scripts.client(
            'Slurm Get Results',
            '''Retrieve the results from your completed SLURM job.

            Attach files to provided project.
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
                         grouping="03",
                         description="Attach a bulk zip archive of all results to a project (backup/download-all). Use the individual file annotations option to access specific output files without downloading the full archive.",
                         default=True),
            scripts.List(constants.results.OUTPUT_ATTACH_PROJECT_ID,
                         optional=True, grouping="03.1",
                         description="Project to attach workflow results to",
                         values=_projects),
            scripts.Bool(constants.results.OUTPUT_ATTACH_DATASET,
                         optional=False,
                         grouping="04",
                         description="Attach a bulk zip archive of all results to a dataset (used when dataset has no parent project). Use the individual file annotations option to access specific output files without downloading the full archive.",
                         default=False),
            scripts.List(constants.results.OUTPUT_ATTACH_DATASET_ID,
                         optional=True, grouping="04.1",
                         description="Dataset to attach workflow results to",
                         values=getUserDatasets()),
            scripts.Bool(constants.results.OUTPUT_ATTACH_PLATE,
                         optional=False,
                         grouping="05",
                         description="Attach a bulk zip archive of all results to a plate. Use the individual file annotations option to access specific output files without downloading the full archive.",
                         default=False),
            scripts.List(constants.results.OUTPUT_ATTACH_PLATE_ID,
                         optional=True, grouping="05.1",
                         description="Plate to attach workflow results to",
                         values=_plates),
            scripts.Bool(constants.results.OUTPUT_ATTACH_OG_IMAGES,
                         optional=False,
                         grouping="06",
                         description="Attach all results to original images as attachments",
                         default=True),
            scripts.Bool(constants.results.OUTPUT_ATTACH_NEW_DATASET,
                         optional=False,
                         grouping="06",
                         description="Import all result as a new dataset",
                         default=False),
            scripts.String(constants.results.OUTPUT_ATTACH_NEW_DATASET_NAME,
                           optional=True,
                           grouping="06.1",
                           description="Name for the new dataset w/ results",
                           default="My_Results"),
            scripts.Bool(constants.results.OUTPUT_ATTACH_NEW_DATASET_DUPLICATE,
                         optional=True,
                         grouping="06.2",
                         description="If there is already a dataset with this name, still create new one? (True) or add to it? (False) ",
                         default=True),
            scripts.Long(constants.results.OUTPUT_ATTACH_NEW_DATASET_ID,
                         optional=True,
                         grouping="06.25",
                         description="Pinpoint an exact Dataset by OMERO ID. If provided, this ID wins over name lookup and Allow duplicate settings."),
            scripts.Bool(constants.results.OUTPUT_ATTACH_NEW_DATASET_RENAME,
                         optional=True,
                         grouping="06.3",
                         description="Rename all imported files as below. You can use variables {original_file}, {original_ext}, {file}, and {ext}. E.g. {original_file}NucleiLabels.{ext}",
                         default=False),
            scripts.String(constants.results.OUTPUT_ATTACH_NEW_DATASET_RENAME_NAME,
                           optional=True,
                           grouping="06.4",
                           description="A new name for the imported images.",
                           default="{original_file}NucleiLabels.{ext}"),
            scripts.Bool(constants.results.OUTPUT_ATTACH_TABLE,
                         optional=False,
                         grouping="07",
                         description="Add all csv files as OMERO.tables to the chosen dataset",
                         default=False),
            scripts.Bool(constants.results.OUTPUT_ATTACH_TABLE_DATASET,
                         optional=True,
                         grouping="07.1",
                         description="Attach to the dataset chosen below",
                         default=True),
            scripts.List(constants.results.OUTPUT_ATTACH_TABLE_DATASET_ID,
                         optional=True,
                         grouping="07.2",
                         description="Dataset to attach workflow results to",
                         values=_datasets),
            scripts.Bool(constants.results.OUTPUT_ATTACH_TABLE_PLATE,
                         optional=True,
                         grouping="07.3",
                         description="Attach to the plate chosen below",
                         default=False),
            scripts.List(constants.results.OUTPUT_ATTACH_TABLE_PLATE_ID,
                         optional=True,
                         grouping="07.4",
                         description="Plate to attach workflow results to",
                         values=_plates),
            scripts.Bool(constants.results.OUTPUT_ATTACH_FILE_OUTPUTS,
                         optional=True,
                         grouping="08",
                         description="Attach individual non-image output files (e.g. NumPy arrays, model weights, JSON/YAML configs) as OMERO file annotations. Bilayers workflows with 'array', 'file', or 'executable' output types benefit most from this option. Images and CSVs are handled separately.",
                         default=False),
            scripts.String(
                constants.results.OUTPUT_ATTACH_FILE_OUTPUTS_TARGET,
                optional=True,
                grouping="08",
                description="Container selection policy for non-image file outputs.",
                values=[rstring(value) for value in
                        constants.file_output_targets.USER_VALUES],
                default=constants.file_output_targets.INPUT_CONTAINER),
            scripts.Bool(constants.results.OUTPUT_ATTACH_FILE_OUTPUTS_DATASET,
                         optional=True,
                         grouping="08.1",
                         description="Attach to the dataset chosen below",
                         default=True),
            scripts.List(constants.results.OUTPUT_ATTACH_FILE_OUTPUTS_DATASET_ID,
                         optional=True,
                         grouping="08.2",
                         description="Dataset to attach non-image file outputs to",
                         values=_datasets),
            scripts.Bool(constants.results.OUTPUT_ATTACH_FILE_OUTPUTS_PLATE,
                         optional=True,
                         grouping="08.3",
                         description="Attach to the plate chosen below",
                         default=False),
            scripts.List(constants.results.OUTPUT_ATTACH_FILE_OUTPUTS_PLATE_ID,
                         optional=True,
                         grouping="08.4",
                         description="Plate to attach non-image file outputs to",
                         values=_plates),
            scripts.Bool(constants.results.OUTPUT_CREATE_ROIS,
                         optional=True,
                         grouping="08.5",
                         description="Create ROIs on original images from selected imported label images. Requires dataset image import.",
                         default=False),
            scripts.String(constants.results.ROI_LABEL_PATTERN,
                           optional=True,
                           grouping="08.6",
                           description="Optional advanced glob override for label result basenames. Leave empty for automatic best-effort selection.",
                           default=""),
            scripts.String(constants.results.ROI_SHAPE,
                           optional=True,
                           grouping="08.7",
                           description="OMERO ROI shape representation",
                           values=[rstring("Polygon"), rstring("Mask")],
                           default="Polygon"),
            scripts.Bool(constants.results.ROI_DELETE_LABEL_IMAGES,
                         optional=True,
                         grouping="08.8",
                         description="Delete converted label images from OMERO after successful ROI creation. Workflow files remain in result storage.",
                         default=False),
            scripts.String(constants.results.ROI_NAME_PREFIX,
                           optional=True,
                           grouping="08.9",
                           description="Optional provenance prefix for created ROI names. Run Workflow supplies workflow_name__workflow_uuid automatically.",
                           default=""),
            scripts.String(constants.results.ROI_COLOR,
                           optional=True,
                           grouping="08.95",
                           description="Optional #RRGGBB ROI color. The workflow runner resolves it before starting this script; if left empty, the ROI script uses its own default color.",
                           default=""),
            scripts.Bool(constants.results.ROI_CLEAR_EXISTING,
                         optional=True,
                         grouping="08.10",
                         description="Delete existing ROIs from the original images before adding new ROIs.",
                         default=False),
            scripts.String(constants.results.ROI_CLEAR_FILTER,
                           optional=True,
                           grouping="08.11",
                           description="Optional case-sensitive ROI name filter. Empty deletes all existing ROIs when clearing is enabled.",
                           default=""),
            scripts.Bool(constants.CLEANUP,
                         optional=True,
                         grouping="09",
                         description="Cleanup temporary files after completion (default: True). Turn off for debugging.",
                         default=True),


            namespaces=[omero.constants.namespaces.NSDYNAMIC],
            version=VERSION,
            authors=["Torec Luik"],
            institutions=["Amsterdam UMC"],
            contact='cellularimaging@amsterdamumc.nl',
            authorsInstitutions=[[1]]
        )

        message = ""
        wf_id = None
        try:
            scriptParams = client.getInputs(unwrap=True)
            conn = BlitzGateway(client_obj=client)

            logger.info(f"Get Results: {scriptParams}\n")
            
            # Get task_id if provided for status updates
            task_id = None
            try:
                task_id_input = unwrap(client.getInput(constants.results.TASK_ID))
                if task_id_input and task_id_input.strip():
                    task_id = uuid.UUID(task_id_input.strip())  # Convert to UUID object
                    logger.info(f"Using task ID {task_id} for status updates")
                else:
                    logger.debug("No task ID provided - status updates disabled")
            except (ValueError, TypeError, AttributeError) as e:
                logger.debug(f"No valid task ID provided - status updates disabled: {e}")

            # Job id
            slurm_job_id = unwrap(client.getInput(
                constants.results.OUTPUT_SLURM_JOB_ID)).strip()

            # Get and validate workflow ID using proper UUID parsing
            script_wf_id = None
            try:
                wf_uuid_input = unwrap(client.getInput(constants.results.WORKFLOW_UUID))
                if wf_uuid_input and wf_uuid_input.strip():
                    # Validate UUID format by parsing, but keep as string for downstream use.
                    # uuid.UUID() expects a str; passing the object itself causes AttributeError.
                    stripped = wf_uuid_input.strip()
                    uuid.UUID(stripped)  # raises ValueError if invalid format
                    script_wf_id = stripped
                    logger.info(f"Workflow UUID parameter validated: {script_wf_id}")
            except (ValueError, TypeError, AttributeError) as e:
                logger.warning(f"Invalid workflow UUID format: {e}")
                script_wf_id = None
            
            wf_id = resolve_workflow_id(script_wf_id, slurmClient, slurm_job_id)
            
            # Ask job State
            if unwrap(client.getInput(constants.results.OUTPUT_COMPLETED_JOB)):
                _, result = slurmClient.check_job_status([slurm_job_id])
                logger.debug(result.stdout)
                message += f"\n{result.stdout}"

            # Pull project from Omero
            projects = []  # note, can also be plate or dataset now
            if unwrap(client.getInput(
                    constants.results.OUTPUT_ATTACH_PROJECT)):
                project_ids = unwrap(client.getInput(constants.results.OUTPUT_ATTACH_PROJECT_ID))
                logger.debug(project_ids)
                projects = [conn.getObject(constants.results.OUTPUT_ATTACH_PROJECT_ID, p.split(":")[0])
                            for p in project_ids]
            if unwrap(client.getInput(constants.results.OUTPUT_ATTACH_DATASET)):
                dataset_ids = unwrap(client.getInput(constants.results.OUTPUT_ATTACH_DATASET_ID))
                logger.debug(dataset_ids)
                projects = [conn.getObject("Dataset", p.split(":")[0])
                            for p in dataset_ids]
            if unwrap(client.getInput(constants.results.OUTPUT_ATTACH_PLATE)):
                plate_ids = unwrap(client.getInput(constants.results.OUTPUT_ATTACH_PLATE_ID))
                logger.debug(plate_ids)
                projects = [conn.getObject(constants.results.OUTPUT_ATTACH_PLATE_ID, p.split(":")[0])
                            for p in plate_ids]

            # Job log
            if unwrap(client.getInput(constants.results.OUTPUT_COMPLETED_JOB)):
                folder = None
                log_file = None
                try:
                    # Copy file to server
                    tup = slurmClient.get_logfile_from_slurm(
                        slurm_job_id)
                    (local_tmp_storage, log_file, get_result) = tup
                    message += "\nSuccesfully copied logfile."
                    logger.info(message)
                    logger.debug(get_result.__dict__)

                    # Force-link the log to a findable container. Use the chosen
                    # attachment targets when present, else fall back to the
                    # guaranteed input container (NOT used for the bulk zip, which
                    # must only go where the user asked).
                    _log_targets = projects if projects else resolve_log_fallback_target(
                        client, conn, slurmClient, slurm_job_id, wf_id)

                    # Upload logfile to Omero as Original File
                    # The job log is a courtesy copy: failing to attach it
                    # must not stop the import of the results.
                    try:
                        message = upload_log_to_omero(
                            client, conn, message,
                            slurm_job_id, _log_targets, log_file, wf_id=wf_id)
                    except Exception:
                        logger.warning(
                            "Could not upload the job log to OMERO",
                            exc_info=True)
                        message += f"\nWarning: {LOG_NOT_UPLOADED_NOTE}."

                    # Read file for data location
                    data_location = slurmClient.extract_data_location_from_log(
                        slurm_job_id)
                    logger.debug(f"Extracted {data_location}")

                    # Normalize to absolute path - log may contain a relative path (e.g. "my-scratch/...")
                    # which would break the 7z zip command (cd changes CWD, making relative paths wrong)
                    if data_location and not data_location.startswith('/'):
                        abs_result = slurmClient.run_commands([f'realpath "{data_location}"'])
                        if abs_result.ok and abs_result.stdout.strip():
                            data_location = abs_result.stdout.strip()
                            logger.info(f"Resolved to absolute path: {data_location}")
                        else:
                            logger.warning(f"Could not resolve absolute path for '{data_location}', proceeding with relative path")

                    # zip and scp data location
                    if data_location:
                        filename = f"{slurm_job_id}_out"

                        zip_result = slurmClient.zip_data_on_slurm_server(
                            data_location, filename)
                        if not zip_result.ok:
                            logger.error(
                                f"Failed to zip data on Slurm: "
                                f"{zip_result.stderr}")
                            raise RuntimeError(
                                f"Failed to zip data on Slurm at {data_location}")
                        else:
                            message += "\nSuccesfully zipped data on Slurm."
                            logger.info(f"{message}")
                            logger.debug(f"{zip_result.stdout}")

                            copy_result = slurmClient.copy_zip_locally(
                                local_tmp_storage, f"{data_location}/{filename}")

                            message += "\nSuccesfully copied zip."
                            logger.info(f"{message}")
                            logger.debug(f"{copy_result}")

                            folder = f"{local_tmp_storage}/{filename}"
                            
                            # Extract zip first before doing anything else with contents
                            message = unzip_zip_locally(message, folder)
                            
                            # Now create metadata after extraction
                            metadata_files = create_metadata_csv(conn, slurmClient, folder, slurm_job_id, wf_id)

                            # Load input images for best-effort attachment matching
                            # (handles workflows that rename outputs, e.g. NucleiLabels -> CellsLabels)
                            _roi_target_ids = unwrap(client.getInput(
                                constants.results.ROI_TARGET_IMAGE_IDS)) or []
                            input_images = get_images_by_ids(conn, _roi_target_ids)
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
                                    # If direct task has no image IDs, walk all workflow tasks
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
                                        input_images = [
                                            img for img in conn.getObjects(
                                                "Image", ids=[int(i) for i in _image_ids])
                                            if img
                                        ]
                                        logger.info(
                                            f"Loaded {len(input_images)} input images for attachment "
                                            f"matching: {[img.getId() for img in input_images]}")
                                except Exception as _ie:
                                    logger.warning(
                                        f"Could not load input images from task for matching: {_ie}")

                            roi_pairs = []
                            provenance_targets = []
                            try:
                                message = upload_contents_to_omero(
                                    client, conn, slurmClient, message, folder, metadata_files,
                                    wf_id=wf_id, input_images=input_images,
                                    roi_pairs=roi_pairs, provenance_targets=provenance_targets)
                            finally:
                                message = attach_provenance_csv(
                                    client, conn, message, slurm_job_id,
                                    list(provenance_targets or _log_targets) + list(projects),
                                    metadata_files, wf_id)

                            if (unwrap(client.getInput(
                                constants.results.OUTPUT_ATTACH_PROJECT)) or
                                    unwrap(client.getInput(
                                        constants.results.OUTPUT_ATTACH_DATASET)) or
                                    unwrap(client.getInput(
                                        constants.results.OUTPUT_ATTACH_PLATE))):
                                message = upload_zip_to_omero(
                                    client, conn, message,
                                    slurm_job_id, projects, folder, wf_id=wf_id)

                            if unwrap(client.getInput(constants.results.OUTPUT_CREATE_ROIS)):
                                try:
                                    if slurmClient.track_workflows and task_id:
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
                                            constants.results.ROI_LABEL_PATTERN))
                                        or "",
                                        delete_label_images=(unwrap(
                                            client.getInput(constants.results.ROI_DELETE_LABEL_IMAGES))
                                            or False),
                                        roi_name_prefix=(unwrap(
                                            client.getInput(constants.results.ROI_NAME_PREFIX))
                                            or ""),
                                        roi_color=(unwrap(client.getInput(
                                            constants.results.ROI_COLOR))
                                            or ""),
                                        clear_existing_rois=(unwrap(
                                            client.getInput(constants.results.ROI_CLEAR_EXISTING))
                                            or False),
                                        clear_roi_filter=(unwrap(
                                            client.getInput(constants.results.ROI_CLEAR_FILTER))
                                            or ""),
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

                            # NON-IMAGE FILE OUTPUT ANNOTATIONS (bilayers array/file/executable outputs)
                            if unwrap(client.getInput(constants.results.OUTPUT_ATTACH_FILE_OUTPUTS)):
                                file_output_targets = []
                                if unwrap(client.getInput(constants.results.OUTPUT_ATTACH_FILE_OUTPUTS_DATASET)):
                                    dataset_ids = unwrap(client.getInput(constants.results.OUTPUT_ATTACH_FILE_OUTPUTS_DATASET_ID))
                                    if dataset_ids:
                                        file_output_targets += [conn.getObject("Dataset", d.split(":")[0]) for d in dataset_ids]
                                if unwrap(client.getInput(constants.results.OUTPUT_ATTACH_FILE_OUTPUTS_PLATE)):
                                    plate_ids = unwrap(client.getInput(constants.results.OUTPUT_ATTACH_FILE_OUTPUTS_PLATE_ID))
                                    if plate_ids:
                                        file_output_targets += [conn.getObject("Plate", p.split(":")[0]) for p in plate_ids]
                                file_output_targets = [t for t in file_output_targets if t is not None]
                                file_output_target_mode = unwrap(client.getInput(
                                    constants.results.OUTPUT_ATTACH_FILE_OUTPUTS_TARGET))
                                result_destination_target = (
                                    resolve_classic_result_destination(
                                        client, conn))
                                file_output_targets = resolve_non_image_output_targets(
                                    file_output_target_mode,
                                    file_output_targets,
                                    result_destination_target,
                                )
                                file_outputs_message = process_non_image_file_outputs(
                                    conn, folder, file_output_targets, slurm_job_id,
                                    metadata_files=metadata_files, wf_id=wf_id)
                                message += file_outputs_message

                            # Only cleanup if Cleanup? is True
                            if unwrap(client.getInput(constants.CLEANUP)):
                                # The import is complete: a cleanup failure is a
                                # note, not a failed import.
                                try:
                                    clean_result = slurmClient.cleanup_tmp_files(
                                        slurm_job_id,
                                        filename,
                                        data_location)
                                    message += "\nSuccesfully cleaned up tmp files on SLURM"
                                    logger.info(message)
                                    logger.debug(clean_result)
                                except Exception:
                                    logger.warning(
                                        "Could not clean up temporary files "
                                        f"on Slurm at {data_location}",
                                        exc_info=True)
                                    message += f"\nWarning: {CLEANUP_FAILED_NOTE}."
                            else:
                                message += f"\nCleanup disabled: Data preserved on SLURM at {data_location}"
                                logger.info(f"Cleanup disabled: Preserved SLURM data at {data_location}")
                    else:
                        raise RuntimeError(
                            f"No data location found in the log of job "
                            f"{slurm_job_id}")
                finally:
                    if folder and log_file:
                        # Only cleanup locally if Cleanup? is True
                        if unwrap(client.getInput(constants.CLEANUP)):
                            message = cleanup_tmp_files_locally(message, folder, log_file)
                            logger.info("Local cleanup completed")
                        else:
                            message += f"\nCleanup disabled: Local files preserved at {folder}"
                            logger.info(f"Cleanup disabled: Preserved local files at {folder}")

            client.setOutput(constants.results.MESSAGE_OUTPUT,
                             rstring(str(message)))
        except Exception as e:
            logger.error(
                f"Script execution failed: {e!r}\nProgress so far:{message}",
                exc_info=True)

            # Set failure output and re-raise to show red X in OMERO. The
            # user gets a fixed sentence; the details stay in the log.
            try:
                client.setOutput(constants.results.MESSAGE_OUTPUT,
                                 rstring(import_failure_message(wf_id)))
            except Exception:
                pass

            # Critical errors should cause script failure
            raise e
        finally:
            client.closeSession()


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
