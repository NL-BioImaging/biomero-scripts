#!/usr/bin/env python
# -*- coding: utf-8 -*-
#
# Copyright 2026 Torec Luik, Amsterdam UMC
# Licensed under the GNU General Public License version 2; see LICENSE.
#
"""Report and prune canonical OME-Zarr copies that BIOMERO keeps.

Shallow results reference the pixels of a canonical copy of their input.
A canonical that results still use is result storage; one that nothing uses
any more is a cache that the next workflow can rebuild. This admin script
reports every canonical with its state, in the manner of ``docker system
df``, and prunes the unused and orphaned copies that BIOMERO promoted, in the
manner of ``docker image prune``.

States:

- in use: an unfinished workflow recorded it as input;
- referenced: shallow results use it and its source object exists;
- stranded: shallow results use it but its source object was deleted, so it
  holds the only copy of their pixels;
- unused: nothing uses it and its source object exists;
- orphaned: nothing uses it and its source object was deleted;
- missing: OMERO still records it but its store is gone.

Only promoted stores (a full copy in a ``.processed`` folder, with an
internal marker) that are unused or orphaned can be pruned. A Zarr indexed in
place is user data and is never removed.
"""

from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
import json
import logging
import os
from pathlib import Path, PurePosixPath
import re
from typing import Any, Callable, Dict, Iterable, List, Optional, Set, Tuple
from uuid import uuid4

import omero
from biomero import SlurmClient, constants
from biomero.database import EngineManager, WorkflowProgressView
from omero import scripts
from omero.gateway import BlitzGateway
from omero.rtypes import rstring, unwrap

from biomero_schema.zarr import (
    CANONICAL_PLATE_IMAGE_NAMESPACE,
    CANONICAL_PLATE_LABEL_NAMESPACE,
    CANONICAL_PLATE_SOURCE_NAMESPACE,
    CANONICAL_SOURCE_NAMESPACE,
    SHALLOW_COLLECTION_MANIFEST,
    SHALLOW_COLLECTION_NAMESPACE,
    ShallowPlateReference,
    ShallowZarrReference,
)
from biomero_importer.utils.canonical_store import (
    EVICTION_PREFIX,
    PROCESSED_DATA_FOLDER,
    CanonicalCreationLocked,
    CanonicalCreationLockUnavailable,
    CanonicalStore,
    CanonicalStoreDeletionFailed,
    CanonicalStoreMoveBackFailed,
    InvalidCanonicalStore,
    StoreSize,
    annotation_links,
    managed_locators,
    measure_store,
)
from biomero_shallower.result_zarr import load_managed_storage_roots


logger = logging.getLogger(__name__)
VERSION = "2.9.0"

ACTION = "Action"
ACTION_REPORT = "Report"
ACTION_PRUNE = "Prune"
DRY_RUN = "Dry Run"
GROUP_ID = "Group ID (optional)"
NOT_USED_FOR_DAYS = "Not Used For Days (optional)"
MINIMUM_SIZE_MB = "Minimum Size MB (optional)"
REPORT_DIRECTORY = "Report Directory (optional)"

DEFAULT_REPORT_DIRECTORY = "/data/biomero-canonical-storage"
CANONICAL_STORE_NAME = re.compile(r"(Image|Plate)-([1-9][0-9]*)\.ome\.zarr")
GROUP_STORAGE_ROOT = re.compile(r"group-([0-9]+)-data")
BYTES_PER_MB = 1_000_000

STATE_IN_USE = "in use"
STATE_REFERENCED = "referenced"
STATE_STRANDED = "stranded"
STATE_UNUSED = "unused"
STATE_ORPHANED = "orphaned"
STATE_MISSING = "missing"
STATES = (STATE_IN_USE, STATE_REFERENCED, STATE_STRANDED, STATE_UNUSED,
          STATE_ORPHANED, STATE_MISSING)
PRUNABLE_STATES = (STATE_UNUSED, STATE_ORPHANED)
OUTCOME_REMOVED = "removed"
OUTCOME_FAILED = "failed"
KIND_PROMOTED = "promoted"
KIND_INDEXED = "indexed in place"
KIND_MISSING = "missing"
CANONICAL_NAMESPACES = {
    "Image": (CANONICAL_SOURCE_NAMESPACE,),
    "Plate": (CANONICAL_PLATE_SOURCE_NAMESPACE,
              CANONICAL_PLATE_IMAGE_NAMESPACE,
              CANONICAL_PLATE_LABEL_NAMESPACE),
}

Locator = Tuple[str, str]
ObjectKey = Tuple[str, int]


@dataclass
class CanonicalRecord:
    """One OMERO MapAnnotation that registers a canonical store."""

    annotation_id: int
    group_id: int
    object_key: ObjectKey
    namespace: str
    locator: Optional[Locator]


@dataclass
class StorageScan:
    """What one walk of the managed storage roots found."""

    promoted_paths: Dict[Locator, Path] = field(default_factory=dict)
    result_references: Dict[Locator, Set[str]] = field(default_factory=dict)
    schema_1_stores: List[str] = field(default_factory=list)
    leftovers: List[str] = field(default_factory=list)
    unreadable: List[str] = field(default_factory=list)


@dataclass
class ReferenceIndex:
    """Shallow results that use canonicals, by canonical locator and source object."""

    by_locator: Dict[Locator, Set[str]] = field(default_factory=dict)
    by_object: Dict[ObjectKey, Set[str]] = field(default_factory=dict)
    schema_1_references: List[int] = field(default_factory=list)
    unreadable: List[str] = field(default_factory=list)


@dataclass
class WorkflowUse:
    """Canonical inputs recorded by workflows in the event store."""

    in_use_by_locator: Dict[Locator, Set[str]] = field(default_factory=dict)
    in_use_by_object: Dict[ObjectKey, Set[str]] = field(default_factory=dict)
    blocked_groups: Dict[int, Set[str]] = field(default_factory=dict)
    last_used_by_locator: Dict[Locator, datetime] = field(default_factory=dict)
    complete: bool = True
    problem: str = ""


@dataclass
class CanonicalEntry:
    """One canonical store with what uses it."""

    locator: Locator
    path: Optional[Path]
    kind: str
    object_key: Optional[ObjectKey]
    source: Any = None
    group_id: Optional[int] = None
    size: Optional[StoreSize] = None
    records: List[CanonicalRecord] = field(default_factory=list)
    source_exists: Optional[bool] = None
    results: Set[str] = field(default_factory=set)
    in_use_by: Set[str] = field(default_factory=set)
    last_used: Optional[datetime] = None
    state: str = ""
    removable: bool = False
    reason: str = ""
    outcome: str = ""


def _normalize_locator(storage_root: Any, relative_path: Any) -> Locator:
    """Return a locator with a POSIX relative path, for comparisons."""
    return str(storage_root), PurePosixPath(str(relative_path).replace("\\", "/")).as_posix()


def _locators_in(value: Any) -> Set[Locator]:
    """Collect every managed storage locator in a contract tree, normalized."""
    return {_normalize_locator(*locator) for locator in managed_locators(value)}


def _source_objects_in(value: Any) -> Set[ObjectKey]:
    """Collect every source object a contract tree names.

    A Plate source carries no object type, so a missing type means Plate. A
    key too many only keeps a canonical, which is the safe side.
    """
    objects = set()
    if isinstance(value, dict):
        if "sourceObjectId" in value:
            objects.add((str(value.get("sourceObjectType", "Plate")), int(value["sourceObjectId"])))
        for item in value.values():
            objects.update(_source_objects_in(item))
    elif isinstance(value, (list, tuple)):
        for item in value:
            objects.update(_source_objects_in(item))
    return objects


def _group_of_storage_root(storage_id: str) -> Optional[int]:
    """Return the OMERO group of a ``group-<id>-data`` storage root."""
    match = GROUP_STORAGE_ROOT.fullmatch(storage_id)
    return int(match.group(1)) if match else None


def format_bytes(size: int) -> str:
    """Format a byte count with a decimal unit, as ``docker system df`` does."""
    value = float(size)
    for unit in ("B", "kB", "MB", "GB", "TB"):
        if value < 1000 or unit == "TB":
            return f"{value:.0f} {unit}" if unit == "B" else f"{value:.1f} {unit}"
        value /= 1000
    return f"{size} B"


def _annotation_values(annotation: Any) -> Dict[str, str]:
    """Return the key-value pairs of a MapAnnotation as strings."""
    return {str(key): str(value) for key, value in annotation.getValue()}


def scan_storage_roots(storage_roots: Dict[str, Path]) -> StorageScan:
    """Walk the managed storage roots for promoted canonicals and shallow results.

    Promoted canonicals are found on disk, not through OMERO, because the
    record of an orphaned canonical was deleted together with its source
    object. Shallow result manifests anywhere on the roots (results normally
    live in the results folder of a group) count as references even when
    their OMERO object was deleted, like a stopped container that still pins
    its image. The walk never descends into a Zarr and never follows symbolic
    links. Each folder is walked once, under the most specific root that
    contains it, as BIOMERO names locations: the import mount, for example,
    is a root and the parent of every group root.

    Args:
        storage_roots (Dict[str, Path]): Managed storage roots by storage ID.

    Returns:
        StorageScan: Promoted stores, result references and problems found.
    """
    scan = StorageScan()
    roots = _distinct_roots(storage_roots)
    for root, storage_id in sorted(roots.items(), key=lambda item: item[1]):
        if not root.is_dir():
            logger.warning(f"Managed storage root {storage_id} is not available at {root}; skipping it")
            continue
        logger.debug(f"Scanning managed storage root {storage_id} at {root}")
        directories = 0
        for directory, subdirectories, file_names in os.walk(root, followlinks=False):
            directories += 1
            current = Path(directory)
            if SHALLOW_COLLECTION_MANIFEST in file_names:
                _read_result_manifest(current, scan)
                subdirectories[:] = []
                continue
            subdirectories[:] = [
                name for name in subdirectories
                if current / name not in roots and _keep_walking(storage_id, root, current, name, scan)
            ]
        logger.debug(f"Scanned {directories} folders in {storage_id}")
    return scan


def _distinct_roots(storage_roots: Dict[str, Path]) -> Dict[Path, str]:
    """Return one storage ID per resolved root folder.

    When two IDs name the same folder, the group root wins, as when BIOMERO
    locates a Zarr (``locate_managed_zarr`` in ``_SLURM_Image_Transfer.py``).
    """
    roots: Dict[Path, str] = {}
    for storage_id, root in sorted(storage_roots.items(), key=lambda item: (item[0].startswith("group-"), item[0])):
        roots[Path(root).resolve()] = storage_id
    return roots


def _keep_walking(storage_id: str, root: Path, parent: Path, name: str, scan: StorageScan) -> bool:
    """Record a Zarr found during the walk; return whether to descend."""
    child = parent / name
    if child.is_symlink():
        logger.debug(f"Not following symbolic link {child}")
        return False
    if ".zarr" not in name:
        return True
    if name.startswith(EVICTION_PREFIX):
        logger.warning(f"Found {child}, left by an interrupted or failed prune; rename it back only if the "
                       f"prune report says the store was left complete, otherwise delete it")
        scan.leftovers.append(str(child))
    elif parent.name == PROCESSED_DATA_FOLDER and CANONICAL_STORE_NAME.fullmatch(name):
        scan.promoted_paths[_normalize_locator(storage_id, child.relative_to(root).as_posix())] = child
    elif (child / SHALLOW_COLLECTION_MANIFEST).is_file():
        _read_result_manifest(child, scan)
    return False


def _read_result_manifest(result_store: Path, scan: StorageScan) -> None:
    """Record the canonicals a shallow result manifest binds."""
    manifest_path = result_store / SHALLOW_COLLECTION_MANIFEST
    try:
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        logger.warning(f"Cannot read shallow manifest {manifest_path}: {exc}")
        scan.unreadable.append(str(manifest_path))
        return
    if manifest.get("schema") == 1:
        logger.warning(f"Shallow result {result_store} still uses manifest schema 1")
        scan.schema_1_stores.append(str(result_store))
    for locator in _locators_in(manifest):
        scan.result_references.setdefault(locator, set()).add(str(result_store))


def discover_canonical_records(conn: BlitzGateway) -> List[CanonicalRecord]:
    """Load every OMERO canonical registration, in all groups.

    Args:
        conn (BlitzGateway): Connection of an OMERO administrator.

    Returns:
        List[CanonicalRecord]: One record per registration annotation.
    """
    records = []
    for object_type, namespaces in CANONICAL_NAMESPACES.items():
        for namespace in namespaces:
            for link in annotation_links(conn, object_type, namespace):
                parent = link.getParent()
                values = _annotation_values(link.getAnnotation())
                locator = None
                if values.get("storageRoot") and values.get("relativePath"):
                    locator = _normalize_locator(values["storageRoot"], values["relativePath"])
                records.append(CanonicalRecord(
                    annotation_id=link.getAnnotation().getId(),
                    group_id=parent.getDetails().group.id.val,
                    object_key=(object_type, parent.getId()),
                    namespace=namespace,
                    locator=locator,
                ))
    logger.debug(f"Found {len(records)} canonical registration annotations in OMERO")
    return records


def discover_result_references(conn: BlitzGateway, storage_roots: Dict[str, Path]) -> ReferenceIndex:
    """Index the canonicals that OMERO shallow results use.

    An Image reference names its canonical source. A Plate reference names
    its source Plate, and its manifest names the canonical store; when the
    manifest cannot be read, the source Plate keeps every canonical of its
    own. A reference that cannot be decoded at all is listed as unreadable,
    which refuses prune.

    Args:
        conn (BlitzGateway): Connection of an OMERO administrator.
        storage_roots (Dict[str, Path]): Managed storage roots by storage ID.

    Returns:
        ReferenceIndex: Results by canonical locator and by source object.
    """
    index = ReferenceIndex()
    for object_type in ("Image", "Plate"):
        for link in annotation_links(conn, object_type, SHALLOW_COLLECTION_NAMESPACE):
            result = f"{object_type} {link.getParent().getId()}"
            values = _annotation_values(link.getAnnotation())
            if values.get("schema") == "1":
                index.schema_1_references.append(link.getAnnotation().getId())
                continue
            try:
                if object_type == "Image":
                    _index_image_reference(result, ShallowZarrReference.from_annotation_values(values), index)
                else:
                    _index_plate_reference(
                        result, ShallowPlateReference.from_annotation_values(values), storage_roots, index)
            except (KeyError, ValueError) as exc:
                logger.warning(f"Cannot decode the shallow reference of {result}: {exc}")
                index.unreadable.append(result)
    logger.debug(f"Indexed OMERO shallow references to {len(index.by_locator)} canonical locations")
    return index


def _index_image_reference(result: str, reference: Any, index: ReferenceIndex) -> None:
    """Add one Image shallow reference, which names its canonical source."""
    source = reference.source
    locator = _normalize_locator(source.storage_root, source.relative_path)
    index.by_locator.setdefault(locator, set()).add(result)
    index.by_object.setdefault((source.source_object_type, source.source_object_id), set()).add(result)


def _index_plate_reference(result: str, reference: Any, storage_roots: Dict[str, Path],
                           index: ReferenceIndex) -> None:
    """Add one Plate shallow reference: its source Plate and its manifest's canonicals."""
    index.by_object.setdefault(("Plate", reference.source_object_id), set()).add(result)
    root = storage_roots.get(reference.storage_root)
    if root is None:
        logger.debug(f"{result} names unknown storage root {reference.storage_root}")
        return
    manifest_path = Path(root) / reference.relative_path / SHALLOW_COLLECTION_MANIFEST
    try:
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        logger.debug(f"Cannot read the manifest of {result} at {manifest_path}: {exc}; "
                     f"its source Plate keeps its canonical")
        return
    for locator in _locators_in(manifest):
        index.by_locator.setdefault(locator, set()).add(result)


def read_workflow_use(tracker: Any, *, unfinished_only: bool = False) -> WorkflowUse:
    """Read which canonicals workflows recorded as input.

    Unfinished workflows mark their canonicals as in use. An unfinished
    workflow that has not recorded its inputs yet (still exporting, or not
    using shallow storage) blocks every canonical of its group, because its
    inputs are unknown. Finished workflows give the last use.

    Args:
        tracker (Any): BIOMERO workflow tracker, or None when unavailable.
        unfinished_only (bool): Read only unfinished workflows (the final
            check before a removal).

    Returns:
        WorkflowUse: Canonicals in use, blocked groups and last uses.
    """
    use = WorkflowUse()
    if tracker is None:
        use.complete = False
        use.problem = "workflow tracking is not available, so running workflows cannot be checked"
        logger.warning(f"Canonical prune unavailable: {use.problem}")
        return use
    with EngineManager.get_session() as session:
        query = session.query(WorkflowProgressView.workflow_id, WorkflowProgressView.status,
                              WorkflowProgressView.group, WorkflowProgressView.start_time)
        workflows = query.all()
    logger.debug(f"Reading recorded canonical inputs of {len(workflows)} workflows")
    for workflow in workflows:
        unfinished = workflow.status not in constants.workflow_status.FINAL
        if unfinished_only and not unfinished:
            continue
        _add_workflow_use(tracker, workflow, unfinished, use)
    logger.debug(f"Read recorded canonical inputs: {len(use.in_use_by_locator)} canonicals in use, "
                 f"{len(use.blocked_groups)} groups blocked")
    return use


def _add_workflow_use(tracker: Any, workflow: Any, unfinished: bool, use: WorkflowUse) -> None:
    """Add the recorded canonical inputs of one workflow."""
    workflow_id = str(workflow.workflow_id)
    try:
        inputs = tracker.get_canonical_inputs(workflow.workflow_id)["inputs"]
    except Exception as exc:
        if unfinished:
            use.complete = False
            use.problem = f"the inputs of unfinished workflow {workflow_id} cannot be read ({exc})"
            logger.warning(f"Canonical prune unavailable: {use.problem}")
        else:
            logger.debug(f"Cannot read the inputs of finished workflow {workflow_id}: {exc}")
        return
    if unfinished and not inputs:
        group = int(workflow.group) if workflow.group is not None else None
        logger.debug(f"Unfinished workflow {workflow_id} has no recorded canonical inputs; "
                     f"keeping every canonical of group {group}")
        use.blocked_groups.setdefault(group, set()).add(workflow_id)
        return
    started = _as_utc(workflow.start_time)
    for locator in _locators_in(inputs):
        if unfinished:
            use.in_use_by_locator.setdefault(locator, set()).add(workflow_id)
        previous_use = use.last_used_by_locator.get(locator)
        if started is not None and (previous_use is None or started > previous_use):
            use.last_used_by_locator[locator] = started
    if unfinished:
        for object_key in _source_objects_in(inputs):
            use.in_use_by_object.setdefault(object_key, set()).add(workflow_id)


def _as_utc(moment: Optional[datetime]) -> Optional[datetime]:
    """Return a time as UTC; the event store writes naive UTC times."""
    if moment is None:
        return None
    return moment.replace(tzinfo=timezone.utc) if moment.tzinfo is None else moment.astimezone(timezone.utc)


def collect_entries(scan: StorageScan, records: List[CanonicalRecord],
                    storage_roots: Dict[str, Path]) -> Dict[Locator, CanonicalEntry]:
    """Combine promoted stores on disk and OMERO records into one entry per store.

    Args:
        scan (StorageScan): Result of the storage walk.
        records (List[CanonicalRecord]): OMERO canonical registrations.
        storage_roots (Dict[str, Path]): Managed storage roots by storage ID.

    Returns:
        Dict[Locator, CanonicalEntry]: Entries by store locator.
    """
    entries = {}
    for locator, path in scan.promoted_paths.items():
        try:
            source = CanonicalStore(storage_roots[locator[0]]).promoted_source(locator[1])
        except (InvalidCanonicalStore, ValueError) as exc:
            logger.debug(f"{path} is not a promoted canonical store: {exc}")
            continue
        object_type = "Plate" if "images" in source.to_dict() else source.source_object_type
        entries[locator] = CanonicalEntry(
            locator=locator, path=path, kind=KIND_PROMOTED,
            object_key=(object_type, source.source_object_id), source=source)
    for record in records:
        if record.locator is None:
            continue
        entry = entries.get(record.locator)
        if entry is None:
            entry = entries[record.locator] = _entry_for_record(record, storage_roots)
        entry.records.append(record)
    return entries


def _entry_for_record(record: CanonicalRecord, storage_roots: Dict[str, Path]) -> CanonicalEntry:
    """Create the entry of a store that only an OMERO record names."""
    storage_id, relative_path = record.locator
    root = storage_roots.get(storage_id)
    path = None
    kind = KIND_MISSING
    if root is not None:
        root = Path(root).resolve()
        candidate = (root / relative_path).resolve()
        if candidate.is_relative_to(root):
            path = candidate
            kind = KIND_INDEXED if candidate.is_dir() else KIND_MISSING
    if root is None:
        logger.warning(f"Canonical record {record.annotation_id} names unknown storage root {storage_id}")
    return CanonicalEntry(locator=record.locator, path=path, kind=kind, object_key=record.object_key)


def find_existing_objects(conn: BlitzGateway, object_keys: Iterable[ObjectKey]) -> Set[ObjectKey]:
    """Return which of the given OMERO objects still exist, in any group."""
    existing = set()
    ids_by_type: Dict[str, Set[int]] = {}
    for object_type, object_id in object_keys:
        ids_by_type.setdefault(object_type, set()).add(object_id)
    for object_type, ids in ids_by_type.items():
        for obj in conn.getObjects(object_type, sorted(ids)):
            existing.add((object_type, obj.getId()))
    return existing


def classify_entries(entries: Dict[Locator, CanonicalEntry], scan: StorageScan,
                     references: ReferenceIndex, use: WorkflowUse, existing: Set[ObjectKey]) -> None:
    """Give every entry its state, results, last use, group and size.

    Args:
        entries (Dict[Locator, CanonicalEntry]): Entries to classify in place.
        scan (StorageScan): Result of the storage walk.
        references (ReferenceIndex): OMERO shallow references.
        use (WorkflowUse): Recorded workflow inputs.
        existing (Set[ObjectKey]): Source objects that still exist.
    """
    promoted = sum(1 for entry in entries.values() if entry.kind == KIND_PROMOTED)
    logger.info(f"Measuring {promoted} promoted canonical stores")
    measured = StoreSize(files=0, bytes=0)
    for entry in entries.values():
        entry.source_exists = entry.object_key in existing if entry.object_key else None
        entry.group_id = _group_of_storage_root(entry.locator[0])
        entry.results = (
            scan.result_references.get(entry.locator, set())
            | references.by_locator.get(entry.locator, set())
            | references.by_object.get(entry.object_key, set())
            | {f"canonical record on {record.object_key[0]} {record.object_key[1]}"
               for record in entry.records if record.object_key != entry.object_key}
        )
        entry.in_use_by = (
            use.in_use_by_locator.get(entry.locator, set())
            | use.in_use_by_object.get(entry.object_key, set())
            | use.blocked_groups.get(entry.group_id, set())
        )
        if entry.kind == KIND_PROMOTED:
            entry.size = measure_store(entry.path)
            measured = StoreSize(measured.files + entry.size.files, measured.bytes + entry.size.bytes)
            entry.last_used = use.last_used_by_locator.get(entry.locator) or datetime.fromtimestamp(
                entry.path.stat().st_mtime, timezone.utc)
        entry.state = _state_of(entry)
    logger.info(f"Measured {promoted} promoted canonical stores: {measured.files} files, {format_bytes(measured.bytes)}")


def _state_of(entry: CanonicalEntry) -> str:
    """Return the state of one entry."""
    if entry.kind == KIND_MISSING:
        return STATE_MISSING
    if entry.in_use_by:
        return STATE_IN_USE
    if entry.results:
        return STATE_STRANDED if entry.source_exists is False else STATE_REFERENCED
    return STATE_ORPHANED if entry.source_exists is False else STATE_UNUSED


def prune_refusals(scan: StorageScan, references: ReferenceIndex, use: WorkflowUse) -> List[str]:
    """List why no canonical may be pruned now; empty when pruning is safe."""
    refusals = []
    if scan.schema_1_stores or references.schema_1_references:
        refusals.append(
            f"{len(scan.schema_1_stores)} shallow result stores and {len(references.schema_1_references)} "
            f"OMERO references still use schema 1, so references cannot be counted reliably; run "
            f"BIOMERO Migrate Shallow Storage first")
    if not use.complete:
        refusals.append(use.problem)
    unreadable = scan.unreadable + references.unreadable
    if unreadable:
        refusals.append(f"{len(unreadable)} shallow references cannot be read, so their canonicals are unknown "
                        f"(listed in the report)")
    return refusals


def select_removals(entries: Dict[Locator, CanonicalEntry], refusals: List[str], *,
                    group_id: Optional[int] = None, not_used_for_days: Optional[int] = None,
                    minimum_size_mb: Optional[int] = None, now: Optional[datetime] = None) -> None:
    """Mark which entries prune removes, with the reason for each decision.

    Args:
        entries (Dict[Locator, CanonicalEntry]): Classified entries.
        refusals (List[str]): Reasons that refuse every removal.
        group_id (Optional[int]): Only canonicals in this OMERO group.
        not_used_for_days (Optional[int]): Only canonicals last used at least
            this many days ago.
        minimum_size_mb (Optional[int]): Only canonicals of at least this
            size, in megabytes.
        now (Optional[datetime]): Current time, for the age filter.
    """
    now = now or datetime.now(timezone.utc)
    for entry in entries.values():
        entry.removable, entry.reason = _removal_decision(
            entry, refusals, group_id, not_used_for_days, minimum_size_mb, now)
        logger.debug(f"{entry.locator[0]}:{entry.locator[1]} is {entry.state}; "
                     f"{'remove' if entry.removable else 'keep'}: {entry.reason}")


def _removal_decision(entry: CanonicalEntry, refusals: List[str], group_id: Optional[int],
                      not_used_for_days: Optional[int], minimum_size_mb: Optional[int],
                      now: datetime) -> Tuple[bool, str]:
    """Return whether prune removes one entry, and why."""
    if entry.kind != KIND_PROMOTED:
        return False, f"{entry.kind} store; only stores BIOMERO promoted are pruned"
    if entry.state not in PRUNABLE_STATES:
        return False, entry.state
    if refusals:
        return False, "prune refused: " + "; ".join(refusals)
    if group_id is not None and entry.group_id != group_id:
        return False, f"not in group {group_id}"
    if not_used_for_days is not None and entry.last_used > now - timedelta(days=not_used_for_days):
        return False, f"used less than {not_used_for_days} days ago"
    if minimum_size_mb is not None and entry.size.bytes < minimum_size_mb * BYTES_PER_MB:
        return False, f"smaller than {minimum_size_mb} MB"
    if not (os.access(entry.path, os.W_OK | os.X_OK) and os.access(entry.path.parent, os.W_OK | os.X_OK)):
        return False, "cannot remove: this worker has no write permission on the store or its folder"
    return True, f"{entry.state} promoted store"


def prune_entries(conn: BlitzGateway, entries: Dict[Locator, CanonicalEntry],
                  storage_roots: Dict[str, Path], still_in_use: Callable[[CanonicalEntry], bool]) -> None:
    """Remove the selected stores together with their OMERO records.

    Each removal takes the store's creation lock, moves the store out of
    place, checks the running workflows again, deletes the source's OMERO
    record of this store and then the store (``CanonicalStore.evict``).
    Without a file lock nothing is removed on that storage root.

    Args:
        conn (BlitzGateway): Connection of an OMERO administrator.
        entries (Dict[Locator, CanonicalEntry]): Entries marked removable.
        storage_roots (Dict[str, Path]): Managed storage roots by storage ID.
        still_in_use (Callable[[CanonicalEntry], bool]): Final check.
    """
    roots_without_lock = set()
    for entry in entries.values():
        if not entry.removable:
            continue
        if entry.locator[0] in roots_without_lock:
            entry.outcome = "kept: no file lock on this storage root"
            continue
        entry.outcome = _prune_entry(conn, entry, storage_roots, still_in_use)
        if entry.outcome.startswith("kept: no file lock"):
            roots_without_lock.add(entry.locator[0])


def _prune_entry(conn: BlitzGateway, entry: CanonicalEntry, storage_roots: Dict[str, Path],
                 still_in_use: Callable[[CanonicalEntry], bool]) -> str:
    """Remove one store; return the outcome for the report."""
    store = CanonicalStore(storage_roots[entry.locator[0]])
    try:
        result = store.evict(
            entry.source,
            is_referenced=lambda: still_in_use(entry),
            before_delete=lambda: _delete_records(conn, entry),
        )
    except CanonicalCreationLocked:
        logger.info(f"Keeping {entry.path}: another process holds its lock")
        return "kept: locked by a running promotion"
    except CanonicalCreationLockUnavailable as exc:
        logger.warning(f"Keeping {entry.path} and the rest of {entry.locator[0]}: {exc}")
        return "kept: no file lock on this storage root"
    except InvalidCanonicalStore as exc:
        logger.warning(f"Keeping {entry.path}: it changed since the report: {exc}")
        return "kept: changed since the report"
    except OSError as exc:
        logger.warning(f"Keeping {entry.path}: it cannot be moved ({exc})")
        return f"kept: cannot be moved ({exc.strerror or exc})"
    except CanonicalStoreDeletionFailed as exc:
        logger.error(f"Removed the OMERO records of {entry.path}, but deleting the store stopped partway: {exc}")
        return f"{OUTCOME_FAILED}: records removed, store partly deleted at {exc.leftover}; delete it by hand"
    except CanonicalStoreMoveBackFailed as exc:
        logger.error(f"Could not move {entry.path} back: {exc}")
        return f"{OUTCOME_FAILED}: store left complete at {exc.leftover}; rename it back to {entry.path.name}"
    except Exception as exc:
        # evict moved the store back; an OMERO error while deleting the
        # records must not stop the other removals or the final report.
        logger.exception(f"Keeping {entry.path}: removal failed")
        return f"kept: removal failed ({exc})"
    if not result.removed:
        return "kept: a workflow started using it"
    return OUTCOME_REMOVED


def _delete_records(conn: BlitzGateway, entry: CanonicalEntry) -> None:
    """Delete the source object's OMERO records of the store being removed.

    Without them the source looks never promoted, so every release promotes
    it again on the next run. Records of other objects never reach here: they
    count as a use and keep the store.
    """
    own_records = [record for record in entry.records if record.object_key == entry.object_key]
    for group_id in sorted({record.group_id for record in own_records}):
        annotation_ids = [record.annotation_id for record in own_records if record.group_id == group_id]
        logger.info(f"Deleting canonical records {annotation_ids} of {entry.object_key[0]} {entry.object_key[1]}")
        conn.SERVICE_OPTS.setOmeroGroup(str(group_id))
        try:
            conn.deleteObjects("Annotation", annotation_ids, wait=True)
        finally:
            conn.SERVICE_OPTS.setOmeroGroup("-1")


def attach_records_without_store(entries: Dict[Locator, CanonicalEntry],
                                 records: List[CanonicalRecord]) -> None:
    """Attach records that name no store (split legacy Plate records) to their object's promoted store."""
    by_object = {}
    for entry in entries.values():
        if entry.kind == KIND_PROMOTED:
            by_object[entry.object_key] = entry
    for record in records:
        if record.locator is None and record.object_key in by_object:
            by_object[record.object_key].records.append(record)


def build_report(action: str, dry_run: bool, entries: Dict[Locator, CanonicalEntry], scan: StorageScan,
                 references: ReferenceIndex, refusals: List[str], filters: Dict[str, Any]) -> Dict[str, Any]:
    """Build the JSON report: totals per state and one item per store."""
    totals = {state: {"count": 0, "bytes": 0} for state in STATES}
    reclaimable = {"count": 0, "bytes": 0}
    for entry in entries.values():
        size = entry.size.bytes if entry.size else 0
        totals[entry.state]["count"] += 1
        totals[entry.state]["bytes"] += size
        if entry.removable:
            reclaimable["count"] += 1
            reclaimable["bytes"] += size
    return {
        "report": "biomero-canonical-storage",
        "action": action,
        "dryRun": dry_run,
        "generated": datetime.now(timezone.utc).isoformat(),
        "filters": filters,
        "pruneRefusals": refusals,
        "totals": totals,
        "reclaimable": reclaimable,
        "groups": _totals_per_group(entries),
        "removed": {
            "count": sum(1 for entry in entries.values() if entry.outcome == OUTCOME_REMOVED),
            "bytes": sum(entry.size.bytes for entry in entries.values() if entry.outcome == OUTCOME_REMOVED),
        },
        "failed": [_store_item(entry) for entry in entries.values() if entry.outcome.startswith(OUTCOME_FAILED)],
        "leftovers": scan.leftovers,
        "unreadable": scan.unreadable + references.unreadable,
        "stores": [_store_item(entry) for entry in sorted(entries.values(), key=lambda item: item.locator)],
    }


def _totals_per_group(entries: Dict[Locator, CanonicalEntry]) -> Dict[str, Dict[str, Any]]:
    """Return count and size per state for each OMERO group ("none" outside group storage)."""
    groups: Dict[str, Dict[str, Any]] = {}
    for entry in entries.values():
        group = groups.setdefault(str(entry.group_id) if entry.group_id is not None else "none", {
            "totals": {state: {"count": 0, "bytes": 0} for state in STATES},
            "reclaimable": {"count": 0, "bytes": 0},
        })
        size = entry.size.bytes if entry.size else 0
        group["totals"][entry.state]["count"] += 1
        group["totals"][entry.state]["bytes"] += size
        if entry.removable:
            group["reclaimable"]["count"] += 1
            group["reclaimable"]["bytes"] += size
    return groups


def _store_item(entry: CanonicalEntry) -> Dict[str, Any]:
    """Return the report item of one store."""
    return {
        "storageRoot": entry.locator[0],
        "relativePath": entry.locator[1],
        "kind": entry.kind,
        "state": entry.state,
        "source": f"{entry.object_key[0]} {entry.object_key[1]}" if entry.object_key else None,
        "sourceExists": entry.source_exists,
        "groupId": entry.group_id,
        "files": entry.size.files if entry.size else None,
        "bytes": entry.size.bytes if entry.size else None,
        "results": sorted(entry.results),
        "inUseBy": sorted(entry.in_use_by),
        "lastUsed": entry.last_used.isoformat() if entry.last_used else None,
        "records": [record.annotation_id for record in entry.records],
        "removable": entry.removable,
        "decision": entry.reason,
        "outcome": entry.outcome or None,
    }


def log_usage_table(report: Dict[str, Any]) -> None:
    """Log the per-state totals as a table, like ``docker system df``."""
    logger.info(f"{'STATE':<12}{'STORES':>8}{'SIZE':>12}")
    for state, total in report["totals"].items():
        logger.info(f"{state:<12}{total['count']:>8}{format_bytes(total['bytes']):>12}")
    logger.info(f"{'reclaimable':<12}{report['reclaimable']['count']:>8}"
                f"{format_bytes(report['reclaimable']['bytes']):>12}")
    for group_id, group in sorted(report["groups"].items()):
        stores = sum(total["count"] for total in group["totals"].values())
        size = sum(total["bytes"] for total in group["totals"].values())
        logger.info(f"Group {group_id}: {stores} stores, {format_bytes(size)}, reclaimable "
                    f"{group['reclaimable']['count']} ({format_bytes(group['reclaimable']['bytes'])})")


def write_report(directory: Path, report: Dict[str, Any]) -> Path:
    """Write the report as a new JSON file; return its path."""
    directory.mkdir(mode=0o700, parents=True, exist_ok=True)
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    path = directory / f"canonical-storage-{report['action'].lower()}-{stamp}-{uuid4().hex[:8]}.json"
    temporary = path.with_name(f".{path.name}.tmp")
    # The report lists paths and object IDs of every group: only the worker
    # user may read it.
    with os.fdopen(os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "w", encoding="utf-8") as file:
        file.write(json.dumps(report, indent=2, sort_keys=True))
    os.replace(temporary, path)
    return path


def report_directory_path(value: Optional[str]) -> Path:
    """Return the report directory; a given one must be an absolute worker path."""
    if not value:
        return Path(DEFAULT_REPORT_DIRECTORY)
    directory = Path(value)
    if not directory.is_absolute():
        raise ValueError("Report Directory must be an absolute worker path")
    return directory


def manage_canonical_storage(conn: BlitzGateway, tracker: Any, *, action: str = ACTION_REPORT,
                             dry_run: bool = True, group_id: Optional[int] = None,
                             not_used_for_days: Optional[int] = None, minimum_size_mb: Optional[int] = None,
                             report_directory: Optional[Path] = None) -> Tuple[Dict[str, Any], Optional[Path]]:
    """Report canonical storage and, for Prune without dry run, remove what is selected.

    The dry run and the apply run select with the same code, so the dry run
    lists exactly what the apply run removes, unless something changes in
    between; the apply run checks again before each removal.

    Args:
        conn (BlitzGateway): Connection of a full OMERO administrator.
        tracker (Any): BIOMERO workflow tracker, or None when unavailable.
        action (str): ``Report`` or ``Prune``.
        dry_run (bool): For Prune, only list what would be removed.
        group_id (Optional[int]): Prune filter: only this OMERO group.
        not_used_for_days (Optional[int]): Prune filter: last use age.
        minimum_size_mb (Optional[int]): Prune filter: minimum size.
        report_directory (Optional[Path]): Where the JSON report goes.

    Returns:
        Tuple[Dict[str, Any], Optional[Path]]: The report and its file, or
        None when the file could not be written in a report-only run.

    Raises:
        PermissionError: If the connection is not a full administrator's.
        RuntimeError: If the report of an apply run cannot be written; then
            nothing is removed.
    """
    if not conn.isFullAdmin():
        raise PermissionError("Managing canonical storage requires a full OMERO administrator")
    removing = action == ACTION_PRUNE and not dry_run
    logger.info(f"Starting canonical storage {action.lower()}{' (dry run)' if action == ACTION_PRUNE and dry_run else ''}")
    storage_roots = load_managed_storage_roots()
    original_group = conn.SERVICE_OPTS.getOmeroGroup()
    conn.SERVICE_OPTS.setOmeroGroup("-1")
    try:
        scan = scan_storage_roots(storage_roots)
        records = discover_canonical_records(conn)
        references = discover_result_references(conn, storage_roots)
        use = read_workflow_use(tracker)
        entries = collect_entries(scan, records, storage_roots)
        attach_records_without_store(entries, records)
        existing = find_existing_objects(conn, {entry.object_key for entry in entries.values() if entry.object_key})
        classify_entries(entries, scan, references, use, existing)
        refusals = prune_refusals(scan, references, use)
        filters = {"groupId": group_id, "notUsedForDays": not_used_for_days, "minimumSizeMb": minimum_size_mb}
        select_removals(entries, refusals, group_id=group_id, not_used_for_days=not_used_for_days,
                        minimum_size_mb=minimum_size_mb)
        report = build_report(action, dry_run, entries, scan, references, refusals, filters)
        directory = report_directory or Path(DEFAULT_REPORT_DIRECTORY)
        report_path = _write_report_before_removal(directory, report, removing)
        if removing and report["reclaimable"]["count"]:
            prune_entries(conn, entries, storage_roots, lambda entry: _still_in_use(tracker, entry))
            report = build_report(action, dry_run, entries, scan, references, refusals, filters)
            report_path = write_report(directory, report)
    finally:
        conn.SERVICE_OPTS.setOmeroGroup(original_group)
    log_usage_table(report)
    logger.info(f"Finished canonical storage {action.lower()}: {len(entries)} canonical stores, "
                f"{report['reclaimable']['count']} reclaimable ({format_bytes(report['reclaimable']['bytes'])}), "
                f"{report['removed']['count']} removed ({format_bytes(report['removed']['bytes'])})")
    return report, report_path


def _write_report_before_removal(directory: Path, report: Dict[str, Any], removing: bool) -> Optional[Path]:
    """Write the report; an apply run must have it on disk before removing."""
    try:
        path = write_report(directory, report)
    except OSError as exc:
        if removing:
            raise RuntimeError(f"Cannot write the prune report to {directory} ({exc}); nothing was removed") from exc
        logger.warning(f"Cannot write the canonical storage report to {directory}: {exc}")
        return None
    logger.info(f"Wrote canonical storage report {path}")
    return path


def _still_in_use(tracker: Any, entry: CanonicalEntry) -> bool:
    """Final check before a removal: has an unfinished workflow started using it?"""
    use = read_workflow_use(tracker, unfinished_only=True)
    in_use = (not use.complete
              or entry.locator in use.in_use_by_locator
              or entry.object_key in use.in_use_by_object
              or entry.group_id in use.blocked_groups)
    logger.debug(f"Final check of {entry.path}: {'in use' if in_use else 'not in use'}")
    return in_use


def summary_message(report: Dict[str, Any], report_path: Optional[Path]) -> str:
    """Summarize the report for the activity message."""
    totals = ", ".join(
        f"{state} {total['count']} ({format_bytes(total['bytes'])})"
        for state, total in report["totals"].items() if total["count"])
    reclaimable = report["reclaimable"]
    lines = [f"Canonical storage: {totals or 'no canonical stores'}."]
    if report["action"] == ACTION_PRUNE:
        if report["pruneRefusals"]:
            lines.append("Prune refused: " + "; ".join(report["pruneRefusals"]) + ".")
        elif report["dryRun"]:
            lines.append(f"Dry run: {reclaimable['count']} stores ({format_bytes(reclaimable['bytes'])}) "
                         f"would be removed; nothing was changed.")
        else:
            removed = report["removed"]
            lines.append(f"Removed {removed['count']} of {reclaimable['count']} selected stores "
                         f"({format_bytes(removed['bytes'])}).")
            if report["failed"]:
                lines.append(f"{len(report['failed'])} removals failed partway; see the report.")
    else:
        lines.append(f"Reclaimable by Prune: {reclaimable['count']} stores ({format_bytes(reclaimable['bytes'])}).")
        if report["pruneRefusals"]:
            lines.append("Prune would be refused: " + "; ".join(report["pruneRefusals"]) + ".")
    if report["leftovers"]:
        lines.append(f"{len(report['leftovers'])} folders left by an interrupted prune; see the report.")
    lines.append(f"Report: {report_path}" if report_path else "Report file could not be written; see the log.")
    return " ".join(lines)


def _optional_positive(client: Any, name: str) -> Optional[int]:
    """Read an optional positive integer script input."""
    value = unwrap(client.getInput(name))
    if value in (None, ""):
        return None
    value = int(value)
    if value < 1:
        raise ValueError(f"{name} must be a positive number")
    return value


def _open_workflow_tracker(slurm_client: Any) -> Any:
    """Return the workflow tracker, or None when tracking is off."""
    if not getattr(slurm_client, "track_workflows", False):
        logger.warning("Workflow tracking is off; running workflows cannot be checked")
        return None
    return slurm_client.workflowTracker


def runScript():
    client = scripts.client(
        "BIOMERO Manage Canonical Storage (Admin Only)",
        """Report the canonical OME-Zarr copies that shallow results use, and
        prune the copies that nothing uses any more. Prune runs as a dry run
        unless you clear Dry Run. Only copies that BIOMERO made are removed;
        Zarrs indexed in place and copies that results use are kept.""",
        scripts.String(
            ACTION, default=ACTION_REPORT,
            values=[rstring(ACTION_REPORT), rstring(ACTION_PRUNE)],
            description="Report shows usage; Prune removes unused and orphaned copies.",
        ),
        scripts.Bool(
            DRY_RUN, default=True,
            description="For Prune: list what would be removed without removing it.",
        ),
        scripts.Long(
            GROUP_ID, optional=True,
            description="For Prune: only copies in this OMERO group.",
        ),
        scripts.Int(
            NOT_USED_FOR_DAYS, optional=True,
            description="For Prune: only copies not used as workflow input for this many days.",
        ),
        scripts.Int(
            MINIMUM_SIZE_MB, optional=True,
            description="For Prune: only copies of at least this many megabytes.",
        ),
        scripts.String(
            REPORT_DIRECTORY, optional=True,
            description=f"Absolute worker directory for the JSON report. Leave empty for {DEFAULT_REPORT_DIRECTORY}.",
        ),
        namespaces=[omero.constants.namespaces.NSDYNAMIC],
        version=VERSION,
        authors=["Torec Luik"],
        institutions=["Amsterdam UMC"],
        contact="cellularimaging@amsterdamumc.nl",
        authorsInstitutions=[[1]],
    )
    try:
        conn = BlitzGateway(client_obj=client)
        if not conn.isFullAdmin():
            raise PermissionError("This script requires a full OMERO administrator")
        client.enableKeepAlive(60)
        action = unwrap(client.getInput(ACTION)) or ACTION_REPORT
        if action not in {ACTION_REPORT, ACTION_PRUNE}:
            raise ValueError(f"Unsupported Action: {action}")
        dry_run = unwrap(client.getInput(DRY_RUN))
        options = {
            "action": action,
            "dry_run": True if dry_run is None else dry_run,
            "group_id": _optional_positive(client, GROUP_ID),
            "not_used_for_days": _optional_positive(client, NOT_USED_FOR_DAYS),
            "minimum_size_mb": _optional_positive(client, MINIMUM_SIZE_MB),
            "report_directory": report_directory_path(unwrap(client.getInput(REPORT_DIRECTORY))),
        }
        with SlurmClient.from_config() as slurm_client:
            report, report_path = manage_canonical_storage(conn, _open_workflow_tracker(slurm_client), **options)
        client.setOutput(constants.results.MESSAGE_OUTPUT, rstring(summary_message(report, report_path)))
    except Exception as error:
        logger.exception("Canonical storage management failed")
        client.setOutput(constants.results.MESSAGE_OUTPUT, rstring(f"Canonical storage management failed: {error}"))
    finally:
        client.closeSession()


if __name__ == "__main__":
    runScript()
