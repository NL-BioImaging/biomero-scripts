"""BIOMERO Manage Canonical Storage: usage report and prune.

The script runs against fakes of OMERO, the workflow tracker and the
importer's ``CanonicalStore``. The importer's own tests cover ``evict``
(lock, rename out of place, rollback); these tests cover which stores the
script classifies, selects and removes, and what it deletes in OMERO.
"""
from contextlib import contextmanager
from datetime import datetime, timezone
import importlib.util
import json
import os
from pathlib import Path
import shutil
import sys
from types import ModuleType, SimpleNamespace
from typing import NamedTuple
from uuid import UUID

import pytest

from biomero_schema.zarr import (
    CANONICAL_MARKER_NAME,
    CANONICAL_PLATE_IMAGE_NAMESPACE,
    CANONICAL_PLATE_SOURCE_NAMESPACE,
    CANONICAL_SOURCE_NAMESPACE,
    SHALLOW_COLLECTION_MANIFEST,
    SHALLOW_COLLECTION_NAMESPACE,
)


SOURCE_ROOT = Path(os.environ.get(
    "BIOMERO_SCRIPTS_ROOT", Path(__file__).parents[1]
))
SCRIPT_PATH = SOURCE_ROOT / "admin" / "BIOMERO_Manage_Canonical_Storage.py"
GROUP_ROOT = "group-3-data"
OTHER_GROUP_ROOT = "group-4-data"

pytestmark = pytest.mark.skipif(
    not SCRIPT_PATH.is_file(),
    reason="BIOMERO_Manage_Canonical_Storage.py is not in this source revision",
)


class StoreSize(NamedTuple):
    files: int
    bytes: int


class EvictionResult(NamedTuple):
    path: Path
    size: StoreSize
    removed: bool


class InvalidCanonicalStore(RuntimeError):
    pass


class CanonicalCreationLocked(RuntimeError):
    pass


class CanonicalCreationLockUnavailable(RuntimeError):
    pass


class CanonicalStoreDeletionFailed(RuntimeError):
    def __init__(self, message, leftover):
        super().__init__(message)
        self.leftover = leftover


class CanonicalStoreMoveBackFailed(RuntimeError):
    def __init__(self, message, leftover):
        super().__init__(message)
        self.leftover = leftover


def annotation_links(conn, object_type, namespace):
    """Pages through links as the importer's ``annotation_links`` does."""
    page_size = 2
    offset = 0
    while True:
        params = sys.modules["omero.sys"].ParametersI().page(offset, page_size)
        page = list(conn.getAnnotationLinks(object_type, ns=namespace, params=params))
        yield from page
        if len(page) < page_size:
            return
        offset += len(page)


def managed_locators(value):
    """Collects locations as the importer's ``managed_locators`` does."""
    locators = set()
    items = ()
    if isinstance(value, dict):
        if value.get("storageRoot") and value.get("relativePath"):
            locators.add((str(value["storageRoot"]), str(value["relativePath"])))
        items = value.values()
    elif isinstance(value, (list, tuple)):
        items = value
    for item in items:
        locators |= managed_locators(item)
    return locators


class FakeSource:
    """A marker source: what ``promoted_source`` returns."""

    def __init__(self, payload):
        self.payload = payload
        self.source_object_id = payload["sourceObjectId"]
        self.source_object_type = payload.get("sourceObjectType", "Plate")

    def to_dict(self):
        return dict(self.payload)


def measure(path):
    files = [item for item in Path(path).rglob("*") if item.is_file()]
    return StoreSize(len(files), sum(item.stat().st_size for item in files))


class FakeCanonicalStore:
    """Mimics the importer contract the script relies on."""

    evictions = []
    lock_unavailable = False
    # None, "delete" (deletion stops after before_delete) or "move back"
    # (the final check keeps the store, but it cannot be moved back).
    failure = None

    def __init__(self, storage_root):
        self.storage_root = Path(storage_root).resolve()

    def promoted_source(self, relative_path):
        path = self.storage_root / relative_path
        marker = path / CANONICAL_MARKER_NAME
        if path.parent.name != ".processed" or not marker.is_file():
            raise InvalidCanonicalStore(f"not promoted: {path}")
        return FakeSource(json.loads(marker.read_text(encoding="utf-8"))["source"])

    def evict(self, source, is_referenced, before_delete=None):
        path = self.storage_root / source.payload["relativePath"]
        FakeCanonicalStore.evictions.append(path)
        if FakeCanonicalStore.lock_unavailable:
            raise CanonicalCreationLockUnavailable("no locks available")
        size = measure(path)
        leftover = path.with_name(f".pruning-0.{path.name}")
        path.rename(leftover)
        try:
            referenced = is_referenced()
            if not referenced and before_delete is not None:
                before_delete()
        except BaseException:
            leftover.rename(path)
            raise
        if referenced or FakeCanonicalStore.failure == "move back":
            if FakeCanonicalStore.failure == "move back":
                raise CanonicalStoreMoveBackFailed("cannot move back", leftover)
            leftover.rename(path)
            return EvictionResult(path, size, False)
        if FakeCanonicalStore.failure == "delete":
            (leftover / "0" / "chunk").unlink()
            raise CanonicalStoreDeletionFailed("busy", leftover)
        shutil.rmtree(leftover)
        return EvictionResult(path, size, True)


def _install_fake_modules(monkeypatch):
    omero = ModuleType("omero")
    omero.constants = SimpleNamespace(namespaces=SimpleNamespace(NSDYNAMIC="dynamic"))
    omero.scripts = ModuleType("omero.scripts")
    gateway = ModuleType("omero.gateway")
    gateway.BlitzGateway = object
    rtypes = ModuleType("omero.rtypes")
    rtypes.rstring = str
    rtypes.unwrap = lambda value: value
    omero_sys = ModuleType("omero.sys")

    class ParametersI:
        def page(self, offset, limit):
            self.offset, self.limit = offset, limit
            return self

    omero_sys.ParametersI = ParametersI
    canonical_store = ModuleType("biomero_importer.utils.canonical_store")
    canonical_store.EVICTION_PREFIX = ".pruning-"
    canonical_store.PROCESSED_DATA_FOLDER = ".processed"
    canonical_store.CanonicalCreationLocked = CanonicalCreationLocked
    canonical_store.CanonicalCreationLockUnavailable = CanonicalCreationLockUnavailable
    canonical_store.CanonicalStore = FakeCanonicalStore
    canonical_store.CanonicalStoreDeletionFailed = CanonicalStoreDeletionFailed
    canonical_store.CanonicalStoreMoveBackFailed = CanonicalStoreMoveBackFailed
    canonical_store.InvalidCanonicalStore = InvalidCanonicalStore
    canonical_store.StoreSize = StoreSize
    canonical_store.annotation_links = annotation_links
    canonical_store.managed_locators = managed_locators
    canonical_store.measure_store = measure
    for name, module in {
        "omero": omero, "omero.scripts": omero.scripts, "omero.gateway": gateway,
        "omero.rtypes": rtypes, "omero.sys": omero_sys,
        "biomero_importer": ModuleType("biomero_importer"),
        "biomero_importer.utils": ModuleType("biomero_importer.utils"),
        "biomero_importer.utils.canonical_store": canonical_store,
    }.items():
        monkeypatch.setitem(sys.modules, name, module)


@pytest.fixture
def script(monkeypatch):
    _install_fake_modules(monkeypatch)
    FakeCanonicalStore.evictions = []
    FakeCanonicalStore.lock_unavailable = False
    FakeCanonicalStore.failure = None
    spec = importlib.util.spec_from_file_location("manage_canonical_storage", SCRIPT_PATH)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class Link:
    def __init__(self, object_type, object_id, annotation_id, values, group_id=3):
        self.parent = SimpleNamespace(
            getId=lambda: object_id,
            getDetails=lambda: SimpleNamespace(group=SimpleNamespace(id=SimpleNamespace(val=group_id))))
        self.annotation = SimpleNamespace(
            getId=lambda: annotation_id, getValue=lambda: list(values.items()))

    def getParent(self):
        return self.parent

    def getAnnotation(self):
        return self.annotation


class FakeConnection:
    def __init__(self, links, existing, admin=True):
        self.links = links
        self.existing = existing
        self.admin = admin
        self.deleted = []
        self.group = "3"
        self.SERVICE_OPTS = SimpleNamespace(
            getOmeroGroup=lambda: self.group,
            setOmeroGroup=lambda group: setattr(self, "group", group))

    def isFullAdmin(self):
        return self.admin

    def getAnnotationLinks(self, object_type, ns=None, params=None):
        found = self.links.get((object_type, ns), [])
        return found[params.offset:params.offset + params.limit]

    def getObjects(self, object_type, ids):
        return [SimpleNamespace(getId=lambda ident=ident: ident)
                for ident in ids if (object_type, ident) in self.existing]

    def deleteObjects(self, object_type, ids, wait=False):
        self.deleted.append((object_type, list(ids), self.group))


class FakeTracker:
    def __init__(self, inputs):
        self.inputs = inputs
        self.reads = 0

    def get_canonical_inputs(self, workflow_id):
        self.reads += 1
        value = self.inputs[str(workflow_id)]
        if isinstance(value, Exception):
            raise value
        return {"inputs": value() if callable(value) else value}


def canonical_input(object_type, object_id, relative_path, ordinal=0):
    """One recorded workflow input in the ``CanonicalInput`` wire form."""
    source = source_payload(object_type, object_id, relative_path)
    item = {"ordinal": ordinal, "selectedObjectType": object_type, "selectedObjectId": object_id,
            "transferArtifact": f"{object_type}-{object_id}.zarr", "labels": []}
    item["source" if object_type == "Image" else "plateSource"] = source
    return item


def workflow_row(workflow_id, status, started, group=3):
    return SimpleNamespace(workflow_id=UUID(workflow_id), status=status, group=group, start_time=started)


def use_workflows(monkeypatch, script, rows):
    class Query:
        def all(self):
            return list(rows)

    class Session:
        def query(self, *_columns):
            return Query()

    @contextmanager
    def get_session():
        yield Session()

    monkeypatch.setattr(script, "EngineManager", SimpleNamespace(get_session=get_session))


def source_payload(object_type, object_id, relative_path, storage_root=GROUP_ROOT):
    payload = {"storageRoot": storage_root, "relativePath": relative_path, "sourceObjectId": object_id}
    if object_type == "Image":
        payload["sourceObjectType"] = "Image"
        payload["nodePath"] = "."
    else:
        payload["images"] = []
    return payload


def promote(root, object_type, object_id, size=100):
    relative_path = f"project/.processed/{object_type}-{object_id}.ome.zarr"
    store = root / relative_path
    (store / "0").mkdir(parents=True)
    (store / "0" / "chunk").write_bytes(b"x" * size)
    (store / CANONICAL_MARKER_NAME).write_text(json.dumps({
        "markerSchema": 1, "state": "committed",
        "source": source_payload(object_type, object_id, relative_path)}), encoding="utf-8")
    return relative_path


def shallow_result(root, name, canonical_relative_path, schema=2):
    store = root / ".analyzed" / "wf" / "20260101" / f"{name}.zarr"
    store.mkdir(parents=True)
    (store / SHALLOW_COLLECTION_MANIFEST).write_text(json.dumps({
        "schema": schema,
        "bindings": {"images": [{"source": {
            "storageRoot": GROUP_ROOT, "relativePath": canonical_relative_path, "nodePath": "."}}]},
    }), encoding="utf-8")
    return store


def canonical_record(object_type, object_id, annotation_id, relative_path, namespace=None):
    values = {"storageRoot": GROUP_ROOT, "relativePath": relative_path, "sourceObjectId": str(object_id)}
    namespace = namespace or (CANONICAL_SOURCE_NAMESPACE if object_type == "Image"
                              else CANONICAL_PLATE_SOURCE_NAMESPACE)
    return (object_type, namespace), Link(object_type, object_id, annotation_id, values)


def image_shallow_reference(result_id, annotation_id, canonical_relative_path, source_id):
    values = {
        "schema": "2", "storageRoot": OTHER_GROUP_ROOT, "relativePath": f"results/{result_id}.zarr",
        "workflowId": "11111111-1111-1111-1111-111111111111", "transferArtifact": "input.zarr",
        "imageNodePath": ".", "labelNodePaths": "[]",
        "source": json.dumps({
            "schema": 1, "storageRoot": GROUP_ROOT, "relativePath": canonical_relative_path, "nodePath": ".",
            "sourceObjectType": "Image", "sourceObjectId": source_id, "sourceGeneration": 1,
            "interchangeProfile": "ngff-0.4-zarr-v2", "pixelIdentity": None, "imageMetadata": None,
            "pixelIdentityOrigin": "omero-pixels", "canonicalPixelVerified": True, "storeIdentity": None}),
        "interchangeProfile": "ngff-0.4-zarr-v2", "format": "biomero-shallow-zarr",
    }
    return ("Image", SHALLOW_COLLECTION_NAMESPACE), Link("Image", result_id, annotation_id, values)


RUNNING = "11111111-0000-0000-0000-000000000001"
FINISHED = "11111111-0000-0000-0000-000000000002"


@pytest.fixture
def stack(tmp_path, monkeypatch, script):
    """One group storage root with a canonical in every state."""
    root = tmp_path / GROUP_ROOT
    other_root = tmp_path / OTHER_GROUP_ROOT
    other_root.mkdir()
    paths = {
        "unused": promote(root, "Image", 1),
        "orphaned": promote(root, "Image", 2, size=300),
        "referenced": promote(root, "Image", 3),
        "stranded": promote(root, "Image", 4),
        "in use": promote(root, "Image", 5),
        "unused plate": promote(root, "Plate", 7, size=50),
    }
    # A shallow result folder in another group's storage still pins its canonical.
    shallow_result(other_root, "result-3", paths["referenced"])
    (root / "data" / "cells.ome.zarr").mkdir(parents=True)
    links = {}
    for key, link in (
        canonical_record("Image", 1, 101, paths["unused"]),
        canonical_record("Image", 3, 103, paths["referenced"]),
        canonical_record("Image", 5, 105, paths["in use"]),
        canonical_record("Image", 8, 108, "data/cells.ome.zarr"),
        canonical_record("Image", 6, 106, "project/.processed/Image-6.ome.zarr"),
        canonical_record("Plate", 7, 107, paths["unused plate"]),
        (("Plate", CANONICAL_PLATE_IMAGE_NAMESPACE), Link("Plate", 7, 117, {"sourceObjectId": "7"})),
        image_shallow_reference(900, 190, paths["stranded"], 4),
    ):
        links.setdefault(key, []).append(link)
    existing = {("Image", 1), ("Image", 3), ("Image", 5), ("Image", 6), ("Image", 8), ("Plate", 7)}
    conn = FakeConnection(links, existing)
    long_ago = datetime(2020, 1, 1)
    rows = [workflow_row(RUNNING, "RUNNING", datetime.now(timezone.utc).replace(tzinfo=None)),
            workflow_row(FINISHED, "DONE", long_ago)]
    tracker = FakeTracker({
        RUNNING: [canonical_input("Image", 5, paths["in use"])],
        FINISHED: [canonical_input("Image", 1, paths["unused"])],
    })
    use_workflows(monkeypatch, script, rows)
    monkeypatch.setattr(script, "load_managed_storage_roots",
                        lambda: {GROUP_ROOT: root, OTHER_GROUP_ROOT: other_root})
    return SimpleNamespace(root=root, other_root=other_root, paths=paths, conn=conn, tracker=tracker,
                           rows=rows, reports=tmp_path / "reports")


def run(script, stack, **options):
    return script.manage_canonical_storage(
        stack.conn, stack.tracker, report_directory=stack.reports, **options)


def states(report):
    return {item["relativePath"]: (item["kind"], item["state"]) for item in report["stores"]}


def test_report_classifies_every_canonical_state(script, stack):
    report, path = run(script, stack)

    paths = stack.paths
    assert states(report) == {
        paths["unused"]: ("promoted", "unused"),
        paths["orphaned"]: ("promoted", "orphaned"),
        paths["referenced"]: ("promoted", "referenced"),
        paths["stranded"]: ("promoted", "stranded"),
        paths["in use"]: ("promoted", "in use"),
        paths["unused plate"]: ("promoted", "unused"),
        "data/cells.ome.zarr": ("indexed in place", "unused"),
        "project/.processed/Image-6.ome.zarr": ("missing", "missing"),
    }
    assert json.loads(path.read_text(encoding="utf-8")) == report
    assert FakeCanonicalStore.evictions == []


def test_report_totals_sizes_and_reclaimable(script, stack):
    report, _ = run(script, stack)

    unused_bytes = sum(measure(stack.root / stack.paths[key]).bytes for key in ("unused", "unused plate"))
    orphaned_bytes = measure(stack.root / stack.paths["orphaned"]).bytes
    assert report["totals"]["unused"] == {"count": 3, "bytes": unused_bytes}
    assert report["totals"]["orphaned"] == {"count": 1, "bytes": orphaned_bytes}
    assert report["reclaimable"] == {"count": 3, "bytes": unused_bytes + orphaned_bytes}


def test_report_names_results_users_and_last_use(script, stack):
    report, _ = run(script, stack)

    items = {item["relativePath"]: item for item in report["stores"]}
    referenced = items[stack.paths["referenced"]]
    assert referenced["results"] == [str(stack.other_root / ".analyzed" / "wf" / "20260101" / "result-3.zarr")]
    assert items[stack.paths["stranded"]]["results"] == ["Image 900"]
    assert items[stack.paths["in use"]]["inUseBy"] == [RUNNING]
    assert items[stack.paths["unused"]]["lastUsed"] == "2020-01-01T00:00:00+00:00"


def test_dry_run_changes_nothing_and_lists_what_apply_removes(script, stack):
    report, _ = run(script, stack, action="Prune", dry_run=True)

    removable = sorted(item["relativePath"] for item in report["stores"] if item["removable"])
    assert removable == sorted([stack.paths["unused"], stack.paths["orphaned"], stack.paths["unused plate"]])
    assert FakeCanonicalStore.evictions == []
    assert stack.conn.deleted == []
    assert all((stack.root / path).is_dir() for path in stack.paths.values())


def test_prune_removes_only_unused_and_orphaned_promoted_stores(script, stack):
    report, _ = run(script, stack, action="Prune", dry_run=False)

    removed = {stack.paths["unused"], stack.paths["orphaned"], stack.paths["unused plate"]}
    for key, path in stack.paths.items():
        assert (stack.root / path).exists() is (path not in removed), key
    assert (stack.root / "data" / "cells.ome.zarr").is_dir()
    assert report["removed"]["count"] == 3
    assert sorted(stack.conn.deleted) == sorted([
        ("Annotation", [101], "3"),
        ("Annotation", [107, 117], "3"),
    ])


def test_prune_writes_the_report_before_removing(script, stack, monkeypatch):
    def unwritable(directory, report):
        raise PermissionError("read-only")

    monkeypatch.setattr(script, "write_report", unwritable)

    with pytest.raises(RuntimeError, match="nothing was removed"):
        run(script, stack, action="Prune", dry_run=False)

    assert FakeCanonicalStore.evictions == []


def test_final_check_keeps_a_store_a_new_workflow_started_using(script, stack, monkeypatch):
    late = "11111111-0000-0000-0000-000000000003"
    stack.tracker.inputs[late] = [canonical_input("Image", 1, stack.paths["unused"])]

    def start_workflow_after_report():
        if not any(str(row.workflow_id) == late for row in stack.rows):
            stack.rows.append(workflow_row(late, "RUNNING", datetime(2026, 12, 1)))

    original = script.prune_entries

    def prune_after_new_workflow(*args, **kwargs):
        start_workflow_after_report()
        return original(*args, **kwargs)

    monkeypatch.setattr(script, "prune_entries", prune_after_new_workflow)

    report, _ = run(script, stack, action="Prune", dry_run=False)

    items = {item["relativePath"]: item for item in report["stores"]}
    assert items[stack.paths["unused"]]["outcome"] == "kept: a workflow started using it"
    assert (stack.root / stack.paths["unused"]).is_dir()
    assert ("Annotation", [101], "3") not in stack.conn.deleted


def test_unfinished_workflow_without_recorded_inputs_blocks_its_group(script, stack):
    stack.tracker.inputs[RUNNING] = []

    report, _ = run(script, stack, action="Prune", dry_run=False)

    assert report["removed"]["count"] == 0
    assert states(report)[stack.paths["unused"]] == ("promoted", "in use")
    assert FakeCanonicalStore.evictions == []


def test_unreadable_inputs_of_an_unfinished_workflow_refuse_prune(script, stack):
    stack.tracker.inputs[RUNNING] = ConnectionError("event store unavailable")

    report, _ = run(script, stack, action="Prune", dry_run=False)

    assert report["pruneRefusals"] == [
        f"the inputs of unfinished workflow {RUNNING} cannot be read (event store unavailable)"]
    assert FakeCanonicalStore.evictions == []


def test_prune_refuses_without_workflow_tracking(script, stack):
    stack.tracker = None

    report, _ = run(script, stack, action="Prune", dry_run=False)

    assert report["pruneRefusals"] == [
        "workflow tracking is not available, so running workflows cannot be checked"]
    assert FakeCanonicalStore.evictions == []
    assert states(report)[stack.paths["unused"]] == ("promoted", "unused")


def test_schema_1_result_refuses_prune_but_report_runs(script, stack):
    shallow_result(stack.other_root, "old-result", "elsewhere.zarr", schema=1)

    report, _ = run(script, stack, action="Prune", dry_run=False)

    assert "BIOMERO Migrate Shallow Storage" in report["pruneRefusals"][0]
    assert FakeCanonicalStore.evictions == []
    assert report["totals"]["unused"]["count"] == 3


def test_unreadable_manifest_refuses_prune(script, stack):
    broken = stack.other_root / ".analyzed" / "wf" / "broken.zarr"
    broken.mkdir(parents=True)
    (broken / SHALLOW_COLLECTION_MANIFEST).write_text("{not json", encoding="utf-8")

    report, _ = run(script, stack, action="Prune", dry_run=False)

    assert report["pruneRefusals"] == [
        "1 shallow references cannot be read, so their canonicals are unknown (listed in the report)"]
    assert report["unreadable"] == [str(broken / SHALLOW_COLLECTION_MANIFEST)]
    assert FakeCanonicalStore.evictions == []


def test_record_of_another_object_counts_as_a_use(script, stack):
    key, link = canonical_record("Image", 99, 199, stack.paths["unused"])
    stack.conn.links.setdefault(key, []).append(link)
    stack.conn.existing.add(("Image", 99))

    report, _ = run(script, stack)

    assert states(report)[stack.paths["unused"]] == ("promoted", "referenced")


def removable_paths(report):
    return sorted(item["relativePath"] for item in report["stores"] if item["removable"])


def test_filters_select_by_group_age_and_size(script, stack):
    every_prunable = sorted([stack.paths["unused"], stack.paths["orphaned"], stack.paths["unused plate"]])
    report, _ = run(script, stack, action="Prune", dry_run=True, minimum_size_mb=1)
    assert report["reclaimable"]["count"] == 0

    report, _ = run(script, stack, action="Prune", dry_run=True, group_id=4)
    assert report["reclaimable"]["count"] == 0

    report, _ = run(script, stack, action="Prune", dry_run=True, group_id=3)
    assert removable_paths(report) == every_prunable

    report, _ = run(script, stack, action="Prune", dry_run=True, not_used_for_days=365)
    removable = [item["relativePath"] for item in report["stores"] if item["removable"]]
    # Image 1 was last used in 2020 according to the event store; the other
    # stores were created just now, which their file times show.
    assert removable == [stack.paths["unused"]]


def test_no_file_lock_keeps_every_store_of_that_root(script, stack):
    FakeCanonicalStore.lock_unavailable = True

    report, _ = run(script, stack, action="Prune", dry_run=False)

    outcomes = sorted(item["outcome"] for item in report["stores"] if item["removable"])
    assert outcomes == ["kept: no file lock on this storage root"] * 3
    assert len(FakeCanonicalStore.evictions) == 1
    assert stack.conn.deleted == []


def test_interrupted_prune_folder_is_reported_and_never_descended(script, stack):
    leftover = stack.root / "project" / ".processed" / ".pruning-abc.Image-9.ome.zarr"
    shallow_result(leftover, "inside", stack.paths["unused"])

    report, _ = run(script, stack)

    assert report["leftovers"] == [str(leftover)]
    assert states(report)[stack.paths["unused"]] == ("promoted", "unused")


def test_non_admin_is_refused(script, stack):
    stack.conn.admin = False

    with pytest.raises(PermissionError):
        run(script, stack)

    assert FakeCanonicalStore.evictions == []


def test_summary_message_counts_states_and_dry_run(script, stack):
    report, path = run(script, stack, action="Prune", dry_run=True)

    message = script.summary_message(report, path)

    assert message.startswith("Canonical storage: in use 1 (")
    assert "Dry run: 3 stores" in message
    assert str(path) in message


def test_result_folder_without_zarr_suffix_counts_as_a_use(script, stack):
    result = stack.other_root / ".analyzed" / "wf" / "result-without-suffix"
    result.mkdir(parents=True)
    (result / SHALLOW_COLLECTION_MANIFEST).write_text(json.dumps({"schema": 2, "bindings": {
        "images": [{"source": {"storageRoot": GROUP_ROOT, "relativePath": stack.paths["unused"]}}]}}),
        encoding="utf-8")

    report, _ = run(script, stack)

    assert states(report)[stack.paths["unused"]] == ("promoted", "referenced")


def plate_shallow_reference(result_id, annotation_id, source_plate_id, relative_path):
    values = {
        "schema": "2", "storageRoot": OTHER_GROUP_ROOT, "relativePath": relative_path,
        "workflowId": "11111111-1111-1111-1111-111111111111", "transferArtifact": "plate.zarr",
        "sourceObjectId": str(source_plate_id), "sourceGeneration": "1", "imageNodeCount": "1",
        "interchangeProfile": "ngff-0.4-zarr-v2", "format": "biomero-shallow-zarr",
    }
    return ("Plate", SHALLOW_COLLECTION_NAMESPACE), Link("Plate", result_id, annotation_id, values)


def add_link(stack, key_and_link):
    key, link = key_and_link
    stack.conn.links.setdefault(key, []).append(link)


def test_plate_result_without_a_readable_manifest_keeps_its_source_plates_canonical(script, stack):
    add_link(stack, plate_shallow_reference(950, 195, 7, "results/missing-plate.zarr"))

    report, _ = run(script, stack)

    items = {item["relativePath"]: item for item in report["stores"]}
    assert items[stack.paths["unused plate"]]["state"] == "referenced"
    assert items[stack.paths["unused plate"]]["results"] == ["Plate 950"]


def test_schema_1_omero_reference_refuses_prune(script, stack):
    add_link(stack, (("Image", SHALLOW_COLLECTION_NAMESPACE),
                     Link("Image", 960, 196, {"schema": "1", "storageRoot": GROUP_ROOT})))

    report, _ = run(script, stack, action="Prune", dry_run=False)

    assert report["pruneRefusals"] == [
        "0 shallow result stores and 1 OMERO references still use schema 1, so references cannot be "
        "counted reliably; run BIOMERO Migrate Shallow Storage first"]
    assert FakeCanonicalStore.evictions == []


def test_undecodable_omero_reference_refuses_prune(script, stack):
    add_link(stack, (("Image", SHALLOW_COLLECTION_NAMESPACE),
                     Link("Image", 961, 197, {"schema": "2", "storageRoot": GROUP_ROOT})))

    report, _ = run(script, stack, action="Prune", dry_run=False)

    assert report["unreadable"] == ["Image 961"]
    assert report["pruneRefusals"] == [
        "1 shallow references cannot be read, so their canonicals are unknown (listed in the report)"]
    assert FakeCanonicalStore.evictions == []


def run_with_change_before_prune(script, stack, monkeypatch, change):
    original = script.prune_entries

    def prune_after_change(*args, **kwargs):
        change()
        return original(*args, **kwargs)

    monkeypatch.setattr(script, "prune_entries", prune_after_change)
    return run(script, stack, action="Prune", dry_run=False)


def test_final_check_keeps_stores_of_a_group_a_new_workflow_blocks(script, stack, monkeypatch):
    late = "11111111-0000-0000-0000-000000000004"
    stack.tracker.inputs[late] = []

    report, _ = run_with_change_before_prune(
        script, stack, monkeypatch, lambda: stack.rows.append(workflow_row(late, "RUNNING", datetime(2026, 12, 1))))

    outcomes = {item["outcome"] for item in report["stores"] if item["removable"]}
    assert outcomes == {"kept: a workflow started using it"}
    assert stack.conn.deleted == []


def test_final_check_keeps_stores_when_running_workflows_cannot_be_read(script, stack, monkeypatch):
    def break_event_store():
        stack.tracker.inputs[RUNNING] = ConnectionError("event store unavailable")

    report, _ = run_with_change_before_prune(script, stack, monkeypatch, break_event_store)

    outcomes = {item["outcome"] for item in report["stores"] if item["removable"]}
    assert outcomes == {"kept: a workflow started using it"}
    assert stack.conn.deleted == []


def test_size_filter_counts_decimal_megabytes(script, stack):
    small = promote(stack.root, "Image", 10, size=500_000)
    large = promote(stack.root, "Image", 11, size=1_500_000)
    stack.conn.existing |= {("Image", 10), ("Image", 11)}

    report, _ = run(script, stack, action="Prune", dry_run=True, minimum_size_mb=1)

    assert removable_paths(report) == [large]
    assert small not in removable_paths(report)


def test_store_this_worker_cannot_delete_is_kept_with_the_reason(script, stack, monkeypatch):
    locked_store = stack.root / stack.paths["orphaned"]
    real_access = script.os.access
    monkeypatch.setattr(script.os, "access",
                        lambda path, mode: False if Path(path) == locked_store else real_access(path, mode))

    report, _ = run(script, stack, action="Prune", dry_run=False)

    items = {item["relativePath"]: item for item in report["stores"]}
    assert items[stack.paths["orphaned"]]["removable"] is False
    assert items[stack.paths["orphaned"]]["decision"] == (
        "cannot remove: this worker has no write permission on the store or its folder")
    assert locked_store.is_dir()
    assert report["removed"]["count"] == 2


def test_parent_root_of_the_group_roots_is_not_walked_twice(script, stack, monkeypatch):
    leftover = stack.root / "project" / ".processed" / ".pruning-abc.Image-9.ome.zarr"
    leftover.mkdir()
    alone, _ = run(script, stack)
    roots = {GROUP_ROOT: stack.root, OTHER_GROUP_ROOT: stack.other_root, "import-mount-data": stack.root.parent}
    monkeypatch.setattr(script, "load_managed_storage_roots", lambda: roots)

    report, _ = run(script, stack)

    assert report["leftovers"] == [str(leftover)]
    assert [(item["storageRoot"], item["relativePath"], item["state"]) for item in report["stores"]] == [
        (item["storageRoot"], item["relativePath"], item["state"]) for item in alone["stores"]]


def test_failed_deletion_is_reported_as_failed_not_kept(script, stack):
    FakeCanonicalStore.failure = "delete"

    report, path = run(script, stack, action="Prune", dry_run=False)

    items = {item["relativePath"]: item for item in report["stores"]}
    outcome = items[stack.paths["unused"]]["outcome"]
    leftover = stack.root / "project" / ".processed" / ".pruning-0.Image-1.ome.zarr"
    assert outcome == f"failed: records removed, store partly deleted at {leftover}; delete it by hand"
    assert len(report["failed"]) == 3
    assert report["removed"]["count"] == 0
    assert ("Annotation", [101], "3") in stack.conn.deleted
    assert "3 removals failed partway" in script.summary_message(report, path)


def test_failed_move_back_is_reported_with_the_store_location(script, stack):
    FakeCanonicalStore.failure = "move back"

    report, _ = run(script, stack, action="Prune", dry_run=False)

    items = {item["relativePath"]: item for item in report["stores"]}
    leftover = stack.root / "project" / ".processed" / ".pruning-0.Image-1.ome.zarr"
    assert items[stack.paths["unused"]]["outcome"] == (
        f"failed: store left complete at {leftover}; rename it back to Image-1.ome.zarr")


def test_omero_error_keeps_the_store_and_the_other_removals_go_on(script, stack):
    def delete_fails_for_image_1(object_type, ids, wait=False):
        if ids == [101]:
            raise RuntimeError("OMERO unavailable")
        stack.conn.deleted.append((object_type, list(ids), stack.conn.group))

    stack.conn.deleteObjects = delete_fails_for_image_1

    report, path = run(script, stack, action="Prune", dry_run=False)

    items = {item["relativePath"]: item for item in report["stores"]}
    assert items[stack.paths["unused"]]["outcome"] == "kept: removal failed (OMERO unavailable)"
    assert (stack.root / stack.paths["unused"] / "0" / "chunk").is_file()
    assert report["removed"]["count"] == 2
    assert json.loads(path.read_text(encoding="utf-8")) == report


def test_report_totals_per_group(script, stack):
    report, _ = run(script, stack, action="Prune", dry_run=True)

    group = report["groups"]["3"]
    assert group["reclaimable"]["count"] == 3
    assert group["totals"]["in use"]["count"] == 1
    assert sum(total["count"] for total in group["totals"].values()) == len(report["stores"])


def test_report_message_says_why_prune_would_be_refused(script, stack):
    stack.tracker = None

    report, path = run(script, stack)

    assert ("Prune would be refused: workflow tracking is not available, so running workflows cannot be "
            "checked.") in script.summary_message(report, path)


@pytest.mark.skipif(os.name == "nt", reason="POSIX file modes")
def test_report_file_is_readable_only_by_the_worker_user(script, stack):
    _, path = run(script, stack)

    assert path.stat().st_mode & 0o777 == 0o600
