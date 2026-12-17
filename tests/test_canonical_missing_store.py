"""A canonical record whose store is gone must not break later runs.

A store can disappear through a prune, a database restore from before a
prune, or by hand. The next run on that Image or Plate must not reuse the
record or put it in the input snapshot; it exports again and, when the
storage root is mounted, promotes a new store that replaces the record.
"""
import ast
import json
import logging
from pathlib import Path
from types import SimpleNamespace
from typing import Any, NamedTuple

import pytest

from biomero_schema.zarr import (
    CANONICAL_PLATE_SOURCE_NAMESPACE,
    CANONICAL_SOURCE_NAMESPACE,
)
from test_shallow_conversion_material import ImageObject, TRANSFER_PATH, load_save_as_zarr

pytestmark = pytest.mark.skipif(
    "def find_unavailable_canonical_registration(" not in TRANSFER_PATH.read_text(encoding="utf-8"),
    reason="The transfer script in this source revision has no missing-store handling yet",
)

HELPERS = {"_annotation_namespace", "_annotation_values", "_canonical_registration_annotations",
           "find_unavailable_canonical_registration", "attach_canonical_source",
           "attach_canonical_plate_source"}


class Annotation:
    def __init__(self, namespace, values):
        self.namespace = namespace
        self.values = values

    def getNs(self):
        return self.namespace

    def getValue(self):
        return list(self.values.items())


class OmeroObject:
    def __init__(self, object_id, annotations):
        self.object_id = object_id
        self.annotations = annotations

    def getId(self):
        return self.object_id

    def listAnnotations(self):
        return list(self.annotations)


def load_helpers():
    tree = ast.parse(TRANSFER_PATH.read_text(encoding="utf-8"))
    nodes = [node for node in tree.body
             if isinstance(node, ast.FunctionDef) and node.name in HELPERS
             or isinstance(node, ast.ClassDef) and node.name == "UnavailableCanonical"]
    namespace = {
        "Any": Any, "NamedTuple": NamedTuple, "Path": Path,
        "logger": logging.getLogger("canonical-missing-store-test"),
        "CANONICAL_SOURCE_NAMESPACE": CANONICAL_SOURCE_NAMESPACE,
        "CANONICAL_PLATE_SOURCE_NAMESPACE": CANONICAL_PLATE_SOURCE_NAMESPACE,
        "CanonicalPlateIndex": SimpleNamespace(from_source=lambda source: SimpleNamespace(
            to_annotation_values=lambda: {"index": source.relative_path})),
    }
    exec(compile(ast.Module(body=nodes, type_ignores=[]), str(TRANSFER_PATH), "exec"), namespace)
    missing = HELPERS.difference(namespace)
    assert not missing, f"Missing helpers: {sorted(missing)}"
    return namespace


def image_record(relative_path, object_id=42, storage_root="group-3-data"):
    return Annotation(CANONICAL_SOURCE_NAMESPACE, {
        "storageRoot": storage_root, "relativePath": relative_path,
        "sourceObjectType": "Image", "sourceObjectId": str(object_id)})


def plate_record(relative_path, object_id=42):
    return Annotation(CANONICAL_PLATE_SOURCE_NAMESPACE, {
        "storageRoot": "group-3-data", "relativePath": relative_path, "sourceObjectId": str(object_id)})


def test_record_without_store_on_a_mounted_root_is_replaceable(tmp_path, caplog):
    helpers = load_helpers()
    record = image_record("project/.processed/Image-42.ome.zarr")

    with caplog.at_level(logging.WARNING):
        found = helpers["find_unavailable_canonical_registration"](
            OmeroObject(42, [record]), "Image", {"group-3-data": tmp_path})

    assert found.registration is record
    assert found.replaceable is True
    assert "no longer exists" in caplog.text


def test_plate_record_without_store_is_replaceable(tmp_path):
    helpers = load_helpers()
    record = plate_record("project/.processed/Plate-42.ome.zarr")

    found = helpers["find_unavailable_canonical_registration"](
        OmeroObject(42, [record]), "Plate", {"group-3-data": tmp_path})

    assert (found.registration, found.replaceable) == (record, True)


def test_record_with_its_store_is_left_alone(tmp_path):
    helpers = load_helpers()
    (tmp_path / "project" / ".processed" / "Image-42.ome.zarr").mkdir(parents=True)

    found = helpers["find_unavailable_canonical_registration"](
        OmeroObject(42, [image_record("project/.processed/Image-42.ome.zarr")]),
        "Image", {"group-3-data": tmp_path})

    assert found is None


def test_record_on_an_unmounted_root_is_not_replaceable(tmp_path):
    helpers = load_helpers()
    record = image_record("project/.processed/Image-42.ome.zarr")

    found = helpers["find_unavailable_canonical_registration"](
        OmeroObject(42, [record]), "Image", {"group-3-data": tmp_path / "not-mounted"})

    assert (found.registration, found.replaceable) == (record, False)


@pytest.mark.parametrize("record", [
    image_record("project/.processed/Image-7.ome.zarr", object_id=7),
    Annotation(CANONICAL_SOURCE_NAMESPACE, {"sourceObjectType": "Image", "sourceObjectId": "42"}),
])
def test_record_of_another_object_or_without_location_is_not_touched(tmp_path, record):
    helpers = load_helpers()

    found = helpers["find_unavailable_canonical_registration"](
        OmeroObject(42, [record]), "Image", {"group-3-data": tmp_path})

    assert found is None


def test_record_escaping_its_root_is_not_replaceable(tmp_path):
    helpers = load_helpers()
    (tmp_path / "root").mkdir()
    record = image_record("../outside/.processed/Image-42.ome.zarr")

    found = helpers["find_unavailable_canonical_registration"](
        OmeroObject(42, [record]), "Image", {"group-3-data": tmp_path / "root"})

    assert (found.registration, found.replaceable) == (record, False)


def test_object_with_several_registrations_is_not_checked(tmp_path):
    helpers = load_helpers()
    records = [image_record("a/.processed/Image-42.ome.zarr"), image_record("b/.processed/Image-42.ome.zarr")]

    found = helpers["find_unavailable_canonical_registration"](
        OmeroObject(42, records), "Image", {"group-3-data": tmp_path})

    assert found is None


def test_stale_image_record_is_overwritten_without_comparing_pixels():
    helpers = load_helpers()
    helpers["get_canonical_source"] = lambda *_args: pytest.fail("the stale record is not compared")
    stale = image_record("project/.processed/Image-42.ome.zarr")
    updates = []
    source = SimpleNamespace(storage_root="group-3-data", relative_path="new/.processed/Image-42.ome.zarr",
                             to_annotation_values=lambda: {"relativePath": "new/.processed/Image-42.ome.zarr"})

    helpers["attach_canonical_source"](
        None, OmeroObject(42, [stale]), "Image", source,
        annotation_updater=lambda annotation, values: updates.append((annotation, values)),
        stale_registration=stale)

    assert updates == [(stale, {"relativePath": "new/.processed/Image-42.ome.zarr"})]


def test_stale_plate_record_is_overwritten_with_the_new_index():
    helpers = load_helpers()
    helpers["get_canonical_plate_source"] = lambda *_args: pytest.fail("the stale record is not compared")
    stale = plate_record("project/.processed/Plate-42.ome.zarr")
    updates = []
    source = SimpleNamespace(storage_root="group-3-data", relative_path="new/.processed/Plate-42.ome.zarr")

    helpers["attach_canonical_plate_source"](
        None, OmeroObject(42, [stale]), source,
        annotation_updater=lambda annotation, values: updates.append((annotation, values)),
        stale_registration=stale)

    assert updates == [(stale, {"index": "new/.processed/Plate-42.ome.zarr"})]


def define_unavailable_class(namespace):
    """Add the transfer script's UnavailableCanonical class to a namespace."""
    tree = ast.parse(TRANSFER_PATH.read_text(encoding="utf-8"))
    classes = [node for node in tree.body
               if isinstance(node, ast.ClassDef) and node.name == "UnavailableCanonical"]
    assert classes, "UnavailableCanonical is not defined in the transfer script"
    namespace.update({"Any": Any, "NamedTuple": NamedTuple})
    exec(compile(ast.Module(body=classes, type_ignores=[]), str(TRANSFER_PATH), "exec"), namespace)
    return namespace["UnavailableCanonical"]


NEW_SOURCE = SimpleNamespace(name="new canonical source")
STORAGE_ROOTS = {"group-3-data": Path("/storage/group-3-data")}


def run_with_missing_store(tmp_path, monkeypatch, kind, replaceable, reusable_path=None):
    monkeypatch.chdir(tmp_path)
    (tmp_path / "batch").mkdir()
    save, commands, _, _, selections, _ = load_save_as_zarr(
        tmp_path, shallow_reference=None, reusable_path=reusable_path)
    stale_record = object()
    unavailable = define_unavailable_class(save.__globals__)(stale_record, replaceable)
    checks = []
    promotions = []
    indexings = []

    def find_unavailable(*args):
        checks.append(args)
        return unavailable

    def record(calls):
        def create_source(*args, **kwargs):
            calls.append((args, kwargs))
            return NEW_SOURCE
        return create_source

    save.__globals__.update({
        "find_unavailable_canonical_registration": find_unavailable,
        f"promote_exported_{kind.lower()}_zarr": record(promotions),
        f"index_existing_{kind.lower()}_zarr": record(indexings),
    })
    stale_source = SimpleNamespace(interchange_profile="ngff-0.4-zarr-v2")
    result = save(SimpleNamespace(host="omero"), "session", ImageObject(), "batch", kind, "0.4",
                  canonical_source=stale_source, storage_roots=STORAGE_ROOTS, shallow_zarr_storage=True)
    return SimpleNamespace(result=result, commands=commands, promotions=promotions, indexings=indexings,
                           selections=selections, stale_record=stale_record, checks=checks)


@pytest.mark.parametrize("kind", ["Image", "Plate"])
def test_missing_store_is_exported_and_promoted_again_replacing_the_record(tmp_path, monkeypatch, kind):
    run = run_with_missing_store(tmp_path, monkeypatch, kind, replaceable=True)

    assert [check[1:] for check in run.checks] == [(kind, STORAGE_ROOTS)]
    assert len(run.commands) == 1 and f"{kind}:42" in run.commands[0]
    assert run.selections[0][1] is None, "the stale record must not be offered for reuse"
    assert len(run.promotions) == 1
    assert run.promotions[0][1]["stale_registration"] is run.stale_record
    assert run.result[0] is NEW_SOURCE, "the new promotion, not the stale record, enters the input snapshot"


def reusable_zarr(tmp_path):
    reusable = tmp_path / "legacy.zarr"
    reusable.mkdir()
    (reusable / ".zgroup").write_text(json.dumps({"zarr_format": 2}))
    return reusable


@pytest.mark.parametrize("kind", ["Image", "Plate"])
def test_missing_store_with_a_reusable_zarr_is_indexed_replacing_the_record(tmp_path, monkeypatch, kind):
    run = run_with_missing_store(tmp_path, monkeypatch, kind, replaceable=True,
                                 reusable_path=reusable_zarr(tmp_path))

    assert run.commands == []
    assert len(run.indexings) == 1
    assert run.indexings[0][1]["stale_registration"] is run.stale_record
    assert run.result[0] is NEW_SOURCE


@pytest.mark.parametrize("kind", ["Image", "Plate"])
def test_record_on_an_unmounted_root_is_not_replaced_by_indexing(tmp_path, monkeypatch, kind):
    run = run_with_missing_store(tmp_path, monkeypatch, kind, replaceable=False,
                                 reusable_path=reusable_zarr(tmp_path))

    assert run.indexings == []
    assert run.result[0] is None


@pytest.mark.parametrize("kind", ["Image", "Plate"])
def test_record_on_an_unmounted_root_keeps_results_full(tmp_path, monkeypatch, kind):
    run = run_with_missing_store(tmp_path, monkeypatch, kind, replaceable=False)

    assert len(run.commands) == 1
    assert run.promotions == []
    assert run.result[0] is None
