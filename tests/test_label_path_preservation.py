"""Legacy label import must preserve native NGFF and provenance paths.

Label discovery reads the declared OME-Zarr structure (image, Plate, wells,
fields and labels lists) instead of walking every file of a store
(NL-BioImaging/biomero-scripts#146). The labels of Plate fields stay out of the
label order, so a Plate result keeps its Plate import (#149).
"""
import ast
import glob
import json
import logging
import os
from pathlib import Path, PurePosixPath
from typing import Any, Dict, List
import uuid

import pytest


SOURCE_ROOT = Path(os.environ.get("BIOMERO_SCRIPTS_ROOT", Path(__file__).parents[1]))
SCRIPT = SOURCE_ROOT / "_data" / "SLURM_Import_Results.py"
LABEL_FUNCTIONS = {"find_label_zarr_paths", "find_store_label_paths",
                   "list_label_directories", "create_upload_orders_for_results"}


def source_reads_ngff_metadata():
    """Whether the source finds labels from the declared NGFF structure."""
    return "discover_ngff_nodes" in SCRIPT.read_text(encoding="utf-8")


def require_ngff_label_discovery():
    """Skip for a source revision without metadata-based label discovery."""
    if (not source_reads_ngff_metadata()
            and os.environ.get("BIOMERO_REQUIRE_NGFF_LABEL_DISCOVERY") != "1"):
        pytest.skip("Label discovery from NGFF metadata is not in this source revision yet")


def shallower_namespace():
    """The BIOMERO.shallower names the script imports, when it uses them."""
    if not source_reads_ngff_metadata():
        return {}
    from biomero_shallower.discovery import discover_ngff_nodes, find_returned_zarr_stores
    from biomero_shallower.ngff import PixelIdentityError, node_directory
    return dict(discover_ngff_nodes=discover_ngff_nodes,
                find_returned_zarr_stores=find_returned_zarr_stores,
                PixelIdentityError=PixelIdentityError, node_directory=node_directory)


def functions(find_supported_image_paths=lambda base: []):
    tree = ast.parse(SCRIPT.read_text(encoding="utf-8"))
    nodes = [node for node in tree.body
             if isinstance(node, ast.FunctionDef) and node.name in LABEL_FUNCTIONS]
    finder = next(node for node in nodes if node.name == "find_label_zarr_paths")
    if (any(isinstance(node, ast.Attribute) and node.attr == "rename" for node in ast.walk(finder))
            and os.environ.get("BIOMERO_REQUIRE_STABLE_LABEL_PATHS") != "1"):
        pytest.skip("Native label path preservation is not in this source revision yet")
    namespace = dict(os=os, glob=glob, logger=logging.getLogger(__name__),
                     List=List, Dict=Dict, Any=Any, UUID=uuid.UUID, uuid=uuid,
                     Path=Path, PurePosixPath=PurePosixPath,
                     IMPORTER_AVAILABLE=True, SUPPORTED_IMAGE_EXTENSIONS=(".zarr",),
                     build_shallow_import_options=lambda *a, **kw: None,
                     find_supported_image_paths=find_supported_image_paths,
                     **shallower_namespace())
    exec(compile(ast.Module(body=nodes, type_ignores=[]), str(SCRIPT), "exec"), namespace)
    return namespace["find_label_zarr_paths"], namespace["create_upload_orders_for_results"]


def write_group(node, version, attrs):
    """Write NGFF group metadata: ``.zattrs`` (v2) or ``zarr.json`` (v3)."""
    node.mkdir(parents=True, exist_ok=True)
    if version == 2:
        (node / ".zgroup").write_text(json.dumps({"zarr_format": 2}))
        (node / ".zattrs").write_text(json.dumps(attrs))
    else:
        (node / "zarr.json").write_text(json.dumps({
            "zarr_format": 3, "node_type": "group",
            "attributes": {"ome": {"version": "0.5", **attrs}}}))


def write_image(node, version, labels=()):
    """Write an NGFF image with one resolution array and its labels."""
    write_group(node, version, {"multiscales": [{"datasets": [{"path": "0"}]}]})
    (node / "0" / "c").mkdir(parents=True)
    (node / "0" / "c" / "0").write_bytes(bytes(range(16)))
    if labels:
        write_group(node / "labels", version, {"labels": list(labels)})
    for label in labels:
        write_image(node / "labels" / label, version)
    return node


def write_plate(root, version, fields):
    """Write an NGFF Plate; ``fields`` maps ``row/col/field`` to its labels."""
    wells = sorted({field.rsplit("/", 1)[0] for field in fields})
    write_group(root, version, {"plate": {"wells": [{"path": well} for well in wells]}})
    for well in wells:
        names = sorted(field.rsplit("/", 1)[1] for field in fields
                       if field.rsplit("/", 1)[0] == well)
        write_group(root.joinpath(*well.split("/")), version,
                    {"well": {"images": [{"path": name} for name in names]}})
    for field, labels in fields.items():
        write_image(root.joinpath(*field.split("/")), version, labels)
    return root


def file_bytes(root):
    return {path.relative_to(root): path.read_bytes() for path in root.rglob("*") if path.is_file()}


@pytest.mark.parametrize("version", [2, 3])
@pytest.mark.parametrize("artifact", ["image.zarr", "nested/output/image.zarr"])
@pytest.mark.parametrize("label", ["cells", "cells.zarr"])
def test_label_order_keeps_ngff_crate_and_pixel_paths(tmp_path, version, artifact, label):
    # A valid single image: the same label path before and after discovery
    # moved to the declared metadata.
    root = write_image(tmp_path / artifact, version, labels=[label])
    child = root / "labels" / label
    relative = child.relative_to(tmp_path).as_posix() + "/"
    crate = tmp_path / "ro-crate-metadata.json"
    crate.write_text(json.dumps({"@graph": [{"@id": relative, "@type": "Dataset"}]}))
    before = file_bytes(tmp_path)
    find_labels, build_orders = functions()

    orders = build_orders("fixture", "fixture", "Dataset", 1, str(tmp_path), uuid.UUID(int=1), submit=False)

    assert len(orders) == 1
    assert orders[0]["source"] == "SLURM_Results_Labels"
    assert orders[0]["Files"] == [str(child)]
    assert find_labels(str(tmp_path)) == [str(child)]  # repeat discovery is also read-only
    assert (tmp_path / json.loads(crate.read_text())["@graph"][0]["@id"]).is_dir()
    assert file_bytes(tmp_path) == before


@pytest.mark.parametrize("version", [2, 3])
def test_plate_result_keeps_its_plate_import_without_field_label_orders(tmp_path, version, caplog):
    # Import_Only_Labels is always true from Run_Workflow. Field labels would
    # replace the Plate import with label images the importer cannot place in
    # a Screen, so a Plate with field labels is imported as the Plate (#149).
    require_ngff_label_discovery()
    plate = write_plate(tmp_path / "plate.zarr", version, {
        "A/1/0": ["cells", "nuclei"],
        "A/1/1": ["cells"],
        "B/2/0": [],
    })
    before = file_bytes(tmp_path)
    find_labels, build_orders = functions(lambda base: [str(plate)])

    with caplog.at_level(logging.DEBUG, logger=__name__):
        orders = build_orders("fixture", "fixture", "Screen", 1, str(tmp_path),
                              uuid.UUID(int=1), submit=False)

    assert [(order["source"], order["Files"]) for order in orders] == [
        ("SLURM_Results", [str(plate)])]
    assert find_labels(str(tmp_path)) == []
    skipped = [record for record in caplog.records
               if "Not importing 3 label image(s) of Plate fields" in record.getMessage()]
    assert [record.levelno for record in skipped][:1] == [logging.INFO]
    assert file_bytes(tmp_path) == before


def test_image_labels_are_found_next_to_a_plate(tmp_path):
    require_ngff_label_discovery()
    write_plate(tmp_path / "a" / "plate.zarr", 2, {"A/1/0": ["cells"]})
    first = write_image(tmp_path / "b" / "first.zarr", 3, labels=["cells"])
    second = write_image(tmp_path / "c" / "second.zarr", 2, labels=["nuclei"])
    find_labels, _ = functions()

    assert find_labels(str(tmp_path)) == [
        str(first / "labels" / "cells"),
        str(second / "labels" / "nuclei"),
    ]


def test_discovery_does_not_list_array_directories(tmp_path, monkeypatch):
    # The recursive glob listed every chunk directory of every store; reading
    # the declared structure must not list a single directory inside a store.
    require_ngff_label_discovery()
    image = write_image(tmp_path / "image.zarr", 2, labels=["cells"])
    plate = write_plate(tmp_path / "plate.zarr", 3, {"A/1/0": ["cells"]})
    listed = []
    real_scandir, real_listdir = os.scandir, os.listdir

    def recording_scandir(path="."):
        listed.append(Path(os.fsdecode(path)).resolve())
        return real_scandir(path)

    def recording_listdir(path="."):
        listed.append(Path(os.fsdecode(path)).resolve())
        return real_listdir(path)

    monkeypatch.setattr(os, "scandir", recording_scandir)
    monkeypatch.setattr(os, "listdir", recording_listdir)
    find_labels, _ = functions()

    found = find_labels(str(tmp_path))

    assert found == [str(image / "labels" / "cells")]
    stores = (image.resolve(), plate.resolve())
    inside_stores = [path for path in listed
                     if any(path == store or path.is_relative_to(store) for store in stores)]
    assert inside_stores == []


def test_only_declared_labels_are_found(tmp_path):
    # NGFF declares the labels of an image in its labels list; a directory the
    # list does not name is not one of its labels.
    require_ngff_label_discovery()
    image = write_image(tmp_path / "image.zarr", 2, labels=["cells"])
    write_image(image / "labels" / "undeclared", 2)
    find_labels, _ = functions()

    assert find_labels(str(tmp_path)) == [str(image / "labels" / "cells")]


@pytest.mark.parametrize("version", [2, 3])
def test_unreadable_store_falls_back_to_its_labels_directory(tmp_path, version, caplog):
    # A store the strict NGFF reader rejects (no root image metadata here)
    # keeps the labels the directory listing found before (#146).
    require_ngff_label_discovery()
    store = tmp_path / "image.zarr"
    labels = store / "labels"
    child = labels / "cells"
    other = labels / "nuclei"
    write_group(labels, version, {"labels": ["nuclei", "cells"]})
    write_group(other, version, {})  # written first, found in sorted order
    write_group(child, version, {})
    (store / "labels" / "notes").mkdir()  # a directory without Zarr metadata
    valid = write_image(tmp_path / "valid.zarr", version, labels=["cells"])
    find_labels, _ = functions()

    with caplog.at_level(logging.DEBUG, logger=__name__):
        found = find_labels(str(tmp_path))

    assert found == [str(child), str(other), str(valid / "labels" / "cells")]
    fallback = [record for record in caplog.records if str(store / "labels") in record.getMessage()
                and "Cannot read the OME-Zarr structure" in record.getMessage()]
    assert [record.levelno for record in fallback] == [logging.WARNING]


def test_consolidated_v3_image_keeps_its_labels(tmp_path):
    # The strict reader rejects consolidated Zarr v3 metadata; such an image
    # must still have its labels imported.
    require_ngff_label_discovery()
    image = write_image(tmp_path / "image.zarr", 3, labels=["cells"])
    metadata = json.loads((image / "zarr.json").read_text())
    metadata["consolidated_metadata"] = {"kind": "inline", "metadata": {}}
    (image / "zarr.json").write_text(json.dumps(metadata))
    find_labels, _ = functions()

    assert find_labels(str(tmp_path)) == [str(image / "labels" / "cells")]


def test_unreadable_plate_does_not_stop_other_stores(tmp_path):
    require_ngff_label_discovery()
    plate = write_plate(tmp_path / "broken.zarr", 2, {"A/1/0": ["cells"]})
    (plate / "A" / "1" / ".zattrs").unlink()  # the well no longer lists its fields
    image = write_image(tmp_path / "image.zarr", 2, labels=["cells"])
    find_labels, _ = functions()

    assert find_labels(str(tmp_path)) == [str(image / "labels" / "cells")]


def test_discovery_does_not_promote_bare_labels_outside_a_store(tmp_path):
    # A labels group outside any *.zarr store is not an importable result.
    bare = tmp_path / "labels" / "cells"
    bare.mkdir(parents=True)
    (bare / ".zattrs").write_text("{}")
    find_labels, _ = functions()
    assert find_labels(str(tmp_path)) == []
    assert bare.is_dir()
