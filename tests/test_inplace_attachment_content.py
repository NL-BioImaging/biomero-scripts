"""An in-place result attachment must still serve the result's bytes.

An in-place attachment (``omero_upload.upload_ln_s``) stores a link to the
result's path; OMERO.server follows it whenever the file is read. Its
RawFileStore opens a missing path read-write, which creates an empty file
there and records size 0 in the database, so the attachment downloads as a
0 KB file (NL-BioImaging/biomero-scripts#137).
"""
import os
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from test_result_attachment_paths import load, source_image


RESULT_BYTES = b"II*\x00 segmentation mask"


class InPlaceFile:
    """An OriginalFile whose bytes OMERO reads from a linked path."""

    def __init__(self, target):
        self.target = target
        self.name = os.path.basename(target)
        self.size = os.path.getsize(target)

    def setName(self, value):
        self.name = value

    def save(self):
        pass


class InPlaceRepository:
    """upload_ln_s and RawFileStore, reduced to what the scripts rely on."""

    def __init__(self):
        self.files = []

    def link(self, _conn, file_path, **_kwargs):
        """Register a file in place, as create_file_annotation_inplace does."""
        original = InPlaceFile(os.path.abspath(file_path))
        self.files.append(original)
        return SimpleNamespace(_obj=object(), getFile=lambda: original)

    @staticmethod
    def read(original):
        """Read a file the way OMERO.server serves a download."""
        # RawFileBean opens a missing file "rw": RandomAccessFile creates it
        # empty, and closing the store saves the on-disk size.
        with open(original.target, "a+b") as stored:
            stored.seek(0)
            data = stored.read()
        original.size = len(data)
        return data


class Matches(list):
    """Source matches, indexable by position or looked up by result path."""

    def __init__(self, paths, images):
        super().__init__(images[min(index, len(images) - 1)]
                         for index, _ in enumerate(paths))
        self.by_path = dict(zip(paths, self))

    def get(self, path):
        return self.by_path.get(path)


@pytest.mark.parametrize("tracked", [True, False])
def test_attached_result_image_serves_its_bytes(tmp_path, tracked):
    result = tmp_path / "cells.tif"
    result.write_bytes(RESULT_BYTES)
    namespace = load()
    repository = InPlaceRepository()
    namespace["create_file_annotation_inplace"] = repository.link
    namespace["match_results_to_inputs"] = (
        lambda paths, inputs, *_originals: Matches(paths, inputs))
    images = [source_image()]
    conn = Mock()
    conn.getObjects.return_value = images
    client = Mock()
    client.getInput.return_value = "91"

    namespace["saveImagesToOmeroAsAttachments"](
        conn, str(tmp_path), client, wf_id="wf-123",
        input_images=images if tracked else None)

    [original] = repository.files
    images[0].linkAnnotation.assert_called_once()
    assert repository.read(original) == RESULT_BYTES
    assert original.size == len(RESULT_BYTES)
    assert original.name == "cells.wf-123.tif"
    assert sorted(path.name for path in tmp_path.iterdir()) == ["cells.tif"]
