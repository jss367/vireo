"""Finished website JPEGs, kept so that publishing again renders only what changed.

A render is named by a digest of everything that decides its pixels: the
original and its companion, what the renderer reads from the catalog, the edit,
the output settings and the version of the edit math. A photo whose digest has
no file is rendered. A lost or unreadable file costs one render.

The files outlive a publish that fails or is canceled. Storage counts them
with the other generated files and removes the ones no publish has used lately.
"""

import hashlib
import json
import logging
import os
import re
import shutil
from dataclasses import dataclass

from artifact_flight import atomic_write_bytes
from edit_recipe import recipe_to_json
from export import RENDER_COLUMNS
from image_edits import EDIT_MATH_VERSION
from local_masks import range_brush_refs, snapshot_path
from services.retained_cache import reader_guard

log = logging.getLogger(__name__)

FAMILY = "website"
#: Bump when publishing would write different pixels from the same inputs.
_VERSION = 1
#: Publishing needs room for the site itself, so a nearly full disk keeps nothing.
_MIN_FREE_BYTES = 2 * 1024**3
_NAME = re.compile(r"([0-9]+)_[0-9a-f]{64}\.render")


@dataclass(frozen=True)
class WebsiteRender:
    """One photo's full image and thumbnail as encoded JPEGs, with their pixel sizes."""

    image: bytes
    image_size: tuple[int, int]
    thumb: bytes
    thumb_size: tuple[int, int]


def _file_state(path):
    """The file's size and time, or None when it cannot be read.

    The device number is left out: a network volume gets a new one each time
    it is connected, which says nothing about its files.
    """
    try:
        stat = os.stat(path)
    except OSError:
        return None
    return [path, stat.st_size, stat.st_mtime_ns]


def _value(photo, key):
    try:
        return photo[key]
    except (KeyError, IndexError):
        return None


class WebsiteRenders:
    """The kept renders of one Vireo data folder, as one publish uses them."""

    def __init__(self, media_dir):
        self.media_dir = media_dir
        self.root = os.path.join(media_dir, "website-renders")
        self.reused = 0
        self.unsaved = 0

    def known_ids(self):
        """Photos with any kept render, current or not. Used only to estimate time."""
        try:
            with os.scandir(self.root) as entries:
                return {int(match[1]) for entry in entries if (match := _NAME.fullmatch(entry.name))}
        except OSError:
            return set()

    def key(self, photo, folder_path, recipe, exif_data, output):
        """A digest of the render's inputs, or None while the original cannot be read.

        The working copy is left out: it is made from the original, is only
        used when it is large enough for the output, and cache cleanup can
        drop it at any time.
        """
        original = _file_state(os.path.join(folder_path, photo["filename"])) if folder_path else None
        if original is None:
            return None
        companion = _value(photo, "companion_path")
        local = (recipe or {}).get("local")
        refs = sorted(range_brush_refs(local) | {(local.get("mask") or {}).get("ref") or ""}) if local else []
        # A missing mask turns the local edit off instead of failing the render.
        masks = [(ref, os.path.isfile(snapshot_path(self.media_dir, photo["id"], ref))) for ref in refs]
        state = [
            _VERSION, EDIT_MATH_VERSION, original,
            _file_state(os.path.join(folder_path, companion)) if companion else None,
            [_value(photo, column) for column in RENDER_COLUMNS],
            exif_data, recipe_to_json(recipe), masks, output,
        ]
        return hashlib.sha256(json.dumps(state, sort_keys=True, default=str).encode()).hexdigest()

    def _path(self, photo_id, key):
        return os.path.join(self.root, f"{photo_id}_{key}.render")

    def load(self, photo_id, key):
        """The kept render, or None when there is none or it is damaged."""
        path = self._path(photo_id, key)
        try:
            with reader_guard(FAMILY):
                with open(path, "rb") as handle:
                    header = json.loads(handle.readline())
                    body = handle.read()
                # Storage removes the least recently used files first.
                os.utime(path)
            if hashlib.sha256(body).hexdigest() != header["sha256"]:
                raise ValueError("The file does not match its checksum")
            split = header["image_bytes"]
            render = WebsiteRender(body[:split], tuple(header["image_size"]),
                                   body[split:], tuple(header["thumb_size"]))
        except FileNotFoundError:
            return None
        except (OSError, ValueError, KeyError, TypeError):
            log.warning("Could not reuse the website render of photo %s. Rendering it again.",
                        photo_id, exc_info=True)
            return None
        self.reused += 1
        return render

    def save(self, photo_id, key, render):
        """Keep a finished render. Publishing goes on when it cannot be kept."""
        body = render.image + render.thumb
        header = json.dumps({
            "image_bytes": len(render.image), "image_size": render.image_size,
            "thumb_size": render.thumb_size, "sha256": hashlib.sha256(body).hexdigest(),
        }).encode()
        try:
            os.makedirs(self.root, exist_ok=True)
            if shutil.disk_usage(self.root).free < _MIN_FREE_BYTES + len(body):
                self.unsaved += 1
                return
            atomic_write_bytes(header + b"\n" + body, self._path(photo_id, key))
        except OSError:
            self.unsaved += 1
            log.warning("Could not keep the website render of photo %s", photo_id, exc_info=True)

    def report(self):
        """What the publish reused, and how many photos it will have to render again."""
        return {"reused_images": self.reused, "unsaved_images": self.unsaved}
