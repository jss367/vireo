"""Recognizing a JPEG that a photo editor exported.

A camera's JPEG and an editor's export both sit beside the RAW under the same
name with the same capture time. Editors name themselves in the EXIF
``Software`` tag, where a camera writes its firmware version.
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from typing import Any

_EDITOR_SOFTWARE = re.compile(
    r"\b(?:lightroom|photoshop|adobe camera raw|capture one|capture nx|nx studio"
    r"|dxo|darktable|rawtherapee|affinity photo|luminar|on1|topaz|gimp"
    r"|pixelmator|photomator|silkypix|acdsee|paintshop|digital photo professional)\b",
    re.IGNORECASE,
)


def is_editor_software(software: object) -> bool:
    """True when an EXIF ``Software`` value names a photo editor."""
    return isinstance(software, str) and _EDITOR_SOFTWARE.search(software) is not None


def is_edited_export(file_meta: Mapping[str, Any] | None) -> bool:
    """``is_editor_software`` for one file's grouped ExifTool metadata."""
    exif = (file_meta or {}).get("EXIF")
    return isinstance(exif, Mapping) and is_editor_software(exif.get("Software"))
