"""Whether a photo that would not decode is damaged, or its drive was away.

A network share that drops in the middle of a read makes a healthy file fail
in every way a damaged one can: libraw reports a short read as an I/O error,
as corrupt data or as an unsupported format. The failure marker in
``repositories.working_copies`` stops previews and originals for a day, so
the code that sets it asks here first.
"""

import io
import logging
import os

import volume_reachability
from image_loader import NEAR_FULL_PREVIEW, RAW_EXTENSIONS, embedded_preview
from PIL import Image

log = logging.getLogger(__name__)


def decode_failure_is_lasting(path, expected_size=None):
    """Whether ``path``, which just failed to decode, will fail the same way again.

    A file on this computer's own disk is taken at its word. One on a drive
    that can disconnect is read again in full and decoded from memory, so the
    answer never rests on a broken read. Any image counts, as it does for
    ``image_loader.load_image``, the camera's embedded JPEG included. When
    the failure was a result that came out too small, pass the photo's
    (width, height) as ``expected_size``: only a full-size image counts then.

    Reads and decodes a whole original. Call it with no lock or open
    transaction held.
    """
    root, reachable = volume_reachability.photo_sources.check(path)
    if root is None or _is_system_drive(root):
        return True
    if not reachable:
        return False
    try:
        with open(path, "rb") as source:
            size = os.fstat(source.fileno()).st_size
            data = source.read()
    except OSError:
        log.info("Could not read %s again after a failed decode; not marked as unreadable", path, exc_info=True)
        return False
    if len(data) != size:
        return False
    decoded = _decoded_size(path, data)
    if decoded is None:
        return True
    if expected_size and all(expected_size):
        # Sorted, because either size may be turned on its side. Both edges
        # count: a preview cropped to another shape can match the long one.
        edges = zip(sorted(decoded), sorted(expected_size), strict=True)
        if any(edge < expected * NEAR_FULL_PREVIEW for edge, expected in edges):
            return True
    log.info("%s decodes after an earlier failed read; not marked as unreadable", path)
    return False


def _is_system_drive(root):
    """Whether a mount root is the drive Windows runs from, which cannot disconnect."""
    drive = os.environ.get("SYSTEMDRIVE", "")
    return bool(drive) and root.rstrip("/\\").upper() == drive.upper()


def _decoded_size(path, data):
    """The full (width, height) of an image in memory, or None if it will not decode."""
    if os.path.splitext(path)[1].lower() not in RAW_EXTENSIONS:
        try:
            with Image.open(io.BytesIO(data)) as image:
                image.load()
                return image.size
        except (OSError, SyntaxError, ValueError, Image.DecompressionBombError):
            return None

    import rawpy

    try:
        with rawpy.imread(io.BytesIO(data)) as raw:
            # Decoding at half size halves the sizes libraw reports.
            full_size = raw.sizes.width, raw.sizes.height
            preview = embedded_preview(raw)
            try:
                # Half size decodes every sensor value and skips the slow part.
                raw.postprocess(half_size=True, use_camera_wb=True)
            except (rawpy.LibRawError, rawpy.NotSupportedError, OSError, ValueError):
                return preview.size if preview is not None else None
            return full_size
    except (rawpy.LibRawError, rawpy.NotSupportedError, OSError, ValueError):
        return None
