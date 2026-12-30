"""Limits shared by the generated media caches on one volume."""

import os
import shutil
import threading
import time
from collections import OrderedDict

from config import config_value

MIB = 1024**2
GIB = 1024**3
STALE_SECONDS = 30 * 86400
RECENT_SECONDS = 3600


_reviews = OrderedDict()
_review_lock = threading.Lock()


def note_review(db, photo_id):
    # Background preview creation also advances last_access_at. Only a
    # foreground request should give a photo the extra review priority.
    with _review_lock:
        key = (db._db_path, photo_id)
        _reviews[key] = time.monotonic()
        _reviews.move_to_end(key)
        if len(_reviews) > 2048:
            _reviews.popitem(last=False)


def active_reviews(db):
    cutoff = time.monotonic() - RECENT_SECONDS
    with _review_lock:
        return {pid for (catalog, pid), stamp in _reviews.items()
                if catalog == db._db_path and stamp >= cutoff}


def shared_limit(settings):
    return int(config_value(settings, "media_cache_max_mb")) * MIB


def raw_limit(settings):
    # Keep room for a few live RAW decodes even with a full JPEG cache.
    return min(512 * MIB, shared_limit(settings) // 100)


def jpeg_limit(settings):
    return shared_limit(settings) - raw_limit(settings)


def reserve_bytes(usage):
    # Aim for 20 GiB on a workstation without exhausting small volumes.
    return min(20 * GIB, getattr(usage, "total", 0) // 20)


def shortage(root, needed=0, minimum=0, *, reclaimable=None):
    try:
        usage = shutil.disk_usage(root)
    except OSError:
        return 0
    if reclaimable is not None and needed + minimum > usage.free + reclaimable:
        # An impossible job must not empty the cache on its way to refusal.
        return 0
    return max(0, needed + max(minimum, reserve_bytes(usage)) - usage.free)


def priority(flag, edited, accessed, *, preview=False, reviewed=False):
    """Lower values go first. Keep recent interactive reads and deliberate edits."""
    age = time.time() - accessed
    if reviewed:
        return 4
    if edited or flag == "flagged":
        return 3
    if flag == "rejected":
        return 0
    if preview and age > STALE_SECONDS:
        return 1
    return 2


def same_volume(root, destination):
    try:
        return os.stat(root).st_dev == os.stat(destination).st_dev
    except OSError:
        return False


def preview_share(working, previews, excess, protected):
    """Merge both ordered inventories, stopping once the overage is covered."""
    import heapq

    candidates = (
        (rank, False, size) for rank, _, size, path, *_ in sorted(working)
        if path not in protected
    )
    images = ((row["rank"], True, row["bytes"]) for row in previews)
    trim = 0
    for _, is_preview, size in heapq.merge(candidates, images, key=lambda item: item[0]):
        if excess <= 0:
            break
        if is_preview:
            trim += size
        excess -= size
    return trim
