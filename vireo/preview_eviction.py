"""Snapshot and revalidate ordinary and paired previews before eviction."""

import logging
import os

from media_budget import active_reviews, priority

log = logging.getLogger(__name__)


def _preview_entries(db):
    """Sort both preview families by review priority and recency."""
    entries = [
        {**dict(row), "filename": f"{row['photo_id']}_{row['size']}.jpg",
         "paired": False}
        for row in db.caches.preview_oldest_first()
    ]
    entries.extend({**dict(row), "paired": True}
                   for row in db.caches.paired_preview_oldest_first())
    active = active_reviews(db)
    preferences = db.caches.preview_preferences()
    for row in entries:
        flag, edited = preferences.get(row["photo_id"], ("none", False))
        accessed = row["last_access_at"]
        row["rank"] = (priority(flag, edited, accessed, preview=True, reviewed=row["photo_id"] in active), accessed)
    return sorted(entries, key=lambda row: row["rank"])


def _entry_path(preview_dir, row):
    return os.path.join(preview_dir, "paired" if row["paired"] else "",
                        row["filename"])


def _delete_preview_entries(db, rows):
    with db.transaction():
        db.caches.preview_delete_entries(
            [(r["photo_id"], r["size"]) for r in rows if not r["paired"]],
            [r["filename"] for r in rows if r["paired"]],
        )


def _current_preview_entry(db, row):
    if row["paired"]:
        return db.caches.paired_preview_get(row["filename"])
    return db.caches.preview_get(row["photo_id"], row["size"])


def _same_preview_entry(current, snapshot):
    return current is not None and all(
        current[key] == snapshot[key] for key in ("bytes", "last_access_at")
    )


def trim_previews(db, vireo_dir, total, max_bytes, entries, checkpoint=None):
    preview_dir = os.path.join(vireo_dir, "previews")
    removed = 0
    freed_bytes = 0
    for row in entries:
        if checkpoint:
            checkpoint()
        if total <= max_bytes:
            break
        path = _entry_path(preview_dir, row)
        if (os.path.basename(row["filename"]) != row["filename"]
                or not row["filename"].endswith(".jpg")
                or os.path.islink(preview_dir) or os.path.islink(os.path.dirname(path))):
            log.warning("Skipping preview outside the managed cache: %s", path)
            continue
        with db.transaction(immediate=True):
            current = _current_preview_entry(db, row)
            if current is None:
                # Another evictor already accounted for this candidate.
                total -= row["bytes"]
                continue
            if not _same_preview_entry(current, row):
                continue
            try:
                os.remove(path)
            except FileNotFoundError:
                os.stat(preview_dir)
            except OSError as e:
                log.warning("Failed to remove preview cache file %s: %s", path, e)
                if checkpoint is not None:
                    raise  # Background jobs must report failed quota enforcement.
                continue
            _delete_preview_entries(db, [row])
            total -= row["bytes"]
            freed_bytes += row["bytes"]
            removed += 1
    if removed:
        log.info("Preview cache eviction: removed %d entries, freed %.1f MB",
                 removed, freed_bytes / 1024 / 1024)
    return removed
