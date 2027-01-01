"""Stage only expressly approved replacements for a separate website importer."""

import base64
import hashlib
import io
import json
from pathlib import Path

from app_paths import media_root
from artifact_flight import atomic_write_bytes
from representative_feedback import excluded, preferences
from representative_quality import render
from representative_review import entries, pending, verify_files, write


def destination(cache):
    return Path(media_root(cache)) / "website-updates"


def jpeg(db, cache, photo):
    with render(db, media_root(cache), photo["id"], photo["recipe"], 2400) as image, image.convert("RGB") as output:
        output.info.clear()
        buffer = io.BytesIO()
        output.save(buffer, "JPEG", quality=89, optimize=True)
    return buffer.getvalue()


def _check(db, cache, pair):
    pending(db, pair["key"], pair["token"], "approved")
    verify_files(db, cache, pair, approved=True)
    entry = entries(db, species=pair["species"]).get(pair["key"])
    if entry and excluded(preferences(db), entry):
        raise ValueError(f"{pair['species']} is excluded from the website.")
    if not entry or not entry["photos"] or entry["photos"][0]["id"] != pair["proposed"]["id"]:
        raise ValueError(f"{pair['species']} has changed. Review the current representative first.")


def stage(db, cache, items, checkpoint, begin_publish):
    """Publish one complete batch by rename. Interrupted work leaves the queue intact.

    ``begin_publish`` runs once every render is ready, just before the batch is
    written; it may raise to cancel. It never controls the database transaction.
    """
    pairs = [pending(db, key, token, "approved") for key, token in items]
    changes = []
    for pair in pairs:
        checkpoint()
        _check(db, cache, pair)
        photo = pair["proposed"]
        data = jpeg(db, cache, photo)
        changes.append(
            dict(
                species=pair["species"],
                previous=pair["current"]["id"],
                photo=photo["id"],
                jpeg=base64.b64encode(data).decode("ascii"),
            )
        )
    payload = {"format": "vireo-replacements-1", "changes": changes}
    encoded = json.dumps(payload, separators=(",", ":")).encode()
    path = destination(cache) / (hashlib.sha256(encoded).hexdigest() + ".json")
    checkpoint()
    begin_publish()
    with db.transaction(immediate=True):
        for pair in pairs:
            _check(db, cache, pair)
            write(db, "approved." + pair["key"], None)
        atomic_write_bytes(encoded, str(path))
        write(db, "staged", {"path": str(path), "count": len(pairs)})
    return {"path": str(path), "count": len(pairs)}
