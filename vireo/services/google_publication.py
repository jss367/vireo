"""Review and deliver selected photos through the shared JPEG exporter."""

from __future__ import annotations

import sqlite3
import tempfile
import uuid
from collections import Counter
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING

from config import config_value
from export import (
    describe_export_files,
    export_metadata_selection,
    export_photos,
    normalize_max_size,
    normalize_metadata_fields,
    normalize_quality,
    preview_export,
)
from google_photos import GoogleError, GooglePhotos, Unconfirmed
from library_view import digest, positive
from services import folder_publication, library_actions
from services.photo_versions import export_version_options

if TYPE_CHECKING:
    from collections.abc import Callable, Iterator

    from db import Database
    from services.service_types import JsonDict

DESTINATION = "Google Photos"


def album_title(value: object) -> str:
    if not isinstance(value, str) or not value.isprintable() or len(value) > 500:
        raise ValueError("Use an album name of up to 500 characters.")
    return value.strip()


def settings(body: JsonDict) -> JsonDict:
    if body.get("format", "jpg") != "jpg":
        raise ValueError("Choose JPEG to send photos to Google Photos.")
    template = body.get("naming_template", "{original}")
    if not isinstance(template, str) or not template or len(template) > 512 or "\0" in template:
        raise ValueError("Check the export naming template.")
    return dict(format="jpg", quality=normalize_quality(body.get("quality")),
                max_size=normalize_max_size(body.get("max_size")), naming_template=template,
                metadata_fields=normalize_metadata_fields(body.get("metadata_fields")))


@dataclass
class Plan:
    catalog: str
    connection: str
    profile: str
    email: str
    album: str
    options: JsonDict
    files: list[JsonDict]
    skipped: int

    def summary(self) -> JsonDict:
        counts = Counter(f["state"] for f in self.files)
        # Never return local staging paths, preview tokens or credentials.
        data = dict(account=self.email, album=self.album, new=counts["new"], changed=counts["changed"],
                    sent=counts["sent"], removed=counts["removed"], uncertain=counts["uncertain"], skipped=self.skipped,
                    metadata=export_metadata_selection(self.options["metadata_fields"])["description"],
                    gps=sum(f["has_coordinates"] for f in self.files) if "location" in self.options["metadata_fields"] else 0,
                    quality=self.options["quality"], max_size=self.options["max_size"],
                    automatic=len(self.options.get("automatic_ids", [])))
        samples: dict[str, list[str]] = {state: [] for state in ("new", "changed", "uncertain", "sent", "removed")}
        gps = dict.fromkeys(samples, 0)
        for item in self.files:
            bucket = samples[item["state"]]
            if len(bucket) < 50:
                bucket.append(item["filename"])
            if item["has_coordinates"] and "location" in self.options["metadata_fields"]:
                gps[item["state"]] += 1
        return {**data, "revision": digest([self.catalog, self.connection, self.files, data]),
                "filenames": samples, "gps_by_state": gps}


def prepare(db: Database, google: GooglePhotos, media: str, request: JsonDict) -> Plan:
    account = google.read()
    if not account.get("connection"):
        raise GoogleError("Connect Google Photos in Settings → Integrations.")
    body = dict(request)
    library_actions.bind(db, body, "export")
    folder_publication.restrict(body)
    raw = body.get("photo_ids")
    if not isinstance(raw, list) or not raw:
        raise ValueError("Select at least one photo.")
    ids = list(dict.fromkeys(positive(pid) for pid in raw))
    if set(ids) != set(db.photo_visibility.visible_photo_ids(ids)):
        raise ValueError("Selection changed. Review the photos again.")
    title = album_title(body.get("album", ""))
    options = settings(body)
    options.update(export_version_options(db, ids, body, media))
    options.update(folder_publication.overrides(db, body, media))
    options.update(vireo_dir=media, working_copy_max_size=config_value(db.effective_config(), "working_copy_max_size"))
    with tempfile.TemporaryDirectory() as directory:
        preview = preview_export(db, ids, directory, options)
        files = describe_export_files(db, preview["files"], options["metadata_fields"], options.get("recipe_overrides"))
    previous = db.photo_exports.deliveries(DESTINATION, account["profile"], title, ids)
    for entry in files:
        pid = entry["photo_id"]
        entry["filename"] = Path(entry.pop("path")).name
        entry["key"] = digest([entry["content_key"], options["quality"], options["max_size"],
                               sorted(options["metadata_fields"]), body.get("version_id")])
        entry["state"] = state(previous.get(pid, []), entry["key"])
        if "comparison" in body:
            entry["history"] = digest(previous.get(pid, []))
    return Plan(db.library.catalog(), account["connection"], account["profile"], account["email"],
                title, options, files, len(ids) - len(files))


def state(previous: list[JsonDict], key: str) -> str:
    if any(p["status"] == "uploaded" and p["key"] == key for p in previous):
        return "sent"
    if any(p["status"] == "unconfirmed" for p in previous):
        return "uncertain"
    return "changed" if previous else "new"


def _stage(db: Database, plan: Plan, entry: JsonDict, folder: str) -> Path:
    pid = entry["photo_id"]
    options = dict(plan.options, naming_template="{original}", record_history=False, collect_files=True)
    # Stage only one frame at a time. The upload name comes from the full
    # selection, so sequence numbers and filename collisions are preserved.
    preview = preview_export(db, [pid], folder, options)
    if not preview["files"]:
        raise ValueError("Source unavailable. Connect the drive and try again.")
    options["expected_content"] = {pid: (preview["files"][0]["path"], entry["content_key"])}
    result = export_photos(db, options["vireo_dir"], [pid], folder, options)
    if result["exported"] != 1 or result.get("errors"):
        raise ValueError("Could not render the reviewed JPEG. Check the original, edit and metadata tools.")
    return Path(result["files"][0])


def _send(db: Database, google: GooglePhotos, plan: Plan, entry: JsonDict, album_id: str,
          operation: str, checkpoint: Callable[[], None], eligible: Callable[[int], bool] | None) -> bool:
    pid = entry["photo_id"]
    with tempfile.TemporaryDirectory() as directory:
        path = _stage(db, plan, entry, directory)
        checkpoint()
        if eligible and not eligible(pid):
            return False
        token = google.upload(plan.connection, path)
    checkpoint()
    if eligible and not eligible(pid):
        return False
    access = google.token(plan.connection)
    details = dict(profile=plan.profile, album=plan.album, album_id=album_id, key=entry["key"],
                   filename=entry["filename"], automatic=pid in plan.options.get("automatic_ids", []),
                   metadata_fields=plan.options["metadata_fields"], quality=plan.options["quality"],
                   max_size=plan.options["max_size"], version=plan.options.get("export_version"))
    # Recording uncertainty before batchCreate makes a crash or lost response
    # safe. The bytes-only upload token cannot itself create a library item.
    with db.transaction():
        db.photo_exports.publish(operation, DESTINATION, datetime.now(UTC).isoformat(), [
            dict(photo_id=pid, status="unconfirmed", details=details),
        ])
    try:
        remote = google.create(access, album_id, token, entry["filename"])
    except Unconfirmed:
        raise
    except GoogleError:
        with db.transaction():
            db.photo_exports.outcome(operation, pid, "failed")
        raise
    with db.transaction():
        db.photo_exports.outcome(operation, pid, "uploaded", {"media_id": remote})
    return True


class _Queue:
    """Hold the installation-wide delivery slot, but never while parked on a pause."""

    def __init__(self, google: GooglePhotos, checkpoint: Callable[[], None],
                 paused: Callable[[], bool] | None) -> None:
        self.google, self.checkpoint, self.paused = google, checkpoint, paused
        self.held = False
        self.pauses = 0

    def acquire(self) -> None:
        while not self.google.delivery.acquire(timeout=0.25):
            self.checkpoint()
        self.held = True

    def release(self) -> None:
        if self.held:
            self.held = False
            self.google.delivery.release()

    def wait(self) -> None:
        """Checkpoint; another upload may run while this one is paused."""
        if self.paused is None or not self.paused():
            self.checkpoint()
            return
        self.pauses += 1
        self.release()
        self.checkpoint()
        self.acquire()

    @contextmanager
    def hold(self) -> Iterator[_Queue]:
        self.acquire()
        try:
            yield self
        finally:
            self.release()


def deliver(db: Database, google: GooglePhotos, plan: Plan, *, changed: bool, checkpoint: Callable[[], None],
            progress: Callable[[int, int, str], None], eligible: Callable[[int], bool] | None = None,
            retry_uncertain: bool = False, restore: bool = False, paused: Callable[[], bool] | None = None) -> JsonDict:
    """Serialize album creation and recheck history after waiting for another upload.

    ``paused`` reports a pending pause. The delivery slot is released while
    this job is parked, and history is reread once it is reacquired.
    """
    operation = str(uuid.uuid4())
    sent = skipped = 0
    errors: list[str] = []
    queue = _Queue(google, checkpoint, paused)
    with queue.hold():
        queue.wait()
        allowed = {"new", "changed"} if changed else {"new"}
        if restore:
            allowed.add("removed")
        if retry_uncertain:
            allowed.add("uncertain")
        targets = [f for f in plan.files if f["state"] in allowed]
        previous: dict[int, list[JsonDict]] = {}
        seen = -1

        def refresh() -> None:
            nonlocal previous, seen
            google.current(plan.connection)
            if db.library.catalog() != plan.catalog:
                raise ValueError("The catalog changed. Review the photos again.")
            previous = db.photo_exports.deliveries(DESTINATION, plan.profile, plan.album,
                                                   [f["photo_id"] for f in targets])
            seen = queue.pauses

        def unchanged(entry: JsonDict) -> bool:
            """Another upload may have run while this job was parked without the slot."""
            if seen != queue.pauses:
                refresh()
            history = previous.get(entry["photo_id"], [])
            if "history" in entry:
                return digest(history) == entry["history"]
            return state(history, entry["key"]) == entry["state"]

        refresh()
        album_id = None
        for i, entry in enumerate(targets):
            queue.wait()
            pid, name = entry["photo_id"], entry["filename"]
            if (eligible and not eligible(pid)) or not unchanged(entry):
                skipped += 1
                continue
            progress(i, len(targets), name)
            if album_id is None:
                album_id = google.album(plan.connection, plan.album)

            def ready(photo: int, entry: JsonDict = entry) -> bool:
                return (not eligible or eligible(photo)) and unchanged(entry)

            try:
                if _send(db, google, plan, entry, album_id, operation, queue.wait, ready):
                    sent += 1
                else:
                    skipped += 1
            except (OSError, ValueError, sqlite3.Error) as exc:
                errors.append(f"{name} — {exc}")
                if isinstance(exc, (GoogleError, sqlite3.Error)):
                    break
            progress(i + 1, len(targets), name)
    return dict(ok=not errors, uploaded=sent, skipped=skipped, errors=errors, album=plan.album,
                summary=f"{sent} uploaded to Google Photos · {len(targets) - sent} not uploaded")
