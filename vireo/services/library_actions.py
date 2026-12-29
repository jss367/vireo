"""Pin action targets before a job and revalidate them at both handoffs."""

from __future__ import annotations

import json
import logging
import os
import secrets
import sqlite3
import time
from typing import TYPE_CHECKING, Any

from library_view import LibraryView, canonical, digest, positive
from services.library_views import ResolvedView, review_source, saved_reference

if TYPE_CHECKING:
    from db import Database
    from services.service_types import JsonDict
    from services.visual_scope import VisualScope


_CHANGED = "A photo or its storage changed. Preview again."


def _state(row: JsonDict, action: str) -> str:
    # A fixed review saves catalog membership only. Recheck the entire catalog
    # row, including storage transitions, without visiting each original twice.
    if action == "collection":
        return digest(row)
    try:
        stat = os.stat(os.path.join(row["path"], row["filename"]))
        file = [stat.st_size, stat.st_mtime_ns, stat.st_ino]
    except OSError:
        # A missing source can still be exported from a local working copy.
        # The normal job preflight decides which renditions are usable.
        file = None
    return digest([row, file])


def _selected(raw: object) -> list[int]:
    if not isinstance(raw, list) or not raw:
        raise ValueError("Select at least one photo")
    return list(dict.fromkeys(positive(pid) for pid in raw))


def preparation_token(db: Database, ids: list[int]) -> str:
    """Bind confirmation to the selected originals without reading them over the network."""
    return digest([db.library.catalog(), db.library.preparation_sources(ids)])


def _editor_context(action: str, config: JsonDict) -> JsonDict:
    """Separate settings the open editor can save from unrelated changes.

    The normal manifest still pins the entire configuration. A new preview
    after a save can only replace it in the editor for the same targets and
    otherwise identical settings.
    """
    other = dict(config)
    if action == "export":
        other.pop("export_presets", None)
        return {"other": digest(other)}
    pipeline = dict(config.get("pipeline", {}))
    other["pipeline"] = pipeline
    pipeline.pop("default_process_id", None)  # cleared if that process is deleted
    keys = ("sam2_variant", "dinov2_variant", "proxy_longest_edge")
    extraction = {key: pipeline.pop(key, None) for key in keys}
    return {"other": digest(other), "extraction": extraction}


def preview(db: Database, body: JsonDict, visual: VisualScope) -> JsonDict:
    view = ResolvedView(db, body, visual)
    action = body.get("action")
    if action not in ("process", "export", "collection", "rating", "flag", "color_label"):
        raise ValueError("Choose an action")
    repo = db.library
    rel = view.rel
    if "selection" in body:
        selection = _selected(body["selection"])
        rel = repo.relation([*view.rules, {"field": "photo_ids", "value": selection}], view.folder)
        if len(repo.identities(rel)) != len(selection):
            raise ValueError("Some selected photos left this view. Select again.")
    rows = repo.targets(rel)
    offline = sum(r["status"] not in ("ok", "partial") for r in rows)
    if action in ("process", "export"):
        rows = [r for r in rows if r["status"] in ("ok", "partial")]
    ids = [r["id"] for r in rows]
    owner = db.catalog_key
    blocked = action in ("process", "export") and repo.files_moving(rows)
    summary: JsonDict = dict(count=len(ids), offline=offline, blocked=blocked)
    if not ids or blocked:
        return summary
    definition: JsonDict = {"view": view.view.data}
    if view.saved:
        definition.update(saved_id=view.saved["id"], revision=view.saved["revision"])
    if "selection" in body:
        # A hand-picked subset is not the view, so it never stands in for it later.
        definition["selection"] = True
    version = body.get("version_id")
    if version is not None:
        if action != "export" or len(ids) != 1 or not isinstance(version, str):
            raise ValueError("Choose one photo to export a version")
        value = db.photo_versions.get(ids[0], version)
        if not value:
            raise ValueError("Version no longer exists")
        definition.update(version_id=version, version_revision=value["revision"])
    states = [(r["id"], _state(r, action)) for r in rows]
    token = secrets.token_urlsafe(24)
    config = db.effective_config() if owner else {}
    settings = digest(config) if owner else ""
    if action in ("process", "export"):
        summary["targets"] = digest([owner, action, definition, states])
        summary["context"] = _editor_context(action, config)
    receipt = digest([owner, action, definition, settings, states])
    with db.transaction():
        repo.save_manifest(
            dict(
                token=token,
                created=time.time(),
                owner=owner,
                definition=canonical(definition),
                settings=settings,
                digest=receipt,
                action=action,
            ),
            states,
        )
    return {**summary, "token": token, "digest": receipt}


def _pinned(
    db: Database, token: Any, action: str, *, worker: bool = False,
) -> tuple[JsonDict, dict[int, str], dict[int, JsonDict]]:
    """Check a preview against the catalog and return its header, saved states and current rows.

    This never opens an original, so it is safe under the writer lock.
    """
    if not isinstance(token, str):
        raise ValueError("Invalid preview")
    repo = db.library
    head, states = repo.manifest(token)
    if (
        head["action"] != action
        or not states
        or (not worker and (head["consumed"] or time.time() - head["created"] > 86400))
    ):
        raise ValueError("Preview expired or already used")
    definition = json.loads(head["definition"])
    saved_reference(db, definition)
    owner = head["owner"]
    if owner and (
        owner != db.catalog_key
        or head["settings"] != digest(db.effective_config())
    ):
        raise ValueError("Library settings changed. Preview again.")
    ids = list(states)
    if "version_id" in definition:
        version = db.photo_versions.get(ids[0], definition["version_id"])
        if not version or version["revision"] != definition["version_revision"]:
            raise ValueError("Selected version changed. Preview again.")
    rel = repo.relation([{"field": "photo_ids", "value": ids}])
    if len(repo.identities(rel)) != len(ids):
        raise ValueError("Photo membership changed. Preview again.")
    return head, states, {r["id"]: r for r in repo.targets(rel)}


def _check_states(rows: dict[int, JsonDict], states: dict[int, str], action: str) -> None:
    if {pid: _state(row, action) for pid, row in rows.items()} != states:
        raise ValueError(_CHANGED)


def verify(db: Database, token: Any, action: str, *, worker: bool = False) -> tuple[JsonDict, list[int]]:
    head, states, rows = _pinned(db, token, action, worker=worker)
    _check_states(rows, states, action)
    return head, list(states)


def materialize(db: Database, body: JsonDict) -> JsonDict:
    action = body.get("action")
    name = body.get("name")
    if action != "collection" or not isinstance(name, str) or not name.strip():
        raise ValueError("Name your collection")
    with db.transaction(immediate=True):
        head, ids = verify(db, body.get("token"), action)
        key = db.collections.add(name.strip(), canonical([{"field": "photo_ids", "value": ids}]))
        review = secrets.token_urlsafe(24)
        definition = json.loads(head["definition"])
        source = None
        if not definition.get("selection"):
            source = review_source(LibraryView.parse(definition["view"]), definition.get("saved_id"))
        db.library.save_review(key, review, ids, source, time.time())
        result = {"collection": key, "review": review}
        db.library.finish_manifest(head["token"])
    return result


def apply_batch(db: Database, body: JsonDict, action: str) -> list[int]:
    """Own validation, one history entry, sidecar work and token consumption together."""
    from services.photo_labels import PhotoLabelService
    from services.photo_review import PhotoReviewService

    if set(body) != {action, "library_manifest"}:
        raise ValueError("The preview already defines the targets")
    token = body["library_manifest"]
    # Originals can be on a slow network drive, so check the files before
    # taking the writer lock. Under the lock, only the catalog rows are reread.
    _, states, checked = _pinned(db, token, action)
    _check_states(checked, states, action)
    with db.transaction(immediate=True):
        head, states, rows = _pinned(db, token, action)
        if rows != checked:
            raise ValueError(_CHANGED)
        ids = list(states)
        review = PhotoReviewService(db)
        if action == "rating":
            updated = review.set_ratings(ids, body["rating"])
        elif action == "color_label":
            updated = PhotoLabelService(db).set_labels(ids, body["color_label"])
        else:
            updated = review.set_flags(ids, body["flag"])
        if updated != len(ids):
            raise ValueError("Selection changed. No changes saved.")
        db.library.finish_manifest(head["token"])
    return ids


def bind(db: Database, body: JsonDict, action: str, *, start: bool = False) -> None:
    """Expand a token only for its requested job, before the usual scope checks."""
    if "library_manifest" not in body:
        return
    head, ids = verify(db, body["library_manifest"], action)
    if set(body).intersection(
        {
            "photo_ids",
            "folder_ids",
            "source",
            "sources",
            "collection_id",
            "source_paths",
            "local_processing",
            "hash_duplicate_paths",
            "source_snapshot_id",
            "exclude_paths",
            "exclude_photo_ids",
            "expected_content",
            "repair_frames",
            "version_id",
            "version_revision",
        }
    ):
        raise ValueError("The preview already defines the targets")
    definition = json.loads(head["definition"])
    for key in ("version_id", "version_revision"):
        if key in definition:
            body[key] = definition[key]
    if start:
        if action == "process" and not isinstance(body.get("expected_run"), dict):
            raise ValueError("Review the process plan before starting")
        if action == "export":
            approved = json.loads(head["preflight"] or "{}")
            if approved.get("options") != digest(body):
                raise ValueError("Run the export preflight again")
            body["expected_content"] = approved["files"]
    body["photo_ids"] = ids


def approve_export(db: Database, body: JsonDict, files: list[JsonDict]) -> None:
    content = {str(f["photo_id"]): [f["path"], f["content_key"]] for f in files}
    if len(content) != len(body["photo_ids"]):
        raise ValueError("Some originals cannot be exported. Refine the view and preview again.")
    options = digest({k: v for k, v in body.items() if k != "photo_ids"})
    with db.transaction():
        db.library.set_preflight(
            body["library_manifest"],
            canonical(
                dict(
                    options=options,
                    files={k: dict(path=p, content_key=c) for k, (p, c) in content.items()},
                )
            ),
        )


def release(path: str, token: str) -> None:
    """Cleanup for jobs canceled before the worker ever ran."""
    from db import Database

    try:
        with Database(path, initialize_schema=False) as db, db.transaction():
            db.library.finish_manifest(token)
    except (sqlite3.Error, OSError):
        logging.getLogger(__name__).exception("Could not release a canceled library preview")


def guard_job(db: Database, path: str, token: str, action: str, work: Any) -> Any:
    """Keep queued jobs pinned to their original owner and release the receipt on completion."""
    from db import Database

    owner = db.catalog_key
    with db.transaction():
        db.library.consume(token, time.time())

    def run(job: Any) -> JsonDict:
        with Database(path, initialize_schema=False) as worker:
            worker.verify_catalog_key(owner)
            try:
                verify(worker, token, action, worker=True)
                return work(job)
            finally:
                with worker.transaction():
                    worker.library.finish_manifest(token)

    return run
