"""Pin action targets before a job and revalidate them at both handoffs."""

from __future__ import annotations

import json
import logging
import os
import secrets
import sqlite3
import time
from typing import TYPE_CHECKING, Any

from library_view import canonical, digest, positive
from services.library_views import ResolvedView, saved_reference

if TYPE_CHECKING:
    from db import Database
    from services.service_types import JsonDict
    from services.visual_scope import VisualScope


def _state(row: JsonDict) -> str:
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


def preview(db: Database, body: JsonDict, visual: VisualScope) -> JsonDict:
    view = ResolvedView(db, body, visual)
    action = body.get("action")
    if action not in ("process", "export", "collection", "working-set", "rating", "flag"):
        raise ValueError("Choose an action")
    repo = db.library
    rel = view.rel
    if "selection" in body:
        selection = _selected(body["selection"])
        rel = repo.relation(view.ws, [*view.rules, {"field": "photo_ids", "value": selection}], view.folder)
        if len(repo.identities(rel)) != len(selection):
            raise ValueError("Some selected photos left this view. Select again.")
    rows = repo.targets(rel)
    offline = sum(r["status"] not in ("ok", "partial") for r in rows)
    if action in ("process", "export"):
        rows = [r for r in rows if r["status"] in ("ok", "partial")]
    ids = [r["id"] for r in rows]
    eligible = repo.relation(None, [{"field": "photo_ids", "value": ids}])
    owners = repo.owners(eligible) if ids else []
    active = db.require_workspace_id()
    # A compatibility context records history. The photo set stays explicit.
    projection = not any(w["id"] == active for w in owners)
    owner = active if action != "working-set" or not projection else None
    blocked = any(r["local_state"] or r["staged"] for r in rows)
    summary = dict(owners=owners, owner=owner, count=len(ids), offline=offline, blocked=blocked)
    if not ids or blocked or (action != "working-set" and owner is None):
        return summary
    definition: JsonDict = {"view": view.view.data, "project": projection}
    if view.saved:
        definition.update(saved_id=view.saved["id"], revision=view.saved["revision"])
    if action == "working-set":
        owner = None
    version = body.get("version_id")
    if version is not None:
        if action != "export" or len(ids) != 1 or not isinstance(version, str):
            raise ValueError("Choose one photo to export a version")
        value = db.photo_versions.get(ids[0], version)
        if not value:
            raise ValueError("Version no longer exists")
        definition.update(version_id=version, version_revision=value["revision"])
    states = [(r["id"], _state(r)) for r in rows]
    token = secrets.token_urlsafe(24)
    settings = digest(db.effective_config()) if owner else ""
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


def verify(db: Database, token: Any, action: str, *, worker: bool = False) -> tuple[JsonDict, list[int]]:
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
        owner != db.require_workspace_id()
        or (not worker and db.workspaces.most_recently_opened_id() != owner)
        or head["settings"] != digest(db.effective_config())
    ):
        raise ValueError("Workspace or settings changed. Preview again.")
    ids = list(states)
    if "version_id" in definition:
        version = db.photo_versions.get(ids[0], definition["version_id"])
        if not version or version["revision"] != definition["version_revision"]:
            raise ValueError("Selected version changed. Preview again.")
    source = definition["view"]["source"].get("id")
    for workspace in {source, None if definition.get("project") else owner}:
        rel = repo.relation(workspace, [{"field": "photo_ids", "value": ids}])
        if len(repo.identities(rel)) != len(ids):
            raise ValueError("Photo membership changed. Preview again.")
    if {r["id"]: _state(r) for r in repo.targets(rel)} != states:
        raise ValueError("A photo or its storage changed. Preview again.")
    return head, ids


def materialize(db: Database, body: JsonDict) -> JsonDict:
    action = body.get("action")
    name = body.get("name")
    if action not in ("working-set", "collection") or not isinstance(name, str) or not name.strip():
        raise ValueError("Name your working set or collection")
    with db.transaction(immediate=True):
        head, ids = verify(db, body.get("token"), action)
        if action == "working-set":
            if db.workspaces.id_for_name(name.strip()) is not None:
                raise ValueError("Workspace already exists")
            ws = db.create_workspace(name.strip())
            db.photo_visibility.grant(ws, ids)
            result = {"workspace": ws}
        else:
            key = db.collections.add(name.strip(), canonical([{"field": "photo_ids", "value": ids}]))
            review = secrets.token_urlsafe(24)
            db.library.save_review(key, review, ids)
            if json.loads(head["definition"]).get("project"):
                db.library.allow_edit_sync(db.require_workspace_id(), ids)
            result = {"collection": key, "review": review}
        db.library.finish_manifest(head["token"])
    return result


def apply_batch(db: Database, body: JsonDict, action: str) -> list[int]:
    """Own validation, one history entry, sidecar work and token consumption together."""
    from services.photo_review import PhotoReviewService

    if set(body) != {action, "library_manifest"}:
        raise ValueError("The preview already defines the targets")
    with db.transaction(immediate=True):
        head, ids = verify(db, body["library_manifest"], action)
        if json.loads(head["definition"]).get("project"):
            db.library.allow_edit_sync(db.require_workspace_id(), ids)
            db.library.bind_targets(db.require_workspace_id(), ids)
        review = PhotoReviewService(db)
        if action == "rating":
            updated = review.set_ratings(ids, body["rating"])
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
    if definition.get("project"):
        with db.transaction():
            db.library.bind_targets(db.require_workspace_id(), ids)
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

    owner = db.require_workspace_id()
    with db.transaction():
        db.library.consume(token, time.time())

    def run(job: Any) -> JsonDict:
        with Database(path, initialize_schema=False) as worker:
            worker.set_active_workspace(owner)
            try:
                verify(worker, token, action, worker=True)
                return work(job)
            finally:
                with worker.transaction():
                    worker.library.finish_manifest(token)

    return run
