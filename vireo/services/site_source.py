"""The page, preview and background worker share one explicit photo source."""
from __future__ import annotations

import hashlib
import json
import os
import time
from typing import TYPE_CHECKING

from library_view import LibraryView, canonical, digest
from services.library_views import ResolvedView, saved_reference
from services.visual_scope import VisualScope

if TYPE_CHECKING:
    from db import Database
    from repositories.library_views import Relation
    from services.service_types import JsonDict


def sites(db: Database) -> list[JsonDict]:
    profiles = []
    for site in db.library.sites():
        settings = json.loads(site["settings"])
        settings.pop("published_photos", None)
        source = _current(db, json.loads(site["source"]), settings.pop("base_definition", None))
        profiles.append(dict(destination=site["destination"], source=source, settings=settings))
    for row in db.library.previous_sites():
        view = {"version": 1, "source": {"kind": "imported", "id": row["origin"]}}
        profiles.append(dict(destination=row["destination"], previous=row["name"] or "Unavailable source",
                             source={"catalog": db.library.catalog(), "view": view},
                             settings=json.loads(row["settings"])))
    return profiles


def _reference(source: JsonDict, saved: JsonDict) -> JsonDict:
    """Browse expands even an unmodified saved view for editing in the current tab."""
    if isinstance(source.get("view"), dict):
        def definition(raw: JsonDict) -> JsonDict:
            return {**raw, "catalog": source["catalog"], "choices": raw.get("choices", {})}
        if definition(source["view"]) == definition(json.loads(saved["definition"])):
            return {k: v for k, v in source.items() if k != "view"}
    return source


def _current(db: Database, source: JsonDict, base: str | None) -> JsonDict:
    if "saved_id" not in source:
        return source
    try:
        saved = db.library.saved(source["saved_id"])
    except (ValueError, TypeError):
        return source
    if saved["deleted"]:
        return source
    source = _reference(source, saved)
    # Temporary filters are an expanded definition. Never silently rebase them
    # after a rule change, including old profiles without a recorded base.
    if "view" in source and base != digest(saved["definition"]):
        return source
    return {**source, "revision": saved["revision"]}


def _identity(source: JsonDict) -> JsonDict:
    # The revision only validates a preview. Which photos may be dropped is
    # still guarded by the published_photos superset check.
    return {k: v for k, v in source.items() if k != "revision"} if isinstance(source, dict) else source


def protect_destination(db: Database, destination: str, source: JsonDict | None) -> None:
    path = os.path.realpath(destination)
    if source is None:
        if any(os.path.realpath(row["destination"]) == path for row in db.library.sites()):
            raise ValueError("Choose the saved site and preview its photo source before publishing.")
        return
    saved = saved_reference(db, source)
    if saved:
        source = _reference(source, saved)
    matches = [site for site in sites(db) if os.path.realpath(site["destination"]) == path]
    if matches and (len(matches) > 1 or _identity(source) != _identity(matches[0]["source"])):
        raise ValueError("This destination belongs to a different source. Choose its saved site or a new folder.")


def validate_publication(db: Database, source: JsonDict, options: JsonDict,
                         members: list[int], selected: set[int], prepared: bool) -> None:
    protect_destination(db, options["destination"], source)
    if not selected.issubset(members) or (not prepared and (
            not selected or (options["cover_id"] and options["cover_id"] not in selected))):
        raise ValueError("No eligible photos or the cover left this view. Refresh the preview.")
    if not selected:
        return
    for site in db.library.sites():
        if os.path.realpath(site["destination"]) == os.path.realpath(options["destination"]):
            previous = json.loads(site["settings"]).get("published_photos", [])
            if not selected.issuperset(previous):
                raise ValueError("Earlier photos could remain accessible by link. Publish to a fresh folder.")


def remember(db: Database, source: JsonDict | None, options: JsonDict, selected: set[int]) -> None:
    if source is not None:
        with db.transaction():
            settings = {**options, "published_photos": sorted(selected)}
            if "saved_id" in source:
                saved = db.library.saved(source["saved_id"])
                if saved["revision"] == source.get("revision"):
                    source = _reference(source, saved)
                    if "view" in source:
                        settings["base_definition"] = digest(saved["definition"])
            db.library.save_site(options["destination"], canonical(source), canonical(settings), time.time())


def _members(db: Database, source: JsonDict, relation: Relation | None) -> tuple[list[int], str]:
    stamp = hashlib.sha256(canonical([source, db.effective_config(), db.catalog_key]).encode())
    ids = []
    for row in db.library.publication_members(relation):
        ids.append(row[0])
        stamp.update(canonical(list(row)).encode())
    return ids, stamp.hexdigest()


def resolve(db: Database, body: JsonDict, *, launch: bool = False) -> tuple[JsonDict, list[int] | None]:
    # An old client cannot consent to widening a previous selection.
    if "library_source" not in body:
        if db.library.origins():
            raise ValueError("Choose a view or explicitly select the full library before publishing.")
        return {}, None
    source = body["library_source"]
    if not isinstance(source, dict) or source.get("catalog") != db.library.catalog():
        raise ValueError("Reopen this view in the current library.")
    if source.get("invalidated"):
        raise ValueError("A photo in this site was removed or merged. Choose a new source and folder.")
    if "saved_id" in source and source.get("view") is not None and "revision" not in source:
        raise ValueError("Refresh the saved view before publishing.")
    with db.transaction():
        db.hold_read_snapshot()
        view = ResolvedView(db, source, VisualScope())
        ids, token = _members(db, source, view.rel)
        label = view.saved["name"] if view.saved else view.name
        if launch and (not ids or body.get("source_token") != token):
            raise ValueError("Source photos or settings changed. Refresh the preview.")
    return {"source_count": len(ids), "source_name": label, "source_token": token}, ids


def view_rules(db: Database, body: JsonDict) -> list[JsonDict]:
    """The rules of a source ``resolve`` accepted, empty for a whole library without one."""
    source = body.get("library_source")
    if source is None:
        return []
    raw = source.get("view")
    if raw is None:
        saved = saved_reference(db, source)
        raw = json.loads(saved["definition"]) if saved else {"version": 1, "source": {"kind": "library"}}
    return LibraryView.parse(raw).rules()


def bind(db: Database, ids: list[int] | None, *, launch: JsonDict | None = None) -> None:
    if ids is not None:
        with db.transaction():
            db.library.bind_targets(db.catalog_key, ids)
            if launch is not None:
                # Recheck only the frozen members. Later imports belong to the next run.
                _, token = _members(db, launch["library_source"], None)
                if token != launch["source_token"]:
                    raise ValueError("Source photos changed while queued. Refresh the preview.")
