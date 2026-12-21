"""Bring existing photo sets into the library without changing their owners."""

from __future__ import annotations

import json
import re
import sqlite3
import time
from typing import TYPE_CHECKING

from library_view import LibraryView

if TYPE_CHECKING:
    from db import Database
    from services.service_types import JsonDict


def _suggest(db: Database, name: str) -> LibraryView | None:
    """A name is a hint only. The caller must prove membership equivalence."""
    text = " ".join(name.casefold().split())
    choices: JsonDict = {}
    if text not in {"default", "all", "all photos", "entire library"}:
        year = re.search(r"(?<!\w)([1-9][0-9]{3})(?!\w)", text)
        if year:
            choices["dates"] = {"id": year[1], "op": "under"}
            text = text[: year.start()] + " " + text[year.end() :]
        place = re.sub(r"\b(?:photos|trip)\b", "", text).strip(" -–—,()")
        if place:
            matches = [r for r in db.library.places() if " ".join(r["name"].casefold().split()) == place]
            if len(matches) != 1:
                return None
            row = matches[0]
            key = "place:" + row["place_id"] if row["place_id"] else f"keyword:{row['id']}"
            choices["places"] = {"id": key, "op": "under"}
        if not choices:
            return None
    return LibraryView.parse({"version": 1, "source": {"kind": "library"}, "choices": choices})


def _save(db: Database, row: JsonDict, view: LibraryView, *, fixed: bool = False) -> int:
    repo = db.library
    saved = repo.list_saved()
    names = {s["name"].casefold() for s in saved}
    name = row["name"]
    if not fixed and name.casefold() in names:
        catalog = repo.catalog()
        for item in saved:
            if item["name"] != name or item["deleted"] or item["snapshot"]:
                continue
            if row["pinned_at"] and not item["pin_order"]:
                continue
            # Already saved in this catalog. Retain the user's group and revision.
            existing = json.loads(repo.saved(item["id"])["definition"])
            if existing.pop("catalog", catalog) != catalog:
                continue
            if not existing.get("choices"):
                existing.pop("choices", None)
            if existing == view.data:
                return item["id"]
    suffix = 1
    while name.casefold() in names:
        suffix += 1
        name = f"{row['name'][:110]} ({suffix})"
    snapshot = repo.individual_grants(row["id"]) if fixed else None
    pin = repo.next_pin() if row["pinned_at"] else None
    return repo.create(name, view.definition, time.time(), snapshot, group="Imported views", pin=pin)["id"]


def _convert(db: Database, row: JsonDict) -> None:
    repo = db.library
    ws = row["id"]
    membership = repo.membership_kind(ws)
    if membership == "empty":
        repo.record_transition(ws, "empty", None, None)
        return
    candidate = _suggest(db, row["name"]) if membership == "folders" else None
    if candidate and repo.same_members(ws, repo.relation(None, candidate.rules())):
        axes = candidate.data["choices"]
        if len(axes) < 2 and not row["pinned_at"]:
            repo.record_transition(ws, next(iter(axes), "library"), candidate.definition, None)
            return
        outcome = "live"
        view_id = _save(db, row, candidate)
    elif membership == "manual":
        outcome = "snapshot"
        view_id = _save(db, row, LibraryView.parse({"version": 1, "source": {"kind": "library"}}), fixed=True)
    else:
        # Keep changing folder memberships and mixed photo grants intact.
        # Never copy a million folder members into a static list.
        outcome = "linked"
        source = {"kind": "workspace", "id": ws}
        view_id = _save(db, row, LibraryView.parse({"version": 1, "source": source}))
    repo.record_transition(ws, outcome, None, view_id)


def advance(db: Database, catalog: object) -> bool:
    """A burst of thumbnail writes can invalidate successive read snapshots."""
    # Release the stale snapshot before waiting. Re-read the pending item
    # because a second window may have completed it during the pause.
    for delay in (0.025, 0.1, 0.4):
        try:
            return _step(db, catalog)
        except sqlite3.OperationalError as exc:
            if getattr(exc, "sqlite_errorcode", 0) & 0xFF not in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED):
                raise
        time.sleep(delay)
    return _step(db, catalog)


def _step(db: Database, catalog: object) -> bool:
    """Do the comparison without blocking writers. Rollback leaves the item pending."""
    with db.transaction():
        db.hold_read_snapshot()
        if catalog != db.library.catalog():
            raise ValueError("The catalog changed. Reopen the library.")
        pending = db.library.transitions(pending=True)
        if pending:
            _convert(db, pending[0])
        return len(pending) > 1


def previous_views(db: Database) -> list[JsonDict]:
    return [
        {
            "id": r["id"],
            "outcome": r["outcome"],
            "view_id": r["view_id"],
            "view": json.loads(r["definition"]) if r["definition"] else None,
        }
        for r in db.library.transitions()
    ]
