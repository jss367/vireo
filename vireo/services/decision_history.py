"""One reversible edit for one species replacement, group Apply or highlight choice."""

from __future__ import annotations

import hashlib
import json
import sqlite3
from contextlib import contextmanager
from typing import TYPE_CHECKING, Any

from repositories.subject_observations import SubjectKeywordConflict
from services import keyword_tagging
from services.identity_alternatives import reconcile_keyword_intents

if TYPE_CHECKING:
    from collections.abc import Iterator, Sequence

    from db import Database
    from repositories.decision_history import State

REPLACE = "prediction_replacement"
GROUP = "prediction_group"
HIGHLIGHT = "highlight_choice"
ACTIONS = frozenset({REPLACE, GROUP, HIGHLIGHT})


class Conflict(RuntimeError):
    """A temporarily unavailable photo prevents replay."""


class Superseded(RuntimeError):
    """The recorded rows can no longer be replayed as one decision."""


def _fingerprint(state: State) -> str:
    # Highlight rankings are shared across workspaces. An intervening choice
    # could contradict an edge we would restore, even on a different photo.
    return hashlib.sha256(json.dumps(state, sort_keys=True).encode()).hexdigest()


def _changed(before: State, after: State) -> tuple[State, State]:
    """Only persist and replay the changed keys, including deleted rows."""
    old: State = {}
    new: State = {}
    for pid in before.keys() | after.keys():
        left, right = before.get(pid, {}), after.get(pid, {})
        keys = {k for k in left.keys() | right.keys() if not _matches(k, left.get(k), right.get(k))}
        if keys:
            old[pid] = {k: left[k] for k in keys if k in left}
            new[pid] = {k: right[k] for k in keys if k in right}
    return old, new


def _record(
    db: Database, action: str, description: str, before: State, after: State,
    *, species: str | None = None, source: str | None = None, reason: str | None = None,
) -> None:
    old, new = _changed(before, after)
    if not old:
        return
    metadata: dict[str, Any] = {"photos": sorted(old)}
    if species is not None:
        metadata.update(species=species, before=_fingerprint(before), after=_fingerprint(after))

    # A prediction rowid may be reused after analysis. Stamp only rows this
    # edit actually changed, while both snapshots still refer to the same rows.
    ids = [row["prediction_id"] for rows in old.values() for key, row in rows.items() if key.startswith("review:")]
    if ids:
        db.edit_history.ensure_prediction_instances(ids)
        statuses = json.loads(db.edit_history.prediction_status_state(ids))
        for pid, rows in old.items():
            for key, row in rows.items():
                if key.startswith("review:"):
                    token = statuses[str(row["prediction_id"])]["identity"]["prediction_instance_id"]
                    row["instance_id"] = new[pid][key]["instance_id"] = token

    # Use the normal attribution history so keeper deletion and remapping
    # update the saved notes in exactly the same way as standalone flags.
    flags = [pid for pid in old if "flag" in old[pid]]
    prior = {pid: note for pid in flags if (note := old[pid]["flag"].pop("note")) is not None}
    current = {pid: note for pid in flags if (note := new[pid]["flag"].pop("note")) is not None}
    items = [
        {"photo_id": pid, "old_value": json.dumps(old[pid]), "new_value": json.dumps(new[pid])}
        for pid in sorted(old)
    ]
    edit_id = db.record_edit(
        action, description, json.dumps(metadata), items, is_batch=len(items) > 1, source=source, reason=reason,
    )
    if flags:
        db.photo_review.record_flag_attribution_history(edit_id, flags, prior, current)


@contextmanager
def highlight(
    db: Database, species: str, description: str, *, source: str | None = None, reason: str | None = None,
) -> Iterator[None]:
    """Keep the order, notes and deleted comparisons in the same commit."""
    with db.transaction(immediate=True):
        species = db.keyword_taxa.resolve_species_display(species)
        repo = db.edit_history.decisions
        before = repo.curation(species=species)
        yield
        _record(db, HIGHLIGHT, f'{description} for "{species}"', before, repo.curation(species=species),
                species=species, source=source, reason=reason)


def _snapshot(db: Database, action: str, ids: Sequence[int], flags: Sequence[int]) -> State:
    repo = db.edit_history.decisions
    state = repo.photo_state(ids)
    if action == REPLACE:
        for pid, rows in repo.curation(photo_ids=ids).items():
            state[pid].update(rows)
    if flags:
        notes = db.photo_review.flag_attributions(flags)
        for pid, row in db.photos.flags_ratings_and_eyes(flags).items():
            state[pid]["flag"] = {"value": row["flag"] or "none", "note": notes.get(pid)}
    return state


@contextmanager
def prediction(
    db: Database, action: str, ids: Sequence[int], description: str, *, flags: Sequence[int] = (),
) -> Iterator[None]:
    """Capture both sides under the caller's prediction decision lock."""
    before = _snapshot(db, action, ids, flags)
    yield
    _record(db, action, description, before, _snapshot(db, action, ids, flags))


def _restore_keyword(db: Database, pid: int, old: dict[str, Any] | None, new: dict[str, Any] | None) -> str | None:
    """Restore the exact association and return the spelling that needs sync."""
    if new is None:
        assert old is not None
        keyword_tagging.untag_photo(db, pid, old["keyword_id"])
        return old["name"]
    kid = new["keyword_id"]
    if db.keywords.name_of(kid) != new["name"]:
        raise Superseded
    if old is None:
        keyword_tagging.tag_photo(db, pid, kid)
    db.species_provenance.restore(pid, kid, new)
    return new["name"] if old is None else None


def _apply(db: Database, edit_id: int, old: State, new: State, *, undo: bool) -> bool:
    repo = db.edit_history.decisions
    additions = []
    flags_changed = False
    for pid in old:
        changed_names = []
        for key in old[pid].keys() | new[pid].keys():
            kind = key.partition(":")[0]
            prior = old[pid].get(key)
            target = new[pid].get(key)
            if kind == "flag":
                assert prior and target
                flags_changed |= prior["value"] != target["value"]
                db.photo_review.set_flag(pid, target["value"])
                db.queue_flag_change_if_enabled(pid, target["value"])
                db.photo_review.restore_flag_attribution_history(edit_id, pid, undo=undo)
            elif kind == "review":
                assert target
                repo.restore_review(target)
            elif kind == "keyword":
                name = _restore_keyword(db, pid, prior, target)
                if name:
                    changed_names.append(name)
            else:
                if prior:
                    repo.remove_curation(kind, prior)
                if target:
                    additions.append((kind, target))
        if changed_names:
            # Resolve aliases and in-flight sidecar writes against the whole
            # restored set, once the old and new species have both changed.
            reconcile_keyword_intents(db, pid, changed_names)
    # Remove the former owners first, including a preference that moved.
    for kind, row in additions:
        repo.insert_curation(kind, row)
    return flags_changed


def _note(row: dict[str, Any] | None) -> dict[str, Any] | None:
    # Republishing the same confirmation only changes its write timestamp.
    return {k: v for k, v in row.items() if k != "created_at"} if row else None


def _matches(key: str, row: dict[str, Any] | None, expected: dict[str, Any] | None) -> bool:
    if row and expected:
        if key == "flag":
            return row["value"] == expected["value"] and _note(row["note"]) == _note(expected["note"])
        if key.startswith("review:"):
            # Ordinary review Undo can re-stamp an otherwise identical row.
            return all(row[k] == v for k, v in expected.items() if k != "reviewed_at")
    return row == expected


def replay(db: Database, entry: dict[str, Any], items: Sequence[Any], *, undo: bool) -> None:
    """Validate the whole gesture before writing. The caller owns a savepoint."""
    metadata = json.loads(entry["new_value"])
    old = {i["photo_id"]: json.loads(i["old_value"]) for i in items}
    new = {i["photo_id"]: json.loads(i["new_value"]) for i in items}
    if undo:
        old, new = new, old
    if sorted(old) != metadata["photos"]:
        raise Superseded
    action = entry["action_type"]
    if action == HIGHLIGHT:
        current = db.edit_history.decisions.curation(species=metadata["species"])
        if _fingerprint(current) != metadata["after" if undo else "before"]:
            raise Superseded
    else:
        if len(db.photo_visibility.visible_photo_ids(old)) != len(old):
            raise Conflict("Restore workspace access to the affected photos before retrying this decision.")
        flags = [pid for pid in old if "flag" in old[pid]]
        if flags:
            notes = db.edit_history.decisions.flag_notes(entry["id"], undo=undo)
            for pid in flags:
                if pid not in notes:
                    raise Superseded
                old[pid]["flag"]["note"] = notes[pid]
        current = _snapshot(db, action, list(old), flags)
        for pid in old:
            for key in old[pid].keys() | new[pid].keys():
                if not _matches(key, current[pid].get(key), old[pid].get(key)):
                    raise Superseded
    # Only changed tags affect confirmed species in the pipeline caches.
    entry["species_photo_ids"] = [
        pid for pid in old if any(k.startswith("keyword:") for k in old[pid].keys() | new[pid].keys())
    ]
    try:
        entry["flags_changed"] = _apply(db, entry["id"], old, new, undo=undo)
    except SubjectKeywordConflict as exc:
        raise Superseded from exc
    except sqlite3.IntegrityError as exc:
        # A deleted endpoint or newly occupied preference invalidates the
        # snapshot. Other failures must leave the cursor intact for retry.
        if exc.sqlite_errorcode not in (
            sqlite3.SQLITE_CONSTRAINT_FOREIGNKEY, sqlite3.SQLITE_CONSTRAINT_PRIMARYKEY, sqlite3.SQLITE_CONSTRAINT_UNIQUE,
        ):
            raise
        raise Superseded from exc
