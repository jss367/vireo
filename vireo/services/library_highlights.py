"""Species choices in the Library viewer and on its grouped photo cards."""

from __future__ import annotations

from typing import TYPE_CHECKING

from library_view import digest, positive
from photo_payload import render_key_for_recipe
from services import decision_history, species_choices
from species_preference import Preferences

if TYPE_CHECKING:
    from db import Database
    from repositories.library_views import Relation
    from services.service_types import JsonDict

_ACTIONS = {
    "best": "Chose best photo",
    "add": "Added highlight",
    "remove": "Removed highlight",
    "up": "Reordered highlights",
    "down": "Reordered highlights",
}


def apply_covers(db: Database, rel: Relation, groups: list[JsonDict]) -> None:
    """Apply the photographer's choices before falling back to the SQL rating order."""
    if not groups:
        return
    rows: dict[str, list[JsonDict]] = {}
    for row in db.library.group_highlights(rel, [g["identity"] for g in groups]):
        rows.setdefault(row["identity"], []).append(dict(row))
    if not rows:
        return
    # Only load comparisons for species on this page with competing photos.
    competing = {r["species"] for bucket in rows.values() if len(bucket) > 1 for r in bucket}
    edges = db.species_choices.comparisons_by_species(competing) if competing else {}
    # Cards only show confirmed photos, but a comparison may chain through
    # any still-eligible highlight, such as a prediction-only one, as the
    # viewer and the Highlights page do.
    eligible = {name: species_choices.contenders_in_scope(db, name) for name in competing}
    for group in groups:
        choices = rows.get(group["identity"], [])
        visible = {r["photo_id"]: r for r in choices if r["in_view"]}
        if not visible:
            continue
        names = {r["species"] for r in choices}
        preferences = Preferences(c for name in names for c in edges.get(name, ()))
        through = {r["photo_id"] for r in choices}
        through.update(pid for name in names for pid in eligible.get(name, ()))
        order = preferences.rank(list(visible), through)
        winner = visible[order.order[0]]
        group.update(id=winner["photo_id"], folder_status=winner["status"],
                     highlight_count=len(visible), tied=order.tied)


def _choices(db: Database, rel: Relation, photo_id: int, species: str) -> JsonDict:
    # A saved view, including a snapshot or a visual search, can be much
    # larger than the species' short list. Only intersect the latter.
    canonical = db.keyword_taxa.resolve_species_display(species)
    candidates = species_choices.contenders_in_scope(db, canonical)
    prefs = Preferences(db.species_choices.comparisons(canonical))
    entire = prefs.rank(candidates, candidates)
    entry: JsonDict = {"species": species, "library": {"ids": entire.order, "leaders": entire.leaders}}
    if not rel.entire_library:
        members = db.library.highlight_members(rel, candidates)
        current = prefs.rank([pid for pid in candidates if pid in members], candidates)
        entry["view"] = {"ids": current.order, "leaders": current.leaders}
    entry["revision"] = digest([db.library.catalog(), photo_id, entry])
    # Give the viewer enough to show the order without fetching one
    # full photo-detail response per highlight.
    recipes = db.edits.get_photo_recipes(candidates)
    entry["photos"] = {
        pid: {"filename": name, "render_key": render_key_for_recipe(recipes.get(pid))}
        for pid, (_, name) in db.photos.get_filenames(candidates).items()
    }
    return entry


def viewer_choices(db: Database, rel: Relation, photo_id: int) -> list[JsonDict]:
    """Only offer the confirmed, non-suppressed identifications of this photo."""
    return [_choices(db, rel, photo_id, species)
            for species in db.species_curation.get_photo_life_list_species(photo_id)]


def change(db: Database, rel: Relation, body: JsonDict) -> JsonDict:
    """Validate the displayed order and change it under the caller's write lock."""
    pid = positive(body.get("photo_id"))
    species = body.get("species")
    action = body.get("action")
    target = body.get("target")
    if not isinstance(action, str) or action not in _ACTIONS or target not in ("view", "library"):
        raise ValueError("Choose a highlight action and where to compare photos.")
    db.library.details(rel, pid)
    if not isinstance(species, str) or species not in db.species_curation.get_photo_life_list_species(pid):
        raise ValueError("This photo is no longer eligible for that species.")
    entry = _choices(db, rel, pid, species)
    if entry["revision"] != body.get("revision_seen") or target not in entry:
        raise ValueError("The highlights changed. Reopen the photo to see their current order.")
    ids = entry[target]["ids"]
    scope = None
    if target == "view":
        # The selection is shared. Only comparisons are limited to a view.
        scope = species_choices.PhotoScope(rules=[{"field": "photo_ids", "value": [*ids, pid]}])
    with decision_history.highlight(db, species, _ACTIONS[action], source="user"):
        if action == "best":
            species_choices.choose_best(db, species, pid, scope=scope, source="user")
        elif action == "add" and pid not in ids:
            species_choices.add_highlight(db, species, pid, scope=scope, source="user")
        elif action == "remove" and pid in ids:
            species_choices.remove_highlight(db, species, pid)
        elif action in ("up", "down") and pid in ids:
            index = ids.index(pid) + (-1 if action == "up" else 1)
            if not 0 <= index < len(ids):
                raise ValueError("There is no adjacent highlight in that direction.")
            species_choices.move_highlight(db, species, pid, action, scope=scope,
                                           neighbor_id=ids[index], source="user")
        else:
            raise ValueError("That action is unavailable for this photo.")
    return _choices(db, rel, pid, species)
