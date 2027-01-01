"""Highlights and photo preferences.

The ``/api/highlights*`` routes back the Highlights page: the bucketed
per-species payload, one bucket's photo pages, confirming a photo's top
prediction, relabelling photos (with the curation migration that follows
the species), and saving a selection as a collection. ``/api/species-highlights*``
adds, removes and reorders a species' ordered highlight photos, and
``/api/photo-preferences`` sets or clears a species' representative (or,
for the legacy ``purpose=highlights``, an ordered highlight).
"""

from __future__ import annotations

import contextlib
import json
import re
from collections.abc import Callable
from dataclasses import dataclass, replace
from pathlib import Path
from typing import TYPE_CHECKING

import settings_source
from app_paths import media_root
from db import Database
from flask import Blueprint, jsonify, request
from highlights_payload import (
    UNDECIDED_STAT_FIELDS,
    UNIDENTIFIED_KEY,
    HighlightsQuery,
    TextMatch,
    apply_highlight_preferences,
    attach_species_taxonomy,
    bucket_best_score,
    build_highlights_payload,
    collect_highlight_buckets,
    highlight_card_page,
    is_other_section_key,
    normalize_highlight_confirmation_filter,
    ranked_highlight_cards,
    ranked_highlights,
    selected_species_photos,
    species_canonicalizer,
    split_undecided,
    workspace_card_payload,
)
from keyword_normalization import keyword_match_key, normalize_keyword_display
from photo_payload import attach_edit_recipes
from services import (
    decision_history,
    highlight_rankings,
    keyword_tagging,
    prediction_decisions,
    review_decisions,
    species_choices,
)
from services.library_views import ResolvedView
from services.pending_changes import queue_keyword_add, queue_keyword_remove
from services.species_choices import PhotoScope
from services.visual_scope import VisualScope, collection_rules_state
from species_memberships import photo_species_memberships
from web.background_jobs import JobLaunch, make_background_job
from web.photo_review import flag_provenance
from web.request_args import request_bool_arg
from web.species_best import scope_from

if TYPE_CHECKING:
    from sqlite3 import Row

    from flask import Response
    from flask.typing import ResponseReturnValue
    from repositories.catalog_read_cache import CatalogReadCache
    from services.service_types import ErrorResponse, JobDict, JsonDict, JsonError
    from web.web_types import AppConfig, GetDb, GetRunner, SuggestEdits


class _HighlightsRelabel:
    """One ``/api/highlights/relabel`` decision, run under the
    prediction-decision lock by ``_highlights_relabel_under_lock``.

    ``snapshot_curation()`` reads the curation the relabel moves before any
    write; ``rename_curation()``, ``retag_photos()`` and ``record_relabel_edit()``
    then write inside the caller's transaction.
    """

    def __init__(
        self, db: Database, photo_ids: list[int], species: str, top_predictions: dict[int, Row],
        from_species: str | None = None,
    ) -> None:
        self.db = db
        self.photo_ids = photo_ids
        self.species = species
        self.top_predictions = top_predictions
        # A relabel from one species bucket replaces only that species on a
        # photo that carries several; None relabels the photo's whole species.
        self.from_species = from_species
        self._canonicalize = species_canonicalizer(db)
        self._from_key = (
            _species_key(self._canonicalize, from_species)
            if from_species else None
        )
        self.ws_id = None
        self.predicted_species_by_pid = {}
        self.current_species_by_pid = {}
        self.pref_dst_taken = set()
        self.rep_dst_preexisting = set()
        self.rep_selected_order_by_pid_species = {}
        self.preference_renames = {}
        self.pref_prev_by_pid = {}
        self.pref_covered_by_pid_species = set()
        self.representative_renames = {}
        self.rep_prev_by_pid = {}
        self.choice_moves = {}
        self.items = []
        self.rejected_prediction_ids = []
        self.has_old_species = False

    def snapshot_curation(self) -> None:
        self._snapshot_predicted_species()
        self.ws_id = self.db.catalog_key
        # The per-photo snapshot reads chunk their IN lists: photo_ids has
        # no upstream cap (_parse_highlight_photo_ids just parses the list),
        # so a bulk relabel of >999 photos would otherwise blow
        # SQLITE_MAX_VARIABLE_NUMBER on legacy SQLite builds.
        self._snapshot_current_species()
        self._snapshot_destination_slots()
        self._snapshot_preferences()
        self._snapshot_representatives()

    def _snapshot_predicted_species(self) -> None:
        """Snapshot the top-prediction species per photo, keyed by
        keyword_match_key (SQLite's ASCII-only NOCASE fold). Used in
        ``_accept_curation_source``'s current_species-empty filter branch
        to accept only curation whose old species matches an active
        prediction — see the prediction-only relabel scenario in
        test_highlights_relabel_prediction_only_undo_restores_curation.
        keyword_match_key (not Python's str.lower()) matches
        add_keyword's SQLite dedupe, so `Éclair` vs `éclair` — which
        SQLite/add_keyword keep distinct — stay distinct here too;
        otherwise a stale curation row for one would fold onto the
        other on relabel.

        Track both the raw prediction label and its canonicalized form
        via ``resolve_species_display``: highlight buckets
        canonicalize hierarchy aliases through that resolver before
        saving (e.g. an unconfirmed prediction ``Desert Verdin`` is
        stored under its unique-taxon root ``Verdin``). Without the
        canonical key, ``_accept_curation_source`` would reject the
        saved ``Verdin`` highlight/representative row as stale when
        only the raw prediction key is in the set, leaving that
        curation stranded under the old bucket after relabel.
        """
        predicted_species_by_pid = self.predicted_species_by_pid
        for pid_pred, pred_row in self.top_predictions.items():
            pred_species = pred_row["species"] if pred_row else None
            if not pred_species:
                continue
            raw_key = keyword_match_key(pred_species)
            if raw_key:
                predicted_species_by_pid.setdefault(pid_pred, set()).add(raw_key)
            canonical = self.db.keyword_taxa.resolve_species_display(pred_species)
            if canonical and canonical != pred_species:
                canonical_key = keyword_match_key(canonical)
                if canonical_key:
                    predicted_species_by_pid.setdefault(pid_pred, set()).add(canonical_key)

    def _snapshot_current_species(self) -> None:
        """Snapshot each photo's current species-rank taxonomy keywords
        before the relabel touches them.

        The curation tables (species_highlights, photo_preferences,
        species_representatives) keep rows for species the photo no longer
        carries, since untag_photo clears none of them; relabeling B→C must
        not sweep a stale A row into an A→C rename. Species rank only,
        matching ``_retag_photo``'s removal query: genus/family keywords stay
        attached, so their curation must stay too. Read through
        get_species_keywords_for_photos so a hierarchy leaf (``Desert
        Verdin``) reads as the same-taxon root (``Verdin``) its curation is
        keyed under.
        """
        current_species_by_pid = self.current_species_by_pid
        for pid, names in self.db.photo_species.get_species_for_photos(
            self.photo_ids
        ).items():
            for name in names:
                if not self._is_source_species(name):
                    continue
                key = keyword_match_key(name)
                if key:
                    current_species_by_pid.setdefault(pid, set()).add(key)

    def _is_source_species(self, name: str) -> bool:
        """Whether the relabel replaces ``name``: always for a whole-photo
        relabel, and only the bucket's own species for a scoped one."""
        if self._from_key is None:
            return True
        return _species_key(self._canonicalize, name) == self._from_key

    def _names_target(self, name: str | None) -> bool:
        """Whether ``name`` is the species the relabel sets."""
        if not name:
            return False
        return _species_key(self._canonicalize, name) == _species_key(self._canonicalize, self.species)

    def _accept_curation_source(self, pid: int, old_species_name: str) -> bool:
        """Shared filter for the highlight, preference, and rep passes.

        With any current taxonomy keywords, only migrate curation for
        species the photo currently carries. Without any taxonomy —
        the prediction-only relabel path (``keyword_add`` instead of
        ``species_replace``) — only migrate curation whose species
        matches an active prediction on the photo. That preserves the
        legitimate prediction-species migration exercised by
        ``test_highlights_relabel_prediction_only_undo_restores_curation``
        while blocking stale curation rows for species that were
        tagged and later untagged.

        Keyed by keyword_match_key (see ``_snapshot_predicted_species``):
        SQLite's ASCII-only NOCASE keeps `Éclair` and `éclair` distinct as
        separate keyword rows, and str.lower() folds them together —
        which would let a stale `éclair` curation row migrate onto a
        photo still carrying `Éclair`.
        """
        old_key = keyword_match_key(old_species_name)
        if not old_key:
            return False
        current = self.current_species_by_pid.get(pid)
        if current:
            return old_key in current
        predicted = self.predicted_species_by_pid.get(pid) or set()
        return old_key in predicted

    def _snapshot_destination_slots(self) -> None:
        db = self.db
        species = self.species
        # Purposes that already have a row at (new_species, purpose) — for
        # any photo. rename_photo_preferences_species uses INSERT OR IGNORE,
        # so when the destination slot is already taken (either by this
        # photo or a different one), the relabel does not create a new
        # destination row for this photo and undo must not attempt to
        # delete it. Un-gating the old-species restore from a destination
        # row lookup lets undo recover representatives even when the
        # relabel collided with another photo holding the slot.
        self.pref_dst_taken = db.species_curation.preference_purposes_for_species(species)
        # Photos that already had a (species=<target>, photo_id) row in
        # species_representatives before the relabel.
        # species_curation.rename_representatives uses INSERT OR IGNORE, so
        # when the destination rep row is already present the relabel does
        # not create a new one and undo must not delete it. Applies to
        # both preference-covered moves (via pref_prev.rep_dst_existed in
        # _snapshot_preferences) and rep-only moves (via
        # rep_prev.dst_existed).
        self.rep_dst_preexisting.update(
            db.species_curation.representative_photo_ids_for_species(species, self.photo_ids)
        )
        # Snapshot the original selected_order for every existing
        # species_representatives row on the retagged photos. Undo restores
        # each row at its captured order rather than the fresh MAX+1 that
        # species_curation.set_global_representative would assign — so undoing a
        # relabel of a secondary representative does not promote it above
        # the pre-existing primary for that species.
        for row in db.species_curation.representative_rows_for_photos(self.photo_ids):
            self.rep_selected_order_by_pid_species[
                (row["photo_id"], row["species"])
            ] = row["selected_order"]

    def _snapshot_preferences(self) -> None:
        species = self.species
        for row in self.db.species_curation.preference_rows_for_photos(self.photo_ids):
            old_species_name = row["species"]
            if old_species_name == species:
                continue
            if not self._accept_curation_source(
                row["photo_id"], old_species_name
            ):
                continue
            self.preference_renames.setdefault(old_species_name, []).append(
                row["photo_id"]
            )
            self.pref_prev_by_pid.setdefault(row["photo_id"], []).append({
                "purpose": row["purpose"],
                "species": old_species_name,
                "dst_existed": row["purpose"] in self.pref_dst_taken,
                "rep_dst_existed": row["photo_id"] in self.rep_dst_preexisting,
                "rep_selected_order": self.rep_selected_order_by_pid_species.get(
                    (row["photo_id"], old_species_name)
                ),
            })
            self.pref_covered_by_pid_species.add(
                (row["photo_id"], old_species_name)
            )

    def _snapshot_representatives(self) -> None:
        """Find species representatives without matching library preferences.

        A catalog-wide ``species_representatives`` entry can exist without
        a matching ``photo_preferences`` row. The preference-rename pass
        would miss it, and the retag would strand the representative under
        the old species name — leaving both species without a
        representative. Query species_representatives directly and enqueue
        any rep-only moves the preference pass didn't already cover. The
        same current-species filter applies here (see
        ``_snapshot_current_species``).
        """
        species = self.species
        for row in self.db.species_curation.representative_rows_for_photos(self.photo_ids):
            old_species_name = row["species"]
            pid = row["photo_id"]
            if old_species_name == species:
                continue
            # The preference pass already queued this representative
            # for the same move and captured its state for undo.
            if (pid, old_species_name) in self.pref_covered_by_pid_species:
                continue
            if not self._accept_curation_source(pid, old_species_name):
                continue
            self.representative_renames.setdefault(old_species_name, []).append(pid)
            self.rep_prev_by_pid.setdefault(pid, []).append({
                "species": old_species_name,
                "dst_existed": pid in self.rep_dst_preexisting,
                "selected_order": self.rep_selected_order_by_pid_species.get(
                    (pid, old_species_name)
                ),
            })

    def adopt_stored_spelling(self, kid: int) -> None:
        """Use the stored spelling from here on: add_keyword applies the
        species casing convention, so it can differ from the request
        value, and the queued sidecar changes / curation renames /
        history payload must match the row actually tagged.
        """
        stored = self.db.keywords.name_of(kid)
        if stored:
            self.species = stored

    def retag_photos(self, kid: int) -> None:
        for pid in self.photo_ids:
            self._retag_photo(pid, kid)

    def _retag_photo(self, pid: int, kid: int) -> None:
        db = self.db
        pred = self.top_predictions.get(pid)
        if pred is not None and self._names_target(pred["species"]):
            # The guess is the species the user chose. Rejecting it would
            # record a miss for a prediction that was right.
            pred = None
        if pred is not None:
            review_decisions.update_prediction_status(db, pred["id"], "rejected")
            self.rejected_prediction_ids.append(pred["id"])

        # A scoped relabel keeps the photo's other species. It still lists
        # the target keyword when the photo already carries it, so undo
        # (which untags the new keyword, then retags these) keeps it.
        old_rows = [
            row for row in db.photo_species.species_rank_keywords_for_photo(pid)
            if row["id"] == kid or self._is_source_species(row["name"])
        ]
        old_primary = old_rows[0] if old_rows else None
        if old_primary is not None:
            self.has_old_species = True
        for old in old_rows:
            keyword_tagging.untag_photo(db, pid, old["id"], _record_history=True)
            # Compare by keyword id: SQLite's NOCASE is ASCII-only,
            # so `Éclair` and `éclair` live as distinct rows with
            # distinct ids, but Python `.lower()` folds them equal.
            # A name-based skip would suppress the remove for a
            # different SQLite row and leave the old spelling in
            # the sidecar after the next XMP sync (add_keyword
            # normalized `species` to the row it will tag, so `kid`
            # is authoritative).
            if old["id"] != kid:
                queue_keyword_remove(
                    db, pid, old["name"], workspace_id=self.ws_id,
                )

        keyword_tagging.tag_photo(db, pid, kid, source="manual")
        queue_keyword_add(db, pid, self.species, workspace_id=self.ws_id)
        self.items.append({
            "photo_id": pid,
            "old_value": self._history_old_value(pid, pred, old_primary, old_rows),
            "new_value": str(kid),
        })

    def _history_old_value(self, pid: int, pred: Row | None, old_primary: Row | None, old_rows: list[Row]) -> str:
        old_value = str(old_primary["id"]) if old_primary else ""
        old_keyword_ids = [old["id"] for old in old_rows]
        pref_prev = self.pref_prev_by_pid.get(pid) or []
        rep_prev = self.rep_prev_by_pid.get(pid) or []
        needs_payload = (
            pred is not None
            or len(old_keyword_ids) > 1
            or pref_prev
            or rep_prev
        )
        if needs_payload:
            old_payload = {
                "keyword_id": old_value,
                "keyword_ids": old_keyword_ids,
            }
            if pred is not None:
                old_payload.update({
                    "prediction_id": pred["id"],
                    "prediction_status": pred["status"],
                })
            if pref_prev or rep_prev:
                curation = {"pref_prev": pref_prev}
                if rep_prev:
                    curation["rep_prev"] = rep_prev
                if pid in self.choice_moves:
                    curation["choice_moves"] = self.choice_moves[pid]
                old_payload["curation"] = curation
            old_value = json.dumps(old_payload, sort_keys=True)
        return old_value

    def rename_curation(self) -> None:
        db = self.db
        species = self.species
        ws_id = self.ws_id
        assert ws_id is not None  # Set by preflight before any relabel writes.
        # A comparison can span a legacy preference and a standalone
        # representative. Move the whole group together before recording undo.
        for name in sorted(self.preference_renames.keys() | self.representative_renames.keys()):
            prefs = self.preference_renames.get(name, [])
            ids = [*prefs, *self.representative_renames.get(name, [])]
            _, moves = db.species_curation.relabel_representatives(name, species, ids)
            for pid, plan in moves.items():
                self.choice_moves.setdefault(pid, []).extend(plan)
            if prefs:
                db.species_curation.rename_workspace_preferences(
                    name, species, [(pid, ws_id) for pid in prefs],
                )

    def record_relabel_edit(self, kid: int) -> None:
        species = self.species
        action_type = (
            "species_replace"
            if self.has_old_species
            else "keyword_add"
        )
        if action_type == "species_replace" and self.from_species:
            desc = (
                f'Replaced "{self.from_species}" with "{species}" '
                f'on {len(self.photo_ids)} photos'
            )
        elif action_type == "species_replace":
            desc = f'Replaced species with "{species}" on {len(self.photo_ids)} photos'
        else:
            desc = f'Set species "{species}" on {len(self.photo_ids)} photos'
        self.db.record_edit(
            action_type,
            desc,
            str(kid),
            self.items,
            is_batch=len(self.items) > 1,
        )


def _species_key(canonicalize: Callable[[str], str | None], name: str) -> str:
    """The match key of ``name``'s canonical spelling, the identity Highlights
    buckets key on."""
    return keyword_match_key(canonicalize(name) or name)


def _parse_optional_species(body: JsonDict, field: str) -> tuple[str | None, str | None]:
    """``(name, error)`` for an optional species string in ``body[field]``."""
    value = body.get(field)
    if value is None:
        return None, None
    if not isinstance(value, str) or not value.strip():
        return None, f"{field} must be a non-empty string"
    return normalize_keyword_display(value.strip()), None


def _top_prediction_confirm_targets(db: Database, photo_ids: list[int]) -> tuple[dict[int, Row], dict[int, str]]:
    """Whole-photo confirm: each photo's top prediction, unless the photo
    already carries any species."""
    top_predictions = db.predictions.top_unrejected_by_photo(photo_ids)
    accepted_photo_ids = db.photo_species.photo_ids_with_species_rank_keyword(photo_ids)
    targets: dict[int, Row] = {}
    skips: dict[int, str] = {}
    for pid in photo_ids:
        if pid in accepted_photo_ids:
            skips[pid] = "already_confirmed"
        elif pid not in top_predictions:
            skips[pid] = "no_prediction"
        else:
            targets[pid] = top_predictions[pid]
    return targets, skips


def _species_confirm_targets(db: Database, photo_ids: list[int], species: str) -> tuple[dict[int, Row], dict[int, str]]:
    """Confirm from one species bucket: the subject prediction that put each
    photo in ``species``'s bucket, so a photo with another species already
    tagged still gets this one, and a photo already tagged with it is
    skipped. Membership follows ``photo_species_memberships``, the rule the
    page builds the bucket with."""
    canonicalize = species_canonicalizer(db)
    target_key = _species_key(canonicalize, species)
    subjects_by_pid = db.predictions.top_unrejected_by_detection(photo_ids)
    subjects = db.species_curation.highlight_subjects(subjects_by_pid)
    names_by_pid = db.photo_species.get_species_for_photos(photo_ids)
    targets, skips = {}, {}
    for pid in photo_ids:
        rows = subjects_by_pid.get(pid, [])
        memberships = photo_species_memberships({
            "species_names": list(names_by_pid.get(pid, [])),
            "subject_predictions": subjects.get(pid, []),
        }, canonicalize)
        membership = next((
            m for m in memberships
            if keyword_match_key(m.species) == target_key
        ), None)
        if membership is not None and membership.accepted_name is not None:
            skips[pid] = "already_confirmed"
        elif membership is None or membership.prediction is None:
            skips[pid] = "no_prediction"
        else:
            pred_id = membership.prediction["prediction_id"]
            targets[pid] = next(r for r in rows if r["id"] == pred_id)
    return targets, skips


def _relabel_source_predictions(db: Database, photo_ids: list[int], from_species: str | None) -> dict[int, Row]:
    """``{photo_id: row}``: the prediction a relabel rejects on each photo.

    A whole-photo relabel rejects the photo's top prediction. A relabel from
    one species bucket rejects only the subject prediction naming that
    species, so the photo's other subjects keep theirs.
    """
    if not from_species:
        return db.predictions.top_unrejected_by_photo(photo_ids)
    canonicalize = species_canonicalizer(db)
    from_key = _species_key(canonicalize, from_species)
    result: dict[int, Row] = {}
    for pid, rows in db.predictions.top_unrejected_by_detection(photo_ids).items():
        match = next((
            r for r in rows
            if _species_key(canonicalize, r["species"]) == from_key
        ), None)
        if match is not None:
            result[pid] = match
    return result


def _confirm_group_key(pred: Row) -> tuple[str, str, str] | tuple[str, int]:
    if pred["group_id"]:
        return ("group", pred["classifier_model"], pred["group_id"])
    return ("prediction", pred["id"])


def _confirm_edit_items(pred: Row, result: JsonDict) -> list[JsonDict]:
    """Edit-history items for one confirm accept.

    Mirror api_accept_prediction: encode ``no_tag`` for entries where the
    photo already carried the target via an equivalent hierarchical/root
    row so undo/redo do not untag a keyword the user deliberately kept.

    Highlights shows ``reviewed`` predictions with a Confirm button, so
    confirming one is a deliberate re-decision. Record that prior status so
    undo puts the row back to ``reviewed`` rather than ``pending``, a status
    it no longer had.
    """
    items: list[JsonDict] = []
    for a in result["affected"]:
        meta: JsonDict = {}
        if not a.get("changed_tag", True):
            meta["no_tag"] = True
        if (a["prediction_id"] == pred["id"]
                and pred["status"] == "reviewed"):
            meta["prior_status"] = "reviewed"
        if meta:
            old_value = json.dumps(
                {"prediction_id": a["prediction_id"], **meta},
            )
        else:
            old_value = str(a["prediction_id"])
        items.append({
            "photo_id": a["photo_id"],
            "old_value": old_value,
            "new_value": str(result["keyword_id"]),
        })
    return items


def _accept_confirm_targets(
    db: Database, photo_ids: list[int], targets: dict[int, Row], skips: dict[int, str], exact_rows: bool,
) -> tuple[list[JsonDict], list[JsonDict]]:
    """Accept each target prediction once per burst group and record the
    edits; ``exact_rows`` limits a grouped accept to the target rows
    themselves, not every row of the group on those photos."""
    pids_by_key = {}
    for pid in photo_ids:
        if pid in targets:
            pids_by_key.setdefault(_confirm_group_key(targets[pid]), []).append(pid)
    processed = set()
    affected = []
    skipped = []
    for pid in photo_ids:
        if pid in skips:
            skipped.append({"photo_id": pid, "reason": skips[pid]})
            continue
        pred = targets[pid]
        key = _confirm_group_key(pred)
        if key in processed:
            continue
        processed.add(key)
        key_pids = pids_by_key[key]
        limits = {"photo_ids": key_pids}
        if exact_rows:
            limits["prediction_ids"] = [targets[p]["id"] for p in key_pids]
        result = review_decisions.accept_prediction(db, pred["id"], **limits)
        if result is None:
            skipped.append({"photo_id": pid, "reason": "prediction_not_found"})
            continue
        if not result["affected"]:
            skipped.extend(
                {"photo_id": confirm_pid, "reason": "prediction_not_found"}
                for confirm_pid in key_pids
            )
            continue
        items = _confirm_edit_items(pred, result)
        desc = f'Accepted prediction: added "{result["species"]}"'
        if len(items) > 1:
            desc += f" to {len(items)} photos"
        db.record_edit(
            "prediction_accept",
            desc,
            str(result["keyword_id"]),
            items,
            is_batch=len(items) > 1,
        )
        affected.extend(items)
    return affected, skipped


def _requested_row(
    species: str, section_key: str, buckets: list[JsonDict],
    unidentified: JsonDict, undecided: list[JsonDict],
) -> JsonDict | None:
    """The row a bucket request names, or None when the view has none.

    ``section_key`` names a row under the species rows; without it
    ``species`` names a species row. A request that sends the unidentified
    row's key as ``species`` gets that row only when no species is called
    that, so every species row stays reachable by its name.
    """
    if section_key:
        if section_key == UNIDENTIFIED_KEY:
            return unidentified
        return next((row for row in undecided if row["key"] == section_key), None)
    bucket = next((b for b in buckets if b["species"] == species), None)
    if bucket is None and species == UNIDENTIFIED_KEY:
        return unidentified
    return bucket


# What a request may name its photos by when it does not send a Library photo
# view. A view already decides each of them, so a request sends one or the other.
_OWN_SCOPE_FIELDS = ("folder_id", "collection_id", "visual", "year")


@dataclass(frozen=True)
class _HighlightWrite:
    """What a highlight write covers and who made it."""

    scope: PhotoScope
    source: str | None
    reason: str | None


def create_highlights_blueprint(
    get_db: GetDb, json_error: JsonError, visual_scope: VisualScope, rankings: CatalogReadCache | None = None,
    *, get_runner: GetRunner, config: AppConfig, suggest_edits: SuggestEdits | None = None,
) -> Blueprint:
    """Build the highlights / photo-preferences blueprint.

    The payload builder and highlight-bucket helpers come from
    ``highlights_payload``, shared with the Life List routes and the export
    blueprint's site publishing.

    The confirm and relabel routes are prediction-decision routes: they take
    the shared writer lock through ``services.prediction_decisions``.
    """
    blueprint = Blueprint("highlights", __name__)
    background_job = make_background_job(get_runner, get_db, config["DB_PATH"], Database)

    def _parse_highlight_photo_ids(body: JsonDict) -> tuple[list[int], str | None]:
        """``(photo_ids, None)``, or ``([], message)``."""
        raw_ids = body.get("photo_ids", [])
        if not isinstance(raw_ids, list) or not raw_ids:
            return [], "photo_ids required"
        photo_ids: list[int] = []
        seen: set[int] = set()
        for raw in raw_ids:
            if isinstance(raw, bool) or not isinstance(raw, int):
                return [], "photo_ids must be integers"
            if raw not in seen:
                photo_ids.append(raw)
                seen.add(raw)
        return photo_ids, None

    def _validate_highlight_photo_ids(db: Database, photo_ids: list[int]) -> tuple[str, int] | None:
        """``(message, status)`` when a photo is unknown or outside the library."""
        found_ids = db.photos.existing_ids(photo_ids)
        missing = [pid for pid in photo_ids if pid not in found_ids]
        if missing:
            return f"Unknown photo_ids: {missing}", 404
        outside = [pid for pid in photo_ids if not db.workspace_folders.photo_in_workspace(pid, db.catalog_key)]
        if outside:
            return (
                f"Photo IDs are not in the library: {outside}",
                403,
            )
        return None

    def _parse_photo_preference_body(body: JsonDict, require_photo: bool = True) -> tuple[JsonDict, str | None]:
        """``(parsed, None)``, or ``({}, message)``."""
        purpose = body.get("purpose", "")
        species = body.get("species", "")
        purpose = purpose.strip() if isinstance(purpose, str) else ""
        species = species.strip() if isinstance(species, str) else ""
        if purpose not in {"species_representative", "life_list", "highlights"}:
            return {}, (
                "purpose must be one of species_representative, "
                "life_list, or highlights"
            )
        if not species:
            return {}, "species required"
        # Canonicalize to the spelling add_keyword would store (see
        # _parse_species_highlight_body) so the eligibility prechecks and
        # the DB setters all key on one string.
        species = get_db().keyword_taxa.resolve_species_display(species)
        if not species:
            return {}, "species required"

        photo_id = body.get("photo_id")
        # Ordered highlights are per-photo (multiple photos per species),
        # so photo_id is always required for purpose=highlights — even on
        # DELETE, where representative purposes let it be omitted to clear
        # the whole species preference.
        needs_photo = require_photo or purpose == "highlights"
        if needs_photo:
            if isinstance(photo_id, bool) or not isinstance(photo_id, int):
                return {}, "photo_id must be an integer"
        else:
            photo_id = None

        return {
            "purpose": purpose,
            "canonical_purpose": (
                "highlights" if purpose == "highlights"
                else "species_representative"
            ),
            "species": species,
            "photo_id": photo_id,
        }, None

    def _photo_can_be_life_list_preference(db: Database, species: str, photo_id: int) -> bool:
        # Accept a hierarchy leaf whose taxon links back to a root
        # identification with the same curation name. See the matching
        # comment on SpeciesCurationRepository.get_representative_lists: after
        # root-repair the photo may only carry the hierarchical leaf
        # ("verdin"), whose spelling differs from the root ("Verdin") even
        # though the same taxon is still attached. Without this fallback,
        # updating a preserved root-key preference would fail eligibility.
        # Eligibility mirrors :meth:`SpeciesCurationRepository.get_life_list_candidates` and
        # `species_curation.get_photo_life_list_species` — both admit linked higher-rank
        # taxonomy identifications so a photo tagged only with a genus /
        # family / class entry can save the life-list representative for
        # the entry it actually renders under. Ancestor suppression is
        # applied via the shared clause so the write is denied for an
        # ancestor keyword (``Aves``) when the same photo carries a
        # descendant identification (``American Robin``); saving
        # ``Aves`` there would render as ``is_current_photo`` false on
        # the next read (see :meth:`species_curation.get_representative_lists`)
        # and leave a curation row nothing else considers eligible.
        return db.species_curation.photo_is_life_list_preference_eligible(species, photo_id)

    def _photo_can_be_highlights_preference(db: Database, species: str, photo_id: int) -> bool:
        candidates = db.species_curation.get_highlights_candidates(None, min_quality=0.0)
        buckets, _unidentified = collect_highlight_buckets(
            candidates, confidence_threshold=0.0,
            canonicalize_species=species_canonicalizer(db),
        )
        for bucket in buckets:
            if bucket["species"] != species:
                continue
            return any(p["id"] == photo_id for p in bucket["photos"])
        return False

    def _photo_can_be_highlighted(db: Database, species: str, photo_id: int, scope: PhotoScope) -> bool:
        """Whether the photo can be a highlight of the species: it carries
        the species (checked first, since that is one indexed read), it
        sits in the species' Highlights bucket through a prediction, or it
        is one already among the highlights ``scope`` counts.

        The first two read reachable folders only, so a photo in a folder
        that is not reachable cannot be newly chosen. The last keeps a
        highlight chosen there in the order: it can still be compared with
        the others and moved."""
        return (
            _photo_can_be_life_list_preference(db, species, photo_id)
            or _photo_can_be_highlights_preference(db, species, photo_id)
            or photo_id in species_choices.contenders_in_scope(
                db, species, PhotoScope(include_offline=scope.include_offline),
            )
        )

    def library_view_rules(db: Database, values: JsonDict) -> list[object] | ErrorResponse:
        """The photos of a Library photo view (a saved view, a snapshot or the
        tab's filtered view), as the rules the ranking already takes, followed
        by the request's own ``rules``. A view that selects every photo adds
        none, so it reads the stored ranking."""
        raw, extra = values["library_view"], values.get("rules")
        try:
            body = json.loads(raw) if isinstance(raw, str) else raw
            if not isinstance(body, dict):
                raise ValueError("library_view must be a photo view")
            if isinstance(extra, str):
                extra = json.loads(extra) if extra.strip() else None
            rules: list[object] = list(ResolvedView(db, body, visual_scope).browse_rules(None))
        except ValueError as exc:
            return json_error(str(exc), 400)
        if extra:
            rules.extend(extra if isinstance(extra, list) else [extra])
        return rules

    def highlight_scope(db: Database, values: JsonDict) -> PhotoScope | ErrorResponse:
        """Intersect the capture year with the same folder or collection on reads and writes.

        The page lists the photos in folders that are not reachable, so its
        scope holds them: a choice made here is made over their highlights too."""
        if values.get("library_view") not in (None, ""):
            if any(values.get(name) not in (None, "") for name in _OWN_SCOPE_FIELDS):
                return json_error("Send a photo view or a folder, collection and year, not both", 400)
            rules = library_view_rules(db, values)
            if not isinstance(rules, list):
                return rules
            values = {"rules": rules or None}
        year = values.get("year")
        if year is not None and not re.fullmatch(r"[1-9][0-9]{3}", str(year)):
            return json_error("year must be a four-digit capture year", 400)
        scope = scope_from(
            db, values, json_error=json_error, visual_scope=visual_scope, include_offline=True,
        )
        if not isinstance(scope, PhotoScope):
            return scope
        if scope.rules is not None and not (
            isinstance(scope.rules, list) or isinstance(scope.rules, dict) and "rules" in scope.rules
        ):
            return json_error("Invalid highlight rules", 400)
        if year is None:
            return scope
        # Resolve visual collection membership before narrowing it to the year.
        rules = scope.rules or []
        if isinstance(rules, dict):
            rules = [rules]
        return replace(scope, rules=[*rules, {
            "field": "timestamp", "op": "between", "value": [f"{year}-01-01", f"{year}-12-31"],
        }])

    def _highlight_request(
        body: JsonDict, parsed: JsonDict,
    ) -> _HighlightWrite | ResponseReturnValue:
        """The scope and provenance of a highlight write, or the error
        response. A hand click sends no source or reason; a headless reviewer
        that does has them recorded with the choice. A page showing one
        folder sends it, so the write claims only the highlights the user
        could see there; with no scope it covers the whole library."""
        db = get_db()
        invalid = _validate_highlight_photo_ids(db, [parsed["photo_id"]])
        if invalid:
            return json_error(*invalid)
        provenance, error = flag_provenance(body)
        if provenance is None:
            return json_error(error or "invalid source or reason")
        scope = highlight_scope(db, body)
        if not isinstance(scope, PhotoScope):
            return scope
        return _HighlightWrite(scope, provenance[0], provenance[1])

    def _suggest_edit(db: Database, photo_id: int) -> None:
        """A photo that just became a highlight gets a suggested edit prepared."""
        if suggest_edits is not None:
            suggest_edits(db, [photo_id], "Suggested edits for new highlights")

    def _add_highlight(body: JsonDict, parsed: JsonDict) -> ResponseReturnValue:
        db = get_db()
        request_parts = _highlight_request(body, parsed)
        if not isinstance(request_parts, _HighlightWrite):
            return request_parts
        scope, source, reason = request_parts.scope, request_parts.source, request_parts.reason
        if not _photo_can_be_highlighted(db, parsed["species"], parsed["photo_id"], scope):
            return json_error(
                "photo_id is not eligible as a highlight for that species", 400,
            )
        try:
            with decision_history.highlight(db, parsed["species"], "Added highlight", source=source, reason=reason):
                result = species_choices.add_highlight(
                    db, parsed["species"], parsed["photo_id"], scope=scope,
                    source=source, reason=reason,
                )
        except ValueError as exc:
            return json_error(str(exc), 400)
        _suggest_edit(db, parsed["photo_id"])
        return jsonify({"ok": True, **parsed, **result})

    @blueprint.route("/api/photo-preferences", methods=["POST"])
    def api_photo_preferences_set() -> ResponseReturnValue:
        """Make a photo the first highlight of a species within a scope.

        ``purpose=highlights`` adds it after the highlights already there
        instead, the same as ``POST /api/species-highlights``.
        """
        db = get_db()
        body = request.get_json(silent=True) or {}
        parsed, error = _parse_photo_preference_body(body)
        if error:
            return json_error(error)
        if parsed["purpose"] == "highlights":
            return _add_highlight(body, parsed)
        request_parts = _highlight_request(body, parsed)
        if not isinstance(request_parts, _HighlightWrite):
            return request_parts
        scope, source, reason = request_parts.scope, request_parts.source, request_parts.reason
        if not _photo_can_be_highlighted(db, parsed["species"], parsed["photo_id"], scope):
            return json_error(
                "photo_id is not eligible for that purpose/species", 400,
            )
        try:
            with decision_history.highlight(db, parsed["species"], "Chose best photo", source=source, reason=reason):
                choice = species_choices.choose_best(
                    db, parsed["species"], parsed["photo_id"], scope=scope,
                    source=source, reason=reason,
                )
        except ValueError as exc:
            return json_error(str(exc), 400)
        _suggest_edit(db, parsed["photo_id"])
        result = {"ok": True, **parsed, "over": choice["over"]}
        if body.get("year") is not None:
            # Browse badges show the library leader, which can be a different photo.
            leaders = db.species_curation.get_representative_lists(
                species=parsed["species"], eligible_only=True,
            ).get(parsed["species"], [])
            result["workspace_leader"] = leaders[0] if leaders else None
        return jsonify(result)

    @blueprint.route("/api/photo-preferences", methods=["DELETE"])
    def api_photo_preferences_clear() -> ResponseReturnValue:
        """Remove every highlight of a species, or with ``purpose=highlights``
        the one photo named."""
        db = get_db()
        body = request.get_json(silent=True) or {}
        parsed, error = _parse_photo_preference_body(body, require_photo=False)
        if error:
            return json_error(error)
        if parsed["purpose"] == "highlights":
            with decision_history.highlight(db, parsed["species"], "Removed highlight"):
                removed = species_choices.remove_highlight(
                    db, parsed["species"], parsed["photo_id"],
                )
            return jsonify({
                "ok": True,
                "purpose": parsed["canonical_purpose"],
                "species": parsed["species"],
                "photo_id": parsed["photo_id"],
                "removed": removed,
            })
        with decision_history.highlight(db, parsed["species"], "Cleared highlights"):
            db.species_curation.clear_representative(parsed["species"])
        return jsonify({
            "ok": True,
            "purpose": parsed["canonical_purpose"],
            "species": parsed["species"],
        })

    def _parse_species_highlight_body(body: JsonDict, require_direction: bool = False) -> tuple[JsonDict, str | None]:
        """``(parsed, None)``, or ``({}, message)``."""
        species = body.get("species", "")
        species = species.strip() if isinstance(species, str) else ""
        if not species:
            return {}, "species required"
        # Canonicalize to the spelling add_keyword would store: the client
        # sends bucket labels, which for unconfirmed buckets derive from
        # prediction casing. The eligibility precheck compares against
        # canonical bucket keys and the DB setters canonicalize on write,
        # so parse-time canonicalization keeps all three in agreement.
        species = get_db().keyword_taxa.resolve_species_display(species)
        if not species:
            return {}, "species required"
        photo_id = body.get("photo_id")
        if isinstance(photo_id, bool) or not isinstance(photo_id, int):
            return {}, "photo_id must be an integer"
        parsed: JsonDict = {"species": species, "photo_id": photo_id}
        if require_direction:
            direction = body.get("direction", "")
            direction = direction.strip().lower() if isinstance(direction, str) else ""
            if direction not in {"up", "down"}:
                return {}, "direction must be up or down"
            parsed["direction"] = direction
            neighbor_id = body.get("neighbor_id")
            if neighbor_id is not None and (
                isinstance(neighbor_id, bool) or not isinstance(neighbor_id, int)
            ):
                return {}, "neighbor_id must be an integer"
            parsed["neighbor_id"] = neighbor_id
        return parsed, None

    @blueprint.route("/api/species-highlights", methods=["POST"])
    def api_species_highlights_add() -> ResponseReturnValue:
        body = request.get_json(silent=True) or {}
        parsed, error = _parse_species_highlight_body(body)
        if error:
            return json_error(error)
        return _add_highlight(body, parsed)

    @blueprint.route("/api/species-highlights", methods=["DELETE"])
    def api_species_highlights_remove() -> ResponseReturnValue:
        db = get_db()
        body = request.get_json(silent=True) or {}
        parsed, error = _parse_species_highlight_body(body)
        if error:
            return json_error(error)
        invalid = _validate_highlight_photo_ids(db, [parsed["photo_id"]])
        if invalid:
            return json_error(*invalid)
        with decision_history.highlight(db, parsed["species"], "Removed highlight"):
            removed = species_choices.remove_highlight(
                db, parsed["species"], parsed["photo_id"],
            )
        return jsonify({"ok": True, **parsed, "removed": removed})

    @blueprint.route("/api/species-highlights/order", methods=["PATCH", "POST"])
    def api_species_highlights_order() -> ResponseReturnValue:
        """Move a highlight one place up or down among the ones in scope."""
        db = get_db()
        body = request.get_json(silent=True) or {}
        parsed, error = _parse_species_highlight_body(body, require_direction=True)
        if error:
            return json_error(error)
        request_parts = _highlight_request(body, parsed)
        if not isinstance(request_parts, _HighlightWrite):
            return request_parts
        scope, source, reason = request_parts.scope, request_parts.source, request_parts.reason
        try:
            with decision_history.highlight(db, parsed["species"], "Reordered highlights", source=source, reason=reason):
                result = species_choices.move_highlight(
                    db, parsed["species"], parsed["photo_id"], parsed["direction"],
                    neighbor_id=parsed["neighbor_id"], scope=scope,
                    source=source, reason=reason,
                )
        except ValueError as exc:
            return json_error(str(exc), 400)
        if result is None:
            return json_error("highlight not found", 404)
        return jsonify({"ok": True, **parsed, **result})

    def highlights_query(db: Database) -> HighlightsQuery | ErrorResponse:
        scope = highlight_scope(db, {
            "collection_id": request.args.get("collection_id"), "year": request.args.get("year"),
            "rules": request.args.get("rules"), "folder_id": request.args.get("folder_id"),
            "visual": request.args.get("visual"), "library_view": request.args.get("library_view"),
        })
        if not isinstance(scope, PhotoScope):
            return scope
        if scope.rules and scope.folder_id and scope.collection_id:
            return json_error("Choose one folder or collection", 400)
        source = request.args.get("scope", "folder")
        if scope.rules:
            source = "folder" if scope.folder_id is not None else "workspace"
        return HighlightsQuery(
            collection_id=scope.collection_id,
            rules=scope.rules,
            year=request.args.get("year"),
            scope=source,
            folder_id=scope.folder_id,
            min_quality=request.args.get("min_quality", 0.0, type=float),
            confidence_threshold=request.args.get(
                "confidence_threshold", 0.70, type=float
            ),
            limit_per_bucket=request.args.get("limit_per_bucket", 20, type=int),
            species=TextMatch(
                request.args.get("species") or "",
                match_case=request_bool_arg("species_match_case"),
                whole_word=request_bool_arg("species_whole_word"),
            ),
            search=TextMatch(
                request.args.get("q") or "",
                match_case=request_bool_arg("q_match_case"),
                whole_word=request_bool_arg("q_whole_word"),
            ),
            confirmation_filter=request.args.get("confirmation") or "all",
            highlight_filter=request.args.get("highlight_selection") or "all",
            species_only=request_bool_arg("species_only"),
            chosen_only=request_bool_arg("chosen_only"),
            include_unidentified=not request_bool_arg("hide_unidentified"),
            include_offline=scope.include_offline,
        )

    def preparation_bucket(db: Database, query: HighlightsQuery, species: str) -> JsonDict | None:
        # Use the indexed row for the whole library. Rehydrate its candidates
        # to retain eligibility fields omitted by the small browser cards.
        if highlight_rankings.storable(db, query):
            try:
                section = highlight_rankings.ranked_section(db, query, species, 0, 2**31 - 1)
            except highlight_rankings.RankingUnavailable:
                pass
            else:
                if not section:
                    return None
                ids = [card[0] for card in section["photos"]]
                rows = db.species_curation.get_highlights_candidates(
                    None, query.min_quality, photo_ids=ids, include_offline_folders=query.include_offline,
                )
                buckets, _ = collect_highlight_buckets(
                    rows, query.confidence_threshold, normalize_highlight_confirmation_filter(query.confirmation_filter),
                    canonicalize_species=species_canonicalizer(db),
                )
                buckets = [b for b in buckets if b["species"] == species]
                apply_highlight_preferences(
                    db, buckets, only_these=True, include_offline=query.include_offline,
                )
                return buckets[0] if buckets else None
        ranked = ranked_highlights(db, query)
        return next((b for b in ranked["buckets"] if b["species"] == species), None)

    def workspace_ranking(db: Database, query: HighlightsQuery) -> JsonDict:
        """The library ranking with at least each section's first page."""
        if highlight_rankings.storable(db, query):
            try:
                return highlight_rankings.ranked_cards(
                    db, query, max(1, min(query.limit_per_bucket, 100)),
                )
            except highlight_rankings.RankingUnavailable:
                pass
        return workspace_cards(db, query)

    def workspace_section_page(
        db: Database, query: HighlightsQuery, species: str, section_key: str, offset: int, limit: int,
    ) -> JsonDict | None:
        """One page of a row of the library ranking, None without one.
        The row is named as ``_requested_row`` reads it."""
        if highlight_rankings.storable(db, query):
            try:
                if section_key:
                    section = highlight_rankings.ranked_section(
                        db, query, section_key, offset, limit, other=True,
                    )
                else:
                    section = highlight_rankings.ranked_section(db, query, species, offset, limit)
                    if section is None and species == UNIDENTIFIED_KEY:
                        section = highlight_rankings.ranked_section(
                            db, query, UNIDENTIFIED_KEY, offset, limit, other=True,
                        )
            except highlight_rankings.RankingUnavailable:
                pass
            else:
                return section and highlight_card_page(section, offset, limit, sliced=True)
        ranked = workspace_cards(db, query)
        section = _requested_row(
            species, section_key, ranked["buckets"], ranked["unidentified"], ranked["undecided"],
        )
        return section and highlight_card_page(section, offset, limit)

    def workspace_cards(db: Database, query: HighlightsQuery) -> JsonDict:
        # A view the stored ranking does not hold (a search), ranked on
        # request. Both endpoints address the same ranking. Page size, species
        # search and the exact bucket requested are projections of it.
        query = replace(query, limit_per_bucket=20, species=TextMatch())

        def compute() -> JsonDict:
            with db.transaction(join=True):
                db.hold_read_snapshot()
                return ranked_highlight_cards(db, query)

        if rankings is None or db.in_transaction or db._db_path == ":memory:":
            return compute()
        # Library overrides are in SQLite. Include global settings from
        # outside the catalog in the cache key.
        key = (db.catalog_key, query, settings_source.get("keyword_case"),
               settings_source.get("detector_confidence"))
        return rankings.read(Path(db._db_path), key, compute)

    def wants_workspace_cards(query: HighlightsQuery) -> bool:
        return (request.args.get("view") == "cards" and query.scope == "workspace"
                and query.collection_id is None and query.rules is None)

    @blueprint.post("/api/jobs/prepare-highlights")
    @background_job
    def prepare_highlights(ctx: JobLaunch) -> ResponseReturnValue:
        """Resolve the complete filtered species row, even if only its first page was loaded."""
        from publication import Publication

        query = highlights_query(get_db())
        if not isinstance(query, HighlightsQuery):
            return query
        data = request.get_json(silent=True)
        if not isinstance(data, dict) or not isinstance(data.get("species"), str) or not data["species"].strip():
            return json_error("Select a species in Highlights.")
        species = data["species"]
        cache_dir = config["THUMB_CACHE_DIR"]

        def work(job: JobDict) -> JsonDict:
            def progress(checked: int, skipped: int, total: int, filename: str) -> None:
                ctx.runner.push_event(job["id"], "progress", {
                    "phase": "Comparing photos for Highlights", "current_file": filename,
                    "current": checked + skipped, "total": total,
                })

            with contextlib.closing(ctx.thread_db()) as db:
                entry = preparation_bucket(db, query, species)
                if not entry or not entry["photos"] or entry["photos"][0]["id"] != data.get("photo_id"):
                    return {"ok": False, "errors": ["The selection changed. Reload Highlights."]}
                attach_edit_recipes(db, entry["photos"])
                run = Publication(db, media_root(cache_dir), db.effective_config(), cache_dir=cache_dir,
                                  checkpoint=lambda: ctx.checkpoint(job), progress=progress)
                return run.prepare_for_review(entry, life=False)

        from web.job_recovery import comparison_config
        return ctx.start("prepare-highlights", work, pausable=True, config=comparison_config(
            "prepare-highlights", {"species": species, "photo_id": data.get("photo_id")},
        ))

    @blueprint.route("/api/highlights")
    def api_highlights() -> ResponseReturnValue:
        db = get_db()
        query = highlights_query(db)
        if not isinstance(query, HighlightsQuery):
            return query
        from publication import preparation_status

        preparation = preparation_status(db, config["THUMB_CACHE_DIR"]) if request_bool_arg("preparation") else None
        try:
            if request.args.get("view") == "selection":
                count = request.args.get("per_species", type=int)
                if count is None or not 0 <= count <= 100:
                    return json_error("Choose a photo count or All.")
                buckets, others = selected_species_photos(db, query, count)
                ids = dict.fromkeys(p["id"] for b in buckets for p in b["photos"])
                ids.update(dict.fromkeys(p["id"] for p in others))
                return jsonify(catalog=db.library.catalog(), photo_ids=list(ids))
            if wants_workspace_cards(query):
                ranked = workspace_ranking(db, query)
                payload = workspace_card_payload(db, query, ranked)
                if preparation:
                    by_name = {b["species"]: b for b in ranked["buckets"]}
                    for bucket in payload["buckets"]:
                        name = bucket["species"]
                        if not preparation.known(name):
                            continue
                        section = by_name[name]
                        count = section["photo_count"]
                        if len(section["photos"]) < count:
                            # Only the stored library ranking pages rows at the database.
                            rows = db.highlight_rankings.rows(name)
                            if len(rows) != count or rows[:len(section["photos"])] != section["photos"]:
                                continue
                            section = {**section, "photos": rows}
                        preparation.attach(bucket, highlight_card_page(section, 0, count)["photos"])
            else:
                payload = build_highlights_payload(db, query, split_unidentified=True, preparation=preparation)
        except ValueError as exc:
            return json_error(str(exc), 400)
        if request_bool_arg("taxonomy"):
            payload["catalog"] = db.library.catalog()
            attach_species_taxonomy(db, payload["buckets"])
        if request_bool_arg("include_collections"):
            payload["years"] = db.species_curation.capture_years()
            ws = db.catalog_settings.get(db.catalog_key)
            if ws:
                payload["workspace"] = {"id": ws["id"], "name": ws["name"]}
            payload["collections"] = [
                {"id": row["id"], "name": row["name"],
                 "degraded": collection_rules_state(db, row["rules"])[1]}
                for row in db.collections.list_for_picker()
            ]
        return jsonify(payload)

    @blueprint.route("/api/highlights/confirm", methods=["POST"])
    def api_highlights_confirm() -> ResponseReturnValue:
        """Confirm highlight photos by accepting a prediction on each.

        With ``species`` (the bucket the user confirmed from), each photo's
        prediction for that species is accepted, so a photo already tagged
        with another species gains this one. Without it, each photo's top
        prediction is accepted and photos carrying any species are skipped.

        A prediction-decision route, so it takes the shared writer lock: it
        reads which photos already carry a species and which prediction is top
        *before* it accepts, and those reads have to be atomic with the
        accepts for the same reason the batch endpoints' are.
        """
        db = get_db()
        body = request.get_json(silent=True) or {}
        photo_ids, error = _parse_highlight_photo_ids(body)
        if error:
            return json_error(error)
        species, error = _parse_optional_species(body, "species")
        if error:
            return json_error(error)
        invalid = _validate_highlight_photo_ids(db, photo_ids)
        if invalid:
            return json_error(*invalid)
        return prediction_decisions.under_prediction_decision_lock(
            db, lambda: _highlights_confirm_under_lock(db, photo_ids, species),
            json_error=json_error,
        )

    def _highlights_confirm_under_lock(db: Database, photo_ids: list[int], species: str | None) -> Response:
        if species is None:
            targets, skips = _top_prediction_confirm_targets(db, photo_ids)
        else:
            targets, skips = _species_confirm_targets(db, photo_ids, species)
        affected, skipped = _accept_confirm_targets(
            db, photo_ids, targets, skips, exact_rows=species is not None,
        )
        return jsonify({"ok": True, "affected": affected, "skipped": skipped})

    @blueprint.route("/api/highlights/relabel", methods=["POST"])
    def api_highlights_relabel() -> ResponseReturnValue:
        db = get_db()
        body = request.get_json(silent=True) or {}
        photo_ids, error = _parse_highlight_photo_ids(body)
        if error:
            return json_error(error)
        species = body.get("species", "")
        species = species.strip() if isinstance(species, str) else ""
        # Normalize up front: the curation snapshots below compare this
        # value against stored species strings, and add_keyword would
        # normalize on insert anyway — one spelling throughout the route.
        species = normalize_keyword_display(species)
        if not species:
            return json_error("species required")
        # Canonicalize the submitted spelling to the final stored keyword
        # name BEFORE the snapshot passes below. resolve_species_display
        # mirrors add_keyword's two branches: preserve an existing NOCASE
        # match, otherwise apply the species casing convention (`black
        # phoebe` → `Black Phoebe`). Without this, the `row["species"] ==
        # species` snapshots (hl_dst_preexisting, pref_dst_taken,
        # rep_dst_preexisting, plus the source-side skips in the
        # preference/rep passes) would miss pre-existing target rows for
        # the destination species — from another keyword row, or from
        # prediction-seeded curation with no keyword row — and record
        # dst_existed=false; undo would then delete the user's
        # pre-existing highlight/preference/rep.
        species = db.keyword_taxa.resolve_species_display(species)
        from_species, error = _parse_optional_species(body, "from_species")
        if error:
            return json_error(error)
        # Multi-homonym reconciliation. resolve_species_display
        # preserves the caller's spelling when two intentionally-distinct
        # root species keywords share a NOCASE key (legacy general
        # ``Robin`` alongside taxonomy ``robin``) so bucket / parse /
        # setter paths stay in agreement on one string. add_keyword's
        # typed lookup below still prefers the taxonomy row, however, so
        # a request submitted as ``Robin`` would snapshot dst_existed
        # against ``Robin`` and then rename onto ``robin`` — leaving undo
        # able to delete pre-existing ``robin`` curation rows it never
        # created. Mirror add_keyword's ORDER BY here so snapshots and
        # renames key on the exact spelling add_keyword will store. Rows
        # with type NOT IN ('taxonomy', 'general') are excluded (matching
        # add_keyword) so a deliberate individual/location/genre homonym
        # doesn't misroute the target.
        target = db.keywords.top_level_species_keyword(species)
        if target and target["name"]:
            species = target["name"]
        invalid = _validate_highlight_photo_ids(db, photo_ids)
        if invalid:
            return json_error(*invalid)
        # Relabelling rejects each photo's top prediction, so it is a
        # prediction-decision route and takes the shared writer lock. Taken
        # here, before ``get_top_unrejected_predictions_by_photo`` — the read
        # that picks *which* row gets rejected is exactly the read that must
        # not race a concurrent decision on that row.
        return prediction_decisions.under_prediction_decision_lock(
            db, lambda: _highlights_relabel_under_lock(
                db, photo_ids, species, from_species,
            ),
            json_error=json_error,
        )

    def _highlights_relabel_under_lock(db: Database, photo_ids: list[int], species: str, from_species: str | None) -> Response:
        relabel = _HighlightsRelabel(
            db, photo_ids, species,
            _relabel_source_predictions(db, photo_ids, from_species),
            from_species=from_species,
        )
        relabel.snapshot_curation()
        kid = db.keywords.add(species, is_species=True)
        relabel.adopt_stored_spelling(kid)
        relabel.rename_curation()
        relabel.retag_photos(kid)
        relabel.record_relabel_edit(kid)
        return jsonify({
            "ok": True,
            "keyword_id": kid,
            # The canonical stored spelling (after resolve_species_display
            # and add_keyword's casing convention). The lightbox retargets its
            # active bucket to this exact string, so a request submitted as
            # ``black phoebe`` points the still-open controls at the stored
            # ``Black Phoebe`` bucket rather than falling back to another
            # bucket of a multi-species photo.
            "species": relabel.species,
            "affected": relabel.items,
            "rejected_prediction_ids": relabel.rejected_prediction_ids,
        })

    @blueprint.route("/api/highlights/bucket")
    def api_highlights_bucket() -> ResponseReturnValue:
        db = get_db()
        query = highlights_query(db)
        if not isinstance(query, HighlightsQuery):
            return query
        species = query.species.text.strip()
        # A row under the species rows is asked for as ``section``, so its
        # key never competes with a species that happens to share it.
        section_key = request.args.get("section", "").strip()
        offset = max(0, request.args.get("offset", 0, type=int))
        limit = max(1, min(request.args.get("limit", 100, type=int), 500))
        if section_key and not is_other_section_key(section_key):
            return json_error("unknown section")
        if not species and not section_key:
            return json_error("species required")

        if wants_workspace_cards(query):
            page = workspace_section_page(db, query, species, section_key, offset, limit)
            if page is None:
                return json_error("species not found", 404)
            attach_edit_recipes(db, page["photos"])
            return jsonify({**page, "species": page.get("species", "Unidentified"),
                            "best_decision": page.get("best_decision")})

        try:
            ranked = ranked_highlights(db, replace(query, species=TextMatch()))
        except ValueError as exc:
            return json_error(str(exc), 400)
        undecided, no_guess = split_undecided(ranked["unidentified"]["photos"])
        row = _requested_row(species, section_key, ranked["buckets"], no_guess, undecided)
        if row is None:
            return json_error("species not found", 404)
        photos = row["photos"]

        chunk = photos[offset: offset + limit]
        attach_edit_recipes(db, chunk)
        # Include the full-bucket ordering keys so a client refetch of a
        # paged bucket (has_more still true after the loaded window) can
        # keep bucket.best_score / best_timestamp anchored to the actual
        # tail. Recomputing them from only the loaded slice would drop
        # a large species below its true Recommended/Best sort position
        # when the highest-scored photo lives past the loaded window.
        top = photos[0] if photos else {}
        return jsonify({
            "species": row.get("species", "Unidentified"),
            "photos": chunk,
            "photo_count": len(photos),
            "loaded_count": min(len(photos), offset + len(chunk)),
            "has_more": offset + len(chunk) < len(photos),
            "best_score": bucket_best_score(photos),
            "best_timestamp": top.get("timestamp") if top else None,
            # Why the first photo leads, recomputed with the order, so a
            # refetch after a pick or reject never shows a stale reason.
            "best_decision": row.get("best_decision"),
            # The photos under the row's burst divider, counted over the
            # whole row and not the page.
            "burst_mate_count": row.get("burst_mate_count", 0),
            # A row Vireo could not name describes its photos in its header,
            # so its numbers come back with every page of it.
            **{name: row[name] for name in UNDECIDED_STAT_FIELDS if name in row},
        })

    @blueprint.route("/api/highlights/save", methods=["POST"])
    def api_highlights_save() -> ResponseReturnValue:
        db = get_db()

        body = request.get_json(silent=True) or {}
        photo_ids = body.get("photo_ids", [])
        name = body.get("name", "").strip()

        if not isinstance(photo_ids, list) or not photo_ids:
            return json_error("photo_ids required")
        # A nested or non-int entry is stored verbatim and later makes the
        # collection's rules unresolvable (every read 400s), so validate the
        # shape here, and keep ids to the photos the library can see.
        if any(isinstance(pid, bool) or not isinstance(pid, int) for pid in photo_ids):
            return json_error("photo_ids must be a list of integers")
        photo_ids = list(dict.fromkeys(photo_ids))
        visible_ids = set(db.photo_visibility.visible_photo_ids(photo_ids))
        foreign = [pid for pid in photo_ids if pid not in visible_ids]
        if foreign:
            return json_error(
                f"photo_ids not in the library: {foreign}", 403
            )
        if not name:
            return json_error("name required")

        rules = json.dumps([{"field": "photo_ids", "value": photo_ids}])
        with db.transaction():
            cid = db.collections.add(name, rules)
        return jsonify({"ok": True, "id": cid})

    return blueprint
