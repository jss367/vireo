"""The stored Highlights ranking of a workspace, kept current with the catalog.

Ranking a workspace scores every candidate photo against the other photos of
its species, which takes seconds on a large catalog. The result is stored
(``db.highlight_rankings``), so opening Highlights reads it. The catalog marks
the stored ranking whenever a table it was computed from is written
(``canonical_schema.HIGHLIGHT_RANKING_INPUTS``), and ``refresh`` brings it up
to date before it is read:

* nothing marked: the ranking is current and nothing is computed;
* a few photos, species or comparisons marked: only the sections they are in,
  would now be in, or reach through other comparisons are ranked again,
  inside one writer transaction;
* the ranking marked stale, ranked for other filters or under other rules, or
  too much marked: the whole workspace is ranked again from a read snapshot
  and stored if no newer full ranking began meanwhile.

One ranking is stored per workspace, for the quality floor, confidence
threshold and confirmation filter the page last asked for. Whether a species
has a highlight is read off the stored sections, so that filter is not part
of what is stored. A search, a folder, a collection or a capture year is
ranked on request by ``highlights_payload``.

A section's photos must all be ranked together: a photo's score is its rank
among them. ``_update_sections`` therefore loads every photo of each section
it touches. ``vireo/tests/test_highlight_rankings.py`` checks after each kind
of write that the stored ranking equals a ranking made from nothing.

``refresh`` runs once per workspace at a time in this process (``_LOCKS``).
Call it with no transaction open.
"""

from __future__ import annotations

import json
import logging
import os
import sqlite3
import threading
import uuid
from contextlib import contextmanager
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from typing import TYPE_CHECKING

import settings_source
from highlights_payload import (
    UNIDENTIFIED_KEY,
    HighlightsQuery,
    card_sections,
    collect_highlight_buckets,
    filter_highlight_curation_state,
    highlight_folders,
    normalize_highlight_confirmation_filter,
    normalize_highlight_presence_filter,
    sort_highlight_buckets,
    sort_undecided_sections,
    species_canonicalizer,
)
from keyword_normalization import keyword_match_key
from repositories.location_picks import CHECKS_SETTING, PICKS_SETTING

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable, Iterator

    from db import Database
    from repositories.highlight_rankings import StoredSection
    from services.service_types import JsonDict

log = logging.getLogger(__name__)

#: Bump when the ranking of the same catalog values changes: how a photo is
#: scored or ordered, which species it is put under, or what a stored section
#: or card row holds. Every stored ranking is then computed again.
RANKING_VERSION = 4
#: More marked photos than this are ranked as a whole workspace.
MAX_DIRTY_PHOTOS = 500
#: Sections holding more photos than this, together, likewise.
MAX_SECTION_PHOTOS = 8000

_LOCKS: dict[tuple[str, int], threading.Lock] = {}
_LOCKS_GUARD = threading.Lock()


class RankingUnavailable(RuntimeError):
    """No stored ranking can be read now; rank on request.

    Another process is storing one, or the catalog refused the write that
    brings it up to date (a writer holding it past the busy timeout, a
    read-only or full disk).
    """


#: What an ``OperationalError`` says when the catalog cannot be written now.
#: A page read then ranks on request instead of failing.
_WRITE_REFUSALS = ("locked", "busy", "readonly", "full")


def _refresh_for_read(db: Database, params: RankingParams) -> None:
    try:
        _refresh(db, params, False)
    except sqlite3.OperationalError as error:
        if not any(word in str(error).lower() for word in _WRITE_REFUSALS):
            raise
        log.warning("Highlights ranking not brought up to date (%s); ranking on request", error)
        raise RankingUnavailable from error


@dataclass(frozen=True)
class RankingParams:
    """The filters a stored ranking was computed for."""

    min_quality: float = 0.0
    confidence_threshold: float = 0.70
    confirmation: str = "all"

    @classmethod
    def of(cls, query: HighlightsQuery) -> RankingParams:
        return cls(
            float(query.min_quality), float(query.confidence_threshold),
            normalize_highlight_confirmation_filter(query.confirmation_filter),
        )

    @classmethod
    def decode(cls, text: str) -> RankingParams | None:
        try:
            return cls(**json.loads(text))
        except (TypeError, ValueError):
            return None

    def encoded(self) -> str:
        return json.dumps(asdict(self), sort_keys=True)

    def query(self) -> HighlightsQuery:
        return HighlightsQuery(
            scope="workspace", min_quality=self.min_quality,
            confidence_threshold=self.confidence_threshold,
            confirmation_filter=self.confirmation,
        )


def fingerprint() -> str:
    """The ranking rules and the global settings a ranking depends on.

    Workspace overrides and everything else it reads are in the catalog,
    where the triggers see them change.
    """
    return json.dumps({
        "version": RANKING_VERSION,
        "keyword_case": settings_source.get("keyword_case"),
        "detector_confidence": settings_source.get("detector_confidence"),
        # Whether a stored location pick decides which species a subject is
        # under (``repositories.location_picks.picks_in_force``).
        "location_checks": settings_source.get(CHECKS_SETTING),
        "location_picks": settings_source.get(PICKS_SETTING),
    }, sort_keys=True)


def storable(db: Database, query: HighlightsQuery) -> bool:
    """Whether ``query`` is the whole-workspace view the stored ranking holds."""
    return (
        query.scope == "workspace" and query.collection_id is None and query.rules is None
        and not query.year and not (query.search.text or "").strip()
        and not db.in_transaction
    )


@contextmanager
def _locked(db: Database) -> Iterator[None]:
    path = db._db_path
    key = (
        str(id(db)) if path == ":memory:" else os.path.abspath(path),
        db.require_workspace_id(),
    )
    with _LOCKS_GUARD:
        lock = _LOCKS.setdefault(key, threading.Lock())
    with lock:
        yield


def _now() -> str:
    return datetime.now(UTC).isoformat().replace("+00:00", "Z")


#: What each ``refresh`` outcome did, for a job step or a job's summary.
OUTCOME_SUMMARIES = {
    "current": "Highlights ranking already up to date",
    "sections": "Ranked the species that changed",
    "full": "Ranked every species for Highlights",
    "superseded": "Left to a newer ranking",
}


def pending(db: Database) -> bool:
    """Whether ``refresh`` would compute anything for the active workspace."""
    state = db.highlight_rankings.state()
    if state is None:
        return True
    params = RankingParams.decode(state["params"]) or RankingParams()
    return not _usable(state, params) or _marked(state)


def refresh(db: Database, params: RankingParams | None = None, *, retry_busy: bool = False) -> JsonDict:
    """Bring the active workspace's stored ranking up to date.

    ``params`` are the filters to rank for; without them the stored
    ranking's own are kept (the page's defaults when nothing is stored).
    Returns ``mode``: ``current`` (nothing to do), ``sections`` (the
    ``sections`` named in it ranked again), ``full``, or ``superseded``
    (another process began a newer full ranking, so this one was not stored).
    """
    with _locked(db):
        return _refresh(db, params, retry_busy)


def _refresh(db: Database, params: RankingParams | None, retry_busy: bool) -> JsonDict:
    state = db.highlight_rankings.state()
    stored = RankingParams.decode(state["params"]) if state else None
    wanted = params or stored or RankingParams()
    if state is not None and _usable(state, wanted):
        if not _marked(state):
            return {"mode": "current"}
        if state["dirty_photos"] <= MAX_DIRTY_PHOTOS:
            with db.transaction(immediate=True, retry_busy=retry_busy):
                updated = _update_sections(db, wanted)
            if updated is not None:
                return {"mode": "sections", "sections": updated}
    return _rebuild(db, wanted, retry_busy)


def _marked(state: JsonDict) -> bool:
    """Whether anything changed since the ranking was stored."""
    return bool(state["dirty_photos"] or state["dirty_species"] or state["dirty_comparisons"])


def _usable(state: JsonDict, wanted: RankingParams) -> bool:
    """Whether the stored sections are a complete ranking for ``wanted``
    that only the marked photos and species can have changed."""
    return (
        not state["stale"] and state["rebuild_token"] is None
        and state["params"] == wanted.encoded() and state["fingerprint"] == fingerprint()
    )


def _rebuild(db: Database, params: RankingParams, retry_busy: bool) -> JsonDict:
    repo = db.highlight_rankings
    token = uuid.uuid4().hex
    with db.transaction(immediate=True, retry_busy=retry_busy):
        repo.begin_rebuild(params.encoded(), fingerprint(), token)
    query = params.query()
    # This snapshot begins after the claim committed, so a write it does not
    # see is on the catalog's lists when the ranking is stored.
    with db.transaction():
        db.hold_read_snapshot()
        sections = _stored(*card_sections(db, query, query.candidates(db, None)))
        summary = _scope_summary(db, query)
    with db.transaction(immediate=True, retry_busy=retry_busy):
        stored = repo.finish_rebuild(token, sections)
        if stored:
            repo.store_summary({**summary, "eligible": repo.photo_count()}, _now())
    return {"mode": "full" if stored else "superseded", "sections": len(sections)}


def _stored(species: JsonDict, other: JsonDict) -> list[StoredSection]:
    """``card_sections``' two kinds of section as the repository stores them."""
    return [
        (is_other, name, {key: value for key, value in section.items() if key != "photos"}, section["photos"])
        for is_other, sections in ((False, species), (True, other))
        for name, section in sections.items()
    ]


def _scope_summary(db: Database, query: HighlightsQuery) -> JsonDict:
    """What the page shows beside the sections: the folder picker and the counts."""
    return {
        "folders": highlight_folders(db.folders.with_quality_data()),
        "total_in_scope": db.photos.count_filtered(folder_id=None),
        "missing_folder_photos": query.missing_folder_photos(db, None),
    }


def _update_sections(db: Database, params: RankingParams) -> int | None:
    """Rank again the sections the marked photos and species are in.

    Runs inside the caller's writer transaction, so nothing changes between
    reading the lists and clearing them. Returns how many sections it
    replaced, or None when the whole workspace must be ranked instead.
    """
    repo = db.highlight_rankings
    state = repo.state()
    if state is None or not _usable(state, params):
        return None
    dirty = repo.dirty_photo_ids()
    if len(dirty) > MAX_DIRTY_PHOTOS:
        return None
    query = params.query()
    curation = db.species_curation
    canonicalize = species_canonicalizer(db)
    # The rows under the species rows are split from one ranked list, so
    # they are ranked again together or not at all.
    affected, others = repo.sections_holding(dirty)
    if dirty:
        # The sections each marked photo belongs in now.
        buckets, unidentified = collect_highlight_buckets(
            curation.get_highlights_candidates(None, min_quality=params.min_quality, photo_ids=dirty),
            params.confidence_threshold, params.confirmation,
            canonicalize_species=canonicalize, include_score_parts=False,
        )
        affected.update(bucket["species"] for bucket in buckets)
        others = others or bool(unidentified)
    # A species' highlights and comparisons order its section, and whether a
    # highlight still counts depends on its photo, here or in another workspace.
    # A comparison orders every species that shows photos it reaches.
    reached = _reached_by_comparisons(db, repo.dirty_comparison_photo_ids())
    affected.update(_sections_named(
        repo.section_names(),
        {*repo.dirty_species(), *repo.highlight_species_of({*dirty, *reached})}, canonicalize,
    ))
    members = repo.photo_ids_in(affected, others) | set(dirty)
    if len(members) > MAX_SECTION_PHOTOS:
        return None
    sections = _stored(*card_sections(
        db, query,
        curation.get_highlights_candidates(None, min_quality=params.min_quality, photo_ids=members),
        only=affected, others=others,
    )) if affected or others else []
    repo.replace_sections(affected, others, sections)
    repo.store_summary({**_scope_summary(db, query), "eligible": repo.photo_count()}, _now())
    repo.clear_dirty()
    return len(affected) + int(others)


def _reached_by_comparisons(db: Database, photo_ids: Iterable[int]) -> set[int]:
    """``photo_ids`` and every photo joined to one of them by comparisons.

    A comparison counts for every species both of its photos are highlights
    of, and it can stop an older one from counting: the newest decisions
    win, so a comparison that closes a circle retires the oldest one in it,
    which may be between two other photos. Whatever a recorded or removed
    comparison changes is therefore among the photos joined to its own. The
    photos of a removed comparison are in ``photo_ids`` themselves, so what
    it joined is reached from both of its ends.
    """
    reached = set(photo_ids)
    if not reached:
        return reached
    joined: dict[int, set[int]] = {}
    for comparison in db.species_choices.comparisons():
        joined.setdefault(comparison.better, set()).add(comparison.worse)
        joined.setdefault(comparison.worse, set()).add(comparison.better)
    pending_ids = list(reached)
    while pending_ids:
        for other in joined.get(pending_ids.pop(), ()):
            if other not in reached:
                reached.add(other)
                pending_ids.append(other)
    return reached


def _sections_named(
    stored: Iterable[str], species: Iterable[str], canonicalize: Callable[[str], str],
) -> set[str]:
    """The stored sections of ``species``, whatever spelling each was marked under."""
    keys = set()
    for name in species:
        keys.add(keyword_match_key(name))
        keys.add(keyword_match_key(canonicalize(name)))
    return {name for name in stored if keyword_match_key(name) in keys}


def _checked_state(db: Database, params: RankingParams) -> JsonDict:
    """The ranking row, once it holds a complete ranking for ``params``."""
    state = db.highlight_rankings.state()
    if (state is None or state["rebuild_token"] is not None
            or state["params"] != params.encoded() or state["fingerprint"] != fingerprint()):
        raise RankingUnavailable
    return state


def _empty_unidentified() -> JsonDict:
    return {
        "photo_count": 0, "unanalyzed_count": 0, "burst_mate_count": 0,
        "best_score": None, "best_timestamp": None,
    }


def ranked_cards(db: Database, query: HighlightsQuery, limit: int) -> JsonDict:
    """The workspace ranking for ``query`` with each section's first
    ``limit`` card rows, shaped as ``highlights_payload.ranked_highlight_cards``
    shapes it (a section's ``photo_count`` is its whole length).

    Call only for a ``storable`` query. Raises ``RankingUnavailable`` when
    no stored ranking can be read.
    """
    params = RankingParams.of(query)
    repo = db.highlight_rankings
    with _locked(db):
        _refresh_for_read(db, params)
        with db.transaction():
            db.hold_read_snapshot()
            state = _checked_state(db, params)
            species = repo.summaries()
            species_rows = repo.first_rows(limit)
            other = repo.summaries(other=True)
            other_rows = repo.first_rows(limit, other=True)
    buckets = [{**summary, "photos": species_rows.get(name, [])} for name, summary in species.items()]
    sort_highlight_buckets(buckets)
    # Whether a species has a highlight is in its stored summary. Only a
    # named species has highlights, so that filter leaves out every row
    # under the species rows.
    highlight_filter = normalize_highlight_presence_filter(query.highlight_filter)
    buckets, _photos = filter_highlight_curation_state(buckets, [], highlight_filter)
    if highlight_filter != "all":
        other, other_rows = {}, {}
    unidentified = {
        **other.get(UNIDENTIFIED_KEY, _empty_unidentified()),
        "photos": other_rows.get(UNIDENTIFIED_KEY, []),
    }
    stored = json.loads(state["summary"])
    return {
        "buckets": buckets,
        "undecided": sort_undecided_sections([
            {**summary, "photos": other_rows.get(key, [])}
            for key, summary in other.items() if key != UNIDENTIFIED_KEY
        ]),
        "unidentified": unidentified,
        "folders": stored["folders"],
        "meta": {
            "total_in_scope": stored["total_in_scope"],
            "eligible": stored["eligible"],
            "missing_folder_photos": stored["missing_folder_photos"],
            "confirmation": params.confirmation,
            "confidence_threshold": query.confidence_threshold,
            "highlight_selection": highlight_filter,
            "search": "",
        },
        "scope": "workspace",
    }


def ranked_section(
    db: Database, query: HighlightsQuery, name: str, offset: int, limit: int, *, other: bool = False,
) -> JsonDict | None:
    """One section of the workspace ranking for ``query`` with its card rows
    from ``offset`` (at most ``limit``), or None when the view has no such
    section. ``name`` is a species, or with ``other`` the key of a row under
    the species rows. The row of photos with no guess always exists: it is
    empty when there are none.

    Call only for a ``storable`` query. Raises ``RankingUnavailable`` when
    no stored ranking can be read.
    """
    params = RankingParams.of(query)
    repo = db.highlight_rankings
    with _locked(db):
        _refresh_for_read(db, params)
        with db.transaction():
            db.hold_read_snapshot()
            _checked_state(db, params)
            summary = repo.summaries(other=other).get(name)
            rows = repo.rows(name, offset, limit, other=other) if summary is not None else []
    highlight_filter = normalize_highlight_presence_filter(query.highlight_filter)
    if other:
        if summary is None or highlight_filter != "all":
            return {**_empty_unidentified(), "photos": []} if name == UNIDENTIFIED_KEY else None
        return {**summary, "photos": rows}
    if summary is None:
        return None
    buckets, _photos = filter_highlight_curation_state([summary], [], highlight_filter)
    return {**summary, "photos": rows} if buckets else None
