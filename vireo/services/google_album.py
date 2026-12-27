"""Compare confirmed species in a Library view with Vireo photos in one Google album."""

from __future__ import annotations

from collections import defaultdict
from typing import TYPE_CHECKING

from library_view import digest
from services import library_life_list
from services.library_views import ResolvedView

if TYPE_CHECKING:
    from db import Database
    from google_photos import GooglePhotos
    from repositories.library_views import Relation
    from services.google_publication import Plan
    from services.service_types import JsonDict
    from services.visual_scope import VisualScope


def _membership(db: Database, profile: str, album_id: str, remote: set[str] | None) -> tuple[set[int], set[int], int]:
    present, unknown, recognized = set(), set(), set()
    for row in db.photo_exports.album_receipts(profile, album_id, remote):
        pid, media = row["photo_id"], row["media_id"]
        if row["status"] == "unconfirmed" or not media:
            unknown.add(pid)
        elif remote is None or media in remote:
            present.add(pid)
            recognized.add(media)
    return present, unknown, len(remote - recognized) if remote is not None else 0


def _species(db: Database, ids: set[int]) -> dict[str, set[int]]:
    """An album can already cover a species with a different photo, even outside the trip."""
    result: dict[str, set[int]] = defaultdict(set)
    if ids:
        rel = db.library.relation([{"field": "photo_ids", "value": list(ids)}])
        for row in db.library.checklist_members(rel):
            result[row["identity"]].add(row["id"])
    return result


def _rows(db: Database, rel: Relation, present: set[int], unknown: set[int], body: JsonDict) -> list[JsonDict]:
    options = {"life_names": body.get("life_names", "common"), "life_order": body.get("life_order", "name")}
    # Rank only online, non-rejected candidates. Otherwise a rejected favorite
    # could hide a usable alternative, or an offline species could disappear.
    available = db.library.publishable_sightings(rel)
    candidates = library_life_list.page(db, available, options, -1, 1)["groups"]
    winners = {row["identity"]: row for row in candidates}
    names = db.photos.get_filenames([row["id"] for row in candidates])
    covered = _species(db, present)
    uncertain = _species(db, unknown)
    in_view = db.library.highlight_members(available, list(present)) if present else set()
    scores = db.library.cover_scores(in_view.union(names)) if in_view else {}
    groups = library_life_list.checklist_groups(db, rel, order=options["life_order"], names=options["life_names"])
    result = []
    for group in groups:
        identity = group["identity"]
        winner = winners.get(identity, {})
        pid = winner.get("id")
        members = covered.get(identity, set())
        if members:
            # Only compare photos ranked together. A favorite from another
            # trip is evidence of coverage, not evidence of an inferior photo.
            peers = members.intersection(in_view)
            better = (pid and pid not in members and pid not in unknown and peers and not winner.get("tied")
                      and (winner.get("highlight_count") or scores[pid] > max(scores[peer] for peer in peers)))
            state = "better" if better else "uploaded"
        elif identity in uncertain:
            state = "unconfirmed"
        else:
            state = "missing"
        result.append(dict(identity=identity, label=group["label"], scientific_name=group["scientific_name"],
                           total=group["total"], uploaded=len(members), state=state, photo_id=pid,
                           filename=names[pid][1] if pid else None))
    return result


def compare(db: Database, google: GooglePhotos, visual: VisualScope, body: JsonDict) -> JsonDict:
    data = google.current(body.get("connection", ""))
    title = body.get("album")
    albums = data["albums"].get(data["profile"], {})
    if not isinstance(title, str) or not albums.get(title):
        raise ValueError("Choose an album created by Vireo.")
    source = body.get("library_source")
    if not isinstance(source, dict):
        raise ValueError("Choose a Library view.")
    album_id = albums[title]
    remote = google.album_items(data["connection"], album_id) if data.get("album_access") else None
    with db.transaction():
        db.hold_read_snapshot()
        view = ResolvedView(db, source, visual)
        present, unknown, unmatched = _membership(db, data["profile"], album_id, remote)
        rows = _rows(db, view.rel, present, unknown, body)
    google.current(data["connection"])
    revision = digest([db.library.catalog(), data["connection"], album_id, source, rows,
                       sorted(remote) if remote is not None else None])
    return dict(catalog=db.library.catalog(), rows=rows, live=remote is not None, unmatched=unmatched, revision=revision)


def validate(db: Database, google: GooglePhotos, visual: VisualScope, plan: Plan, body: JsonDict) -> None:
    """Never reuse a comparison for a different account, destination, or set of winners."""
    request = body.get("comparison")
    if not isinstance(request, dict) or not body.get("library_manifest") or plan.album != request.get("album"):
        raise ValueError("Review this album comparison again.")
    current = compare(db, google, visual, request)
    candidates = {r["photo_id"] for r in current["rows"] if r["state"] in ("missing", "better")}
    if (request.get("revision") != current["revision"] or plan.connection != request.get("connection")
            or any(row["photo_id"] not in candidates for row in plan.files)):
        raise ValueError("Album membership or suggested photos changed. Refresh the comparison.")
    # A previous receipt is permanent. Only an explicit live comparison can
    # offer another upload of the same JPEG after it left this album.
    if current["live"]:
        for row in plan.files:
            if row["state"] == "sent":
                row["state"] = "removed"
