"""Find observations that may already show the animal about to be sent to iNaturalist.

Two sources are compared. The observer's iNaturalist account is read for the
observation's date. The catalog knows which photos Vireo has sent, and their
capture times. Vireo sends iNaturalist only a date, so the catalog is what
gives those observations a time to compare.

A match is a reason to look. Nothing here blocks a submission or writes.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from typing import TYPE_CHECKING, Literal

from keyword_normalization import keyword_match_key
from location_review import distance_meters
from services import photo_locations
from species_identity import SpeciesResolver

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable

    from db import Database
    from services.service_types import JsonDict

    # (start date, end date) -> (observations, how many the account has there)
    ReadAccount = Callable[[str, str], tuple[list[JsonDict], int]]

SAME_SPECIES = timedelta(minutes=10)
# An observation named only as "Birds", or not at all, says less about which
# animal it shows, so it has to be closer in time.
UNCERTAIN_SPECIES = timedelta(minutes=2)
SAME_FRAME = timedelta(seconds=1)
NEARBY_METERS = 1000
SPECIES_RANK_LEVEL = 10

Relation = Literal["same", "broader", "unknown", "different"]


@dataclass(frozen=True)
class Taxon:
    name: str = ""
    id: int | None = None
    # The taxon itself and everything above it. Empty when not known.
    lineage: frozenset[int] = frozenset()
    aliases: frozenset[str] = frozenset()
    broad: bool = False


@dataclass(frozen=True)
class Place:
    latitude: float
    longitude: float
    accuracy: float = 0


@dataclass
class Sighting:
    """What is about to be sent."""

    photo_id: int
    taxon: Taxon | None
    date: str
    times: list[datetime]
    place: Place | None


@dataclass
class Existing:
    """One observation that already exists, from the account, the catalog or both."""

    id: int
    url: str
    taxa: list[Taxon]
    date: str
    times: list[datetime]
    place: Place | None = None
    place_hidden: bool = False
    image: str | None = None
    listed: bool = False
    sent: list[JsonDict] = field(default_factory=list)


def _wall_clock(value: object) -> datetime | None:
    """The local time as written. Cameras store no zone, so an offset is dropped, never applied."""
    try:
        return datetime.fromisoformat(str(value)).replace(tzinfo=None)
    except ValueError:
        return None


def _day(value: object) -> str:
    try:
        return date.fromisoformat(str(value or "")[:10]).isoformat()
    except ValueError:
        return ""


def _place(latitude: object, longitude: object, accuracy: object = None) -> Place | None:
    if not isinstance(latitude, int | float) or not isinstance(longitude, int | float):
        return None
    return Place(latitude, longitude, float(accuracy) if isinstance(accuracy, int | float) else 0)


def _observed_place(row: JsonDict) -> tuple[Place | None, bool]:
    """The observation's point, and whether iNaturalist withholds the exact one."""
    exact = row.get("private_location")
    if not exact and row.get("obscured"):
        return None, True
    parts = str(exact or row.get("location") or "").split(",")
    try:
        latitude, longitude = map(float, parts)
    except ValueError:
        return None, False
    return _place(latitude, longitude, row.get("positional_accuracy")), False


def _from_account(row: JsonDict) -> Existing:
    from inat import INAT_RAILS

    raw = row.get("taxon") or {}
    names = [raw.get("name"), raw.get("preferred_common_name")]
    guess = str(row.get("species_guess") or "")
    taxa = []
    if raw.get("id"):
        rank = raw.get("rank_level")
        taxa = [Taxon(
            name=str(raw.get("preferred_common_name") or raw.get("name") or guess), id=raw["id"],
            lineage=frozenset([raw["id"], *(raw.get("ancestor_ids") or [])]),
            aliases=frozenset(keyword_match_key(str(name)) for name in names if name),
            broad=rank is not None and rank > SPECIES_RANK_LEVEL,
        )]
    place, hidden = _observed_place(row)
    observed = _wall_clock(row["time_observed_at"]) if row.get("time_observed_at") else None
    photos = row.get("photos") or [{}]
    image = str(photos[0].get("url") or "")
    return Existing(
        id=row["id"], url=f"{INAT_RAILS}/observations/{row['id']}", taxa=taxa,
        date=_day(row.get("observed_on")), times=[observed] if observed else [],
        place=place, place_hidden=hidden, image=image if image.startswith("https://") else None, listed=True,
    )


def _relation(wanted: Taxon | None, taxa: list[Taxon]) -> Relation:
    """How the existing identification compares, by its closest taxon."""
    if wanted is None or not taxa:
        return "unknown"
    found: set[Relation] = set()
    for taxon in taxa:
        if wanted.aliases & taxon.aliases or (wanted.id is not None and wanted.id in taxon.lineage):
            found.add("same")
        elif taxon.id is not None and taxon.id in wanted.lineage:
            found.add("broader")
        elif wanted.id is None or taxon.id is None or (taxon.broad and len(wanted.lineage) < 2):
            found.add("unknown")
    for relation in ("same", "broader", "unknown"):
        if relation in found:
            return relation
    return "different"


def _count(number: int, noun: str) -> str:
    return f"{number:,} {noun}{'' if number == 1 else 's'}"


def _time_reason(gap: timedelta | None, sighting: Sighting) -> str:
    if gap is None:
        return ("same day, with no time on iNaturalist to compare" if sighting.times
                else "same day, with no capture time to compare")
    seconds = round(gap.total_seconds())
    if gap <= SAME_FRAME:
        return "same capture time"
    return _count(seconds, "second") + " apart" if seconds < 60 else _count(round(seconds / 60), "minute") + " apart"


def _compare(sighting: Sighting, other: Existing) -> tuple[float, list[str]] | None:
    """Return a sort key and the reasons ``other`` may be the same sighting, or None."""
    gaps = [abs(a - b) for a in sighting.times for b in other.times]
    gap = min(gaps) if gaps else None
    relation = _relation(sighting.taxon, other.taxa)
    distance = None
    if sighting.place and other.place:
        distance = distance_meters(
            {"latitude": sighting.place.latitude, "longitude": sighting.place.longitude},
            {"latitude": other.place.latitude, "longitude": other.place.longitude},
        )
        far = distance > NEARBY_METERS + sighting.place.accuracy + other.place.accuracy
    else:
        far = False
    if gap is not None and gap <= SAME_FRAME:
        pass  # One observer took both, whatever the name or a wrong GPS fix says.
    elif far or relation == "different":
        return None
    elif gap is None:
        if relation != "same" or not sighting.date or sighting.date != other.date:
            return None
    elif gap > (SAME_SPECIES if relation == "same" else UNCERTAIN_SPECIES):
        return None

    reasons = [_time_reason(gap, sighting)]
    if distance is not None:
        reasons.append(f"{round(distance)} m away" if distance < 1000 else f"{distance / 1000:,.1f} km away")
    elif other.place_hidden:
        reasons.append("exact location hidden")
    if relation == "different":
        reasons.append("different species")
    elif relation == "broader":
        reasons.append("less specific identification")
    elif relation == "unknown" and other.taxa:
        reasons.append("species not compared")
    return (gap if gap is not None else SAME_SPECIES).total_seconds(), reasons


class DuplicateCheck:
    """Compare several sightings, reading each range of dates from the account once."""

    def __init__(self, db: Database, read: ReadAccount | None) -> None:
        self.db = db
        self.read = read
        self.resolver = SpeciesResolver(db=db)
        self._days: dict[tuple[str, str], tuple[list[JsonDict], int]] = {}

    def _taxon(self, name: str, inat_id: int | None = None) -> Taxon | None:
        if not name and not inat_id:
            return None
        identity = self.resolver.resolve(name)
        taxon_id = inat_id or identity.taxon_id
        names = {name, identity.display_name, identity.scientific_name}
        lineage = {taxon_id, *self.db.taxa.ancestor_inat_ids(taxon_id)} if taxon_id else set()
        return Taxon(name=name, id=taxon_id, lineage=frozenset(lineage),
                     aliases=frozenset(keyword_match_key(n) for n in names if n))

    def _sighting(self, item: JsonDict) -> Sighting:
        ids = [item["photo_id"], *item.get("additional_photo_ids", [])]
        rows = self.db.photos.get_by_ids(ids)
        lead = rows.get(item["photo_id"])
        captured = [time for pid in ids if pid in rows and (time := _wall_clock(rows[pid]["timestamp"]))]
        chosen = _day(item.get("observed_on"))
        taken = _day(lead["timestamp"]) if lead else ""
        # A date changed in the dialog says the camera clock was wrong.
        times = [] if chosen and chosen != taken else captured
        place = _place(item.get("latitude"), item.get("longitude"), item.get("positional_accuracy"))
        if place is None:
            found = photo_locations.get_effective_photo_location(self.db, item["photo_id"])
            place = _place(found["latitude"], found["longitude"], found.get("accuracy_m")) if found else None
        return Sighting(item["photo_id"], self._taxon(item.get("taxon_name") or "", item.get("taxon_id")),
                        chosen or taken, times, place)

    def _account(self, start: str, end: str) -> tuple[list[JsonDict], int]:
        if self.read is None:
            return [], 0
        if (start, end) not in self._days:
            self._days[start, end] = self.read(start, end)
        return self._days[start, end]

    def _sent_taxa(self, photo_ids: Iterable[int]) -> list[Taxon]:
        ids = list(photo_ids)
        names = {name for row in self.db.photo_species.get_species_for_photos(ids).values() for name in row}
        if not names:
            names = {row["species"] for row in self.db.predictions.top_unrejected_by_photo(ids).values()}
        return [taxon for name in sorted(names) if (taxon := self._taxon(name))]

    def _add_sent(self, found: dict[int, Existing], sighting: Sighting) -> None:
        """Give observations Vireo sent their capture times, and add those the account search lacks."""
        first = min(sighting.times, default=None)
        last = max(sighting.times, default=None)
        rows = self.db.inat.sent_photos(
            found, (first - SAME_SPECIES).isoformat() if first else "",
            (last + SAME_SPECIES).isoformat() if last else "",
        )
        by_id: dict[int, list[JsonDict]] = {}
        for row in rows:
            by_id.setdefault(row["observation_id"], []).append(row)
        for obs_id, photos in by_id.items():
            times = [time for row in photos if (time := _wall_clock(row["timestamp"]))]
            if obs_id not in found:
                where = photo_locations.get_effective_photo_location(
                    self.db, photos[0]["photo_id"], verify_workspace=False)
                found[obs_id] = Existing(
                    id=obs_id, url=photos[0]["observation_url"],
                    taxa=self._sent_taxa(row["photo_id"] for row in photos),
                    date=_day(photos[0]["timestamp"]), times=times,
                    place=_place(where["latitude"], where["longitude"], where.get("accuracy_m")) if where else None,
                )
            existing = found[obs_id]
            existing.sent = photos
            if existing.date == _day(photos[0]["timestamp"]):
                existing.times = times or existing.times

    def find(self, item: JsonDict) -> JsonDict:
        """Return ``matches`` for one observation, with what the account search covered."""
        sighting = self._sighting(item)
        days = [day for day in (
            sighting.date,
            *((time + step).date().isoformat() for time in sighting.times for step in (-SAME_SPECIES, SAME_SPECIES)),
        ) if day]
        rows, total = self._account(min(days), max(days)) if days else ([], 0)
        found = {row["id"]: _from_account(row) for row in rows}
        self._add_sent(found, sighting)
        # The dialog already warns about the photo's own observation.
        own = self.db.inat.get_submissions([sighting.photo_id]).get(sighting.photo_id)
        if own:
            found.pop(own["observation_id"], None)
        matches = []
        for existing in found.values():
            if compared := _compare(sighting, existing):
                missing = self.read is not None and total <= len(rows) and not existing.listed
                matches.append((compared[0], -existing.id, self._match(existing, compared[1], missing)))
        matches.sort(key=lambda match: match[:2])
        return {
            "photo_id": sighting.photo_id, "matches": [match[2] for match in matches],
            "start": min(days, default=""), "end": max(days, default=""),
            "read": len(rows), "total": total,
        }

    def _match(self, existing: Existing, reasons: list[str], missing: bool) -> JsonDict:
        sent = existing.sent[0] if existing.sent else None
        if sent:
            reasons = [*reasons, "sent from Vireo as " + sent["filename"]]
            if missing:
                reasons.append("not found in the iNaturalist search")
        return {
            "observation_id": existing.id, "url": existing.url,
            "species": " / ".join(taxon.name for taxon in existing.taxa) or "No identification",
            "observed": existing.times[0].isoformat(" ", "minutes") if existing.times else existing.date,
            "image_url": existing.image, "photo_id": sent["photo_id"] if sent else None,
            "reasons": reasons,
        }


def coverage(result: JsonDict, login: str, *, public_only: bool) -> str:
    """Say which of the account's observations the search looked at."""
    if not result["start"]:
        return "This photo has no date, so Vireo could not look for duplicates."
    dates = result["start"] if result["start"] == result["end"] else f"{result['start']} to {result['end']}"
    if result["read"] < result["total"]:
        text = f"Checked the latest {result['read']:,} of {_count(result['total'], 'observation')} by {login} from {dates}."
    elif not result["total"]:
        text = f"{login} has no iNaturalist observations from {dates}."
    else:
        text = f"Checked {_count(result['total'], 'iNaturalist observation')} by {login} from {dates}."
    if public_only:
        text += " Vireo could read only public details, so a private or obscured observation could be missed."
    return text
