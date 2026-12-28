"""Read one eBird checklist without sending local photo data to Cornell."""

from __future__ import annotations

import re
from datetime import datetime, timedelta
from math import isfinite
from typing import TYPE_CHECKING, Any

import requests
from location_review import has_usable_coordinates

if TYPE_CHECKING:
    from services.service_types import JsonDict


def checklist_id(value: object) -> str:
    text = value.strip() if isinstance(value, str) else ""
    if "/tripreport/" in text:
        raise ValueError("Open one checklist in the trip report and paste its checklist link here.")
    match = re.fullmatch(r"(?:(?:https?://)?(?:www\.)?ebird\.org/(?:[a-z-]+/)?checklist/)?"
                         r"(S[0-9]{1,16})/?(?:[?#].*)?", text, re.I | re.ASCII)
    if not match:
        raise ValueError("Enter an eBird checklist link or an ID such as S12345678.")
    return match[1].upper()


def _get(path: str, key: str, **params: str) -> Any:
    try:
        response = requests.get("https://api.ebird.org/v2/" + path, params=params,
                                headers={"X-eBirdApiToken": key}, timeout=(5, 20), allow_redirects=False)
        if response.status_code in (400, 403, 404) and path.startswith("ref/hotspot/"):
            return {}
        if response.status_code in (401, 403):
            raise ValueError("eBird denied access. Check your personal API key and checklist visibility.")
        if response.status_code == 429:
            raise ValueError("eBird’s request limit was reached. Try again later.")
        if response.status_code != 200:
            raise ValueError("Could not retrieve eBird data. Check the checklist ID and try again.")
        return response.json()
    except requests.RequestException:
        raise ValueError("Could not read eBird’s response. Check your connection and try again.") from None


def _taxa(codes: list[str], key: str) -> list[JsonDict]:
    taxa = {}
    for i in range(0, len(codes), 100):
        batch = codes[i:i + 100]
        rows = _get("ref/taxonomy/ebird", key, fmt="json", species=",".join(batch))
        if not isinstance(rows, list):
            raise ValueError("Unexpected eBird taxonomy response.")
        for row in rows:
            if not isinstance(row, dict) or row.get("speciesCode") not in batch:
                raise ValueError("Unexpected eBird taxonomy entry.")
            code = row["speciesCode"]
            if not all(isinstance(row.get(k), str) and row[k].strip() for k in ("comName", "sciName", "category")):
                raise ValueError("Incomplete eBird taxonomy entry.")
            taxa[code] = dict(code=code, label=row["comName"], scientific_name=row["sciName"],
                              category=row["category"])
    # Keep obsolete or unresolved codes visible, without guessing at their identity.
    return [taxa.get(code, dict(code=code, label=code, scientific_name="", category="unknown")) for code in codes]


def _window(data: JsonDict) -> tuple[datetime, datetime, bool]:
    # The checklist header may use UTC while the observations use local wall time.
    times = {row.get("obsDt") for row in data["obs"] if isinstance(row.get("obsDt"), str)}
    if len(times) > 1:
        raise ValueError("This checklist has conflicting observation times. Check the original on eBird.")
    stamp = next(iter(times), data.get("obsDt"))
    try:
        start = datetime.fromisoformat(str(stamp)).replace(tzinfo=None)
        hours = float(data.get("durationHrs") or 0)
    except (ValueError, TypeError, OverflowError):
        raise ValueError("The eBird date or duration is unreadable.") from None
    if not isfinite(hours) or not 0 <= hours <= 24 or start.year >= 9999:
        raise ValueError("Check the date and duration on eBird.")
    if not times or data.get("obsTimeValid") is False or not hours or len(str(stamp)) < 16:
        day = start.replace(hour=0, minute=0, second=0, microsecond=0)
        return day, day + timedelta(days=1), False
    return start, start + timedelta(minutes=max(1, round(hours * 60))), True


def fetch(checklist: object, token: object) -> JsonDict:
    sub = checklist_id(checklist)
    key = token.strip() if isinstance(token, str) else ""
    if not re.fullmatch(r"[!-~]{1,256}", key):
        raise ValueError("Enter your personal eBird API key.")
    data = _get("product/checklist/view/" + sub, key)
    if not isinstance(data, dict) or data.get("subId") != sub or not isinstance(data.get("obs"), list):
        raise ValueError("eBird did not return the requested checklist.")
    codes = {}
    for row in data["obs"]:
        code = row.get("speciesCode") if isinstance(row, dict) else None
        if not isinstance(code, str) or not re.fullmatch("[a-z0-9]{1,32}", code):
            raise ValueError("An eBird observation has no usable species code.")
        codes[code] = None
    start, end, timed = _window(data)
    loc = data.get("locId")
    place = data.get("loc") or {}
    if not place and isinstance(loc, str) and re.fullmatch("L[0-9]+", loc):
        place = _get("ref/hotspot/info/" + loc, key)
    if not isinstance(place, dict) or place.get("locId", loc) != loc:
        raise ValueError("Unexpected location in eBird’s response.")
    coords: JsonDict = dict(latitude=place.get("latitude", place.get("lat")), longitude=place.get("longitude", place.get("lng")))
    point = {k: float(v) for k, v in coords.items()} if has_usable_coordinates(coords) else None
    return dict(id=sub, place=place.get("name") or place.get("locName") or loc or "Unknown location",
                start=start, end=end, timed=timed, point=point,
                taxa=_taxa(list(codes), key))
