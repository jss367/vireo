"""The photos worth measuring when a website species was picked unmeasured.

Until Process measures the detail in the animal, Vireo cannot tell which photo
of a species is sharpest, so its website photo is a flagged pick, one that
scored well on weaker evidence, or simply the earliest. Measuring
every photo of every such species can take days. Measuring the likeliest few of
each species is enough to rank them, so this chooses those: picks and rated
photos first, then the ones where the animal is largest, from as many days and
moments as the species has.
"""

from __future__ import annotations

from collections import defaultdict
from itertools import zip_longest
from typing import TYPE_CHECKING, Any

from publication_species import lacks_detail

if TYPE_CHECKING:
    from collections.abc import Iterable, Mapping, Sequence

    from db import Database
    from services.service_types import JsonDict

#: How many photos of one species are measured.
PER_SPECIES = 20
#: Most frames taken from one moment: neighbors in a burst look alike.
PER_MOMENT = 3
#: The Process stages that outline the animal and measure it, and nothing else.
#: Species names, flags and review results stay as they are.
MEASURE_ONLY: JsonDict = {
    "skip_classify": True, "skip_extract_masks": False, "skip_eye_keypoints": True,
    "eye_detect_override": False, "skip_regroup": True, "review_mode": None, "miss_enabled": False,
}


def _take_turns(groups: Iterable[Sequence[Any]]) -> list[Any]:
    """The first of each group, then the second of each, and so on."""
    missing = object()
    return [item for turn in zip_longest(*groups, fillvalue=missing) for item in turn if item is not missing]


def likeliest(moments: Iterable[Sequence[JsonDict]], sizes: Mapping[int, float], limit: int = PER_SPECIES) -> list[int]:
    """Up to ``limit`` photo IDs of one species, the likeliest website photos first."""
    def promise(photo: JsonDict) -> tuple[bool, float, float]:
        return photo["flag"] == "flagged", photo.get("rating") or 0, sizes.get(photo["id"], 0.0)

    def by_best(groups: Iterable[list[JsonDict]]) -> list[list[JsonDict]]:
        return sorted(groups, key=lambda group: promise(group[0]), reverse=True)

    days: dict[str, list[list[JsonDict]]] = defaultdict(list)
    for moment in moments:
        frames = sorted(moment, key=promise, reverse=True)[:PER_MOMENT]
        if frames:
            days[(frames[0].get("timestamp") or "")[:10]].append(frames)
    queue = _take_turns(by_best(_take_turns(by_best(day)) for day in days.values()))
    return [photo["id"] for photo in queue[:limit]]


def choose(db: Database, rows: Iterable[tuple[str, Sequence[Sequence[JsonDict]]]]) -> JsonDict:
    """What to measure for ``SelectionReview.unmeasured_moments``.

    Only photos with a located animal can be measured without identifying them
    again. ``no_animal`` names the species that have none, and ``offline`` the
    ones whose photos are all in folders Vireo cannot reach now.
    """
    ready: dict[str, list[list[JsonDict]]] = {}
    no_animal, offline = [], []
    for species, moments in rows:
        located = [[p for p in m if p.get("animal_located") and lacks_detail(p)] for m in moments]
        reachable = [[p for p in m if not p.get("offline")] for m in located]
        if any(reachable):
            ready[species] = reachable
        else:
            (offline if any(located) else no_animal).append(species)
    sizes = db.detections.largest_animal_sizes(
        [p["id"] for moments in ready.values() for m in moments for p in m])
    chosen = {pid: None for moments in ready.values() for pid in likeliest(moments, sizes)}
    return {
        "photo_ids": list(chosen), "species": len(ready), "no_animal": no_animal, "offline": offline,
        "process": MEASURE_ONLY,
    }
