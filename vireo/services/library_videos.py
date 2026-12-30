"""Video clips that match a Browse view, shown among its photos.

Clips are indexed in their own table and never join a photo set, so every
count, selection and action in the Library stays photo-only. A view's filters
are written for photos. The ones a clip can answer (dates, ratings, flags,
folders, file properties, words, keywords and confirmed species) are applied
to it. Any other filter, such as Place or Camera, hides every clip, and the
answer names that filter so Browse can say why.
"""

from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING, Any

from filter_fields import FILTER_FIELDS
from metadata_search import WORD_SEARCH_OPS, SearchTerm
from repositories.videos import clip_ids_with_text, list_clips
from video_sightings import observed_at, species_identities

if TYPE_CHECKING:
    from collections.abc import Callable

    from db import Database
    from services.library_views import ResolvedView
    from services.service_types import JsonDict

# Rules on these fields read a column a clip has too. ``CollectionRepository``
# compiles them, so they mean the same for a clip as for a photo.
_COLUMN_FIELDS = frozenset({
    "all", "capture_period", "extension", "file_size", "filename", "flag", "folder", "height",
    "rating", "timestamp", "width",
})
_NAVIGATION_LABELS = {"place_branch": "Place", "top_predicted_species": "Predicted species"}


class _PhotosOnly(Exception):
    """This view holds photos only. The message names what limits it to them."""


def _names_match(op: str, value: Any, names: list[str]) -> bool:
    """Apply a text rule to a clip's several names, as a photo's tags are matched."""
    held = {name.casefold() for name in names}
    wanted = [str(item).casefold() for item in (value if isinstance(value, list) else [value])]
    if op in ("contains", "not_contains"):
        found = any(term in name for term in wanted for name in held)
    else:
        found = not held.isdisjoint(wanted)
    return found is not (op in ("not_contains", "is not", "not_in"))


class _ClipRules:
    """Rewrite a view's rules so that each one can be answered for a clip."""

    def __init__(self, db: Database, clips: list[JsonDict]) -> None:
        self.db = db
        self.clips = clips
        self._identities: dict[str, tuple[set[str], set[str]]] | None = None

    def matching(self, rules: list[JsonDict]) -> set[int]:
        node = self._translate({"mode": "all", "rules": rules})
        return self.db.library.source().clip_ids_for_rules(node, [
            {key: clip.get(key) for key in (
                "id", "name", "folder", "timestamp", "rating", "flag", "width", "height", "file_size", "extension",
            )} for clip in self.clips
        ])

    def _translate(self, node: JsonDict) -> JsonDict:
        if "rules" in node:
            return {"mode": node.get("mode", "all"), "rules": [self._translate(child) for child in node["rules"]]}
        field = node["field"]
        if field == "library_media":
            return self._clips(lambda clip: node.get("value") == "videos")
        if field == "available_photos":
            return self._clips(lambda clip: True)
        if field in _COLUMN_FIELDS:
            return node
        # A fixed list of photos never names a clip.
        if field == "photo_ids":
            return self._clips(lambda clip: False)
        translate = {
            "direct_folder": self._folder,
            "has_species": self._has_species,
            "keyword": self._keyword,
            "metadata": self._text,
            "species": self._species,
            "species_branch": self._branch,
            "taxon": self._taxon,
        }.get(field)
        if translate is None:
            label = _NAVIGATION_LABELS.get(field) or FILTER_FIELDS.get(field, {}).get("label")
            raise _PhotosOnly(f"the {label} filter" if label else "a photo filter")
        return translate(node.get("op", ""), node.get("value"))

    def _clips(self, test: Callable[[JsonDict], bool]) -> JsonDict:
        """A rule that holds for the clips passing ``test``."""
        return {"field": "photo_ids", "value": [clip["id"] for clip in self.clips if test(clip)]}

    def _folder(self, op: str, value: Any) -> JsonDict:
        # A clip's own folder need not be in the catalog, so compare paths.
        paths = self.db.folders.paths_by_id(value if isinstance(value, list) else [value]).values()
        if op == "under":
            return {"mode": "any", "rules": [{"field": "folder", "op": "under", "value": path} for path in paths]}
        chosen = {Path(path) for path in paths}
        return self._clips(lambda clip: Path(clip["folder"]) in chosen)

    def _has_species(self, op: str, value: Any) -> JsonDict:
        wanted = (value in (True, 1, "1", "true")) is (op != "is not")
        return self._clips(lambda clip: bool(clip["sightings"]) is wanted)

    def _species(self, op: str, value: Any) -> JsonDict:
        return self._clips(lambda clip: _names_match(op, value, _species(clip)))

    def _keyword(self, op: str, value: Any) -> JsonDict:
        if op in WORD_SEARCH_OPS:
            return self._with_text(SearchTerm(value, op), [
                (clip["id"], name, False) for clip in self.clips for name in (*clip["keywords"], *_species(clip))
            ])
        return self._clips(lambda clip: _names_match(op, value, [*clip["keywords"], *_species(clip)]))

    def _text(self, op: str, value: Any) -> JsonDict:
        rule = self._with_text(SearchTerm(value, "contains" if op == "not_contains" else op), [
            (clip["id"], text, text == clip["name"])
            for clip in self.clips
            for text in (clip["name"], clip["folder"], clip["timestamp"], *clip["keywords"], *_species(clip))
            if text
        ])
        return {"mode": "none", "rules": [rule]} if op == "not_contains" else rule

    def _with_text(self, term: SearchTerm, texts: list[tuple[int, str, bool]]) -> JsonDict:
        """A rule that holds for the clips with a text matching ``term``."""
        return {"field": "photo_ids", "value": sorted(clip_ids_with_text(self.db, term, texts))}

    def _identity(self, clip: JsonDict) -> tuple[set[str], set[str]]:
        """The taxa confirmed on a clip, and those with every group above them."""
        if self._identities is None:
            self._identities = species_identities(self.db, {name for row in self.clips for name in _species(row)})
        found = [self._identities[name] for name in _species(clip)]
        return set().union(*(own for own, _ in found)), set().union(*(lineage for _, lineage in found))

    def _taxon(self, op: str, value: Any) -> JsonDict:
        wanted = set(value)
        return self._clips(lambda clip: wanted.isdisjoint(self._identity(clip)[1]) is (op == "not_in"))

    def _branch(self, op: str, value: Any) -> JsonDict:
        if op == "unassigned":
            return self._clips(lambda clip: not clip["sightings"])
        if op == "under":
            return self._clips(lambda clip: value in self._identity(clip)[1])

        def chosen(clip: JsonDict) -> bool:
            if value not in self._identity(clip)[0]:
                return False
            # "Only" leaves out a clip that also shows something below this group.
            below = any(value in lineage and value not in own for own, lineage in (
                (self._identities or {})[name] for name in _species(clip)))
            return op != "only" or not below
        return self._clips(chosen)


def _species(clip: JsonDict) -> list[str]:
    return list(dict.fromkeys(sighting["species"] for sighting in clip["sightings"]))


def _read(db: Database) -> list[JsonDict]:
    clips = []
    for clip in list_clips(db):
        path = Path(clip["path"])
        clips.append({
            **clip,
            "folder": str(path.parent),
            "extension": path.suffix.lower(),
            "timestamp": observed_at({"captured": clip.get("captured"), "offset_us": 0}),
        })
    return clips


def in_view(resolved: ResolvedView) -> JsonDict:
    """The library's clips that match a view, or what keeps them all out of it."""
    clips = _read(resolved.db)
    result: JsonDict = {"clips": [], "total": len(clips), "hidden_by": None}
    if not clips:
        return result
    data = resolved.view.data
    try:
        if data["source"]["kind"] != "library":
            raise _PhotosOnly("this imported view")
        if resolved.saved and resolved.saved["snapshot"]:
            raise _PhotosOnly("this snapshot")
        if data.get("visual"):
            raise _PhotosOnly("visual search")
        rules = [*resolved.view_rules]
        if resolved.folder is not None:
            rules.append({"field": "direct_folder", "op": "under", "value": resolved.folder})
        matching = _ClipRules(resolved.db, clips).matching(rules)
    except _PhotosOnly as limit:
        result["hidden_by"] = str(limit)
        return result
    result["clips"] = [clip for clip in clips if clip["id"] in matching]
    return result


def species_counts(resolved: ResolvedView) -> list[JsonDict]:
    """One vote per matching clip even when the same species appears several times."""
    counts: dict[str, int] = {}
    for clip in in_view(resolved)["clips"]:
        for name in _species(clip):
            counts[name] = counts.get(name, 0) + 1
    return [{"value": name, "count": count} for name, count in counts.items()]
