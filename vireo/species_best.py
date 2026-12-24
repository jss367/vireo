"""The best photo of each species within a set of photos.

``build_species_best_payload`` answers "one photo per species for this trip,
this year, or everything" for any scope Browse can filter to. It is the
Highlights payload's own buckets and order, cut to the first photos of each
species, so the photo it names for a species is the photo the Highlights
page leads that species with over the same photos:

1. the species' highlights, ranked by the recorded comparisons, the newest
   one first among photos nobody has compared;
2. flagged picks, by Vireo's score;
3. everything else by Vireo's score, unanalyzed photos last. A photo
   whose score was measured on a background-like region (the detector
   boxed a leaf and missed the animal) counts as unanalyzed, and so does
   one of two birds side by side when Process measured the other, and one
   whose subject mask is empty (segmentation found no subject).
4. photos where the species is only in frame or outside the crop
   (``species_presence``); another bird's pick or score does not promote them.

Two things a reader of the list could otherwise not see are reported:

- ``meta.missing_folders``: the photos of the scope the list leaves out
  because their folder is marked missing (an unmounted drive), the folders,
  and the confirmed species on those photos that appear nowhere in the list.
  Their previews cannot be shown, so they are counted, not listed.
- With ``distinct_bursts``, each species lists only the best-ranked frame of
  each burst, so ``per_species`` photos are that many different moments.
  Bursts are ``burst_evidence.group_folder_bursts`` over each folder's
  frames, the grouping the burst listing and Best Batch use.

Each species carries a ``decision`` saying which of these put its first
photo there (``highlights_payload.best_decision``), so a reader can tell a
highlight from a photo Vireo guessed, and a settled highlight from two
nobody has compared.

A pure payload builder: a ``Database`` in, JSON-ready dicts out.
"""

from dataclasses import dataclass, field

from burst_evidence import group_folder_bursts
from highlights_payload import (
    apply_highlight_preferences,
    collect_highlight_buckets,
    species_canonicalizer,
)
from keyword_normalization import keyword_match_key
from services.species_choices import PhotoScope

MAX_PHOTOS_PER_SPECIES = 50
#: Decision kinds where nobody chose the photo: Vireo ordered it.
GUESSED_KINDS = frozenset({"score", "unanalyzed", "in_frame", "outside_crop"})


@dataclass(frozen=True)
class SpeciesBestQuery:
    """What one best-of-each-species payload covers."""

    scope: PhotoScope = field(default_factory=PhotoScope)
    species: str | None = None
    """Only this species, by name; None for every species in the scope."""
    per_species: int = 1
    """Photos per species, best first, clamped to 1..MAX_PHOTOS_PER_SPECIES."""
    include_unconfirmed: bool = False
    """Also list species held only by an unconfirmed prediction."""
    confidence_threshold: float = 0.70
    """The prediction confidence an unconfirmed species needs to be listed."""
    distinct_bursts: bool = False
    """List only the best-ranked frame of each burst in each species."""


def _photo_entry(photo):
    """The trimmed photo dict a species entry carries."""
    return {
        "id": photo["id"],
        "filename": photo["filename"],
        "timestamp": photo.get("timestamp"),
        "folder_name": photo.get("folder_name"),
        "rating": photo.get("rating") or 0,
        "flag": photo.get("flag") or "none",
        "species_presence": photo.get("species_presence") or "subject",
        "subject_species": photo.get("subject_species_list") or [],
        "quality_score": photo.get("quality_score"),
        "is_analyzed": bool(photo.get("is_analyzed")),
        "scored_region_is_background": bool(photo.get("scored_region_is_background")),
        "scored_on_other_subject": bool(photo.get("scored_on_other_subject")),
        "score_region": photo.get("score_region"),
        "highlight_score": photo.get("highlight_score"),
        "reasons": photo.get("reasons") or [],
        "is_highlighted": bool(photo.get("is_highlighted")),
        "highlight_rank": photo.get("highlight_rank"),
        "is_confirmed": bool(photo.get("has_accepted_species")),
        "predicted_confidence": photo.get("predicted_confidence"),
    }


def _burst_roots(db, folder_ids):
    """``{photo_id: burst id}`` for every frame of a burst in the folders.

    A burst is a row group of ``group_folder_bursts``. Groups that share a
    frame (a capture-time scope overlapping a filename run) are one burst.
    A photo in no group is absent: it is a moment of its own.
    """
    parent = {}

    def find(photo_id):
        while parent[photo_id] != photo_id:
            parent[photo_id] = parent[parent[photo_id]]
            photo_id = parent[photo_id]
        return photo_id

    for folder_id in sorted(folder_ids):
        for group in group_folder_bursts(db.photos.best_batch_folder_rows(folder_id)):
            ids = [row["id"] for row in group]
            for photo_id in ids:
                parent.setdefault(photo_id, photo_id)
            first = find(ids[0])
            for photo_id in ids[1:]:
                parent[find(photo_id)] = first
    return {photo_id: find(photo_id) for photo_id in parent}


def _bucket_bursts(db, buckets, candidates):
    """``_burst_roots`` over the folders that hold the buckets' photos."""
    listed = {p["id"] for bucket in buckets for p in bucket.get("photos") or []}
    return _burst_roots(
        db, {row["folder_id"] for row in candidates if row["id"] in listed},
    )


def _burst_leads(photos, bursts):
    """``photos`` (best first) grouped by burst: one list per burst, its
    best-ranked frame first, in the order the bursts' best frames rank."""
    groups = {}
    for photo in photos:
        # A burst id is the id of one of its frames, so a photo outside every
        # burst cannot collide with one when keyed by its own id.
        groups.setdefault(bursts.get(photo["id"], photo["id"]), []).append(photo)
    return list(groups.values())


def _species_entry(bucket, per_species, bursts=None):
    """One species of the list. ``bursts`` (``_burst_roots``) is given when
    only the best-ranked frame of each burst is to be listed."""
    decision = bucket.get("best_decision")
    photos = bucket.get("photos") or []
    entry = {
        "species": bucket["species"],
        "is_confirmed": bool(bucket.get("is_accepted")),
        "certainty": bucket.get("certainty"),
        "photo_count": len(photos),
        "decision": decision,
    }
    if bursts is None:
        entry["photos"] = [_photo_entry(p) for p in photos[:per_species]]
        return entry
    groups = _burst_leads(photos, bursts)
    entry["distinct_photo_count"] = len(groups)
    entry["photos"] = [
        {
            **_photo_entry(group[0]),
            "burst_frame_count": len(group),
            "burst_frame_ids": [p["id"] for p in group[1:]],
        }
        for group in groups[:per_species]
    ]
    return entry


def _missing_folders_note(photo_count, folders, species_count):
    """One sentence on what the list leaves out, None when it leaves nothing."""
    if not photo_count:
        return None
    photos = "1 photo is" if photo_count == 1 else f"{photo_count} photos are"
    where = folders[0]["path"] or folders[0]["name"] or "a folder with no path"
    if len(folders) > 1:
        where = f"{where} and {len(folders) - 1} more"
    owner = "its folder is" if photo_count == 1 else (
        "their folder is" if len(folders) == 1 else "their folders are"
    )
    unlisted = (
        "1 species confirmed on them is" if species_count == 1
        else f"{species_count} species confirmed on them are"
    )
    return (
        f"{photos} not listed: {owner} marked missing ({where}). "
        f"{unlisted} not in this list. Reconnect the drive, then choose Review "
        "on the missing folders notice and Check Again to include them."
    )


def _missing_folders(db, scope, canonicalize, entries, wanted):
    """``meta.missing_folders``: what the scope holds in folders marked missing.

    Sets each entry's ``missing_folder_photo_count`` (its confirmed photos
    there). ``wanted`` is the match key of the one species asked for, or
    None; with it, only that species' photos are counted.
    """
    curation = db.species_curation
    args = {"rules": scope.rules, "collection_id": scope.collection_id}
    folders = curation.get_missing_folder_highlight_folders(scope.folder_id, **args)
    tagged = curation.get_missing_folder_species_names(scope.folder_id, **args) if folders else {}
    names = {}
    photos_by_species = {}
    photos_by_folder = {}
    for photo_id, row in tagged.items():
        for name in row["species_names"]:
            species = canonicalize(name) or name
            key = keyword_match_key(species)
            if wanted not in (None, key):
                continue
            names.setdefault(key, species)
            photos_by_species.setdefault(key, set()).add(photo_id)
            photos_by_folder.setdefault(row["folder_id"], set()).add(photo_id)
    listed = set()
    for entry in entries:
        key = keyword_match_key(entry["species"])
        listed.add(key)
        entry["missing_folder_photo_count"] = len(photos_by_species.get(key, ()))
    if wanted is not None:
        folders = [
            {**folder, "photo_count": len(photos_by_folder[folder["id"]])}
            for folder in folders if folder["id"] in photos_by_folder
        ]
    unlisted = sorted(
        (name for key, name in names.items() if key not in listed),
        key=lambda name: (name.lower(), name),
    )
    photo_count = sum(folder["photo_count"] for folder in folders)
    return {
        "photo_count": photo_count,
        "species_count": len(unlisted),
        "species": unlisted,
        "folders": folders,
        "note": _missing_folders_note(photo_count, folders, len(unlisted)),
    }


def _species_key(species, canonicalize):
    """The match key of the species asked for, None when every species is."""
    if species is None:
        return None
    return keyword_match_key(canonicalize(species) or species)


def _matching_buckets(buckets, species, canonicalize):
    wanted = _species_key(species, canonicalize)
    if wanted is None:
        return buckets
    return [b for b in buckets if keyword_match_key(b["species"]) == wanted]


def build_species_best_payload(db, query=None):
    """The best photos of each species in ``query.scope``, best first.

    Species are listed alphabetically. A species held only by an unconfirmed
    prediction is left out unless ``include_unconfirmed`` is set, and
    ``meta.unconfirmed_species_omitted`` counts what that left out, so a
    short list is never mistaken for a complete one. ``meta.missing_folders``
    does the same for photos in folders marked missing. Raises ``ValueError``
    on a malformed rule tree or an unknown collection.
    """
    if query is None:
        query = SpeciesBestQuery()
    per_species = max(1, min(int(query.per_species), MAX_PHOTOS_PER_SPECIES))
    scope = query.scope
    canonicalize = species_canonicalizer(db)
    candidates = db.species_curation.get_highlights_candidates(
        scope.folder_id, min_quality=0.0,
        rules=scope.rules, collection_id=scope.collection_id,
    )
    seen_species = set()
    buckets, _unidentified = collect_highlight_buckets(
        candidates, query.confidence_threshold,
        "all" if query.include_unconfirmed else "confirmed",
        canonicalize_species=canonicalize, seen_species=seen_species,
    )
    buckets = _matching_buckets(buckets, query.species, canonicalize)
    # Species some candidate belongs to but the list does not show: the ones
    # held only by an unconfirmed prediction, when those are left out.
    wanted = _species_key(query.species, canonicalize)
    listed = {keyword_match_key(b["species"]) for b in buckets}
    unconfirmed_omitted = len({
        key for key in map(keyword_match_key, seen_species)
        if key not in listed and wanted in (None, key)
    })
    apply_highlight_preferences(db, buckets, lead_bursts=False)
    bursts = _bucket_bursts(db, buckets, candidates) if query.distinct_bursts else None
    entries = sorted(
        (_species_entry(bucket, per_species, bursts) for bucket in buckets),
        key=lambda e: (e["species"].lower(), e["species"]),
    )
    missing_folders = _missing_folders(db, scope, canonicalize, entries, wanted)
    kinds = [e["decision"]["kind"] for e in entries if e["decision"]]
    return {
        "species": entries,
        "meta": {
            "scope": scope.as_json(),
            "species_count": len(entries),
            "photos_considered": len(candidates),
            "per_species": per_species,
            "distinct_bursts": bool(query.distinct_bursts),
            "missing_folders": missing_folders,
            "include_unconfirmed": bool(query.include_unconfirmed),
            "unconfirmed_species_omitted": unconfirmed_omitted,
            "highlighted": kinds.count("highlight"),
            "needs_comparison": kinds.count("tie"),
            "guessed": sum(1 for kind in kinds if kind in GUESSED_KINDS),
        },
    }
