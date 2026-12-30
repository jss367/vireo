"""Confirmed, timestamped observations, separate from model output and XMP."""

import json
from collections import defaultdict
from datetime import datetime, timedelta
from pathlib import Path

from repositories.videos import clip_sightings, confirm_sighting, get_clip, remove_sighting, sighting_rows
from species_identity import SpeciesResolver
from video_frames import frame_time
from video_media import VideoError


def change_sighting(db, row, data):
    if "remove_id" in data:
        key = data["remove_id"]
        if type(key) is not int or not 0 < key < 2**63 or not remove_sighting(db, row, key):
            raise VideoError("Sighting unavailable. Refresh the video list.")
    else:
        raw = data.get("species")
        species = " ".join(raw.split()) if isinstance(raw, str) else ""
        if not 1 < len(species) <= 200 or not species.isprintable():
            raise VideoError("Enter a species name between 2 and 200 characters.")
        if not json.loads(row["metadata"]).get("duration"):
            raise VideoError("Rescan the clip with FFprobe before confirming a sighting.")
        seconds = frame_time(data, row)
        name = db.keyword_taxa.resolve_species_display(species) or species
        if not confirm_sighting(db, row, name, round(seconds * 1_000_000)):
            current = get_clip(db, row["id"])
            if not current or current["digest"] != row["digest"]:
                raise VideoError("Clip changed. Refresh the video list.")
    return clip_sightings(db, row["id"]).get(row["id"], [])


def _identity(db, name, linked, resolver):
    # Prefer an existing catalog link. Never choose between conflicting
    # catalog identities for the same spelling.
    candidates = linked.get(name.casefold(), set())
    taxon_id = None
    if len(candidates) == 1:
        taxon_id = next(iter(candidates))
    elif not candidates:
        resolved = resolver.resolve(name)
        if resolved.scientific_name and resolved.rank == "species":
            taxon_id = db.taxa.local_id_for_name(resolved.scientific_name)
    taxon = db.species_curation.get_taxon_by_id(taxon_id) if taxon_id else {}
    return {"species": name, "taxon_id": taxon_id, "taxon_rank": taxon.get("rank"),
            "common_name": taxon.get("common_name"), "scientific_name": taxon.get("name"),
            "inat_id": taxon.get("inat_id")}


def _identify(db, names):
    linked = defaultdict(set)
    for keyword in db.species_curation.get_life_list_keywords():
        linked[keyword["species"].casefold()].add(keyword["taxon_id"])
    resolver = SpeciesResolver(db=db)
    return {name: _identity(db, name, linked, resolver) for name in dict.fromkeys(names)}


def confirmed_rows(db):
    rows = sighting_rows(db, accepted_only=True)
    if not rows:
        return []
    identities = _identify(db, [row["species"] for row in rows])
    return [{**row, **identities[row["species"]]} for row in rows]


def species_identities(db, names):
    """``{name: (its own taxon identities, those with every group above it)}``.

    Identities are written as the sidebar's Species choices are. A name with
    no taxon has the identity of the species keyword spelled the same way,
    unless that spelling stands for several.
    """
    if not names:
        return {}
    own = {}
    for name, taxon in _identify(db, names).items():
        if not taxon["taxon_id"]:
            spelled = db.keywords.species_identities_named(name)
            own[name] = spelled if len(spelled) == 1 else set()
            continue
        own[name] = {f"taxon:{taxon['taxon_id']}"}
        if taxon["inat_id"]:
            own[name].add(f"inat:{taxon['inat_id']}")
    above = db.species_curation.get_ancestor_identities(set().union(*own.values()))
    return {name: (ids, ids.union(*(above[identity] for identity in ids))) for name, ids in own.items()}


def observed_at(row):
    if not row["captured"]:
        return None
    try:
        start = datetime.fromisoformat(row["captured"])
        # Match the photo catalog's local wall-clock timestamps.
        return (start + timedelta(microseconds=row["offset_us"])).replace(tzinfo=None).isoformat()
    except (TypeError, ValueError, OverflowError):
        return None


def video_encounters(rows):
    """Group one species within each clip using Vireo's encounter segmenter."""
    from encounters import segment_encounters

    clips = defaultdict(list)
    for row in rows:
        clips[row["video_id"]].append(row)
    result = []
    for clip_id, sightings in clips.items():
        first = sightings[0]
        # The segmenter needs relative gaps only. Avoid guessing capture
        # dates when the camera didn't record one.
        observations = [{
            "timestamp": datetime.min + timedelta(microseconds=s["offset_us"]),
            "species_top5": [(first["species"], 1.0)], "sighting": s,
        } for s in sightings]
        for group in segment_encounters(observations):
            members = [p["sighting"] for p in group["photos"]]
            result.append({
                "video_id": clip_id, "version": first["digest"], "filename": Path(first["path"]).name,
                "seconds": members[0]["offset_us"] / 1_000_000,
                "end_seconds": members[-1]["offset_us"] / 1_000_000,
                "timestamp": observed_at(members[0]), "sighting_count": len(members),
            })
    return sorted(result, key=lambda e: (e["timestamp"] is None, e["timestamp"] or "", e["seconds"]))
