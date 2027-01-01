"""Private, catalog-specific website preferences supplied by the photographer.

A reviewer can record an explicit comparison even with the photo drive
offline. The running app owns the catalog. This command reads membership
through the catalog repository and writes only the private feedback file.
"""

import argparse
import json
import sqlite3
import time
from contextlib import closing, contextmanager
from pathlib import Path

from artifact_flight import atomic_write_bytes
from representative_quality import WEIGHTS, catalog_comparison, personalized, prominence

PREFIX = "representatives.v1."


def location(database, catalog):
    path = Path(database).resolve()
    return path.with_name(f"{path.name}.representatives-{catalog}.json")


def load(path):
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return {"version": 1, "choices": [], "excluded": []}
    if data.get("version") != 1:
        raise ValueError("Unknown species feedback format")
    return data


def preferences(db):
    data = load(location(db._db_path, db.catalog_key))
    # A later in-app decision can supersede a comparison delegated to an
    # agent, even when "Keep current" did not change an existing Highlight.
    kept = db.meta.prefixed(PREFIX + "kept.")
    data["choices"].extend(json.loads(raw) for raw in kept.values())
    data["choices"].sort(key=lambda c: c.get("at", 0))
    return data


def examples(db, feedback):
    local = json.loads(db.meta.get(PREFIX + "examples") or "[]")
    explicit = [dict(c["delta"], at=c.get("at", 0)) for c in feedback["choices"] if c.get("delta")]
    return sorted(explicit + local, key=lambda example: example.get("at", 0))


def weights(db, feedback):
    return personalized(examples(db, feedback))


def site_policy(db):
    feedback = preferences(db)
    return dict(feedback, weights=weights(db, feedback))


def matches(record, entry):
    if record.get("taxon_id") and entry.get("taxon_id"):
        return record["taxon_id"] == entry["taxon_id"]
    return record["species"].casefold() == (entry.get("species") or "").casefold()


def excluded(feedback, entry):
    return any(matches(item, entry) for item in feedback["excluded"])


def choice(feedback, entry):
    """Never reach outside a publication scope, or overrule a manual Highlight."""
    decision = entry.get("best_decision") or {}
    photos = entry["photos"]
    if not photos or (photos[0].get("is_highlighted") and not decision.get("agent_selected")):
        return None
    # A published representative is an incumbent, never a training example.
    # It can be challenged in review just like a prior explicit choice.
    records = decision_signature(feedback, entry)
    if not records:
        return None
    record = records[-1]
    return next((p for p in photos if p["id"] == record["preferred"] and
                 p["filename"] == record["filename"] and eligible(p)), None)


def eligible(photo):
    return photo.get("species_presence", "subject") == "subject" and not any(
        photo.get(field) for field in ("scored_on_other_subject", "scored_region_is_background", "empty_subject_mask")
    )


def decision_signature(feedback, entry):
    """Only a changed decision for this species can make an open comparison stale."""
    return [c for group in ("published", "choices") for c in feedback.get(group, ()) if matches(c, entry)]


def apply(feedback, entry):
    """Apply only inside the website's scoped pool, before truncation by count."""
    if not feedback:
        return True
    if excluded(feedback, entry):
        return False
    preferred = choice(feedback, entry)
    photos = entry["photos"]
    if preferred:
        entry.update(best_source="publication", best_decision={"kind": "publication", "photo_id": preferred["id"]})
    elif photos and "weights" in feedback:
        first = photos[0]
        if not first.get("is_highlighted") and eligible(first) and first.get("subject_detail") is not None:
            # A bad segmentation may give a distant silhouette an enormous
            # area. Require matching detail evidence and corroboration from
            # the existing photographic score before moving it on a site.
            tier = [p for p in photos if eligible(p) and p.get("subject_detail") is not None
                    and (p.get("flag") == "flagged") == (first.get("flag") == "flagged")
                    and (p.get("highlight_score") or 0) >= (first.get("highlight_score") or 0) - .03]
            pair = catalog_comparison(tier, feedback["weights"])
            if pair:
                preferred = next(p for p in tier if p["id"] == pair["proposed"]["id"])
    if preferred:
        # Promote a reviewed burst mate without spending a second slot on
        # the old lead of its moment.
        if preferred.get("burst_mate"):
            from highlights_payload import _row_bursts

            bursts = _row_bursts(photos)
            burst = bursts.get(preferred["id"])
            if burst is not None:
                for photo in photos:
                    if bursts.get(photo["id"]) == burst:
                        photo["burst_mate"] = photo is not preferred
        photos.insert(0, photos.pop(photos.index(preferred)))
        entry.update(best_timestamp=preferred.get("timestamp"), best_quality=preferred.get("quality_score"))
        if (entry.get("best_decision") or {}).get("photo_id") != preferred["id"]:
            entry.update(best_source="algorithm", best_decision={"kind": "score", "photo_id": preferred["id"]})
    return True


def _signals(row):
    # Use only original geometry on both sides. Small thumbnails cannot
    # establish eye sharpness or predict the exposure of a finished edit.
    width, height = row["subject_box_w"], row["subject_box_h"]
    if not width or not height or row["empty_subject_mask"] or row["scenery_mask"]:
        return {}
    area = min(width * height, row["subject_size"] or width * height)
    result = {"prominence": prominence(area)}
    if row["width"] and row["height"]:
        result["resolution"] = min(1., (area * row["width"] * row["height"]) ** .5 / 1600)
    return result


def record(data, rows, species, preferred, other, reason, criterion=None):
    """One vote per pair. Reversing a preference replaces the earlier vote."""
    # A photo may carry an alias (common or scientific keyword) of the same
    # taxon, as the Life List groups them. Unlinked species match by name.
    named = [r for r in rows if r["species"].casefold() == species.casefold()]
    taxa = {r["taxon_id"] for r in named if r["taxon_id"]}
    photos = {r["id"]: r for r in rows if r["taxon_id"] in taxa}
    photos.update((r["id"], r) for r in named)
    if preferred == other or preferred not in photos or other not in photos:
        raise ValueError("Choose two distinct confirmed photos of the same species in this catalog.")
    a, b = photos[preferred], photos[other]
    if a["taxon_id"] != b["taxon_id"] or not reason.strip():
        raise ValueError("Check the species and provide the photographer's reason.")
    if criterion:
        # The user explicitly identified the winning attribute. Do not infer
        # a preference for unrelated properties (such as a darker exposure).
        if criterion not in WEIGHTS:
            raise ValueError("Unknown comparison criterion.")
        delta = {criterion: 1.0}
    else:
        left, right = _signals(a), _signals(b)
        delta = {k: left[k] - right[k] for k in left.keys() & right.keys()}
    item = dict(species=species, taxon_id=a["taxon_id"], preferred=preferred, other=other,
                filename=a["filename"], reason=reason.strip(), delta=delta, at=time.time_ns())
    choices = [c for c in data["choices"] if not (matches(c, item)
               and {c["preferred"], c["other"]} == {preferred, other})]
    data["choices"] = [*choices, item]
    return item


def record_pair(data, repo, species, preferred, other, reason, criterion=None):
    if (not isinstance(species, str) or not species.strip() or not isinstance(reason, str)
            or not reason.strip() or len(reason) > 500):
        raise ValueError("Provide the species and the photographer's reason in up to 500 characters.")
    if any(type(pid) is not int or not 0 < pid < 2**63 for pid in (preferred, other)):
        raise ValueError("Choose two valid photo IDs.")
    if criterion is not None and (not isinstance(criterion, str) or criterion not in WEIGHTS):
        raise ValueError("Unknown comparison criterion.")
    rows = repo.get_life_list_candidates(photo_ids=[preferred, other], include_offline_folders=True)
    return record(data, rows, species.strip(), preferred, other, reason, criterion)


def sync_published(data, repo, path):
    """Read a Vireo field guide as data. Never run scripts from the website."""
    script = path.read_text(encoding="utf-8")
    _, marker, raw = script.partition("const vireoGuide = ")
    if not marker:
        raise ValueError("Choose the published Vireo guide-data.js file.")
    guide = json.loads(raw.strip().removesuffix(";"))
    groups = [g for family in guide["families"] for g in family["genera"]]
    species = [s for group in groups for s in group["species"]]
    species.extend(s for s in guide.get("others", ()) if s.get("href") != "highlights.html")
    first = [(s, int(s["photos"][0]["id"])) for s in species if s["photos"]]
    if not first:
        raise ValueError("This guide has no species photographs.")
    rows = repo.get_life_list_candidates(photo_ids=[pid for _, pid in first], include_offline_folders=True)
    by_photo = {}
    for row in rows:
        by_photo.setdefault(row["id"], []).append(row)
    result = []
    for item, pid in first:
        scientific = (item.get("scientific") or "").casefold()
        found = [r for r in by_photo.get(pid, ()) if r["species"].casefold() == item["name"].casefold()
                 or (scientific and (r["scientific_name"] or "").casefold() == scientific)]
        # A photo tagged with several keywords of one taxon (common and
        # scientific aliases) yields one row per keyword; keep one per taxon.
        found.sort(key=lambda r: r["species"].casefold() != item["name"].casefold())
        linked = {}
        for r in found:
            if r["taxon_id"] is not None:
                linked.setdefault(r["taxon_id"], r)
        found = [r for r in found if r["taxon_id"] is None or linked[r["taxon_id"]] is r]
        if len(found) != 1:
            raise ValueError(f"Check the catalog and the published photo for {item['name']} ({pid}).")
        row = found[0]
        result.append(dict(species=row["species"], taxon_id=row["taxon_id"], preferred=pid, filename=row["filename"]))
    data["published"] = result
    return {"published": len(result)}


def update(data, repo, args):
    if args.action == "sync-published":
        return sync_published(data, repo, args.guide)
    species = args.species.strip()
    if args.action == "prefer":
        return record_pair(data, repo, species, args.preferred, args.other, args.reason, args.criterion)
    if args.action == "forget":
        data["choices"] = [c for c in data["choices"] if c["species"].casefold() != species.casefold()]
        return {"forgot": species}
    return set_exclusion(data, repo, species, args.action == "exclude")


def set_exclusion(data, repo, species, exclude):
    if not exclude:
        data["excluded"] = [c for c in data["excluded"] if c["species"].casefold() != species.casefold()]
        return {"excluded": data["excluded"]}
    taxa = {r["taxon_id"] for r in repo.get_life_list_keywords() if r["species"].casefold() == species.casefold()}
    if len(taxa) != 1:
        raise ValueError("Use an unambiguous species name from the catalog.")
    item = dict(species=species, taxon_id=taxa.pop())
    data["excluded"] = [c for c in data["excluded"] if not matches(c, item)]
    data["excluded"].append(item)
    return {"excluded": data["excluded"]}


@contextmanager
def edit(path):
    """Serialize the command and desktop app, replacing only complete records."""
    lock = path.with_suffix(".lock")
    try:
        lock.touch(exist_ok=False)
    except FileExistsError as exc:
        raise ValueError("Another reviewer is saving preferences. Try again.") from exc
    try:
        data = load(path)
        yield data
        atomic_write_bytes(json.dumps(data, allow_nan=False).encode(), str(path))
    finally:
        lock.unlink(missing_ok=True)


def main():
    from repositories.species_curation import SpeciesCurationRepository
    from review_client import Client

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--catalog", type=int, required=True)
    commands = parser.add_subparsers(dest="action", required=True)
    commands.add_parser("list")
    commands.add_parser("sync-published").add_argument("guide", type=Path)
    for action in ("prefer", "exclude", "include", "forget"):
        command = commands.add_parser(action)
        command.add_argument("species")
        command.add_argument("--user-confirmed", action="store_true", required=True)
        if action == "prefer":
            command.add_argument("preferred", type=int)
            command.add_argument("other", type=int)
            command.add_argument("--reason", required=True)
            command.add_argument("--criterion", choices=sorted(WEIGHTS))
    args = parser.parse_args()
    client = Client(args.catalog)
    path = location(client.catalog, args.catalog)
    if args.action == "list":
        print(json.dumps(load(path), indent=2))
        return
    with edit(path) as data:
        with closing(sqlite3.connect(Path(client.catalog).as_uri() + "?mode=ro", uri=True)) as conn:
            conn.row_factory = sqlite3.Row
            result = update(data, SpeciesCurationRepository(conn, lambda: args.catalog), args)
        client.active()
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
