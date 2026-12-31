"""Compare a species across shoots, separately from its saved Highlight order."""

import json
import logging
from collections import defaultdict
from datetime import datetime

from app_paths import media_root
from highlights_payload import _row_bursts, confirmed_species_names, ranked_confirmed_species
from publication import Publication
from publication_species import WebsiteSubjects
from representative_quality import WEIGHTS, explain, inspect_frame, personalized, score
from resource_ledger import ResourceWaitCancelled
from services import decision_history
from services.species_choices import choose_best
from site_selections import _digest, _settings, candidate_inputs

log = logging.getLogger(__name__)
PREFIX = "representatives.v1."
MIN_GAIN = 0.065


def read(db, key, default=None):
    value = db.meta.get(PREFIX + key)
    return json.loads(value) if value else default


def write(db, key, value):
    if value is None:
        db.meta.unset(PREFIX + key)
    else:
        db.meta.set(PREFIX + key, json.dumps(value, allow_nan=False))


def records(db, kind):
    return [json.loads(v) for v in db.meta.prefixed(PREFIX + kind + ".").values()]


def publication(db, cache, checkpoint=lambda: None):
    settings = db.effective_config()
    # Review uses installed landmarks even when the bulk Process step is off.
    settings = {**settings, "pipeline": {**settings.get("pipeline", {}), "eye_detect_enabled": True}}
    return Publication(db, media_root(cache), settings, checkpoint=checkpoint, cache_dir=cache)


def entries(db, touched=None, species=None):
    repo = db.species_curation
    if touched is not None:
        names = confirmed_species_names(db, repo.get_life_list_candidates(photo_ids=touched))
        if not names:
            return {}
        targets = {name for group in names.values() for name in group}
        rows = (
            repo.get_life_list_candidates()
            if len(targets) > 20
            else [r for name in targets for r in repo.get_life_list_candidates(name)]
        )
    else:
        rows = repo.get_life_list_candidates(species)
        if species and not rows:
            names_matching_case = {
                k["species"] for k in repo.get_life_list_keywords() if k["species"].casefold() == species.casefold()
            }
            if len(names_matching_case) == 1:
                rows = repo.get_life_list_candidates(names_matching_case.pop())
    classes = repo.get_class_ancestors({r["taxon_id"] for r in rows if r["taxon_id"]})
    buckets = ranked_confirmed_species(db, rows, class_by_taxon=classes)
    return {
        _digest(key): entry
        for key, entry in buckets.items()
        if (touched is None or key in names) and entry.get("taxon_rank") in (None, "species")
    }


def eligible(photo):
    return photo.get("species_presence", "subject") == "subject" and not any(
        photo.get(field) for field in ("scored_on_other_subject", "scored_region_is_background", "empty_subject_mask")
    )


def shortlist(candidates, old, bursts, touched):
    """Cover strong days and new work, including the end of unscored sequences."""
    ordered = sorted(candidates, key=lambda c: -c.priority)
    selected = {old.pid: old}
    groups = defaultdict(list)
    for c in ordered:
        groups[("burst", bursts[c.pid]) if c.pid in bursts else ("single", c.pid)].append(c)
    days = {}
    for c in ordered:
        days.setdefault((c.photo.get("timestamp") or "")[:10], c)
    fresh = [c for c in ordered if c.pid in touched]
    edited = [c for c in ordered if c.photo.get("edit_recipe") or c.copies]
    # A single day's long burst cannot take all the slots. Score all
    # candidates first, then spend original-resolution work on finalists.
    for c in [*fresh[:3], *ordered[:3], *edited[:2], *list(days.values())[:8]]:
        selected[c.pid] = c
    for index, group in enumerate(groups.values()):
        arrivals = [c for c in group if c.pid in touched]
        if index >= 12 and not arrivals:
            continue
        if arrivals:
            selected[arrivals[0].pid] = arrivals[0]
        selected[group[0].pid] = group[0]
        if len(group) > 1 and any(c.photo.get("quality_score") is None for c in group):
            last = max(group, key=lambda c: (c.photo.get("timestamp") or "", c.pid))
            selected[last.pid] = last
    return list(selected.values())


def cohort(entry):
    return _digest(
        [
            (
                p["id"],
                p.get("flag"),
                p.get("highlight_rank"),
                p.get("quality_score"),
                p.get("species_presence"),
                eligible(p),
            )
            for p in entry["photos"]
        ]
    )


def decide_pair(current, others, weights, declined, bursts=None):
    """Abstain on a near tie or when the gain is just a score without an explanation."""
    bursts = bursts or {}
    ranked = []
    for new in others:
        if not new["usable"] or new["stamp"] in declined:
            continue
        # Compare only shared measurements. An undetected eye is not evidence
        # that the other subject is better focused.
        shared = weights.copy()
        if not (current.get("measured") and new.get("measured")):
            shared["focus"] = 0.0
        if not (current.get("eye") and new.get("eye")):
            shared["pose"] = shared["face"] = 0.0
        improvement = score(new["features"], shared) - score(current["features"], shared)
        if improvement >= MIN_GAIN:
            ranked.append((improvement, new, shared))
    if not ranked:
        return None
    # Keep a small choice of distinct moments. Among nearly equal frames
    # prefer one with room for a larger crop.
    choices = []
    while ranked and len(choices) < 3:
        best = max(item[0] for item in ranked)
        tied = [item for item in ranked if item[0] >= best - 0.01]
        _, new, shared = max(tied, key=lambda item: (item[1]["pixels"], item[0]))
        reasons, tradeoffs = explain(new["features"], current["features"], shared)
        if reasons:
            choices.append(dict(current=current, proposed=new, reasons=reasons, tradeoffs=tradeoffs))
        burst = bursts.get(new.get("id"))
        ranked = [
            item for item in ranked if item[1] is not new and (burst is None or bursts.get(item[1]["id"]) != burst)
        ]
    if not choices:
        return None
    return dict(choices[0], alternatives=choices[1:])


def options(pair):
    return [pair, *pair.get("alternatives", [])]


def _assess(run, entry, candidate):
    pid = candidate.pid
    kind = "representative-4-" + str((entry.get("taxonomic_class") or {}).get("name"))
    cached = run.prepared.get(pid, kind)
    if cached and cached["box"] == candidate.box:
        return cached["evidence"]
    try:
        result = inspect_frame(run, candidate, (entry.get("taxonomic_class") or {}).get("name"))
    except InterruptedError, ResourceWaitCancelled:
        raise
    except (OSError, ValueError, RuntimeError) as exc:
        log.warning("Could not compare photo %d: %s", pid, exc)
        return None
    if result and pid not in run.unreliable:
        run.prepared.put(pid, kind, {"box": candidate.box, "evidence": result})
    return result


def compare(db, cache, entry, key, touched, bursts, weights, checkpoint):
    photos = entry["photos"]
    first = photos[0]
    old_id = first["id"]
    field = [p for p in photos if eligible(p)]
    if not first.get("is_highlighted"):
        # A new arrival can already have overtaken an algorithmic leader.
        # A remembered leader that no longer qualifies (for example, it is now
        # measured as background) must not keep the species from being compared.
        previous = read(db, "leader." + key)
        available = {p["id"] for p in field}
        if previous in available:
            old_id = previous
        elif field and (old_id in touched or old_id not in available):
            old_id = next((p["id"] for p in field if p["id"] not in touched), field[0]["id"])
    if len(field) < 2 or not any(p["id"] == old_id for p in field):
        return None, old_id, 0, 0
    run = publication(db, cache, checkpoint)
    if run.prepared is None:
        raise ValueError("Choose a cache folder before comparing species.")
    run.prepared.begin_review(entry)
    ids = [p["id"] for p in field]
    stamps = candidate_inputs(run, ids)
    if not stamps:
        return None, old_id, 0, len(ids)
    indexed = dict(zip(ids, stamps, strict=True))
    candidates = run._candidates(field, False, db.photo_versions.publication_copies(ids))
    old = next((c for c in candidates if c.pid == old_id), None)
    if not old:
        run.prepared.save()
        return None, old_id, 0, len(ids) - len(candidates)
    finalists = shortlist(candidates, old, bursts, touched)
    subjects = WebsiteSubjects(db, checkpoint)
    evidence = {}
    for candidate in finalists:
        checkpoint()
        result = _assess(run, entry, candidate)
        if result:
            evidence[candidate.pid] = dict(result, stamp=indexed[candidate.pid])
    run.prepared.save()
    conflicts = {
        pid
        for pid, check in subjects.check(
            entry, list(evidence), {pid: r["recipe"] for pid, r in evidence.items() if r["recipe"]}
        )
        if check.conflict
    }
    for pid in conflicts:
        evidence.pop(pid, None)
    checked = len(evidence)
    missed = len(ids) - len(candidates) + len(finalists) - checked
    current = evidence.pop(old_id, None)
    if not current:
        return None, old_id, checked, missed
    declined = read(db, "declined." + key, {})
    pair = decide_pair(current, evidence.values(), weights, declined.get(current["stamp"], []), bursts)
    if pair:
        for option in options(pair):
            option.update(
                species=entry["species"],
                key=key,
                cohort=cohort(entry),
                settings=_digest(_settings(run)),
                checked=checked,
                missed=missed,
                total=len(photos),
            )
            option["token"] = _digest({k: v for k, v in option.items() if k != "alternatives"})
    return pair, old_id, checked, missed


def review(db, cache, checkpoint, progress, touched=None, species=None):
    touched = set(touched) if touched is not None else None
    checkpoint()
    # A decision while a different species was being measured must win over
    # this job's initial snapshot, even before we reach that species.
    revisions = db.meta.prefixed(PREFIX + "revision.")
    buckets = entries(db, touched, species)
    weights = personalized(read(db, "examples", []))
    stats = dict(species=0, suggested=0, compared=0, unavailable=0)
    for key, entry in buckets.items():
        checkpoint()
        progress(stats["species"], len(buckets), entry["species"])
        before = int(revisions.get(PREFIX + "revision." + key, 0))
        if read(db, "revision." + key, 0) != before:
            continue
        burst_map = _row_bursts(entry["photos"])
        pair, old_id, checked, missed = compare(db, cache, entry, key, touched or set(), burst_map, weights, checkpoint)
        checkpoint()
        with db.transaction(immediate=True):
            if read(db, "revision." + key, 0) == before:
                write(db, "pending." + key, pair)
                write(db, "leader." + key, old_id)
                write(db, "revision." + key, before + 1)
                stats["suggested"] += bool(pair)
        stats["species"] += 1
        stats["compared"] += checked
        stats["unavailable"] += missed
    progress(stats["species"], len(buckets), "")
    with db.transaction():
        write(db, "last", {**stats, "at": datetime.now().isoformat(timespec="seconds")})
    return stats


def pending(db, key, token, kind="pending"):
    pair = read(db, kind + "." + key)
    if pair:
        for option in options(pair):
            if token == option["token"]:
                return {k: v for k, v in option.items() if k != "alternatives"}
    raise ValueError("This recommendation has changed. Reopen the review.")


def dismiss(db, key, token):
    """Clear a stale or unavailable recommendation without recording a preference."""
    with db.transaction(immediate=True):
        pending(db, key, token)
        write(db, "pending." + key, None)
        write(db, "revision." + key, read(db, "revision." + key, 0) + 1)


def verify_files(db, cache, pair, approved=False):
    run = publication(db, cache)
    photos = [pair["proposed"]] if approved else [pair["current"], pair["proposed"]]
    if _digest(_settings(run)) != pair["settings"] or candidate_inputs(run, [p["id"] for p in photos]) != [
        p["stamp"] for p in photos
    ]:
        raise ValueError("A file, edit or measurement changed. Check the species again.")


def decide(db, cache, key, token, use_new):
    pair = pending(db, key, token)
    verify_files(db, cache, pair)
    species = pair["species"]
    old, new = pair["current"], pair["proposed"]
    preferred, other = (new, old) if use_new else (old, new)
    reason = "Chose the proposed photograph" if use_new else "Kept the current photograph"
    with decision_history.highlight(db, species, "Reviewed best photo", source="User", reason=reason):
        pending(db, key, token)
        entry = entries(db, species=species).get(key)
        if not entry or cohort(entry) != pair["cohort"]:
            raise ValueError("This species changed. Check its photos again.")
        if not db.species_curation.photo_is_life_list_preference_eligible(species, preferred["id"]):
            raise ValueError("The selected photo is no longer eligible.")
        if use_new or entry["photos"][0]["id"] != old["id"]:
            choose_best(db, species, preferred["id"], source="User", reason=reason)
        if use_new:
            previous = read(db, "approved." + key)
            if previous and previous["proposed"]["id"] == old["id"]:
                pair["current"] = previous["current"]
            write(db, "approved." + key, pair)
        else:
            declined = read(db, "declined." + key, {})
            declined.setdefault(old["stamp"], []).append(new["stamp"])
            write(db, "declined." + key, declined)
        examples = read(db, "examples", [])
        delta = {k: preferred["features"][k] - other["features"][k] for k in WEIGHTS}
        if not (old["measured"] and new["measured"]):
            delta["focus"] = 0.0
        if not (old["eye"] and new["eye"]):
            delta["face"] = delta["pose"] = 0.0
        examples.append(delta)
        write(db, "examples", examples[-200:])
        write(db, "leader." + key, preferred["id"])
        write(db, "pending." + key, None)
        write(db, "revision." + key, read(db, "revision." + key, 0) + 1)
