"""Compare a species across shoots, separately from its saved Highlight order."""

import json
import time
from collections import defaultdict
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime

from app_paths import media_root
from highlights_payload import _row_bursts, confirmed_species_names, ranked_confirmed_species
from job_runner.turns import StepAside
from publication import Publication
from publication_species import WebsiteSubjects
from representative_feedback import PREFIX, choice, decision_signature, eligible, matches, preferences
from representative_feedback import weights as ranking_weights
from representative_quality import EVIDENCE_VERSION, assess, catalog_comparison, decide_pair, difference, inspect_frame
from services import decision_history
from services.species_choices import choose_best
from site_selections import _digest, _settings, candidate_inputs
from source_volumes import SourceOffline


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


def options(pair):
    return [pair, *pair.get("alternatives", [])]


@contextmanager
def _keeping_measurements(prepared):
    """Save finished measurements even when the comparison stops halfway."""
    try:
        yield
    finally:
        prepared.save()


@dataclass
class _Comparison:
    pair: dict | None
    leader: int
    checked: int = 0
    missed: int = 0
    signature: str | None = None
    incomplete: bool = False


def _incumbent(db, key, entry, feedback, touched, field):
    first = entry["photos"][0]
    reviewed = choice(feedback, entry)
    old_id = (reviewed or first)["id"]
    if not reviewed and not first.get("is_highlighted"):
        # A new arrival can already have overtaken an algorithmic leader.
        # A remembered leader that no longer qualifies (for example, it is now
        # measured as background) must not keep the species from being compared.
        previous = read(db, "leader." + key)
        available = {p["id"] for p in field}
        if previous in available:
            old_id = previous
        elif field and (old_id in touched or old_id not in available):
            old_id = next((p["id"] for p in field if p["id"] not in touched), field[0]["id"])
    return old_id


def compare(db, cache, entry, key, touched, bursts, weights, checkpoint, *, volumes=None, resume_revision=None):
    """Return None only when a whole-library result is still current."""
    photos = entry["photos"]
    feedback = preferences(db)
    field = [p for p in photos if eligible(p)]
    old_id = _incumbent(db, key, entry, feedback, touched, field)
    # A card check prioritizes arrivals. A single-species check explicitly
    # requests a fresh result. Neither can stand in for a full comparison.
    comparable = len(field) >= 2 and any(p["id"] == old_id for p in field)
    run = None
    ids = [p["id"] for p in field]
    stamps = []
    if comparable:
        run = publication(db, cache, checkpoint)
        if run.prepared is None:
            raise ValueError("Choose a cache folder before comparing species.")
        run.prepared.begin_review(entry)
        stamps = candidate_inputs(run, ids, volumes=volumes)
        if not stamps:
            return _Comparison(None, old_id, missed=len(ids), incomplete=True)

    signature = None
    declined = read(db, "declined." + key, {})
    if resume_revision is not None:
        # The ordered entry includes eligibility, species identity, highlights
        # and burst inputs. Candidate stamps cover edits, evidence and files.
        signature = _digest((db.catalog_key, entry, old_id, bursts, weights, decision_signature(feedback, entry),
                             declined, _settings(run) if run else None, stamps, EVIDENCE_VERSION))
        if read(db, "completed." + key) == {"revision": resume_revision, "inputs": signature}:
            return None
    if run is None:
        return _Comparison(None, old_id, signature=signature)
    indexed = dict(zip(ids, stamps, strict=True))
    with _keeping_measurements(run.prepared):
        candidates = run._candidates(field, False, db.photo_versions.publication_copies(ids), volumes=volumes)
        old = next((c for c in candidates if c.pid == old_id), None)
        if not old:
            return _Comparison(None, old_id, missed=len(ids) - len(candidates),
                               signature=signature, incomplete=bool(run.unreliable))
        finalists = shortlist(candidates, old, bursts, touched)
        first_pass = catalog_comparison([old.photo, *(c.photo for c in candidates if c is not old)], weights)
        if first_pass:
            challenger = next(c for c in candidates if c.pid == first_pass["proposed"]["id"])
            if challenger not in finalists:
                finalists.append(challenger)
        subjects = WebsiteSubjects(db, checkpoint)
        evidence = {}
        for candidate in finalists:
            checkpoint()
            result = assess(
                run, candidate, (entry.get("taxonomic_class") or {}).get("name"), inspect_frame, volumes=volumes,
            )
            if result:
                evidence[candidate.pid] = dict(result, stamp=indexed[candidate.pid])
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
    incomplete = bool(run.unreliable or run.review)
    if not current:
        return _Comparison(None, old_id, checked, missed, signature, incomplete)
    ignored = set(declined.get(current["stamp"], []))
    for item in feedback["choices"]:
        if item["preferred"] == old_id and item.get("other") in evidence and matches(item, entry):
            ignored.add(evidence[item["other"]]["stamp"])
    pair = decide_pair(current, evidence.values(), weights, ignored, bursts)
    if pair:
        for option in options(pair):
            option.update(
                species=entry["species"],
                key=key,
                cohort=cohort(entry),
                feedback=_digest(decision_signature(feedback, entry)),
                settings=_digest(_settings(run)),
                checked=checked,
                missed=missed,
                total=len(photos),
            )
            option["token"] = _digest({k: v for k, v in option.items() if k != "alternatives"})
    return _Comparison(pair, old_id, checked, missed, signature, incomplete)


def review(db, cache, checkpoint, progress, touched=None, species=None, *, volumes=None, step_aside=None):
    """Compare every species in scope and save each result as it finishes.

    ``checkpoint`` may raise ``StepAside`` to ask for a stop. ``step_aside``
    then parks the job, and the interrupted species starts again from fresh
    rows, because a transfer may have moved its photos meanwhile.
    """
    touched = set(touched) if touched is not None else None
    # A decision while a different species was being measured must win over
    # this job's initial snapshot, even before we reach that species.
    revisions = db.meta.prefixed(PREFIX + "revision.")
    buckets = entries(db, touched, species)
    keys = list(buckets)
    whole = touched is None and species is None
    if whole:
        # Older releases recorded revisions but no input signature. Give
        # untouched species the first turn, then verify the older results.
        completed = db.meta.prefixed(PREFIX + "completed.")
        keys.sort(key=lambda k: (PREFIX + "revision." + k in revisions, PREFIX + "completed." + k in completed))
    weights = ranking_weights(db, preferences(db))
    stats = dict(species=0, suggested=0, compared=0, unavailable=0, reused=0)
    position = 0
    while position < len(keys):
        key = keys[position]
        before = int(revisions.get(PREFIX + "revision." + key, 0))
        try:
            checkpoint()
            # Never replace a pending suggestion with an incomplete comparison
            # because the drive disappeared. A decision during the pause wins.
            if key in buckets and read(db, "revision." + key, 0) == before:
                progress(position, len(keys), buckets[key]["species"], stats["reused"])
                result = compare(
                    db, cache, buckets[key], key, touched or set(), _row_bursts(buckets[key]["photos"]), weights,
                    checkpoint, volumes=volumes, resume_revision=before if whole else None,
                )
                checkpoint()
                _save_comparison(db, key, before, result, stats)
        except SourceOffline as outage:
            volumes.pause(outage)
            buckets = entries(db, touched, species)
        except StepAside:
            step_aside()
            if volumes:
                volumes.roots.clear()
            buckets = entries(db, touched, species)
        else:
            position += 1
    progress(position, len(keys), "", stats["reused"])
    with db.transaction():
        write(db, "last", {**stats, "at": datetime.now().isoformat(timespec="seconds")})
    return stats


def _save_comparison(db, key, before, result, stats):
    """Store one species' result unless a decision arrived while it was measured."""
    with db.transaction(immediate=True):
        if read(db, "revision." + key, 0) != before:
            return
        if result is None:
            stats["reused"] += 1
            stats["suggested"] += bool(read(db, "pending." + key))
        else:
            # A transient read failure must not clear an earlier suggestion
            # or make a partial result eligible for reuse.
            if result.incomplete and not result.pair:
                stats["suggested"] += bool(read(db, "pending." + key))
            else:
                write(db, "pending." + key, result.pair)
                write(db, "leader." + key, result.leader)
                write(db, "revision." + key, before + 1)
                stats["suggested"] += bool(result.pair)
            completed = None
            if result.signature and not result.incomplete:
                completed = {"revision": before + 1, "inputs": result.signature}
            write(db, "completed." + key, completed)
            stats["compared"] += result.checked
            stats["unavailable"] += result.missed
    stats["species"] += 1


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
        if (not entry or cohort(entry) != pair["cohort"]
                or pair.get("feedback") != _digest(decision_signature(preferences(db), entry))):
            raise ValueError("This species changed. Check its photos again.")
        if not db.species_curation.photo_is_life_list_preference_eligible(species, preferred["id"]):
            raise ValueError("The selected photo is no longer eligible.")
        if use_new:
            choose_best(db, species, preferred["id"], source="User", reason=reason)
        at = time.time_ns()
        write(db, "kept." + key, None if use_new else dict(
            species=species, taxon_id=entry.get("taxon_id"), preferred=old["id"], filename=old["filename"], at=at,
        ))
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
        examples.append(dict(difference(preferred, other), at=at))
        write(db, "examples", examples[-200:])
        write(db, "leader." + key, preferred["id"])
        write(db, "pending." + key, None)
        write(db, "revision." + key, read(db, "revision." + key, 0) + 1)
