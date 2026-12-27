"""Choose photographs and render output-only edits for a publication.

The candidate list is supplied by the destination, so a trip, workspace or
explicit selection cannot expand during ranking. Never change catalog decisions.
"""

from __future__ import annotations

import hashlib
import json
import logging
import math
import os
import secrets
from collections import Counter
from contextlib import ExitStack
from dataclasses import asdict, dataclass, replace

import detector
from config import DEFAULTS, config_value
from edit_quality import measure_edit, score_edit
from edit_suggestion_rules import describe_adjustments
from export import load_export_image
from image_loader import RAW_DECODE_ALIGNED, load_image
from itsdangerous import BadData, URLSafeTimedSerializer
from job_contract import ProgressInterval
from photo_preparation import PreparationCache
from PIL import Image
from publication_edits import snapshot_current, tone_options, trusted_eye
from publication_quality import Appearance, framed_subject, measure, native_focus, projected, projected_mask
from publication_species import WebsiteSubjects
from resource_ledger import ResourceWaitCancelled
from services import detection_store, edit_suggestions
from services.subject_masks import load_active_mask
from site_selections import SiteSelections, selection_key

log = logging.getLogger(__name__)
_PROBE_SIZE = 960
_RENDER_SIZE = 1024
# Avoid an automatic change for a rounding difference or a near tie.
_MIN_EDIT_GAIN = .005
# Keep one recommendation unless another finalist improves the identification
# score by at least three points on the final 100-point scale.
_IDENTIFICATION_MARGIN = .03
# Within three points, a substantially larger subject can justify a closer view.
_FRAMING_MARGIN = .03
_NO_SUBJECT = "Could not locate the animal reliably"
_PREVIEWS = URLSafeTimedSerializer(secrets.token_bytes(32), salt="publication-preview")
_STALE = "This photo or its edits changed. Prepare it again before publishing."


def _revision(db, pid):
    """Bind the displayed render to the original, workspace and editing decisions."""
    row = db.photos.review_rows([pid]).get(pid)
    if not row or row["flag"] == "rejected":
        raise ValueError(_STALE)
    try:
        stat = os.stat(os.path.join(row["folder_path"], row["filename"]))
        source = stat.st_size, stat.st_mtime_ns
    except OSError:
        source = None
    proposal = db.edit_suggestions.get(pid) or {}
    state = (db.catalog_key, pid, source, row["timestamp"], row["flag"],
             edit_suggestions.fingerprints(db, [pid], publication=True).get(pid), db.get_photo_edit_recipe(pid),
             proposal.get("revision"), proposal.get("status"))
    return hashlib.sha256(json.dumps(state, sort_keys=True).encode()).hexdigest()


def resolve_preview(db, pid, token, media_dir):
    """Only accept an override Vireo actually previewed for this photo."""
    if token is None:
        return None
    if not isinstance(token, str):
        raise ValueError(_STALE)
    try:
        preview = _PREVIEWS.loads(token, max_age=6 * 3600)
    except BadData as exc:
        raise ValueError(_STALE) from exc
    if preview["revision"] != _revision(db, pid) or not snapshot_current(db, pid, preview["override"], media_dir):
        raise ValueError(_STALE)
    return preview["override"]


@dataclass
class Candidate:
    photo: dict
    priority: float
    box: dict | None
    detected: bool = False
    score: float = 0
    identification_score: float = 0
    source: str | None = None
    subject_size: float = 0.

    @property
    def pid(self):
        return self.photo["id"]


@dataclass
class Version:
    """Keep the ranking appearance independent of any automatic output recipe."""

    appearance: Appearance
    recipe: dict | None
    automatic: bool


def _animals(regions):
    return [{key: r[key] for key in "xywh"} for r in regions
            if r["category"] == "animal" and r["detector_model"] != "full-image"]


def _probe(row, boxes, *, floor, identification, retry=None):
    """Meter the subject on the same rendition that supplied its coordinates."""
    path = os.path.join(row["folder_path"], row["filename"])
    size = detector.TILED_SOURCE_MAX_SIZE if retry else _PROBE_SIZE
    image = load_image(path, max_size=size, raw_decode=RAW_DECODE_ALIGNED)
    if image is None:
        raise OSError("Original unavailable")
    with image:
        can_crop = False
        strong = detector.TILED_FALLBACK_TRIGGER_CONFIDENCE
        if retry:
            # Two independent views can locate a small subject for comparison.
            # A single strong, unambiguous subject is still required for framing.
            found = retry(image)
            boxes = [r["box"] for r in found if detector.reliable_preview_animal(r)]
            can_crop = len(found) == 1 and found[0]["confidence"] >= strong and not found[0].get("distant")
        elif not boxes:
            found = detector.preview_animals(image, max(strong, floor))
            boxes = [r["box"] for r in sorted(found, key=lambda r: -r["confidence"])]
            can_crop = len(boxes) == 1
        if not boxes:
            return None
        if retry:
            image.thumbnail((_PROBE_SIZE, _PROBE_SIZE), Image.Resampling.LANCZOS)
        result = measure(image, boxes[0], identification=identification)
        return result.score, boxes[0], can_crop


def _shortlist(candidates, limit, *, revisit=False):
    """Include the leader, edited challengers and different moments before near duplicates."""
    ordered = sorted(candidates, key=lambda c: -c.priority)
    moments = {}
    for candidate in ordered:
        time = candidate.photo.get("timestamp")
        moments.setdefault(time[:19] if time else candidate.pid, candidate)
    edited = [c for c in ordered if c.photo.get("edit_recipe")]
    pool = [*ordered[:2], *edited[:2], *moments.values(), *ordered]
    budget = max(6, 2 * limit)
    if revisit:
        # Keep the previous choice in contention. Reserve space for a pick,
        # close views with enough source pixels to crop, and other encounters.
        highlights = [c for c in ordered if c.photo.get("is_highlighted")]
        picks = [c for c in ordered if c.photo.get("flag") == "flagged" and not c.photo.get("is_highlighted")]
        close = sorted((c for c in ordered if c.subject_size > 0),
                       key=lambda c: -c.priority * math.sqrt(c.subject_size))
        days = {}
        for candidate in ordered:
            if time := candidate.photo.get("timestamp"):
                days.setdefault(time[:10], candidate)
        pool = [*highlights[:1], *picks[:1], *ordered[:2], *edited[:1], *close[:3], *days.values(), *pool]
        budget = max(budget, 10)
    unique = {}
    for candidate in pool:
        unique.setdefault(candidate.pid, candidate)
        if len(unique) >= budget:
            break
    return list(unique.values())


def _prefer_closer_view(ready):
    """Favor more of a distant subject when the best technical scores are close."""
    if not ready or not 0 < ready[0].subject_size < .05:
        return
    leader = ready[0]
    # Require a meaningful gain in subject area. A large, soft animal
    # cannot displace a clearly stronger photograph on size alone.
    close = [c for c in ready if leader.score - c.score <= _FRAMING_MARGIN
             and c.subject_size >= 1.25 * leader.subject_size]
    if close:
        winner = max(close, key=lambda c: c.subject_size)
        ready.remove(winner)
        ready.insert(0, winner)


def _automatic_highlight(decision):
    """Only reopen a Highlight when the leading choice names a known automated reviewer."""
    if not decision or decision.get("kind") != "highlight":
        return None
    source = (decision.get("source") or "").strip().casefold()
    if source in {"ai", "agent", "claude", "codex", "gpt", "gemini"} or source.startswith(
        ("claude-", "codex ", "gpt-", "gemini-")
    ):
        return decision.get("photo_id")
    return None


def _tiers(photos, decision, cover):
    """Keep explicit choices fixed. An automated Highlight competes across the supplied scope."""
    pinned = [p for p in photos if p["id"] == cover]
    if pinned:
        yield pinned, True
    remaining = [p for p in photos if p["id"] != cover]
    tied = set((decision or {}).get("tied_photo_ids", []))
    if tied:
        yield [p for p in remaining if p["id"] in tied], False
    automatic = _automatic_highlight(decision)
    others = []
    for photo in remaining:
        if photo["id"] in tied:
            continue
        if photo.get("is_highlighted") and photo["id"] != automatic:
            yield [photo], True
        else:
            others.append(photo)
    if any(p["id"] == automatic and p.get("is_highlighted") for p in others):
        yield others, False
        return
    for picked in (True, False):
        group = [p for p in others if (p.get("flag") == "flagged") == picked]
        if group:
            yield group, picked


def _quality_problem(version):
    """Name the first check a rendered photo failed, in the order a photographer can act on."""
    look = version.appearance
    if look.visible < .85:
        place = "your crop" if (version.recipe or {}).get("crop") else "the frame"
        return f"only {look.visible:.0%} of its saved animal region is inside {place}"
    if look.clipping >= .65:
        return f"{look.clipping:.0%} of the animal is pure white or pure black"
    if look.detail < 40:
        return "the animal shows too little fine detail"
    return f"the animal scored {100 * look.score:.0f} out of 100, and Vireo needs 32"


class Publication:
    """One cancellable run. Retain recipes and measurements, never decoded images."""

    def __init__(self, db, media_dir, settings, *, identification=False, checkpoint=lambda: None,
                 progress=None, selections: SiteSelections | None = None, cache_dir=None):
        self.db = db
        self.media_dir = media_dir
        self.identification = identification
        self.pipeline = settings.get("pipeline", {})
        self.eyes = 0
        self.floor = config_value(settings, "detector_confidence")
        self.wc_max = config_value(settings, "working_copy_max_size")
        self.checkpoint = checkpoint
        self.progress = progress
        self.candidate_total = self.skipped = self.placements = 0
        self.interval = ProgressInterval()
        self.reported = None
        self.filenames = {}
        self.selections = selections
        self.prepared = PreparationCache(self, cache_dir) if cache_dir else None
        self.recommendation = {}
        self.alternatives = {}
        self.reused = 0
        self.reused_edits = {}
        self.unreliable = set()
        self.samples = {}
        self.versions = {}
        self.revisions = {}
        self.checked = self.probed = self.retried = self.recovered = 0
        self._compared_ids = set()
        self._reused_ids = set()
        self._site_checks = []
        self.unmeasured = Counter()
        # Why this entry's chosen photos or comparison need the photographer.
        self.held = {}
        self.tied = False
        self.conflicts = ""
        self._unmeasured_before = Counter()
        self.review = []
        self.changed = []

    @property
    def unavailable(self):
        return self.unmeasured.total()

    def _retry(self, pid, image):
        # A lower browsing threshold alone cannot qualify a weak automatic
        # choice. A stricter library threshold still applies to both views.
        minimum = max(self.floor, DEFAULTS["detector_confidence"])
        return detector.retry_preview_animals(image, minimum, focus=self.db.subjects.focus_point(pid),
                                              checkpoint=self.checkpoint)

    def _sample(self, row, boxes):
        pid = row["id"]
        if pid in self.samples:
            return self.samples[pid]
        cached = self.prepared and self.prepared.get(pid, "sample")
        if cached:
            sample = tuple(cached) if isinstance(cached, list) else None
            if not sample:
                self.unmeasured[cached] += 1
            self.samples[pid] = sample
            return sample
        self.probed += 1
        sample = None
        # A rejected region must never come back through a fresh detection.
        if not boxes and detection_store.get_detections(self.db, pid, min_conf=0, include_rejected=True):
            reason = "No eligible saved animal region"
        elif not boxes and not os.path.isfile(detector.MEGADETECTOR_ONNX_PATH):
            reason = "Animal detector not installed"
        else:
            reason = _NO_SUBJECT
            try:
                sample = _probe(row, boxes, floor=self.floor, identification=self.identification)
                if sample is None and not boxes:
                    self.checkpoint()
                    self.retried += 1
                    sample = _probe(row, boxes, floor=self.floor, identification=self.identification,
                                    retry=lambda image: self._retry(pid, image))
                    if sample is not None:
                        self.recovered += 1
            except (ResourceWaitCancelled, InterruptedError):
                raise
            except (OSError, ValueError):
                self.unreliable.add(pid)
                reason = "Could not read or measure the original"
            except RuntimeError:
                log.warning("Detection failed for photo %d", pid, exc_info=True)
                self.unreliable.add(pid)
                reason = "Animal detection failed"
        if self.prepared and pid not in self.unreliable:
            self.prepared.put(pid, "sample", sample or reason)
        self.samples[pid] = sample
        if sample is None:
            self.unmeasured[reason] += 1
        return sample

    def _report(self, filename):
        current = self.checked + self.skipped
        if self.progress and self.reported != current and self.interval.due(current, self.candidate_total):
            self.reported = current
            self.progress(self.checked, self.skipped, self.candidate_total, filename)

    def _candidates(self, photos, chosen):
        ids = [p["id"] for p in photos]
        rows = self.db.photos.review_rows(ids)
        regions = detection_store.get_detections_for_photos(self.db, ids, self.floor)
        result = []
        for photo in photos:
            self.checkpoint()
            self._report(photo["filename"])
            pid = photo["id"]
            if pid not in self._compared_ids:
                self._compared_ids.add(pid)
                self.checked += 1
            row = rows.get(pid)
            if not row or row["flag"] == "rejected":
                continue
            if not chosen and (photo.get("species_presence", "subject") != "subject"
                               or photo.get("scored_on_other_subject") or photo.get("scored_region_is_background")
                               or photo.get("empty_subject_mask")):
                continue
            boxes = _animals(regions.get(pid, ()))
            box = boxes[0] if boxes else None
            score = photo.get("highlight_score") or row["quality_score"] or 0.
            detected = False
            fixed = chosen and len(photos) == 1
            if row["quality_score"] is None and (not fixed or not (boxes or photo.get("edit_recipe"))):
                sample = self._sample(row, boxes)
                if sample:
                    score, box, detected = sample
                elif not (chosen or photo.get("edit_recipe")):
                    continue
            source = os.path.join(row["folder_path"], row["filename"]) if detected or len(boxes) == 1 else None
            result.append(Candidate(photo, score, box, detected, source=source,
                                    subject_size=row.get("subject_size") or 0.))
        return result

    def _measure(self, photo, folder, box, recipe, mask=None, eye=None):
        self.checkpoint()
        with load_export_image(
            photo, self.media_dir, {folder["id"]: folder["path"]}, recipe=recipe, exif_data=photo["exif_data"],
            max_size=_RENDER_SIZE, wc_max=self.wc_max,
        ) as image:
            region = projected(box, recipe)
            foreground = projected_mask(mask, recipe, image.size)
            if eye and (recipe or {}).get("crop"):
                crop = recipe["crop"]
                eye = ((eye[0] - crop["x"]) / crop["w"], (eye[1] - crop["y"]) / crop["h"])
            appearance = measure(image, region, identification=self.identification, foreground=foreground)
            if not appearance.visible:
                return appearance, None
            return appearance, measure_edit(image, region, foreground, eye)

    def _version(self, candidate):
        pid = candidate.pid
        if pid in self.versions:
            return self.versions[pid]
        photo = self.db.photos.get(pid, verify_workspace=True)
        if not photo or photo["flag"] == "rejected":
            return None
        self.filenames[pid] = photo["filename"]
        self.revisions.setdefault(pid, _revision(self.db, pid))
        folder = self.db.folders.get(photo["folder_id"])
        saved = self.db.get_photo_edit_recipe(pid)
        cached = self.prepared and self.prepared.get(pid, "render")
        if (cached and cached["box"] == candidate.box and cached["detected"] == candidate.detected
                and cached["revision"] == self.revisions[pid]
                and snapshot_current(self.db, pid, cached["override"], self.media_dir)):
            recipe = cached["override"]
            version = Version(Appearance(**cached["appearance"]), recipe or saved, bool(recipe))
            self.versions[pid] = version
            return version
        before = len(self.review)
        with ExitStack() as stack:
            mask = owner = None
            if candidate.box and not candidate.detected:
                row = self.db.masks_features.active_prompt_detection(pid, include_eye_source=True)
                if row and not row["subject_verdict"] and all(
                    abs(row["box_" + k] - candidate.box[k]) < 1e-5 for k in "xywh"
                ):
                    mask = load_active_mask(self.db, pid)
                    if mask is not None:
                        stack.callback(mask.close)
                        owner = dict(row)
            best = self._best_render(candidate, photo, folder, saved, mask, owner)
        if self.prepared and len(self.review) == before and pid not in self.unreliable:
            self.prepared.put(pid, "render", {
                "box": candidate.box, "detected": candidate.detected, "revision": self.revisions[pid],
                "appearance": asdict(best.appearance), "override": best.recipe if best.automatic else None,
            })
        self.versions[pid] = best
        return best

    def _best_render(self, candidate, photo, folder, saved, mask, owner=None):
        eye = trusted_eye(owner, mask, self.pipeline)
        original, evidence = self._measure(photo, folder, framed_subject(candidate.box, saved), saved, mask, eye)
        if not saved and evidence is not None:
            try:
                plan = edit_suggestions.publication_plan(
                    self.db, photo, folder, self.media_dir, size=_RENDER_SIZE,
                    detected_box=candidate.box if candidate.detected else None,
                )
                if plan:
                    options = tone_options(plan, evidence, photo, self.media_dir, owner)
                    winner = self._compare_edits(photo, folder, candidate.box, original, evidence,
                                                 options, plan.balanced.get("crop"), mask, eye)
                    if winner:
                        return Version(original, winner, True)
            except InterruptedError:
                raise
            except (OSError, ValueError) as exc:
                log.warning("Could not prepare an edit for photo %d: %s", candidate.pid, exc)
                self.review.append(f"{photo['filename']} — automatic edit unavailable")
        return Version(original, saved, False)

    def _compare_edits(self, photo, folder, box, original, evidence, options, crop, mask, eye):
        """Compare tones at one scale, then try the crop alone and with the best tone."""
        best = None
        minimum = score_edit(evidence, evidence).total + _MIN_EDIT_GAIN
        threshold = minimum

        def consider(recipe, reference, baseline=original):
            nonlocal best, threshold
            appearance, rendered = self._measure(photo, folder, box, recipe, mask, eye)
            if rendered is None:
                return None
            if reference is None:
                # Cropping changes detail scale and the fraction of white sky.
                # Keep the original subject's brightness, color and contrast.
                # Its background measurements, including highlight patches
                # and glare, come from the crop itself.
                reference = replace(rendered, middle=evidence.middle, span=evidence.span, color=evidence.color)
            if (appearance.usable and appearance.visible >= .995
                    and not rendered.washes_out(reference)
                    and appearance.clipping <= min(original.clipping, baseline.clipping) + .01
                    and appearance.frame_clipping <= min(original.frame_clipping, baseline.frame_clipping) + .02
                    and not reference.patches.washed_out(rendered.patches)):
                score = score_edit(reference, rendered)
                # Break close ties in favor of treating a dark animal and
                # glaring background separately. Never waive the minimum gain.
                preference = 0.
                if recipe.get("local") and reference.middle < 85 and reference.glare > .03:
                    preference = _MIN_EDIT_GAIN
                if score.total > minimum and score.total + preference > threshold:
                    best, threshold = recipe, score.total + preference
            return reference, appearance

        for recipe in options:
            consider(recipe, evidence)
        if crop:
            # Magnification changes texture and grain. Judge a cropped edit
            # against the same crop without tone or sharpening adjustments.
            tone = best
            cropped = consider({"version": 1, "crop": crop}, None)
            if tone and cropped is not None:
                consider({**tone, "crop": crop}, *cropped)
        return best

    def _focus(self, candidate, taxon_class):
        if not candidate.source or not candidate.box:
            return None
        key = f"focus:{taxon_class}"
        cached = self.prepared and self.prepared.get(candidate.pid, key)
        if cached and cached["box"] == candidate.box:
            return cached["score"]
        self.checkpoint()
        try:
            image = load_image(candidate.source, max_size=None, raw_decode=RAW_DECODE_ALIGNED)
            if image is None:
                self.unreliable.add(candidate.pid)
                return None
            with image:
                detail, eye = native_focus(image, candidate.box, taxon_class, self.pipeline)
                self.eyes += int(eye)
                score = float(detail / (detail + 12000))
                if self.prepared:
                    self.prepared.put(candidate.pid, key, {"box": candidate.box, "score": score})
                return score
        except (OSError, ValueError):
            self.unreliable.add(candidate.pid)
            return None

    def _rank(self, photos, limit, chosen, taxon_class, revisit=False):
        candidates = self._candidates(photos, chosen)
        ready = []
        finalists = _shortlist(candidates, limit, revisit=revisit)
        compared = {c.pid for c in finalists}
        fallback = sorted((c for c in candidates if c.pid not in compared), key=lambda c: -c.priority)
        for candidate in [*finalists, *fallback]:
            if candidate.pid not in compared and len(ready) >= limit:
                break
            try:
                version = self._version(candidate)
            except InterruptedError:
                raise
            except (OSError, ValueError) as exc:
                self.unreliable.add(candidate.pid)
                self.review.append(f"{candidate.photo['filename']} — {exc}")
                continue
            if version is None:
                continue
            # Every automatic winner has already passed the rendered quality check.
            if not version.automatic and not version.appearance.usable:
                if chosen:
                    self.review.append(f"{candidate.photo['filename']} — selected photo failed the quality check")
                    self.held.setdefault(candidate.pid, (candidate.photo, _quality_problem(version)))
                continue
            # Rank the original or the photographer's saved edit. An automatic
            # tone or sharpening pass must never promote a different frame.
            candidate.score = .75 * version.appearance.score + .25 * candidate.priority
            identification = version.appearance.identification_score
            if identification is None:
                identification = version.appearance.score
            candidate.identification_score = .75 * identification + .25 * candidate.priority
            if len(candidates) > 1:
                focus = self._focus(candidate, taxon_class)
                if focus is not None:
                    candidate.score = .78 * candidate.score + .22 * focus
                    candidate.identification_score = .78 * candidate.identification_score + .22 * focus
            ready.append(candidate)
        ready.sort(key=lambda c: -c.score)
        if revisit:
            _prefer_closer_view(ready)
        if ready:
            primary = ready[0]
            alternate = max(ready, key=lambda c: c.identification_score)
            gain = alternate.identification_score - primary.identification_score
            if gain >= _IDENTIFICATION_MARGIN:
                self.alternatives[primary.pid] = (alternate.pid, round(100 * gain, 1))
        if len(ready) > limit and abs(ready[limit-1].score - ready[limit].score) < .0001:
            self.review.append(f"{ready[limit-1].photo['filename']} — indistinguishable finalists")
            self.tied = True
            end = limit - 1
            while end and abs(ready[end - 1].score - ready[end].score) < .0001:
                end -= 1
            return ready[:end], True
        return ready[:limit], False

    def _select(self, entry, limit, cover):
        selected = []
        automatic = _automatic_highlight(entry.get("best_decision"))
        for tier, chosen in _tiers(entry["photos"], entry.get("best_decision"), cover):
            taxon_class = (entry.get("taxonomic_class") or {}).get("name")
            revisit = not chosen and automatic is not None and any(p["id"] == automatic for p in tier)
            ranked, tied = self._rank(tier, limit - len(selected), chosen, taxon_class, revisit)
            if revisit and ranked:
                best = ranked[0]
                version = self.versions.get(best.pid)
                if 0 < best.subject_size < .001 or (version and version.appearance.detail < 120):
                    self.review.append(f"{best.photo['filename']} — check the small subject or limited detail at full size")
            selected.extend(c.photo for c in ranked)
            if tied or len(selected) == limit or (chosen and not ranked):
                break
        return selected

    def _site_selection(self, entry, limit, cover, life):
        # Cache only the result of photographic ranking. Every automatic
        # winner still goes through the live subject check, even on a hit.
        if not self.selections and not self.prepared:
            return self._select(entry, limit, cover)
        photos = entry["photos"]
        candidates = photos
        if limit == 1:
            first, chosen = next(_tiers(photos, entry.get("best_decision"), cover))
            # A user choice ends a single-photo search even when unusable.
            if chosen:
                candidates = first
        self._report(photos[0]["filename"])
        key = selection_key(self, entry, candidates, limit, cover, life)
        if key is None or not self.selections:
            return self._select(entry, limit, cover)
        choices = self.selections.lookup(key, candidates, limit)
        if choices and all(_revision(self.db, pid) == rev and snapshot_current(self.db, pid, recipe, self.media_dir)
                           for pid, rev, recipe in choices):
            by_id = {p["id"]: p for p in candidates}
            for pid, revision, recipe in choices:
                self.revisions.setdefault(pid, revision)
                self.filenames[pid] = by_id[pid]["filename"]
                if recipe:
                    self.reused_edits[pid] = recipe
            self._reused_ids.update(pid for pid, _, _ in choices)
            self.selections.remember(key, choices)
            return [by_id[pid] for pid, _, _ in choices]

        before = len(self.review)
        selected = self._select(entry, limit, cover)
        # A failed decode or detector can temporarily hide the real winner.
        if selected and len(self.review) == before and not any(p["id"] in self.unreliable for p in candidates):
            ids = [photo["id"] for photo in selected]
            edits = self.overrides(ids)
            self.selections.remember(key, [(pid, self.revisions[pid], edits.get(pid)) for pid in ids])
        return selected

    def _verify_site(self, subjects, entry, selected, cover, life):
        automatic = _automatic_highlight(entry.get("best_decision"))
        ids = [p["id"] for p in selected
               if p["id"] != cover and (not p.get("is_highlighted") or p["id"] == automatic)]
        if not ids or not entry.get("species"):
            return selected
        checks = subjects.check(entry, ids, self.overrides(ids))
        conflicts = {pid: check.conflict for pid, check in checks if check.conflict}
        retained = [pid for pid in ids if pid not in conflicts]
        if retained:
            self._site_checks.append((entry, retained, False))
        if not conflicts:
            return selected

        # Only search the supplied scope. A Pick is a preference for a
        # photograph, not evidence about which animal it shows.
        kept = [p for p in selected if p["id"] not in conflicts]
        excluded = {p["id"] for p in selected}
        pool = [p for p in entry["photos"] if p["id"] not in excluded and not p.get("empty_subject_mask")]
        alternatives = subjects.alternatives(entry, pool, len(conflicts))
        replacements = []
        if alternatives:
            trial = dict(entry, photos=alternatives, best_decision=None)
            choices = self._site_selection(trial, len(conflicts), None, life)
            ids = [p["id"] for p in choices]
            final = subjects.check(entry, ids, self.overrides(ids))
            confirmed = [pid for pid, check in final if check.match]
            if confirmed:
                replacements = [p for p in choices if p["id"] in confirmed]
                self._site_checks.append((entry, confirmed, True))
        if len(replacements) < len(conflicts):
            reasons = ", ".join(dict.fromkeys(conflicts.values()))
            self.conflicts = reasons
            self.review.append(f"{entry['species']} — {reasons}. No clear replacement. Choose a Highlight to publish.")
        return kept + replacements

    def choose(self, entry, limit=1, cover=None, *, life=False, subjects=None):
        """Return the prepared selection in order, or hold the entry for review."""
        photos = entry["photos"]
        name = entry.get("species") or "Unidentified"
        before = self.checked
        if not self.candidate_total:
            self.candidate_total = len(photos)
        self._compared_ids.clear()
        self._reused_ids.clear()
        self.alternatives.clear()
        self.held.clear()
        self.tied = False
        self.conflicts = ""
        self._unmeasured_before = self.unmeasured.copy()
        if self.prepared:
            self.prepared.begin(entry)
        if subjects and photos:
            selected = self._site_selection(entry, limit, cover, life)
        else:
            selected = self._select(entry, limit, cover)
        if not selected:
            self.review.append(f"{name} — no clear, usable choice. Review in Highlights or run Process.")
        elif subjects:
            selected = self._verify_site(subjects, entry, selected, cover, life)
            self.reused += sum(p["id"] in self._reused_ids for p in selected)
        # A settled choice can bypass whole tiers. Advance those slots only
        # after ranking finishes, without inflating the actual checks.
        self.skipped += len(photos) - (self.checked - before)
        if self.checked + self.skipped == self.candidate_total:
            self._report("")
        if cover and len(selected) > 1 and selected[0]["id"] == cover and photos[0]["id"] != cover:
            selected.append(selected.pop(0))
        if self.prepared and not cover and not self._reused_ids:
            self._recommend(entry, selected, subjects)
        if selected and selected[0]["id"] != photos[0]["id"]:
            self.changed.append(f"{name} — {photos[0]['filename']} → {selected[0]['filename']}")
        return selected

    def _recommend(self, entry, selected, subjects):
        if not selected:
            self.recommendation = self._held_recommendation(entry)
        else:
            primary = selected[0]["id"]
            alternate, gain = self.alternatives.get(primary, (primary, 0))
            if primary != alternate and subjects:
                check = next(subjects.check(entry, [alternate], self.overrides([alternate])))[1]
                if check.conflict:
                    alternate = primary
            self.recommendation = {"state": "ready", "primary": primary, "inat": alternate}
            if primary != alternate:
                self.recommendation["reason"] = (
                    f"The iNaturalist photo scores {gain:g} points higher out of 100 for identification. "
                    "That score gives more weight to detail and size, and less to a clean background."
                )
        unreadable = self.unreliable.intersection(self._compared_ids)
        if unreadable:
            # Only a failed read or measurement can change on a second run.
            count = len(unreadable)
            self.recommendation.update(state="review", retry=True, problem=(
                f"Vireo could not open or measure {count:,} of these photos. "
                "Check that the originals are available, for example that their drive is connected, then try again."
            ))
        assert self.prepared is not None
        self.prepared.remember(entry, self.recommendation)

    def _held_recommendation(self, entry):
        """Explain an empty result. A rerun with the same inputs gives the same answer."""
        if self.held:
            pid, (photo, problem) = next(iter(self.held.items()))
            label = ("Your Highlight" if photo.get("is_highlighted")
                     else "Your pick" if photo.get("flag") == "flagged" else "The chosen photo")
            return {"state": "review", "primary": pid, "inat": pid, "retry": False,
                    "problem": f"{label} {photo['filename']} did not pass Vireo's photo check: {problem}."}
        if self.conflicts:
            problem = (f"The best photos may show a different animal ({self.conflicts}), "
                       "and no other photo was a clear replacement. Choose a photo yourself.")
        elif self.tied:
            problem = "Several photos scored the same, so Vireo did not choose between them. Choose one yourself."
        else:
            count = len(entry["photos"])
            problem = (f"None of the {count:,} photos passed Vireo's photo check." if count > 1
                       else "The only photo did not pass Vireo's photo check.")
            unmeasured = self.unmeasured - self._unmeasured_before
            if unmeasured:
                reasons = ", ".join(f"{reason.lower()} ({n:,})" for reason, n in unmeasured.most_common())
                problem += (f" Vireo could not measure {unmeasured.total():,}: {reasons}."
                            " Running Process on these photos can help it locate the animal.")
            problem += " Choose a photo yourself."
        return {"state": "review", "retry": False, "problem": problem}

    def save_preparation(self):
        if self.selections:
            self.selections.save()
        if self.prepared:
            self.prepared.save()

    def prepare_recommendation(self, entry, *, life):
        """Save both recommendations without publishing or promoting a Highlight."""
        self.choose(entry, life=life, subjects=WebsiteSubjects(self.db, self.checkpoint))
        result = self.recommendation
        # A held pick has no automatic winner but is still offered for review.
        ids = {result[key] for key in ("primary", "inat") if result.get(key)}
        self.validate(ids)
        self.checkpoint()
        self.save_preparation()
        return ids

    def prepare_for_review(self, entry, *, life):
        """Issue short-lived preview tokens only when the user opens a review."""
        ids = self.prepare_recommendation(entry, life=life)
        result = self.recommendation
        summary = self.summary(ids)
        if not ids:
            return {"ok": False, "errors": self.review, "species": entry.get("species"),
                    "preparation": summary, "recommendation": result}
        photos = [dict(id=p["id"], filename=p["filename"], timestamp=p.get("timestamp"),
                       location_name=p.get("location_name"), token=self.preview(p["id"]))
                  for p in entry["photos"] if p["id"] in ids]
        return {"ok": True, "species": entry.get("species"), "photo_id": result["inat"],
                "publication_token": self.preview(result["inat"]),
                "recommendation": {**result, "photos": photos}, "preparation": summary}

    def explicit(self, pid):
        """Prepare a specific observation without substituting a different encounter."""
        photo = self.db.photos.review_rows([pid]).get(pid)
        if not photo:
            return None
        photo["edit_recipe"] = self.db.get_photo_edit_recipe(pid)
        candidates = self._candidates([photo], True)
        return self._version(candidates[0]) if candidates else None

    def preview(self, pid):
        version = self.versions[pid]
        return _PREVIEWS.dumps({"revision": self.revisions[pid],
                                "override": version.recipe if version.automatic else None})

    def validate(self, ids):
        overrides = self.overrides(ids)
        for pid in ids:
            self.checkpoint()
            if (self.revisions[pid] != _revision(self.db, pid)
                    or not snapshot_current(self.db, pid, overrides.get(pid), self.media_dir)):
                raise ValueError(_STALE)
        if self._site_checks:
            subjects = WebsiteSubjects(self.db, self.checkpoint)
            for entry, selected, require_match in self._site_checks:
                for _, check in subjects.check(entry, selected, self.overrides(selected)):
                    if check.conflict or (require_match and not check.match):
                        raise ValueError(_STALE)

    def overrides(self, ids):
        edits = {}
        for pid in ids:
            version = self.versions.get(pid)
            if version and version.automatic:
                edits[pid] = version.recipe
            elif not version and pid in self.reused_edits:
                edits[pid] = self.reused_edits[pid]
        return edits

    def _measurement_note(self):
        """Describe incomplete comparisons in the private preparation result."""
        parts = []
        if self.retried:
            parts.append(f"Measured {self.recovered:,} of {self.retried:,} on a second look")
        if self.unavailable:
            parts.append(f"{self.unavailable:,} could not be measured")
            parts.extend(f"{reason} ({count:,})" for reason, count in self.unmeasured.most_common())
        return " · ".join(parts)

    def summary(self, ids):
        edits = self.overrides(ids)
        details = []
        for pid, recipe in sorted(edits.items()):
            steps = ["Cropped"] if recipe.get("crop") else []
            adjustments = recipe.get("adjustments", {})
            if tone := describe_adjustments(adjustments):
                steps.append(tone)
            if adjustments.get("sharpen"):
                steps.append("Sharpened")
            for region in recipe.get("local", {}).get("regions", []):
                changes = describe_adjustments(region["adjustments"])
                steps.append(f"{region['region'].capitalize()} adjustments ({changes})")
            details.append(f"{self.filenames[pid]} — {' · '.join(steps)}")
        return {"edits": details, "measurements_reused": len(self.prepared.hits) if self.prepared else 0,
                "reused": self.reused, "compared": self.checked, "inspected": self.probed,
                "eyes": self.eyes, "unmeasured": self.unavailable,
                "measurement_note": self._measurement_note(),
                "retried": self.retried, "recovered": self.recovered, "unmeasured_reasons": dict(self.unmeasured),
                "automatic_edits": len(edits), "automatic_crops": sum(bool(r.get("crop")) for r in edits.values()),
                "changed": self.changed, "review": self.review}


def preparation_status(db, cache_dir):
    """Read-only readiness for the current catalog. Never analyze photos on page load."""
    from app_paths import media_root

    if not os.path.isdir(os.path.join(cache_dir, "photo-preparation")):
        return None
    return Publication(db, media_root(cache_dir), db.effective_config(), cache_dir=cache_dir).prepared


def prepare_site(run, life_list, highlights, options):
    """Reduce the full ranked lists to the requested sizes before staging.

    Keep private review notes and recipe overrides out of the public data.
    An entry with no usable photo has no public page in automatic mode.
    """
    limit = options["photos_per_species"]
    per_bucket = options["limit_per_bucket"]
    cover = options.get("cover_id")
    entries = life_list["species"]
    buckets = highlights["buckets"]
    other = highlights["unidentified"]
    groups = [(e, limit, True) for e in entries] + [(b, per_bucket, False) for b in [*buckets, other]]
    # Each appearance is a separate selection decision, even when the
    # Life List and Highlights share a photo and reuse its measurements.
    run.candidate_total = sum(len(entry["photos"]) for entry, _, _ in groups)
    # The number of requested placements is known before ranking. The
    # unique output count is not: sections can share photos or omit a tie.
    run.placements = sum(min(count, len(entry["photos"])) for entry, count, _ in groups)
    subjects = WebsiteSubjects(run.db, run.checkpoint)
    for entry, count, life in groups:
        photos = entry["photos"]
        if not photos:
            continue
        pinned = cover if cover in {p["id"] for p in photos[:count]} else None
        selected = run.choose(entry, count, pinned, life=life, subjects=subjects)
        entry.update(photos=selected, loaded_count=len(selected), has_more=len(photos) > len(selected))
        if not selected:
            continue
        best = selected[0]
        if life:
            entry["best"] = best
        if best["id"] != photos[0]["id"] or (entry.get("best_decision") or {}).get("kind") in ("tie", "unanalyzed"):
            entry["best_decision"] = {"kind": "publication", "photo_id": best["id"]}
            if life:
                entry["best_source"] = "publication"
            else:
                entry.update(best_timestamp=best["timestamp"], best_quality=best["quality_score"],
                             best_score=best["highlight_score"])
    life_list["species"] = [e for e in entries if e["photos"]]
    life_list["meta"].update(photos_per_species=limit, species_count=len(life_list["species"]),
                             photo_count=len({p["id"] for e in life_list["species"] for p in e["photos"]}))
    highlights["buckets"] = [b for b in buckets if b["photos"]]
    highlights["meta"]["limit_per_bucket"] = per_bucket
