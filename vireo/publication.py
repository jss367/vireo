"""Choose photographs and render output-only edits for a publication.

The candidate list is supplied by the destination, so a trip, workspace or
explicit selection cannot expand during ranking. Never change catalog decisions.
"""

from __future__ import annotations

import hashlib
import json
import logging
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
from highlights_payload import LOW_DETAIL_REASON
from image_loader import RAW_DECODE_ALIGNED, load_image
from itsdangerous import BadData, URLSafeTimedSerializer
from job_contract import ProgressInterval
from photo_preparation import PreparationCache, recommendation_ids
from PIL import Image
from publication_edits import finish_detail, highlight_recovery, snapshot_current, tone_options, trusted_eye
from publication_quality import (
    Appearance,
    Pose,
    framed_subject,
    localized,
    measure,
    native_focus,
    projected,
    projected_mask,
)
from publication_species import WebsiteSubjects
from resource_ledger import ResourceWaitCancelled
from scoring import DETAIL_SCALE_PX
from services import detection_store, edit_suggestions
from services.subject_masks import load_active_mask
from site_selections import SiteSelections, candidate_inputs, selection_key

log = logging.getLogger(__name__)
# Above a 1,600 × 1,600 subject box, prefer composition and focus over more pixels.
_SUBJECT_PIXEL_TARGET = 1600**2
_PROBE_SIZE = 960
_RENDER_SIZE = 1024
# Avoid an automatic change for a rounding difference or a near tie.
_MIN_EDIT_GAIN = .005
#: How much better the photo as a whole must look for a crop to be used by itself.
_MIN_CROP_GAIN = .03
# Keep one recommendation unless another finalist improves the identification
# score by at least three points on the final 100-point scale.
_IDENTIFICATION_MARGIN = .03
_NO_SUBJECT = "Could not locate the animal reliably"
_PREVIEWS = URLSafeTimedSerializer(secrets.token_bytes(32), salt="publication-preview")
# Preparing a chosen photo takes seconds. Losing the app costs at most this many.
_SAVE_EVERY = 20
_STALE = "This photo or its edits changed. Prepare it again before publishing."


class PhotosChanged(ValueError):
    """Chosen photos that no longer match what this run prepared.

    Preparing the selection again settles them: the other photos keep their
    finished edits and renders.
    """

    def __init__(self, names: list[str]) -> None:
        self.names = names
        shown = ", ".join(names[:3]) + (f" and {len(names) - 3:,} more" if len(names) > 3 else "")
        message = _STALE.replace("This photo", shown)
        super().__init__(message if len(names) == 1 else message.replace(" its ", " their ").replace("it again", "them again"))


def _revision(db, pid, *, copies=None, cached_copy=False):
    """Bind the displayed render to the original, workspace and editing decisions.

    Vireo's cache cleanup can drop the photo's working copy at any time. That
    changes nothing the user chose, so it must not refuse a finished render.
    ``cached_copy`` also binds the working copy, for measurements kept on disk.
    """
    row = db.photos.review_rows([pid]).get(pid)
    if not row or row["flag"] == "rejected":
        raise ValueError(_STALE)
    try:
        stat = os.stat(os.path.join(row["folder_path"], row["filename"]))
        source = stat.st_size, stat.st_mtime_ns
    except OSError:
        source = None
    proposal = db.edit_suggestions.get(pid) or {}
    if copies is None:
        copies = db.photo_versions.publication_copies([pid]).get(pid, ())
    state = (db.catalog_key, pid, source, row["timestamp"], row["flag"],
             edit_suggestions.fingerprints(
                 db, [pid], publication=True, cached_copy=cached_copy).get(pid), db.get_photo_edit_recipe(pid),
             proposal.get("revision"), proposal.get("status"), copies)
    return hashlib.sha256(json.dumps(state, sort_keys=True).encode()).hexdigest()


def saved_preview(db, pid):
    """Bind a reviewed original or existing saved edit without applying an override."""
    return _PREVIEWS.dumps({"revision": _revision(db, pid), "override": None})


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
    if (preview["revision"] != _revision(db, pid)
            or not snapshot_current(db, pid, preview["override"], media_dir, from_copy=preview.get("from_copy", False))):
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
    subject_pixels: float | None = None
    appearance_score: float = 0
    pose: Pose = Pose.UNKNOWN
    copies: tuple[dict, ...] = ()

    @property
    def pid(self):
        return self.photo["id"]

    @property
    def has_eye(self):
        return bool(self.pose or self.photo.get("eye_reliable"))


@dataclass
class Version:
    """Keep the ranking appearance independent of any automatic output recipe."""

    appearance: Appearance
    recipe: dict | None
    automatic: bool
    from_copy: bool = False
    compared_copies: bool = False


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


def _subject_pixels(row, box):
    """Estimate the native pixels in the subject box, independent of orientation."""
    if not localized(box):
        return None
    if not row.get("width") or not row.get("height"):
        # For older rows the measured long edge is all we know.
        span = row.get("subject_detail_px")
        return span * span if span and span > 0 else None
    return max(0, box["w"] * box["h"] * row["width"] * row["height"])


def _shortlist(candidates, limit, *, reconsider=False):
    """Include the leader, edited challengers and different moments before near duplicates."""
    ordered = sorted(candidates, key=lambda c: -c.priority)
    leaders = ordered[:2]
    if reconsider and ordered:
        # The highest scores can all be from one distant burst. Reserve a
        # place for a well-rated subject with more usable source pixels.
        strong = (c for c in ordered if c.priority >= ordered[0].priority - .10)
        closest = max(strong, key=lambda c: min(c.subject_pixels or 0, _SUBJECT_PIXEL_TARGET))
        incumbents = [c for c in candidates if c.photo.get("is_highlighted")]
        picks = [c for c in ordered if c.photo.get("flag") == "flagged"]
        leaders = [*incumbents[:1], ordered[0], closest, *picks[:1], *incumbents[1:2]]
    days = {}
    moments = {}
    precision = 16 if reconsider else 19  # successive minutes vs. seconds
    for candidate in ordered:
        time = candidate.photo.get("timestamp")
        if reconsider and time:
            days.setdefault(time[:10], candidate)
        moments.setdefault(time[:precision] if time else candidate.pid, candidate)
    edited = [c for c in ordered if c.photo.get("edit_recipe") or c.copies]
    # Reserve room for prior editing decisions even across a long trip.
    pool = [*leaders[:3], *edited[:2], *leaders[3:], *days.values(), *moments.values(), *ordered]
    unique = {}
    for candidate in pool:
        unique.setdefault(candidate.pid, candidate)
        if len(unique) >= max(6, 2 * limit):
            break
    return list(unique.values())


def _improves_highlight(challenger, leader):
    if (leader.photo.get("flag") == "flagged" and challenger.photo.get("flag") != "flagged"
            and not challenger.has_eye):
        return False
    return (not leader.photo.get("edit_recipe")
            and (not localized(leader.box) or localized(challenger.box))
            and challenger.score >= leader.score + .10
            and challenger.appearance_score >= leader.appearance_score + .06)


def _prefer_highlight(ranked):
    """Defer to an earlier assessment of pose and expression in close calls.

    Require a material gain in both the overall rank and the original
    rendering. Native focus alone can reward sharp foliage in front of a
    hidden face. Preserve actual scores and the order of all other choices.
    """
    leader = next((c for c in ranked if c.photo.get("highlight_rank") == 1), None)
    if not leader or ranked[0] is leader:
        return

    # Stable partition: a weakly supported first challenger should not hide
    # a stronger case immediately behind it.
    ranked.sort(key=lambda c: 0 if _improves_highlight(c, leader) else 1 if c is leader else 2)


def _identification_pick(ranked, reconsider):
    """Compare eligible alternatives only. Detail cannot undo a pose decision."""
    primary = ranked[0]
    leader = next((c for c in ranked if c.photo.get("highlight_rank") == 1), None) if reconsider else None

    def eligible(c):
        if c is primary:
            return True
        if (localized(primary.box) and not localized(c.box)) or (primary.has_eye and not c.has_eye):
            return False
        if primary.pose == Pose.CLEAR_HEAD and c.pose != Pose.CLEAR_HEAD:
            return False
        return leader is None or c is leader or _improves_highlight(c, leader)

    return max((c for c in ranked if eligible(c)), key=lambda c: c.identification_score)


def _automatic_photos(entry, selected, cover):
    automatic = (entry.get("best_decision") or {}).get("agent_selected")
    return [p for p in selected if p["id"] != cover and (automatic or not p.get("is_highlighted"))]


def _tiers(photos, decision, cover, copies=()):
    """Pin covers and manual choices. Compare automated highlights with challengers."""
    pinned = [p for p in photos if p["id"] == cover]
    if pinned:
        yield pinned, True
    remaining = [p for p in photos if p["id"] != cover]
    if (decision or {}).get("kind") == "publication":
        preferred = [p for p in remaining if p["id"] == decision["photo_id"]]
        if preferred:
            yield preferred, True
            remaining.remove(preferred[0])
    if (decision or {}).get("agent_selected"):
        # Don't probe every unprocessed original when we already have a
        # scored field. Keep edits, picks and previous highlights in play.
        ready, unscored = [], []
        for p in remaining:
            known = (p.get("is_highlighted") or p.get("quality_score") is not None
                     or p.get("subject_tenengrad") is not None
                     or p.get("edit_recipe") or p["id"] in copies or p.get("flag") == "flagged")
            (ready if known else unscored).append(p)
        if unscored and all(p.get("is_highlighted") for p in ready):
            yield remaining, False
            return
        if ready:
            yield ready, False
        if unscored:
            yield unscored, False
        return
    tied = set((decision or {}).get("tied_photo_ids", []))
    if tied:
        yield [p for p in remaining if p["id"] in tied], False
    for photo in remaining:
        if photo.get("is_highlighted") and photo["id"] not in tied:
            yield [photo], True
    others = [p for p in remaining if not p.get("is_highlighted") and p["id"] not in tied]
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
        self.representative_weights = None
        if cache_dir and not identification:
            from representative_feedback import preferences, weights

            self.representative_weights = weights(db, preferences(db))
            self.pipeline = {**self.pipeline, "eye_detect_enabled": True}
        self.prepared = PreparationCache(self, cache_dir) if cache_dir else None
        self.recommendation = {}
        self.alternatives = {}
        self.comparisons = {}
        self.reused = 0
        self.reused_edits = {}
        self.unreliable = set()
        self.samples = {}
        self.versions = {}
        self.revisions = {}
        self._saved_revisions = {}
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

    def _candidates(self, photos, chosen, copies=None, *, volumes=None):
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
            versions = () if chosen or photo.get("edit_recipe") or not copies else copies.get(pid, ())
            score = photo.get("highlight_score") or row["quality_score"] or 0.
            detected = False
            fixed = chosen and len(photos) == 1
            if row["quality_score"] is None and (not fixed or not (boxes or photo.get("edit_recipe"))):
                sample = self._sample(row, boxes)
                if volumes and pid in self.unreliable:
                    volumes.check(row["folder_path"], refresh=True)
                if sample:
                    score, box, detected = sample
                elif not (chosen or photo.get("edit_recipe") or versions):
                    continue
            source = os.path.join(row["folder_path"], row["filename"]) if detected or len(boxes) == 1 else None
            result.append(Candidate(photo, score, box, detected, source=source,
                                    subject_pixels=_subject_pixels(row, box) if source else None, copies=versions))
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
            appearance = measure(image, region, identification=self.identification, foreground=foreground,
                                 source_localized=localized(box, recipe))
            if not appearance.visible:
                return appearance, None
            return appearance, measure_edit(image, region, foreground, eye)

    def _subject_mask(self, candidate, stack):
        if candidate.box and not candidate.detected:
            row = self.db.masks_features.active_prompt_detection(candidate.pid, include_eye_source=True)
            if row and not row["subject_verdict"] and all(
                abs(row["box_" + k] - candidate.box[k]) < 1e-5 for k in "xywh"
            ):
                mask = load_active_mask(self.db, candidate.pid)
                if mask is not None:
                    stack.callback(mask.close)
                    return mask, dict(row)
        return None, None

    def _bind(self, pid, copies=None):
        """Remember what the photo looked like when this run first prepared it."""
        if pid not in self.revisions:
            self.revisions[pid] = _revision(self.db, pid, copies=copies)
            self._saved_revisions[pid] = _revision(self.db, pid, copies=copies, cached_copy=True)

    def _version(self, candidate):
        pid = candidate.pid
        # The same source can be pinned in one group and automatic in another.
        # Whether a copy won is separate from whether copies were eligible.
        compare_copies = bool(candidate.copies)
        if pid in self.versions and self.versions[pid].compared_copies == compare_copies:
            return self.versions[pid]
        photo = self.db.photos.get(pid, verify_workspace=True)
        if not photo or photo["flag"] == "rejected":
            return None
        self.filenames[pid] = photo["filename"]
        self._bind(pid, copies=candidate.copies or None)
        folder = self.db.folders.get(photo["folder_id"])
        saved = self.db.get_photo_edit_recipe(pid)
        cached = self.prepared and self.prepared.get(pid, "render")
        if (cached and cached["box"] == candidate.box and cached["detected"] == candidate.detected
                and cached["copies"] == compare_copies
                and cached["revision"] == self._saved_revisions[pid]
                and snapshot_current(self.db, pid, cached["override"], self.media_dir, from_copy=cached["from_copy"])):
            recipe = cached["override"]
            version = Version(Appearance(**cached["appearance"]), recipe or saved, bool(recipe),
                              from_copy=cached["from_copy"], compared_copies=compare_copies)
            self.versions[pid] = version
            return version
        before = len(self.review)
        with ExitStack() as stack:
            mask, owner = self._subject_mask(candidate, stack)
            best = self._best_render(candidate, photo, folder, saved, mask, owner)
            if candidate.copies and not saved:
                best = self._compare_copies(candidate, photo, folder, mask, best)
        best.compared_copies = compare_copies
        if self.prepared and len(self.review) == before and pid not in self.unreliable:
            self.prepared.put(pid, "render", {
                "box": candidate.box, "detected": candidate.detected, "revision": self._saved_revisions[pid],
                "copies": compare_copies, "from_copy": best.from_copy,
                "appearance": asdict(best.appearance), "override": best.recipe if best.automatic else None,
            })
        self.versions[pid] = best
        return best

    def _compare_copies(self, candidate, photo, folder, mask, best):
        """Compare saved renditions of one source without consuming more frame slots."""
        for recipe in candidate.copies:
            self.checkpoint()
            try:
                if not snapshot_current(self.db, candidate.pid, recipe, self.media_dir, from_copy=True):
                    continue
                box = framed_subject(candidate.box, recipe)
                look, _ = self._measure(photo, folder, box, recipe, mask)
            except InterruptedError:
                raise
            except (OSError, ValueError):
                self.review.append(f"{photo['filename']} — could not compare a virtual copy")
                continue
            if look.usable and (not best.appearance.usable or look.score > best.appearance.score):
                # A copy is an output override. The original's recipe stays untouched.
                best = Version(look, recipe, True, from_copy=True)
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
                                                 options, plan.balanced.get("crop"), mask, eye,
                                                 recovery=highlight_recovery(plan, evidence))
                    if winner:
                        if plan.use_mask and owner and mask is not None:
                            winner = finish_detail(
                                winner, photo, folder, self.media_dir, owner, mask, self.checkpoint,
                            )
                        return Version(original, winner, True)
            except InterruptedError:
                raise
            except (OSError, ValueError) as exc:
                log.warning("Could not prepare an edit for photo %d: %s", candidate.pid, exc)
                self.review.append(f"{photo['filename']} — automatic edit unavailable")
        return Version(original, saved, False)

    def _compare_edits(self, photo, folder, box, original, evidence, options, crop, mask, eye, *, recovery=None):
        """Compare tones, then recheck framing, noise reduction and highlight recovery at the final crop.

        A crop leaves the animal's own tones alone, so scoring those cannot
        show what it adds. It is used when the photo looks clearly better with
        the animal larger, and a tone then has to improve the cropped photo.
        A tone can pass on the whole photo and still wash out the cropped one,
        so the next best tones get a turn before the crop is given up.
        """
        best = None
        looks = {}
        passed = []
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
                reference = replace(rendered, middle=evidence.middle, span=evidence.span, color=evidence.color)
            if recipe.get("adjustments", {}).get("dehaze") and (
                rendered.noise > reference.noise + .5
                or rendered.texture < .85 * reference.texture
                or rendered.sky_rim > reference.sky_rim + 5
                or rendered.blue_fringe > reference.blue_fringe + 5
            ):
                return None
            if (appearance.usable and appearance.visible >= .995
                    and appearance.clipping <= min(original.clipping, baseline.clipping) + .01
                    and appearance.frame_clipping <= min(original.frame_clipping, baseline.frame_clipping) + .02
                    and not reference.patches.washed_out(rendered.patches)):
                score = score_edit(reference, rendered)
                # Break close ties in favor of treating a dark animal and
                # glaring background separately. Never waive the minimum gain.
                preference = 0.
                if recipe.get("local") and reference.middle < 85 and reference.glare > .03:
                    preference = _MIN_EDIT_GAIN
                total = score.total + preference
                if score.total > minimum:
                    passed.append((total, recipe))
                    if total > threshold:
                        best, threshold = recipe, total
                        looks["best"] = appearance
            return reference, appearance, rendered

        for recipe in options:
            consider(recipe, evidence)
        if recovery and recovery not in options:
            consider(recovery, evidence)
        if crop:
            # Magnification changes texture and grain. Judge a cropped edit
            # against the same crop without tone or sharpening adjustments.
            tone, toned = best, looks.get("best")
            others = [r for _, r in sorted(passed, key=lambda item: -item[0]) if r is not tone]
            plain = {"version": 1, "crop": crop}
            cropped = consider(plain, None)
            if cropped is None:
                return best
            reference, framed, rendered = cropped
            closer = (framed.usable and framed.visible >= .995
                      and framed.framing_score >= original.framing_score + _MIN_CROP_GAIN)
            if closer:
                best = plain
                minimum = threshold = score_edit(reference, rendered).total + _MIN_EDIT_GAIN
            if tone:
                consider({**tone, "crop": crop}, reference, framed)
                # A small backlit subject can hide color noise at full-frame
                # preview scale. Check the other denoiser at the final crop.
                if tone.get("adjustments", {}).get("dehaze"):
                    mode = tone["adjustments"].get("denoise_mode")
                    for alternate in options:
                        controls = alternate.get("adjustments", {})
                        if controls.get("dehaze") and controls.get("denoise_mode") != mode:
                            consider({**alternate, "crop": crop}, reference, framed)
                            break
            if recovery and recovery != tone:
                consider({**recovery, "crop": crop}, reference, framed)
            for alternate in others:
                if best is not plain:
                    break
                consider({**alternate, "crop": crop}, reference, framed)
                if best is not plain and looks["best"].score < toned.score:
                    best = plain
                    break
            if best is plain and toned and toned.score > framed.score:
                return tone
        return best

    def _focus(self, candidate, taxon_class):
        if not candidate.source or not localized(candidate.box):
            return None
        key = f"focus:{taxon_class}"
        cached = self.prepared and self.prepared.get(candidate.pid, key)
        if cached and cached["box"] == candidate.box:
            candidate.pose = Pose(cached["pose"])
            return cached["score"]
        self.checkpoint()
        try:
            image = load_image(candidate.source, max_size=None, raw_decode=RAW_DECODE_ALIGNED)
            if image is None:
                self.unreliable.add(candidate.pid)
                return None
            with image, ExitStack() as stack:
                mask = None
                if self.pipeline.get("eye_detect_enabled") and taxon_class in ("Aves", "Mammalia"):
                    mask, _ = self._subject_mask(candidate, stack)
                detail, candidate.pose = native_focus(image, candidate.box, taxon_class, self.pipeline, mask=mask)
                self.eyes += int(bool(candidate.pose))
                score = float(detail / (detail + 12000))
                if self.prepared:
                    self.prepared.put(candidate.pid, key, {"box": candidate.box, "score": score, "pose": candidate.pose})
                return score
        except (OSError, ValueError):
            self.unreliable.add(candidate.pid)
            return None

    def _compare_focus(self, ready, taxon_class):
        # Keep every finalist on the same scale. Without an unambiguous
        # subject, skipping this weight would effectively give the photo
        # its full appearance score for focus. Use the midpoint instead.
        measured = {c.pid: focus for c in ready if (focus := self._focus(c, taxon_class)) is not None}
        # A stored eye is still useful when the keypoint model isn't running.
        # Give a readable head at most four points, enough to settle close
        # comparisons without requiring a face in every wildlife photograph.
        if taxon_class == "Aves":
            for c in ready:
                if c.has_eye and localized(c.box):
                    c.pose = max(c.pose, Pose.EYE)
        compare_pose = taxon_class == "Aves" and len({c.pose for c in ready}) > 1
        for candidate in ready:
            if measured:
                focus = measured.get(candidate.pid, .5)
                candidate.score = .78 * candidate.score + .22 * focus
                candidate.identification_score = .78 * candidate.identification_score + .22 * focus
            if compare_pose:
                candidate.score = .96 * candidate.score + .02 * candidate.pose
                candidate.identification_score = .96 * candidate.identification_score + .02 * candidate.pose

    def _representative(self, ready, photos, taxon_class):
        """Use the same finished-frame comparison as the Library review dialog.

        Keep the existing order when the incumbent could not be measured or
        fewer than two eligible finalists have comparable evidence.
        """
        from representative_quality import assess, decide_pair

        pool = {c.pid: c for c in ready}
        current = next((p["id"] for p in photos if p["id"] in pool), None)
        if current is None or not localized(pool[current].box):
            return
        data = {}
        for candidate in ready:
            self.checkpoint()
            evidence = assess(self, candidate, taxon_class)
            if evidence and evidence["usable"]:
                data[candidate.pid] = dict(evidence, stamp=candidate.pid)
        if current not in data or len(data) < 2:
            return
        old = data.pop(current)
        pair = decide_pair(old, data.values(), self.representative_weights, ())
        winner = pair["proposed"]["id"] if pair else current
        ready.insert(0, ready.pop(ready.index(pool[winner])))
        return pair is not None

    def _rank(self, photos, limit, chosen, taxon_class, reconsider=False, copies=None):
        candidates = self._candidates(photos, chosen, copies)
        ready = []
        finalists = _shortlist(candidates, limit, reconsider=reconsider)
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
            # Preserve the original score for identification and as a fallback
            # when the finished frames lack comparable measurements.
            candidate.appearance_score = version.appearance.score
            candidate.score = .75 * candidate.appearance_score + .25 * candidate.priority
            identification = version.appearance.identification_score
            if identification is None:
                identification = version.appearance.score
            candidate.identification_score = .75 * identification + .25 * candidate.priority
            ready.append(candidate)
        if len(ready) > 1:
            self._compare_focus(ready, taxon_class)
            if reconsider:
                # Reward usable subject resolution once, on the same scale
                # for every finalist, without disturbing identification scores.
                for candidate in ready:
                    if candidate.subject_pixels is not None:
                        candidate.score -= .10 * max(0., 1 - candidate.subject_pixels / _SUBJECT_PIXEL_TARGET)
        ready.sort(key=lambda c: -c.score)
        if reconsider:
            _prefer_highlight(ready)
        decisive = False
        if self.representative_weights and len(ready) > 1:
            decisive = bool(self._representative(ready, photos, taxon_class))
        if ready:
            primary = ready[0]
            alternate = _identification_pick(ready, reconsider)
            gain = alternate.identification_score - primary.identification_score
            if gain >= _IDENTIFICATION_MARGIN:
                self.alternatives[primary.pid] = (alternate.pid, round(100 * gain, 1))
            elif reconsider and primary.photo.get("highlight_rank") == 1:
                # A technically strong alternative can still be worth seeing.
                # Retain the subject and pose checks even for an opt-in choice.
                other = _identification_pick(ready, False)
                gain = other.identification_score - primary.identification_score
                if localized(other.box) and gain >= _IDENTIFICATION_MARGIN:
                    self.comparisons[primary.pid] = (other.pid, round(100 * gain, 1))

        def tied_at(index):
            if index == 1 and decisive:
                return False
            left, right = ready[index - 1], ready[index]
            # The earlier Highlight settles its own close call, even when
            # more than one remaining slot is tied at the cutoff.
            if reconsider and left.photo.get("highlight_rank") == 1:
                return False
            return abs(left.score - right.score) < .0001

        if len(ready) > limit and tied_at(limit):
            self.review.append(f"{ready[limit-1].photo['filename']} — indistinguishable finalists")
            self.tied = True
            end = limit - 1
            while end and tied_at(end):
                end -= 1
            return ready[:end], True
        return ready[:limit], False

    def _select(self, entry, limit, cover):
        selected = []
        decision = entry.get("best_decision") or {}
        copies = {}
        if entry.get("species"):
            copies = self.db.photo_versions.publication_copies([p["id"] for p in entry["photos"]])
        for tier, chosen in _tiers(entry["photos"], decision, cover, copies):
            taxon_class = (entry.get("taxonomic_class") or {}).get("name")
            ranked, tied = self._rank(tier, limit - len(selected), chosen, taxon_class,
                                      bool(decision.get("agent_selected")) and not chosen, copies)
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
        if choices and all(_revision(self.db, pid, cached_copy=True) == rev
                           and snapshot_current(self.db, pid, recipe, self.media_dir, from_copy=from_copy)
                           for pid, rev, recipe, from_copy in choices):
            by_id = {p["id"]: p for p in candidates}
            for pid, _, recipe, from_copy in choices:
                self._bind(pid)
                self.filenames[pid] = by_id[pid]["filename"]
                self._restore_override(pid, recipe, from_copy)
                self._reused_ids.add(pid)
            self.selections.remember(key, choices)
            return [by_id[pid] for pid, *_ in choices]

        before = len(self.review)
        selected = self._select(entry, limit, cover)
        # A failed decode or detector can temporarily hide the real winner.
        if selected and len(self.review) == before and not any(p["id"] in self.unreliable for p in candidates):
            ids = [photo["id"] for photo in selected]
            self.selections.remember(key, [(pid, self._saved_revisions[pid], *self._override(pid)) for pid in ids])
        return selected

    def _verify_site(self, subjects, entry, selected, cover, life):
        ids = [p["id"] for p in _automatic_photos(entry, selected, cover)]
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
        self.comparisons.clear()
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
        self._review_detail(entry, selected, cover)
        if selected and selected[0]["id"] != photos[0]["id"]:
            self.changed.append(f"{name} — {photos[0]['filename']} → {selected[0]['filename']}")
        return selected

    def note_off_focus(self, photo):
        """List a photo whose full frame was kept because its subject is in doubt."""
        problem = edit_suggestions.off_focus_note(self.db, photo["id"])
        note = f"{photo['filename']} — {problem}"
        # The life list and Highlights can both show the photo.
        if problem and note not in self.review:
            self.review.append(note)

    def _review_detail(self, entry, selected, cover):
        # Report even on cache hits, after any species-verification swaps.
        for photo in selected:
            self.note_off_focus(photo)
        automatic = _automatic_photos(entry, selected, cover)
        if not automatic:
            return
        rows = self.db.photos.review_rows([p["id"] for p in automatic])
        for photo in automatic:
            pixels = rows.get(photo["id"], {}).get("subject_detail_px")
            if LOW_DETAIL_REASON in (photo.get("reasons") or []):
                self.review.append(f"{photo['filename']} — check the animal for low subject detail")
            elif pixels and 0 < pixels < DETAIL_SCALE_PX:
                self.review.append(f"{photo['filename']} — the animal spans only {pixels:.0f} source pixels")

    def _recommend(self, entry, selected, subjects):
        if not selected:
            self.recommendation = self._held_recommendation(entry)
        else:
            primary = selected[0]["id"]
            optional = primary in self.comparisons
            choices = self.comparisons if optional else self.alternatives
            alternate, gain = choices.get(primary, (primary, 0))
            if primary != alternate and subjects:
                check = next(subjects.check(entry, [alternate], self.overrides([alternate])))[1]
                if check.conflict:
                    alternate = primary
                else:
                    self._site_checks.append((entry, [alternate], False))
            self.recommendation = {"state": "ready", "primary": primary, "inat": primary if optional else alternate}
            if primary != alternate and optional:
                self.recommendation.update(alternative=alternate, reason=(
                    f"The Highlight stays selected. The alternative scores {gain:g} points higher out of 100 "
                    "for identification, which gives more weight to detail and size."
                ))
            elif primary != alternate:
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
        ids = recommendation_ids(result)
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
        if self.prepared:
            candidate_inputs(self, [pid])
        candidates = self._candidates([photo], True)
        return self._version(candidates[0]) if candidates else None

    def preview(self, pid):
        recipe, from_copy = self._override(pid)
        return _PREVIEWS.dumps({"revision": self.revisions[pid], "override": recipe, "from_copy": from_copy})

    def validate(self, ids):
        """Raise ``PhotosChanged`` naming every photo that changed since it was prepared.

        A changed photo whose original cannot be reached is reported by itself.
        Preparing it again would only publish the site without it.
        """
        changed = {}
        for pid in ids:
            self.checkpoint()
            recipe, from_copy = self._override(pid)
            try:
                current = _revision(self.db, pid)
            except ValueError:  # Rejected or gone since it was prepared.
                current = None
            if (self.revisions[pid] != current
                    or not snapshot_current(self.db, pid, recipe, self.media_dir, from_copy=from_copy)):
                changed[pid] = self.filenames.get(pid, "This photo")
                if current is not None and not self._original_exists(pid):
                    raise ValueError(f"Vireo can no longer reach the original of {changed[pid]}. "
                                     "Connect its drive and publish again.")
        if self._site_checks:
            subjects = WebsiteSubjects(self.db, self.checkpoint)
            for entry, selected, require_match in self._site_checks:
                for pid, check in subjects.check(entry, selected, self.overrides(selected)):
                    if check.conflict or (require_match and not check.match):
                        changed[pid] = self.filenames.get(pid, "This photo")
        if changed:
            raise PhotosChanged(list(changed.values()))

    def validate_or_keep(self, ids):
        """``validate``, keeping this run's measurements for another attempt."""
        try:
            self.validate(ids)
        except PhotosChanged:
            if self.prepared:
                self.prepared.save()
            raise

    def _original_exists(self, pid):
        row = self.db.photos.review_rows([pid])[pid]
        return os.path.exists(os.path.join(row["folder_path"], row["filename"]))

    def _restore_override(self, pid, recipe, from_copy):
        self.versions.pop(pid, None)
        self.reused_edits[pid] = (recipe, from_copy)

    def drop_edit(self, pid):
        """Publish the photo as it is saved, without the edit Vireo made for it."""
        self._restore_override(pid, None, False)

    def _override(self, pid):
        version = self.versions.get(pid)
        if version is None:
            return self.reused_edits.get(pid, (None, False))
        return (version.recipe if version.automatic else None), version.from_copy

    def overrides(self, ids):
        return {pid: recipe for pid in ids if (recipe := self._override(pid)[0]) is not None}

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
            if amount := recipe.get("local", {}).get("background_denoise"):
                steps.append(f"Smooth background {amount:g}")
            for region in recipe.get("local", {}).get("regions", []):
                changes = describe_adjustments(region["adjustments"])
                steps.append(f"{region['region'].capitalize()} adjustments ({changes})")
            for selection in recipe.get("local", {}).get("ranges", []):
                changes = describe_adjustments(selection["adjustments"])
                if changes:
                    steps.append(f"{selection['name']} ({changes})")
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


class ReviewNeeded(ValueError):
    """Chosen photos the user must look at before the site can be published."""

    def __init__(self, problems: list[str]) -> None:
        super().__init__(problems[0])
        self.problems = problems


def _drop_disputed_edits(run, subjects, entry, photos):
    """Drop automatic edits that may leave the named animal out of the photo.

    An edit that causes a label problem by itself is dropped. When the saved
    photo has the problem too, the models may be describing another animal
    than the one the label names, for example because the detector missed it.
    An automatic crop frames the animal the models saw, so it is dropped as
    well. A virtual copy's crop is the photographer's, and stays. Photos chosen
    by hand are included, because their automatic crops can go wrong the same way.
    """
    ids = [p["id"] for p in entry["photos"]]
    for pid, check in subjects.check(entry, ids, run.overrides(ids)):
        recipe, from_copy = run._override(pid)
        if not check.conflict or recipe is None:
            continue
        _, saved = next(subjects.check(entry, [pid], {}))
        if not saved.conflict or (recipe.get("crop") and not from_copy):
            run.drop_edit(pid)
            run.changed.append(f"{entry['species']} — {photos[pid]['filename']}: "
                               f"published without its automatic edit ({check.conflict})")


def _check_prepared(run, subjects, entry, photos, cover, noted):
    """List the photos whose label is still disputed as they will be published.

    None of them had a better photo to give way to, so they are left for the
    photographer.
    """
    ids = [p["id"] for p in entry["photos"] if not p.get("is_highlighted") and p["id"] != cover]
    agreed = []
    for pid, check in subjects.check(entry, ids, run.overrides(ids)):
        if not check.conflict:
            agreed.append(pid)
        elif pid not in noted:
            noted.add(pid)
            run.review.append(f"{entry['species']} — {photos[pid]['filename']}: {check.conflict}")
    if agreed:
        run._site_checks.append((entry, agreed, False))


def _prepare_each(run, ids, photos):
    """Prepare photos one by one and return the unavailable ones.

    Finished photos are saved along the way, so a run that is cancelled, fails
    or loses the app does not have to prepare them again.
    """
    unavailable = []
    try:
        for count, pid in enumerate(ids, 1):
            run.checkpoint()
            if run.explicit(pid) is None:
                unavailable.append(pid)
            else:
                run.note_off_focus(photos[pid])
            if run.prepared and count % _SAVE_EVERY == 0:
                run.prepared.save()
    finally:
        if run.prepared:
            run.prepared.save()
    return unavailable


def _prepare_species_selection(run, groups, cover):
    """Prepare each selected file once, keeping the selection the preview showed.

    Preparing a photo can take several seconds, so photos that are already
    missing or rejected go first and stop the run together, before the others
    are prepared. Label disputes were settled when the photos were chosen, so
    the check after preparation lists what remains instead of failing.
    """
    photos = {p["id"]: p for entry in groups for p in entry["photos"]}
    run.candidate_total = run.placements = len(photos)
    if run.prepared:
        run.prepared.begin_selection(groups)
    rows = run.db.photos.review_rows(list(photos))
    doubtful = {pid for pid in photos if pid not in rows or rows[pid]["flag"] == "rejected"}
    for batch in ([pid for pid in photos if pid in doubtful], [pid for pid in photos if pid not in doubtful]):
        problems = [f"{photos[pid]['filename']} is unavailable. Review the species selection."
                    for pid in _prepare_each(run, batch, photos)]
        if problems:
            raise ReviewNeeded(problems)
    subjects = WebsiteSubjects(run.db, run.checkpoint)
    noted = set()
    named = [entry for entry in groups if entry.get("species")]
    # Two species can share a photo. Settle its edit for both before checking either.
    for entry in named:
        _drop_disputed_edits(run, subjects, entry, photos)
    for entry in named:
        _check_prepared(run, subjects, entry, photos, cover, noted)
    run._report("")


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
    if options.get("species_preset"):
        _prepare_species_selection(run, [*entries, *buckets, other], cover)
        return
    groups = [(e, limit, True) for e in entries] + [(b, per_bucket, False) for b in [*buckets, other]]
    # Each appearance is a separate selection decision, even when the
    # Life List and Highlights share a photo and reuse its measurements.
    run.candidate_total = sum(len(entry["photos"]) for entry, _, _ in groups)
    # The number of requested placements is known before ranking. The
    # unique output count is not: sections can share photos or omit a tie.
    run.placements = sum(min(count, len(entry["photos"])) for entry, count, _ in groups)
    subjects = WebsiteSubjects(run.db, run.checkpoint)
    site_edits = {}
    for entry, count, life in groups:
        photos = entry["photos"]
        if not photos:
            continue
        pinned = cover if cover in {p["id"] for p in photos[:count]} else None
        selected = run.choose(entry, count, pinned, life=life, subjects=subjects)
        entry.update(photos=selected, loaded_count=len(selected), has_more=len(photos) > len(selected))
        if not selected:
            continue
        # A site writes one file per source. Keep the winning rendition even
        # if another group later compares and discards this frame. If both
        # select it, a placement that excluded copies takes precedence.
        for photo in selected:
            pid = photo["id"]
            recipe, from_copy = run._override(pid)
            if not from_copy or pid not in site_edits:
                site_edits[pid] = (recipe, from_copy)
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
    for pid, edit in site_edits.items():
        if run._override(pid) != edit:
            run._restore_override(pid, *edit)
    life_list["species"] = [e for e in entries if e["photos"]]
    life_list["meta"].update(photos_per_species=limit, species_count=len(life_list["species"]),
                             photo_count=len({p["id"] for e in life_list["species"] for p in e["photos"]}))
    highlights["buckets"] = [b for b in buckets if b["photos"]]
    highlights["meta"]["limit_per_bucket"] = per_bucket
