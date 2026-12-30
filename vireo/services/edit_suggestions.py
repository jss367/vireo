"""Suggested edits: a first-pass edit per photo that the user accepts or discards.

A suggestion is an Auto Tone fit on the full frame, camera-mode noise
reduction at high ISO and, when ``edit_suggestion_rules`` allows one, a crop.
It is stored in ``edit_suggestions`` with one rendered image of the adjusted
full frame, and it becomes the photo's edit only through ``accept``.

``states`` is the read the Highlights page makes: it reads the catalog only,
never a photo file, so it is safe with the originals offline. Preparing a
suggestion decodes the photo once (``prepare_photo``; ``SuggestionJobs`` runs
the job, and a Process run prepares its ``process_targets`` itself). A stored
suggestion is current while ``fingerprints`` still matches; a photo that has
any stored edit never gets one, and a decision is never recomputed.

No Flask: callers pass the database and the media root.
"""

from __future__ import annotations

import hashlib
import json
import logging
import os
import sqlite3
import threading
import time
import uuid
from collections.abc import Callable, Iterable, Mapping, Sequence
from contextlib import closing, suppress
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

import edit_suggestion_rules as rules
from app_paths import media_root
from config import config_value
from file_replace import replace_file
from job_runner.lineage import JobLineage
from services.edit_source import (
    SOURCE_ORIGIN_COMPANION,
    SOURCE_ORIGIN_EMBEDDED,
    SOURCE_ORIGIN_WORKING_COPY,
    EditSource,
    edit_source_origin,
)
from services.render_cache import queue_edit_recipe_sync
from services.startup_tasks import utc_iso_now
from services.subject_masks import load_active_mask

if TYPE_CHECKING:
    from sqlite3 import Row

    from db import Database
    from float_image import FloatImage
    from jobs import JobRunner
    from PIL import Image
    from services.service_types import JobDict, JsonDict

log = logging.getLogger(__name__)

#: Long edge of the one decode and of the stored image of a suggestion.
PREVIEW_LONG_EDGE = 1280
JOB_TYPE = "edit-suggestions"
IMAGE_DIR = "edit-suggestions"
_JPEG_QUALITY = 88
# Held while a rendered image takes its served name and its row is stored,
# and for the whole of a cleanup pass. Every workspace's job writes to the
# one image folder, so without it a cleanup could list an image whose row is
# not stored yet and delete it. Always taken before the catalog write lock.
_IMAGES_LOCK = threading.Lock()
# A staging file older than this belongs to a process that died: rendering
# and storing one suggestion takes seconds.
_STAGING_MAX_AGE_S = 3600
# Keep a sample of failures in the job result; ``errors_total`` has the count.
_MAX_ERROR_DETAILS = 50

_FALLBACK_NOTES = {
    SOURCE_ORIGIN_EMBEDDED: "Fitted on the camera JPEG inside the RAW file; the RAW data could not be decoded.",
    SOURCE_ORIGIN_COMPANION: "Fitted on the camera JPEG; the original could not be used.",
    SOURCE_ORIGIN_WORKING_COPY: "Fitted on Vireo's working copy of the photo.",
}


class SuggestionConflict(Exception):
    """A decision the catalog no longer allows, with the sentence to show."""


@dataclass(frozen=True)
class _Gathered:
    """One photo's subject evidence and whether its active mask belongs to
    the primary subject."""

    evidence: rules.Evidence
    mask_usable: bool


def image_path(media_dir: str, photo_id: int, revision: str) -> str:
    return os.path.join(media_dir, IMAGE_DIR, f"{int(photo_id)}-{revision}.jpg")


def cropped_image(path: str, crop: dict[str, float]) -> bytes:
    """The stored proposal image at ``path`` cut to ``crop``, as JPEG bytes.

    ``crop`` holds fractions of the frame, as an edit recipe stores them.
    """
    import io

    from PIL import Image

    with Image.open(path) as image:
        width, height = image.size
        left, top = round(crop["x"] * width), round(crop["y"] * height)
        right = max(left + 1, round((crop["x"] + crop["w"]) * width))
        bottom = max(top + 1, round((crop["y"] + crop["h"]) * height))
        out = io.BytesIO()
        image.crop((left, top, min(right, width), min(bottom, height))).save(
            out, "JPEG", quality=_JPEG_QUALITY,
        )
    return out.getvalue()


def fingerprints(
    db: Database, photo_ids: Iterable[int], *, publication: bool = False, cached_copy: bool = True,
) -> dict[int, str]:
    """``{photo_id: fingerprint}`` of the catalog values a suggestion reads.

    ``cached_copy=False`` leaves out the working copy, which cache cleanup can drop.
    """
    floor = config_value(db.effective_config(), "detector_confidence")
    signatures = db.edit_suggestions.signatures(
        photo_ids, db.catalog_key, publication=publication, cached_copy=cached_copy,
    )
    return {
        photo_id: hashlib.sha1(
            f"{rules.RULES_VERSION}|{floor}|{signature}".encode(), usedforsecurity=False,
        ).hexdigest()
        for photo_id, signature in signatures.items()
    }


def _wanted_ids(db: Database, photo_ids: Sequence[int], top_ids: Iterable[int]) -> set[int]:
    """The photos that should have a suggestion: unedited, not rejected, and
    a pick, a highlight or one of the caller's top candidates."""
    visible = db.edit_suggestions.photo_states(photo_ids, db.catalog_key)
    edited = db.edit_suggestions.photos_with_recipe_row(photo_ids)
    highlights = {
        photo_id
        for ids in db.species_curation.get_highlights(eligible_only=True).values()
        for photo_id in ids
    }
    top = {int(photo_id) for photo_id in top_ids}
    return {
        photo_id for photo_id, photo in visible.items()
        if photo["flag"] != "rejected" and photo_id not in edited
        and (photo["flag"] == "flagged" or photo_id in highlights or photo_id in top)
    }


def _entry(row: dict[str, Any]) -> JsonDict:
    adjustments = (json.loads(row["adjustments"]) or {}).get("adjustments") or {}
    return {
        "status": "open",
        "revision": row["revision"],
        "summary": rules.describe_adjustments(adjustments),
        "has_adjustments": bool(adjustments),
        "crop": json.loads(row["crop"]) if row["crop"] else None,
        "crop_aspect": row["crop_aspect"],
        "notes": json.loads(row["notes"]),
    }


def states(
    db: Database, photo_ids: Sequence[int], media_dir: str | None, top_ids: Iterable[int] = (),
) -> JsonDict:
    """What each photo's suggestion is now, and which photos still need one.

    ``photos`` maps a photo id to its ``open`` suggestion, to ``none`` (Vireo
    proposed nothing) or to the user's ``accepted`` / ``dismissed`` decision.
    ``missing`` lists, in the caller's order, the wanted photos that have no
    current suggestion; ``top_ids`` are the caller's top candidates. An open
    suggestion whose image is gone counts as missing; ``media_dir=None``
    skips that file check (the Process plan, which only counts).
    """
    photo_ids = list(dict.fromkeys(int(photo_id) for photo_id in photo_ids))
    rows = db.edit_suggestions.get_many(photo_ids)
    visible = db.edit_suggestions.photo_states(photo_ids, db.catalog_key)
    edited = db.edit_suggestions.photos_with_recipe_row(photo_ids)
    current = fingerprints(db, [photo_id for photo_id in rows if photo_id in visible])
    photos: dict[str, JsonDict] = {}
    settled: set[int] = set()
    for photo_id, row in rows.items():
        if photo_id not in visible:
            continue
        if row["status"] in ("accepted", "dismissed"):
            settled.add(photo_id)
            photos[str(photo_id)] = {"status": row["status"]}
            continue
        if photo_id in edited or visible[photo_id]["flag"] == "rejected":
            continue
        if row["fingerprint"] != current.get(photo_id):
            continue
        if row["status"] == "none":
            settled.add(photo_id)
            photos[str(photo_id)] = {"status": "none", "notes": json.loads(row["notes"])}
        elif media_dir is None or os.path.isfile(image_path(media_dir, photo_id, row["revision"])):
            settled.add(photo_id)
            photos[str(photo_id)] = _entry(row)
    # With suggested edits off, nothing is owed; suggestions already made stay.
    wanted = _wanted_ids(db, photo_ids, top_ids) if suggestions_per_species(db) > 0 else set()
    return {
        "photos": photos,
        "missing": [photo_id for photo_id in photo_ids if photo_id in wanted and photo_id not in settled],
    }


def _chosen(db: Database, photo_id: int, primary: dict[str, Any]) -> bool:
    """Whether the reviewer picked or drew the primary region."""
    import subjects

    choice = db.subjects.choice(photo_id)
    return primary.get("detector_model") == subjects.REVIEWER_MODEL or bool(
        choice and choice["detection_id"] == primary["id"]
    )


def off_focus_note(db: Database, photo_id: int) -> str | None:
    """Why an automatic edit keeps the full frame of a photo whose subject is in doubt.

    None when the region is trusted, and when the photographer's own edit
    already decides the framing.
    """
    import subjects

    if db.edit_suggestions.photos_with_recipe_row([photo_id]):
        return None
    primary = next(iter(subjects.retained(db, photo_id)), None)
    if primary is None or _chosen(db, photo_id, primary):
        return None
    doubtful = rules.faint_and_off_focus(primary, db.subjects.focus_point(photo_id))
    return rules.NOTE_FAR_FROM_FOCUS if doubtful else None


def _gather(db: Database, photo_id: int) -> _Gathered | None:
    """The photo's subject evidence, or None when Highlights would not show it."""
    import subjects
    from species_memberships import subject_is_background_like
    from subject_framing import nested_focus_candidate

    row = next(iter(db.species_curation.get_highlights_candidates(None, photo_id=photo_id)), None)
    if row is None:
        return None
    regions = subjects.retained(db, photo_id)
    species = row["species_names"]
    if not regions:
        return _Gathered(rules.Evidence(species_count=len(species)), False)
    primary = regions[0]
    chosen = _chosen(db, photo_id, primary)
    predictions = {subject["detection_id"]: subject for subject in row["subject_predictions"]}
    nested = off_focus = False
    if not chosen:
        focus = db.subjects.focus_point(photo_id)
        nested = nested_focus_candidate(primary, subjects.retained(db, photo_id, min_conf=0), focus) is not None
        off_focus = rules.faint_and_off_focus(primary, focus)
    confirmed = predicted = None
    if len(species) == 1:
        top = predictions.get(primary["id"])
        confirmed, predicted = db.edit_suggestions.class_evidence(
            photo_id, top["prediction_id"] if top else None,
        )
    mask_owner = db.masks_features.active_prompt_detection(photo_id)
    evidence = rules.Evidence(
        regions=tuple(regions),
        primary_chosen=chosen,
        background_like=frozenset(
            detection_id for detection_id, subject in predictions.items()
            if subject_is_background_like(subject)
        ),
        nested_focus=nested,
        far_from_focus=off_focus,
        species_count=len(species),
        confirmed_class=confirmed,
        predicted_class=predicted,
    )
    return _Gathered(evidence, bool(mask_owner and mask_owner["id"] == primary["id"]))


def _fit_copy(img: Image.Image | FloatImage) -> Image.Image | FloatImage:
    """A copy the tone fit may shrink in place, with the RAW alignment
    metadata a float image's own ``copy`` drops."""
    copy = img.copy()
    copy.info = dict(img.info)
    return copy


def _proposal(
    db: Database, photo: Row, gathered: _Gathered, edit: EditSource, img: Image.Image | FloatImage,
) -> tuple[JsonDict | None, dict[str, Any] | None, list[str]]:
    """``(adjustments recipe, framing, notes)`` for a decoded photo."""
    import auto_tone
    import numpy as np
    from camera_denoise import camera_metadata
    from edit_recipe import normalize_recipe
    from quality import mask_bbox_fractions

    plan = rules.decide_subject(gathered.evidence)
    mask = load_active_mask(db, photo["id"]) if plan.single and gathered.mask_usable else None
    try:
        bounds = mask_bbox_fractions(np.asarray(mask) > 127) if mask is not None else None
        framing, crop_note = rules.propose_crop(
            plan, gathered.evidence.regions, edit.native_dims, bounds,
        )
        fitted = auto_tone.fit_loaded_image(
            _fit_copy(img), {}, native_size=edit.native_dims, mask=mask,
            box=rules.box_of(plan.primary) if plan.single and plan.primary else None,
            style="balanced", camera_metadata=photo,
        )
    finally:
        if mask is not None:
            mask.close()
    adjustments = {key: value for key, value in fitted["adjustments"].items() if value}
    amount = rules.noise_reduction_for(camera_metadata(photo)["iso"])
    if amount:
        adjustments.update(noise_reduction=amount, denoise_mode="camera")
    recipe = normalize_recipe({"adjustments": adjustments}) if adjustments else None
    notes = [note for note in (plan.note, crop_note) if note]
    fallback = _FALLBACK_NOTES.get(edit_source_origin(edit, img))
    if fallback:
        notes.append(fallback)
    return recipe, framing, notes


@dataclass(frozen=True)
class PublicationPlan:
    balanced: JsonDict
    subject: JsonDict | None
    use_mask: bool
    linear: bool = False
    subject_ranges: list[JsonDict] | None = None


def publication_plan(
    db: Database, photo: Row, folder: Row, media_dir: str, *, detected_box: rules.Box | None = None,
    size: int = PREVIEW_LONG_EDGE,
) -> PublicationPlan | None:
    """Fit alternatives for publication without changing saved suggestions.

    Reuse a current tone fit. Recheck framing even for an open suggestion
    because automatic publication needs more clearance than interactive review.
    """
    import numpy as np
    from edit_recipe import normalize_recipe
    from quality import mask_bbox_fractions

    pid = photo["id"]
    row = db.edit_suggestions.get(pid)
    if db.edit_suggestions.photos_with_recipe_row([pid]) or (row and row["status"] in ("accepted", "dismissed")):
        return None
    gathered = _gather(db, pid)
    if gathered is None:
        gathered = _Gathered(rules.Evidence(), False)
    if detected_box and not gathered.evidence.regions:
        # A local pass on an unprocessed frame supplies geometry, never an ID.
        region = {"id": -1, **{"box_" + k: v for k, v in detected_box.items()}}
        gathered = _Gathered(rules.Evidence(regions=(region,)), False)
    gathered = _Gathered(rules.suggestion_evidence(gathered.evidence), gathered.mask_usable)
    plan = rules.decide_subject(gathered.evidence, publication=True)
    current = row if row and row["fingerprint"] == fingerprints(db, [pid]).get(pid) else None
    if row and not current and row["fingerprint"] == fingerprints(db, [pid], publication=True).get(pid):
        current = row
    # A prior empty Balanced fit still permits a subject or local edit.
    fit = json.loads(current["adjustments"]) if current else None
    one_species = len(db.photo_species.get_species_for_photos([pid]).get(pid, [])) <= 1
    single = plan.single and one_species
    subject = None
    subject_ranges = None
    linear = False
    bounds = None
    mask = load_active_mask(db, pid) if single and gathered.mask_usable else None
    try:
        if mask is not None:
            bounds = mask_bbox_fractions(np.asarray(mask) > 127)
        if single or not current:
            import auto_tone

            edit = EditSource(db, pid, photo, folder, media_dir, {}, {}, size, True, analysis=True)
            img = edit.load_source()
            if img is None:
                raise OSError("Could not decode the photo for Auto Tone")
            with closing(img):
                linear = getattr(img, "encoding", None) == "linear"
                if not current:
                    fit, _, _ = _proposal(db, photo, gathered, edit, img)
                if single:
                    fitted_subject = auto_tone.fit_loaded_image(
                        img, {}, native_size=edit.native_dims, mask=mask, box=plan.box,
                        style="subject", camera_metadata=photo,
                    )
                    subject = fitted_subject["adjustments"]
                    subject_ranges = fitted_subject.get("subject_ranges")
    finally:
        if mask is not None:
            mask.close()
    from render_source import recipe_source_dimensions

    dims = recipe_source_dimensions(photo, photo["exif_data"])
    framing = None
    if all(dims) and one_species:
        framing, _ = rules.propose_crop(plan, gathered.evidence.regions, dims, bounds, publication=True)
    adjustments = dict((fit or {}).get("adjustments", {}))
    if single and not adjustments.get("noise_reduction"):
        adjustments["sharpen"] = 18
    recipe: JsonDict = {"adjustments": adjustments}
    if framing:
        recipe["crop"] = framing["crop"]
    balanced = normalize_recipe(recipe)
    return PublicationPlan(balanced, subject, bounds is not None, linear, subject_ranges) if balanced else None


def _still_needed(db: Database, photo_id: int, fingerprint: str | None, media_dir: str) -> bool:
    """Whether the photo should get a new suggestion: visible, not rejected,
    unedited, undecided, and without a current one."""
    workspace_id = db.catalog_key
    photo = db.edit_suggestions.photo_states([photo_id], workspace_id).get(photo_id)
    if fingerprint is None or photo is None or photo["flag"] == "rejected":
        return False
    if db.edit_suggestions.photos_with_recipe_row([photo_id]):
        return False
    row = db.edit_suggestions.get(photo_id)
    if row is None:
        return True
    if row["status"] in ("accepted", "dismissed"):
        return False
    if row["fingerprint"] != fingerprint:
        return True
    return row["status"] == "open" and not os.path.isfile(image_path(media_dir, photo_id, row["revision"]))


def _stage_image(rendered: Image.Image | FloatImage, path: str) -> str:
    """Write the image beside ``path`` under a staging name and return it."""
    os.makedirs(os.path.dirname(path), exist_ok=True)
    staged = f"{path}.{uuid.uuid4().hex}.tmp"
    saved = False
    try:
        rendered.save(staged, format="JPEG", quality=_JPEG_QUALITY)
        saved = True
    finally:
        if not saved:
            with suppress(OSError):
                os.remove(staged)
    return staged


def _publish(
    db: Database, photo_id: int, fingerprint: str, media_dir: str,
    proposal: tuple[JsonDict | None, dict[str, Any] | None, list[str]], revision: str,
) -> bool:
    """Store the proposal if the photo still needs it; True when stored."""
    recipe, framing, notes = proposal
    with db.transaction(immediate=True):
        if fingerprints(db, [photo_id]).get(photo_id) != fingerprint:
            return False
        if not _still_needed(db, photo_id, fingerprint, media_dir):
            return False
        return db.edit_suggestions.publish(
            photo_id,
            status="open" if recipe or framing else "none",
            revision=revision, fingerprint=fingerprint,
            adjustments=json.dumps(recipe or {}),
            crop=json.dumps(framing["crop"]) if framing else None,
            crop_aspect=framing["aspect"] if framing else None,
            notes=json.dumps(notes),
        )


def _store(
    db: Database, photo_id: int, fingerprint: str, media_dir: str,
    proposal: tuple[JsonDict | None, dict[str, Any] | None, list[str]], revision: str,
    staged: str | None,
) -> bool:
    """Give the staged image its served name and store the row; True when stored.

    Both happen under ``_IMAGES_LOCK``, so a cleanup never sees the image
    without the row that keeps it.
    """
    path = image_path(media_dir, photo_id, revision)
    try:
        with _IMAGES_LOCK:
            if staged:
                replace_file(staged, path)
            stored = _publish(db, photo_id, fingerprint, media_dir, proposal, revision)
            if not stored:
                with suppress(OSError):
                    os.remove(path)
            return stored
    finally:
        if staged:
            with suppress(OSError):
                os.remove(staged)


def _read_inputs(db: Database, photo_id: int, media_dir: str) -> tuple[Row, str, _Gathered, Row] | None:
    """``(photo, fingerprint, evidence, folder)`` read while the catalog held
    still, or None when the photo needs no suggestion.

    The fingerprint is taken before and after the other reads. A write that
    commits between them (a metadata refresh changing the ISO) would
    otherwise pair an old row with the new fingerprint, and the proposal
    would be stored as current for values it never read.
    """
    for _attempt in range(3):
        fingerprint = fingerprints(db, [photo_id]).get(photo_id)
        photo = db.photos.get(photo_id, verify_workspace=True)
        if photo is None or fingerprint is None or not _still_needed(db, photo_id, fingerprint, media_dir):
            return None
        gathered = _gather(db, photo_id)
        folder = db.folders.get(photo["folder_id"])
        if gathered is None or folder is None:
            return None
        if fingerprints(db, [photo_id]).get(photo_id) == fingerprint:
            return photo, fingerprint, gathered, folder
    # The catalog kept changing under the reads; a later run prepares it.
    return None


def prepare_photo(db: Database, photo_id: int, media_dir: str) -> str:
    """Compute and store one photo's suggestion.

    Returns ``ready``, ``none`` (nothing to suggest) or ``skipped`` (the
    photo does not need one). Raises ``OSError`` when the photo cannot be
    read; any other failure of the decode, fit or render propagates.
    """
    inputs = _read_inputs(db, photo_id, media_dir)
    if inputs is None:
        return "skipped"
    photo, fingerprint, gathered, folder = inputs
    edit = EditSource(db, photo_id, photo, folder, media_dir, {}, {}, PREVIEW_LONG_EDGE, True, analysis=True)
    img = edit.load()
    if img is None:
        raise OSError("Could not read the photo")
    revision = uuid.uuid4().hex[:16]
    staged = None
    try:
        evidence = rules.suggestion_evidence(gathered.evidence)
        proposal = _proposal(db, photo, _Gathered(evidence, gathered.mask_usable), edit, img)
        recipe, framing, _notes = proposal
        if recipe or framing:
            edit.recipe = edit.display_recipe = recipe or {}
            rendered = edit.render(img)
            try:
                staged = _stage_image(rendered, image_path(media_dir, photo_id, revision))
            finally:
                if rendered is not img:
                    rendered.close()
    finally:
        img.close()
    try:
        previous = db.edit_suggestions.get(photo_id)
    except sqlite3.Error:
        if staged:
            with suppress(OSError):
                os.remove(staged)
        raise
    if not _store(db, photo_id, fingerprint, media_dir, proposal, revision, staged):
        return "skipped"
    if previous and previous["revision"] != revision:
        with suppress(OSError):
            os.remove(image_path(media_dir, photo_id, previous["revision"]))
    return "ready" if recipe or framing else "none"


def remove_unused_images(db: Database, media_dir: str) -> None:
    """Delete the images of proposals that were replaced or accepted, and
    the staging files a process that died left behind."""
    directory = os.path.join(media_dir, IMAGE_DIR)
    with _IMAGES_LOCK, suppress(OSError):
        keep = {os.path.basename(image_path(media_dir, *key)) for key in db.edit_suggestions.open_revisions()}
        oldest_staging = time.time() - _STAGING_MAX_AGE_S
        for name in os.listdir(directory):
            path = os.path.join(directory, name)
            with suppress(OSError):
                if name.endswith(".jpg"):
                    unused = name not in keep
                else:
                    unused = name.endswith(".tmp") and os.path.getmtime(path) < oldest_staging
                if unused:
                    os.remove(path)


def suggestions_per_species(db: Database) -> int:
    """Top photos per species that get a suggestion; 0 means suggested edits are off."""
    return int(config_value(db.effective_config(), "edit_suggestions_per_species"))


def top_candidates(db: Database, collection_id: int | None, per_species: int) -> tuple[list[int], list[int]]:
    """``(top, shown)`` for a collection, or the library when it is None.

    ``top`` are the first ``per_species`` photos of each species row of
    Highlights whose subject is that species, in row order. ``shown`` is
    every photo Highlights shows there, so picks and highlights among them
    can be found.
    """
    from highlights_payload import HighlightsQuery, ranked_highlights

    ranked = ranked_highlights(
        db, HighlightsQuery(scope="workspace", collection_id=collection_id), include_score_parts=False,
    )
    top: list[int] = []
    shown: list[int] = []
    for bucket in ranked["buckets"]:
        subjects = [
            photo["id"] for photo in bucket["photos"]
            if photo.get("species_presence", "subject") == "subject"
        ]
        top.extend(subjects[:per_species])
        shown.extend(photo["id"] for photo in bucket["photos"])
    shown.extend(photo["id"] for photo in ranked["unidentified"]["photos"])
    return list(dict.fromkeys(top)), list(dict.fromkeys(shown))


def process_targets(
    db: Database, collection_id: int | None, media_dir: str | None, exclude: Iterable[int] = (),
) -> list[int]:
    """The photos a Process run prepares a suggestion for, top photos first.

    They are the top photos of each species (``edit_suggestions_per_species``
    of them) and the picks and highlights of the collection that have no
    current suggestion, no edit and no decision, leaving out ``exclude``
    (the run's excluded photos). Empty when the setting is 0.
    """
    per_species = suggestions_per_species(db)
    if per_species <= 0:
        return []
    excluded = set(exclude)
    top, shown = top_candidates(db, collection_id, per_species)
    missing = set(states(db, shown, media_dir, top)["missing"]) - excluded
    leading = set(top)
    return [photo_id for photo_id in top if photo_id in missing] + [
        photo_id for photo_id in shown if photo_id in missing and photo_id not in leading
    ]


class SuggestionJobs:
    """The workspace's one ``edit-suggestions`` job and the photos queued for it.

    ``start`` queues photos and starts the job unless it is running, in
    which case the running job takes them when it finishes its current
    batch. A job that has taken its last batch is still active until it
    returns; ``start`` waits for it to end and starts a fresh job rather
    than join one that will never take the photos.
    """

    def __init__(self, get_runner: Callable[[], JobRunner], db_path: str, config: Mapping[str, Any]) -> None:
        self._get_runner = get_runner
        self._db_path = db_path
        # ``app.config``: ``THUMB_CACHE_DIR`` is read when a job starts.
        self._config = config
        self._lock = threading.Lock()
        # Insertion-ordered sets of photo ids, one per workspace.
        self._queued: dict[int, dict[int, None]] = {}
        # Per workspace, the job that took its last batch and takes no more.
        self._closed: dict[int, str] = {}

    def start(
        self, workspace_id: int, photo_ids: Iterable[int], *, lineage: JobLineage | None = None,
    ) -> tuple[str, bool]:
        """Queue ``photo_ids`` and return ``(job_id, joined)``."""
        photo_ids = list(photo_ids)
        with self._lock:
            self._queued.setdefault(workspace_id, {}).update(dict.fromkeys(photo_ids))
        while True:
            job_id, joined, _ = self._get_runner().start_singleton(
                JOB_TYPE, lambda job: self._work(job, workspace_id), singleton_key=workspace_id,
                workspace_id=workspace_id, config={"photo_count": len(photo_ids)},
                lineage=lineage,
            )
            with self._lock:
                if not joined or self._closed.get(workspace_id) != job_id:
                    return job_id, joined
            # The joined job is only returning; it ends in a moment.
            time.sleep(0.01)

    def start_for_new_choice(self, db: Database, photo_ids: Iterable[int], reason: str) -> None:
        """Prepare suggestions for photos the user just picked or highlighted.

        Call it after the write committed. It is a system job, so a run with
        nothing to do leaves no history row. Does nothing when suggested
        edits are off, and a job that cannot start is logged, never raised
        into the request that made the choice.
        """
        photo_ids = list(photo_ids)
        if not photo_ids or suggestions_per_species(db) <= 0:
            return
        try:
            self.start(db.catalog_key, photo_ids, lineage=JobLineage.system(reason))
        except RuntimeError:
            log.warning("Could not start suggested edits for %s", photo_ids, exc_info=True)

    def _open_db(self, workspace_id: int) -> Database:
        from db import Database

        db = Database(self._db_path)
        db.verify_catalog_key(workspace_id)
        return db

    def _take(self, workspace_id: int) -> list[int]:
        with self._lock:
            return list(self._queued.pop(workspace_id, {}))

    def _take_last(self, workspace_id: int, job_id: str, *, discard: bool = False) -> list[int]:
        """The queued photos, or none with ``job_id`` marked as taking no
        more, in one step so no ``start`` can join it in between. With
        ``discard`` the queue is dropped and the job always closes."""
        runner = self._get_runner()
        while True:
            with self._lock:
                batch = list(self._queued.pop(workspace_id, {}))
                if batch and not discard:
                    return batch
                # Once closed, requests wait for this job to finish. Never
                # close a paused queue or park while holding its lock.
                if discard or runner.begin_uncancellable(job_id, wait_for_pause=False):
                    self._closed[workspace_id] = job_id
                    return []
            discard = runner.is_cancelled(job_id)

    def _work(self, job: JobDict, workspace_id: int) -> JsonDict:
        runner = self._get_runner()
        media_dir = media_root(self._config["THUMB_CACHE_DIR"])
        counts = {"ready": 0, "none": 0, "skipped": 0, "failed": 0}
        errors: list[JsonDict] = []
        done = total = 0
        started = time.time()
        with closing(self._open_db(workspace_id)) as db:
            while True:
                batch = self._take(workspace_id)
                if not batch:
                    # Clean up before the last look at the queue, so photos
                    # queued meanwhile are still prepared by this job.
                    remove_unused_images(db, media_dir)
                    batch = self._take_last(workspace_id, job["id"])
                    if not batch:
                        break
                total += len(batch)
                for photo_id in batch:
                    if runner.is_cancelled(job["id"]):
                        break
                    outcome = prepare_recorded(db, photo_id, media_dir, errors)
                    counts[outcome] += 1
                    done += 1
                    runner.push_event(job["id"], "progress", {
                        "current": done, "total": total, "phase": "Suggesting edits",
                        "photo_id": photo_id, "outcome": outcome,
                        "rate": round(done / max(time.time() - started, 0.01), 1),
                    })
                if runner.is_cancelled(job["id"]):
                    # Cancel covers what was queued behind this batch too, so
                    # a later start does not resume photos the user stopped.
                    self._take_last(workspace_id, job["id"], discard=True)
                    remove_unused_images(db, media_dir)
                    break
        return {
            **counts, "total": total, "ok": counts["failed"] == 0,
            "noop": not (counts["ready"] or counts["none"] or counts["failed"]),
            "errors": errors[:_MAX_ERROR_DETAILS], "errors_total": counts["failed"],
        }


def prepare_recorded(db: Database, photo_id: int, media_dir: str, errors: list[JsonDict]) -> str:
    """``prepare_photo``'s outcome, or ``failed`` with the error recorded."""
    try:
        return prepare_photo(db, photo_id, media_dir)
    except (OSError, ValueError, ArithmeticError, MemoryError, RuntimeError, sqlite3.Error) as error:
        # One photo's file, fit, render or catalog write failed: the job
        # records it and goes on to the next photo, and ends failed with the
        # count. Anything else is a bug and fails the job itself.
        log.exception("Could not prepare a suggested edit for photo %s", photo_id)
        errors.append({"photo_id": photo_id, "error": str(error) or type(error).__name__})
        return "failed"


def _open_row(db: Database, photo_id: int, revision: str) -> dict[str, Any]:
    """The photo's open proposal ``revision``, checked against the catalog."""
    workspace_id = db.catalog_key
    photo = db.edit_suggestions.photo_states([photo_id], workspace_id).get(photo_id)
    if photo is None:
        raise SuggestionConflict("This photo is no longer in this library.")
    if photo["flag"] == "rejected":
        raise SuggestionConflict("This photo is now rejected.")
    if db.edit_suggestions.photos_with_recipe_row([photo_id]):
        raise SuggestionConflict("This photo now has an edit.")
    row = db.edit_suggestions.get(photo_id)
    if row is None or row["status"] != "open" or row["revision"] != revision:
        raise SuggestionConflict("This suggestion was updated.")
    if row["fingerprint"] != fingerprints(db, [photo_id]).get(photo_id):
        raise SuggestionConflict("This photo changed since the suggestion was made.")
    return row


def accept(db: Database, photo_id: int, revision: str, *, include_crop: bool) -> JsonDict:
    """Save the open proposal as the photo's edit, as one Undo step.

    The recipe is rebuilt from the stored row. Raises ``SuggestionConflict``
    when the proposal is no longer the one shown, the photo has any stored
    edit or its inputs changed. The caller invalidates the render caches
    once this has committed.
    """
    from edit_recipe import recipe_to_json

    with db.transaction(immediate=True):
        row = _open_row(db, photo_id, revision)
        recipe = json.loads(row["adjustments"]) or {}
        if include_crop and row["crop"]:
            recipe["crop"] = json.loads(row["crop"])
        if not recipe:
            raise SuggestionConflict("This suggestion changes nothing without its crop.")
        saved = db.set_photo_edit_recipe(photo_id, recipe, verify_workspace=True)
        value = recipe_to_json(saved) or ""
        queue_edit_recipe_sync(db, photo_id, value)
        db.record_edit(
            "edit_recipe", "Accepted suggested edit", value,
            [{"photo_id": photo_id, "old_value": "", "new_value": value}],
            source="suggested edit",
        )
        db.edit_suggestions.decide(photo_id, revision, "accepted", utc_iso_now())
    return {"ok": True, "recipe": saved}


def discard(db: Database, photo_id: int, revision: str) -> JsonDict:
    """Dismiss the open proposal; returns what ``restore`` needs to undo it."""
    decided_at = utc_iso_now()
    with db.transaction(immediate=True):
        _open_row(db, photo_id, revision)
        db.edit_suggestions.decide(photo_id, revision, "dismissed", decided_at)
    return {"ok": True, "revision": revision, "decided_at": decided_at}


def restore(db: Database, photo_id: int, revision: str, decided_at: str, media_dir: str) -> JsonDict:
    """Undo one dismissal. A proposal that went stale meanwhile is forgotten
    so it is prepared again; ``restored`` says which happened."""
    with db.transaction(immediate=True):
        if db.edit_suggestions.photo_states([photo_id], db.catalog_key).get(photo_id) is None:
            raise SuggestionConflict("This photo is no longer in this library.")
        if not db.edit_suggestions.reopen(photo_id, revision, decided_at):
            raise SuggestionConflict("This suggestion was already changed.")
        row = db.edit_suggestions.get(photo_id) or {}
        current = (
            row.get("fingerprint") == fingerprints(db, [photo_id]).get(photo_id)
            and os.path.isfile(image_path(media_dir, photo_id, revision))
            and not db.edit_suggestions.photos_with_recipe_row([photo_id])
        )
        if not current:
            db.edit_suggestions.remove_pending(photo_id)
    return {"ok": True, "restored": current}
