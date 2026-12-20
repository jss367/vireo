"""Check person, vehicle and faint animal regions on photos without a subject.

MegaDetector calls some animals "person" or "vehicle", and a photo whose
only confident region carries one of those labels is otherwise skipped by
classification, masks and quality analysis: the bird is in the frame and
nothing downstream sees it. Before a classify pass picks its targets,
``examine_candidates`` classifies the strongest such region of each of those
photos. A region ``background_match.is_recognized_animal`` accepts is kept:
its detection row becomes an ``animal`` region (``db.candidate_subjects``),
so the classify pass, mask extraction, subject analysis and grouping treat
it like any other. A region it rejects is recorded, so the next run does not
read the photo again; a person or a car stays out of species classification.

The check runs once per (region, classifier model, label set). It needs
cosine scores and something to compare the best species with for
person/vehicle regions. Under a species list that is the best background
prompt. Tree of Life mode has no background prompts, so there the best label
must be a land vertebrate and is compared with the best label of any other
kind (``background_match.is_recognized_in_tree_of_life``). For a faint
animal box, Process instead checks the top iNat21 probability and class.

The detect phase hands classify an in-memory copy of its boxes that still
carries the detector's category; ``mark_kept_regions`` and ``kept_regions``
let each classify path bring that copy in line with the catalog.

A photo whose person/vehicle regions nothing kept has no subject.
``person_vehicle_only`` counts those photos for a finished run and
``PersonVehicleOnly.describe`` is the sentence the run reports, which says
whether a classifier looked at them or none could.
"""

from __future__ import annotations

import math
from collections.abc import Callable, Iterable, Sequence
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

import background_match
from classify_job.classify_pass import (
    ClassifierModel,
    _classify_batch_images,
    _match_stats,
    measure_seconds,
)
from classify_job.common import log
from faint_regions import recognizes_faint_animal
from resource_ledger import ResourceWaitCancelled

if TYPE_CHECKING:
    from classify_job.candidate_checker import StandInReport
    from classify_job.classify_types import (
        DetectionDict,
        DetectionMap,
        PhotoRecord,
        Prediction,
    )
    from db import Database
    from PIL import Image
    from services.service_types import JsonDict

    # Loads the crop of one detection of one photo; None when it cannot be read.
    PrepareCrop = Callable[[PhotoRecord, DetectionDict], "Image.Image | None"]


@dataclass
class CandidateOutcome:
    """What one ``examine_candidates`` pass did."""

    examined: int = 0
    """Regions the classifier answered about, kept or not."""
    kept_photo_ids: set[int] = field(default_factory=set)
    """Photos whose region was kept as an animal subject by this pass."""
    unread: int = 0
    """Regions whose crop could not be loaded or scored; they are asked
    about again on the next run."""

    def faint_summary(self) -> str:
        kept = len(self.kept_photo_ids)
        summary = f"{kept:,} faint region{'s' if kept != 1 else ''} kept as subjects, {self.examined - kept:,} not recognized"
        return summary + (f", {self.unread:,} unread" if self.unread else "")


@dataclass(frozen=True)
class PersonVehicleOnly:
    """Photos of a run left without a subject: the detector found only people or vehicles."""

    not_checked: int = 0
    """Photos none of whose person/vehicle regions a classifier examined."""
    not_recognized: int = 0
    """Photos where a classifier examined such a region and recognized no animal."""

    @property
    def total(self) -> int:
        return self.not_checked + self.not_recognized

    def counts(self) -> dict[str, int]:
        """The JSON form a job result carries."""
        return {"not_checked": self.not_checked, "not_recognized": self.not_recognized}

    def describe(
        self, *, ran_check: bool, unable: Sequence[str] = (),
        stand_in: StandInReport | None = None,
    ) -> str | None:
        """What a finished run tells the user about these photos; None when there are none.

        ``ran_check`` says whether a classifier that can examine a region ran;
        ``unable`` names the run's classifiers that cannot (timm models).
        ``stand_in`` is what the run did when none of its classifiers could
        (``classify_job.candidate_checker``): the model it borrowed, or why
        it borrowed none.
        """
        if not self.total:
            return None
        one = self.total == 1
        parts = [
            f"{'1 photo has' if one else f'{self.total:,} photos have'} no subject "
            f"because the detector found only a person or vehicle in {'it' if one else 'them'}."
        ]
        if self.not_recognized:
            where = ("it" if one else "any of them") if not self.not_checked else (
                f"{self.not_recognized:,} of them"
            )
            parts.append(f"The classifier recognized no animal in {where}.")
        if stand_in is not None and stand_in.model and stand_in.examined and unable:
            parts.append(
                f"{stand_in.model} ran that check in this run because "
                f"{_names(unable)} cannot."
            )
        if self.not_checked:
            who = ("It was" if one else "They were") if not self.not_recognized else (
                f"{self.not_checked:,} of them {'was' if self.not_checked == 1 else 'were'}"
            )
            remedy = None
            if ran_check:
                why = "because the region could not be read or the run stopped first"
            elif unable and stand_in is not None and stand_in.problem:
                why = f"because {_names(unable)} cannot run that check and {stand_in.problem}"
                remedy = stand_in.remedy
            elif unable:
                why = f"because {_names(unable)} cannot run that check"
            else:
                why = "because no classifier that can run that check ran"
            parts.append(f"{who} not checked for an animal, {why}.")
            if remedy:
                parts.append(remedy)
        parts.append(
            'To see these photos, filter Browse by "Only a person or vehicle region". '
            'Where the detector was wrong, open the photo and choose "This is an animal" '
            "in its Subjects panel."
        )
        return " ".join(parts)


def _names(names: Sequence[str]) -> str:
    if len(names) <= 2:
        return " and ".join(names)
    return ", ".join(names[:-1]) + " and " + names[-1]


def person_vehicle_only(db: Database, photo_ids: Iterable[int], min_conf: float) -> PersonVehicleOnly:
    """Count the photos of ``photo_ids`` whose only retained regions are people or vehicles."""
    checked = db.candidate_subjects.person_vehicle_only(photo_ids, min_conf)
    recognized = sum(1 for was_checked in checked.values() if was_checked)
    return PersonVehicleOnly(not_checked=len(checked) - recognized, not_recognized=recognized)


def with_person_vehicle_only(
    result: JsonDict, db: Database, photo_ids: Iterable[int], min_conf: float, *,
    model_name: str | None, model_type: str | None, ran: bool,
    stand_in: StandInReport | None = None,
) -> JsonDict:
    """Add a classify job's person/vehicle-only counts and sentence to its result.

    ``ran`` says whether the classifier ran at all; a cached-only run loads
    none, so nothing could have examined a region. ``stand_in`` is the
    report of the model a timm run borrowed for the check, when it needed
    one; its counts go on the result as ``candidate_check``.
    """
    found = person_vehicle_only(db, photo_ids, min_conf)
    result["person_vehicle_only"] = found.counts()
    is_timm = model_type == "timm"
    if stand_in is not None:
        result["candidate_check"] = stand_in.result()
    stood_in = stand_in is not None and stand_in.model is not None and not stand_in.problem
    sentence = found.describe(
        ran_check=ran and (not is_timm or stood_in),
        unable=[model_name] if ran and is_timm and model_name else (),
        stand_in=stand_in,
    )
    if sentence is not None:
        result["person_vehicle_only_notice"] = sentence
    return result


def _region(row: PhotoRecord) -> DetectionDict:
    """A stored region as the classify job's detection dict."""
    return {
        "id": row["id"],
        "box_x": row["box_x"],
        "box_y": row["box_y"],
        "box_w": row["box_w"],
        "box_h": row["box_h"],
        "confidence": row["detector_confidence"],
        "kept_subject": row["kept_subject"],
        "category": row["category"],
        "detector_model": row["detector_model"],
    }


# Any: a ``Classifier``, its ``TreeOfLifeCheck`` view, or whatever classifier
# the model record carries (``ClassifierModel.clf`` is untyped).
def _check_classifier(model: ClassifierModel) -> Any:
    """The classifier the check reads a crop with.

    A Tree of Life classifier asked the usual way returns its labels ranked;
    the check reads the best label and its best rival of another kind, which
    ``TreeOfLifeCheck`` finds directly and returns alone.
    """
    clf = model.clf
    if getattr(clf, "in_tree_of_life_mode", False) is True:
        return clf.tree_of_life_check()
    return clf


def _verdict(preds: Sequence[Prediction], model_type: str) -> tuple[dict[str, Any] | None, bool]:
    """``(evidence, kept)`` for one region's predictions.

    ``evidence`` is None when the classifier gave nothing to judge by: no
    raw scores, or no score to compare the best species with. Such a region
    is not recorded, so the next run asks about it again.
    """
    stats = _match_stats(preds, model_type) if preds else None
    if stats is None:
        return None, False
    top = preds[0]
    if "land_vertebrate" in top:
        # A Tree of Life answer: the best label of another kind stands where
        # the best background prompt stands for a species list, and is
        # recorded in its place.
        stats["background_score"] = top.get("other_score")
        stats["background_prompt"] = top.get("other_label")
    # Infinity can clear both thresholds. SQLite also turns NaN into
    # NULL, losing the distinction between a failed check and a refusal.
    rival = stats["background_score"]
    if rival is None or not math.isfinite(rival) or not math.isfinite(stats["max_match_score"]):
        return None, False
    if "land_vertebrate" in top:
        kept = background_match.is_recognized_in_tree_of_life(
            top["land_vertebrate"], stats["max_match_score"],
            stats["background_score"], stats["score_kind"],
        )
    else:
        kept = background_match.is_recognized_animal(
            stats["max_match_score"], stats["background_score"], stats["score_kind"],
        )
    return stats, kept


def _candidate_evidence(predictions: Sequence[Prediction], model_type: str, faint: bool) -> tuple[JsonDict, bool] | None:
    """``(evidence, kept)`` for one region, or None when there is nothing to judge by."""
    if faint:
        stats = _match_stats(predictions, model_type) if predictions else None
        if stats is None:
            return None
        top = predictions[0]
        score = float(top["score"])
        animal_class = (top.get("taxonomy") or {}).get("class")
        stats.update(faint_score=score, faint_class=animal_class)
        return stats, recognizes_faint_animal(animal_class, score)
    stats, kept = _verdict(predictions, model_type)
    if stats is None:
        return None
    return stats, kept


def _score_kept_region(
    db: Database, photo_id: int, detection_id: int, min_conf: float,
    should_stop: Callable[[], object] | None,
) -> None:
    """Measure the new animal box that detection-time analysis could not see."""
    from subjects import analyze_photo

    def checkpoint() -> None:
        if should_stop is not None and should_stop():
            raise ResourceWaitCancelled("Cancelled during subject analysis")

    checkpoint()
    try:
        # analyze_photo resolves the original from the catalog and rechecks
        # the retained box under the photo lock before publishing its score.
        analyze_photo(db, photo_id, image_path=None, min_conf=min_conf,
                      detection_id=detection_id, checkpoint=checkpoint)
    except (OSError, ValueError) as exc:
        # A source can go offline or a reviewer can withdraw the region.
        # The next detection pass retries missing analyses.
        log.warning("Subject analysis unavailable for photo %s: %s", photo_id, exc)


def examine_candidates(
    db: Database,
    photos: Sequence[PhotoRecord],
    model: ClassifierModel,
    *,
    min_conf: float,
    prepare_crop: PrepareCrop,
    should_stop: Callable[[], object] | None = None,
    recheck: bool = False,
    timings: dict[str, float] | None = None,
    faint: bool = False,
) -> CandidateOutcome:
    """Classify each photo's pending candidate region and keep the recognized ones.

    ``photos`` is the scope to look in; only photos with a pending candidate
    (``db.candidate_subjects.pending``) are read. ``min_conf`` is the
    workspace's detector confidence floor. ``recheck`` asks again about
    regions already examined, for a run that re-infers on purpose.
    """
    outcome = CandidateOutcome()
    if (model.model_type == "timm") != faint or not photos:
        return outcome
    by_id = {photo["id"]: photo for photo in photos}
    examiner = (model.model_name, model.labels_fingerprint or "legacy")
    clf = model.clf if faint else _check_classifier(model)
    if faint:
        pending = db.candidate_subjects.faint_regions(
            by_id, min_conf, examiner=None if recheck else examiner,
        )
    else:
        pending = db.candidate_subjects.pending(by_id, min_conf, *examiner, recheck=recheck)
    for row in pending:
        if should_stop is not None and should_stop():
            break
        region = _region(row)
        img = prepare_crop(by_id[row["photo_id"]], region)
        if img is None:
            outcome.unread += 1
            continue
        photo = by_id[row["photo_id"]]
        try:
            with measure_seconds(timings, "inference"):
                if faint:
                    predictions = clf.classify(img, threshold=0, top_only=True)
                else:
                    results, _failed = _classify_batch_images(
                        [{"photo": photo, "img": img}], [img], clf, model.model_type,
                        propagate_cancel=True,
                    )
                    predictions = results[0][0] if results[0] else []
        except ResourceWaitCancelled:
            break
        except (OSError, RuntimeError, ValueError):
            log.warning("Could not check region %s", row["id"], exc_info=True)
            outcome.unread += 1
            continue
        finally:
            img.close()
        evidence = _candidate_evidence(predictions, model.model_type, faint)
        if evidence is None:
            # Inference failed or reported nothing to judge by; the region
            # is asked about again on the next run.
            outcome.unread += 1
            continue
        stats, kept = evidence
        # A faint region's eligibility is rechecked before recording, so its
        # block takes the writer lock at once; a plain block would begin at
        # the first write and let a reviewer's change land between the two.
        with measure_seconds(timings, "storage"), db.transaction(immediate=faint):
            if faint:
                # A reviewer can reject this box or add a subject while the
                # crop is being scored. Recheck eligibility under the lock.
                current = db.candidate_subjects.faint_regions([row["photo_id"]], min_conf)
                if not current or current[0]["id"] != row["id"]:
                    continue
            recorded = db.candidate_subjects.record(
                row["id"],
                {
                    **stats,
                    "detector_category": row["category"],
                    "classifier_model": model.model_name,
                    "labels_fingerprint": model.labels_fingerprint or "legacy",
                },
                promoted=kept,
            )
        if not recorded:
            # A concurrent re-detect retired the region during inference.
            continue
        outcome.examined += 1
        if kept:
            outcome.kept_photo_ids.add(row["photo_id"])
            # Read the original only after committing the promotion.
            try:
                _score_kept_region(db, row["photo_id"], row["id"], min_conf, should_stop)
            except ResourceWaitCancelled:
                break
    if outcome.examined or outcome.unread:
        log.info(
            "%s regions examined: %d, kept as subjects: %d, unreadable: %d",
            "Faint" if faint else "Person/vehicle",
            outcome.examined, len(outcome.kept_photo_ids), outcome.unread,
        )
    return outcome


def kept_regions(db: Database, photo_ids: Iterable[int]) -> DetectionMap:
    """Each photo's kept candidate regions as classifier-candidate detections."""
    return {
        photo_id: [_region(row) for row in rows]
        for photo_id, rows in db.candidate_subjects.kept_regions(photo_ids).items()
    }


def mark_kept_regions(db: Database, detections_by_photo: DetectionMap) -> None:
    """Bring a detect-phase copy in line with the regions the catalog keeps.

    The copy was built from detector output, which says "person" or
    "vehicle" for a region the catalog keeps as an animal and does not say
    that the region is kept.
    """
    kept = db.candidate_subjects.kept_regions(detections_by_photo)
    for photo_id, rows in kept.items():
        detections = detections_by_photo[photo_id]
        by_id = {d.get("id"): d for d in detections}
        for row in rows:
            detection = by_id.get(row["id"])
            if detection is None:
                # A cached detector run may already have filtered out this box.
                detections.append(_region(row))
            else:
                detection["category"] = "animal"
                detection["kept_subject"] = 1
