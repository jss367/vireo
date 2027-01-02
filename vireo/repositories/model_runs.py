"""Persistence for model runs: detector and classifier run records.

The tables here (``detector_runs``, ``classifier_runs``,
``classifier_match_scores``, ``labels_fingerprints``) are catalog-wide. A model's output is a pure function of (photo or detection,
model, label set). ``Database`` keeps the library-scoped config lookup:
the classify preflight methods take the library's detector floor
as ``min_conf``, resolved by the façade through
``Database.get_effective_config``. The Pipeline inspector's per-photo run
diagnostics (``get_unscored_current_prediction_runs``,
``get_match_scores_for_photo``, ``current_prediction_detector_confidences``,
``classifier_runs_for_photo``) read ``predictions`` alongside the run tables
here; ``current_prediction_detector_confidences`` and
``classifier_runs_for_photo`` came from ``web/pipeline.py``, each serving the
real-detection and full-image reads its two copies made.

The classify job's run lookups and cache-coverage reads came from
``classify_job`` with their SQL unchanged: a photo's detector-source identity
(``detector_source_identity``, the ``photos`` columns a detector run's input
fingerprint is derived from), stored detector runtimes, the classifier_runs
filter, coverage counts and covering identities behind
``_all_photos_cache_satisfied`` (the identities also name the cached label
set, so the label-source line and the coverage check count the same runs),
and the release of a reserved ``'incomplete'`` classifier run once its
predictions are stored.

Callers reach it as ``db.model_runs`` (a fresh repository per access, see
``Database.model_runs``). The detection writes receive
``detector_run_is_pinned`` from ``db.model_runs`` as their ``is_pinned``
callback.
"""

import sqlite3
from collections.abc import Collection, Iterable, Mapping, Sequence
from typing import Any

from repositories.animal_parts import part_parent_sql
from repositories.retained_regions import retained_region_sql
from retained_regions import clears_floor
from sql_chunks import chunked

# Chunk to stay under SQLITE_MAX_VARIABLE_NUMBER (default 999).
_UNCLASSIFIABLE_CHUNK = 500

# Only classifier_runs backed by at least one predictions row — or by a
# measured ``classifier_match_scores`` summary — count as cache-satisfying.
# See ``classify_job._all_photos_cache_satisfied``'s docstring: a
# classifier_run without matching predictions is ordinarily a torn write from
# a crashed local job. But a completed run that matched nothing legitimately
# publishes a zero-candidate artifact (see
# ``computation_cache._match_summary_row`` and the note there), and its
# output-of-record is the ``classifier_match_scores`` row rather than any
# predictions. Ignoring it would (a) fail cache-only classification on an
# install without model weights and (b) needlessly re-run inference on an
# install that has them, discarding exactly the "nothing in your list fits"
# verdict this feature exists to preserve (Codex P2 on 22cc0ac).
_CACHE_MATCH_SCORE_EXISTS_SQL = (
    "EXISTS (SELECT 1 FROM classifier_match_scores cms "
    "WHERE cms.detection_id = cr.detection_id "
    "AND cms.classifier_model = cr.classifier_model "
    "AND cms.labels_fingerprint = cr.labels_fingerprint)"
)
CACHE_PREDICTIONS_EXIST_SQL = (
    "(EXISTS (SELECT 1 FROM predictions pr "
    "WHERE pr.detection_id = cr.detection_id "
    "AND pr.classifier_model = cr.classifier_model "
    "AND pr.labels_fingerprint = cr.labels_fingerprint)"
    f" OR {_CACHE_MATCH_SCORE_EXISTS_SQL})"
)
# The classify preflight's form of the same rule, for ``_CacheHitQuery``.
# It mirrors the per-detection gate the classify loop applies
# (``_use_cached_result`` in ``pipeline_stages/classification.py``): cached
# predictions read at ``min_classifier_conf=0``, else a measured match-score
# summary for the same run key. A run that matched nothing is skipped at
# runtime, so the preflight's cached estimate must count it as well.
_CACHE_HIT_OUTPUT_SQL = (
    "(EXISTS (SELECT 1 FROM predictions p "
    "WHERE p.detection_id = cr.detection_id "
    "AND p.classifier_model = cr.classifier_model "
    "AND p.labels_fingerprint = cr.labels_fingerprint "
    "AND p.confidence >= 0)"
    f" OR {_CACHE_MATCH_SCORE_EXISTS_SQL})"
)
CACHE_CLASSIFIABLE_DETECTION_SQL = (
    "(d.detector_model = 'full-image' OR "
    "(d.detector_model != 'full-image' "
    "AND COALESCE(d.category, 'animal') = 'animal' "
    f"AND {retained_region_sql('d')}))"
)

# The classifier_runs filter ``classifier_cache_run_filter`` builds:
# ``(filter_sql, filter_args, runtime_clause, runtime_args)``.
CacheRunFilter = tuple[str, list[Any], str, list[Any]]


def _fresh_has_animal_above(
    fresh_detections_by_photo: Mapping[int, Sequence[Mapping[str, Any]]],
    photo_id: int, floor: float, *, contextual_weak: bool = False,
) -> bool:
    """Whether a photo's fresh detections hold an animal at ``floor`` or above."""
    dets = fresh_detections_by_photo.get(photo_id) or ()
    for d in dets:
        if d.get("category", "animal") != "animal":
            continue
        if (
            contextual_weak
            and d.get("detector_model") != "megadetector-v6"
        ):
            continue
        if clears_floor(d, floor):
            return True
    return False


def _fresh_has_confident_non_animal(
    fresh_detections_by_photo: Mapping[int, Sequence[Mapping[str, Any]]],
    photo_id: int, min_conf: float,
) -> bool:
    """Whether a photo's fresh detections hold a confident non-animal."""
    for detection in fresh_detections_by_photo.get(photo_id) or ():
        if detection.get("detector_model") == "full-image":
            continue
        if detection.get("category", "animal") == "animal":
            continue
        confidence = detection.get(
            "confidence", detection.get("detector_confidence", 0),
        )
        try:
            if float(confidence or 0) >= min_conf:
                return True
        except (TypeError, ValueError):
            continue
    return False


class ModelRunsRepository:
    def __init__(
        self,
        conn: sqlite3.Connection,
        *,
        auto_match_review_marker: str,
    ) -> None:
        self.conn = conn
        # ``prediction_review.individual`` value of reproducible auto-created
        # taxonomy-match reviews, which never pin a run.
        self.auto_match_review_marker = auto_match_review_marker

    def reviewed_examples(self, detector_floor: float) -> sqlite3.Cursor:
        from repositories.calibration import reviewed_examples

        return reviewed_examples(self.conn, detector_floor)

    def record_detector_run(
        self,
        photo_id: int,
        detector_model: str,
        box_count: int,
        runtime_fingerprint: str = "legacy",
        input_fingerprint: str | None = None,
    ) -> None:
        """Record that ``detector_model`` was run on ``photo_id`` and commit.

        The output depends only on the photo and model.
        """
        self.conn.execute(
            """INSERT INTO detector_runs
                 (photo_id, detector_model, runtime_fingerprint,
                  input_fingerprint, box_count)
               VALUES (?, ?, ?, ?, ?)
               ON CONFLICT(photo_id, detector_model)
               DO UPDATE SET runtime_fingerprint = excluded.runtime_fingerprint,
                             input_fingerprint = excluded.input_fingerprint,
                             box_count = excluded.box_count,
                             blank_frame = NULL,
                             run_at = datetime('now')""",
            (photo_id, detector_model, runtime_fingerprint,
             input_fingerprint, box_count),
        )

    # -- blank frames ---------------------------------------------------------

    def record_frame_check(self, photo_id: int, blank: bool) -> bool:
        """Store a blank-frame check on a photo's MegaDetector run (no commit).

        Only for a run that found nothing and carries no check; True when the
        check was stored. A run replaced since the caller measured the frame
        has its own answer, or boxes, and is left as it is.
        ``blank_frame.py`` describes the test.
        """
        cursor = self.conn.execute(
            "UPDATE detector_runs SET blank_frame = ? "
            "WHERE photo_id = ? AND detector_model = 'megadetector-v6' "
            "AND box_count = 0 AND blank_frame IS NULL",
            (int(blank), photo_id),
        )
        return cursor.rowcount > 0

    def blank_frame_ids(self, photo_ids: Iterable[int]) -> set[int]:
        """The photos in ``photo_ids`` whose MegaDetector run found a blank frame.

        Species classification skips these photos. A run whose source file or
        focus area changed since it was recorded describes another frame, so
        its photo is not listed until detection measures the current one.
        """
        blank: set[int] = set()
        for chunk in chunked(sorted(set(photo_ids))):
            found = {row["photo_id"] for row in self.conn.execute(
                f"""SELECT photo_id FROM detector_runs
                    WHERE detector_model = 'megadetector-v6' AND blank_frame = 1
                      AND photo_id IN ({','.join('?' * len(chunk))})""",
                chunk,
            )}
            if found:
                found -= self.stale_detector_input_ids(sorted(found))
            blank.update(found)
        return blank

    def skipped_blank_frame_ids(self, photo_ids: Iterable[int]) -> set[int]:
        """The blank frames in ``photo_ids`` that have nothing to classify.

        The detector records no region on a blank frame, so a region it has
        is one the reviewer drew, and classification runs on that region.
        """
        skipped = self.blank_frame_ids(photo_ids)
        for chunk in chunked(sorted(skipped)):
            skipped.difference_update(row["photo_id"] for row in self.conn.execute(
                f"""SELECT DISTINCT photo_id FROM detections
                    WHERE detector_model != 'full-image' AND subject_verdict IS NULL
                      AND photo_id IN ({','.join('?' * len(chunk))})""",
                chunk,
            ))
        return skipped

    def unchecked_empty_frame_ids(self, photo_ids: Iterable[int]) -> set[int]:
        """The photos in ``photo_ids`` with no detection and no blank-frame check.

        A MegaDetector run that found nothing and carries no check comes from
        a version that did not make one, or from an imported result. Only a
        run without boxes can be a blank frame, so only these are measured.
        """
        unchecked: set[int] = set()
        for chunk in chunked(sorted(set(photo_ids))):
            unchecked.update(row["photo_id"] for row in self.conn.execute(
                f"""SELECT photo_id FROM detector_runs
                    WHERE detector_model = 'megadetector-v6'
                      AND box_count = 0 AND blank_frame IS NULL
                      AND photo_id IN ({','.join('?' * len(chunk))})""",
                chunk,
            ))
        return unchecked

    def get_global_detection_stats(self) -> dict[str, int]:
        """Return catalog-wide detector cache counts for Settings.

        Changing the detection threshold preserves the cached model output.
        """
        r = self.conn.execute(
            """SELECT COUNT(DISTINCT photo_id) AS photo_count,
                      COUNT(DISTINCT detector_model) AS model_count
               FROM detector_runs"""
        ).fetchone()
        return {"photo_count": r["photo_count"] or 0,
                "model_count": r["model_count"] or 0}

    def detector_run_is_pinned(self, photo_id: int, detector_model: str) -> bool:
        """Return whether this detector output was manually reviewed.

        Review state belongs to predictions, but replacing a detector runtime
        can delete the detection and cascade through both predictions and
        reviews.  A real accepted/rejected decision therefore pins the whole
        (photo, detector_model) result.  Auto-created taxonomy-match reviews
        are reproducible cache state and deliberately do not pin it.
        """
        return photo_id in self.pinned_detector_photo_ids([photo_id], detector_model)

    def pinned_detector_photo_ids(self, photo_ids: Iterable[int], detector_model: str) -> set[int]:
        """The photos in ``photo_ids`` whose ``detector_model`` output is pinned.

        The batch form of ``detector_run_is_pinned``, for a reader that asks
        about many photos at once.
        """
        pinned: set[int] = set()
        for chunk in chunked(sorted(set(photo_ids))):
            pinned.update(row["photo_id"] for row in self.conn.execute(
                f"""SELECT DISTINCT d.photo_id
                    FROM detections d
                    JOIN predictions p ON p.detection_id = d.id
                    JOIN prediction_review pr ON pr.prediction_id = p.id
                    WHERE d.photo_id IN ({','.join('?' * len(chunk))})
                      AND d.detector_model = ?
                      AND pr.status IN ('accepted', 'rejected')
                      AND COALESCE(pr.individual, '') != ?""",
                [*chunk, detector_model, self.auto_match_review_marker],
            ))
        return pinned

    def repair_inputs(self, photo_ids: Iterable[int]) -> list[sqlite3.Row]:
        rows = []
        for chunk in chunked(sorted(set(photo_ids))):
            rows.extend(self.conn.execute(
                f"""SELECT p.id AS photo_id, f.path, p.filename, p.file_hash, p.wildlife_excluded,
                           c.detection_id AS choice, d.id, d.frame_id, d.runtime_fingerprint,
                           d.detector_model, d.box_x, d.box_y, d.box_w, d.box_h, d.subject_verdict,
                           d.detector_confidence, a.attempt, a.confirmed
                    FROM photos p JOIN folders f ON f.id=p.folder_id
                    LEFT JOIN photo_subject_choices c ON c.photo_id=p.id
                    LEFT JOIN detections d ON d.photo_id=p.id
                    LEFT JOIN analysis_moves a ON a.photo_id=p.id
                    WHERE p.id IN ({','.join('?' * len(chunk))}) ORDER BY p.id, d.id""", chunk,
            ))
        return rows

    def reviewed_predictions(self, photo_ids: Iterable[int]) -> list[sqlite3.Row]:
        """Accepted and rejected predictions on ``photo_ids`` across the catalog.

        Their whole review rows and ``photo_id``, for what a re-classify can
        delete: predictions on a box the user drew are kept, and an automatic
        taxonomy match is not a decision.
        """
        rows: list[sqlite3.Row] = []
        for chunk in chunked(sorted(set(photo_ids))):
            rows.extend(self.conn.execute(
                f"""SELECT pr.*, d.photo_id
                    FROM detections d
                    JOIN predictions p ON p.detection_id = d.id
                    JOIN prediction_review pr ON pr.prediction_id = p.id
                    WHERE d.photo_id IN ({','.join('?' * len(chunk))})
                      AND d.detector_model != 'reviewer-selected'
                      AND pr.status IN ('accepted', 'rejected')
                      AND COALESCE(pr.individual, '') != ?""",
                [*chunk, self.auto_match_review_marker],
            ))
        return rows

    def stale_detector_input_ids(self, photo_ids: Sequence[int]) -> set[int]:
        """Find portable MegaDetector runs whose source or focus changed, except reviewed runs.

        Pass one bounded batch of candidate photo IDs.
        Legacy runs do not carry a portable input to compare.
        """
        from cache_identity import catalog_detector_input, is_sha256

        placeholders = ",".join("?" for _ in photo_ids)
        rows = self.conn.execute(f"""SELECT dr.photo_id, dr.input_fingerprint, p.file_hash,
                vireo_focus_area(p.exif_data) AS focus_area
            FROM detector_runs dr JOIN photos p ON p.id=dr.photo_id
            WHERE dr.detector_model='megadetector-v6' AND length(dr.input_fingerprint)=64
              AND length(p.file_hash)=64 AND dr.photo_id IN ({placeholders})""", photo_ids)
        changed = set()
        for row in rows:
            if not (is_sha256(row["file_hash"]) and is_sha256(row["input_fingerprint"])):
                continue
            _, expected = catalog_detector_input(row["file_hash"], "megadetector-v6", row["focus_area"])
            if expected != row["input_fingerprint"]:
                changed.add(row["photo_id"])
        return changed - self.pinned_detector_photo_ids(changed, "megadetector-v6")

    def carry_corrected_inputs(self, photo_ids: Collection[int]) -> int:
        """Restamp detector runs made before a verified capture-time correction (no commit).

        Correcting the time rewrites the file, so its hash changes while its
        picture does not: ``capture_time_verification`` compares the image
        data before the catalog accepts the correction, and
        ``capture_time_history`` keeps both hashes. A run stamped on an
        earlier hash of the photo is moved to the current one, so detection
        does not run again. Returns the number of runs moved.
        """
        from cache_identity import corrected_detector_input
        from focus_point import focus_area_json

        moved = 0
        for ids in chunked(sorted(photo_ids)):
            placeholders = ",".join("?" * len(ids))
            corrections: dict[int, list[tuple[str, str]]] = {}
            for photo_id, before, after in self.conn.execute(
                f"""SELECT photo_id, before_hash, after_hash FROM capture_time_history
                    WHERE photo_id IN ({placeholders})""", ids,
            ):
                corrections.setdefault(photo_id, []).append((before, after))
            runs = self.conn.execute(
                f"""SELECT dr.photo_id, dr.detector_model, dr.input_fingerprint, p.file_hash, p.exif_data
                    FROM detector_runs dr JOIN photos p ON p.id = dr.photo_id
                    WHERE length(dr.input_fingerprint) = 64
                      AND dr.photo_id IN ({placeholders})""", ids,
            ).fetchall()
            for photo_id, model, stamp, file_hash, exif_data in runs:
                current = corrected_detector_input(
                    stamp, file_hash, corrections.get(photo_id, []), model, focus_area_json(exif_data),
                )
                if current is not None:
                    self.conn.execute(
                        "UPDATE detector_runs SET input_fingerprint=? WHERE photo_id=? AND detector_model=?",
                        (current, photo_id, model),
                    )
                    moved += 1
        return moved

    def carry_all_corrected_inputs(self) -> int:
        """``carry_corrected_inputs`` for every photo with a recorded correction (no commit)."""
        return self.carry_corrected_inputs({
            photo_id for photo_id, in self.conn.execute("SELECT DISTINCT photo_id FROM capture_time_history")
        })

    def get_detector_run_photo_ids(
        self, detector_model: str, runtime_fingerprint: str | None = None,
        *, photo_ids: Collection[int] | None = None,
    ) -> set[int]:
        """Return the set of photo_ids with a consistent cached detector run.

        ``photo_ids`` limits the answer to those photos. The staleness check
        below parses metadata and hashes a fingerprint for every run it is
        handed, so a caller that only asks about a burst must not pay for the
        whole catalog.

        Includes empty-scene photos (box_count=0) — which is the whole point:
        without this, we'd re-run the model forever on photos with no animals.

        Excludes torn states where ``detector_runs.box_count > 0`` but no matching
        row exists in ``detections``. That shape happens when a reclassify pass
        clears detections (via ``clear_detections``) and then the job fails
        before writing fresh rows (model init error, etc.). Leaving such
        photos in the skip set would strand them on full-image fallback
        until the user manually forces another reclassify.
        """
        params = [detector_model]
        runtime_clause = ""
        if runtime_fingerprint is not None:
            # A reviewed older runtime remains authoritative until an explicit
            # reclassify.  Include it in the hit set so callers avoid doing
            # inference whose result write_detection_batch would reject.
            runtime_clause = """
                 AND (
                      dr.runtime_fingerprint = ?
                      OR dr.runtime_fingerprint = 'legacy'
                      OR EXISTS (
                          SELECT 1
                          FROM detections pd
                          JOIN predictions pp ON pp.detection_id = pd.id
                          JOIN prediction_review pr ON pr.prediction_id = pp.id
                          WHERE pd.photo_id = dr.photo_id
                            AND pd.detector_model = dr.detector_model
                            AND pr.status IN ('accepted', 'rejected')
                            AND COALESCE(pr.individual, '') != ?
                      )
                 )"""
            params.extend([runtime_fingerprint, self.auto_match_review_marker])
        scopes = [[]] if photo_ids is None else chunked(sorted(set(photo_ids)))
        ids: set[int] = set()
        for scope in scopes:
            scope_clause = f" AND dr.photo_id IN ({','.join('?' * len(scope))})" if scope else ""
            rows = self.conn.execute(
                """SELECT dr.photo_id
                   FROM detector_runs dr
                   WHERE dr.detector_model = ?
                   """ + runtime_clause + scope_clause + """
                     AND (dr.box_count = 0
                          OR EXISTS (SELECT 1 FROM detections d
                                     WHERE d.photo_id = dr.photo_id
                                       AND d.detector_model = dr.detector_model))""",
                [*params, *scope],
            )
            ids.update(r["photo_id"] for r in rows)
        if detector_model == "megadetector-v6":
            for candidates in chunked(list(ids)):
                ids.difference_update(self.stale_detector_input_ids(candidates))
        return ids

    def detector_run_runtimes(self, detector_model: str, photo_ids: Collection[int]) -> dict[int, str | None]:
        """The runtime fingerprint of ``detector_model``'s run on each of ``photo_ids`` that has one.

        Current or not: less ``get_detector_run_photo_ids``, the keys are the
        photos detection runs on again.
        """
        runtimes: dict[int, str | None] = {}
        for chunk in chunked(sorted(set(photo_ids))):
            runtimes.update((row["photo_id"], row["runtime_fingerprint"]) for row in self.conn.execute(
                f"""SELECT photo_id, runtime_fingerprint FROM detector_runs
                    WHERE detector_model = ?
                      AND photo_id IN ({','.join('?' * len(chunk))})""",
                [detector_model, *chunk],
            ))
        return runtimes

    def record_classifier_run(
        self,
        detection_id: int,
        classifier_model: str,
        labels_fingerprint: str,
        prediction_count: int,
        labels_fingerprint_full: str | None = None,
        runtime_fingerprint: str = "legacy",
        input_fingerprint: str | None = None,
        input_recipe: str | None = None,
        input_source: str | None = None,
    ) -> None:
        """Upsert the classifier_runs row and commit with retry."""
        self.conn.execute(
            """INSERT INTO classifier_runs
                 (detection_id, classifier_model, labels_fingerprint,
                  labels_fingerprint_full, runtime_fingerprint,
                  input_fingerprint, prediction_count, input_recipe, input_source)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
               ON CONFLICT(detection_id, classifier_model, labels_fingerprint)
               DO UPDATE SET labels_fingerprint_full =
                                 excluded.labels_fingerprint_full,
                             runtime_fingerprint = excluded.runtime_fingerprint,
                             input_fingerprint = excluded.input_fingerprint,
                             prediction_count = excluded.prediction_count,
                             input_recipe = excluded.input_recipe,
                             input_source = excluded.input_source,
                             run_at = datetime('now')""",
            (detection_id, classifier_model, labels_fingerprint,
             labels_fingerprint_full, runtime_fingerprint,
             input_fingerprint, prediction_count, input_recipe, input_source),
        )

    def record_classifier_match_score(
        self,
        detection_id: int,
        classifier_model: str,
        labels_fingerprint: str,
        max_match_score: float,
        match_margin: float | None = None,
        top_species: str | None = None,
        label_count: int | None = None,
        score_kind: str | None = None,
        background_score: float | None = None,
        background_prompt: str | None = None,
    ) -> None:
        """Record how well the best label in a list actually matched; commit with retry.

        Written for every completed run, including runs that produced no
        prediction at all — unlike ``record_classifier_run``, whose zero-count
        rows are suppressed because that table gates re-classification. A run
        that matched nothing is the most informative case here, so suppressing
        it would defeat the purpose.

        ``max_match_score`` must be the best score over the entire label list,
        not merely over the predictions that cleared the confidence threshold.
        ``background_score`` is the same run's best score over the
        classifier's background prompts, on the same scale, with
        ``background_prompt`` naming the winner; None when the model has no
        background prompts, never a low score.
        """
        self.conn.execute(
            """INSERT INTO classifier_match_scores
                 (detection_id, classifier_model, labels_fingerprint,
                  max_match_score, match_margin, top_species, label_count,
                  score_kind, background_score, background_prompt)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
               ON CONFLICT(detection_id, classifier_model, labels_fingerprint)
               DO UPDATE SET max_match_score = excluded.max_match_score,
                             match_margin = excluded.match_margin,
                             top_species = excluded.top_species,
                             label_count = excluded.label_count,
                             score_kind = excluded.score_kind,
                             background_score = excluded.background_score,
                             background_prompt = excluded.background_prompt,
                             run_at = datetime('now')""",
            (detection_id, classifier_model, labels_fingerprint,
             max_match_score, match_margin, top_species, label_count,
             score_kind, background_score, background_prompt),
        )

    def has_classifier_match_score(
        self, detection_id: int, classifier_model: str, labels_fingerprint: str,
    ) -> bool:
        """True when ``classifier_match_scores`` records this exact run.

        A completed classifier run whose every label fell under the
        confidence floor writes a match-score row but no prediction rows —
        that outcome ("nothing in your list fits") is exactly what the
        feature exists to record, and the per-detection cache gate in
        ``classify_job._classify_photos`` uses this to honor it instead of
        re-running the model on a stored no-match.
        """
        return self.conn.execute(
            """SELECT 1 FROM classifier_match_scores
               WHERE detection_id = ?
                 AND classifier_model = ?
                 AND labels_fingerprint = ?
               LIMIT 1""",
            (detection_id, classifier_model, labels_fingerprint),
        ).fetchone() is not None

    def get_unscored_current_prediction_runs(self, photo_id: int) -> list[dict[str, Any]]:
        """Return ``(detection_id, classifier_model)`` pairs displayed without a score.

        A migrated catalog carries predictions from models that ran before
        ``classifier_match_scores`` existed: those predictions still surface in
        the panel because ``get_predictions`` pins to their (still latest)
        ``labels_fingerprint``, but the score table is empty for them. The
        blanket "no label in this list matches" verdict must not be applied
        over those rows — the legacy model was never judged.

        Returns one entry per current-fingerprint ``(detection, model)`` pair
        that has at least one prediction row on the photo but no row in
        ``classifier_match_scores`` under the same fingerprint (as dicts that also
        carry ``detector_model`` and ``labels_fingerprint``). Callers hand these
        to ``match_confidence.summarize_photo`` so the photo-level rollup can
        degrade to ``uncalibrated`` rather than declaring every displayed
        prediction unlisted.

        Not library-scoped — ``photo_id`` is assumed already verified by the
        caller, as the existing per-photo routes do before reaching here.
        """
        rows = self.conn.execute(
            f"""SELECT DISTINCT pr.detection_id AS detection_id,
                      pr.classifier_model AS classifier_model,
                      d.detector_model AS detector_model,
                      pr.labels_fingerprint AS labels_fingerprint
               FROM predictions pr
               JOIN detections d ON d.id = pr.detection_id
               WHERE d.photo_id = ? AND {part_parent_sql('d')} IS NULL
                 AND pr.labels_fingerprint = (
                    SELECT pr2.labels_fingerprint FROM predictions pr2
                    WHERE pr2.detection_id = pr.detection_id
                      AND pr2.classifier_model = pr.classifier_model
                    ORDER BY pr2.created_at DESC, pr2.id DESC
                    LIMIT 1
                 )
                 AND NOT EXISTS (
                    SELECT 1 FROM classifier_match_scores cms
                    WHERE cms.detection_id = pr.detection_id
                      AND cms.classifier_model = pr.classifier_model
                      AND cms.labels_fingerprint = pr.labels_fingerprint
                 )""",
            (photo_id,),
        ).fetchall()
        return [dict(r) for r in rows]

    def get_match_scores_for_photo(self, photo_id: int) -> list[dict[str, Any]]:
        """Return match-score rows for every detection on one photo.

        Rows are returned for all detections regardless of detector threshold:
        the caller decides what to show, and a detection hidden by the current
        threshold is often exactly the one a user is asking about.

        Every run is returned, including ones superseded by a later
        re-classification against a different label list — the Pipeline
        Inspector's per-run table deliberately shows the history. Each row is
        stamped ``is_current`` so the user-facing verdict can be built from the
        same label set as the predictions on screen: re-running a detection
        against a second list leaves the first list's row in this table, and a
        strong match from an abandoned list must not be allowed to certify the
        weak list that replaced it.

        ``is_current`` follows ``get_predictions``: the latest
        ``labels_fingerprint`` per ``(detection_id, classifier_model)`` as the
        predictions table orders it. A run that produced no prediction at all
        has no row to pin against — and that run is the single most important
        one here — so it falls back to the most recent match-score row for the
        same pair.

        Not library-scoped — ``photo_id`` is assumed already verified by the
        caller, as the existing per-photo routes do before reaching here.
        """
        rows = self.conn.execute(
            f"""SELECT cms.*, d.detector_confidence, d.detector_model, {part_parent_sql('d')} AS part_of,
                      CASE WHEN cms.labels_fingerprint = COALESCE(
                             (SELECT pr2.labels_fingerprint FROM predictions pr2
                               WHERE pr2.detection_id = cms.detection_id
                                 AND pr2.classifier_model = cms.classifier_model
                               ORDER BY pr2.created_at DESC, pr2.id DESC
                               LIMIT 1),
                             (SELECT cms2.labels_fingerprint
                                FROM classifier_match_scores cms2
                               WHERE cms2.detection_id = cms.detection_id
                                 AND cms2.classifier_model = cms.classifier_model
                               ORDER BY cms2.run_at DESC, cms2.rowid DESC
                               LIMIT 1)
                           ) THEN 1 ELSE 0 END AS is_current
               FROM classifier_match_scores cms
               JOIN detections d ON d.id = cms.detection_id
               WHERE d.photo_id = ?
               ORDER BY cms.max_match_score DESC""",
            (photo_id,),
        ).fetchall()
        return [dict(r) for r in rows]

    def current_prediction_detector_confidences(self, photo_id: int, *, full_image: bool) -> list[sqlite3.Row]:
        """Rows (``id``, ``detector_confidence``, ``kept_subject``) of a photo's current-label-set predictions.

        Current means the latest ``labels_fingerprint`` per (detection,
        classifier model). ``full_image`` picks the full-image
        pseudo-detection's predictions; otherwise every real detection's,
        whatever its confidence. Not library-scoped.
        """
        detector_test = "=" if full_image else "!="
        return self.conn.execute(
            f"""SELECT pr.id, d.detector_confidence, d.kept_subject
               FROM predictions pr
               JOIN detections d ON d.id = pr.detection_id
               WHERE d.photo_id = ?
                 AND d.detector_model {detector_test} 'full-image'
                 AND pr.labels_fingerprint = (
                    SELECT pr2.labels_fingerprint FROM predictions pr2
                    WHERE pr2.detection_id = pr.detection_id
                      AND pr2.classifier_model = pr.classifier_model
                    ORDER BY pr2.created_at DESC, pr2.id DESC
                    LIMIT 1
                 )""",
            (photo_id,),
        ).fetchall()

    def classifier_runs_for_photo(self, photo_id: int, *, full_image: bool) -> list[sqlite3.Row]:
        """Rows (``prediction_count``, ``detector_confidence``, ``kept_subject``) of a photo's classifier runs.

        ``full_image`` picks the runs on the full-image pseudo-detection;
        otherwise the runs on every real detection, whatever its confidence.
        """
        detector_test = "=" if full_image else "!="
        return self.conn.execute(
            f"""SELECT cr.prediction_count, d.detector_confidence, d.kept_subject
               FROM classifier_runs cr
               JOIN detections d ON d.id = cr.detection_id
               WHERE d.photo_id = ?
                 AND d.detector_model {detector_test} 'full-image'""",
            (photo_id,),
        ).fetchall()

    def get_classifier_run_keys(
        self, detection_id: int, runtime_fingerprint: str | None = None,
    ) -> set[tuple[str, str]]:
        """Return the (model, fingerprint) keys the runtime gate honors."""
        params = [detection_id]
        runtime_clause = ""
        if runtime_fingerprint is not None:
            runtime_clause = """
               AND (
                    cr.runtime_fingerprint = ?
                    OR cr.runtime_fingerprint = 'legacy'
                    OR EXISTS (
                        SELECT 1 FROM predictions p
                        JOIN prediction_review pr ON pr.prediction_id = p.id
                        WHERE p.detection_id = cr.detection_id
                          AND p.classifier_model = cr.classifier_model
                          AND p.labels_fingerprint = cr.labels_fingerprint
                          AND pr.status IN ('accepted', 'rejected')
                          AND COALESCE(pr.individual, '') != ?
                    )
               )"""
            params.extend([runtime_fingerprint, self.auto_match_review_marker])
        rows = self.conn.execute(
            """SELECT cr.classifier_model, cr.labels_fingerprint
               FROM classifier_runs cr
               WHERE cr.detection_id = ? AND cr.input_recipe IS NULL AND cr.runtime_fingerprint != 'incomplete'""" + runtime_clause,
            params,
        ).fetchall()
        return {(r["classifier_model"], r["labels_fingerprint"]) for r in rows}

    def get_classifier_run_key_gate(
        self, detection_id: int, runtime_fingerprint: str | None,
    ) -> tuple[set[tuple[str, str]], set[tuple[str, str]]]:
        """Return ``(accepted, rejected)`` classifier-run key sets for a detection.

        These gates serve normal-image runs. A RAW recipe always requires
        fresh normal inference, even when a manual decision pins its species.

        ``accepted`` mirrors what ``get_classifier_run_keys(detection_id,
        runtime_fingerprint=runtime_fingerprint)`` returns — keys whose row
        the runtime cache gate would honor for this detection.

        ``rejected`` are keys that DO have a classifier_runs row for the
        detection but whose row would be filtered out by the fingerprint
        rule (fingerprint mismatch, not ``'legacy'``, and no per-
        prediction ``prediction_review`` override marks them as still
        valid). The pipeline uses this set to reconcile the cache-hit
        preflight — ``count_classifier_runs`` counts every existing row
        regardless of runtime_fingerprint, so a photo whose only row is
        rejected here would otherwise sit in ``cached_est`` yet never
        register as a cache hit or as a fall-through miss, leaving
        ``_classification_eta_progress`` believing a phantom future cache
        hit is still coming.

        ``runtime_fingerprint`` must be provided; passing ``None`` would
        make every row look mismatched, which is not a useful signal
        (that's the reclassify path, where the gate is bypassed anyway).
        """
        if runtime_fingerprint is None:
            return set(), set()
        rows = self.conn.execute(
            """SELECT cr.classifier_model,
                      cr.labels_fingerprint,
                      cr.runtime_fingerprint, cr.input_recipe,
                      EXISTS (
                          SELECT 1 FROM predictions p
                          JOIN prediction_review pr ON pr.prediction_id = p.id
                          WHERE p.detection_id = cr.detection_id
                            AND p.classifier_model = cr.classifier_model
                            AND p.labels_fingerprint = cr.labels_fingerprint
                            AND pr.status IN ('accepted', 'rejected')
                            AND COALESCE(pr.individual, '') != ?
                      ) AS has_individual_override
                 FROM classifier_runs cr
                WHERE cr.detection_id = ?""",
            (self.auto_match_review_marker, detection_id),
        ).fetchall()
        accepted, rejected = set(), set()
        for row in rows:
            key = (row["classifier_model"], row["labels_fingerprint"])
            if row["runtime_fingerprint"] != "incomplete" and row["input_recipe"] is None and (
                row["runtime_fingerprint"] == runtime_fingerprint
                or row["runtime_fingerprint"] == "legacy"
                or row["has_individual_override"]
            ):
                accepted.add(key)
            else:
                rejected.add(key)
        return accepted, rejected

    def get_classifier_run_cache_hits(
        self,
        photo_ids: Sequence[int],
        classifier_model: str,
        labels_fingerprint: str,
        *,
        min_conf: float,
        contextual_weak_photo_ids: Iterable[int] | None = None,
        weak_confidence: float | None = None,
        fresh_detections_by_photo: Mapping[int, Sequence[Mapping[str, Any]]] | None = None,
        fresh_processed_photo_ids: Iterable[int] | None = None,
        expected_classifier_runtime_by_detector_runtime: Mapping[str | None, str | None] | None = None,
        extra_regions: dict[int, int] | None = None,
        bypass_cache: bool = False,
    ) -> set[int]:
        """Return the photo ids the classify preflight counts as cached."""
        query = _CacheHitQuery(
            self.conn,
            photo_ids,
            classifier_model,
            labels_fingerprint,
            min_conf=min_conf,
            contextual_weak_photo_ids=contextual_weak_photo_ids,
            weak_confidence=weak_confidence,
            fresh_detections_by_photo=fresh_detections_by_photo,
            fresh_processed_photo_ids=fresh_processed_photo_ids,
            expected_classifier_runtime_by_detector_runtime=(
                expected_classifier_runtime_by_detector_runtime
            ),
            auto_match_review_marker=self.auto_match_review_marker,
        )
        query.select_fresh_candidates()
        if bypass_cache:
            # Full-image and contextual weak paths use at most one region.
            # No classifier run lookups are needed for a forced refresh.
            query.count_reclassification_regions(extra_regions)
            return set()
        query.route_unselected_fresh_weak_photos_to_db()
        query.add_fresh_full_image_anchors()
        query.match_fresh_candidates(extra_regions)
        query.match_db_photos(extra_regions)
        query.match_db_weak_photos()
        query.match_db_full_image_anchors()
        return query.matched

    def get_unclassifiable_photos(
        self,
        photo_ids: Sequence[int],
        *,
        min_conf: float,
        contextual_weak_photo_ids: Iterable[int] | None = None,
        weak_confidence: float | None = None,
        fresh_detections_by_photo: Mapping[int, Sequence[Mapping[str, Any]]] | None = None,
        fresh_processed_photo_ids: Iterable[int] | None = None,
    ) -> set[int]:
        """Return photo ids the classify runtime skips without inference.

        These are blank frames without a region the reviewer drew, and
        photos whose only confident boxes are people or vehicles.
        """
        weak_photo_ids = set(contextual_weak_photo_ids or ())
        weak_conf = (
            float(weak_confidence) if weak_confidence is not None else min_conf
        )
        unclassifiable: set = self.skipped_blank_frame_ids(photo_ids)
        normal_ids = [pid for pid in photo_ids if pid not in weak_photo_ids]
        weak_ids = [pid for pid in photo_ids if pid in weak_photo_ids]

        if fresh_detections_by_photo is None:
            for pool, floor, is_weak in (
                (normal_ids, min_conf, False),
                (weak_ids, weak_conf, True),
            ):
                self._db_unclassifiable(
                    pool, floor, unclassifiable, min_conf, contextual_weak=is_weak,
                )
            return unclassifiable

        # Fresh-detection path: the "photo has an animal detection >= floor?"
        # test uses the fresh in-memory map (matching the runtime's
        # ``photo_dets`` filter), while "photo has any real detection?"
        # still reads the DB — that mirrors the runtime's ``raw_real_dets``
        # branch, which also reads the DB and would enter the skip path
        # even if a pre-run row is the only real detection recorded.
        #
        # Photos absent from ``fresh_processed_photo_ids`` are ones the
        # detector failed on this run; runtime falls back to DB rows for
        # them, so evaluate them against the DB predicate too (otherwise
        # the missing entry looks like "no fresh animal" and we'd
        # misclassify them as unclassifiable — Codex #1468 P2).
        processed = (
            set(fresh_processed_photo_ids)
            if fresh_processed_photo_ids is not None else None
        )
        for pool, floor, is_weak in (
            (normal_ids, min_conf, False),
            (weak_ids, weak_conf, True),
        ):
            if processed is None:
                fresh_pool = pool
                db_pool: list = []
            else:
                # Runtime reloads a contextual-weak row from the DB when the
                # ordinary-threshold detector map omitted it. Keep that same
                # fallback instead of treating an empty fresh entry as a skip.
                fresh_pool = [
                    pid for pid in pool
                    if pid in processed
                    and (
                        not is_weak
                        or _fresh_has_animal_above(
                            fresh_detections_by_photo, pid, floor,
                            contextual_weak=True,
                        )
                    )
                ]
                db_pool = [pid for pid in pool if pid not in fresh_pool]
            for pid in fresh_pool:
                if (
                    not _fresh_has_animal_above(
                        fresh_detections_by_photo, pid, floor,
                        contextual_weak=is_weak,
                    )
                    and _fresh_has_confident_non_animal(
                        fresh_detections_by_photo, pid, min_conf,
                    )
                ):
                    unclassifiable.add(pid)
            if db_pool:
                self._db_unclassifiable(
                    db_pool, floor, unclassifiable, min_conf,
                    contextual_weak=is_weak,
                )
        return unclassifiable

    def _db_unclassifiable(
        self, pool: Sequence[int], floor: float, out: set, min_conf: float, *,
        contextual_weak: bool = False,
    ) -> None:
        """Add the photos in ``pool`` the DB shows as non-animal-only to ``out``."""
        animal_model_predicate = (
            "d2.detector_model = 'megadetector-v6'"
            if contextual_weak
            else "d2.detector_model != 'full-image'"
        )
        for i in range(0, len(pool), _UNCLASSIFIABLE_CHUNK):
            chunk = pool[i:i + _UNCLASSIFIABLE_CHUNK]
            if not chunk:
                continue
            placeholders = ",".join("?" * len(chunk))
            rows = self.conn.execute(
                f"""SELECT DISTINCT d.photo_id
                          FROM detections d
                         WHERE d.detector_model != 'full-image'
                           AND d.category != 'animal'
                           AND {retained_region_sql('d')}
                           AND d.photo_id IN ({placeholders})
                           AND NOT EXISTS (
                                 SELECT 1 FROM detections d2
                                  WHERE d2.photo_id = d.photo_id
                                    AND {animal_model_predicate}
                                    AND d2.category = 'animal'
                                    AND {retained_region_sql('d2')}
                               )""",
                [min_conf, *chunk, floor],
            ).fetchall()
            for r in rows:
                out.add(r["photo_id"])

    def get_labels_fingerprints(self) -> list[dict[str, Any]]:
        """Return all rows from the labels_fingerprints sidecar, sources decoded.

        Each row records the (fingerprint, sources, label_count) triple a
        classify run wrote — single-file runs list one source, merged-set
        runs list several. Used by the inventory endpoint to identify
        merged fingerprints that are still current (sources on disk and
        unchanged) so they don't get marked stale.
        """
        import json
        rows = self.conn.execute(
            "SELECT fingerprint, full_fingerprint, display_name, "
            "sources_json, label_count "
            "FROM labels_fingerprints"
        ).fetchall()
        out = []
        for r in rows:
            try:
                sources = json.loads(r["sources_json"] or "[]")
            except (TypeError, ValueError):
                sources = []
            out.append({
                "fingerprint": r["fingerprint"],
                "full_fingerprint": r["full_fingerprint"],
                "display_name": r["display_name"],
                "sources": sources,
                "label_count": r["label_count"],
            })
        return out

    def upsert_labels_fingerprint(
        self,
        fingerprint: str,
        display_name: str | None,
        sources: Sequence[str] | None,
        label_count: int | None,
        full_fingerprint: str | None = None,
    ) -> None:
        """Upsert a labels_fingerprints row and commit."""
        import json
        # COALESCE full_fingerprint so a later call recording the same
        # short fingerprint without the 64-char digest (e.g. after an
        # OSError/ValueError fallback in _record_labels_fingerprint) does
        # not overwrite a previously stored full digest with NULL.
        self.conn.execute(
            """INSERT INTO labels_fingerprints
                 (fingerprint, full_fingerprint, display_name,
                  sources_json, label_count)
               VALUES (?, ?, ?, ?, ?)
               ON CONFLICT(fingerprint)
               DO UPDATE SET full_fingerprint = COALESCE(
                                 excluded.full_fingerprint,
                                 labels_fingerprints.full_fingerprint
                             ),
                             display_name = excluded.display_name,
                             sources_json = excluded.sources_json,
                             label_count  = excluded.label_count""",
            (fingerprint, full_fingerprint, display_name,
             json.dumps(sources or []), label_count),
        )

    # -- classify job: run lookups and cache coverage -------------------------
    #
    # The reads and writes ``classify_job`` used to run on ``db.conn``. The
    # coverage queries back ``_all_photos_cache_satisfied`` (whether a
    # cached-only finalize can stand in for classification) and the cached
    # label-source description. The caller decides the inputs (the expected
    # runtimes, whether legacy rows still count) and chunks the photo ids;
    # these build and run the queries.

    def detector_source_identity(self, photo_id: int) -> sqlite3.Row | None:
        """A photo's ``file_hash`` and ``companion_path``, or None without a row.

        What a detector run's portable input fingerprint is derived from: the
        photo's content hash, unless a companion file stands in for it.
        """
        return self.conn.execute(
            "SELECT file_hash, companion_path FROM photos WHERE id = ?",
            (photo_id,),
        ).fetchone()

    def detector_run_box_count(self, photo_id: int, detector_model: str) -> int | None:
        """Persisted box count; None means no completed run was recorded.

        Callers compare this with actual raw boxes before treating zero as
        a completed detector result. A positive count with absent rows is
        incomplete persistence, not a completed negative detection.
        """
        row = self.conn.execute(
            "SELECT box_count FROM detector_runs WHERE photo_id=? AND detector_model=?",
            (photo_id, detector_model),
        ).fetchone()
        return row["box_count"] if row else None

    def detector_run_identity(self, photo_id: int, detector_model: str) -> sqlite3.Row | None:
        """Read the stored runtime and source fingerprints from one run snapshot."""
        return self.conn.execute(
            "SELECT runtime_fingerprint, input_fingerprint FROM detector_runs "
            "WHERE photo_id=? AND detector_model=?",
            (photo_id, detector_model),
        ).fetchone()

    def detector_runtime_fingerprint(
        self, photo_id: int, detector_model: str,
    ) -> str | None:
        """The stored ``runtime_fingerprint`` of one detector run, or None."""
        row = self.conn.execute(
            """SELECT runtime_fingerprint
               FROM detector_runs
               WHERE photo_id = ?
                 AND detector_model = ?""",
            (photo_id, detector_model),
        ).fetchone()
        return row["runtime_fingerprint"] if row else None

    def detector_runtime_fingerprints(self, photo_ids: Sequence[int]) -> list[str]:
        """The distinct detector ``runtime_fingerprint`` values of these photos.

        One query; the caller chunks ``photo_ids``.
        """
        placeholders = ",".join("?" for _ in photo_ids)
        return [
            r["runtime_fingerprint"] for r in self.conn.execute(
                f"""SELECT DISTINCT runtime_fingerprint
                     FROM detector_runs
                     WHERE photo_id IN ({placeholders})""",
                list(photo_ids),
            )
        ]

    def classifier_cache_run_filter(
        self,
        classifier_model: str | None,
        labels_fingerprint: str | None,
        expected_runtimes: Collection[str],
        accept_legacy: bool,
    ) -> CacheRunFilter:
        """The classifier_runs filters the cache-coverage queries join on.

        Returns ``(filter_sql, filter_args, runtime_clause, runtime_args)``:
        the requested model / label-set filter and the runtime filter.
        Without ``expected_runtimes`` the runtime clause only excludes torn
        ``'incomplete'`` rows. With them, a run counts when it carries one of
        those runtimes, when it is ``'legacy'`` and ``accept_legacy`` is
        true, or when a real (not auto-match) accept/reject review pins it.
        """
        filter_sql = " AND cr.input_recipe IS NULL"
        filter_args: list[Any] = []
        if classifier_model is not None:
            filter_sql += " AND cr.classifier_model = ?"
            filter_args.append(classifier_model)
        if labels_fingerprint is not None:
            filter_sql += " AND cr.labels_fingerprint = ?"
            filter_args.append(labels_fingerprint)

        runtime_clause = ""
        runtime_args: list[Any] = []
        if expected_runtimes:
            legacy_clause = (
                " OR cr.runtime_fingerprint = 'legacy'" if accept_legacy else ""
            )
            placeholders = ",".join("?" for _ in expected_runtimes)
            runtime_clause = (
                f" AND (cr.runtime_fingerprint IN ({placeholders})"
                f"{legacy_clause}"
                " OR EXISTS (SELECT 1 FROM predictions p"
                " JOIN prediction_review pr ON pr.prediction_id = p.id"
                " WHERE p.detection_id = cr.detection_id"
                " AND p.classifier_model = cr.classifier_model"
                " AND p.labels_fingerprint = cr.labels_fingerprint"
                " AND pr.status IN ('accepted', 'rejected')"
                " AND COALESCE(pr.individual, '') != ?))"
            )
            runtime_args = list(expected_runtimes) + [self.auto_match_review_marker]

        runtime_clause += " AND cr.runtime_fingerprint != 'incomplete'"
        return filter_sql, filter_args, runtime_clause, runtime_args

    def cache_coverage_counts(
        self,
        photo_ids: Sequence[int],
        run_filter: CacheRunFilter,
        detector_confidence: float,
    ) -> tuple[int, int, int]:
        """Count one chunk's classifiable detections, covered ones, and photos.

        ``run_filter`` is ``classifier_cache_run_filter``'s result. Returns
        ``(total, covered, covered_photos)``.
        """
        filter_sql, filter_args, runtime_clause, runtime_args = run_filter
        predictions_exists = CACHE_PREDICTIONS_EXIST_SQL
        classifiable_detection = CACHE_CLASSIFIABLE_DETECTION_SQL
        placeholders = ",".join("?" for _ in photo_ids)
        row = self.conn.execute(
            f"""SELECT COUNT(*) AS total,
                       SUM(CASE WHEN cr.detection_id IS NOT NULL
                                 AND {predictions_exists}
                                THEN 1 ELSE 0 END)
                         AS covered
                 FROM detections d
                 LEFT JOIN classifier_runs cr
                   ON cr.detection_id = d.id{filter_sql}{runtime_clause}
                WHERE {classifiable_detection}
                  AND d.photo_id IN ({placeholders})""",
            filter_args + runtime_args + [detector_confidence] + list(photo_ids),
        ).fetchone()
        total = (row["total"] if row else 0) or 0
        covered = (row["covered"] if row else 0) or 0

        photo_row = self.conn.execute(
            f"""SELECT COUNT(DISTINCT photo_id) AS covered_photos
                 FROM detections
                WHERE (detector_model = 'full-image' OR
                       (detector_model != 'full-image'
                        AND COALESCE(category, 'animal') = 'animal'
                        AND {retained_region_sql()}))
                  AND photo_id IN ({placeholders})""",
            [detector_confidence] + list(photo_ids),
        ).fetchone()
        covered_photos = (
            (photo_row["covered_photos"] if photo_row else 0) or 0
        )
        return total, covered, covered_photos

    def covering_classifier_identities(
        self,
        photo_ids: Sequence[int],
        run_filter: CacheRunFilter,
        detector_confidence: float,
    ) -> sqlite3.Cursor:
        """The distinct classifier identities covering one chunk's detections.

        Rows carry ``m`` (classifier_model) and ``fp`` (labels_fingerprint),
        under the same eligibility and predictions-must-exist filters as
        ``cache_coverage_counts``. Returns the open cursor, so a caller that
        stops at the second identity reads no further.
        """
        filter_sql, filter_args, runtime_clause, runtime_args = run_filter
        predictions_exists = CACHE_PREDICTIONS_EXIST_SQL
        classifiable_detection = CACHE_CLASSIFIABLE_DETECTION_SQL
        placeholders = ",".join("?" for _ in photo_ids)
        return self.conn.execute(
            f"""SELECT DISTINCT cr.classifier_model AS m,
                                cr.labels_fingerprint AS fp
                 FROM detections d
                 JOIN classifier_runs cr
                   ON cr.detection_id = d.id
                WHERE d.photo_id IN ({placeholders})
                  AND {classifiable_detection}
                  AND {predictions_exists}{filter_sql}{runtime_clause}""",
            list(photo_ids) + [detector_confidence] + filter_args + runtime_args,
        )

    def release_incomplete_classifier_run(
        self, detection_id: int, classifier_model: str, labels_fingerprint: str,
    ) -> None:
        """Mark a reserved ``'incomplete'`` classifier run reusable, without committing.

        Only once its output was stored: a predictions row or a
        ``classifier_match_scores`` summary under the same key. The caller
        commits.
        """
        self.conn.execute(
            "UPDATE classifier_runs SET runtime_fingerprint='legacy' "
            "WHERE detection_id=? AND classifier_model=? AND labels_fingerprint=? "
            "AND runtime_fingerprint='incomplete' AND (EXISTS ("
            "SELECT 1 FROM predictions p WHERE p.detection_id=classifier_runs.detection_id "
            "AND p.classifier_model=classifier_runs.classifier_model "
            "AND p.labels_fingerprint=classifier_runs.labels_fingerprint) OR EXISTS ("
            "SELECT 1 FROM classifier_match_scores cms "
            "WHERE cms.detection_id=classifier_runs.detection_id "
            "AND cms.classifier_model=classifier_runs.classifier_model "
            "AND cms.labels_fingerprint=classifier_runs.labels_fingerprint))",
            (detection_id, classifier_model, labels_fingerprint),
        )


def _runtime_predicate(
    alias, rt_map, auto_match_review_marker,
):
    """Return the runtime-fingerprint predicate for classifier_runs ``alias``.

    Assemble a predicate that, given a classifier_runs alias
    ``{cr}``, requires at least one of:
      1. ``{cr}.runtime_fingerprint`` matches the expected value for
         the anchor detection's ``detections.runtime_fingerprint``.
      2. ``{cr}.runtime_fingerprint`` is ``'legacy'`` (grandfathered).
      3. A prediction on the same row carries a real
         prediction_review override (mirrors ``get_classifier_run_keys``).
    A permissive detector-runtime entry (expected value ``None``)
    accepts any classifier_runs.runtime_fingerprint for its
    detections, matching the pipeline's unfiltered fallback when
    portable identity is not wired up.
    """
    import json

    # Bind the runtime sets as data so both expression depth and parameter
    # count stay constant even when each photo has a distinct fingerprint.
    strict_pairs = {
        det_rt: cls_rt for det_rt, cls_rt in rt_map.items()
        if det_rt is not None and cls_rt is not None
    }
    permissive_det_rts = [
        det_rt for det_rt, cls_rt in rt_map.items()
        if det_rt is not None and cls_rt is None
    ]
    params = [json.dumps(strict_pairs), json.dumps(permissive_det_rts)]
    detector_match_terms = (
        f"(d_src.runtime_fingerprint, {alias}.runtime_fingerprint) IN "
        "(SELECT key, value FROM json_each(?))"
        " OR d_src.runtime_fingerprint IN (SELECT value FROM json_each(?))"
    )
    # SQL IN cannot match NULL, and JSON object keys are always strings.
    if None in rt_map:
        if rt_map[None] is None:
            detector_match_terms += " OR d_src.runtime_fingerprint IS NULL"
        else:
            detector_match_terms += (
                f" OR (d_src.runtime_fingerprint IS NULL AND {alias}.runtime_fingerprint IS ?)"
            )
            params.append(rt_map[None])
    pred_sql = (
        f" AND ({alias}.runtime_fingerprint = 'legacy'"
        f" OR EXISTS (SELECT 1 FROM detections d_src"
        f"             WHERE d_src.id = {alias}.detection_id"
        f"               AND ({detector_match_terms}))"
        f" OR EXISTS (SELECT 1 FROM predictions p_ov"
        f"             JOIN prediction_review pr_ov"
        f"               ON pr_ov.prediction_id = p_ov.id"
        f"            WHERE p_ov.detection_id = {alias}.detection_id"
        f"              AND p_ov.classifier_model = {alias}.classifier_model"
        f"              AND p_ov.labels_fingerprint = {alias}.labels_fingerprint"
        f"              AND pr_ov.status IN ('accepted', 'rejected')"
        f"              AND COALESCE(pr_ov.individual, '') != ?))"
    )
    params.append(auto_match_review_marker)
    return pred_sql, params


def _classifier_run_predicate(rt_map, auto_match_review_marker):
    """Return the ``cr`` predicate SQL and params every cache query appends.

    Runtime-fingerprint gate for classifier_runs, mirroring what
    ``get_classifier_run_key_gate`` accepts at runtime. Without this
    predicate the preflight would count rows whose ``runtime_fingerprint``
    the runtime rejects (typically stale after a detector fingerprint
    roll), and no observation could correct the estimate until those
    rows were visited — collapsing ``remaining_uncached`` to zero
    prematurely (Codex #1468 P2).
    """
    rt_predicate_sql = ""
    rt_predicate_params: list = []
    if rt_map is not None and rt_map:
        rt_predicate_sql, rt_predicate_params = _runtime_predicate(
            "cr", rt_map, auto_match_review_marker,
        )

    # RAW outputs cannot satisfy a normal-image run, even when reviewed.
    rt_predicate_sql += " AND cr.input_recipe IS NULL AND cr.runtime_fingerprint != 'incomplete'"
    return rt_predicate_sql, rt_predicate_params


def _fresh_candidate_detections(detections, is_weak, floor):
    """Return the in-memory detections the classify loop would target."""
    candidates = []
    for detection in detections:
        if detection.get("detector_model") == "full-image":
            continue
        if detection.get("category", "animal") != "animal":
            continue
        if (
            is_weak
            and detection.get("detector_model") != "megadetector-v6"
        ):
            continue
        if not clears_floor(detection, floor):
            continue
        if detection.get("id") is not None:
            candidates.append(detection)
    if is_weak and candidates:
        candidates = sorted(
            candidates,
            key=lambda detection: (
                -float(
                    detection.get(
                        "confidence",
                        detection.get("detector_confidence", 0),
                    ) or 0
                ),
                detection.get("id", 0),
            ),
        )[:1]
    return candidates


def _has_confident_non_animal(detections, min_conf):
    """Whether a real non-animal box at ``min_conf`` blocks the anchor."""
    for detection in detections:
        if detection.get("detector_model") == "full-image":
            continue
        if detection.get("category", "animal") == "animal":
            continue
        confidence = detection.get(
            "confidence", detection.get("detector_confidence", 0),
        )
        try:
            if float(confidence or 0) >= min_conf:
                return True
        except (TypeError, ValueError):
            continue
    return False


class _CacheHitQuery:
    """One ``get_classifier_run_cache_hits`` call: the id partitions, the
    shared ``cr`` predicate, the fresh candidate map and the matched set."""

    # Chunk to stay under SQLITE_MAX_VARIABLE_NUMBER (default 999).
    # Match the 500-element chunks used elsewhere in this file.
    CHUNK = 500

    def __init__(
        self,
        conn,
        photo_ids,
        classifier_model,
        labels_fingerprint,
        *,
        min_conf,
        contextual_weak_photo_ids,
        weak_confidence,
        fresh_detections_by_photo,
        fresh_processed_photo_ids,
        expected_classifier_runtime_by_detector_runtime,
        auto_match_review_marker,
    ):
        self.conn = conn
        self.classifier_model = classifier_model
        self.labels_fingerprint = labels_fingerprint
        self.min_conf = min_conf
        self.fresh_detections_by_photo = fresh_detections_by_photo
        self.weak_photo_ids = set(contextual_weak_photo_ids or ())
        self.weak_conf = (
            float(weak_confidence) if weak_confidence is not None else min_conf
        )
        self.normal_ids = [
            pid for pid in photo_ids if pid not in self.weak_photo_ids
        ]
        self.weak_ids = [pid for pid in photo_ids if pid in self.weak_photo_ids]
        self.fresh_processed = (
            set(fresh_processed_photo_ids or ())
            if fresh_detections_by_photo is not None
            and fresh_processed_photo_ids is not None
            else set()
        )
        self.normal_db_ids = [
            pid for pid in self.normal_ids if pid not in self.fresh_processed
        ]
        self.weak_db_ids = [
            pid for pid in self.weak_ids if pid not in self.fresh_processed
        ]
        self.matched = set()
        self.rt_predicate_sql, self.rt_predicate_params = (
            _classifier_run_predicate(
                expected_classifier_runtime_by_detector_runtime,
                auto_match_review_marker,
            )
        )
        self.fresh_candidates: dict = {}

    def _chunks(self, ids):
        """Yield ``(chunk, placeholders)`` for each CHUNK-sized slice."""
        for i in range(0, len(ids), self.CHUNK):
            chunk = ids[i:i + self.CHUNK]
            yield chunk, ",".join("?" * len(chunk))

    def select_fresh_candidates(self):
        """For photos whose detector iteration completed, mirror the runtime's
        in-memory target selection rather than querying every detection row
        still present in the DB. Old rows can legitimately survive until a
        later purge and are not runtime candidates for this pass.
        """
        for photo_id in self.fresh_processed:
            is_weak = photo_id in self.weak_photo_ids
            floor = self.weak_conf if is_weak else self.min_conf
            candidates = _fresh_candidate_detections(
                self.fresh_detections_by_photo.get(photo_id) or (),
                is_weak,
                floor,
            )
            if candidates:
                self.fresh_candidates[photo_id] = {
                    detection["id"] for detection in candidates
                }

    def route_unselected_fresh_weak_photos_to_db(self):
        """Cached detector reuse loads rows at the ordinary library floor.
        A contextual-weak target can therefore be absent from the in-memory
        map even though the classify loop will explicitly reload its MDv6
        weak row from the DB. Route those omitted weak photos through the
        same DB fallback here (Codex #1468 P2).
        """
        self.weak_db_ids.extend(
            photo_id for photo_id in self.weak_ids
            if photo_id in self.fresh_processed
            and photo_id not in self.fresh_candidates
        )

    def add_fresh_full_image_anchors(self):
        """Ordinary processed photos with no usable animal crop now take the
        full-image fallback unless a confident person/vehicle box blocks it.
        The detect stage pre-creates those anchors before this preflight, so
        add the anchor ID to the same candidate map used for fresh crops.
        """
        fresh_full_image_ids = []
        for photo_id in self.normal_ids:
            if (
                photo_id not in self.fresh_processed
                or photo_id in self.fresh_candidates
            ):
                continue
            if not _has_confident_non_animal(
                self.fresh_detections_by_photo.get(photo_id) or (),
                self.min_conf,
            ):
                fresh_full_image_ids.append(photo_id)
        for chunk, placeholders in self._chunks(fresh_full_image_ids):
            rows = self.conn.execute(
                f"""SELECT photo_id, MIN(id) AS detection_id
                      FROM detections
                     WHERE detector_model = 'full-image'
                       AND photo_id IN ({placeholders})
                     GROUP BY photo_id""",
                chunk,
            ).fetchall()
            for row in rows:
                self.fresh_candidates[row["photo_id"]] = {row["detection_id"]}

    def match_fresh_candidates(self, extra_regions):
        """Count a fresh photo when every candidate detection is cached."""
        fresh_detection_ids = {
            detection_id
            for candidate_ids in self.fresh_candidates.values()
            for detection_id in candidate_ids
        }
        cached_fresh_detection_ids: set = set()
        fresh_detection_ids_list = list(fresh_detection_ids)
        for chunk, placeholders in self._chunks(fresh_detection_ids_list):
            rows = self.conn.execute(
                f"""SELECT DISTINCT cr.detection_id
                      FROM classifier_runs cr
                     WHERE cr.detection_id IN ({placeholders})
                       AND cr.classifier_model = ?
                       AND cr.labels_fingerprint = ?
                       AND {_CACHE_HIT_OUTPUT_SQL}""" + self.rt_predicate_sql,
                [*chunk, self.classifier_model, self.labels_fingerprint,
                 *self.rt_predicate_params],
            ).fetchall()
            cached_fresh_detection_ids.update(
                row["detection_id"] for row in rows
            )
        for photo_id, candidate_ids in self.fresh_candidates.items():
            missing = len(candidate_ids - cached_fresh_detection_ids)
            if missing == 0:
                self.matched.add(photo_id)
            elif extra_regions is not None and missing > 1:
                extra_regions[photo_id] = missing - 1

    def count_reclassification_regions(self, extra_regions):
        if extra_regions is None:
            return
        for photo_id, candidates in self.fresh_candidates.items():
            if len(candidates) > 1:
                extra_regions[photo_id] = len(candidates) - 1
        self.match_db_photos(extra_regions, bypass_cache=True)

    def match_db_photos(self, extra_regions, *, bypass_cache=False):
        """Count uncached animal regions using the same gate as the runtime.

        Only photos with qualifying detections appear here. A zero count
        means all regions are cached. A partial hit still needs inference,
        but only for the missing regions. Count each detection once even
        when multiple classifier outputs match.
        """
        count = "COUNT(*)"
        params = []
        if not bypass_cache:
            count = (
                "SUM(NOT EXISTS (SELECT 1 FROM classifier_runs cr "
                "WHERE cr.detection_id = d.id "
                "AND cr.classifier_model = ? AND cr.labels_fingerprint = ? "
                f"AND {_CACHE_HIT_OUTPUT_SQL} {self.rt_predicate_sql}))"
            )
            params = [self.classifier_model, self.labels_fingerprint, *self.rt_predicate_params]
        for chunk, placeholders in self._chunks(self.normal_db_ids):
            rows = self.conn.execute(
                f"SELECT d.photo_id, {count} AS missing "
                "FROM detections d "
                "WHERE d.detector_model != 'full-image' "
                "AND d.category = 'animal' "
                f"AND {retained_region_sql('d')} "
                f"AND d.photo_id IN ({placeholders}) GROUP BY d.photo_id",
                [*params, self.min_conf, *chunk],
            )
            for row in rows:
                if row["missing"] == 0:
                    self.matched.add(row["photo_id"])
                elif extra_regions is not None and row["missing"] > 1:
                    extra_regions[row["photo_id"]] = row["missing"] - 1

    def match_db_weak_photos(self):
        """Contextual-weak photos: the runtime classifies a SINGLE
        weak-threshold detection per photo (``photo_dets[:1]`` in the
        classify loop, after ordering by ``detector_confidence DESC,
        id ASC`` in ``get_detections``). Mirror that by counting the
        photo only when THAT top detection carries a matching run
        key. An earlier revision accepted any qualifying weak
        detection with a run key, which meant a photo whose only
        cached row was a lower-ranked box was marked cached even
        though the runtime would infer the uncached top box; that
        miss never registered as a fall-through overcount either
        (the top detection has no run key at all), leaving a phantom
        cache hit in the ETA (Codex #1468 P2).

        Restrict the CTE to ``detector_model = 'megadetector-v6'`` to
        mirror the runtime weak fallback at ``pipeline_job.py``, which
        calls ``get_detections(..., detector_model='megadetector-v6')``
        for contextual-weak photos. Foreign-detector weak rows (e.g. a
        stale detection from another detector model still in the
        database) can otherwise rank first in the ROW_NUMBER window and
        carry the matching run key while the megadetector-v6 top box
        does not; that used to mark the photo cached, but the runtime
        would still infer the uncached megadetector-v6 box, leaving a
        phantom cache hit the overcount tracker cannot correct because
        the runtime-selected detection has no run key of its own
        (Codex #1468 P2).
        """
        for chunk, placeholders in self._chunks(self.weak_db_ids):
            rows = self.conn.execute(
                f"""WITH top_weak_det AS (
                        SELECT photo_id, id AS detection_id,
                               ROW_NUMBER() OVER (
                                   PARTITION BY photo_id
                                   ORDER BY detector_confidence DESC,
                                            id ASC
                               ) AS rn
                          FROM detections
                         WHERE detector_model = 'megadetector-v6'
                           AND category = 'animal'
                           AND {retained_region_sql()}
                           AND photo_id IN ({placeholders})
                      )
                    SELECT DISTINCT td.photo_id
                      FROM top_weak_det td
                      JOIN classifier_runs cr
                        ON cr.detection_id = td.detection_id
                       AND cr.classifier_model = ?
                       AND cr.labels_fingerprint = ?
                     WHERE td.rn = 1
                       AND {_CACHE_HIT_OUTPUT_SQL}""" + self.rt_predicate_sql,
                [self.weak_conf, *chunk, self.classifier_model,
                 self.labels_fingerprint, *self.rt_predicate_params],
            ).fetchall()
            for r in rows:
                self.matched.add(r["photo_id"])

    def match_db_full_image_anchors(self):
        """DB-fallback ordinary photos use a full-image anchor when no real box
        at the library floor remains. Any confident animal or non-animal
        box blocks the fallback; contextual-weak photos use their selected
        weak crop instead and are intentionally excluded here.
        """
        for chunk, placeholders in self._chunks(self.normal_db_ids):
            rows = self.conn.execute(
                f"""WITH full_anchor AS (
                        SELECT photo_id, MIN(id) AS detection_id
                          FROM detections
                         WHERE detector_model = 'full-image'
                           AND photo_id IN ({placeholders})
                         GROUP BY photo_id
                      )
                    SELECT DISTINCT fa.photo_id
                      FROM full_anchor fa
                      LEFT JOIN detector_runs dr
                        ON dr.photo_id = fa.photo_id
                       AND dr.detector_model = 'megadetector-v6'
                      JOIN classifier_runs cr
                        ON cr.detection_id = fa.detection_id
                       AND cr.classifier_model = ?
                       AND cr.labels_fingerprint = ?
                     WHERE (dr.photo_id IS NULL
                            OR dr.box_count = 0 OR EXISTS (
                             SELECT 1 FROM detections consistent
                              WHERE consistent.photo_id = fa.photo_id
                                AND consistent.detector_model
                                    = dr.detector_model
                           ))
                       AND NOT EXISTS (
                             SELECT 1 FROM detections d
                              WHERE d.photo_id = fa.photo_id
                                AND d.detector_model != 'full-image'
                                AND {retained_region_sql('d')}
                           )
                       AND {_CACHE_HIT_OUTPUT_SQL}""" + self.rt_predicate_sql,
                [*chunk, self.classifier_model, self.labels_fingerprint,
                 self.min_conf, *self.rt_predicate_params],
            ).fetchall()
            for r in rows:
                self.matched.add(r["photo_id"])
