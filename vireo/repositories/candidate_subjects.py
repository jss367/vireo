"""Persistence for candidate subjects, including faint animal regions.

Owns ``subject_candidates``. MegaDetector labels some animals "person" or
"vehicle" (a Wood Duck drake, a Mandarin Duck, a resting goose). On a photo
with no retained animal region, the strongest retained person/vehicle region
is a candidate: the classify stage asks the classifier about it once per
(classifier model, label set) and records each answer as its own row here.
For faint animal regions a check also records the top taxonomic class and
probability separately from the raw classifier score.
A region is kept as a subject when any check recognized an animal in it: its
``detections.category`` is set to ``animal`` and its ``kept_subject`` to 1,
which every reader of retained regions accepts in place of the confidence
floor (``retained_regions``). The rows are the record that the detector said
otherwise (``detector_category``) and of the evidence.

Catalog-wide, like ``detections``: the answer is about the photo's pixels,
not the library that asked. Deleting the detection cascades.

What stays elsewhere: the rules that turn the classifier's scores into
"recognized" (``background_match.is_recognized_animal`` under a species list,
``is_recognized_in_tree_of_life`` without one), the pass that reads
the crops (``classify_job.candidate_subjects``), and the detection writer's
duty to keep a kept region's category across a re-detect
(``DetectionsRepository.upsert_rows``).

A reviewer can keep a region too ("This is an animal",
``services.subject_verdicts``): that is one more promoted row, under
``REVIEWER_CHECK`` in place of a classifier model and label set, so every
reader of a kept region, the re-detect restore, pairing and the portable
cache treat it like a classifier's keep.

No method here commits: the caller owns the transaction.
"""

from __future__ import annotations

import sqlite3
import sys
from collections.abc import Iterable, Mapping
from typing import Any

from repositories.retained_regions import covers_whole_frame_sql, localized_focus_sql, retained_region_sql
from sql_chunks import chunked

# The detector's own category of a kept region ``d``, else its stored one.
# A kept region reads ``animal`` in ``detections`` while its content-addressed
# id derives from the detector's label, so readers that re-derive an id (the
# portable computation cache, RAW+JPEG pairing) select this instead.
DETECTOR_CATEGORY_SQL = (
    "COALESCE((SELECT sc.detector_category FROM subject_candidates sc "
    "WHERE sc.detection_id = d.id AND sc.promoted = 1 LIMIT 1), d.category)"
)

# ``classifier_model`` and ``labels_fingerprint`` of the row that records a
# reviewer's keep. No classifier or label set carries this name.
REVIEWER_CHECK = "reviewer"

# Photos left without a subject because every retained detector region is a
# person or vehicle. ``{photo}`` is the photo id expression; the two ``?`` are
# the library's detector-confidence floor. A photo with any retained animal
# region (a reviewer's box included) has a subject and does not match.
PERSON_VEHICLE_ONLY_SQL = f"""(
    EXISTS (SELECT 1 FROM detections pv
             WHERE pv.photo_id = {{photo}}
               AND pv.detector_model = 'megadetector-v6'
               AND pv.category != 'animal'
               AND {retained_region_sql('pv')})
    AND NOT EXISTS (SELECT 1 FROM detections an
                     WHERE an.photo_id = {{photo}}
                       AND an.detector_model != 'full-image'
                       AND an.category = 'animal'
                       AND {retained_region_sql('an')}))"""

def _decided_sql(alias: str) -> str:
    """SQL that is true for a check row ``alias`` that decided something.

    A check decides when it kept the region, or when it compared the best
    species with a score that stands against it: the best background prompt,
    or in Tree of Life mode the best label of another kind. SQLite stores
    NaN as NULL and preserves infinities. Both scores must be finite for a
    refusal to count, so incomplete checks are retried.
    """
    limit = sys.float_info.max
    return (
        f"({alias}.promoted = 1 OR ("
        f"{alias}.max_match_score BETWEEN -{limit} AND {limit} AND "
        f"{alias}.background_score BETWEEN -{limit} AND {limit}))"
    )


DECIDED_SQL = _decided_sql("sc")

# Whether a classifier examined one of such a photo's person/vehicle regions
# (and kept none: a kept region reads ``animal``). The ``?`` is the floor.
PERSON_VEHICLE_CHECKED_SQL = f"""EXISTS (
    SELECT 1 FROM subject_candidates sc
      JOIN detections cd ON cd.id = sc.detection_id
     WHERE {DECIDED_SQL}
       AND cd.photo_id = {{photo}}
       AND cd.detector_model = 'megadetector-v6'
       AND cd.category != 'animal'
       AND {retained_region_sql('cd')})"""

_COLUMNS = (
    "detection_id", "classifier_model", "labels_fingerprint",
    "detector_category", "top_species", "max_match_score",
    "background_score", "background_prompt", "faint_score", "faint_class", "promoted", "checked_at",
)

# A retained whole-frame animal can still name the scene but cannot locate
# the subject. In that case neither check should spend its slot on another
# whole-frame box. Keep the existing candidates elsewhere, even below floor.
_WHOLE_ANIMAL = f"""w.category = 'animal' AND {covers_whole_frame_sql('w')}
                    AND {retained_region_sql('w')}"""
_LOCAL_CANDIDATE = f"""NOT ({covers_whole_frame_sql('d')} AND EXISTS (
    SELECT 1 FROM detections w WHERE w.photo_id = d.photo_id AND {_WHOLE_ANIMAL}))"""
_OTHER_ANIMAL = f"""a.photo_id = d.photo_id AND a.detector_model != 'full-image'
                    AND a.category = 'animal' AND NOT {covers_whole_frame_sql('a')}
                    AND {retained_region_sql('a')}"""

# A person or vehicle can beat a localized animal only on strictly stronger focus.
_CANDIDATE_FOCUS = localized_focus_sql("d", "COALESCE(f.af, 0)")
_TOP_CANDIDATE_SQL = f"""
    SELECT d.id, d.photo_id, d.box_x, d.box_y, d.box_w, d.box_h,
           d.detector_confidence, d.category, d.detector_model, d.kept_subject,
           ROW_NUMBER() OVER (
               PARTITION BY d.photo_id
               ORDER BY {_CANDIDATE_FOCUS} DESC, d.detector_confidence DESC, d.id ASC
           ) AS rn
      FROM detections d LEFT JOIN subject_focus f ON f.detection_id=d.id
     WHERE d.detector_model = 'megadetector-v6'
       AND d.category != 'animal'
       AND {retained_region_sql('d')}
       AND d.photo_id IN ({{placeholders}})
       AND {_LOCAL_CANDIDATE}
       AND NOT EXISTS (
             SELECT 1 FROM detections a WHERE {_OTHER_ANIMAL}
                AND COALESCE((SELECT af FROM subject_focus WHERE detection_id=a.id), 0)
                    >= {_CANDIDATE_FOCUS}
           )
"""


# Only the strongest animal in the measured band is eligible. Rank before
# looking for prior checks so a refusal never exposes the runner-up next run.
_FAINT_SQL = f"""
    SELECT d.*, ROW_NUMBER() OVER (
        PARTITION BY d.photo_id ORDER BY d.detector_confidence DESC, d.id
    ) AS rn
    FROM detections d
    WHERE d.photo_id IN ({{placeholders}})
      AND d.detector_model = 'megadetector-v6' AND d.category = 'animal'
      AND d.subject_verdict IS NULL AND d.detector_confidence BETWEEN 0.10 AND 1
      AND {_LOCAL_CANDIDATE}
      AND NOT EXISTS (SELECT 1 FROM detections a WHERE {_OTHER_ANIMAL})
"""


class CandidateSubjectRepository:
    def __init__(self, conn: sqlite3.Connection) -> None:
        self.conn = conn

    def whole_frame_photo_ids(self, photo_ids: Iterable[int], min_conf: float) -> set[int]:
        """Photos in this classify job with a retained whole-frame animal."""
        ids: set[int] = set()
        for chunk in chunked(list(photo_ids)):
            placeholders = ",".join("?" * len(chunk))
            rows = self.conn.execute(
                f"SELECT DISTINCT w.photo_id FROM detections w "
                f"WHERE w.photo_id IN ({placeholders}) AND {_WHOLE_ANIMAL}", [*chunk, min_conf],
            )
            ids.update(row[0] for row in rows)
        return ids

    def pending(
        self, photo_ids: Iterable[int], min_conf: float,
        classifier_model: str, labels_fingerprint: str, *, recheck: bool = False,
    ) -> list[sqlite3.Row]:
        """Candidate regions not yet examined under this model and label set.

        A check that decided nothing (``DECIDED_SQL``) does not count as an
        examination.

        One row per photo (``id`` is the detection id), strongest region
        first by focus, confidence and stable ID. ``recheck`` returns
        every candidate, examined or not, for a run that re-infers on purpose.
        """
        rows: list[sqlite3.Row] = []
        for chunk in chunked(sorted({int(pid) for pid in photo_ids})):
            placeholders = ",".join("?" * len(chunk))
            examined = "" if recheck else (
                "AND NOT EXISTS (SELECT 1 FROM subject_candidates sc "
                "WHERE sc.detection_id = c.id AND sc.classifier_model = ? "
                f"AND sc.labels_fingerprint = ? AND {DECIDED_SQL})"
            )
            params: list[Any] = [min_conf, *chunk, min_conf, min_conf]
            if not recheck:
                params += [classifier_model, labels_fingerprint]
            rows.extend(self.conn.execute(
                f"""WITH c AS ({_TOP_CANDIDATE_SQL.format(placeholders=placeholders)})
                    SELECT c.* FROM c WHERE c.rn = 1 {examined}
                    ORDER BY c.photo_id""",
                params,
            ).fetchall())
        return rows

    def faint_regions(
        self, photo_ids: Iterable[int], min_conf: float,
        *, examiner: tuple[str, str] | None = None,
    ) -> list[sqlite3.Row]:
        """Strongest faint animal per photo without a localized subject, optionally only unchecked ones."""
        if min_conf <= 0.10:
            return []
        rows: list[sqlite3.Row] = []
        for chunk in chunked(sorted(set(photo_ids))):
            query = _FAINT_SQL.format(placeholders=",".join("?" * len(chunk)))
            pending = "" if examiner is None else (
                "AND NOT EXISTS (SELECT 1 FROM subject_candidates sc "
                "WHERE sc.detection_id = c.id AND sc.classifier_model = ? "
                "AND sc.labels_fingerprint = ?)"
            )
            rows.extend(self.conn.execute(
                f"""WITH c AS ({query})
                    SELECT c.* FROM c WHERE c.rn = 1 AND c.detector_confidence < 0.20
                    {pending} ORDER BY c.photo_id""",
                [*chunk, min_conf, min_conf, *(examiner or ())],
            ))
        return rows

    def record(self, detection_id: int, evidence: Mapping[str, Any], *, promoted: bool) -> bool:
        """Record one check of a candidate region; False once the region is gone.

        ``evidence`` carries ``detector_category``, ``classifier_model``,
        ``labels_fingerprint`` and the match fields of
        ``classify_job.classify_pass._match_stats``. ``background_score`` and
        ``background_prompt`` are what the best species was compared with: the
        best background prompt, or for a Tree of Life check the best label
        that is not a land vertebrate. The check is keyed by
        (region, model, label set), so another model's or label set's answer
        is kept beside it. A promoted check sets ``detections.category`` to
        ``animal``. Recording the same key again replaces its evidence but
        never clears ``promoted``: a region already kept stays kept, so its
        subject analysis and species decisions are not withdrawn by a rerun.

        The crop is classified without the catalog write lock, so a
        concurrent re-detect may have retired the region by now; its checks
        went with it and this one has nothing to attach to.
        """
        if self.conn.execute(
            "SELECT 1 FROM detections WHERE id = ?", (detection_id,),
        ).fetchone() is None:
            return False
        self.conn.execute(
            """INSERT INTO subject_candidates
                 (detection_id, classifier_model, labels_fingerprint,
                  detector_category, top_species, max_match_score,
                  background_score, background_prompt, faint_score, faint_class, promoted)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
               ON CONFLICT(detection_id, classifier_model, labels_fingerprint)
               DO UPDATE SET
                 detector_category = excluded.detector_category,
                 top_species = excluded.top_species,
                 max_match_score = excluded.max_match_score,
                 background_score = excluded.background_score,
                 background_prompt = excluded.background_prompt,
                 faint_score = excluded.faint_score,
                 faint_class = excluded.faint_class,
                 promoted = MAX(subject_candidates.promoted, excluded.promoted),
                 checked_at = datetime('now')""",
            (
                detection_id, evidence["classifier_model"],
                evidence["labels_fingerprint"], evidence["detector_category"],
                evidence.get("top_species"), evidence.get("max_match_score"),
                evidence.get("background_score"), evidence.get("background_prompt"),
                evidence.get("faint_score"), evidence.get("faint_class"),
                1 if promoted else 0,
            ),
        )
        if promoted:
            self._mark_kept(detection_id)
        return True

    def _mark_kept(self, detection_id: int) -> None:
        """Make a region an animal subject that every confidence floor retains."""
        self.conn.execute(
            "UPDATE detections SET category = 'animal' WHERE id = ?", (detection_id,),
        )
        self.sync_kept(detection_id)

    def sync_kept(self, detection_id: int) -> None:
        """Set a region's ``kept_subject`` from its checks and its verdict.

        A region is kept while a check recognized an animal in it and the
        reviewer has not rejected it. Readers that hold only the flag (a
        detect-phase copy, a per-photo summary) rely on a rejected region
        never carrying it, so every write of a check or a verdict ends here.
        """
        self.conn.execute(
            """UPDATE detections
                  SET kept_subject = (subject_verdict IS NULL AND EXISTS (
                          SELECT 1 FROM subject_candidates sc
                           WHERE sc.detection_id = detections.id AND sc.promoted = 1))
                WHERE id = ?""",
            (detection_id,),
        )

    def kept_regions(self, photo_ids: Iterable[int]) -> dict[int, list[sqlite3.Row]]:
        """Kept candidate regions of ``photo_ids``, by photo.

        Each row is the detection (``id``, box, ``detector_confidence``,
        ``category``, ``detector_model``, ``kept_subject``) plus
        ``detector_category``. A
        region the reviewer rejected as not an animal is left out, like every
        other reader of retained regions.
        """
        kept: dict[int, list[sqlite3.Row]] = {}
        for chunk in chunked(sorted({int(pid) for pid in photo_ids})):
            placeholders = ",".join("?" * len(chunk))
            for row in self.conn.execute(
                f"""SELECT d.id, d.photo_id, d.box_x, d.box_y, d.box_w, d.box_h,
                           d.detector_confidence, d.category, d.detector_model, d.kept_subject,
                           {DETECTOR_CATEGORY_SQL} AS detector_category
                      FROM detections d
                     WHERE d.photo_id IN ({placeholders})
                       AND d.subject_verdict IS NULL
                       AND EXISTS (SELECT 1 FROM subject_candidates sc
                                    WHERE sc.detection_id = d.id AND sc.promoted = 1)
                     ORDER BY d.photo_id, d.detector_confidence DESC, d.id""",
                chunk,
            ):
                kept.setdefault(row["photo_id"], []).append(row)
        return kept

    def evidence(self, detection_ids: Iterable[int]) -> dict[int, sqlite3.Row]:
        """One recorded check per examined region in ``detection_ids``.

        The check that kept the region when one did (the newest of them),
        else its newest check, so ``promoted`` answers whether the region is
        kept.
        """
        found: dict[int, sqlite3.Row] = {}
        for chunk in chunked(sorted({int(did) for did in detection_ids})):
            placeholders = ",".join("?" * len(chunk))
            for row in self.conn.execute(
                f"""SELECT {", ".join(_COLUMNS)}
                      FROM subject_candidates
                     WHERE detection_id IN ({placeholders})
                     ORDER BY promoted, checked_at, rowid""",
                chunk,
            ):
                found[row["detection_id"]] = row
        return found

    def person_vehicle_only(self, photo_ids: Iterable[int], min_conf: float) -> dict[int, bool]:
        """Photos of ``photo_ids`` whose only retained regions are people or vehicles.

        Maps each such photo to whether a classifier examined one of those
        regions (``PERSON_VEHICLE_CHECKED_SQL``); it recognized no animal, or
        the region would read ``animal`` and the photo would not be here.
        """
        found: dict[int, bool] = {}
        only = PERSON_VEHICLE_ONLY_SQL.format(photo="p.id")
        checked = PERSON_VEHICLE_CHECKED_SQL.format(photo="p.id")
        for chunk in chunked(sorted({int(pid) for pid in photo_ids})):
            placeholders = ",".join("?" * len(chunk))
            for row in self.conn.execute(
                f"""SELECT p.id, {checked} AS checked FROM photos p
                     WHERE p.id IN ({placeholders}) AND {only}""",
                [min_conf, *chunk, min_conf, min_conf],
            ):
                found[row["id"]] = bool(row["checked"])
        return found

    def unkept_regions(self, photo_id: int, min_conf: float) -> list[sqlite3.Row]:
        """A photo's retained person/vehicle regions nothing kept, strongest first.

        Each row is the detection plus the newest check of it that decided
        something (``classifier_model`` is None when no classifier examined
        it; ``DECIDED_SQL``).
        """
        return self.conn.execute(
            f"""SELECT d.id, d.photo_id, d.box_x, d.box_y, d.box_w, d.box_h,
                      d.detector_confidence, d.category, d.detector_model,
                      sc.classifier_model, sc.top_species
                 FROM detections d
                 LEFT JOIN subject_candidates sc ON sc.rowid = (
                      SELECT newest.rowid FROM subject_candidates newest
                       WHERE newest.detection_id = d.id
                         AND {_decided_sql("newest")}
                       ORDER BY newest.checked_at DESC, newest.rowid DESC LIMIT 1)
                WHERE d.photo_id = ? AND d.detector_model = 'megadetector-v6'
                  AND d.category != 'animal'
                  AND {retained_region_sql('d')}
                ORDER BY d.detector_confidence DESC, d.id""",
            (photo_id, min_conf),
        ).fetchall()

    def reviewer_kept(self, detection_id: int) -> bool:
        """Whether a reviewer keeps this region as an animal subject."""
        return self.conn.execute(
            """SELECT 1 FROM subject_candidates
                WHERE detection_id = ? AND classifier_model = ?
                  AND labels_fingerprint = ? AND promoted = 1""",
            (detection_id, REVIEWER_CHECK, REVIEWER_CHECK),
        ).fetchone() is not None

    def keep_by_reviewer(self, detection_id: int) -> bool:
        """Keep a person/vehicle region as an animal subject on a reviewer's word.

        Records the detector's own label beside the keep, as a classifier's
        keep does. False once the region is gone.
        """
        row = self.conn.execute(
            f"SELECT {DETECTOR_CATEGORY_SQL} AS category FROM detections d WHERE d.id = ?",
            (detection_id,),
        ).fetchone()
        if row is None:
            return False
        return self.record(
            detection_id,
            {"classifier_model": REVIEWER_CHECK, "labels_fingerprint": REVIEWER_CHECK,
             "detector_category": row["category"]},
            promoted=True,
        )

    def withdraw_reviewer(self, detection_id: int) -> bool:
        """Take back a reviewer's keep; a no-op when the region has none.

        The region reads the detector's own label again unless a classifier's
        check keeps it too. True when it does: the region stopped being an
        animal subject.
        """
        row = self.conn.execute(
            """SELECT detector_category FROM subject_candidates
                WHERE detection_id = ? AND classifier_model = ? AND labels_fingerprint = ?""",
            (detection_id, REVIEWER_CHECK, REVIEWER_CHECK),
        ).fetchone()
        if row is None:
            return False
        self.conn.execute(
            """DELETE FROM subject_candidates
                WHERE detection_id = ? AND classifier_model = ? AND labels_fingerprint = ?""",
            (detection_id, REVIEWER_CHECK, REVIEWER_CHECK),
        )
        return self.conn.execute(
            """UPDATE detections SET category = ?, kept_subject = 0
                WHERE id = ?
                  AND NOT EXISTS (SELECT 1 FROM subject_candidates sc
                                   WHERE sc.detection_id = ? AND sc.promoted = 1)""",
            (row["detector_category"], detection_id, detection_id),
        ).rowcount > 0

    def checks_for_photo(self, photo_id: int, detector_model: str) -> list[sqlite3.Row]:
        """Every check of one photo's detector regions, for a rewrite to restore."""
        return self.conn.execute(
            f"""SELECT {", ".join("sc." + column for column in _COLUMNS)}
                  FROM subject_candidates sc
                  JOIN detections d ON d.id = sc.detection_id
                 WHERE d.photo_id = ? AND d.detector_model = ?""",
            (photo_id, detector_model),
        ).fetchall()

    def restore(self, rows: Iterable[sqlite3.Row], surviving_ids: Iterable[int]) -> None:
        """Re-insert the checks whose detection a rewrite reproduced.

        Detection ids are content-addressed on (photo, model, box, detector
        category), so a reproduced id is the same region with the same
        detector label, and the classifier's answers about it still hold:
        a kept region stays kept, and a rejected one is not read again.
        """
        surviving = {int(did) for did in surviving_ids}
        for row in rows:
            if row["detection_id"] not in surviving:
                continue
            self.conn.execute(
                f"""INSERT OR REPLACE INTO subject_candidates ({", ".join(_COLUMNS)})
                    VALUES ({", ".join("?" * len(_COLUMNS))})""",
                tuple(row[column] for column in _COLUMNS),
            )
            if row["promoted"]:
                self._mark_kept(row["detection_id"])

    def move(self, old_id: int, new_id: int) -> None:
        """Carry the checks of ``old_id`` onto ``new_id``, the same region re-keyed.

        ``new_id`` may already have checks of its own. A check ``old_id``
        holds under the same model and label set merges into it, keeping
        ``promoted`` from either; the rest move over. ``new_id`` then reads
        ``animal`` when any of its checks kept the region.
        """
        self.conn.execute(
            """UPDATE subject_candidates SET promoted = 1
                WHERE detection_id = ?
                  AND EXISTS (SELECT 1 FROM subject_candidates old
                               WHERE old.detection_id = ?
                                 AND old.classifier_model = subject_candidates.classifier_model
                                 AND old.labels_fingerprint = subject_candidates.labels_fingerprint
                                 AND old.promoted = 1)""",
            (new_id, old_id),
        )
        self.conn.execute(
            "UPDATE OR IGNORE subject_candidates SET detection_id = ? WHERE detection_id = ?",
            (new_id, old_id),
        )
        self.conn.execute(
            "DELETE FROM subject_candidates WHERE detection_id = ?", (old_id,),
        )
        self.sync_kept(old_id)
        self.conn.execute(
            """UPDATE detections SET category = 'animal'
                WHERE id = ?
                  AND EXISTS (SELECT 1 FROM subject_candidates sc
                               WHERE sc.detection_id = ? AND sc.promoted = 1)""",
            (new_id, new_id),
        )
        self.sync_kept(new_id)
