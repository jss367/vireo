"""Persistence for detector output (``detections``) and the misses queue.

The ``detections`` table is global across workspaces: a detector's boxes are a
pure function of (photo, model), and confidence floors apply at read time.
The services keep everything workspace- or config-dependent:
``services/detection_store.py`` resolves the effective detector/classifier
floors, asks the model-runs domain whether a detector run is pinned, and
re-syncs the primary subject after id-based deletes; ``services/miss_flags.py``
resolves the catalog key and builds the filter-bar scope clause. This
repository owns the SQL those steps read and write, plus the one read of a
detection's subject analysis (``detection_subjects.exposure_ev``) that the
subject-crop preview applies; ``subjects`` still owns that table's writes.

Callers reach the pass-through operations as ``db.detections`` (a fresh
repository per access, see ``Database.detections``): ``save``,
``upsert_rows``, ``clear``, ``get_ids_for_photos``,
``runtime_fingerprints_for_photos``, ``confidence_summary``,
``subject_group_counts`` (the detect step's per-photo summary),
``subject_exposure_ev``, the subject-verdict read and write (``row``,
``set_subject_verdict``; the workflow around them is
``services/subject_verdicts.py``, and the subject panel lists rejected regions
through ``db.subjects.rejected_regions``) and ``promote_full_image_runtime`` (the classify job's
and the detect stage's legacy full-image anchor promotion, SQL unchanged from
``classify_job``). The rest stay behind the service functions that add the
steps above (``write_detection_batch``, ``get_detections``,
``get_detections_for_photos`` and ``get_predictions_for_detection`` in
``detection_store``; ``delete_detections_by_ids`` in ``subjects``; the misses
functions in ``miss_flags``).

``misses`` derives and stores miss flags through the accessor too:
``workspace_miss_rows``, ``miss_detection_rows`` and ``write_miss_flags``
(the caller resolves the library and commits).
"""

import json
import sqlite3
from collections.abc import Callable, Collection, Iterable, Mapping, Sequence
from typing import Any

from repositories.animal_parts import part_parent_sql
from repositories.candidate_subjects import CandidateSubjectRepository
from repositories.retained_regions import retained_region_sql
from retained_regions import clears_floor


class DetectionsRepository:
    # Miss category -> ``photos`` flag column.
    MISS_COLUMNS = {
        "no_subject": "miss_no_subject",
        "clipped":    "miss_clipped",
        "oof":        "miss_oof",
    }

    def __init__(
        self,
        conn: sqlite3.Connection,
        *,
        chunk_size: int = 800,
    ) -> None:
        self.conn = conn
        self.chunk_size = chunk_size

    # -- writes -------------------------------------------------------------

    def insert_reviewer_region(
        self, photo_id: int, region_id: int, box: Mapping[str, float], runtime: str, verdict: str | None,
    ) -> None:
        self.conn.execute("""INSERT INTO detections
            (id, photo_id, detector_model, runtime_fingerprint, box_x, box_y, box_w, box_h,
             detector_confidence, category, subject_verdict)
            VALUES (?, ?, 'reviewer-selected', ?, ?, ?, ?, ?, 1, 'animal', ?)""",
            (region_id, photo_id, runtime, *(box[k] for k in "xywh"), verdict))

    def update_reviewer_region(
        self, region_id: int, box: Mapping[str, float], runtime: str, verdict: str | None,
    ) -> None:
        self.conn.execute("""UPDATE detections SET box_x=?, box_y=?, box_w=?, box_h=?,
            runtime_fingerprint=?, subject_verdict=? WHERE id=? AND detector_model='reviewer-selected'""",
            (*(box[k] for k in "xywh"), runtime, verdict, region_id))
        for table in ("detection_subjects", "subject_ranking_analysis", "subject_raw_analysis",
                      "classifier_runs", "classifier_match_scores", "subject_focus",
                      "detection_evidence_reviews"):
            self.conn.execute(f"DELETE FROM {table} WHERE detection_id=?", (region_id,))
        self.conn.execute("""DELETE FROM predictions WHERE detection_id=? AND NOT EXISTS
            (SELECT 1 FROM prediction_review WHERE prediction_id=predictions.id AND status!='pending')""",
            (region_id,))

    def save(
        self,
        photo_id: int,
        detections: Sequence[Mapping[str, Any]],
        detector_model: str | None,
        runtime_fingerprint: str = "legacy",
    ) -> list[int]:
        """Replace all detections for (photo_id, detector_model) with the given list.

        Global: no workspace scoping. The model's output is a pure function of
        (photo, model); any workspace re-running the same (photo, model) is a
        bug — callers should short-circuit via `get_detector_run_photo_ids`.

        IDs are content-addressed (see vireo.detection_id) so two pipelines
        writing the same (photo, model, detections) produce identical rows
        — the second writer's UPSERT is a no-op rather than a CASCADE-deleting
        DELETE+INSERT. Does not commit.

        Args:
            photo_id: the photo
            detections: list of dicts {box: {x,y,w,h}, confidence, category}
            detector_model: required, e.g. "megadetector-v6"
        Returns:
            list of detection IDs (empty if detections was empty).
        """
        if detector_model is None:
            raise ValueError("detector_model is required")
        ids = self.upsert_rows(
            photo_id, detector_model, detections, runtime_fingerprint,
        )
        return ids

    def upsert_rows(
        self,
        photo_id: int,
        detector_model: str,
        detections: Sequence[Mapping[str, Any]],
        runtime_fingerprint: str = "legacy",
    ) -> list[int]:
        """Content-addressed UPSERT of detection rows for one (photo, model).

        Returns the list of unique IDs in first-seen order. Does NOT commit —
        the caller controls the transaction so the detector_runs row can be
        written in the same commit (see `write_batch`).
        """
        from detection_id import detection_id as _detection_id

        unique = {}
        ordered_ids = []
        for idx, det in enumerate(detections):
            box = det["box"]
            category = det.get("category", "animal")
            det_id = _detection_id(
                photo_id, detector_model,
                (box["x"], box["y"], box["w"], box["h"]),
                category,
            )
            if det_id not in unique:
                ordered_ids.append(det_id)
                unique[det_id] = (det, category, idx)
                continue
            prev_det, _prev_category, prev_idx = unique[det_id]
            if (
                det["confidence"] > prev_det["confidence"]
                or (
                    det["confidence"] == prev_det["confidence"]
                    and idx > prev_idx
                )
            ):
                unique[det_id] = (det, category, idx)

        from repositories.subjects import SubjectsRepository
        if detector_model == "megadetector-v6" and any(d.get("frame_id") for d in detections):
            # A fresh pass can replace rows before this UPSERT. Equal prompts
            # alone cannot bind an older cached PNG to this pass's rendition.
            self.conn.execute("DELETE FROM photo_masks WHERE photo_id=? AND detector_model=?", (photo_id, detector_model))
            SubjectsRepository(self.conn).clear_primary_features(photo_id)
        focus = SubjectsRepository(self.conn).focus_point(photo_id) if ordered_ids and detector_model != "full-image" else None
        ids = []
        for det_id in ordered_ids:
            det, category, _idx = unique[det_id]
            box = det["box"]
            frame_id = self._frame_identity(photo_id, detector_model, det_id, runtime_fingerprint, det.get("frame_id"))
            # A person/vehicle region the classifier recognized as an animal
            # (``subject_candidates.promoted``) keeps its ``animal`` category
            # when the detector writes the same region again: the id is
            # content-addressed on the detector's own category, so the same
            # output lands on the same row and must not withdraw the subject.
            # INSERT ON CONFLICT DO UPDATE — true UPSERT. Do NOT use
            # `INSERT OR REPLACE`, which DELETEs the conflicting row before
            # re-inserting; that DELETE fires `predictions.detection_id`
            # `ON DELETE CASCADE` and silently wipes any predictions another
            # pipeline has already written for this detection.
            self.conn.execute(
                """INSERT INTO detections
                     (id, photo_id, detector_model, runtime_fingerprint, frame_id,
                      box_x, box_y, box_w, box_h, detector_confidence, category)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                   ON CONFLICT(id) DO UPDATE SET
                     photo_id = excluded.photo_id,
                     detector_model = excluded.detector_model,
                     runtime_fingerprint = excluded.runtime_fingerprint,
                     frame_id = excluded.frame_id,
                     box_x = excluded.box_x,
                     box_y = excluded.box_y,
                     box_w = excluded.box_w,
                     box_h = excluded.box_h,
                     detector_confidence = excluded.detector_confidence,
                     category = CASE WHEN EXISTS (
                         SELECT 1 FROM subject_candidates sc
                          WHERE sc.detection_id = detections.id
                            AND sc.promoted = 1
                     ) THEN detections.category ELSE excluded.category END""",
                (det_id, photo_id, detector_model, runtime_fingerprint, frame_id,
                 box["x"], box["y"], box["w"], box["h"],
                 det["confidence"], category),
            )
            if focus:
                self.conn.execute("""INSERT INTO subject_focus(detection_id, af, sharp, continuity)
                    VALUES (?, ?, 0, 0) ON CONFLICT(detection_id) DO UPDATE SET af=excluded.af""",
                    (det_id, focus.match(box)))
            ids.append(det_id)

        self._retire_unproduced_rows(photo_id, detector_model, runtime_fingerprint, ids)
        return ids

    def _frame_identity(
        self, photo_id: int, model: str, det_id: int, runtime: str, frame_id: object,
    ) -> str | None:
        from repositories.subjects import SubjectsRepository

        identity = frame_id if isinstance(frame_id, str) and len(frame_id) == 64 else None
        previous = self.conn.execute("SELECT runtime_fingerprint, frame_id FROM detections WHERE id=?", (det_id,)).fetchone()
        if previous is not None and tuple(previous) != (runtime, identity):
            self.conn.execute("DELETE FROM photo_masks WHERE photo_id=? AND detector_model=?", (photo_id, model))
            subjects = SubjectsRepository(self.conn)
            subjects.clear_primary_features(photo_id)
            subjects.clear_analysis(det_id)
        return identity

    def _retire_unproduced_rows(
        self, photo_id: int, detector_model: str, runtime_fingerprint: str,
        ids: Sequence[int],
    ) -> None:
        """Delete this runtime's rows of (photo, model) that ``ids`` leaves out."""
        # Retire rows the new run no longer produces. Narrow DELETE: only
        # rows whose ID is NOT in the new set. Safe under concurrent writers
        # because two writers with the same detections compute the same
        # `new_ids` set, so neither deletes the other's rows.
        new_ids = set(ids)
        existing = [r["id"] for r in self.conn.execute(
            "SELECT id FROM detections WHERE photo_id=? AND detector_model=? AND runtime_fingerprint=?",
            (photo_id, detector_model, runtime_fingerprint),
        ).fetchall()]
        stale = [eid for eid in existing if eid not in new_ids]
        # Chunk to stay under SQLite's compile-time SQLITE_MAX_VARIABLE_NUMBER
        # (defaults to 999 in older builds, 32766 in newer). A single photo
        # rarely has >1k detections today, but the chunking is cheap insurance
        # against future detectors that produce many small boxes.
        CHUNK = 500
        for i in range(0, len(stale), CHUNK):
            chunk = stale[i:i + CHUNK]
            placeholders = ",".join("?" for _ in chunk)
            self.conn.execute(
                f"DELETE FROM detections WHERE id IN ({placeholders})",
                chunk,
            )

    def _retire_for_replacement(
        self, photo_id: int, detector_model: str,
    ) -> tuple[dict[int, str], list[sqlite3.Row]]:
        """Delete every row of (photo, model) ahead of a runtime replacement.

        Returns what a reproduced region must keep: the reviewer's subject
        verdicts by detection id, and the kept person/vehicle regions
        (``subject_candidates.promoted``). The id is content-addressed on
        (photo, model, box, detector category) and does not change with the
        detector runtime, so a region the new run reproduces by the same id
        is the same pixels and must keep its verdict, or stay a subject,
        rather than silently re-enter review.

        Runtime ownership changes are an explicit retirement event.
        Deleting first prevents old-runtime rows from surviving the new
        run's same-runtime stale-row sweep.
        """
        verdicts = {
            row["id"]: row["subject_verdict"]
            for row in self.conn.execute(
                """SELECT id, subject_verdict FROM detections
                   WHERE photo_id = ? AND detector_model = ?
                     AND subject_verdict IS NOT NULL""",
                (photo_id, detector_model),
            )
        }
        kept = CandidateSubjectRepository(self.conn).checks_for_photo(
            photo_id, detector_model,
        )
        self.conn.execute(
            """DELETE FROM detections
               WHERE photo_id = ? AND detector_model = ?""",
            (photo_id, detector_model),
        )
        return verdicts, kept

    def _retire_stale_analysis_move(self, photo_id: int) -> None:
        """Drop a move proof whose destination no longer holds the verified bytes.

        A changed original already blocks inheritance at read time
        (``analysis_moves.reading``). Rebuilding the analysis retires that
        proof so later passes analyze the new original afresh. A proof that
        still matches is kept, and an unreachable original keeps its proof.
        Mounted (digest-only) proofs are retired only when the size changed.
        """
        import json
        import os
        import stat

        from frame_identity import SourceState

        def observe(path: str) -> SourceState:
            # The same observation as ``analysis_moves.observe``; the data
            # layer cannot import that application module.
            info = os.lstat(path)
            if not stat.S_ISREG(info.st_mode):
                raise OSError("Expected a regular original")
            return SourceState(os.path.realpath(path), info.st_dev, info.st_ino, info.st_size,
                               info.st_mtime_ns, info.st_ctime_ns)

        row = self.conn.execute(
            """SELECT a.destination, a.pin, a.byte_count, f.path, p.filename
               FROM analysis_moves a JOIN photos p ON p.id = a.photo_id
               JOIN folders f ON f.id = p.folder_id
               WHERE a.photo_id = ?""",
            (photo_id,),
        ).fetchone()
        if row is None or os.path.join(row["path"], row["filename"]) != row["destination"]:
            return
        try:
            state = observe(row["destination"])
        except OSError:
            return
        if row["pin"]:
            stale = state != SourceState(**json.loads(row["pin"]))
        else:
            stale = state.size != row["byte_count"]
        if stale:
            self.conn.execute(
                "DELETE FROM analysis_moves WHERE photo_id = ?", (photo_id,)
            )

    def _restore_reviewed_state(
        self, reviewed: tuple[dict[int, str], list[sqlite3.Row]], ids: Sequence[int],
    ) -> None:
        """Put back the verdicts and kept regions of the ids a rewrite reproduced."""
        verdicts, kept = reviewed
        for det_id in set(ids) & verdicts.keys():
            self.conn.execute(
                "UPDATE detections SET subject_verdict = ? WHERE id = ?",
                (verdicts[det_id], det_id),
            )
        CandidateSubjectRepository(self.conn).restore(kept, ids)

    def write_batch(
        self,
        photo_id: int,
        detector_model: str,
        detections: Sequence[Mapping[str, Any]],
        runtime_fingerprint: str,
        input_fingerprint: str | None,
        force_runtime_replace: bool,
        *,
        is_pinned: Callable[[int, str], bool],
        blank_frame: bool | None = None,
    ) -> list[int]:
        """Replace detections and record the detector_runs row (no commit).

        ``is_pinned(photo_id, detector_model)`` is
        ``ModelRunsRepository.detector_run_is_pinned``; it is consulted only when the
        run's identity changed and the caller did not force the replace.
        ``blank_frame`` is the run's blank-frame check (``blank_frame.py``):
        True, False, or None when the frame was not checked. The recorded
        run always carries this run's answer, never an earlier run's.
        See ``Database.write_detection_batch``.
        """
        previous = self.conn.execute(
            """SELECT runtime_fingerprint, input_fingerprint
               FROM detector_runs
               WHERE photo_id = ? AND detector_model = ?""",
            (photo_id, detector_model),
        ).fetchone()
        identity_changed = previous is not None and (
            previous["runtime_fingerprint"] != runtime_fingerprint
            or (
                previous["input_fingerprint"] is not None
                and input_fingerprint is not None
                and previous["input_fingerprint"] != input_fingerprint
            )
        )
        # No authoritative run record but detection rows may still exist
        # (legacy state, or rows written via ``save_detections`` which
        # never touches ``detector_runs``). A forced replace means the
        # caller wants a full retirement, so treat this like an identity
        # change: without the DELETE, ``upsert_rows``' same-runtime sweep
        # would leave any other-runtime rows behind.
        no_run_replace = previous is None and force_runtime_replace
        if (
            identity_changed
            and not force_runtime_replace
            and is_pinned(photo_id, detector_model)
        ):
            rows = self.conn.execute(
                """SELECT id FROM detections
                   WHERE photo_id = ? AND detector_model = ?
                   ORDER BY detector_confidence DESC, id ASC""",
                (photo_id, detector_model),
            ).fetchall()
            return [row["id"] for row in rows]

        self._retire_stale_analysis_move(photo_id)
        reviewed = (
            self._retire_for_replacement(photo_id, detector_model)
            if identity_changed or no_run_replace else None
        )
        ids = self.upsert_rows(
            photo_id, detector_model, detections, runtime_fingerprint,
        )
        if reviewed is not None:
            self._restore_reviewed_state(reviewed, ids)
        self.conn.execute(
            """INSERT INTO detector_runs
                 (photo_id, detector_model, runtime_fingerprint,
                  input_fingerprint, box_count, blank_frame)
               VALUES (?, ?, ?, ?, ?, ?)
               ON CONFLICT(photo_id, detector_model)
               DO UPDATE SET runtime_fingerprint = excluded.runtime_fingerprint,
                             input_fingerprint = excluded.input_fingerprint,
                             box_count = excluded.box_count,
                             blank_frame = excluded.blank_frame,
                             run_at = datetime('now')""",
            (photo_id, detector_model, runtime_fingerprint,
             input_fingerprint, len(ids),
             None if blank_frame is None else int(blank_frame)),
        )
        return ids

    def clear(self, photo_id: int, detector_model: str | None = None) -> None:
        """Remove detections (and cascaded predictions) for a photo (no commit).

        Also clears the matching ``detector_runs`` rows so a subsequent
        non-reclassify pass actually re-runs MegaDetector. Without this,
        a reclassify that clears detections but leaves the run key behind
        (e.g. because model init then failed) would cause future runs to
        skip detection forever — the gate in ``_detect_subjects`` treats
        any ``detector_runs`` entry as authoritative.

        Global: no workspace scoping. If ``detector_model`` is None, all
        detector models for this photo are cleared; otherwise only the
        rows for that model.

        A move proof whose original changed since the move is retired too
        (see ``_retire_stale_analysis_move``), so the rebuild can analyze the
        new original.
        """
        self._retire_stale_analysis_move(photo_id)
        if detector_model is None:
            self.conn.execute(
                "DELETE FROM detections WHERE photo_id = ?", (photo_id,)
            )
            self.conn.execute(
                "DELETE FROM detector_runs WHERE photo_id = ?", (photo_id,)
            )
        else:
            self.conn.execute(
                "DELETE FROM detections WHERE photo_id = ? AND detector_model = ?",
                (photo_id, detector_model),
            )
            self.conn.execute(
                "DELETE FROM detector_runs WHERE photo_id = ? AND detector_model = ?",
                (photo_id, detector_model),
            )

    def delete_by_ids(self, detection_ids: Iterable[int]) -> set[int]:
        """Delete detection rows by id in chunks of 900, without committing.

        Returns the photo ids that had a ``photo_subject_state`` row before
        the delete, so the caller can re-sync their primary subject.
        """
        ids = list(detection_ids)
        affected_subject_photos = set()
        _CHUNK = 900
        for i in range(0, len(ids), _CHUNK):
            chunk = ids[i : i + _CHUNK]
            placeholders = ",".join("?" * len(chunk))
            affected_subject_photos.update(row[0] for row in self.conn.execute(
                f"SELECT DISTINCT d.photo_id FROM detections d "
                f"JOIN photo_subject_state s ON s.photo_id=d.photo_id "
                f"WHERE d.id IN ({placeholders})", chunk,
            ))
            self.conn.execute(
                f"DELETE FROM detections WHERE id IN ({placeholders})",
                chunk,
            )
        return affected_subject_photos

    def promote_full_image_runtime(
        self, photo_id: int, runtime_fingerprint: str,
    ) -> None:
        """Stamp a photo's full-image detection with ``runtime_fingerprint``, without committing.

        Rows already carrying it are left alone. The classify job promotes a
        legacy full-image anchor this way before recording the matching
        ``detector_runs`` row; the caller commits.
        """
        self.conn.execute(
            """UPDATE detections
                  SET runtime_fingerprint = ?
                WHERE photo_id = ?
                  AND detector_model = 'full-image'
                  AND (runtime_fingerprint IS NULL
                       OR runtime_fingerprint != ?)""",
            (runtime_fingerprint, photo_id, runtime_fingerprint),
        )

    # -- reads --------------------------------------------------------------

    def get(
        self, photo_id: int, min_conf: float, detector_model: str | None = None,
        *, include_rejected: bool = False, include_parts: bool = False,
    ) -> list[sqlite3.Row]:
        """Return a photo's detections at or above ``min_conf``, primary first.

        A region the user rejected as background (``subject_verdict``) is
        not retained and is left out unless ``include_rejected`` is set,
        which only the readers that show the user what they rejected use.
        """
        retained = retained_region_sql(include_rejected=include_rejected, include_parts=include_parts)
        link = f", {part_parent_sql('detections')} AS part_of" if include_parts else ""
        q = f"SELECT *{link} FROM detections WHERE photo_id = ? AND {retained}"
        params = [photo_id, min_conf]
        if detector_model is not None:
            q += " AND detector_model = ?"
            params.append(detector_model)
        # The same ordering drives masks, crop previews, and bulk payloads
        # (``repositories.subject_order``): the photo's primary subject first.
        from repositories.subject_order import primary_order_sql
        q += " ORDER BY " + primary_order_sql(floor=min_conf)
        return self.conn.execute(q, params).fetchall()

    def get_for_photos(
        self, photo_ids: Iterable[int], min_conf: float, detector_model: str | None = None,
        *, include_rejected: bool = False,
    ) -> dict[int, list[dict[str, Any]]]:
        """Return ``{photo_id: [det_dict, ...]}``; see ``Database.get_detections_for_photos``.

        Rejected regions (``subject_verdict``) are left out unless
        ``include_rejected`` is set; see :meth:`get`.
        """
        # Dedup-preserving-order: same id appearing in two chunks would
        # cause setdefault(...).append(...) below to emit each row twice.
        photo_ids = list(dict.fromkeys(photo_ids))
        result = {}
        for chunk in self._chunks(photo_ids):
            placeholders = ",".join("?" for _ in chunk)
            q = (
                f"SELECT id, photo_id, box_x, box_y, box_w, box_h, "
                f"       detector_confidence, category, detector_model, kept_subject "
                f"FROM detections "
                f"WHERE photo_id IN ({placeholders}) "
                f"  AND {retained_region_sql(include_rejected=include_rejected)}"
            )
            params = [*chunk, min_conf]
            if detector_model is not None:
                q += " AND detector_model = ?"
                params.append(detector_model)
            from repositories.subject_order import primary_order_sql
            q += " ORDER BY photo_id, " + primary_order_sql(floor=min_conf)
            rows = self.conn.execute(q, params).fetchall()
            for r in rows:
                result.setdefault(r["photo_id"], []).append({
                    "id": r["id"],
                    "x": r["box_x"],
                    "y": r["box_y"],
                    "w": r["box_w"],
                    "h": r["box_h"],
                    "confidence": r["detector_confidence"],
                    "category": r["category"],
                    "detector_model": r["detector_model"],
                    "kept_subject": r["kept_subject"],
                })
        return result

    def get_predictions(
        self,
        detection_id: int,
        min_classifier_conf: float,
        classifier_model: str | None = None,
        labels_fingerprint: str | None = None,
    ) -> list[sqlite3.Row]:
        """Return a detection's cached predictions at or above the floor, best first."""
        q = ("SELECT * FROM predictions WHERE detection_id = ? "
             "AND confidence >= ?")
        params = [detection_id, min_classifier_conf]
        if classifier_model is not None:
            q += " AND classifier_model = ?"
            params.append(classifier_model)
        if labels_fingerprint is not None:
            q += " AND labels_fingerprint = ?"
            params.append(labels_fingerprint)
        q += " ORDER BY confidence DESC"
        return self.conn.execute(q, params).fetchall()

    def photo_ids_with_detections(self, photo_ids: Collection[int], detector_model: str) -> set[int]:
        """Return scoped photos with any stored region from this detector."""
        found = set()
        for chunk in self._chunks(list(photo_ids)):
            rows = self.conn.execute(
                f"""SELECT DISTINCT photo_id FROM detections
                    WHERE detector_model = ? AND photo_id IN ({','.join('?' * len(chunk))})""",
                [detector_model, *chunk],
            )
            found.update(row["photo_id"] for row in rows)
        return found

    def largest_animal_sizes(self, photo_ids: Collection[int]) -> dict[int, float]:
        """How much of the frame each photo's largest animal box fills, weighted by its confidence.

        A box around nearly the whole frame says nothing about the animal's
        size, so it does not count. A photo without another box is left out.
        """
        return dict(self.conn.execute(
            """SELECT photo_id, MAX(box_w * box_h * detector_confidence) FROM detections
               WHERE photo_id IN (SELECT value FROM json_each(?)) AND category = 'animal'
                 AND detector_model != 'full-image' AND subject_verdict IS NULL AND box_w * box_h < 0.9
               GROUP BY photo_id""", (json.dumps(list(photo_ids)),),
        ).fetchall())

    def subject_group_counts(self, photo_ids: Collection[int], min_conf: float) -> dict[str, int]:
        """Split ``photo_ids`` into three disjoint groups by the regions each photo retains.

        A region is retained when its ``detector_confidence`` is at or above
        ``min_conf`` and no reviewer rejected it (``subject_verdict``), the
        rule every floor read applies. The whole-frame anchor
        (``full-image``) stands in for a photo with no usable region, so it
        is not one. A region with no category is an animal region, as the
        classify paths read it.

        ``with_animal``: photos with at least one retained animal region
        (a person or vehicle region the classifier kept reads ``animal``).
        ``person_or_vehicle_only``: photos whose retained regions are all
        people or vehicles. ``nothing_detected``: photos with no retained
        region, whether the detector found nothing or only regions below
        ``min_conf``. The three add up to the number of distinct ids given.
        """
        ids = list(dict.fromkeys(photo_ids))
        with_animal = with_region = 0
        for chunk in self._chunks(ids):
            row = self.conn.execute(
                f"""SELECT COALESCE(SUM(has_animal), 0) AS with_animal,
                           COUNT(*) AS with_region
                    FROM (
                        SELECT MAX(COALESCE(category, 'animal') = 'animal') AS has_animal
                        FROM detections
                        WHERE photo_id IN ({','.join('?' * len(chunk))})
                          AND {retained_region_sql()}
                          AND (detector_model IS NULL OR detector_model != 'full-image')
                        GROUP BY photo_id
                    )""",
                [*chunk, min_conf],
            ).fetchone()
            with_animal += row["with_animal"]
            with_region += row["with_region"]
        return {
            "with_animal": with_animal,
            "person_or_vehicle_only": with_region - with_animal,
            "nothing_detected": len(ids) - with_region,
        }

    def get_ids_for_photos(
        self, photo_ids: Collection[int], *, exclude_model: str | None = None,
    ) -> dict[int, set[int]]:
        """Return ``{photo_id: set(detection_id, ...)}`` for the given photo IDs.

        The detections table is global (no workspace_id). Used to snapshot
        pre-run detection IDs so that a reclassify pass can delete only the
        *stale* rows after fresh ones have been inserted, avoiding the
        cascade-delete that would destroy other-model predictions.

        No threshold filter: the caller needs to see every existing row,
        including low-confidence ones, so they can all be cleaned up.
        ``exclude_model`` keeps non-detector regions out of a reclassify snapshot.

        IDs are queried in chunks of at most 900 to stay safely under
        SQLite's default bound-parameter limit (SQLITE_LIMIT_VARIABLE_NUMBER,
        typically 999 in production builds).
        """
        if not photo_ids:
            return {}
        result: dict = {}
        ids = list(photo_ids)
        _CHUNK = 900
        for i in range(0, len(ids), _CHUNK):
            chunk = ids[i : i + _CHUNK]
            placeholders = ",".join("?" * len(chunk))
            rows = self.conn.execute(
                f"SELECT id, photo_id FROM detections "
                f"WHERE photo_id IN ({placeholders})"
                + (" AND (detector_model IS NULL OR detector_model != ?)" if exclude_model is not None else ""),
                (*chunk, exclude_model) if exclude_model is not None else tuple(chunk),
            ).fetchall()
            for row in rows:
                result.setdefault(row["photo_id"], set()).add(row["id"])
        return result

    def runtime_fingerprints_for_photos(self, photo_ids: Sequence[int]) -> set[str | None]:
        """The distinct ``runtime_fingerprint`` values (None included) of the
        detections on ``photo_ids``. One query; the caller chunks the ids."""
        placeholders = ",".join("?" * len(photo_ids))
        rows = self.conn.execute(
            f"SELECT DISTINCT runtime_fingerprint "
            f"FROM detections "
            f"WHERE photo_id IN ({placeholders})",
            list(photo_ids),
        ).fetchall()
        return {row["runtime_fingerprint"] for row in rows}

    def part_parents(self, photo_ids: Iterable[int]) -> dict[int, int]:
        """Map probable part box IDs to their animal for inspection and fresh detector runs."""
        result = {}
        for chunk in self._chunks(photo_ids):
            rows = self.conn.execute(
                f"SELECT d.id, {part_parent_sql('d')} AS parent FROM detections d "
                f"WHERE d.photo_id IN ({','.join('?' * len(chunk))})", chunk,
            )
            result.update((row["id"], row["parent"]) for row in rows if row["parent"] is not None)
        return result

    def kept_ids(self, photo_id: int) -> set[int]:
        """The ids of a photo's regions kept as subjects (``kept_subject``).

        A region the reviewer rejected is never among them."""
        return {
            row["id"] for row in self.conn.execute(
                "SELECT id FROM detections WHERE photo_id = ? AND kept_subject = 1",
                (photo_id,),
            )
        }

    def confidence_summary(self, photo_ids: Iterable[int]) -> list[sqlite3.Row]:
        """Rows (``photo_id``, ``max_conf``, ``n``, ``kept``) for the photos with detections.

        ``max_conf`` is the highest ``detector_confidence``, ``n`` the
        number of detection rows and ``kept`` whether one of them is kept
        as a subject, over every model; photos without a detection have no
        row. One statement per chunk.
        """
        rows = []
        for chunk in self._chunks(photo_ids):
            placeholders = ",".join("?" for _ in chunk)
            rows.extend(self.conn.execute(
                f"""SELECT photo_id,
                           MAX(detector_confidence) AS max_conf,
                           COUNT(*) AS n,
                           MAX(kept_subject) AS kept
                    FROM detections WHERE photo_id IN ({placeholders})
                    GROUP BY photo_id""",
                chunk,
            ).fetchall())
        return rows

    # -- subject verdicts ---------------------------------------------------

    def row(self, detection_id: int) -> sqlite3.Row | None:
        """One detection by id, rejected or not; None when it does not exist."""
        return self.conn.execute(
            "SELECT * FROM detections WHERE id = ?", (detection_id,)
        ).fetchone()

    def set_subject_verdict(self, detection_id: int, verdict: str | None) -> None:
        """Record the reviewer's verdict on a region (no commit).

        ``verdict`` is ``'not_animal'`` to reject the box as background, or
        None to retain it again. The column is the reviewer's, not the
        detector's: the content-addressed upsert never writes it.
        """
        self.conn.execute(
            "UPDATE detections SET subject_verdict = ? WHERE id = ?",
            (verdict, detection_id),
        )
        # A rejected region is not kept; a restored one is kept again when a
        # check recognized an animal in it.
        CandidateSubjectRepository(self.conn).sync_kept(detection_id)

    def subject_exposure_ev(self, detection_id: int) -> float | None:
        """The subject analysis's ``exposure_ev`` for one detection, or None if unanalysed."""
        row = self.conn.execute(
            "SELECT exposure_ev FROM detection_subjects WHERE detection_id=?",
            (detection_id,),
        ).fetchone()
        return row["exposure_ev"] if row else None

    # -- misses -------------------------------------------------------------

    def miss_column(self, category: str) -> str:
        """Return the ``photos`` column for a miss category; ``KeyError`` if unknown."""
        return self.MISS_COLUMNS[category]

    def miss_where(self, category: str | None) -> str:
        """Return the flag predicate for ``category`` (``None`` = any miss)."""
        if category is None:
            where = (
                "p.miss_no_subject=1 OR p.miss_clipped=1 OR p.miss_oof=1"
            )
        else:
            col = self.miss_column(category)
            where = f"p.{col}=1"
        return where

    def miss_coverage(
        self, workspace_id: int, since: str | None, scope_clause: str, scope_params: Sequence[Any],
    ) -> dict[str, int | bool]:
        """Count eligible photos once, including those with no miss flags.

        A pipeline deep link only covers photos checked during that run.
        An empty result may still have rejected or out-of-scope photos.
        """
        window = " AND p.miss_computed_at >= ?" if since else ""
        row = self.conn.execute(
            "SELECT COUNT(*), COUNT(p.miss_computed_at), "
            "EXISTS(SELECT 1 FROM photo_workspace_visibility WHERE workspace_id = ?) "
            "FROM photos p JOIN photo_workspace_visibility wf ON wf.photo_id = p.id "
            "WHERE wf.workspace_id = ? AND (p.flag IS NULL OR p.flag != 'rejected') "
            f"{window} {scope_clause}",
            (workspace_id, workspace_id, *((since,) if since else ()), *scope_params),
        ).fetchone()
        return {"total": row[0], "checked": row[1], "empty_workspace": not row[2]}

    def list_miss_photos(
        self,
        workspace_id: int,
        where: str,
        since: str | None,
        scope_clause: str,
        scope_params: Sequence[Any],
    ) -> list[dict[str, Any]]:
        """Return the library's non-rejected photos matching ``where``, newest first."""
        params = [workspace_id]
        if since:
            where = f"({where}) AND p.miss_computed_at >= ?"
            params.append(since)
        params.extend(scope_params)

        rows = self.conn.execute(
            f"SELECT p.id, p.folder_id, p.filename, p.companion_path, "
            f"       p.timestamp, p.burst_id, "
            f"       p.subject_size, p.crop_complete, "
            f"       p.subject_tenengrad, p.bg_tenengrad, "
            f"       p.miss_no_subject, p.miss_clipped, p.miss_oof, "
            f"       p.miss_computed_at, p.flag "
            f"FROM photos p "
            f"JOIN photo_workspace_visibility wf ON wf.photo_id = p.id "
            f"WHERE wf.workspace_id = ? "
            f"  AND ({where}) "
            f"  AND (p.flag IS NULL OR p.flag != 'rejected') "
            f"  {scope_clause} "
            f"ORDER BY p.timestamp DESC",
            params,
        ).fetchall()
        return [dict(r) for r in rows]

    def workspace_miss_rows(
        self, workspace_id: int, detector_confidence: float,
    ) -> list[sqlite3.Row]:
        """Every photo ``workspace_id`` can see, with the inputs a miss
        derivation reads: the stored miss flags and quality signals, the best
        animal detection at or above ``detector_confidence``
        (``detection_conf``), whether a retained animal region is kept
        (``kept_subject``) and the best current-label-set prediction (``max_prediction_conf``).
        The classifier override deliberately includes below-floor boxes and
        full-image predictions so strong species evidence can rescue a miss.
        """
        return self.conn.execute(
            "SELECT p.id, p.folder_id, p.filename, p.companion_path, "
            "       p.timestamp, p.burst_id, "
            "       p.subject_size, p.crop_complete, "
            "       p.subject_tenengrad, p.bg_tenengrad, "
            "       p.miss_no_subject, p.miss_clipped, p.miss_oof, "
            "       p.miss_computed_at, p.flag, "
            "       (SELECT MAX(d.detector_confidence) FROM detections d "
            "        WHERE d.photo_id = p.id "
            "          AND (d.detector_model IS NULL "
            "               OR d.detector_model != 'full-image') "
            "          AND COALESCE(d.category, 'animal') = 'animal' "
            f"          AND {retained_region_sql('d')}) "
            "         AS detection_conf, "
            "       EXISTS (SELECT 1 FROM detections k "
            "                WHERE k.photo_id = p.id AND k.kept_subject = 1 "
            "                  AND k.detector_model != 'full-image' "
            "                  AND COALESCE(k.category, 'animal') = 'animal' "
            "                  AND k.subject_verdict IS NULL) AS kept_subject, "
            "       (SELECT MAX(pr.confidence) FROM predictions pr "
            "        JOIN detections d2 ON d2.id = pr.detection_id "
            "        WHERE d2.photo_id = p.id "
            "          AND pr.labels_fingerprint = ("
            "              SELECT pr2.labels_fingerprint FROM predictions pr2 "
            "              WHERE pr2.detection_id = pr.detection_id "
            "                AND pr2.classifier_model = pr.classifier_model "
            "              ORDER BY pr2.created_at DESC, pr2.id DESC LIMIT 1)) "
            "         AS max_prediction_conf "
            "FROM photos p "
            "JOIN photo_workspace_visibility wf ON wf.photo_id = p.id "
            "WHERE wf.workspace_id = ?",
            (detector_confidence, workspace_id),
        ).fetchall()

    def miss_detection_rows(self, photo_ids: Sequence[int], min_conf: float) -> list[sqlite3.Row]:
        """The animal, non-full-image detections of ``photo_ids`` (one chunk)
        the reviewer has not rejected, each photo's rows primary first:
        ``photo_id``, the box, ``detector_confidence`` and ``kept_subject``.
        Rows below ``min_conf`` are included; callers leave them out with
        ``retained_regions.clears_floor``, and they never decide the order. A rejected region is neither a
        photo's subject box nor its best below-floor candidate."""
        from repositories.subject_order import primary_order_sql

        placeholders = ",".join("?" * len(photo_ids))
        return self.conn.execute(
            f"SELECT photo_id, box_x, box_y, box_w, box_h, "
            f"       detector_confidence, kept_subject "
            f"FROM detections "
            f"WHERE photo_id IN ({placeholders}) "
            f"  AND (detector_model IS NULL OR detector_model != 'full-image') "
            f"  AND COALESCE(category, 'animal') = 'animal' "
            f"  AND subject_verdict IS NULL AND {part_parent_sql('detections')} IS NULL "
            f"ORDER BY photo_id, {primary_order_sql(floor=min_conf)}",
            photo_ids,
        ).fetchall()

    def write_miss_flags(
        self, updates: Iterable[tuple[int, int, int, str, int]],
    ) -> None:
        """Store ``(miss_no_subject, miss_clipped, miss_oof, miss_computed_at,
        photo_id)`` for each photo, in the caller's transaction."""
        self.conn.executemany(
            "UPDATE photos SET miss_no_subject=?, miss_clipped=?, miss_oof=?, "
            "miss_computed_at=? WHERE id=?",
            updates,
        )

    def attach_miss_detections(
        self, photos: list[dict[str, Any]], min_conf: float,
    ) -> list[dict[str, Any]]:
        """Add each miss photo's primary and raw-best animal detection fields."""
        import json as _json

        photo_ids = [p["id"] for p in photos]
        # Chunk to stay under SQLite's SQLITE_MAX_VARIABLE_NUMBER (default 999).
        # A workspace with thousands of flagged misses would otherwise raise
        # ``OperationalError: too many SQL variables``.
        CHUNK = 500
        primary = {}
        raw_primary = {}
        for i in range(0, len(photo_ids), CHUNK):
            chunk = photo_ids[i:i + CHUNK]
            det_rows = self.miss_detection_rows(chunk, min_conf)
            for d in det_rows:
                previous = raw_primary.get(d["photo_id"])
                if previous is None or d["detector_confidence"] > previous["detector_confidence"]:
                    raw_primary[d["photo_id"]] = d
                if clears_floor(d, min_conf):
                    primary.setdefault(d["photo_id"], d)
        for p in photos:
            d = primary.get(p["id"])
            raw = raw_primary.get(p["id"])
            p["raw_detection_conf"] = (
                raw["detector_confidence"] if raw is not None else None
            )
            p["detector_confidence_threshold"] = min_conf
            if d is not None:
                p["detection_box"] = _json.dumps({
                    "x": d["box_x"], "y": d["box_y"],
                    "w": d["box_w"], "h": d["box_h"],
                })
                p["detection_conf"] = d["detector_confidence"]
            else:
                p["detection_box"] = None
                p["detection_conf"] = None
        return photos

    def clear_miss_flag(self, photo_id: int, category: str) -> None:
        """Zero one miss column on a photo (no commit)."""
        col = self.miss_column(category)
        self.conn.execute(
            f"UPDATE photos SET {col}=0 WHERE id=?", (photo_id,)
        )

    def select_misses_to_reject(
        self,
        col: str,
        workspace_id: int,
        since: str | None,
        scope_clause: str,
        scope_params: Sequence[Any],
    ) -> list[dict[str, Any]]:
        """Select scoped non-rejected misses without changing flags or attribution."""
        params = [workspace_id]
        since_clause = ""
        if since:
            since_clause = "    AND p.miss_computed_at >= ? "
            params.append(since)
        params.extend(scope_params)
        rows = self.conn.execute(
            f"SELECT p.id, p.flag FROM photos p "
            f"JOIN photo_workspace_visibility wf ON wf.photo_id = p.id "
            f"WHERE wf.workspace_id = ? "
            f"  AND p.{col}=1 "
            f"  AND (p.flag IS NULL OR p.flag != 'rejected') "
            f"{since_clause}"
            f"{scope_clause}",
            params,
        ).fetchall()
        # Preserve NULL flag values in old_value so undo is lossless.
        # Coercing NULL to "" would make _apply_undo restore an empty
        # string instead of the original NULL, leaving rows in a
        # non-canonical state that bypasses code paths expecting
        # none/flagged/rejected (or NULL).
        return [
            {"photo_id": r["id"], "old_value": r["flag"]}
            for r in rows
        ]

    def _chunks(self, values):
        values = list(values)
        return (
            values[index:index + self.chunk_size]
            for index in range(0, len(values), self.chunk_size)
        )
