"""Persistence for suggested edits: one proposal per photo and its decision.

Owns ``edit_suggestions``. A row is ``open`` (a proposal waiting for the
user), ``none`` (Vireo looked and proposed nothing), ``accepted`` or
``dismissed``. The first two are replaced when the catalog values the
proposal was computed from change; the last two are the user's decision and
no write here replaces them. ``revision`` names one computed proposal, so a
decision can only land on the proposal the user was shown.

Catalog-wide, like ``photo_edit_recipes``: an edit belongs to the photo, so
the decision about a suggested one does too. ``signatures`` reads, in one
query, the catalog values a proposal depends on; it takes the library
because a prediction's review status is per workspace.

What stays elsewhere: deciding what to propose (``edit_suggestion_rules``),
rendering it and the accept/discard workflow (``services.edit_suggestions``).

No method here commits: the caller owns the transaction.
"""

from __future__ import annotations

import json
import sqlite3
from collections.abc import Iterable
from typing import Any

from repositories.prediction_review import prediction_review_join, prediction_review_status

#: Statuses a recompute may replace.
PENDING = ("open", "none")


def _ids_json(photo_ids: Iterable[int]) -> str:
    return json.dumps([int(photo_id) for photo_id in photo_ids])


class EditSuggestionRepository:
    def __init__(self, conn: sqlite3.Connection) -> None:
        self.conn = conn

    def get(self, photo_id: int) -> dict[str, Any] | None:
        return self.get_many([photo_id]).get(int(photo_id))

    def get_many(self, photo_ids: Iterable[int]) -> dict[int, dict[str, Any]]:
        """``{photo_id: row}`` for the photos that have a row."""
        rows = self.conn.execute(
            """SELECT s.* FROM edit_suggestions s
               WHERE s.photo_id IN (SELECT value FROM json_each(?))""",
            (_ids_json(photo_ids),),
        ).fetchall()
        return {row["photo_id"]: dict(row) for row in rows}

    def open_revisions(self) -> set[tuple[int, str]]:
        """``(photo_id, revision)`` of every proposal whose image is still needed.

        A dismissed proposal keeps its image so undoing the dismissal can show
        it again.
        """
        return {
            (row["photo_id"], row["revision"])
            for row in self.conn.execute(
                "SELECT photo_id, revision FROM edit_suggestions WHERE status IN ('open', 'dismissed')"
            )
        }

    def publish(
        self, photo_id: int, *, status: str, revision: str, fingerprint: str,
        adjustments: str = "{}", crop: str | None = None, crop_aspect: str | None = None,
        notes: str = "[]",
    ) -> bool:
        """Store a computed proposal unless the user already decided one.

        Returns False, writing nothing, when the photo's row is ``accepted``
        or ``dismissed``.
        """
        if status not in PENDING:
            raise ValueError("a computed proposal is open or none")
        cur = self.conn.execute(
            """INSERT INTO edit_suggestions
                   (photo_id, status, revision, fingerprint, adjustments, crop, crop_aspect, notes)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?)
               ON CONFLICT(photo_id) DO UPDATE SET
                   status = excluded.status, revision = excluded.revision,
                   fingerprint = excluded.fingerprint, adjustments = excluded.adjustments,
                   crop = excluded.crop, crop_aspect = excluded.crop_aspect,
                   notes = excluded.notes, updated_at = datetime('now'), decided_at = NULL
               WHERE edit_suggestions.status IN ('open', 'none')""",
            (photo_id, status, revision, fingerprint, adjustments, crop, crop_aspect, notes),
        )
        return cur.rowcount > 0

    def decide(self, photo_id: int, revision: str, status: str, decided_at: str) -> bool:
        """Turn the open proposal ``revision`` into the user's decision."""
        if status not in ("accepted", "dismissed"):
            raise ValueError("a decision is accepted or dismissed")
        cur = self.conn.execute(
            """UPDATE edit_suggestions SET status = ?, decided_at = ?
               WHERE photo_id = ? AND revision = ? AND status = 'open'""",
            (status, decided_at, photo_id, revision),
        )
        return cur.rowcount > 0

    def reopen(self, photo_id: int, revision: str, decided_at: str) -> bool:
        """Undo exactly the dismissal made at ``decided_at``."""
        cur = self.conn.execute(
            """UPDATE edit_suggestions SET status = 'open', decided_at = NULL
               WHERE photo_id = ? AND revision = ? AND status = 'dismissed' AND decided_at = ?""",
            (photo_id, revision, decided_at),
        )
        return cur.rowcount > 0

    def remove_pending(self, photo_id: int) -> None:
        """Forget a proposal that is not a decision, so it is computed again."""
        self.conn.execute(
            "DELETE FROM edit_suggestions WHERE photo_id = ? AND status IN ('open', 'none')",
            (photo_id,),
        )

    def photos_with_recipe_row(self, photo_ids: Iterable[int]) -> set[int]:
        """The photos that have a stored edit, readable or not.

        A stored recipe that no longer validates reads back as no edit, so
        only the row's existence says the photo must not get another one.
        """
        return {
            row[0] for row in self.conn.execute(
                """SELECT photo_id FROM photo_edit_recipes
                   WHERE photo_id IN (SELECT value FROM json_each(?))""",
                (_ids_json(photo_ids),),
            )
        }

    def photo_states(self, photo_ids: Iterable[int], workspace_id: int) -> dict[int, dict[str, Any]]:
        """``{photo_id: {"flag": ...}}`` for the photos the library shows."""
        rows = self.conn.execute(
            """SELECT p.id, p.flag FROM photos p
               JOIN photo_workspace_visibility wf ON wf.photo_id = p.id AND wf.workspace_id = ?
               WHERE p.id IN (SELECT value FROM json_each(?))""",
            (workspace_id, _ids_json(photo_ids)),
        ).fetchall()
        return {row["id"]: {"flag": row["flag"]} for row in rows}

    def class_evidence(self, photo_id: int, prediction_id: int | None) -> tuple[str | None, str | None]:
        """``(confirmed class, predicted class)`` for a photo with one species.

        The first is the class-rank ancestor of the photo's species keyword;
        the second is the class the classifier gave ``prediction_id``. Either
        is None when the catalog does not record it.
        """
        confirmed = self.conn.execute(
            """WITH RECURSIVE up(id, parent_id, rank, name, depth) AS (
                   SELECT t.id, t.parent_id, t.rank, t.name, 0
                   FROM photo_keywords pk
                   JOIN keywords k ON k.id = pk.keyword_id
                   JOIN taxa t ON t.id = k.taxon_id
                   WHERE pk.photo_id = ? AND (k.is_species = 1 OR k.type = 'taxonomy')
                     AND t.rank = 'species'
                   UNION ALL
                   SELECT t.id, t.parent_id, t.rank, t.name, up.depth + 1
                   FROM up JOIN taxa t ON t.id = up.parent_id
                   WHERE up.depth < 12
               )
               SELECT name FROM up WHERE rank = 'class' LIMIT 1""",
            (photo_id,),
        ).fetchone()
        predicted = None
        if prediction_id is not None:
            predicted = self.conn.execute(
                "SELECT taxonomy_class FROM predictions WHERE id = ?", (prediction_id,)
            ).fetchone()
        return (confirmed[0] if confirmed else None, predicted[0] if predicted else None)

    def signatures(
        self, photo_ids: Iterable[int], workspace_id: int, *, publication: bool = False,
        cached_copy: bool = True,
    ) -> dict[int, str]:
        """One string per photo holding every catalog value a proposal reads.

        The source file's recorded size and time, the files a decode can fall
        back to, the frame and camera, the camera's recorded focus area, the
        active mask, every detector region with its verdict, the chosen
        subject, the species keywords and the taxon each is linked to, each
        region's predictions (species, confidence, class and review status in
        ``workspace_id``) and each classifier run's match and background
        scores, which decide whether a region is trusted as the animal, and
        each region's focus evidence (AF point, sharpness and burst
        continuity), which orders the regions and so picks the main subject.
        It reads no file, so it is safe on a page load with the originals
        offline. A change it does not need (a new low-confidence region) also
        changes it; that costs one recompute and never keeps a stale proposal.
        ``cached_copy=False`` leaves out the working copy.
        """
        # Keep the original publication signature for ordinary regions. A
        # reviewer keep must still change it, including below the usual floor.
        region = """json_array(d.id, d.category, d.detector_model, d.detector_confidence,
                              d.subject_verdict, d.kept_subject, d.box_x, d.box_y, d.box_w, d.box_h)"""
        if publication:
            region = f"""CASE WHEN d.kept_subject THEN {region} ELSE
                         json_array(d.id, d.category, d.detector_model, d.detector_confidence,
                                    d.subject_verdict, d.box_x, d.box_y, d.box_w, d.box_h) END"""
        working_copy = "p.working_copy_path" if cached_copy else "NULL"
        rows = self.conn.execute(
            f"""SELECT p.id,
                   json_array(p.file_size, p.file_mtime, {working_copy}, p.companion_path,
                              p.width, p.height, p.camera_make, p.camera_model, p.iso,
                              p.active_mask_variant, p.mask_path, p.flag = 'rejected') AS photo,
                   vireo_focus_area(p.exif_data) AS camera_focus,
                   (SELECT detection_id FROM photo_subject_choices c WHERE c.photo_id = p.id) AS choice,
                   (SELECT json_group_array({region})
                    FROM (SELECT * FROM detections WHERE photo_id = p.id ORDER BY id) d) AS regions,
                   (SELECT json_group_array(json_array(pk.keyword_id, pk.taxon_id))
                    FROM (SELECT pk.keyword_id, k.taxon_id FROM photo_keywords pk
                          JOIN keywords k ON k.id = pk.keyword_id
                          WHERE pk.photo_id = p.id AND (k.is_species = 1 OR k.type = 'taxonomy')
                          ORDER BY pk.keyword_id) pk) AS species,
                   (SELECT json_group_array(json_array(
                               pr.id, pr.status, pr.species, pr.confidence, pr.taxonomy_class))
                    FROM (SELECT pr.id, {prediction_review_status()} AS status,
                                 pr.species, pr.confidence, pr.taxonomy_class
                          FROM detections d
                          JOIN predictions pr ON pr.detection_id = d.id
                          {prediction_review_join('pr')}
                          WHERE d.photo_id = p.id ORDER BY pr.id) pr) AS predictions,
                   (SELECT json_group_array(json_array(
                               m.detection_id, m.classifier_model, m.labels_fingerprint,
                               m.max_match_score, m.background_score, m.score_kind))
                    FROM (SELECT m.* FROM detections d
                          JOIN classifier_match_scores m ON m.detection_id = d.id
                          WHERE d.photo_id = p.id
                          ORDER BY m.detection_id, m.classifier_model, m.labels_fingerprint) m) AS matches,
                   (SELECT json_group_array(json_array(f.detection_id, f.af, f.sharp, f.continuity))
                    FROM (SELECT sf.* FROM detections d
                          JOIN subject_focus sf ON sf.detection_id = d.id
                          WHERE d.photo_id = p.id
                          ORDER BY sf.detection_id) f) AS focus
               FROM photos p
               WHERE p.id IN (SELECT value FROM json_each(?))""",
            (workspace_id, _ids_json(photo_ids)),
        ).fetchall()
        return {
            row["id"]: json.dumps(
                [row["photo"], row["choice"], row["regions"], row["species"], row["predictions"],
                 row["matches"], row["focus"], row["camera_focus"]],
            )
            for row in rows
        }
