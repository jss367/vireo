"""Persistence for classifier predictions and their per-workspace review state.

This module owns the SQL behind the predictions domain:

- prediction rows (``predictions``): ``add`` (normalize-on-write, INSERT OR
  IGNORE re-use, fingerprint and match-score backfill, refreshed outputs),
  ``retain_candidates``, ``clear`` (with the companion
  ``classifier_match_scores`` and ``classifier_runs`` deletes), and the
  reads Review, Browse, the pipeline and iNat use (``get_rows``,
  ``get_group``, ``get_states``, ``get_top_for_photo``,
  ``get_top_confidences``, ``get_for_photo``, ``get_existing_photo_ids``,
  the Pipeline inspector's ``inspector_rows_for_photo``), and the
  Highlights confirm/relabel read of each photo's top unrejected prediction
  (``top_unrejected_by_photo``);
- per-workspace review state (``prediction_review``): status updates, burst
  grouping metadata (``update_group_info`` / ``clear_group_info`` /
  ``ungroup``), the auto-match reconciliation, the raw
  ``get_review_status`` / ``set_review_status`` pair, the legacy
  mixed-species burst repair, and ``accept_subject_species``' target and
  agreeing-row reads (``subject_accept_target``,
  ``pending_current_on_detection``);
- the prediction-decision reads: the status, supersession, workspace,
  scope-sibling and burst-member checks the decision routes in
  ``web/predictions.py`` and ``services/prediction_decisions`` run under
  ``BEGIN IMMEDIATE`` (``get_decision_row`` through
  ``burst_group_members``). The three single-row reads of a decision's target (reject, batch reject, mark
  reviewed) share ``get_decision_row``, which selects the union of their
  columns.

- the classify job's two statements (``replace_row``, the ``INSERT OR
  REPLACE`` of one classifier output, and ``id_for_key``, which
  ``_existing_prediction_id`` shares).

Callers reach these through the ``db.predictions`` accessor, which builds a
fresh repository per access. The repository takes its connection and the
workspace resolver (``Database._ws_id``), resolved lazily at exactly the
points each method needs it. It builds the rules engine (a
``CollectionRepository``) on the same connection, and evaluates
prediction-field rules per row with ``repositories.prediction_rules``.

The review-decision writers here (``update_status``,
``update_status_by_photo``, ``ungroup``, ``set_review_status``) are reached
only through ``services.review_decisions``, the single entry point
``test_route_contract`` keys the decision lock to. That service also holds
``accept_subject_species``, which composes this repository's
``subject_accept_target`` and ``pending_current_on_detection`` reads with
``accept_prediction``; ``accept_prediction`` itself lives in
``repositories/keyword_provenance.py`` beside the ``photo_keywords``
writers it tags through. A structural test fails if this module ever
references ``tag_photo``.

No writer here commits. The prediction-decision unit of work owns the
review-decision writes, and the classify job owns its classifier-output
writes (``add``, ``retain_candidates``, ``reconcile_match_review_state``,
``clear``, ``update_group_info``, ``clear_group_info``), one unit per photo
or burst group.
"""

from typing import Any

from keyword_normalization import normalize_keyword_display
from repositories import chunks
from repositories.collections import CollectionRepository
from repositories.effective_config import active_effective_config
from repositories.location_picks import (
    displaced_columns,
    location_pick_join,
    location_pick_order,
    picks_in_force,
)
from repositories.photo_sql import TOP_PREDICTION_CONFIDENCE_EXPR
from repositories.photo_visibility import photo_visible_in_workspace_sql
from repositories.prediction_review import (
    AUTO_MATCH_REVIEW_MARKER,
    CLASSIFIER_MATCH_SCORE_JOIN,
    prediction_review_join,
    prediction_review_status,
)
from repositories.prediction_rules import (
    DECIDED_PREDICTION_STATUSES,
    filter_prediction_rows_by_rules,
    relax_negated_prediction_leaves,
)
from repositories.retained_regions import retained_region_sql
from repositories.subject_order import chosen_subject_sql, subject_rank_sql
from settings_source import config_value
from species_memberships import subject_evidence_order


class DeferredIdentificationError(ValueError):
    """An acceptance would confirm a subject whose evidence was deferred."""


class PredictionRepository:
    def __init__(self, conn, resolve_workspace_id):
        self.conn = conn
        self._resolve_workspace_id = resolve_workspace_id

    @property
    def workspace_id(self):
        """The active workspace id, resolved at each read (raises if none)."""
        return self._resolve_workspace_id()

    def _collections(self):
        """The rules engine, on this connection and workspace."""
        return CollectionRepository(self.conn, self._resolve_workspace_id)

    def effective_config(self):
        """The global settings with the active workspace's overrides applied."""
        return active_effective_config(self.conn, self._resolve_workspace_id)

    def legacy_detection_folders(self) -> list[dict[str, Any]]:
        """Visible folders with evidence of pre-raw-storage detector output.

        Legacy detector runs/rows count even if classification never produced
        predictions. Sentinel predictions cover older catalogs without run
        metadata. Confidence and review filters must not hide affected photos.
        A consistent identified MegaDetector run proves raw boxes were stored,
        including empty scenes. Old classifier rows can survive that run's
        content-addressed detection upsert and must not keep the nudge alive.
        """
        return [dict(row) for row in self.conn.execute("""
            SELECT f.id, f.path, COUNT(*) AS photo_count
            FROM photos p
            JOIN folders f ON f.id = p.folder_id
            JOIN photo_workspace_visibility v ON v.photo_id = p.id
            WHERE v.workspace_id = ? AND NOT EXISTS (
                SELECT 1 FROM detector_runs dr
                WHERE dr.photo_id = p.id AND dr.detector_model = 'megadetector-v6'
                  AND dr.runtime_fingerprint != 'legacy'
                  AND (dr.box_count = 0 OR EXISTS (
                      SELECT 1 FROM detections raw_d
                      WHERE raw_d.photo_id = dr.photo_id
                        AND raw_d.detector_model = dr.detector_model
                        AND raw_d.runtime_fingerprint = dr.runtime_fingerprint
                  ))
            ) AND (
                EXISTS (
                    SELECT 1 FROM detector_runs dr
                    WHERE dr.photo_id = p.id AND dr.detector_model = 'megadetector-v6'
                      AND dr.runtime_fingerprint = 'legacy'
                ) OR EXISTS (
                    SELECT 1 FROM detections d
                    WHERE d.photo_id = p.id AND (
                        (d.detector_model = 'megadetector-v6' AND d.runtime_fingerprint = 'legacy')
                        OR EXISTS (
                            SELECT 1 FROM predictions pr
                            WHERE pr.detection_id = d.id AND pr.labels_fingerprint = 'legacy'
                        )
                    )
                )
            )
            GROUP BY f.id, f.path
            ORDER BY f.path, f.id
        """, (self.workspace_id,)).fetchall()]

    @staticmethod
    def _normalized_species(species):
        """``species`` in keyword-storage form, as every prediction stores it."""
        # Fold the species into keyword-storage form so a curly-apostrophe
        # label file (`Swinhoe’s White-eye`) cannot re-mint a predictions row
        # that fails to match its accepted ASCII keyword (`Swinhoe's
        # white-eye`) under exact and COLLATE NOCASE joins. Doing it here
        # rather than only in the classify_job helpers covers every caller —
        # `_store_pending_detection_prediction`, `_store_match_prediction`,
        # and any future write path — so the invariant that keyword-side and
        # prediction-side spellings agree can't drift by adding a new caller
        # that forgot to normalize. Idempotent on already-folded strings.
        if species is not None:
            normalized_species = normalize_keyword_display(species)
            if normalized_species:
                species = normalized_species
        return species

    def _insert_prediction(
        self, detection_id, model, labels_fingerprint, labels_fingerprint_full,
        species, confidence, category, tax, match_score,
    ):
        """``INSERT OR IGNORE`` the raw classifier output; return the cursor."""
        return self.conn.execute(
            """INSERT OR IGNORE INTO predictions
               (detection_id, classifier_model, labels_fingerprint,
                labels_fingerprint_full,
                species, confidence, category,
                taxonomy_kingdom, taxonomy_phylum, taxonomy_class,
                taxonomy_order, taxonomy_family, taxonomy_genus, scientific_name,
                source_taxon_id, match_score)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
            (
                detection_id,
                model,
                labels_fingerprint,
                labels_fingerprint_full,
                species,
                confidence,
                category,
                tax.get("kingdom"),
                tax.get("phylum"),
                tax.get("class"),
                tax.get("order"),
                tax.get("family"),
                tax.get("genus"),
                tax.get("scientific_name"),
                tax.get("taxon_id"),
                match_score,
            ),
        )

    def _existing_prediction_id(
        self, detection_id, model, labels_fingerprint, labels_fingerprint_full,
        species, confidence, category, tax, match_score, refresh_output,
        from_fresh_inference,
    ):
        """The id of the row the ignored insert collided with, refreshed.

        Returns ``None`` when no such row exists.
        """
        pred_id = self.id_for_key(detection_id, model, labels_fingerprint, species)
        if pred_id is not None and refresh_output:
            self.conn.execute(
                """UPDATE predictions SET confidence=?, category=?,
                       taxonomy_kingdom=?, taxonomy_phylum=?, taxonomy_class=?,
                       taxonomy_order=?, taxonomy_family=?, taxonomy_genus=?,
                       scientific_name=?, source_taxon_id=?, match_score=?
                       WHERE id=?""",
                (confidence, category, tax.get("kingdom"), tax.get("phylum"),
                 tax.get("class"), tax.get("order"), tax.get("family"),
                 tax.get("genus"), tax.get("scientific_name"), tax.get("taxon_id"),
                 match_score, pred_id),
            )
        if pred_id is not None and labels_fingerprint_full is not None:
            self.conn.execute(
                """UPDATE predictions
                       SET labels_fingerprint_full = ?
                       WHERE id = ? AND labels_fingerprint_full IS NULL""",
                (labels_fingerprint_full, pred_id),
            )
        # Who wins depends on where the incoming score came from, so the
        # caller has to say (``from_fresh_inference``):
        #
        #   fresh inference  -> overwrite. The model just ran on this
        #     detection and this is what it measured.
        #   anything else    -> fill the gap only, like the fingerprint
        #     above. Cache materialization and enrichment backfills are
        #     replaying a recorded value, and a real local measurement
        #     should not be churned by a later import; it also keeps the
        #     column stable for a calibration pass that already read it.
        #
        # The unique key is NOT grounds to keep the stored value. A
        # non-reclassify pass re-runs inference whenever the existing
        # ``classifier_runs`` row has a different runtime fingerprint
        # (new weights under the same model name, different runtime), and
        # the runtime fingerprint is not part of
        # (detection, model, list, species). So the same key genuinely can
        # produce a materially different score, and keeping the old one
        # would leave the Pipeline Inspector showing a per-candidate score
        # from the previous runtime next to the run-level summary
        # ``record_classifier_match_score`` just wrote for the new one —
        # two contradictory facts on one surface.
        if pred_id is not None and match_score is not None:
            if from_fresh_inference:
                self.conn.execute(
                    "UPDATE predictions SET match_score = ? WHERE id = ?",
                    (match_score, pred_id),
                )
            else:
                self.conn.execute(
                    """UPDATE predictions
                           SET match_score = ?
                           WHERE id = ? AND match_score IS NULL""",
                    (match_score, pred_id),
                )
        return pred_id

    def _write_review_state(
        self, pred_id, status, group_id, vote_count, total_votes, individual,
        preserve_manual_review, refresh_output,
    ):
        """Upsert the active workspace's review row for a stored prediction.

        Leaves an existing manual decision alone unless ``refresh_output``
        recomputes its burst membership.
        """
        # Write workspace-scoped review state only when the caller actually
        # supplied something beyond the defaults. Keeping pending rows out of
        # prediction_review is intentional: absence == pending. A refreshed
        # candidate must also clear an earlier automatic alternative status.
        has_review_state = (
            refresh_output
            or status != "pending"
            or group_id is not None
            or vote_count is not None
            or total_votes is not None
            or individual is not None
        )
        if not has_review_state:
            return
        ws_id = self.workspace_id
        if preserve_manual_review or refresh_output:
            review = self.conn.execute(
                """SELECT status, individual FROM prediction_review
                       WHERE prediction_id = ? AND workspace_id = ?""",
                (pred_id, ws_id),
            ).fetchone()
            if (
                review is not None
                and review["status"] in {"accepted", "rejected"}
                and review["individual"] != AUTO_MATCH_REVIEW_MARKER
            ):
                if refresh_output:
                    # Review decisions survive reinference, but burst
                    # membership is recomputed for the active workspace.
                    self.conn.execute(
                        """UPDATE prediction_review SET group_id=?, vote_count=?,
                               total_votes=?, individual=?
                               WHERE prediction_id=? AND workspace_id=?""",
                        (group_id, vote_count, total_votes,
                         None if individual == AUTO_MATCH_REVIEW_MARKER else individual,
                         pred_id, ws_id),
                    )
                return
        metadata_updates = ", ".join(
            f"{field} = excluded.{field}" if refresh_output
            else f"{field} = COALESCE(excluded.{field}, {field})"
            for field in ("individual", "group_id", "vote_count", "total_votes")
        )
        self.conn.execute(
            f"""INSERT INTO prediction_review
                     (prediction_id, workspace_id, status, reviewed_at,
                      individual, group_id, vote_count, total_votes)
                   VALUES (?, ?, ?, datetime('now'), ?, ?, ?, ?)
                   ON CONFLICT(prediction_id, workspace_id)
                   DO UPDATE SET status      = excluded.status,
                                 reviewed_at = excluded.reviewed_at,
                                 {metadata_updates}""",
            (pred_id, ws_id, status, individual, group_id,
             vote_count, total_votes),
        )

    def add(
        self,
        detection_id,
        species,
        confidence,
        model,
        category="new",
        status="pending",
        group_id=None,
        vote_count=None,
        total_votes=None,
        individual=None,
        taxonomy=None,
        labels_fingerprint="legacy",
        labels_fingerprint_full=None,
        preserve_manual_review=False,
        match_score=None,
        from_fresh_inference=False,
        refresh_output=False,
    ):
        """Store a classification prediction for a detection.

        Uses INSERT OR IGNORE so re-running classification doesn't destroy
        existing predictions that the user may have already reviewed.
        Use clear_predictions() first if you want a fresh start.

        The `predictions` table stores only the raw, workspace-independent
        classifier output (species, confidence, classifier_model, taxonomy).
        Per-workspace review state (status, group_id, vote_count, individual)
        is written to ``prediction_review`` for the active workspace when the
        caller passes a non-default value.

        Args:
            detection_id: the detection ID (from detections table)
            taxonomy: optional dict with keys kingdom, phylum, class, order,
                      family, genus, scientific_name from taxonomy lookup
            labels_fingerprint: fingerprint of the label set used to classify
                (defaults to 'legacy' for backwards-compatible inserts).
            preserve_manual_review: when True, do not overwrite an existing
                accepted/rejected review row unless it was auto-created for an
                XMP taxonomy match.
            match_score: this species' raw pre-softmax score (cosine or logit,
                per the model). Optional; ``confidence`` alone cannot say
                whether the label fits, only that it fit better than the rest
                of the list.
            from_fresh_inference: True when ``match_score`` comes from a model
                that just ran on this detection, so it supersedes whatever is
                stored. False (the default) when the caller is replaying a
                value it read back from somewhere else — cache
                materialization, a backfill — in which case an existing score
                is left alone and only a NULL is filled.
            refresh_output: replace the output fields of an existing candidate
                while retaining its row ID and manual review decisions.
        """
        if detection_id is None:
            raise ValueError(
                "add_prediction requires a non-null detection_id; "
                "predictions without a detection row are orphaned and "
                "invisible to workspace-scoped queries"
            )
        species = self._normalized_species(species)
        tax = taxonomy or {}
        cur = self._insert_prediction(
            detection_id, model, labels_fingerprint, labels_fingerprint_full,
            species, confidence, category, tax, match_score,
        )
        # SQLite's ``cur.lastrowid`` stays at the previous successful insert
        # even when this INSERT OR IGNORE was skipped by the UNIQUE
        # collision — relying on it silently upserted prediction_review for
        # the wrong prediction_id. Use rowcount (0 on IGNORE, 1 on insert)
        # to decide, then always re-query by the unique key.
        if cur.rowcount == 1:
            pred_id = cur.lastrowid
        else:
            pred_id = self._existing_prediction_id(
                detection_id, model, labels_fingerprint, labels_fingerprint_full,
                species, confidence, category, tax, match_score, refresh_output,
                from_fresh_inference,
            )
        if pred_id is not None:
            self._write_review_state(
                pred_id, status, group_id, vote_count, total_votes, individual,
                preserve_manual_review, refresh_output,
            )

    def retain_candidates(self, detection_id, model, labels_fingerprint, species):
        """Remove obsolete candidates after their replacement outputs were stored.

        Matching candidates keep their IDs and reviews in every workspace.
        Other detections, models, label sets and classifier run keys are untouched.
        """
        retained = {normalize_keyword_display(s) or s for s in species}
        rows = self.conn.execute(
            "SELECT id, species FROM predictions WHERE detection_id=? "
            "AND classifier_model=? AND labels_fingerprint=?",
            (detection_id, model, labels_fingerprint),
        ).fetchall()
        self.conn.executemany(
            "DELETE FROM predictions WHERE id=?",
            [(row["id"],) for row in rows if row["species"] not in retained],
        )

    def reconcile_match_review_state(
        self,
        detection_id,
        classifier_model,
        labels_fingerprint,
        species,
        category,
        auto_accept=True,
    ):
        """Re-sync a cached prediction's category and auto-review on reuse.

        Taxonomy ``match`` predictions are auto-accepted and intentionally
        hidden from the pending review queue (``_store_match_prediction``
        writes ``status='accepted'`` with ``AUTO_MATCH_REVIEW_MARKER``).  That
        review row is durable, so when a detection stops being a match — e.g.
        the photo's XMP keywords were edited — a later non-reclassify run
        reuses the cached prediction but the stale auto-accepted row would keep
        it out of the queue until a full reclassify/clear is forced.  Only the
        marked auto-review row is safe to drop here; explicit user decisions
        from before a temporary XMP match must remain intact.

        ``auto_accept`` is False when the caller has decided this reuse must
        stay pending even though ``category`` is still ``match`` — e.g. the
        XMP later gained a second recognized taxon, so a single-species match
        is now ambiguous.  Without dropping the marker in that case,
        ``status='accepted'`` from the earlier unambiguous run would keep the
        detection hidden from the queue.

        The persisted ``category`` is always refreshed to the current value:
        ``add_prediction`` is INSERT-OR-IGNORE so it never updates it on
        reuse, and a stale ``match`` marker would defeat the downgrade above
        on the next flip (and mislead the ``/api/predictions``
        disagreement/refinement enrichment).
        """
        ws = self.workspace_id
        # Mirror ``add_prediction``'s normalize-on-write: the persisted row
        # is keyed on the folded spelling, so a caller that hands us the
        # raw curly form (e.g. a future write path that forgot to fold)
        # would otherwise miss the row and skip the auto-accept marker
        # scrub even though the row plainly exists.
        if species is not None:
            normalized_species = normalize_keyword_display(species)
            if normalized_species:
                species = normalized_species
        row = self.conn.execute(
            """SELECT id, category FROM predictions
               WHERE detection_id = ? AND classifier_model = ?
                 AND labels_fingerprint = ? AND species IS ?""",
            (detection_id, classifier_model, labels_fingerprint, species),
        ).fetchone()
        if row is None:
            return
        pred_id = row["id"]
        if row["category"] == "match" and (category != "match" or not auto_accept):
            self.conn.execute(
                "DELETE FROM prediction_review "
                "WHERE prediction_id = ? AND workspace_id = ? "
                "AND status = 'accepted' AND individual = ?",
                (pred_id, ws, AUTO_MATCH_REVIEW_MARKER),
            )
        if row["category"] != category:
            self.conn.execute(
                "UPDATE predictions SET category = ? WHERE id = ?",
                (category, pred_id),
            )

    def _clear_prediction_chunk(
        self, ws, chunk, extra_conds, extra_params, cms_extra_conds,
        cms_extra_params,
    ):
        """Delete one photo chunk's predictions and their match summaries."""
        conds = list(extra_conds)
        params = list(extra_params)
        if chunk is not None:
            placeholders = ",".join("?" for _ in chunk)
            conds.append(f"d.photo_id IN ({placeholders})")
            params.extend(chunk)
        where_clause = (" WHERE " + " AND ".join(conds)) if conds else ""
        self.conn.execute(
            f"""DELETE FROM predictions WHERE id IN (
                    SELECT pr.id FROM predictions pr
                    JOIN detections d ON d.id = pr.detection_id
                    JOIN photos ph ON ph.id = d.photo_id
                    JOIN photo_workspace_visibility wf
                      ON wf.photo_id = ph.id AND wf.workspace_id = ?
                    {where_clause}
                )""",
            [ws, *params],
        )

        # Match summaries live at the same key as the predictions we just
        # cleared, and outlast their predictions when left behind: a
        # detection whose predictions are cleared but whose
        # classifier_match_scores row survives keeps reporting the prior
        # run's verdict in Browse and the Pipeline Inspector, even though
        # the predictions that verdict described are gone. This has to
        # fire whether or not classifier_runs is being cleared — in
        # particular, the pipeline's deferred reclassify path calls
        # ``clear_predictions(..., clear_run_keys=False)`` after writing
        # fresh runs for detections that succeeded, and would otherwise
        # leave the previous run's match score attached to any detection
        # whose inference failed.
        cms_conds = list(cms_extra_conds)
        cms_params = list(cms_extra_params)
        if chunk is not None:
            placeholders = ",".join("?" for _ in chunk)
            cms_conds.append(f"d.photo_id IN ({placeholders})")
            cms_params.extend(chunk)
        cms_where = (
            " WHERE " + " AND ".join(cms_conds)
        ) if cms_conds else ""
        self.conn.execute(
            f"""DELETE FROM classifier_match_scores
                    WHERE rowid IN (
                        SELECT cms.rowid
                        FROM classifier_match_scores cms
                        JOIN detections d ON d.id = cms.detection_id
                        JOIN photos ph ON ph.id = d.photo_id
                        JOIN photo_workspace_visibility wf
                          ON wf.photo_id = ph.id AND wf.workspace_id = ?
                        {cms_where}
                    )""",
            [ws, *cms_params],
        )

    def _clear_classifier_run_keys(self, ws, id_chunks, model, labels_fingerprint, exclude_detector_model=None):
        """Delete the ``classifier_runs`` keys of the cleared predictions."""
        # Also clear matching classifier_runs rows so the next pass actually
        # re-runs the classifier. Without this, the skip gate at
        # classifier_runs would still report "done" even though the cached
        # predictions are gone, leaving detections permanently unclassified
        # unless the user forces a reclassify.
        #
        # classifier_runs has PK (detection_id, classifier_model,
        # labels_fingerprint), so delete by the full composite key, not by
        # detection_id alone — otherwise another fingerprint's run key on
        # the same detection would be wiped too.
        #
        # Run for every clear_predictions() call: when model is None we just
        # built a workspace-wide DELETE on predictions, so leaving the run
        # keys behind would strand those detections (the (detection, model,
        # fingerprint) gate would treat them as already classified).
        base_run_conds = []
        base_run_params = []
        if exclude_detector_model is not None:
            base_run_conds.append("(d.detector_model IS NULL OR d.detector_model != ?)")
            base_run_params.append(exclude_detector_model)
        if model is not None:
            base_run_conds.append("cr.classifier_model = ?")
            base_run_params.append(model)
        if labels_fingerprint is not None:
            base_run_conds.append("cr.labels_fingerprint = ?")
            base_run_params.append(labels_fingerprint)
        # Set-based DELETE via a rowid subquery — the previous
        # SELECT + per-row DELETE loop issued one statement per matching
        # run, which on a reclassify of a multi-thousand-detection
        # workspace dominates wall time on the startup-blocking thread.
        # Match semantics are identical: the subquery shape is the same
        # (JOIN through detections/photos/workspace_folders, same
        # optional filters), and rowid uniquely identifies each
        # classifier_runs row under the implicit-rowid default.
        # Photo-id chunking mirrors the predictions DELETE above.
        for chunk in id_chunks:
            run_conds = list(base_run_conds)
            run_params = list(base_run_params)
            if chunk is not None:
                placeholders = ",".join("?" for _ in chunk)
                run_conds.append(f"d.photo_id IN ({placeholders})")
                run_params.extend(chunk)
            run_where = (" WHERE " + " AND ".join(run_conds)) if run_conds else ""
            self.conn.execute(
                f"""DELETE FROM classifier_runs
                    WHERE rowid IN (
                        SELECT cr.rowid
                        FROM classifier_runs cr
                        JOIN detections d ON d.id = cr.detection_id
                        JOIN photos ph ON ph.id = d.photo_id
                        JOIN photo_workspace_visibility wf
                          ON wf.photo_id = ph.id AND wf.workspace_id = ?
                        {run_where}
                    )""",
                [ws, *run_params],
            )

    def clear(self, model=None, collection_photo_ids=None,
                          labels_fingerprint=None, clear_run_keys=True, exclude_detector_model=None):
        """Clear predictions, optionally filtered by model, photo set, and fingerprint.

        The ``predictions`` table is now global (no workspace_id).  This
        still restricts the delete to photos visible in the active workspace
        via ``workspace_folders`` so that calling "clear" in one workspace
        does not nuke another workspace's cached classifier output.

        ``labels_fingerprint`` is strongly recommended for reclassify flows:
        in shared-folder setups where workspace A and workspace B classify
        the same photos with different label sets, a reclassify in A keyed
        only by ``model`` would wipe B's cached predictions under its own
        fingerprint. And because ``classifier_runs`` keys include
        fingerprint, B's later non-reclassify runs would skip inference and
        leave those detections unclassified until forced. With
        ``labels_fingerprint`` passed, we delete only A's rows AND the
        matching ``classifier_runs`` rows so A's next pass actually re-runs.

        ``clear_run_keys=False`` is for callers that have just written fresh
        ``classifier_runs`` rows for these detections and are about to
        replace the predictions in the same transaction (e.g. the pipeline's
        deferred reclassify clear that runs after the per-photo
        ``record_classifier_run`` calls).  Wiping the run keys in that case
        would force the next non-reclassify pass to re-infer the entire
        collection.  Default ``True`` matches the long-standing safety
        behavior — only opt out if the caller guarantees fresh run keys.
        ``exclude_detector_model`` preserves that model's regions and all their
        companion output/run state so fresh storage can update them in place.
        """
        ws = self.workspace_id
        # Build a reusable (cond, params) pair for the predictions subquery.
        extra_conds = []
        extra_params = []
        if model:
            extra_conds.append("pr.classifier_model = ?")
            extra_params.append(model)
        if labels_fingerprint is not None:
            extra_conds.append("pr.labels_fingerprint = ?")
            extra_params.append(labels_fingerprint)

        # The photo-id filter is chunked (one DELETE per id chunk) — a
        # reclassify over a collection larger than SQLite's bound-parameter
        # cap would otherwise fail with "too many SQL variables" after the
        # model already loaded. Chunks partition disjoint photo ids, so the
        # union of chunked DELETEs equals the single big one.
        if collection_photo_ids is not None:
            id_chunks = list(chunks(collection_photo_ids))
        else:
            id_chunks = [None]

        # Base filters for the classifier_match_scores companion delete
        # below — same shape as ``extra_conds`` for predictions, but
        # referencing the ``cms.`` alias since match scores have their own
        # (classifier_model, labels_fingerprint) columns.
        cms_extra_conds = []
        cms_extra_params = []
        if model:
            cms_extra_conds.append("cms.classifier_model = ?")
            cms_extra_params.append(model)
        if labels_fingerprint is not None:
            cms_extra_conds.append("cms.labels_fingerprint = ?")
            cms_extra_params.append(labels_fingerprint)
        # Reviewer regions refresh outputs in place so matching candidates retain
        # their review state. The deferred reclassify clear must not cascade it.
        if exclude_detector_model is not None:
            for conditions, parameters in ((extra_conds, extra_params), (cms_extra_conds, cms_extra_params)):
                conditions.append("(d.detector_model IS NULL OR d.detector_model != ?)")
                parameters.append(exclude_detector_model)

        for chunk in id_chunks:
            self._clear_prediction_chunk(
                ws, chunk, extra_conds, extra_params, cms_extra_conds,
                cms_extra_params,
            )

        if not clear_run_keys:
            return

        self._clear_classifier_run_keys(ws, id_chunks, model, labels_fingerprint, exclude_detector_model)
        # ``classifier_match_scores`` is already cleared alongside the
        # predictions above, whether or not classifier_runs is being wiped
        # here — see the companion delete inside the predictions loop.

    def get_states(self, photo_ids):
        """Explain, per photo, why it may have no predictions to show.

        An empty prediction list has four completely different meanings and a
        blank panel implies only the first, so Browse needs them separated:
        nothing has run yet, the detector ran and found no animals, detections
        exist but were never classified, or classification ran and produced
        nothing the user's confidence floor admits.

        ``threshold`` travels with the state so the panel can split the rows
        it already has into visible and below-the-floor, and say the hidden
        count out loud rather than dropping those rows silently.

        ``detection_count`` counts only what the rest of this file calls a
        real detection: ``detector_model = 'full-image'`` rows are the
        synthetic whole-frame anchor written *because* the detector found
        nothing, and rows under the workspace's ``detector_confidence`` floor
        are the noise the classifier never acts on. Counting either would
        report "detections exist but were never classified" for a photo whose
        detector plainly found no animal — the exact conflation this method
        exists to prevent. Same rule as ``count_real_detections_in_scope``.
        """
        if not photo_ids:
            return {}
        effective = self.effective_config()
        threshold = effective.get("classifier_confidence", 0.0) or 0.0
        detector_floor = config_value(effective, "detector_confidence")
        ids = list(dict.fromkeys(int(pid) for pid in photo_ids))
        states = {
            pid: {
                "detector_ran": False,
                "detection_count": 0,
                "classifier_ran": False,
                "threshold": threshold,
            }
            for pid in ids
        }
        for chunk in chunks(ids):
            placeholders = ",".join("?" for _ in chunk)
            for row in self.conn.execute(
                f"""SELECT photo_id, COUNT(*) AS n FROM detector_runs
                    WHERE photo_id IN ({placeholders}) GROUP BY photo_id""",
                chunk,
            ):
                states[row["photo_id"]]["detector_ran"] = row["n"] > 0
            for row in self.conn.execute(
                f"""SELECT photo_id, COUNT(*) AS n FROM detections
                    WHERE photo_id IN ({placeholders})
                      AND detector_model != 'full-image'
                      AND {retained_region_sql()}
                    GROUP BY photo_id""",
                [*chunk, detector_floor],
            ):
                states[row["photo_id"]]["detection_count"] = row["n"]
            for row in self.conn.execute(
                f"""SELECT d.photo_id AS photo_id, COUNT(*) AS n
                    FROM classifier_runs cr
                    JOIN detections d ON d.id = cr.detection_id
                    WHERE d.photo_id IN ({placeholders}) GROUP BY d.photo_id""",
                chunk,
            ):
                states[row["photo_id"]]["classifier_ran"] = row["n"] > 0
        return states

    def get_live_rows_by_photo(self, photo_ids):
        """Map photo id → the live prediction rows on each of its detections.

        "Live" is the rule ``accept_prediction(replace_species=True)`` uses
        to decide which species another subject on the photo still holds
        (``keyword_provenance._live_neighbour_species``): the latest
        ``labels_fingerprint`` per ``(detection, model)``, not rejected or an
        alternative in the active workspace, on a detection at or above the
        workspace's ``detector_confidence``. Rows carry the columns
        ``SpeciesResolver.consensus`` reads — including ``group_id`` and
        ``individual`` from ``prediction_review`` — so a mixed-label burst
        minority frame is indexed under the species acceptance would actually
        apply (the burst consensus), not its own raw label.
        """
        if not photo_ids:
            return {}
        detector_floor = config_value(self.effective_config(), "detector_confidence")
        ws = self.workspace_id
        ids = list(dict.fromkeys(int(pid) for pid in photo_ids))
        rows_by_photo = {}
        for chunk in chunks(ids):
            placeholders = ",".join("?" for _ in chunk)
            for row in self.conn.execute(
                f"""SELECT d.photo_id, pr.detection_id, pr.id, pr.species, pr.confidence,
                           pr.scientific_name, pr.source_taxon_id,
                           pr.classifier_model, pr.labels_fingerprint,
                           pr_rev.group_id AS group_id,
                           pr_rev.individual AS individual
                    FROM predictions pr
                    JOIN detections d ON d.id = pr.detection_id
                    {prediction_review_join('pr')}
                    WHERE d.photo_id IN ({placeholders})
                      AND pr.species IS NOT NULL AND pr.species != ''
                      AND {prediction_review_status()}
                          NOT IN ('rejected', 'alternative')
                      AND {retained_region_sql('d')}
                      AND pr.labels_fingerprint = (
                          SELECT pr2.labels_fingerprint
                          FROM predictions pr2
                          WHERE pr2.detection_id = pr.detection_id
                            AND pr2.classifier_model = pr.classifier_model
                          ORDER BY pr2.created_at DESC, pr2.id DESC
                          LIMIT 1
                      )""",
                [ws, *chunk, detector_floor],
            ):
                rows_by_photo.setdefault(row["photo_id"], []).append(row)
        return rows_by_photo

    def _append_rules_scope(self, rules, base_conditions, base_params):
        """Limit ``get_rows`` to the photos a rules tree selects."""
        # ``build_query_from_rules`` compiles ``none(...)`` as photo-level
        # ``NOT EXISTS(...)``. For a row-level predicate like
        # ``none(prediction_confidence >= 0.8)`` that drops any photo with
        # a sibling row over the threshold — even when the 0.10 sibling
        # satisfies the outer expression at the row level. Strip prediction
        # leaves nested inside a ``none`` group before scoping photos so
        # ``filter_prediction_rows_by_rules`` can decide those per row
        # against the ORIGINAL tree — see r3618822252.
        scope_rules = relax_negated_prediction_leaves(rules)
        # row_scoped=True selects broader candidate SQL for the negative
        # prediction-field operators — the row filter below drops the
        # matching sibling rows so we can safely widen photo selection.
        # Photo-scoped callers (photo queries, saved collections) must
        # keep the default False to preserve the NOT EXISTS semantics
        # that include photos with no current predictions (r3619275290).
        r_folder_join, r_join_clause, r_where, r_params = (
            self._collections().build_query_from_rules(scope_rules, row_scoped=True)
        )
        base_conditions.append(
            "p.id IN (SELECT DISTINCT p.id FROM photos p "
            f"{r_folder_join} {r_join_clause} {r_where})"
        )
        base_params.extend(r_params)

    @staticmethod
    def _rows_visibility(workspace_id, *, by_photo_id):
        """How ``get_rows`` limits its rows to the workspace's photos.

        Returns ``(join, conditions, params)``. A photo-id list is looked up
        by id and each photo's visibility tested per row: joining
        ``photo_workspace_visibility`` there rebuilds the workspace's whole
        photo set once per chunk, and Review passes every photo in its queue.
        With no id list the view scopes the query.
        """
        if by_photo_id:
            return "", [photo_visible_in_workspace_sql("p.id")], [workspace_id, workspace_id]
        return (
            "JOIN photo_workspace_visibility wf ON wf.photo_id = p.id",
            ["wf.workspace_id = ?"],
            [workspace_id],
        )

    def review_photo_page(self, after: int, limit: int) -> list[int]:
        """Keyset page of visible photos with predictions, including all subjects per photo."""
        rows = self.conn.execute(
            f"""SELECT DISTINCT d.photo_id
                FROM detections d WHERE d.photo_id > ?
                  AND EXISTS (SELECT 1 FROM predictions pr WHERE pr.detection_id = d.id)
                  AND {photo_visible_in_workspace_sql("d.photo_id")}
                ORDER BY d.photo_id LIMIT ?""",
            (after, self.workspace_id, self.workspace_id, limit),
        )
        return [r["photo_id"] for r in rows]

    def get_rows(self, photo_ids=None, model=None, status=None,
                        rules=None):
        """Get predictions with photo, detection and review info.

        Workspace scoping is enforced by joining ``workspace_folders``; the
        per-workspace review state (status, group_id, individual, vote_count)
        is left-joined from ``prediction_review`` so absent rows naturally
        surface as ``status = 'pending'``.

        Predictions are filtered to the most recent ``labels_fingerprint``
        per ``(detection_id, classifier_model)`` so stale rows from prior
        label sets don't contaminate ``/api/predictions`` or
        ``/api/predictions/compare`` after re-classification.
        Real detections must meet the workspace detector floor; synthetic
        full-image anchors remain eligible with their zero confidence.

        The rules subquery scopes photos (``p.id IN (...)``), returning every
        current prediction for matching photos. For Review-only fields
        (``prediction_confidence``, ``prediction_status``, ``classifier_model``,
        ``taxonomy_*``), ``filter_prediction_rows_by_rules`` also evaluates
        each row so Review and Accept All exclude nonmatching siblings.
        It applies only when the tree can be resolved safely per row — see
        that method's docstring for the fallback to the SQL result.
        """
        ws = self.workspace_id
        detector_floor = config_value(self.effective_config(), "detector_confidence")
        visibility_join, base_conditions, base_params = self._rows_visibility(
            ws, by_photo_id=photo_ids is not None,
        )
        base_conditions.append(
            f"(d.detector_model = 'full-image' OR {retained_region_sql('d')})"
        )
        base_params.append(detector_floor)
        if rules is not None:
            self._append_rules_scope(rules, base_conditions, base_params)
        if model:
            base_conditions.append("pr.classifier_model = ?")
            base_params.append(model)
        if status:
            base_conditions.append(f"{prediction_review_status()} = ?")
            base_params.append(status)
        # Latest-fingerprint-per-(detection, classifier_model) filter — same
        # pattern used by get_top_prediction_for_photo.
        base_conditions.append(
            "pr.labels_fingerprint = ("
            "SELECT pr2.labels_fingerprint FROM predictions pr2 "
            "WHERE pr2.detection_id = pr.detection_id "
            "AND pr2.classifier_model = pr.classifier_model "
            "ORDER BY pr2.created_at DESC, pr2.id DESC LIMIT 1)"
        )
        # The photo-id filter is chunked — /api/predictions passes the full
        # resolved collection scope, which can exceed SQLite's bound-parameter
        # cap. Chunks partition disjoint photo ids; the merged rows are
        # re-sorted in Python to preserve the single-query ORDER BY.
        if photo_ids is not None:
            id_chunks = list(chunks(list(dict.fromkeys(photo_ids))))
        else:
            id_chunks = [None]
        rows = []
        for chunk in id_chunks:
            conditions = list(base_conditions)
            # first ? = pr_rev.workspace_id, rest = WHERE params
            params = [ws, *base_params]
            if chunk is not None:
                placeholders = ",".join("?" for _ in chunk)
                conditions.append(f"d.photo_id IN ({placeholders})")
                params.extend(chunk)
            where = "WHERE " + " AND ".join(conditions)
            rows.extend(self.conn.execute(
                f"""SELECT pr.*,
                           pr.classifier_model AS model,
                           {prediction_review_status()} AS status,
                           pr_rev.individual AS individual,
                           pr_rev.group_id AS group_id,
                           pr_rev.vote_count AS vote_count,
                           pr_rev.total_votes AS total_votes,
                           d.photo_id, d.box_x, d.box_y, d.box_w, d.box_h,
                           d.detector_confidence, d.detector_model,
                           p.filename, p.timestamp, p.flag
                    FROM predictions pr
                    JOIN detections d ON d.id = pr.detection_id
                    JOIN photos p ON p.id = d.photo_id
                    {visibility_join}
                    {prediction_review_join('pr')}
                    {where} ORDER BY pr.confidence DESC""",
                params,
            ).fetchall())
        if len(id_chunks) > 1:
            # Match SQL "ORDER BY pr.confidence DESC" (NULLs sort last).
            rows.sort(
                key=lambda r: (r["confidence"] is None, -(r["confidence"] or 0))
            )
        if rules is not None:
            rows = filter_prediction_rows_by_rules(rows, rules, self._collections())
        return rows

    def adjacent_frames(self, photo_ids):
        """Immediate neighbors only. Hidden frames break continuity at the scope boundary."""
        result = {}
        for group in chunks(photo_ids):
            marks = ",".join("?" for _ in group)
            for row in self.conn.execute(
                f"""SELECT p.id,
                        (SELECT CASE WHEN ABS(julianday(n.timestamp) - julianday(p.timestamp))
                                          <= 2.001 / 86400 THEN n.id END
                         FROM photos n WHERE (n.timestamp, n.id) < (p.timestamp, p.id)
                         AND n.folder_id=p.folder_id AND n.camera_model IS p.camera_model
                         ORDER BY n.timestamp DESC, n.id DESC LIMIT 1),
                        (SELECT CASE WHEN ABS(julianday(n.timestamp) - julianday(p.timestamp))
                                          <= 2.001 / 86400 THEN n.id END
                         FROM photos n WHERE (n.timestamp, n.id) > (p.timestamp, p.id)
                         AND n.folder_id=p.folder_id AND n.camera_model IS p.camera_model
                         ORDER BY n.timestamp, n.id LIMIT 1)
                    FROM photos p WHERE p.id IN ({marks}) AND p.timestamp IS NOT NULL""", group,
            ):
                result[row[0]] = (row[1], row[2])
        return result

    def require_identifiable_subjects(self, prediction_ids):
        """Prevent stale accepts and hidden burst members from bypassing deferral."""
        for chunk in chunks(list(dict.fromkeys(prediction_ids))):
            placeholders = ','.join('?' for _ in chunk)
            deferred = self.conn.execute(
                f"""SELECT 1 FROM predictions pr
                    JOIN detection_evidence_reviews er ON er.detection_id = pr.detection_id
                    WHERE er.workspace_id = ? AND pr.id IN ({placeholders})
                      AND er.decision IN ('not_enough_evidence', 'invalid_subject') LIMIT 1""",
                [self.workspace_id, *chunk],
            ).fetchone()
            if deferred:
                raise DeferredIdentificationError(
                    'Identification was deferred for a subject in this selection or burst. '
                    'Revisit its subject assessment in Review before accepting a species.'
                )

    def evidence_context(self, prediction_ids):
        """Batch evidence at the exact prediction/run key, scoped to this workspace.

        Review passes every prediction in its queue, so each chunk is looked
        up by prediction id and its photo's visibility tested per row. Joining
        ``photo_workspace_visibility`` here rebuilds the whole workspace's
        photo set once per chunk.
        """
        result = {}
        ws = self.workspace_id
        for chunk in chunks(list(dict.fromkeys(prediction_ids))):
            placeholders = ','.join('?' for _ in chunk)
            rows = self.conn.execute(
                f"""SELECT pr.id, d.category AS subject_category,
                           p.latitude, p.longitude, cms.score_kind, cms.top_species,
                           cms.max_match_score, cms.match_margin, cms.label_count,
                           cms.background_score, cms.background_prompt,
                           COALESCE(er.decision, 'unreviewed') AS decision,
                           COALESCE(er.revision, 0) AS revision
                    FROM predictions pr
                    JOIN detections d ON d.id = pr.detection_id
                    JOIN photos p ON p.id = d.photo_id
                    LEFT JOIN detection_evidence_reviews er
                      ON er.detection_id = d.id AND er.workspace_id = ?
                    LEFT JOIN classifier_match_scores cms
                      ON cms.detection_id = pr.detection_id
                     AND cms.classifier_model = pr.classifier_model
                     AND cms.labels_fingerprint = pr.labels_fingerprint
                    WHERE pr.id IN ({placeholders})
                      AND {photo_visible_in_workspace_sql('p.id')}""",
                [ws, *chunk, ws, ws],
            )
            result.update((row['id'], dict(row)) for row in rows)
        return result

    def region_removal_state(self, detection_id: int) -> dict[str, list[dict[str, Any]]]:
        """Capture global output and every workspace's decisions before a reversible delete."""
        return {
            "predictions": [dict(row) for row in self.conn.execute(
                "SELECT * FROM predictions WHERE detection_id=? ORDER BY id", (detection_id,))],
            "prediction_review": [dict(row) for row in self.conn.execute(
                "SELECT r.* FROM prediction_review r JOIN predictions p ON p.id=r.prediction_id "
                "WHERE p.detection_id=? ORDER BY r.prediction_id, r.workspace_id", (detection_id,))],
            "prediction_history_instances": [dict(row) for row in self.conn.execute(
                "SELECT h.* FROM prediction_history_instances h JOIN predictions p ON p.id=h.prediction_id "
                "WHERE p.detection_id=? ORDER BY h.prediction_id", (detection_id,))],
            "detection_evidence_reviews": [dict(row) for row in self.conn.execute(
                "SELECT * FROM detection_evidence_reviews WHERE detection_id=? ORDER BY workspace_id", (detection_id,))],
        }

    def restore_region_removal_state(self, state: dict[str, list[dict[str, Any]]]) -> None:
        """Restore exact identities atomically; a reused id must fail rather than overwrite."""
        for table in ("predictions", "prediction_review", "prediction_history_instances", "detection_evidence_reviews"):
            for row in state.get(table, []):
                columns = ",".join(row)
                placeholders = ",".join("?" for _ in row)
                self.conn.execute(f"INSERT INTO {table} ({columns}) VALUES ({placeholders})", tuple(row.values()))

    def discard_unreviewed(self, detection_id: int) -> int:
        """Delete a region's species predictions nobody has reviewed; return how many.

        For a region that stopped being a subject. Prediction readers select
        by detector confidence and verdict, not by category, so a prediction
        left on such a region would still be shown as species evidence. A
        prediction with a review decision in any workspace is the user's and
        stays. Two statuses the classify job writes are not decisions, so
        those predictions go with the pending ones: ``alternative``, which
        it gives a runner-up, and the ``accepted`` it gives a species already
        tagged on the photo, marked ``AUTO_MATCH_REVIEW_MARKER``. The
        region's classifier runs and match summaries go with the
        rest, so a classify pass reads the region again if it becomes a
        subject once more instead of taking it as already done.
        """
        for table in ("classifier_runs", "classifier_match_scores"):
            self.conn.execute(f"DELETE FROM {table} WHERE detection_id = ?", (detection_id,))
        return self.conn.execute(
            """DELETE FROM predictions WHERE detection_id = ? AND NOT EXISTS
                 (SELECT 1 FROM prediction_review r
                   WHERE r.prediction_id = predictions.id
                     AND r.status NOT IN ('pending', 'alternative')
                     AND NOT (r.status = 'accepted'
                              AND COALESCE(r.individual, '') = ?))""",
            (detection_id, AUTO_MATCH_REVIEW_MARKER),
        ).rowcount

    def evidence_review(self, detection_id):
        """Read the observed subject assessment, or None outside this workspace."""
        return self.conn.execute(
            """SELECT COALESCE(er.decision, 'unreviewed') AS decision,
                      COALESCE(er.revision, 0) AS revision
               FROM detections d
               JOIN photo_workspace_visibility wf ON wf.photo_id = d.photo_id
               LEFT JOIN detection_evidence_reviews er
                 ON er.detection_id = d.id AND er.workspace_id = wf.workspace_id
               WHERE d.id = ? AND wf.workspace_id = ?""",
            (detection_id, self.workspace_id),
        ).fetchone()

    def set_evidence_review(self, detection_id, decision):
        """Write under the caller's transaction; no prediction/keyword/flag changes."""
        self.conn.execute(
            """INSERT INTO detection_evidence_reviews
                   (detection_id, workspace_id, decision) VALUES (?, ?, ?)
               ON CONFLICT(detection_id, workspace_id) DO UPDATE SET
                   decision = excluded.decision, revision = revision + 1,
                   updated_at = datetime('now')""",
            (detection_id, self.workspace_id, decision),
        )

    def update_status(self, prediction_id, status):
        """Update per-workspace review status for a prediction.

        Review state lives in ``prediction_review`` keyed by
        (prediction_id, workspace_id); we upsert here rather than UPDATE
        so the "first review in a fresh workspace" path still writes a row.

        Does not commit.
        """
        ws = self.workspace_id
        self.conn.execute(
            """INSERT INTO prediction_review
                 (prediction_id, workspace_id, status, reviewed_at)
               VALUES (?, ?, ?, datetime('now'))
               ON CONFLICT(prediction_id, workspace_id)
               DO UPDATE SET status = excluded.status,
                             reviewed_at = excluded.reviewed_at""",
            (prediction_id, ws, status),
        )

    def get_group(self, group_id):
        """Get all predictions and photo data for a burst group.

        ``group_id`` lives in the workspace-scoped ``prediction_review``
        table now, so we join there to find the member predictions.  Each
        returned row is a dict with an ``alternatives`` list containing the
        per-detection alternative species predictions (review status
        ``'alternative'``), sorted by confidence descending.
        """
        ws = self.workspace_id
        primaries = self.conn.execute(
            f"""SELECT pr.*,
                      pr.classifier_model AS model,
                      {prediction_review_status()} AS status,
                      pr_rev.individual AS individual,
                      pr_rev.group_id AS group_id,
                      pr_rev.vote_count AS vote_count,
                      pr_rev.total_votes AS total_votes,
                      d.photo_id, d.box_x, d.box_y, d.box_w, d.box_h,
                      d.detector_confidence, p.filename, p.timestamp, p.sharpness,
                      p.quality_score, p.subject_sharpness, p.subject_size,
                      p.rating, p.flag, p.width, p.height,
                      p.eye_x, p.eye_y, p.eye_conf
               FROM predictions pr
               {prediction_review_join('pr', required=True)}
               JOIN detections d ON d.id = pr.detection_id
               JOIN photos p ON p.id = d.photo_id
               JOIN photo_workspace_visibility wf
                 ON wf.photo_id = p.id AND wf.workspace_id = ?
               WHERE pr_rev.group_id = ?
               ORDER BY p.quality_score DESC""",
            (ws, ws, group_id),
        ).fetchall()
        rows = [dict(r) for r in primaries]
        if not rows:
            return rows
        # Alternatives are correlated by
        # (detection_id, classifier_model, labels_fingerprint): a detection
        # may have been classified by multiple models or multiple label
        # sets (and those may share a group), so we must not merge
        # alternatives across any of those dimensions — otherwise stale
        # label-set rows would bleed into the group UI's alternatives
        # column. Alternatives are scoped per-workspace through
        # prediction_review.
        det_keys = {
            (r['detection_id'], r.get('model'), r.get('labels_fingerprint'))
            for r in rows if r.get('detection_id') is not None
        }
        alts_by_key = {k: [] for k in det_keys}
        det_ids = list({did for did, _, _ in det_keys})
        if det_ids:
            placeholders = ','.join('?' * len(det_ids))
            alt_rows = self.conn.execute(
                f"""SELECT pr.detection_id,
                           pr.classifier_model AS model,
                           pr.labels_fingerprint,
                           pr.species, pr.confidence
                    FROM predictions pr
                    {prediction_review_join('pr', required=True)}
                    WHERE pr_rev.status = 'alternative'
                      AND pr.detection_id IN ({placeholders})
                    ORDER BY pr.confidence DESC""",
                [ws, *det_ids],
            ).fetchall()
            for a in alt_rows:
                key = (a['detection_id'], a['model'], a['labels_fingerprint'])
                if key in alts_by_key:
                    alts_by_key[key].append(
                        {'species': a['species'], 'confidence': a['confidence']}
                    )
        for r in rows:
            r['alternatives'] = alts_by_key.get(
                (r.get('detection_id'), r.get('model'),
                 r.get('labels_fingerprint')),
                [],
            )
        return rows

    def update_status_by_photo(self, photo_id, status):
        """Upsert review status for every prediction of a photo in the active workspace.

        Review state is workspace-scoped (``prediction_review``); detections
        and predictions are global.  We enumerate the prediction ids via the
        detections join and upsert each review row.

        Does not commit: the caller holds the prediction decision lock
        (``services.prediction_decisions``) and owns the transaction.

        Deliberately unconditional. The stale-overwrite this method used to
        enable — a group apply flipping an ``accepted`` row to ``rejected``
        while the keyword the accept added stays on the photo — is guarded
        one level up, in ``api_prediction_group_apply``, against the statuses
        the burst modal displayed (``_stale_group_apply_photos``). A
        ``WHERE status NOT IN DECIDED_PREDICTION_STATUSES`` clause on the
        ``ON CONFLICT`` below was tried first and removed: it cannot tell a
        stale payload from the user re-opening an applied burst and changing
        the split, which is a reachable flow (Review's default tab is "All",
        and every grouped card there renders "Review Burst Group"), so it
        silently froze the statuses while the flag and keyword writes above
        it — which run before this call and outside the lock — went ahead
        anyway. Guarding here is both too strict and too late.
        """
        ws = self.workspace_id
        rows = self.conn.execute(
            """SELECT pr.id FROM predictions pr
               JOIN detections d ON d.id = pr.detection_id
               WHERE d.photo_id = ?""",
            (photo_id,),
        ).fetchall()
        for r in rows:
            self.conn.execute(
                """INSERT INTO prediction_review
                     (prediction_id, workspace_id, status, reviewed_at)
                   VALUES (?, ?, ?, datetime('now'))
                   ON CONFLICT(prediction_id, workspace_id)
                   DO UPDATE SET status = excluded.status,
                                 reviewed_at = excluded.reviewed_at""",
                (r["id"], ws, status),
            )

    def ungroup(self, prediction_id):
        """Remove a prediction from its group in the active workspace.

        ``group_id`` lives in ``prediction_review``; this only clears the
        review row for the current workspace.
        """
        self.conn.execute(
            """UPDATE prediction_review SET group_id = NULL
               WHERE prediction_id = ? AND workspace_id = ?""",
            (prediction_id, self.workspace_id),
        )

    def get_existing_photo_ids(self, model, labels_fingerprint=None):
        """Return photo_ids with predictions for a (model, fingerprint), scoped to active workspace.

        The cache identity of a prediction is
        ``(detection_id, classifier_model, labels_fingerprint, species)``, so
        the photo-level short-circuit in classify_job / pipeline_job must key
        on both model AND fingerprint. Keying only on model means changing
        the workspace's label set leaves stale predictions and the classifier
        is never re-run until the user forces ``reclassify``.

        ``labels_fingerprint=None`` preserves the pre-fingerprint behavior
        for callers that haven't plumbed the fingerprint through yet.
        """
        if labels_fingerprint is None:
            rows = self.conn.execute(
                """SELECT DISTINCT d.photo_id FROM predictions pr
                   JOIN detections d ON d.id = pr.detection_id
                   JOIN photos p ON p.id = d.photo_id
                   JOIN photo_workspace_visibility wf
                     ON wf.photo_id = p.id AND wf.workspace_id = ?
                   WHERE pr.classifier_model = ?""",
                (self.workspace_id, model),
            ).fetchall()
        else:
            rows = self.conn.execute(
                """SELECT DISTINCT d.photo_id FROM predictions pr
                   JOIN detections d ON d.id = pr.detection_id
                   JOIN photos p ON p.id = d.photo_id
                   JOIN photo_workspace_visibility wf
                     ON wf.photo_id = p.id AND wf.workspace_id = ?
                   WHERE pr.classifier_model = ?
                     AND pr.labels_fingerprint = ?""",
                (self.workspace_id, model, labels_fingerprint),
            ).fetchall()
        return {r["photo_id"] for r in rows}

    def get_top_for_photo(self, photo_id, min_detector_confidence=None, *, location_pick=True):
        """Return the highest-confidence *current* prediction for a photo.

        "Current" means: workspace-scoped via workspace_folders, and for
        each (detection, classifier_model) only the most recent
        labels_fingerprint's rows are considered — stale predictions from
        prior label sets on the same detection are skipped so callers
        like /api/inat/prepare don't prefill a taxon from an old label set.

        ``min_detector_confidence``: optional read-time threshold applied to
        the joined detection. With read-time thresholding, predictions tied
        to detections below the active threshold are visually hidden in the
        UI; callers like the iNat endpoints should pass the workspace-
        effective threshold so they don't surface a species from a now-
        hidden detection.

        Returns a row with ``species``, ``scientific_name``, ``confidence``,
        ``detection_id`` and the provenance columns
        (``classifier_model``, ``labels_fingerprint``, ``source_taxon_id``)
        or None if no eligible prediction exists. The stored scientific name
        is raw: resolve it with ``species_identity.resolved_prediction_taxonomy``
        before showing or submitting it.

        When the workspace has a location pick in force for the leading
        region (``repositories.location_picks``), the row is the pick, and
        ``displaced_species``, ``displaced_confidence`` and
        ``displaced_model`` name the higher-scored guess it replaced. Those
        columns are NULL on every other row. ``location_pick=False`` gives
        the highest-scored row whatever the picks say, for a caller that
        acts on the species without showing the user the pick's sentence.
        """
        rows = self._current_rows_for_photo(photo_id, min_detector_confidence)
        if not rows:
            return None
        if not location_pick:
            return rows[0]
        # The photo's leading region is the one with the highest score, as
        # without picks; a pick only changes which of its guesses is named.
        top = rows[0]
        return next((
            row for row in rows
            if row["detection_id"] == top["detection_id"] and row["displaced_species"] is not None
        ), top)

    def _current_rows_for_photo(self, photo_id, min_detector_confidence):
        """A photo's current-label-set predictions, highest score first.

        A row a location pick chose carries what it displaced
        (``displaced_columns``); every other row has those columns NULL.
        """
        floor_clause = f"AND {retained_region_sql('d')}" if min_detector_confidence is not None else ""
        params = [picks_in_force(self.effective_config()), self.workspace_id, self.workspace_id, photo_id]
        if min_detector_confidence is not None:
            params.append(min_detector_confidence)
        return self.conn.execute(
            f"""SELECT pr.species, pr.scientific_name, pr.confidence,
                       pr.detection_id, pr.classifier_model,
                       pr.labels_fingerprint, pr.source_taxon_id,
                       {displaced_columns('pr')}
                FROM predictions pr
                JOIN detections d ON d.id = pr.detection_id
                JOIN photos p ON p.id = d.photo_id
                {location_pick_join('pr.detection_id')}
                JOIN photo_workspace_visibility wf
                  ON wf.photo_id = p.id AND wf.workspace_id = ?
                WHERE d.photo_id = ?
                  {floor_clause}
                  AND pr.labels_fingerprint = (
                     SELECT pr2.labels_fingerprint FROM predictions pr2
                     WHERE pr2.detection_id = pr.detection_id
                       AND pr2.classifier_model = pr.classifier_model
                     ORDER BY pr2.created_at DESC, pr2.id DESC
                     LIMIT 1
                  )
                ORDER BY pr.confidence DESC, pr.detection_id""",
            params,
        ).fetchall()

    def get_top_per_detection_for_photo(self, photo_id, min_detector_confidence=None):
        """Each detection's highest-confidence *current* prediction.

        The per-subject counterpart of :meth:`get_top_for_photo`, with the
        same workspace scope, latest-labels-fingerprint rule and optional
        ``min_detector_confidence`` floor: a photo with two animals gets one
        row per detection (most confident first), so a caller can offer
        both species instead of collapsing the photo to the single best
        guess. Rows carry the same columns as :meth:`get_top_for_photo`,
        and a region with a location pick in force gives the pick.
        """
        top = {}
        for row in self._current_rows_for_photo(photo_id, min_detector_confidence):
            detection = row["detection_id"]
            # A region's row is its highest-scored guess unless a pick chose another.
            if detection not in top or row["displaced_species"] is not None:
                top[detection] = row
        return list(top.values())

    def get_top_confidences(self, photo_ids):
        """Map photo id → the confidence the Browse sorts rank on.

        Built from the same ``_TOP_PREDICTION_CONFIDENCE_EXPR`` the
        ``prediction_confidence`` sorts order by, so the number a card shows
        is by construction the number that put it where it is — a card badge
        computed from a second, nearly-identical query is exactly the kind of
        cheap proxy CORE_PHILOSOPHY's "no black boxes" rule rules out.

        Photos with no current, unrejected species prediction are absent from
        the mapping rather than present with a 0.0, which would read as "the
        classifier is certain this is nothing".
        """
        if not photo_ids:
            return {}
        conf_params = self._collections().top_prediction_confidence_params()
        result = {}
        for i in range(0, len(photo_ids), 800):
            chunk = photo_ids[i:i + 800]
            placeholders = ",".join("?" for _ in chunk)
            rows = self.conn.execute(
                f"""SELECT p.id AS photo_id,
                           {TOP_PREDICTION_CONFIDENCE_EXPR} AS confidence
                    FROM photos p
                    WHERE p.id IN ({placeholders})""",
                (*conf_params, *chunk),
            ).fetchall()
            for row in rows:
                if row["confidence"] is not None:
                    result[row["photo_id"]] = row["confidence"]
        return result

    def inspector_rows_for_photo(self, photo_id, workspace_id, min_detector_confidence):
        """A photo's current-label-set predictions with review state, best first.

        The Pipeline inspector's rows: species, confidence, model, category,
        match score, the stored taxonomy and provenance, the workspace's
        review state (``status`` defaults to ``pending``; ``individual``,
        ``group_id`` and the vote counts are NULL without a review row) and
        the detection's id, box and confidence. Only real detections at or above
        ``min_detector_confidence``, and only the latest ``labels_fingerprint``
        per (detection, classifier model). ``workspace_id`` is taken as
        given (not the bound workspace) and only scopes the review join.
        """
        return self.conn.execute(
            f"""SELECT pr.detection_id, pr.species, pr.confidence, pr.classifier_model AS model,
                      pr.category, pr.match_score,
                      pr.labels_fingerprint, pr.source_taxon_id,
                      pr.scientific_name, pr.taxonomy_kingdom, pr.taxonomy_phylum,
                      pr.taxonomy_class, pr.taxonomy_order, pr.taxonomy_family,
                      pr.taxonomy_genus,
                      {prediction_review_status()} AS status,
                      pr_rev.individual AS individual,
                      pr_rev.group_id AS group_id,
                      pr_rev.vote_count AS vote_count,
                      pr_rev.total_votes AS total_votes,
                      d.box_x, d.box_y, d.box_w, d.box_h, d.detector_confidence
               FROM predictions pr
               JOIN detections d ON d.id = pr.detection_id
               {prediction_review_join('pr')}
               WHERE d.photo_id = ?
                 AND {retained_region_sql('d')}
                 AND d.detector_model != 'full-image'
                 AND pr.labels_fingerprint = (
                    SELECT pr2.labels_fingerprint FROM predictions pr2
                    WHERE pr2.detection_id = pr.detection_id
                      AND pr2.classifier_model = pr.classifier_model
                    ORDER BY pr2.created_at DESC, pr2.id DESC
                    LIMIT 1
                 )
               ORDER BY pr.confidence DESC""",
            (workspace_id, photo_id, min_detector_confidence),
        ).fetchall()

    def top_unrejected_by_photo(self, photo_ids):
        """``{photo_id: row}``: each photo's highest-confidence prediction
        the active workspace has not rejected, from its detection's latest
        label set.

        Rows carry ``photo_id``, ``detection_id``, ``id``, ``species``,
        ``confidence``, ``classifier_model``, and the active workspace's
        ``group_id`` and ``status`` (``pending`` without a review row). Ties
        on confidence go to the higher id; predictions with no species and
        photos with no such prediction are absent. The workspace's detector
        floor applies to real detections; full-image anchors remain eligible.
        Callers verify visibility. Empty input reads nothing and resolves no
        workspace.
        """
        return {
            pid: rows[0]
            for pid, rows in self.top_unrejected_by_detection(photo_ids).items()
        }

    def top_unrejected_by_detection(self, photo_ids, min_detector_confidence=None):
        """``{photo_id: [row, ...]}``: one row per detection, that detection's
        highest-confidence prediction the active workspace has not rejected,
        from its latest label set (ties to the higher id), or the guess a
        location pick in force chose for it (``repositories.location_picks``),
        whose row names what it replaced in ``displaced_species``,
        ``displaced_confidence`` and ``displaced_model``.

        Rows have the shape ``top_unrejected_by_photo`` documents plus the
        region evidence ``species_memberships`` ranks subjects by
        (``detector_confidence``, ``detector_model``, the run's
        ``max_match_score`` / ``background_score`` / ``score_kind``, and the
        ``subject_rank`` (the detection's place in the photo's
        ``primary_order_sql``), ``subject_chosen``, and ``box_w`` /
        ``box_h``), so a photo with two subjects keeps both species instead of
        only the most confident one. Each photo's list runs in
        ``subject_evidence_order``: the photo's primary subject first,
        whole-frame rows last. ``min_detector_confidence`` overrides the
        workspace detector floor for callers that already selected the
        detections under a saved per-photo policy (weak-rescue floor); the
        workspace floor still applies when it is None. Same visibility and
        empty-input rules.
        """
        if not photo_ids:
            return {}
        ws = self.workspace_id
        detector_floor = (min_detector_confidence if min_detector_confidence is not None
                          else config_value(self.effective_config(), "detector_confidence"))
        in_force = picks_in_force(self.effective_config())
        # Rank retained regions before prediction filtering: an unclassified
        # or rejected primary must not promote a secondary into its place.
        results = {}
        for chunk in chunks(photo_ids):
            placeholders = ",".join("?" for _ in chunk)
            rows = self.conn.execute(
                f"""WITH ranked_detections AS (
                       SELECT d.*, {chosen_subject_sql("d")} AS subject_chosen,
                              {subject_rank_sql("d")} AS subject_rank
                       FROM detections d
                       WHERE d.photo_id IN ({placeholders})
                         AND (d.detector_model = 'full-image' OR {retained_region_sql('d')})
                   )
                   SELECT sub.photo_id, sub.detection_id, sub.id, sub.species,
                          sub.confidence, sub.classifier_model, sub.group_id,
                          sub.status, sub.detector_confidence, sub.detector_model,
                          sub.max_match_score, sub.background_score, sub.score_kind,
                          sub.box_x, sub.box_y, sub.box_w, sub.box_h,
                          sub.subject_chosen,
                          sub.subject_rank,
                          sub.displaced_species, sub.displaced_confidence,
                          sub.displaced_model
                   FROM (
                       SELECT d.photo_id, d.id AS detection_id, pr.id,
                              pr.species, pr.confidence, d.box_x, d.box_y, d.box_w, d.box_h,
                          d.subject_chosen, d.subject_rank,
                              pr.classifier_model,
                              pr_rev.group_id,
                              {prediction_review_status()} AS status,
                              d.detector_confidence, d.detector_model,
                              cms.max_match_score, cms.background_score,
                              cms.score_kind,
                              {displaced_columns('pr')},
                              ROW_NUMBER() OVER (
                                  PARTITION BY d.id
                                  ORDER BY {location_pick_order('pr')}
                              ) AS rn
                       FROM ranked_detections d
                       JOIN predictions pr ON pr.detection_id = d.id
                       {prediction_review_join('pr')}
                       {location_pick_join('pr.detection_id')}
                       {CLASSIFIER_MATCH_SCORE_JOIN}
                       WHERE pr.species IS NOT NULL
                         AND {prediction_review_status()} != 'rejected'
                         AND pr.labels_fingerprint = (
                             SELECT pr2.labels_fingerprint FROM predictions pr2
                             WHERE pr2.detection_id = pr.detection_id
                               AND pr2.classifier_model = pr.classifier_model
                             ORDER BY pr2.created_at DESC, pr2.id DESC
                             LIMIT 1
                         )
                   ) sub
                   WHERE sub.rn = 1
                   ORDER BY sub.photo_id, subject_rank""",
                (*chunk, detector_floor, ws, in_force, ws),
            ).fetchall()
            for row in sorted(rows, key=subject_evidence_order):
                results.setdefault(row["photo_id"], []).append(row)
        return results

    def get_for_photo(self, photo_id, model, labels_fingerprint=None):
        """Return species, confidence, and detection_id for a photo's prediction.

        Detections and predictions are global; the active workspace is
        enforced through ``workspace_folders``. Since prediction cache
        identity is (detection, model, fingerprint, species), callers
        should pass ``labels_fingerprint`` to avoid returning a row
        written under a different label set. ``labels_fingerprint=None``
        preserves the pre-refactor behavior (any row for the model).
        """
        if labels_fingerprint is None:
            return self.conn.execute(
                """SELECT pr.species, pr.confidence, pr.detection_id FROM predictions pr
                   JOIN detections d ON d.id = pr.detection_id
                   JOIN photos p ON p.id = d.photo_id
                   JOIN photo_workspace_visibility wf
                     ON wf.photo_id = p.id AND wf.workspace_id = ?
                   WHERE d.photo_id = ? AND pr.classifier_model = ?""",
                (self.workspace_id, photo_id, model),
            ).fetchone()
        return self.conn.execute(
            """SELECT pr.species, pr.confidence, pr.detection_id FROM predictions pr
               JOIN detections d ON d.id = pr.detection_id
               JOIN photos p ON p.id = d.photo_id
               JOIN photo_workspace_visibility wf
                 ON wf.photo_id = p.id AND wf.workspace_id = ?
               WHERE d.photo_id = ?
                 AND pr.classifier_model = ?
                 AND pr.labels_fingerprint = ?""",
            (self.workspace_id, photo_id, model, labels_fingerprint),
        ).fetchone()

    def clear_group_info(self, detection_id, model,
                                    labels_fingerprint=None):
        """Drop stale group metadata from the cached prediction's review row.

        Used when a cached prediction that previously belonged to a
        reviewable burst is reused under a run where the burst is no longer
        group-reviewable (mixed species, singleton, etc.), so the caller
        would otherwise pass ``group_id=None`` to
        ``update_prediction_group_info`` and skip it. Without this, the old
        ``group_id`` / ``individual`` / vote counts stay attached and group
        actions retag the whole stale burst together.

        Only updates an existing ``prediction_review`` row — never inserts
        one — so the "absence == pending" invariant that ``add_prediction``
        enforces for un-reviewed detections stays intact.
        """
        ws = self.workspace_id
        if labels_fingerprint is not None:
            row = self.conn.execute(
                f"""SELECT pr.id FROM predictions pr
                   {prediction_review_join('pr')}
                   WHERE pr.detection_id = ? AND pr.classifier_model = ?
                     AND pr.labels_fingerprint = ?
                     AND {prediction_review_status()} != 'alternative'
                   ORDER BY pr.confidence DESC LIMIT 1""",
                (ws, detection_id, model, labels_fingerprint),
            ).fetchone()
        else:
            row = self.conn.execute(
                f"""SELECT pr.id FROM predictions pr
                   {prediction_review_join('pr')}
                   WHERE pr.detection_id = ? AND pr.classifier_model = ?
                     AND {prediction_review_status()} != 'alternative'
                   ORDER BY pr.confidence DESC LIMIT 1""",
                (ws, detection_id, model),
            ).fetchone()
        if not row:
            return
        self.conn.execute(
            """UPDATE prediction_review
                  SET individual  = NULL,
                      group_id    = NULL,
                      vote_count  = NULL,
                      total_votes = NULL
                WHERE prediction_id = ? AND workspace_id = ?""",
            (row["id"], ws),
        )

    def update_group_info(self, detection_id, model, group_id,
                                     vote_count, total_votes, individual,
                                     labels_fingerprint=None):
        """Upsert group info for the primary prediction of
        (detection, classifier_model, labels_fingerprint) in the active
        workspace's ``prediction_review``.

        Alternative rows (review status ``'alternative'``) are intentionally
        skipped so they do not inherit grouping metadata that belongs to the
        primary pick.

        ``labels_fingerprint`` scopes the "primary" pick to one label set;
        omitting it picks the highest-confidence row across all fingerprints
        for back-compat with legacy callers, but current callers should
        always pass the active fingerprint so group metadata doesn't land
        on a row produced under a stale label set.
        """
        ws = self.workspace_id
        # Identify the primary prediction row for this (detection, model,
        # [fingerprint]), excluding any prediction already marked
        # 'alternative' in this workspace.
        if labels_fingerprint is not None:
            row = self.conn.execute(
                f"""SELECT pr.id FROM predictions pr
                   {prediction_review_join('pr')}
                   WHERE pr.detection_id = ? AND pr.classifier_model = ?
                     AND pr.labels_fingerprint = ?
                     AND {prediction_review_status()} != 'alternative'
                   ORDER BY pr.confidence DESC LIMIT 1""",
                (ws, detection_id, model, labels_fingerprint),
            ).fetchone()
        else:
            row = self.conn.execute(
                f"""SELECT pr.id FROM predictions pr
                   {prediction_review_join('pr')}
                   WHERE pr.detection_id = ? AND pr.classifier_model = ?
                     AND {prediction_review_status()} != 'alternative'
                   ORDER BY pr.confidence DESC LIMIT 1""",
                (ws, detection_id, model),
            ).fetchone()
        if not row:
            return
        pred_id = row["id"]
        self.conn.execute(
            """INSERT INTO prediction_review
                 (prediction_id, workspace_id, status, reviewed_at,
                  individual, group_id, vote_count, total_votes)
               VALUES (?, ?, 'pending', datetime('now'), ?, ?, ?, ?)
               ON CONFLICT(prediction_id, workspace_id)
               DO UPDATE SET individual  = excluded.individual,
                             group_id    = excluded.group_id,
                             vote_count  = excluded.vote_count,
                             total_votes = excluded.total_votes,
                             reviewed_at = excluded.reviewed_at""",
            (pred_id, ws, individual, group_id, vote_count, total_votes),
        )

    def subject_accept_target(self, prediction_id):
        """The prediction ``accept_subject_species`` starts from, if visible.

        ``id``, ``detection_id``, ``species`` and ``photo_id``, or None when
        the prediction is unknown or its photo is outside the active
        workspace.
        """
        ws = self.workspace_id
        return self.conn.execute(
            """SELECT pr.id, pr.detection_id, pr.species, d.photo_id
               FROM predictions pr
               JOIN detections d ON d.id = pr.detection_id
               JOIN photos ph ON ph.id = d.photo_id
               JOIN photo_workspace_visibility wf
                 ON wf.photo_id = ph.id AND wf.workspace_id = ?
               WHERE pr.id = ?""",
            (ws, prediction_id),
        ).fetchone()

    def pending_current_on_detection(self, detection_id):
        """Pending predictions of the detection's current label set, best first.

        ``id`` rows, highest confidence first; the candidates
        ``accept_subject_species`` resolves together.
        """
        ws = self.workspace_id
        return self.conn.execute(
            f"""SELECT pr.id
               FROM predictions pr
               {prediction_review_join('pr')}
               WHERE pr.detection_id = ?
                 AND {prediction_review_status()} = 'pending'
                 AND pr.labels_fingerprint = (
                     SELECT pr2.labels_fingerprint FROM predictions pr2
                     WHERE pr2.detection_id = pr.detection_id
                       AND pr2.classifier_model = pr.classifier_model
                     ORDER BY pr2.created_at DESC, pr2.id DESC
                     LIMIT 1
                 )
               ORDER BY pr.confidence DESC, pr.id ASC""",
            (ws, detection_id),
        ).fetchall()

    def get_review_status(self, prediction_id, workspace_id):
        row = self.conn.execute(
            """SELECT status FROM prediction_review
               WHERE prediction_id = ? AND workspace_id = ?""",
            (prediction_id, workspace_id),
        ).fetchone()
        return row["status"] if row else "pending"

    def set_review_status(self, prediction_id, workspace_id, status,
                           individual=None, group_id=None):
        self.conn.execute(
            """INSERT INTO prediction_review
                 (prediction_id, workspace_id, status, reviewed_at, individual, group_id)
               VALUES (?, ?, ?, datetime('now'), ?, ?)
               ON CONFLICT(prediction_id, workspace_id)
               DO UPDATE SET status      = excluded.status,
                             reviewed_at = excluded.reviewed_at,
                             individual  = COALESCE(excluded.individual, individual),
                             group_id    = COALESCE(excluded.group_id,   group_id)""",
            (prediction_id, workspace_id, status, individual, group_id),
        )

    # -- prediction-decision reads ----------------------------------------------------
    #
    # The checks the decision routes (``web/predictions.py``) and
    # ``services/prediction_decisions`` run under ``BEGIN IMMEDIATE``. None of
    # these writes or commits. "Latest label set" is the expression
    # ``get_rows`` and ``get_top_for_photo`` use: newest ``created_at`` for the
    # ``(detection, classifier_model)``, ties broken by ``id``.

    def get_decision_row(self, prediction_id):
        """One prediction with its photo, scope and review state, or None.

        Columns: ``id``, ``species``, ``detection_id``, ``model`` (the
        classifier model), ``labels_fingerprint``, ``photo_id``, and the
        active workspace's ``group_id`` and ``status`` (``pending`` when it
        has no review row).
        """
        return self.conn.execute(
            f"""SELECT pr.id, pr.species, pr.detection_id,
                      pr.classifier_model AS model,
                      pr.labels_fingerprint, d.photo_id,
                      pr_rev.group_id,
                      {prediction_review_status()} AS status
               FROM predictions pr
               JOIN detections d ON d.id = pr.detection_id
               {prediction_review_join('pr')}
               WHERE pr.id = ?""",
            (self.workspace_id, prediction_id),
        ).fetchone()

    def current_status(self, prediction_id):
        """The active workspace's review status of one prediction.

        ``pending`` when it has no review row, None when the prediction id is
        unknown.
        """
        row = self.conn.execute(
            f"""SELECT {prediction_review_status()} AS status
               FROM predictions pr
               {prediction_review_join('pr')}
               WHERE pr.id = ?""",
            (self.workspace_id, prediction_id),
        ).fetchone()
        return row["status"] if row else None

    def get_rows_by_ids(self, prediction_ids):
        """The named predictions in the shape ``ambiguous_prediction_ids`` reads.

        Selected by id, whatever their label set or status, with the active
        workspace's burst ``group_id`` and ``individual`` votes.
        """
        if not prediction_ids:
            return []
        ws = self.workspace_id
        rows = []
        for chunk in chunks(prediction_ids):
            placeholders = ",".join("?" for _ in chunk)
            rows.extend(self.conn.execute(
                f"""SELECT pr.id, pr.species, pr.category, pr.detection_id,
                           pr.source_taxon_id, pr.scientific_name, pr.labels_fingerprint,
                           pr.classifier_model AS model, d.photo_id,
                           pr_rev.group_id AS group_id,
                           pr_rev.individual AS individual
                    FROM predictions pr
                    JOIN detections d ON d.id = pr.detection_id
                    {prediction_review_join('pr')}
                    WHERE pr.id IN ({placeholders})""",
                (ws, *chunk),
            ).fetchall())
        return rows

    def decided_ids(self, prediction_ids):
        """Which of ``prediction_ids`` already carry a decision (``DECIDED_PREDICTION_STATUSES``) in the active workspace."""
        ws = self.workspace_id
        if not prediction_ids:
            return set()
        statuses = DECIDED_PREDICTION_STATUSES
        status_ph = ",".join("?" for _ in statuses)
        found = set()
        for chunk in chunks(prediction_ids):
            placeholders = ",".join("?" for _ in chunk)
            found.update(
                row["prediction_id"] for row in self.conn.execute(
                    f"""SELECT prediction_id FROM prediction_review
                        WHERE workspace_id = ? AND status IN ({status_ph})
                          AND prediction_id IN ({placeholders})""",
                    (ws, *statuses, *chunk),
                )
            )
        return found

    def superseded_ids(self, prediction_ids):
        """Which of ``prediction_ids`` are not from their detection's latest label set."""
        if not prediction_ids:
            return set()
        found = set()
        for chunk in chunks(prediction_ids):
            placeholders = ",".join("?" for _ in chunk)
            found.update(
                row["id"] for row in self.conn.execute(
                    f"""SELECT pr.id FROM predictions pr
                        WHERE pr.id IN ({placeholders})
                          AND pr.labels_fingerprint != (
                              SELECT pr2.labels_fingerprint FROM predictions pr2
                              WHERE pr2.detection_id = pr.detection_id
                                AND pr2.classifier_model = pr.classifier_model
                              ORDER BY pr2.created_at DESC, pr2.id DESC
                              LIMIT 1)""",
                    chunk,
                )
            )
        return found

    def out_of_workspace_ids(self, prediction_ids):
        """Which of ``prediction_ids`` sit on a photo the active workspace cannot see."""
        if not prediction_ids:
            return set()
        ws = self.workspace_id
        # The LEFT JOIN keeps a row for every prediction id regardless of
        # folder membership; the WHERE clause selects the misses.
        found = set()
        for chunk in chunks(prediction_ids):
            placeholders = ",".join("?" for _ in chunk)
            found.update(
                row["id"] for row in self.conn.execute(
                    f"""SELECT pr.id FROM predictions pr
                        JOIN detections d ON d.id = pr.detection_id
                        JOIN photos ph ON ph.id = d.photo_id
                        LEFT JOIN photo_workspace_visibility wf
                          ON wf.photo_id = ph.id
                         AND wf.workspace_id = ?
                        WHERE pr.id IN ({placeholders})
                          AND wf.workspace_id IS NULL""",
                    (ws, *chunk),
                )
            )
        return found

    def photo_ids_by_prediction(self, prediction_ids, stop_after_photos=None):
        """``{prediction_id: photo_id}`` for the ids that exist, in id order.

        With ``stop_after_photos``, stops reading once the rows found span
        more than that many distinct photos, so a runaway payload is not
        resolved in full; the caller sees the overflow in the partial result.
        """
        photo_by_pred = {}
        for chunk in chunks(prediction_ids):
            placeholders = ",".join("?" for _ in chunk)
            photo_by_pred.update({
                row["id"]: row["photo_id"] for row in self.conn.execute(
                    f"""SELECT pr.id, d.photo_id
                        FROM predictions pr
                        JOIN detections d ON d.id = pr.detection_id
                        WHERE pr.id IN ({placeholders})
                        ORDER BY pr.id""",
                    chunk,
                ).fetchall()
            })
            if (stop_after_photos is not None
                    and len(set(photo_by_pred.values())) > stop_after_photos):
                break
        return photo_by_pred

    def non_alternative_rows_for_photos(self, photo_ids):
        """Every prediction on ``photo_ids`` not marked ``alternative`` here.

        Rows carry ``id``, ``photo_id`` and ``in_group`` (whether the row has
        a burst ``group_id`` in the active workspace), in id order per chunk.
        """
        ws = self.workspace_id
        rows = []
        for chunk in chunks(photo_ids):
            placeholders = ",".join("?" for _ in chunk)
            rows.extend(self.conn.execute(
                f"""SELECT pr.id, d.photo_id,
                           pr_rev.group_id IS NOT NULL AS in_group
                    FROM predictions pr
                    JOIN detections d ON d.id = pr.detection_id
                    {prediction_review_join('pr')}
                    WHERE d.photo_id IN ({placeholders})
                      AND {prediction_review_status()} != 'alternative'
                    ORDER BY pr.id""",
                [ws, *chunk],
            ).fetchall())
        return rows

    def scope_review_statuses(self, prediction_ids):
        """Stored review statuses across each prediction's label-set scope.

        One row (``pick_id``, ``prediction_id``, ``status``) per prediction
        sharing a named row's detection, classifier model and label set
        (the named row included) that has a review row in the active
        workspace. Predictions with no review row are omitted.
        """
        ws = self.workspace_id
        rows = []
        for chunk in chunks(prediction_ids):
            placeholders = ",".join("?" for _ in chunk)
            rows.extend(self.conn.execute(
                f"""SELECT pick.id AS pick_id, pr.id AS prediction_id,
                           pr_rev.status AS status
                    FROM predictions pick
                    JOIN predictions pr
                      ON pr.detection_id = pick.detection_id
                     AND pr.classifier_model = pick.classifier_model
                     AND pr.labels_fingerprint = pick.labels_fingerprint
                    {prediction_review_join('pr', required=True)}
                    WHERE pick.id IN ({placeholders})""",
                (ws, *chunk),
            ).fetchall())
        return rows

    def get_scope(self, prediction_id):
        """``(detection_id, classifier_model, labels_fingerprint)`` of one prediction, or None."""
        return self.conn.execute(
            """SELECT detection_id, classifier_model, labels_fingerprint
               FROM predictions WHERE id = ?""",
            (prediction_id,),
        ).fetchone()

    def open_scope_sibling_ids(self, detection_id, classifier_model,
                               labels_fingerprint, exclude_ids):
        """Ids in one label-set scope still ``pending``, ``alternative`` or ``accepted``.

        Review state is the active workspace's; ``exclude_ids`` are left out.
        """
        placeholders = ",".join("?" for _ in exclude_ids)
        return [row["id"] for row in self.conn.execute(
            f"""SELECT pr.id FROM predictions pr
                {prediction_review_join('pr')}
                WHERE pr.detection_id = ?
                  AND pr.classifier_model = ?
                  AND pr.labels_fingerprint = ?
                  AND pr.id NOT IN ({placeholders})
                  AND {prediction_review_status()}
                      IN ('pending', 'alternative', 'accepted')""",
            (self.workspace_id, detection_id, classifier_model,
             labels_fingerprint, *exclude_ids),
        )]

    def alternative_sibling_ids(self, detection_id, classifier_model,
                                labels_fingerprint, exclude_id):
        """Ids in one label-set scope marked ``alternative`` in the active workspace.

        ``exclude_id`` (the row being decided) is left out.
        """
        return [row["id"] for row in self.conn.execute(
            f"""SELECT pr.id
               FROM predictions pr
               {prediction_review_join('pr', required=True)}
               WHERE pr.detection_id = ?
                 AND pr.classifier_model = ?
                 AND pr.labels_fingerprint = ?
                 AND pr.id != ?
                 AND pr_rev.status = 'alternative'""",
            (self.workspace_id, detection_id, classifier_model,
             labels_fingerprint, exclude_id),
        ).fetchall()]

    def statuses_with_supersession(self, prediction_ids):
        """Current status and label-set currency of each named prediction.

        Rows carry ``prediction_id``, ``photo_id``, ``status`` (the active
        workspace's, ``pending`` without a review row) and ``is_superseded``
        (the row is not from its detection's latest label set).
        """
        ws = self.workspace_id
        rows = []
        for chunk in chunks(prediction_ids):
            placeholders = ",".join("?" for _ in chunk)
            rows.extend(self.conn.execute(
                f"""SELECT pr.id AS prediction_id, d.photo_id AS photo_id,
                           {prediction_review_status()} AS status,
                           (pr.labels_fingerprint != (
                               SELECT pr2.labels_fingerprint FROM predictions pr2
                               WHERE pr2.detection_id = pr.detection_id
                                 AND pr2.classifier_model = pr.classifier_model
                               ORDER BY pr2.created_at DESC, pr2.id DESC
                               LIMIT 1
                           )) AS is_superseded
                      FROM predictions pr
                      JOIN detections d ON d.id = pr.detection_id
                      {prediction_review_join('pr')}
                     WHERE pr.id IN ({placeholders})""",
                (ws, *chunk),
            ).fetchall())
        return rows

    def burst_group_members(self, group_id, classifier_model, exclude_id):
        """The other members of a burst group for one classifier model.

        Rows (``id``, ``photo_id``, ``status``) for predictions in
        ``group_id`` in the active workspace, on photos it can see, other
        than ``exclude_id``, in id order.
        """
        ws = self.workspace_id
        return self.conn.execute(
            f"""SELECT pr.id, d.photo_id,
                      {prediction_review_status()} AS status
               FROM predictions pr
               {prediction_review_join('pr', required=True)}
               JOIN detections d ON d.id = pr.detection_id
               JOIN photos ph ON ph.id = d.photo_id
               JOIN photo_workspace_visibility wf
                 ON wf.photo_id = ph.id AND wf.workspace_id = ?
               WHERE pr_rev.group_id = ? AND pr.classifier_model = ?
                 AND pr.id != ?
               ORDER BY pr.id""",
            (ws, ws, group_id, classifier_model, exclude_id),
        ).fetchall()

    def count_in_workspace(self):
        """How many predictions sit on photos the active workspace can see.

        Predictions are global; the workspace scope is the detection ->
        photo -> ``photo_workspace_visibility`` join. Raises
        ``RuntimeError`` when no workspace is active.
        """
        return self.conn.execute(
            """SELECT COUNT(*) FROM predictions pr
               JOIN detections d ON d.id = pr.detection_id
               JOIN photos p ON p.id = d.photo_id
               JOIN photo_workspace_visibility wf
                 ON wf.photo_id = p.id AND wf.workspace_id = ?""",
            (self.workspace_id,),
        ).fetchone()[0]

    # -- classify job ---------------------------------------------------------
    #
    # The two prediction statements ``classify_job`` used to run on
    # ``db.conn``, SQL unchanged. Reached through ``db.predictions``.

    def replace_row(
        self, detection_id, classifier_model, labels_fingerprint, species,
        confidence, category, tax, raw_score,
    ):
        """``INSERT OR REPLACE`` one classifier output row, without committing.

        Keyed on the UNIQUE (detection_id, classifier_model,
        labels_fingerprint, species), so a re-classify refreshes the row in
        place. ``tax`` is the prediction's taxonomy dict (``scientific_name``,
        the ranks, ``taxon_id``) and ``raw_score`` lands in ``match_score``.
        The caller commits. Writes no review state.
        """
        self.conn.execute(
            """INSERT OR REPLACE INTO predictions
                (detection_id, classifier_model, labels_fingerprint, species,
                 confidence, category, scientific_name,
                 taxonomy_kingdom, taxonomy_phylum, taxonomy_class,
                 taxonomy_order, taxonomy_family, taxonomy_genus, source_taxon_id,
                 match_score)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
            (
                detection_id,
                classifier_model,
                labels_fingerprint,
                species,
                confidence,
                category,
                tax.get("scientific_name"),
                tax.get("kingdom"),
                tax.get("phylum"),
                tax.get("class"),
                tax.get("order"),
                tax.get("family"),
                tax.get("genus"),
                tax.get("taxon_id"),
                raw_score,
            ),
        )

    def id_for_key(self, detection_id, classifier_model, labels_fingerprint, species):
        """The id of the prediction with this cache key, or None.

        ``species IS ?``, so a NULL species matches a NULL row.
        """
        row = self.conn.execute(
            """SELECT id FROM predictions
               WHERE detection_id = ? AND classifier_model = ?
                 AND labels_fingerprint = ? AND species IS ?""",
            (detection_id, classifier_model, labels_fingerprint, species),
        ).fetchone()
        return row["id"] if row else None
