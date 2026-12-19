"""Persistence for moving photos/folders and merging staged trees into archives.

Covers saved move rules, the folder-path and photo-folder rewrites a move
performs, the move-rule match query, the sync-only grants a merge records for
sibling workspaces (and the grant lookup behind
``Database._photo_syncable_in_workspace``), and the staged-tree -> archive
reconciliation with the per-collision state transfers it runs. It also holds
the catalog reads and writes of ``move.py``'s file-move jobs (reached through
``db.moves_merge``), which leave every commit to the caller so the commit
points stay among the filesystem steps they guard.

Keyword re-tagging goes through the provenance writer
(``KeywordProvenanceRepository.tag``, whose upsert folds provenance), so the
keyword-provenance contract (``test_keyword_provenance_contract``) sees every
re-tag call site; ``carry_keyword_associations_for_merge`` is one of its
listed provenance-carrying writers. Embedded associations carried here use
the shared provenance fold. The merge and ``move_folder_path`` call
``FolderRepository.relink_parents_by_path`` mid-transaction, bound when the
façade builds the repository; the merge's workspace-link and new-images
hooks arrive per call. Calls within this domain (the GPS-review and edit-recipe carries
inside ``transfer_review_state``, the merge's per-collision transfers) go
through the repository itself.

Everything is catalog-wide (folders, photos and keywords are global); the few
workspace-scoped reads take the workspace id, or a callable that resolves it,
from the caller. The path helpers come from ``db`` and are injected, since this
module imports no ``db`` code.
"""

import logging
import os
from collections.abc import Callable
from dataclasses import dataclass, field

from keyword_normalization import keyword_match_key
from repositories import UNSET
from repositories.identity_alternatives import (
    merge_candidate_names,
    remap_identity_for_photo_merge,
    remap_identity_keyword_intents,
)
from repositories.keyword_provenance import KeywordProvenanceRepository
from repositories.keyword_source import keyword_source_max
from repositories.photo_keywords import PhotoKeywordRepository
from repositories.photo_review import PhotoReviewRepository
from repositories.photo_row_deletion import photo_row_deletion
from repositories.photo_visibility import (
    keep_photo_visible_across_folder_change,
    remap_photo_visibility,
)
from repositories.species_provenance import SpeciesProvenanceRepository

log = logging.getLogger(__name__)


class MovesMergeRepository:
    def __init__(self, conn, *, subtree_prefix, subtree_relative, join_subtree_path,
                 relink_parents_by_path):
        self.conn = conn
        self._subtree_prefix = subtree_prefix
        self._subtree_relative = subtree_relative
        self._join_subtree_path = join_subtree_path
        # ``FolderRepository.relink_parents_by_path`` (resolved at call time).
        self.relink_parents_by_path = relink_parents_by_path


    def carry_keyword_associations_for_merge(self, losing_id, surviving_id, by_key):
        """Apply the losing row's winning keyword ops to the survivor's tags.

        ``by_key`` is the grouping built by
        ``moves_merge.reconcile_conflicting_keyword_edits``; rows it has already
        deleted are skipped by id. Only keys whose newest surviving change
        sits on the losing photo are applied -- when the survivor holds the
        newer change its own association already reflects it.
        """
        live = self.live_pending_change_ids(losing_id, surviving_id)

        def _flatten(photo_slot):
            out = []
            for ws_sides in photo_slot.values():
                out.extend(ws_sides["add"] + ws_sides["remove"])
            return out

        for match_key, slot in by_key.items():
            loser = [r for r in _flatten(slot[losing_id]) if r["id"] in live]
            if not loser:
                continue
            survivor = [
                r for r in _flatten(slot[surviving_id]) if r["id"] in live
            ]

            def key(r):
                return (r["created_at"] or "", r["id"])

            newest_loser = max(loser, key=key)
            if survivor and key(max(survivor, key=key)) > key(newest_loser):
                continue
            if newest_loser["change_type"] == "keyword_add":
                # The association the add already wrote is about to be
                # deleted with the losing photo. Re-point it at the
                # survivor. If it is somehow absent the catalog is already
                # inconsistent and there is no id to carry -- leave it to
                # the sync rather than guessing a keyword by name.
                for kw_id in self.photo_keyword_ids_matching(
                        losing_id, match_key):
                    source = keyword_source_max(
                        self.photo_keyword_source(losing_id, kw_id))
                    KeywordProvenanceRepository(self.conn).tag(surviving_id, kw_id, source=source)
                    SpeciesProvenanceRepository(self.conn).carry(losing_id, surviving_id, keyword_id=kw_id)
            elif newest_loser["change_type"] == "keyword_remove":
                for kw_id in self.photo_keyword_ids_matching(
                        surviving_id, match_key):
                    PhotoKeywordRepository(self.conn).untag(surviving_id, kw_id)

    def create_rule(self, name, destination, criteria):
        """Insert a move rule (no commit). Returns the rule id."""
        import json as _json
        cur = self.conn.execute(
            "INSERT INTO move_rules (name, destination, criteria) VALUES (?, ?, ?)",
            (name, destination, _json.dumps(criteria)),
        )
        return cur.lastrowid

    def get_rule(self, rule_id):
        """Return one move rule row, or None."""
        return self.conn.execute(
            "SELECT * FROM move_rules WHERE id = ?", (rule_id,)
        ).fetchone()

    def list_rules(self):
        """Return every move rule row ordered by name."""
        return self.conn.execute(
            "SELECT * FROM move_rules ORDER BY name"
        ).fetchall()

    def update_rule(self, rule_id, name=UNSET, destination=UNSET, criteria=UNSET):
        """Update the given fields (no commit); no-op when none are given."""
        import json as _json
        sets, params = [], []
        if name is not UNSET:
            sets.append("name = ?")
            params.append(name)
        if destination is not UNSET:
            sets.append("destination = ?")
            params.append(destination)
        if criteria is not UNSET:
            sets.append("criteria = ?")
            params.append(_json.dumps(criteria))
        if not sets:
            return
        params.append(rule_id)
        self.conn.execute(f"UPDATE move_rules SET {', '.join(sets)} WHERE id = ?", params)

    def delete_rule(self, rule_id):
        """Delete a move rule (no commit)."""
        self.conn.execute("DELETE FROM move_rules WHERE id = ?", (rule_id,))

    def touch_rule(self, rule_id):
        """Stamp ``last_run_at`` (no commit)."""
        self.conn.execute(
            "UPDATE move_rules SET last_run_at = datetime('now') WHERE id = ?",
            (rule_id,),
        )

    def batch_update_photo_folder(self, photo_ids, target_folder_id):
        """Repoint ``photo_ids`` at ``target_folder_id`` (no commit)."""
        if not photo_ids:
            return
        placeholders = ",".join("?" for _ in photo_ids)
        self.conn.execute(
            f"UPDATE photos SET folder_id = ? WHERE id IN ({placeholders})",
            [target_folder_id] + list(photo_ids),
        )

    def filename_collisions(self, photo_ids, target_folder_id):
        """Check if any photo filenames already exist in the target folder.

        Returns list of dicts with photo_id and filename for conflicts.
        """
        if not photo_ids:
            return []
        placeholders = ",".join("?" for _ in photo_ids)
        rows = self.conn.execute(
            f"""SELECT p.id AS photo_id, p.filename
                FROM photos p
                WHERE p.id IN ({placeholders})
                  AND EXISTS (
                    SELECT 1 FROM photos t
                    WHERE t.folder_id = ? AND t.filename = p.filename
                  )""",
            list(photo_ids) + [target_folder_id],
        ).fetchall()
        return [dict(r) for r in rows]

    def move_folder_path(self, folder_id, new_path, new_name=None):
        """Update a folder's path and cascade to all children; commit.

        Unlike ``folder_merges.relocate`` (which only updates missing
        children), this updates ALL child folders regardless of status.
        ``new_name`` is used when the root folder is renamed as part of the
        move; descendants keep their existing names.

        ``relink_parents_by_path`` runs after every path has changed and before
        the provenance rewrite, inside the same transaction.
        """
        old_row = self.conn.execute(
            "SELECT path FROM folders WHERE id = ?", (folder_id,)
        ).fetchone()
        if not old_row:
            return
        old_path = old_row["path"]
        if new_name is None:
            self.conn.execute(
                "UPDATE folders SET path = ? WHERE id = ?", (new_path, folder_id)
            )
        else:
            self.conn.execute(
                "UPDATE folders SET path = ?, name = ? WHERE id = ?",
                (new_path, new_name, folder_id),
            )
        children = self.conn.execute(
            """SELECT id, path FROM folders
               WHERE substr(REPLACE(path, '\\', '/'), 1, ?) = ?""",
            (len(self._subtree_prefix(old_path)), self._subtree_prefix(old_path)),
        ).fetchall()
        rebased_paths = [(old_path, new_path)]
        for child in children:
            child_new = self._join_subtree_path(
                new_path, self._subtree_relative(child["path"], old_path)
            )
            self.conn.execute(
                "UPDATE folders SET path = ? WHERE id = ?", (child_new, child["id"])
            )
            rebased_paths.append((child["path"], child_new))
        # Browse and subtree filters follow parent_id, not path. Re-link only
        # after all paths have changed so the moved tree follows its new
        # ancestors instead of staying nested under the source parent.
        self.relink_parents_by_path([folder_id] + [c["id"] for c in children])
        # Cascade the rename into ``photos.last_move_source_folder_path`` too.
        # That column stores the STORED source folder path a destination photo
        # was moved from, and the same-stem developed-render collision guard
        # in ``move_photos`` (see ``destination_stem_origins``) compares it to
        # a candidate move's ``src_dir``. Without this cascade, renaming the
        # source folder frees its old path for reuse — e.g. a card remounted
        # at ``/CARD`` after its earlier folder row was renamed to
        # ``/CARD.bak`` — and a new unrelated photo scanned back at ``/CARD``
        # would compare equal to the stale stored origin and slip past the
        # collision guard, letting two unrelated destination rows share the
        # developed-output lookup by folder+stem. Rebasing preserves the real
        # provenance relationship: the destination photo still shares its
        # render with any sibling that stays behind in the RENAMED folder.
        for prior_path, updated_path in rebased_paths:
            if prior_path == updated_path:
                continue
            self.conn.execute(
                "UPDATE photos SET last_move_source_folder_path = ? "
                "WHERE last_move_source_folder_path = ?",
                (updated_path, prior_path),
            )

    def query_rule_matches(self, criteria, workspace_id, min_detector_confidence):
        """Return photo ids in ``workspace_id`` matching move-rule ``criteria``.

        ``min_detector_confidence`` is the workspace-effective
        ``detector_confidence``, resolved by the caller only when
        ``criteria`` has ``has_predictions``.
        """
        conditions = ["wf.workspace_id = ?"]
        params = [workspace_id]
        joins = ["JOIN photo_workspace_visibility wf ON wf.photo_id = p.id",
                 "JOIN folders f ON f.id = p.folder_id AND f.status IN ('ok', 'partial')"]

        if "rating_min" in criteria:
            conditions.append("p.rating >= ?")
            params.append(criteria["rating_min"])
        if "flag" in criteria:
            conditions.append("p.flag = ?")
            params.append(criteria["flag"])
        if "folder_ids" in criteria and criteria["folder_ids"]:
            fph = ",".join("?" for _ in criteria["folder_ids"])
            conditions.append(f"p.folder_id IN ({fph})")
            params.extend(criteria["folder_ids"])
        if "has_predictions" in criteria:
            # Predictions no longer carry photo_id/workspace_id — they reference
            # a global detection, which references the photo. Workspace scoping
            # is already enforced by the outer workspace_folders JOIN, so the
            # EXISTS only needs to link prediction → detection → this photo.
            #
            # Apply the workspace-effective detector_confidence floor so the
            # rule matches what the UI actually shows: a photo whose only
            # predictions sit on below-threshold detections must NOT count
            # as "has predictions".
            move_min_conf = min_detector_confidence
            if criteria["has_predictions"]:
                conditions.append(
                    "EXISTS (SELECT 1 FROM predictions pr "
                    "JOIN detections d ON d.id = pr.detection_id "
                    "WHERE d.photo_id = p.id "
                    "  AND (d.detector_confidence >= ? OR d.kept_subject = 1) AND d.subject_verdict IS NULL)"
                )
                params.append(move_min_conf)
            else:
                conditions.append(
                    "NOT EXISTS (SELECT 1 FROM predictions pr "
                    "JOIN detections d ON d.id = pr.detection_id "
                    "WHERE d.photo_id = p.id "
                    "  AND (d.detector_confidence >= ? OR d.kept_subject = 1) AND d.subject_verdict IS NULL)"
                )
                params.append(move_min_conf)
        if "imported_before" in criteria:
            conditions.append("p.timestamp < ?")
            params.append(criteria["imported_before"])
        if "species" in criteria and criteria["species"]:
            sph = ",".join("?" for _ in criteria["species"])
            joins.append("JOIN photo_keywords pk ON pk.photo_id = p.id")
            joins.append("JOIN keywords k ON k.id = pk.keyword_id AND k.is_species = 1")
            conditions.append(f"k.name IN ({sph})")
            params.extend(criteria["species"])

        join_sql = "\n".join(joins)
        where_sql = " AND ".join(conditions)
        rows = self.conn.execute(
            f"SELECT DISTINCT p.id FROM photos p {join_sql} WHERE {where_sql}",
            params,
        ).fetchall()
        return [r["id"] for r in rows]

    def newest_location_change_key(self, photo_id):
        """Sort key of the newest queued ``location`` change on ``photo_id``.

        ``None`` when the photo has no queued location change. The key is
        ``(created_at, id)`` so two changes queued inside the same
        ``datetime('now')`` second still order by insertion — the merge
        below decides which of two competing assignments is the user's
        latest intent, and a same-second tie must not fall back to
        "whichever row happens to be getting deleted". A NULL
        ``created_at`` (possible on rows written before the column had a
        default) sorts as the empty string, i.e. oldest.
        """
        row = self.conn.execute(
            "SELECT id, created_at FROM pending_changes "
            "WHERE photo_id = ? AND change_type = 'location' "
            "ORDER BY created_at DESC, id DESC LIMIT 1",
            (photo_id,),
        ).fetchone()
        if row is None:
            return None
        return (row["created_at"] or "", row["id"])

    def prepare_location_transfer(self, losing_id, surviving_id):
        """Return ``losing_id``'s location keyword ids and drop the survivor's.

        Deletes ``surviving_id``'s links to ``type='location'`` keywords without
        committing; the caller re-tags the returned ids through the
        provenance writer (``keyword_provenance.tag``) so they carry the
        provenance fold.
        """
        losing_kw_ids = [
            r["keyword_id"] for r in self.conn.execute(
                "SELECT pk.keyword_id FROM photo_keywords pk "
                "JOIN keywords k ON k.id = pk.keyword_id "
                "WHERE pk.photo_id = ? AND k.type = 'location'",
                (losing_id,),
            ).fetchall()
        ]
        self.conn.execute(
            "DELETE FROM photo_keywords WHERE photo_id = ? "
            "AND keyword_id IN ("
            "  SELECT id FROM keywords WHERE type = 'location')",
            (surviving_id,),
        )
        return losing_kw_ids

    # The remap lands both rows' queued keyword changes on one photo, and
    # ``sync._plan_photo_sync`` folds a photo's changes into sets. An
    # ``keyword_add`` and a ``keyword_remove`` that share a normalized
    # match key then look exactly like a normalization rename:
    # ``_remove_planned_keywords`` strips the flat entry and
    # ``add_keywords`` writes it straight back, so the keyword survives
    # and BOTH queue rows are cleared as successfully written. A newer
    # removal queued on one row would be silently reversed by an older
    # addition queued on the other.
    #
    # Resolved the same way as the location state: the newest opposing
    # intent wins, by ``(created_at, id)``, and every older opposing row
    # is deleted. Resolved across every workspace AND across both
    # photos, not per workspace or per photo: ``photo_keywords`` and the
    # sidecar are both global, so once the remap lands both rows on one
    # photo an add in workspace A and a remove in workspace B are two
    # intents for one file and only the newer can be honored -- keeping
    # both would just hand the outcome to whichever workspace syncs
    # last. A photo that already holds an add in one workspace and a
    # remove in another before the merge is the same shape once the
    # merge collapses them onto the survivor, so the older row has to
    # go too, not just the losing photo's row for that key.
    #
    # A photo that holds BOTH directions for a key in ONE workspace's
    # queue is the deliberate rename pair ``_remove_planned_keywords``
    # exists to handle, so its two rows travel as one presence-asserting
    # atom -- the pair's net effect is "keep the tag with the canonical
    # spelling" -- rather than as opposing halves the merge is creating.
    # The pair reconciles or survives as one unit against every other
    # opposing intent, by the pair's newest row. The exemption stays
    # workspace-scoped -- an add in workspace A and a remove in
    # workspace B on the same photo are two intents competing across
    # workspaces, not a rename pair.
    #
    # The winning side's catalog state travels too. A ``keyword_add`` has
    # already inserted the ``photo_keywords`` row on its photo and a
    # ``keyword_remove`` has already deleted it -- the queue row only
    # records what the sidecar still owes. Remapping the row alone would
    # delete that association with the losing photo and leave the
    # survivor reporting the opposite of what the next sync writes to
    # XMP. ``keyword_remove_flat`` is deliberately excluded: it asks for
    # the stale flat ``dc:subject`` line to go, not the association.
    def reconcile_conflicting_keyword_edits(self, losing_id, surviving_id):
        """Drop the older of two opposing keyword edits before a remap.

        Returns the number of queue rows dropped.

        ``carry_keyword_associations`` is
        ``Database._carry_keyword_associations_for_merge``, which re-tags
        through the façade. Runs inside the caller's transaction.
        """
        rows = self.conn.execute(
            # ``keyword_remove_flat`` is deliberately absent. It asks for a
            # stale flat ``dc:subject`` line to go without touching the
            # association, and ``_remove_planned_keywords`` folds it
            # together with a paired add -- that combination is the
            # normalization rename working as designed, not two intents
            # competing.
            "SELECT id, photo_id, workspace_id, change_type, value, "
            "       created_at "
            "FROM pending_changes WHERE photo_id IN (?, ?) "
            "  AND change_type IN ('keyword_add', 'keyword_remove')",
            (losing_id, surviving_id),
        ).fetchall()
        if not rows:
            return 0
        # by_key[match_key][photo_id][workspace_id] = {"add": [...],
        # "remove": [...]}. Grouped by workspace inside each photo so the
        # rename-pair exemption below applies within a single workspace's
        # queue -- an add in workspace A and a remove in workspace B on the
        # same photo are two intents competing across workspaces, not a
        # normalization rename.
        by_key = {}
        for r in rows:
            if not r["value"]:
                continue
            key = keyword_match_key(r["value"])
            side = "add" if r["change_type"] == "keyword_add" else "remove"
            slot = by_key.setdefault(
                key, {losing_id: {}, surviving_id: {}})
            ws_slot = slot[r["photo_id"]].setdefault(
                r["workspace_id"], {"add": [], "remove": []})
            ws_slot[side].append(r)

        def _row_stamp(row):
            return (row["created_at"] or "", row["id"])

        def _collect_atoms(slot):
            """Split every row for one match key into atomic keep/remove units.

            A per-workspace rename pair (add + remove for the same key in
            one workspace's queue on ONE photo) is a normalization rename --
            its two rows together assert "keep the tag, canonicalize the
            spelling", so they travel as one keep-asserting atom stamped by
            its newest row. Every other row is a standalone intent and is
            its own atom on the side its ``change_type`` names. Atoms are
            pooled across both photos: once the remap lands them on one
            photo, an add in workspace A and a remove in workspace B are
            two intents for one global ``photo_keywords`` row and one
            sidecar, whether they started on the same photo or different
            photos.
            """
            keep_atoms, remove_atoms = [], []
            for photo_slot in slot.values():
                for ws_sides in photo_slot.values():
                    if ws_sides["add"] and ws_sides["remove"]:
                        rows = ws_sides["add"] + ws_sides["remove"]
                        keep_atoms.append(
                            (max(_row_stamp(r) for r in rows), rows))
                    else:
                        for r in ws_sides["add"]:
                            keep_atoms.append((_row_stamp(r), [r]))
                        for r in ws_sides["remove"]:
                            remove_atoms.append((_row_stamp(r), [r]))
            return keep_atoms, remove_atoms

        dropped = 0
        for match_key, slot in by_key.items():
            keep_atoms, remove_atoms = _collect_atoms(slot)
            if not keep_atoms or not remove_atoms:
                continue
            newest_keep = max(stamp for stamp, _ in keep_atoms)
            newest_remove = max(stamp for stamp, _ in remove_atoms)
            losing_side = (
                remove_atoms if newest_keep > newest_remove else keep_atoms)
            drop = [r for _, rows in losing_side for r in rows]
            for r in drop:
                self.conn.execute(
                    "DELETE FROM pending_changes WHERE id = ?", (r["id"],))
                dropped += 1
            log.info(
                "Merge reconciled opposing %r edits on photos %s/%s: "
                "dropped %d older queue row(s)",
                match_key, losing_id, surviving_id, len(drop),
            )
        self.carry_keyword_associations_for_merge(
            losing_id, surviving_id, by_key)
        return dropped

    def live_pending_change_ids(self, losing_id, surviving_id):
        """Ids of the pending changes still queued on either photo."""
        live = {
            r["id"] for r in self.conn.execute(
                "SELECT id FROM pending_changes WHERE photo_id IN (?, ?)",
                (losing_id, surviving_id),
            ).fetchall()
        }
        return live

    def photo_keyword_ids_matching(self, photo_id, match_key):
        """Keyword ids on ``photo_id`` whose name shares ``match_key``.

        Matched in Python rather than SQL: SQLite's ``LOWER`` is ASCII-only,
        so a case or diacritic variant would slip past a SQL comparison the
        same way it does in the collision tracker above.
        """
        return [
            r["keyword_id"] for r in self.conn.execute(
                "SELECT pk.keyword_id AS keyword_id, k.name AS name "
                "FROM photo_keywords pk "
                "JOIN keywords k ON k.id = pk.keyword_id "
                "WHERE pk.photo_id = ?",
                (photo_id,),
            ).fetchall()
            if keyword_match_key(r["name"]) == match_key
        ]

    def photo_keyword_source(self, photo_id: int, keyword_id: int) -> str | None:
        """The current claim carried by a winning merge association."""
        row = self.conn.execute('SELECT source FROM photo_keywords WHERE photo_id=? AND keyword_id=?',
                                (photo_id, keyword_id)).fetchone()
        return row['source'] if row else None

    def transfer_gps_review(self, losing_id, surviving_id):
        """Carry the newest GPS keep decision across an identity merge.

        Prefer the survivor on timestamp ties. The fingerprint still has to
        match its coordinates, assigned place and sidecar before review will
        suppress a discrepancy; moving the decision cannot bless new data.
        The caller owns the transaction and deletion of the losing row.
        """
        self.conn.execute("""
            INSERT INTO location_gps_reviews(photo_id, fingerprint, reviewed_at)
            SELECT ?, fingerprint, reviewed_at FROM location_gps_reviews WHERE photo_id = ?
            ON CONFLICT(photo_id) DO UPDATE SET
                fingerprint = excluded.fingerprint, reviewed_at = excluded.reviewed_at
            WHERE excluded.reviewed_at > location_gps_reviews.reviewed_at
        """, (surviving_id, losing_id))

    def _carry_review_history(self, losing_id, surviving_id, action, workspace_id):
        """Keep the winning edit undoable after the losing photo is deleted.

        If a batch included both copies, keep the survivor's own before
        value and snapshot. The losing item's foreign key will cascade.
        Only the workspace that supplied the winning decision can replay it.
        """
        moved = self.conn.execute(
            """UPDATE edit_history_items AS item SET photo_id = ?
               WHERE photo_id = ? AND edit_id IN
                     (SELECT id FROM edit_history WHERE action_type = ? AND workspace_id = ?)
                 AND NOT EXISTS (SELECT 1 FROM edit_history_items other
                                 WHERE other.edit_id = item.edit_id AND other.photo_id = ?)
               RETURNING edit_id""",
            (surviving_id, losing_id, action, workspace_id, surviving_id),
        ).fetchall()
        if action != "flag" or not moved:
            return
        # Replay validates the embedded photo id as well as the foreign key.
        # A comparison against the surviving copy would become a self-reference.
        for column in ("old_state", "new_state"):
            self.conn.executemany(
                f"""UPDATE flag_attribution_history SET {column} =
                       CASE WHEN json_extract({column}, '$.keeper_photo_id') = ?
                                 AND json_extract({column}, '$.keeper_deleted_at') IS NULL
                            THEN json_set({column}, '$.photo_id', ?, '$.keeper_photo_id', NULL, '$.comparison', NULL)
                            ELSE json_set({column}, '$.photo_id', ?) END
                    WHERE edit_id = ? AND photo_id = ? AND {column} IS NOT NULL""",
                [(surviving_id, surviving_id, surviving_id, row["edit_id"], losing_id) for row in moved],
            )
        self.conn.executemany(
            "UPDATE flag_attribution_history SET photo_id = ? WHERE edit_id = ? AND photo_id = ?",
            [(surviving_id, row["edit_id"], losing_id) for row in moved],
        )

    def _carry_unqueued_flag(self, losing_id, surviving_id):
        """Preserve an explicit catalog-only decision on an unreviewed duplicate."""
        review = PhotoReviewRepository(self.conn, None)
        notes = review.flag_attributions([losing_id, surviving_id])
        if losing_id not in notes or surviving_id in notes:
            return
        target = self.conn.execute("SELECT flag FROM photos WHERE id = ?", (surviving_id,)).fetchone()
        if target["flag"] not in (None, "none"):
            return
        review.transfer_flag_for_merge(losing_id, surviving_id, notes[losing_id]["flag"])
        self._carry_review_history(losing_id, surviving_id, "flag", notes[losing_id]["workspace_id"])

    def transfer_review_state(self, losing_id, surviving_id):
        """Carry queued rating / flag state onto the survivor by chronology.

        ``photos.rating`` and ``photos.flag`` are written at edit time and
        the queue row only records what the sidecar still owes. Remapping
        the row alone would leave the survivor's catalog columns untouched:
        the next sync writes the queued value into the sidecar and clears
        the row, and the catalog is left permanently disagreeing with the
        file on disk.

        Two rows of the same type on one photo are also a problem in their
        own right -- ``sync._plan_photo_sync`` keeps whichever it folds
        last -- so every row but the newest is dropped. The catalog column
        then takes that row's value, which is exactly what the sync will
        write.

        Queued edits take precedence. With no queued flag on either
        copy, preserve an explicit flag on an unreviewed duplicate even
        when flag sync is disabled.

        Returns the number of queue rows dropped.

        Also carries the GPS keep decision and the queued edit recipe
        (``transfer_gps_review`` / ``transfer_edit_recipe``). No commit.
        """
        self.transfer_gps_review(losing_id, surviving_id)
        dropped = 0
        for change_type, column in (("rating", "rating"), ("flag", "flag")):
            rows = self.conn.execute(
                "SELECT id, photo_id, workspace_id, value, created_at "
                "FROM pending_changes "
                "WHERE photo_id IN (?, ?) AND change_type = ?",
                (losing_id, surviving_id, change_type),
            ).fetchall()
            if not any(r["photo_id"] == losing_id for r in rows):
                if change_type == "flag" and not rows:
                    self._carry_unqueued_flag(losing_id, surviving_id)
                continue

            def key(r):
                return (r["created_at"] or "", r["id"])

            newest = max(rows, key=key)
            # Only adjudicate competition the merge itself creates: rows on
            # BOTH photos, which until now described two separate files and
            # from here describe one. Two rows already sharing a photo were
            # in that state before the merge and are not its business --
            # the same line the keyword path draws around a pre-existing
            # rename pair.
            #
            # When they do compete, resolve across every workspace.
            # ``photos.rating`` and ``photos.flag`` are single-valued global
            # columns and both rows now write the same sidecar, so keeping
            # one row per workspace would leave the file's final value to
            # whichever workspace syncs last -- disagreeing with the catalog
            # column either way.
            if len({r["photo_id"] for r in rows}) > 1:
                for r in rows:
                    if r["id"] == newest["id"]:
                        continue
                    self.conn.execute(
                        "DELETE FROM pending_changes WHERE id = ?",
                        (r["id"],))
                    dropped += 1
            value = newest["value"]
            if change_type == "rating":
                try:
                    value = int(value)
                except (TypeError, ValueError):
                    # A malformed queue row; ``sync_to_xmp`` skips it too.
                    continue
            else:
                value = value or "none"
            if change_type == "flag":
                PhotoReviewRepository(self.conn, None).transfer_flag_for_merge(
                    newest["photo_id"], surviving_id, value,
                )
            else:
                self.conn.execute(
                    f"UPDATE photos SET {column} = ? WHERE id = ?", (value, surviving_id),
                )
            if newest["photo_id"] == losing_id:
                self._carry_review_history(losing_id, surviving_id, change_type, newest["workspace_id"])
        dropped += self.transfer_edit_recipe(
            losing_id, surviving_id)
        if dropped:
            log.info(
                "Merge reconciled queued review state on photos %s/%s: "
                "dropped %d older queue row(s)",
                losing_id, surviving_id, dropped,
            )
        return dropped

    def transfer_edit_recipe(self, losing_id, surviving_id):
        """Carry a queued edit recipe's catalog row onto the survivor.

        ``photo_edit_recipes`` is written when the edit is made and the
        queue row carries the same JSON for the sidecar. The row cascades
        away with the losing photo, so remapping the queue row alone leaves
        ``get_photo_edit_recipe`` on the survivor reporting its older
        recipe -- or none -- while the sync writes the queued one to XMP
        and clears the row. The UI and any future render then disagree with
        the sidecar.

        The queue row's ``value`` is the recipe JSON itself, so the catalog
        row is rebuilt from the newest queued change rather than copied
        across; an empty value is the "recipe cleared" edit and deletes the
        survivor's row. Duplicates within one workspace are dropped as
        elsewhere -- ``_plan_photo_sync`` keeps whichever it folds last.

        Returns the number of queue rows dropped.
        """
        rows = self.conn.execute(
            "SELECT id, photo_id, workspace_id, value, created_at "
            "FROM pending_changes "
            "WHERE photo_id IN (?, ?) AND change_type = 'edit_recipe'",
            (losing_id, surviving_id),
        ).fetchall()
        if not any(r["photo_id"] == losing_id for r in rows):
            return 0

        def key(r):
            return (r["created_at"] or "", r["id"])

        dropped = 0
        newest = max(rows, key=key)
        # Same two conditions as the scalar columns: only rows spanning both
        # photos are competition this merge created, and when they do
        # compete it is resolved across every workspace -- one row per photo
        # in ``photo_edit_recipes``, one sidecar on disk.
        if len({r["photo_id"] for r in rows}) > 1:
            for r in rows:
                if r["id"] == newest["id"]:
                    continue
                self.conn.execute(
                    "DELETE FROM pending_changes WHERE id = ?", (r["id"],))
                dropped += 1
        recipe_json = newest["value"] or ""
        if not recipe_json:
            self.conn.execute(
                "DELETE FROM photo_edit_recipes WHERE photo_id = ?",
                (surviving_id,),
            )
        else:
            self.conn.execute(
                """INSERT INTO photo_edit_recipes
                       (photo_id, recipe_json, updated_at)
                   VALUES (?, ?, datetime('now'))
                   ON CONFLICT(photo_id) DO UPDATE SET
                       recipe_json = excluded.recipe_json,
                       updated_at = excluded.updated_at""",
                (surviving_id, recipe_json),
            )
        return dropped

    def link_survivor_for_sibling_edits(self, workspace_id, photo_id):
        """Grant a sibling workspace sync-only access to a remapped photo's folder.

        The collision loop remaps ``pending_changes`` by ``photo_id``, which
        also moves rows owned by workspaces other than the one running the
        merge. The merge links the destination subtree into the active
        workspace only, so without this a sibling workspace would be left
        holding a queued edit on a photo it cannot resolve:
        ``sync._resolve_xmp_paths`` builds its folder map from that
        workspace's ``folders.tree``, and a missing folder resolves to an
        empty path and fails every future sync as inaccessible — queued
        forever, with nothing saying why.

        Recorded in ``workspace_sync_only_photos`` rather than
        ``workspace_folders``. A ``workspace_folders`` link is library
        membership: every browse/library query joins on it by folder id
        alone, so any link -- root or not -- would make every photo sharing
        the survivor's folder visible in the sibling workspace, and the
        link would remain after the queued edit was synced. One queued
        edit on a colliding staged photo would permanently import an
        archive folder of unrelated photos into a workspace that never
        asked for it.

        Keyed by photo so the grant survives a later move: ``move_photos``
        rewrites ``photos.folder_id`` and knows nothing about this table, so
        a folder-keyed grant would stop applying the moment the active
        workspace moved the survivor -- the sibling's preserved edit would
        be unresolvable again, with nothing saying why.

        ``workspace_sync_only_photos`` is read only by
        ``get_sync_only_photo_paths``, which the sync engine consults
        one photo at a time (never as a folder-wide union) when building
        its sidecar-path map, and by ``_photo_syncable_in_workspace``.
        Every browse/library query stays folder-scoped through
        ``workspace_folders`` and sees no change.

        Returns ``True`` when a new grant was written.
        """
        row = self.conn.execute(
            "SELECT folder_id FROM photos WHERE id = ?", (photo_id,)
        ).fetchone()
        if row is None or row["folder_id"] is None:
            return False
        # Skip if the workspace already resolves this photo through its
        # normal library membership -- no sync-only grant is needed on top.
        already_linked = self.conn.execute(
            "SELECT 1 FROM workspace_folders "
            "WHERE workspace_id = ? AND folder_id = ?",
            (workspace_id, row["folder_id"]),
        ).fetchone()
        if already_linked is not None:
            return False
        already_grant = self.conn.execute(
            "SELECT 1 FROM workspace_sync_only_photos "
            "WHERE workspace_id = ? AND photo_id = ?",
            (workspace_id, photo_id),
        ).fetchone()
        if already_grant is not None:
            return False
        self.conn.execute(
            "INSERT OR IGNORE INTO workspace_sync_only_photos "
            "(workspace_id, photo_id) VALUES (?, ?)",
            (workspace_id, photo_id),
        )
        log.info(
            "Granted workspace %s sync-only access to photo %s so its "
            "preserved edits stay syncable after the archive merge",
            workspace_id, photo_id,
        )
        return True

    def sync_only_photo_paths(self, workspace_id):
        """Return ``{photo_id: folders.path}`` for ``workspace_id``'s sync-only grants."""
        rows = self.conn.execute(
            "SELECT sop.photo_id AS photo_id, f.path AS path "
            "FROM workspace_sync_only_photos sop "
            "JOIN photos p ON p.id = sop.photo_id "
            "JOIN folders f ON f.id = p.folder_id "
            "WHERE sop.workspace_id = ? "
            "  AND f.status IN ('ok', 'partial')",
            (workspace_id,),
        ).fetchall()
        return {r["photo_id"]: r["path"] for r in rows}

    def photo_has_sync_only_grant(self, photo_id, workspace_id):
        """True if ``workspace_id`` holds a ``workspace_sync_only_photos``
        grant on ``photo_id``. Library membership is the façade's check
        (``Database._photo_syncable_in_workspace``), made before this one.
        """
        row = self.conn.execute(
            "SELECT 1 FROM workspace_sync_only_photos "
            "WHERE photo_id = ? AND workspace_id = ?",
            (photo_id, workspace_id),
        ).fetchone()
        return row is not None

    # -- The file-move jobs in ``move.py`` -----------------------------------
    #
    # ``move.py`` copies and deletes originals between these reads and writes,
    # so none of them commits on its own: the caller keeps every commit point
    # where it sits among the filesystem steps (a photo's repoint is one
    # ``with db.transaction():`` in ``move.photos``).

    def folders_except(self, folder_id):
        """Cursor over ``(id, path)`` of every folder but ``folder_id``.

        Returned unfetched so a caller that stops at the first match reads no
        further rows.
        """
        return self.conn.execute(
            "SELECT id, path FROM folders WHERE id != ?", (folder_id,)
        )

    def folder_path_row(self, folder_id):
        """The folder's row (``path``), or None for an unknown id."""
        return self.conn.execute(
            "SELECT path FROM folders WHERE id = ?", (folder_id,)
        ).fetchone()

    def folder_source_row(self, folder_id):
        """The folder's row (``id``, ``path``, ``name``), or None."""
        return self.conn.execute(
            "SELECT id, path, name FROM folders WHERE id = ?", (folder_id,)
        ).fetchone()

    def folder_id_row(self, path):
        """The row (``id``) of the folder stored at exactly ``path``, or None."""
        return self.conn.execute(
            "SELECT id FROM folders WHERE path = ?", (path,)
        ).fetchone()

    def insert_folder_if_absent(self, path, name, parent_id):
        """``INSERT OR IGNORE`` a folder row with no workspace link; no commit.

        Returns the cursor, whose ``rowcount`` is 0 when ``path`` already had
        a row and whose ``lastrowid`` is the new id otherwise.
        """
        return self.conn.execute(
            "INSERT OR IGNORE INTO folders (path, name, parent_id) VALUES (?, ?, ?)",
            (path, name, parent_id),
        )

    def folder_paths_below(self, base):
        """``(path, relative)`` for every folder strictly below ``base``.

        Matches like ``move_folder_path``'s cascade: either separator, so a
        Windows catalog (``C:\\Photos\\Birds\\Day 1``) matches too, and a
        literal prefix, so ``_`` and ``%`` in ``base`` are not wildcards.
        ``relative`` is the path below ``base``, ``/``-separated for Windows;
        POSIX backslashes, including a trailing one in ``base``, stay literal.

        The SQL ``REPLACE`` fold is only a prefilter: a literal
        ``base + separator`` containment check in Python then rejects any
        row whose stored path is not actually under ``base``. ``\\`` is a
        legal filename character on POSIX, so a POSIX base (one that
        starts with ``/``) treats only ``/`` as a separator — otherwise a
        base like ``/archive/a\\b`` would wrongly match the unrelated
        subtree ``/archive/a/b/...``, and the base's own siblings whose
        names begin with its stem plus ``\\`` would be read as its
        children.
        """
        prefix = self._subtree_prefix(base)
        rows = self.conn.execute(
            "SELECT path FROM folders "
            "WHERE substr(REPLACE(path, '\\', '/'), 1, ?) = ?",
            (len(prefix), prefix),
        ).fetchall()
        posix = base.startswith("/")
        stem = base.rstrip("/") if posix else base.replace("\\", "/").rstrip("/")
        return [(row["path"], row["path"][len(stem) + 1:] if posix
                 else self._subtree_relative(row["path"], base))
                for row in rows
                if (row["path"] if posix else row["path"].replace("\\", "/"))
                .startswith(stem + "/")]

    def date_move_subtree_photos(self, folder_id, descendant_predicate,
                                 descendant_params, sql_functions=()):
        """Date-planning columns of the photos in a folder and its descendants.

        ``descendant_predicate`` is SQL over folder alias ``f`` with
        ``descendant_params``; ``sql_functions`` are ``(name, narg, func)``
        registered on the connection first, for predicates that call into
        Python (the caller's alias-aware containment test).
        """
        for name, narg, func in sql_functions:
            self.conn.create_function(name, narg, func)
        return self.conn.execute(
            f"""SELECT p.id, p.filename, p.exif_data, p.timestamp, p.file_mtime
           FROM photos p
           JOIN folders f ON f.id = p.folder_id
           WHERE f.id = ?
              OR {descendant_predicate}
           ORDER BY p.id""",
            (folder_id, *descendant_params),
        ).fetchall()

    def measurements_at_risk(self, photo_ids):
        ids = list(set(photo_ids))
        masks = eyes = 0
        for start in range(0, len(ids), 500):
            chunk = ids[start:start + 500]
            for row in self.conn.execute(
                f"""SELECT p.mask_path IS NOT NULL OR EXISTS (
                           SELECT 1 FROM photo_masks m WHERE m.photo_id=p.id AND m.set_aside_by IS NULL),
                           p.eye_kp_fingerprint IS NOT NULL OR p.eye_x IS NOT NULL OR p.eye_tenengrad IS NOT NULL
                    FROM photos p WHERE p.id IN ({','.join('?' * len(chunk))})""", chunk,
            ):
                masks += row[0]
                eyes += row[1]
        return masks, eyes

    def pending_analysis_sizes(self, photo_ids):
        """Do not load the move history for a catalog-only preview."""
        ids = sorted(set(photo_ids))
        sizes = []
        for start in range(0, len(ids), 500):
            chunk = ids[start:start + 500]
            sizes.extend(row["byte_count"] for row in self.conn.execute(
                f"""SELECT a.destination, a.byte_count, f.path, p.filename
                    FROM analysis_moves a JOIN photos p ON p.id=a.photo_id
                    JOIN folders f ON f.id=p.folder_id
                    WHERE a.confirmed=1 AND a.sha256 IS NOT NULL
                    AND a.photo_id IN ({','.join('?' * len(chunk))})""", chunk,
            ) if os.path.join(row["path"], row["filename"]) == row["destination"])
        return sizes

    def analysis_moves(self, photo_ids):
        """Only return associations for the current mapping, including incomplete moves."""
        rows = {}
        ids = list(set(photo_ids))
        for start in range(0, len(ids), 500):
            chunk = ids[start:start + 500]
            for row in self.conn.execute(
                f"""SELECT a.*, f.path, p.filename FROM analysis_moves a
                    JOIN photos p ON p.id=a.photo_id JOIN folders f ON f.id=p.folder_id
                    WHERE a.photo_id IN ({','.join('?' * len(chunk))})""", chunk,
            ):
                if os.path.join(row["path"], row["filename"]) == row["destination"]:
                    rows[row["photo_id"]] = dict(row)
        return rows

    def analyzed_move_ids(self, photo_ids):
        ids = list(photo_ids)
        result = set()
        for start in range(0, len(ids), 500):
            chunk = ids[start:start + 500]
            result.update(row[0] for row in self.conn.execute(
                f"SELECT DISTINCT photo_id FROM detections WHERE photo_id IN ({','.join('?' * len(chunk))})",
                chunk,
            ))
        return result

    def stage_analysis_moves(self, ids, records):
        self.conn.executemany("DELETE FROM analysis_moves WHERE photo_id=?", ((pid,) for pid in ids))
        self.conn.executemany(
            """INSERT INTO analysis_moves
               (photo_id, destination, attempt, ancestors, pin, sha256, byte_count)
               SELECT p.id, ?, ?, ?, ?, ?, ? FROM photos p JOIN folders f ON f.id=p.folder_id
               WHERE p.id=? AND f.path=? AND p.filename=?""", records,
        )

    def confirm_analysis_moves(self, attempt):
        self.conn.execute("UPDATE analysis_moves SET confirmed=1 WHERE attempt=?", (attempt,))

    def subtree_photo_rows(self, src_path, prefix):
        """Photos stored at ``src_path`` or whose folder's separator-folded
        path starts with ``prefix``, with their folder path; a prefilter.
        """
        return self.conn.execute(
            """SELECT p.id, p.filename, p.file_mtime, p.file_size,
                  f.path AS folder_path
           FROM photos p JOIN folders f ON f.id = p.folder_id
           WHERE f.path = ?
              OR substr(REPLACE(f.path, '\\', '/'), 1, ?) = ?""",
            (src_path, len(prefix), prefix),
        ).fetchall()

    def photo_ids_under_path(self, src_path):
        """Rows (``id``) of photos in the folder at ``src_path`` or ``LIKE src_path/%``."""
        return self.conn.execute(
            """SELECT p.id FROM photos p
               JOIN folders f ON f.id = p.folder_id
               WHERE f.path = ? OR f.path LIKE ?""",
            (src_path, src_path + "/%"),
        ).fetchall()

    def move_provenance_in_folder(self, folder_id):
        """Cursor over ``(filename, last_move_source_folder_path)`` in a folder."""
        return self.conn.execute(
            "SELECT filename, last_move_source_folder_path "
            "FROM photos WHERE folder_id = ?",
            (folder_id,),
        )

    def filenames_in_folder(self, folder_id):
        """Cursor over the ``filename`` of every photo in a folder."""
        return self.conn.execute(
            "SELECT filename FROM photos WHERE folder_id = ?",
            (folder_id,),
        )

    def photos_moved_from(self, src_dir):
        """Cursor over ``(id, filename)`` of photos whose last move came from ``src_dir``."""
        return self.conn.execute(
            "SELECT id, filename FROM photos "
            "WHERE last_move_source_folder_path = ?",
            (src_dir,),
        )

    def clear_move_source(self, photo_ids):
        """Null ``last_move_source_folder_path`` on the given photos; no commit."""
        placeholders = ",".join("?" for _ in photo_ids)
        self.conn.execute(
            f"UPDATE photos SET "
            f"last_move_source_folder_path = NULL "
            f"WHERE id IN ({placeholders})",
            photo_ids,
        )

    def repoint_moved_photo(self, photo_id, dest_folder_id, src_dir):
        """Point a moved photo at its new folder and record where it came from."""
        self.conn.execute(
            "UPDATE photos SET folder_id = ?, "
            "last_move_source_folder_path = ? WHERE id = ?",
            (dest_folder_id, src_dir, photo_id),
        )

    def restamp_photo_mtimes(self, mtime_updates):
        """Correct ``file_mtime`` and the working-copy markers pinned to it; no commit.

        ``mtime_updates`` holds ``(fresh, photo_id, stale, size)``; a row moves
        only while it still has ``stale``/``size``, and a working-copy
        eviction/failure marker moves with it only when pinned to ``stale``.
        Returns the number of photo rows updated.
        """
        cursor = self.conn.executemany(
            "UPDATE photos SET file_mtime = ?,"
            " working_copy_evicted_mtime = CASE"
            "   WHEN working_copy_evicted_mtime IS ? THEN ?"
            "   ELSE working_copy_evicted_mtime END,"
            " working_copy_failed_mtime = CASE"
            "   WHEN working_copy_failed_mtime IS ? THEN ?"
            "   ELSE working_copy_failed_mtime END"
            " WHERE id = ? AND file_mtime IS ? AND file_size IS ?",
            [(fresh, stale, fresh, stale, fresh, photo_id, stale, size)
             for fresh, photo_id, stale, size in mtime_updates],
        )
        return cursor.rowcount

    def restamp_offline_original_mtimes(self, mtime_updates):
        """Move ``offline_originals.source_mtime`` pinned to the corrected
        timestamp, for a file of the same size; no commit.

        ``mtime_updates`` holds ``(fresh, photo_id, stale, size)``.
        """
        self.conn.executemany(
            "UPDATE offline_originals SET source_mtime = ?"
            " WHERE photo_id = ? AND source_mtime IS ? AND source_size IS ?",
            mtime_updates,
        )

    def thumb_paths_for_ids(self, photo_ids):
        """Rows (``id``, ``thumb_path``) of the given photos that have a thumbnail."""
        placeholders = ",".join(["?"] * len(photo_ids))
        return self.conn.execute(
            f"SELECT id, thumb_path FROM photos"
            f" WHERE id IN ({placeholders})"
            f" AND thumb_path IS NOT NULL",
            photo_ids,
        ).fetchall()

    def prepare_staged_tree_merge(
            self, staged_root_id, archive_path, *, workspace_id_fn,
            root_ancestor_exists, root_descendant_exists,
            prune_nonroot_links_outside_roots,
            materialize_workspace_descendants, add_workspace_folder,
            case_insensitive_root, move_location_state, KEYWORD_SOURCE_CONFLICT_SQL):
        """Prepare a staged-tree fold: ``(merge, staged_folders)``, or None.

        None when the staged root is gone. Otherwise the archive base is
        linked and missing intermediates materialized, each through its own
        unit of work (``add_workspace_folder`` and friends): partial progress
        on preparing the archive tree is a valid state a retry can build on.
        The fold itself (:meth:`fold_staged_tree`) is the caller's one unit.

        See ``services.moves_merge.merge_staged_tree_into_archive`` for the
        contract. The keyword arguments are the façade methods, service
        functions and hooks the body composes, passed in so monkeypatches of
        them and ``move._case_insensitive_root`` still apply, and so the
        workspace is resolved only after the staged-root lookup:

        * ``workspace_id_fn`` -> ``Database.require_workspace_id``
        * ``root_ancestor_exists`` / ``root_descendant_exists`` ->
          ``db.workspace_folders.root_{ancestor,descendant}_exists``
        * ``prune_nonroot_links_outside_roots`` ->
          ``services.moves_merge.prune_ws_nonroot_links_outside_roots``
        * ``materialize_workspace_descendants``, ``add_workspace_folder`` ->
          the ``services.workspace_folders`` functions of the same name, bound
          to the database (inside the fold's unit the link is a savepoint)
        * ``case_insensitive_root`` -> ``move._case_insensitive_root``
        * ``move_location_state`` -> ``Database._move_location_state_for_merge``
          (the per-collision keyword-edit, review-state and sibling-link
          transfers are this repository's own methods)
        * ``KEYWORD_SOURCE_CONFLICT_SQL`` -> the shared association provenance fold
        """
        staged_root = self.conn.execute(
            "SELECT path FROM folders WHERE id = ?", (staged_root_id,)
        ).fetchone()
        if not staged_root:
            return None
        staged_root_path = staged_root["path"]
        ws = workspace_id_fn()
        merge = _StagedTreeMerge(
            self, ws, staged_root_path, archive_path,
            KEYWORD_SOURCE_CONFLICT_SQL=KEYWORD_SOURCE_CONFLICT_SQL,
            root_ancestor_exists=root_ancestor_exists,
            root_descendant_exists=root_descendant_exists,
            prune_nonroot_links_outside_roots=(
                prune_nonroot_links_outside_roots),
            materialize_workspace_descendants=(
                materialize_workspace_descendants),
            add_workspace_folder=add_workspace_folder,
            case_insensitive_root=case_insensitive_root,
            move_location_state=move_location_state,
            reconcile_keyword_edits=self.reconcile_conflicting_keyword_edits,
            transfer_review_state=self.transfer_review_state,
            link_survivor_for_sibling_edits=self.link_survivor_for_sibling_edits,
        )
        merge.link_archive_base()
        merge.materialize_missing_intermediates()
        return merge, merge.snapshot_staged_folders()

    def fold_staged_tree(self, merge, staged_folders):
        """Reparent the staged folders and photos into the archive; return counts.

        No commit: the caller runs this as one unit of work, so a mid-run
        exception (unexpected row shape, an error from the
        case-insensitivity probe, ...) rolls the whole fold back instead of
        leaving half-reparented folders and photos for a later commit.
        """
        # Every photo row the fold drops leaves its collections (or
        # follows its survivor into them) when this block exits.
        with photo_row_deletion(self.conn) as merge.photo_rows:
            for sf in staged_folders:
                merge.fold_staged_folder(sf)
            merge.delete_folded_staged_folders()
            merge.link_survivors_for_sibling_edits()
        return merge.counts


@dataclass
class _ExistingFolderFold:
    """A staged folder whose photos move into an existing target folder row."""

    target_id: int
    target_path: str
    normalize: Callable[[str], str]
    existing_by_key: dict
    # ``staged_normalized_claimed`` tracks case-normalized
    # filenames already reparented into ``target`` in this
    # pass — the intra-staged analogue of
    # ``existing_by_key``. On a case-insensitive target
    # volume, two staged files whose names differ only in
    # case (e.g. staged on a case-sensitive disk archiving
    # to APFS/SMB) collide on the same on-disk destination:
    # rsync ``--ignore-existing`` writes only the FIRST
    # file and silently skips the rest, so any later
    # staged row describes bytes that never landed on
    # disk. Without this tracker every such row also gets
    # reparented into ``target``, leaving multiple catalog
    # rows for the same on-disk file (the SQL
    # ``UNIQUE(folder_id, filename)`` doesn't fire because
    # the recorded filenames differ in case). Drop
    # subsequent case-alias staged rows as
    # ``already_present`` — the safe direction since their
    # bytes are unrepresented on disk. On case-sensitive
    # targets ``normalize`` is identity, so different-case
    # names have different keys and this tracker never
    # triggers.
    #
    # Mapped to the winning ``photos.id`` so a later
    # intra-staged collision remaps its pending edits
    # onto that survivor directly, without a follow-up
    # ``LOWER(filename) = LOWER(?)`` probe: SQLite's
    # built-in ``LOWER`` is ASCII-only, so
    # ``LOWER('Ä.raf') != LOWER('ä.raf')`` would leave
    # ``survivor_id`` unset and the cascade would drop
    # the edit this branch exists to preserve.
    staged_normalized_claimed: dict = field(default_factory=dict)


@dataclass
class _StagedPhotoMatch:
    """How one staged photo lines up with the target folder's rows."""

    pid: int
    staged_norm: str
    collision: dict | None
    intra_staged_collision: bool
    real_collision: bool


class _StagedTreeMerge:
    """State for one ``merge_staged_tree_into_archive`` run.

    Holds the active workspace, the staged root and archive paths, the façade
    callbacks the merge composes, and the run-wide counts and deferred work
    the reconciliation loop accumulates before the single commit.
    """

    def __init__(
            self, repo, ws, staged_root_path, archive_path, *,
            root_ancestor_exists, root_descendant_exists,
            prune_nonroot_links_outside_roots,
            materialize_workspace_descendants, add_workspace_folder,
            case_insensitive_root, move_location_state, reconcile_keyword_edits,
            transfer_review_state, link_survivor_for_sibling_edits, KEYWORD_SOURCE_CONFLICT_SQL):
        self.conn = repo.conn
        self.KEYWORD_SOURCE_CONFLICT_SQL = KEYWORD_SOURCE_CONFLICT_SQL
        self._folder_paths_below = repo.folder_paths_below
        self._subtree_prefix = repo._subtree_prefix
        self._subtree_relative = repo._subtree_relative
        self._join_subtree_path = repo._join_subtree_path
        self.ws = ws
        self.staged_root_path = staged_root_path
        self.archive_path = archive_path
        self.root_ancestor_exists = root_ancestor_exists
        self.root_descendant_exists = root_descendant_exists
        self.prune_nonroot_links_outside_roots = (
            prune_nonroot_links_outside_roots)
        self.materialize_workspace_descendants = (
            materialize_workspace_descendants)
        self.add_workspace_folder = add_workspace_folder
        self.case_insensitive_root = case_insensitive_root
        self.move_location_state = move_location_state
        self.reconcile_keyword_edits = reconcile_keyword_edits
        self.transfer_review_state = transfer_review_state
        self.link_survivor_for_sibling_edits = link_survivor_for_sibling_edits

        self.counts = {"new_photos": 0, "new_folders": 0,
                       "merged_folders": 0, "already_present": 0,
                       "dropped_photo_ids": [],
                       # Pending edits that were queued against a photo the
                       # collision loop is about to delete (a staged row on a
                       # real collision, or the phantom target row on a
                       # replacement), remapped onto the surviving row before
                       # ON DELETE CASCADE could drop them. Reported up so the
                       # NAS transfer's residual check can add them to the
                       # "still need a sync" count instead of silently losing
                       # them to the cascade.
                       "preserved_edit_count": 0,
                       # Active-workspace identities (``change_token`` or
                       # ``("id", id)``, matching ``SyncRepository.staged_scope``)
                       # of the off-staging remap subset -- the archive-side survivor
                       # on a real collision. The caller's residual re-read is
                       # scoped by the captured staged ids, so only this subset
                       # is invisible to it and has to be added separately. The
                       # phantom-target branch (survivor is the staged photo)
                       # and the intra-staged case (survivor is another staged
                       # photo already reparented in this pass) are already
                       # covered by the residual re-read, and counting them
                       # here as well would report one edit as two. Restricted
                       # to the active workspace and reported as identities --
                       # not a raw ``rowcount`` -- so the caller can filter out
                       # rows its pre-transfer drain already left as
                       # undeliverable (which are not "queued during transfer",
                       # only edits this workspace declined to write) and
                       # exclude sibling-workspace rows (which this sync would
                       # not have written either).
                       "preserved_off_staging_identities": []}
        # Staged folders that fold into an existing target row are deleted only
        # after every staged folder has been processed. Deleting eagerly would
        # hit a FK violation when a not-yet-reparented staged child still points
        # at the staged parent we are removing.
        self.to_delete = []
        # ``(workspace_id, survivor_photo_id)`` pairs for pending edits the
        # collision loop remapped out of a workspace other than the one
        # running the merge. Collected here and applied after every folder
        # reparent has settled, because the link has to name the survivor's
        # FINAL folder: an intra-staged or phantom survivor is still sitting
        # in a staged folder when its remap happens and only lands in the
        # archive folder later in the loop. A set, so two edits sharing a
        # survivor write one link.
        self.sibling_links = set()
        # The ``PhotoRowDeletion`` that drops photo rows during the fold
        # loop. ``merge_staged_tree_into_archive`` sets it for that loop and
        # rewrites the dropped rows' collection memberships when it ends.
        self.photo_rows = None
        # Map of target-path -> folder id for folders already processed in this
        # run, so a child can fall back to its parent's id (Fix I2) even if the
        # parent's row isn't yet findable by path lookup.
        self.last_target_parent = {}

    def link_archive_base(self):
        """Link the archive base to the active workspace before the merge.

        Ensure the existing archive base — and every folder row already
        below it — is linked to the active workspace before any staged
        photo is reparented onto one of those pre-existing folder rows.
        If the archive was scanned only under a different workspace, the
        else-branch UPDATE below would move photos onto a ``target["id"]``
        that has no ``workspace_folders`` row for ``ws``; workspace-scoped
        photo queries join ``workspace_folders`` on ``p.folder_id`` and
        would silently drop every merged-in photo. ``add_workspace_folder``
        pulls the whole subtree (path-prefix), so a single link on the
        archive base covers every existing descendant the reconciliation
        can hit.

        Root the base ONLY when the active workspace has no existing root
        ancestor of it. For an ancestor merge (``/Photos`` is already a
        workspace root, base ``/Photos/USA``), rooting the base would create
        a SECOND overlapping workspace root inside the first — the exact
        duplicate-root state the tracked-overlap guards exist to prevent
        (``add_workspace_folder(is_root=True)`` only demotes rows inside the
        base's own subtree, so the outer ``/Photos`` root would survive). In
        that case just LINK the base non-root; the existing ancestor root
        keeps covering it. When there is no root ancestor (the base IS the
        archive the user imported into), the base is the natural root.

        When the base is ALREADY a workspace root for ``ws``, skip the
        ``add_workspace_folder`` call entirely instead of passing
        ``is_root=False`` — the descendant subtree is already linked from
        when the base was rooted, and calling with ``is_root=False`` would
        silently rely on ``add_workspace_folder``'s no-op-on-existing-row
        behavior to preserve the root flag. Making the "already root" case
        an explicit skip keeps the merge safe if that invariant ever changes.
        """
        archive_row = self.conn.execute(
            "SELECT id, status FROM folders WHERE path = ?",
            (self.archive_path,),
        ).fetchone()
        if archive_row:
            self._link_existing_archive_base(archive_row)
        elif not self.root_ancestor_exists(self.ws, self.archive_path):
            # ``archive_path`` has no folder row yet — it's a brand-new
            # subfolder inside an already-tracked archive that the staged
            # root will be repointed onto below. When the tracked archive
            # was scanned only under a DIFFERENT workspace, the active
            # workspace has no link to any of it, no root ancestor covers
            # ``archive_path``, and the staged-root demotion further down
            # (``UPDATE workspace_folders SET is_root = 0``) leaves ``ws``
            # with no ``is_root=1`` row for the merged tree at all —
            # ``get_workspace_folder_roots()`` filters on ``is_root=1``, so
            # the merged archive silently disappears from the active ws
            # even though the import reports success. Walk up to find the
            # deepest tracked ancestor and root it in ``ws`` so the merged
            # tree has a visible anchor. The intermediate-materialization
            # block below then links each freshly-created intermediate as a
            # non-root descendant under this new root.
            self._root_deepest_tracked_ancestor()

    def _link_existing_archive_base(self, archive_row):
        ws, archive_path = self.ws, self.archive_path
        existing_link = self.conn.execute(
            "SELECT is_root FROM workspace_folders "
            "WHERE workspace_id = ? AND folder_id = ?",
            (ws, archive_row["id"]),
        ).fetchone()
        if existing_link is None or existing_link["is_root"] == 0:
            # Not root of ws (unlinked, or linked non-root): link the
            # subtree, and root the base only if it would not replace an
            # existing narrower or broader root. A strict descendant root
            # means the workspace is intentionally scoped inside this
            # archive (e.g. ``/Photos/USA/2026`` while importing into
            # ``/Photos/USA``). In that shape, do not link the broad base
            # at all: even a non-root link materializes every descendant
            # and would make archive siblings part of workspace queries.
            has_root_ancestor = self.root_ancestor_exists(
                ws, archive_path)
            has_root_descendant = self.root_descendant_exists(
                ws, archive_path)
            if has_root_descendant and not has_root_ancestor:
                self.prune_nonroot_links_outside_roots(
                    ws, archive_path)
                self.materialize_workspace_descendants(ws)
            else:
                self.add_workspace_folder(
                    ws,
                    archive_row["id"],
                    is_root=not has_root_ancestor,
                )
        # else: base is already a workspace root — nothing to do.
        # If the archive base was marked ``missing`` at a previous health
        # scan (drive unmounted at the time), the storage preflight has
        # since verified the volume is mounted and the rsync copy landed
        # files on disk — flip it back to ``ok`` so ws-scoped photo queries
        # (which filter ``folders.status IN ('ok', 'partial')``) show the
        # merged photos instead of hiding them until the next health scan
        # happens to reconcile. Only migrate ``missing`` → ``ok``: leave
        # ``partial`` alone (the row still has unverified photos) and
        # ``ok`` unchanged.
        if archive_row["status"] == "missing":
            self.conn.execute(
                "UPDATE folders SET status = 'ok' WHERE id = ?",
                (archive_row["id"],),
            )

    def _root_deepest_tracked_ancestor(self):
        ws = self.ws
        probe = os.path.dirname(self.archive_path)
        while probe and probe != os.path.dirname(probe):
            ancestor_row = self.conn.execute(
                "SELECT id FROM folders WHERE path = ?", (probe,)
            ).fetchone()
            if ancestor_row is not None:
                if not self.root_descendant_exists(ws, probe):
                    self.add_workspace_folder(
                        ws, ancestor_row["id"], is_root=True)
                else:
                    # Descendant-root guard fires: the workspace is
                    # scoped narrower than this ancestor, so rooting
                    # it would widen the scope past the intended root.
                    # But any pre-existing ``is_root=0`` link on this
                    # ancestor (or on descendants below it that no
                    # root still covers) would let
                    # ``materialize_workspace_descendants`` — called
                    # by later ``get_workspace_folders()`` reads —
                    # pull the broader subtree back into the workspace
                    # and defeat the scoped merge. Prune those
                    # uncovered non-root links now, matching the
                    # cleanup the ``existing_link is None or
                    # is_root == 0`` branch above already performs
                    # via ``prune_ws_nonroot_links_outside_roots``.
                    self.prune_nonroot_links_outside_roots(
                        ws, probe)
                break
            probe = os.path.dirname(probe)

    def materialize_missing_intermediates(self):
        """Create the missing folder rows above ``archive_path``.

        Materialize any missing intermediate folder rows between the deepest
        existing catalog ancestor and ``archive_path``'s parent (inclusive)
        BEFORE the reconciliation loop reads ``parent_id`` by path.

        Nested archive destinations expose this gap: when ``/Photos`` is
        tracked and the user imports to ``/Photos/2026/NewShoot``, the
        storage preflight materializes ``/Photos/2026`` ON DISK (rsync needs
        the transfer parent to exist) but never opens a folder row for it —
        the scanner didn't visit that path. Without the row, the loop's
        ``WHERE path = ?`` lookup for the staged root's target-parent
        returns nothing, and the UPDATE below repoints the staged root to
        ``archive_path`` with ``parent_id=NULL`` — floating it outside the
        managed archive tree and breaking every parent-based subtree
        operation (cascade path renames, ``folders.subtree_ids_by_path``,
        etc.). Walk up from the archive parent until an existing row shows
        up (or the filesystem root). When no anchor is found (no tracked
        ancestor row in the catalog), the destination is a brand-new
        unrelated root — leave the loop's ``parent_id=NULL`` alone, which
        is the expected shape for a root. Otherwise insert missing rows
        top-down so each child's ``parent_id`` resolves to its freshly-
        created parent, and link each to the active workspace non-root
        ONLY when an existing workspace root actually covers the
        intermediate. Linking non-root unconditionally would leak: if the
        workspace is scoped to a narrower root (e.g. ``/archive/USA/2026``)
        and the merge target is a sibling like ``/archive/USA/2027/Trip``,
        the descendant-root guard above suppresses rooting ``/archive/USA``,
        so no workspace root covers the ``/archive/USA/2027`` intermediate.
        A non-root link there still makes 2027's subtree visible via
        ``materialize_workspace_descendants`` (called by
        ``get_workspace_folders``), defeating the scoped-merge behavior.
        """
        ws = self.ws
        missing_intermediates = []
        probe = os.path.dirname(self.archive_path)
        anchor_found = False
        while probe and probe != os.path.dirname(probe):
            row = self.conn.execute(
                "SELECT id FROM folders WHERE path = ?", (probe,)
            ).fetchone()
            if row is not None:
                anchor_found = True
                break
            missing_intermediates.append(probe)
            probe = os.path.dirname(probe)
        if anchor_found:
            for mid_path in reversed(missing_intermediates):
                mid_parent = os.path.dirname(mid_path)
                parent_row = self.conn.execute(
                    "SELECT id FROM folders WHERE path = ?", (mid_parent,)
                ).fetchone()
                parent_id_for_mid = (
                    parent_row["id"] if parent_row else None)
                name = os.path.basename(mid_path) or mid_path
                # Two concurrent local-processing jobs targeting siblings
                # inside the same tracked archive (e.g. ``/Photos/2026/A`` and
                # ``/Photos/2026/B`` while only ``/Photos`` is tracked) can
                # each snapshot the shared intermediate (``/Photos/2026``)
                # as missing above, then race to insert its ``folders`` row
                # here. The final archive paths don't overlap, so the
                # storage-destination reservation doesn't serialize them; the
                # loser's plain INSERT would hit the ``folders.path`` UNIQUE
                # constraint AFTER all staging/processing work is done.
                # ``INSERT OR IGNORE`` + re-query keeps the loser's merge
                # progressing against whichever row won the race — the same
                # intermediate is folder-idempotent (same path, same tracked
                # ancestor parent). ``cur.lastrowid`` is 0 on an ignored
                # insert, so read the id back via ``WHERE path = ?``.
                cur = self.conn.execute(
                    "INSERT OR IGNORE INTO folders (path, name, parent_id) "
                    "VALUES (?, ?, ?)",
                    (mid_path, name, parent_id_for_mid),
                )
                if cur.rowcount:
                    mid_id = cur.lastrowid
                else:
                    mid_id = self.conn.execute(
                        "SELECT id FROM folders WHERE path = ?", (mid_path,)
                    ).fetchone()["id"]
                if self.root_ancestor_exists(ws, mid_path):
                    self.add_workspace_folder(
                        ws, mid_id, is_root=False)

    def snapshot_staged_folders(self):
        """Snapshot staged folders root-first (shallowest path first) so a
        parent's target row exists before its children are processed."""
        staged_root_path = self.staged_root_path
        prefix = self._subtree_prefix(staged_root_path)
        return self.conn.execute(
            """SELECT id, path FROM folders
               WHERE path = ? OR substr(REPLACE(path, '\\', '/'), 1, ?) = ?
               ORDER BY length(path) ASC""",
            (staged_root_path, len(prefix), prefix),
        ).fetchall()

    def fold_staged_folder(self, sf):
        """Repoint one staged folder into the archive, or fold it into the
        existing target folder at the same relative path."""
        rel = self._subtree_relative(sf["path"], self.staged_root_path)
        target_path = self._join_subtree_path(self.archive_path, rel)
        target = self.conn.execute(
            "SELECT id FROM folders WHERE path = ?", (target_path,)
        ).fetchone()
        parent_id = self._target_parent_id(target_path)

        if target is None:
            self._repoint_new_folder(sf, target_path, parent_id)
        else:
            self._fold_into_existing_folder(sf, target, target_path)

    def _target_parent_id(self, target_path):
        parent_path = os.path.dirname(target_path)
        parent_row = self.conn.execute(
            "SELECT id FROM folders WHERE path = ?", (parent_path,)
        ).fetchone()
        parent_id = parent_row["id"] if parent_row else None

        # Defensive: a non-root staged folder whose target-parent row is
        # missing would silently get parent_id=NULL, breaking the chain.
        # The scanner normally materializes every intermediate, so this
        # is an unenforced invariant — log it, and fall back to the last
        # processed target-parent id when we have one.
        if (parent_id is None
                and target_path != self.archive_path
                and parent_path and parent_path != target_path):
            fallback = self.last_target_parent.get(parent_path)
            if fallback is not None:
                log.warning(
                    "merge_staged_tree_into_archive: no folder row "
                    "for target parent %r of %r; falling back to "
                    "id %s",
                    parent_path, target_path, fallback,
                )
                parent_id = fallback
            else:
                log.warning(
                    "merge_staged_tree_into_archive: no folder row "
                    "for target parent %r of %r; leaving parent_id "
                    "NULL",
                    parent_path, target_path,
                )
        return parent_id

    def _repoint_new_folder(self, sf, target_path, parent_id):
        """New folder under the archive: repoint + reparent + link."""
        ws = self.ws
        target_in_workspace = self.root_ancestor_exists(
            ws, target_path)
        self.conn.execute(
            "UPDATE folders SET path = ?, parent_id = ? "
            "WHERE id = ?",
            (target_path, parent_id, sf["id"]),
        )
        # Inside the fold's unit the link is a savepoint, so the folder
        # path/parent_id UPDATE just above and the link land together and
        # a later staged folder that raises rolls both back. Removed
        # descendants stay removed, as an internal merge requires.
        if target_in_workspace:
            self.add_workspace_folder(
                ws, sf["id"], is_root=False, restore_removed=False)
            # The staging scan registers each photo-bearing leaf as
            # its own workspace ROOT (scanner restrict_dirs =>
            # is_root=1). Once that leaf is folded under the existing
            # archive base it must become a plain descendant,
            # otherwise the merge leaves a stray second workspace
            # root inside the archive — the exact overlap the
            # tracked-ancestor guard was meant to prevent.
            # add_workspace_folder's INSERT OR IGNORE can't downgrade
            # an existing is_root=1 row, so demote it explicitly here.
            self.conn.execute(
                "UPDATE workspace_folders SET is_root = 0 "
                "WHERE workspace_id = ? AND folder_id = ?",
                (ws, sf["id"]),
            )
        else:
            self._preserve_uncovered_folder(sf["id"], target_path)
        # Every staged photo in a brand-new folder is newly
        # archived.
        new_count = self.conn.execute(
            "SELECT COUNT(*) c FROM photos WHERE folder_id = ?",
            (sf["id"],),
        ).fetchone()["c"]
        self.counts["new_photos"] += new_count
        self.counts["new_folders"] += 1
        # Record this folder's id so a child whose path-parent is
        # this folder can resolve its parent even before counts
        # re-query.
        self.last_target_parent[target_path] = sf["id"]

    def _preserve_uncovered_folder(self, folder_id: int, target_path: str) -> None:
        """Keep imported days in a workspace scoped below the archive base.

        The fold runs parent first. A new, separately linked day can follow
        its photos as a root. Never root a container over existing catalog
        folders: the next descendant refresh would expose unrelated photos.
        """
        linked = self.conn.execute(
            "SELECT is_root FROM workspace_folders WHERE workspace_id = ? AND folder_id = ?",
            (self.ws, folder_id),
        ).fetchone()
        if linked is None:
            return
        if linked["is_root"] and not self._folder_paths_below(target_path):
            return
        # A staged parent may have folded into a preexisting folder. Preserve
        # access to its linked descendants even without a covering root.
        self.conn.execute(
            "INSERT OR IGNORE INTO workspace_photos (workspace_id, photo_id) "
            "SELECT ?, id FROM photos WHERE folder_id = ?", (self.ws, folder_id))
        self.conn.execute(
            "DELETE FROM workspace_folders WHERE workspace_id = ? AND folder_id = ?",
            (self.ws, folder_id))

    def _fold_into_existing_folder(self, sf, target, target_path):
        """Existing folder: move photos in, drop filename-collisions."""
        # Restore the target row to visible status if it was marked
        # ``missing`` — same rationale as the archive-base status
        # flip above. We just verified files exist at
        # ``target_path`` (rsync + verify), so a lingering
        # ``missing`` from an earlier health scan would hide the
        # newly-merged photos from workspace-scoped queries. Only
        # migrate ``missing`` → ``ok``; leave ``partial``/``ok``
        # alone. Runs inside the outer try/except so a later
        # exception still rolls this back.
        self.conn.execute(
            "UPDATE folders SET status = 'ok' "
            "WHERE id = ? AND status = 'missing'",
            (target["id"],),
        )
        staged_photos = list(self.conn.execute(
            "SELECT id, filename, file_hash, file_size "
            "FROM photos WHERE folder_id = ?",
            (sf["id"],),
        ))
        fold = self._existing_folder_fold(target, target_path)
        for staged in staged_photos:
            match = self._match_staged_photo(fold, staged)
            if match.real_collision or match.intra_staged_collision:
                self._drop_staged_photo(fold, match)
            else:
                self._reparent_staged_photo(fold, match)
        self.to_delete.append(sf["id"])
        self.counts["merged_folders"] += 1
        self.last_target_parent[target_path] = target["id"]

    def _existing_folder_fold(self, target, target_path):
        """Index the target folder's photos by case-normalized filename.

        Detect collisions against the ACTUAL target volume's case
        rules — not SQLite's default case-sensitive TEXT compare.
        On a case-insensitive volume (default macOS APFS, Windows
        NTFS), a target row/file named ``IMG.RAF`` and a staged
        ``img.raf`` are the same on-disk file: rsync
        ``--ignore-existing`` treats them as already present and
        skips the copy. A case-sensitive SQL match would miss
        that, fall into the else-branch reparent below, and land
        TWO catalog rows in one folder pointing at the same
        on-disk file (SQLite text-equality is case-sensitive, so
        UNIQUE(folder_id, filename) would not fire to catch the
        mistake). Build the collision map by normalizing
        filenames with the target filesystem's case rules
        instead. Probes ``target_path``'s deepest existing
        ancestor, so a fresh subfolder inherits its mount's
        behavior.
        """
        target_folds_case = (
            self.case_insensitive_root(target_path) is not None)
        normalize = (str.casefold if target_folds_case
                     else (lambda s: s))
        existing_by_key = {}
        for row in self.conn.execute(
            "SELECT id, filename, file_hash, file_size "
            "FROM photos WHERE folder_id = ?",
            (target["id"],),
        ):
            # First writer wins on the (unlikely) chance two
            # case-alias rows already coexist in the target folder
            # from a pre-fix catalog.
            existing_by_key.setdefault(
                normalize(row["filename"]),
                {"id": row["id"], "filename": row["filename"],
                 "file_hash": row["file_hash"],
                 "file_size": row["file_size"]},
            )
        return _ExistingFolderFold(
            target_id=target["id"],
            target_path=target_path,
            normalize=normalize,
            existing_by_key=existing_by_key,
        )

    def _match_staged_photo(self, fold, staged):
        """Classify one staged photo against the target folder's rows.

        A filename-collision alone is NOT enough to drop the
        staged photo as ``already_present``. The drop is only
        safe when the collision is REAL on disk — i.e. the
        target row accurately describes the bytes at
        ``target_path/filename``. rsync ``--ignore-existing``
        skipped the staged copy only when a byte-identical
        archived file was already there (a DIFFERING file
        would have aborted the move upstream in the
        content-conflict check). If the target catalog row is
        stale — its file was MISSING on disk before the
        archive step — the upstream check never fired (no
        dest file to compare) and rsync COPIED the staged
        bytes into place. By the time we run here rsync has
        already finished, so ``os.path.exists`` returns True
        in BOTH the real-collision and the phantom-row cases
        and cannot tell them apart. Require MATCHING recorded
        ``file_hash`` on both the staged photo and the target
        row to call a collision "real": a hash match means
        the row correctly describes what is on disk (dropping
        the staged row is safe); a hash mismatch means rsync
        replaced a missing file with fresh staged bytes and
        the row is stale. When either recorded hash is
        missing there is no reliable post-copy signal —
        ``file_size`` alone can coincidentally match a
        phantom row's stored size (empty XMP sidecars, small
        metadata files), and hashing the on-disk file to
        compare against the STAGED hash matches trivially in
        BOTH the real-collision case (byte-identical by
        definition) and the phantom case (rsync wrote the
        staged bytes). Default to phantom-replacement below
        when unverifiable: it preserves the freshly-imported
        pipeline output at the cost of any accumulated
        metadata on an unhashed archive row, which is the
        strictly-safer direction — silently dropping the
        newly-imported photo behind a same-size stale row is
        the opposite (and worse) failure. In the phantom
        case delete the stale target row and reparent the
        staged photo in its place so the surviving catalog
        row describes the bytes actually on disk. This also
        avoids a UNIQUE(folder_id, filename) violation from
        moving the staged row onto a folder that still holds
        the same basename.
        """
        pid = staged["id"]
        staged_norm = fold.normalize(staged["filename"])
        collision = fold.existing_by_key.get(staged_norm)
        intra_staged_collision = (
            staged_norm in fold.staged_normalized_claimed)
        # The archived filename may differ in case from the
        # staged one; probe for the ACTUAL archived name so
        # the on-disk existence check matches on
        # case-sensitive volumes too (where any case-alias
        # check is pointless anyway).
        target_filename = (collision["filename"]
                           if collision else None)
        target_disk_path = (
            self._join_subtree_path(fold.target_path, target_filename)
            if target_filename is not None else None)
        # A missing file on disk is definitely phantom
        # (rsync would have written the staged bytes if
        # this ever ran in production; the code path
        # tolerates the isolated-unit-test case where no
        # rsync happened).
        target_on_disk = (
            target_disk_path is not None
            and os.path.exists(target_disk_path))
        real_collision = False
        if collision is not None and target_on_disk:
            staged_hash = staged["file_hash"]
            target_hash = collision["file_hash"]
            if staged_hash and target_hash:
                # Both hashes present → byte-identity
                # comparison is reliable. Match → the
                # target row's claim matches the file on
                # disk (real collision). Mismatch → rsync
                # replaced a missing file with fresh
                # bytes; the target row is stale.
                real_collision = (staged_hash == target_hash)
            # else: at least one recorded hash is missing.
            # Leave ``real_collision`` False so the
            # phantom-replacement branch below runs — see
            # the outer comment for why size alone (or a
            # freshly-computed on-disk hash) can't safely
            # stand in for the recorded-hash comparison
            # here.
        return _StagedPhotoMatch(
            pid=pid,
            staged_norm=staged_norm,
            collision=collision,
            intra_staged_collision=intra_staged_collision,
            real_collision=real_collision,
        )

    def _drop_staged_photo(self, fold, match):
        pid = match.pid
        collision = match.collision
        # photo_keywords.photo_id has no ON DELETE CASCADE
        # (unlike every other photo_id FK), so clear
        # keyword links before deleting the photo or the
        # FK fires.
        #
        # ``intra_staged_collision`` shares this branch
        # for the same net effect: the staged row's
        # bytes are not represented on disk (an earlier
        # staged case-alias already claimed the slot,
        # rsync ``--ignore-existing`` skipped this
        # file), so treating it as ``already_present``
        # is correct.
        #
        # Reparent any pending edits queued against the
        # staged row onto the surviving photo before the
        # DELETE fires the ON DELETE CASCADE on
        # ``pending_changes.photo_id`` and drops them.
        # An edit queued between the pre-transfer sync's
        # last drain and this reconciliation is still a
        # write the user asked for: the survivor points
        # at the same on-disk file (real-collision → the
        # byte-identical archived row; intra-staged →
        # the earlier staged twin that already claimed
        # the normalized slot in ``target["id"]``), so
        # its sidecar is the one the edit was aimed at.
        # Without this remap the cascade would silently
        # discard the edit and the residual re-read
        # below would find nothing to report.
        # Prefer the intra-staged winner over a stale
        # ``collision`` entry. ``existing_by_key`` is
        # built once from the target folder and is not
        # refreshed when the phantom-replacement branch
        # below deletes ``collision["id"]``. If an
        # earlier iteration hit that branch on the same
        # case-normalized name, ``existing_by_key[
        # staged_norm]`` still points at the deleted
        # phantom while ``staged_normalized_claimed[
        # staged_norm]`` holds the live winner. Reading
        # the tracker first also sidesteps SQLite's
        # ASCII-only ``LOWER``, which cannot match
        # non-ASCII case aliases like ``Ä.raf`` /
        # ``ä.raf`` and would otherwise leave the
        # remap unset.
        #
        # An in-staging survivor is still in the
        # captured ``staged_photo_ids`` and the
        # residual re-read already picks its remapped
        # edits up — adding the same count again would
        # report one edit as two. An off-staging
        # survivor (the byte-identical archive row) is
        # invisible to a photo-id-scoped residual
        # re-read, so the caller has to add its remap
        # count separately. See
        # ``_residual_staged_changes``.
        if match.intra_staged_collision:
            survivor_id = fold.staged_normalized_claimed.get(
                match.staged_norm)
            survivor_off_staging = False
        else:
            survivor_id = (
                collision["id"] if collision is not None
                else None)
            survivor_off_staging = collision is not None
        if survivor_id is not None:
            remap_photo_visibility(self.conn, {pid: survivor_id})
            self._carry_staged_state_to_survivor(
                pid, survivor_id, survivor_off_staging)
        # ``photo_embedded_keyword_offered``'s FK is non-cascading, so the
        # row has to move onto the survivor (or be dropped when there is
        # none) before the photo delete below, or SQLite aborts with
        # ``FOREIGN KEY constraint failed``. Moving the record also keeps
        # a user's keyword removal from being re-tagged on the surviving
        # row by a later rescan of the same embedded value.
        if survivor_id is not None:
            self._transfer_embedded_keyword_offered(pid, survivor_id)
        else:
            self.conn.execute(
                "DELETE FROM photo_embedded_keyword_offered "
                "WHERE photo_id = ?",
                (pid,))
        self.conn.execute(
            "DELETE FROM photo_keywords WHERE photo_id = ?", (pid,))
        self.photo_rows.delete({pid: survivor_id})
        self.counts["already_present"] += 1
        # The staged photo id is now free. Thumbnails,
        # previews, working copies, and offline cache files
        # were keyed off this id, and SQLite reuses freed
        # rowids — a later import that lands on this id
        # would inherit stale imagery. Report the id up so
        # the caller can drop those files.
        self.counts["dropped_photo_ids"].append(pid)

    def _carry_staged_state_to_survivor(
            self, pid, survivor_id, survivor_off_staging):
        remap_identity_for_photo_merge(self.conn, pid, survivor_id, self.KEYWORD_SOURCE_CONFLICT_SQL)
        # A queued ``location`` change stores its
        # coordinates only in the deleted photo's
        # ``photo_keywords`` link to a
        # ``type='location'`` keyword; the delete
        # below strips those links and
        # ``sync_to_xmp`` would otherwise derive
        # coordinates from whatever unrelated
        # location keyword (or none) the survivor
        # carries, silently writing the wrong GPS
        # -- or clearing it -- for the remapped
        # row. Move the location state across when
        # the staged row holds the newer queued
        # assignment; the helper leaves the
        # survivor's own tags alone when ITS
        # queued change is newer.
        self.move_location_state(pid, survivor_id)
        # Opposing keyword edits on the two rows
        # would fold into a rename pair once they
        # share a photo and cancel the newer one
        # out. Resolve before anything reads the
        # queue: the identity capture and the
        # sibling-workspace scan below must see the
        # rows that actually survive.
        self.reconcile_keyword_edits(
            pid, survivor_id)
        # Carry only confirmations consistent with the surviving queued edits.
        remap_identity_for_photo_merge(self.conn, pid, survivor_id, self.KEYWORD_SOURCE_CONFLICT_SQL,
                                      after_reconciliation=True)
        # ``photos.rating`` / ``photos.flag`` live
        # outside the queue row, so they have to
        # travel with it or the survivor's catalog
        # keeps a value the sidecar no longer has.
        self.transfer_review_state(
            pid, survivor_id)
        # Capture the identities of the rows this
        # remap is about to move -- restricted to
        # the active workspace so sibling-workspace
        # edits (which this sync would not have
        # written anyway) don't inflate the caller's
        # "queued during transfer" count. Read
        # before the UPDATE, because after it the
        # rows now live on ``survivor_id`` and the
        # caller has no way to distinguish them
        # from anything the survivor already
        # carried.
        off_staging_row_identities = []
        if survivor_off_staging:
            off_staging_row_identities = [
                (row["change_token"]
                 or ("id", row["id"]))
                for row in self.conn.execute(
                    "SELECT id, change_token "
                    "FROM pending_changes "
                    "WHERE photo_id = ? "
                    "  AND workspace_id = ?",
                    (pid, self.ws),
                ).fetchall()
            ]
        # Sibling workspaces owning rows this remap
        # will move. Read before the UPDATE for the
        # same reason as above: afterwards these rows
        # are indistinguishable from the survivor's
        # own. Their folder link is deferred to the
        # end of the merge, where the survivor's
        # final ``folder_id`` is settled.
        self._defer_sibling_links(pid, survivor_id)
        token_remap = self._remap_pending_changes(pid, survivor_id)
        if off_staging_row_identities:
            self.counts[
                "preserved_off_staging_identities"
            ].extend(token_remap.get(identity, identity) for identity in off_staging_row_identities)

    def _reparent_staged_photo(self, fold, match):
        pid = match.pid
        if match.collision is not None:
            self._replace_phantom_target(pid, match.collision)
        # The staged folder's workspace links are deleted with it below, so
        # any workspace without a link to the destination needs a photo grant.
        keep_photo_visible_across_folder_change(
            self.conn, pid, fold.target_id)
        self.conn.execute(
            "UPDATE photos SET folder_id = ? "
            "WHERE id = ?",
            (fold.target_id, pid),
        )
        # A photo moved into a pre-existing archive folder
        # is still a newly-archived photo from the user's
        # view.
        self.counts["new_photos"] += 1
        # Claim the case-normalized slot so a later
        # staged row whose filename case-folds to this
        # name is dropped as ``already_present``
        # instead of adding a second catalog row for
        # the same on-disk destination.
        fold.staged_normalized_claimed[match.staged_norm] = pid

    def _replace_phantom_target(self, pid, collision):
        """Drop a phantom target row so staged photo ``pid`` takes its slot.

        Filename collided (case-normalized) but the
        target row is a phantom — either the
        archived file was missing on disk (rsync
        copied the staged bytes into the empty
        slot) or the file is there but its
        bytes-identity (hash/size) doesn't match
        the row's claim (rsync replaced a missing
        file with fresh staged bytes). Either way
        the staged row correctly describes what's
        on disk. Drop the phantom by id so the
        reparent below can take its (folder_id,
        filename) slot and represent the real file.
        Deleting by id (not filename) is required on
        case-insensitive volumes where the staged
        and phantom filenames differ only in case:
        the SQL ``filename = ?`` lookup used earlier
        would miss the stale row and leave both
        intact.
        """
        # Reparent the phantom's pending edits onto
        # the staged row that is about to take its
        # slot. The staged bytes are what will live
        # at that (folder_id, filename), so any
        # queued write is aimed at that sidecar --
        # letting the cascade drop it would silently
        # discard the user's edit.
        #
        # A queued ``location`` change on the
        # phantom stores its coordinates only in
        # the phantom's ``photo_keywords`` link to
        # a ``type='location'`` keyword; the
        # DELETE below strips those links and
        # ``sync_to_xmp`` would otherwise derive
        # coordinates from whatever unrelated
        # location tag (or none) the staged
        # survivor carries, silently writing the
        # wrong GPS -- or clearing it -- for the
        # remapped row. Move the phantom's
        # location keyword links onto the survivor
        # before the delete so the queued edit's
        # intent survives -- unless the survivor
        # holds a NEWER queued location change, the
        # replacement-import shape where a fresh
        # assignment on the staged row would be
        # reverted by the stale archive row's. The
        # helper resolves that by queue chronology,
        # identically in the collision→staged
        # branch above.
        remap_identity_for_photo_merge(self.conn, collision["id"], pid, self.KEYWORD_SOURCE_CONFLICT_SQL)
        self.move_location_state(
            collision["id"], pid)
        # Same reconciliation as the branch above,
        # and for the same reason it runs here: an
        # older add on one row must not reverse a
        # newer remove on the other once the remap
        # puts them on one photo.
        self.reconcile_keyword_edits(
            collision["id"], pid)
        remap_identity_for_photo_merge(self.conn, collision["id"], pid, self.KEYWORD_SOURCE_CONFLICT_SQL,
                                      after_reconciliation=True)
        # Same carry-over of the catalog columns the
        # queue row does not hold.
        self.transfer_review_state(
            collision["id"], pid)
        # Sibling workspaces owning phantom rows this
        # remap will move onto the staged survivor.
        # Read before the UPDATE; the link itself is
        # deferred to the end of the merge, after the
        # survivor has been reparented into the
        # archive folder.
        remap_photo_visibility(self.conn, {collision["id"]: pid})
        self._defer_sibling_links(collision["id"], pid)
        self._remap_pending_changes(collision["id"], pid)
        # No ``preserved_off_staging_identities``
        # bump: the survivor is ``pid``, still one
        # of the ids the caller captured before
        # the merge, so a residual re-read scoped
        # by those ids already finds the remapped
        # edits.
        # Same reason as the collision branch above: the non-cascading FK
        # on ``photo_embedded_keyword_offered.photo_id`` would otherwise
        # abort the photo delete, and the survivor (``pid``) should carry
        # the phantom's suppression so a later rescan doesn't resurrect a
        # removed tag.
        self._transfer_embedded_keyword_offered(collision["id"], pid)
        self.conn.execute(
            "DELETE FROM photo_keywords WHERE photo_id = ?", (collision["id"],))
        self.photo_rows.delete({collision["id"]: pid})
        # The phantom target-row id is likewise freed —
        # its cache files can be reused for a new
        # photo. Report it up for cleanup too.
        self.counts["dropped_photo_ids"].append(
            collision["id"])

    def _defer_sibling_links(self, losing_id, survivor_id):
        """Queue a survivor link for each sibling workspace with edits on
        ``losing_id``; read before the remap moves them."""
        for sibling_ws in [
            r["workspace_id"] for r in
            self.conn.execute(
                "SELECT DISTINCT workspace_id "
                "FROM pending_changes "
                "WHERE photo_id = ? "
                "  AND workspace_id IS NOT NULL "
                "  AND workspace_id != ?",
                (losing_id, self.ws),
            ).fetchall()
        ]:
            self.sibling_links.add((sibling_ws, survivor_id))

    def _remap_pending_changes(self, losing_id, survivor_id):
        identity_tokens = remap_identity_keyword_intents(
            self.conn, losing_id, survivor_id, merge_candidate_names(self.conn, losing_id, survivor_id))
        remap = self.conn.execute(
            "UPDATE pending_changes "
            "SET photo_id = ? WHERE photo_id = ?",
            (survivor_id, losing_id),
        )
        self.counts["preserved_edit_count"] += (
            (remap.rowcount or 0) + len(identity_tokens))
        return identity_tokens

    def _transfer_embedded_keyword_offered(self, losing_id, survivor_id):
        """Carry the losing row's embedded-offered keys onto the survivor.

        ``photo_embedded_keyword_offered`` records that an embedded
        keyword was offered to a photo so a later rescan won't re-tag a
        removal the user already made; a merge that collapses the row
        has to move that intent onto the surviving photo, and the
        non-cascading FK requires the losing row's entries be gone
        before the ``DELETE FROM photos`` either way. No commit; the
        caller holds the transaction.
        """
        self._carry_embedded_keyword_associations(losing_id, survivor_id)
        self.conn.execute(
            "INSERT OR IGNORE INTO photo_embedded_keyword_offered "
            "(photo_id, keyword_key) "
            "SELECT ?, keyword_key FROM photo_embedded_keyword_offered "
            "WHERE photo_id = ?",
            (survivor_id, losing_id),
        )
        self.conn.execute(
            "DELETE FROM photo_embedded_keyword_offered "
            "WHERE photo_id = ?",
            (losing_id,),
        )

    def _carry_embedded_keyword_associations(self, losing_id, survivor_id):
        """Keep attached embedded tags without undoing a survivor's removal.

        Species evidence rides along with the ``source`` stamp: a staged
        merge must not silently discard a reviewer's identification recorded
        only on the losing side. The shared conflict clause keeps the
        survivor's existing evidence when both rows carried one.
        """
        from repositories.keyword_identity_sql import embedded_keyword_associations_for_merge

        for row in embedded_keyword_associations_for_merge(self.conn, losing_id, survivor_id):
            self.conn.execute(
                "INSERT INTO photo_keywords "
                "(photo_id, keyword_id, source, species_provenance) "
                "VALUES (?, ?, ?, ?) "
                + self.KEYWORD_SOURCE_CONFLICT_SQL,
                (survivor_id, row["id"], row["source"], row["species_provenance"]),
            )

    def delete_folded_staged_folders(self):
        """Delete the staged folder rows folded into existing targets.

        Delete deepest-first: ``staged_folders`` (hence ``to_delete``)
        is shallowest-first, so reverse to remove children before
        parents and never orphan a still-referenced ``parent_id``.
        Drop the folder's workspace links first —
        ``workspace_folders.folder_id`` has no ON DELETE CASCADE, so
        the folder delete would hit a FK violation.
        """
        for fid in reversed(self.to_delete):
            self.conn.execute(
                "DELETE FROM workspace_folders WHERE folder_id = ?",
                (fid,))
            self.conn.execute("DELETE FROM folders WHERE id = ?", (fid,))

    def link_survivors_for_sibling_edits(self):
        """Last, after every survivor's ``folder_id`` is final and the
        staged folder rows (and their workspace links) are gone: give
        each sibling workspace whose queued edits were remapped a way
        to resolve the survivor. Without it those rows stay queued and
        fail every future sync as inaccessible, with nothing reporting
        why."""
        for sibling_ws, survivor_photo_id in sorted(self.sibling_links):
            self.link_survivor_for_sibling_edits(
                sibling_ws, survivor_photo_id)
