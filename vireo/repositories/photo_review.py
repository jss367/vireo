"""Library photo ratings and flags.

With ``verify_workspace=True``, writes check library membership through
``photo_workspace_visibility``. The wildlife exclusion toggle checks it in
``Database.update_photo_wildlife_excluded``. The caller owns the transaction.
"""

import json
import sqlite3
from collections.abc import Collection, Iterable, Iterator

from repositories.photo_visibility import photo_visible_in_workspace_sql

# A matching live row with no attribution to another actor is the evidence
# of a photographer's choice. Missing attribution stays unconfirmed in both
# Cull and Library, even for flags imported from an older catalog.
_MANUAL_FLAG = "a.photo_id IS NOT NULL AND a.source IS NULL AND a.reason IS NULL"
REJECTION_STATUS_SQL = f"""CASE
    WHEN p.flag IS NOT 'rejected' THEN ''
    WHEN EXISTS (SELECT 1 FROM current_flag_attribution a
                 WHERE a.photo_id=p.id AND a.flag IS p.flag AND {_MANUAL_FLAG})
    THEN 'confirmed' ELSE 'suggested' END"""


def remap_flag_attribution_keepers(conn: sqlite3.Connection, mapping: dict[int, int | None]) -> None:
    """Point rejects at the photo that absorbed their keeper when catalog photos merge.

    A plain delete (target None) stamps ``keeper_deleted_at`` instead: the
    row id can be handed to a later import, so a missing row cannot stand
    for the deletion. The replay snapshots in ``flag_attribution_history``
    are rewritten the same way, so an undo or redo cannot restore a stale id
    or forget a deletion.
    """
    for source, target in mapping.items():
        if source == target:
            continue
        if target is None:
            conn.execute(
                """UPDATE current_flag_attribution SET keeper_deleted_at = datetime('now')
                   WHERE keeper_photo_id = ? AND keeper_deleted_at IS NULL""",
                (source,),
            )
            for column in ("old_state", "new_state"):
                conn.execute(
                    f"""UPDATE flag_attribution_history
                        SET {column} = json_set({column}, '$.keeper_deleted_at', datetime('now'))
                        WHERE json_extract({column}, '$.keeper_photo_id') = ?
                          AND json_extract({column}, '$.keeper_deleted_at') IS NULL""",
                    (source,),
                )
            continue
        # Only live references follow the merge: a stamped one names a
        # keeper already deleted, whose id the merging photo merely reused.
        # A keeper absorbed by the very photo it justified rejecting cannot
        # keep justifying it: that relation is cleared, the reject stays.
        conn.execute(
            """UPDATE current_flag_attribution SET keeper_photo_id = NULL, comparison = NULL
               WHERE photo_id = ? AND keeper_photo_id = ? AND keeper_deleted_at IS NULL""",
            (target, source),
        )
        conn.execute(
            """UPDATE current_flag_attribution SET keeper_photo_id = ?
               WHERE keeper_photo_id = ? AND keeper_deleted_at IS NULL""",
            (target, source),
        )
        for column in ("old_state", "new_state"):
            conn.execute(
                f"""UPDATE flag_attribution_history
                    SET {column} = json_set({column}, '$.keeper_photo_id', json('null'),
                                            '$.comparison', json('null'))
                    WHERE json_extract({column}, '$.photo_id') = ?
                      AND json_extract({column}, '$.keeper_photo_id') = ?
                      AND json_extract({column}, '$.keeper_deleted_at') IS NULL""",
                (target, source),
            )
            conn.execute(
                f"""UPDATE flag_attribution_history
                    SET {column} = json_set({column}, '$.keeper_photo_id', ?)
                    WHERE json_extract({column}, '$.keeper_photo_id') = ?
                      AND json_extract({column}, '$.keeper_deleted_at') IS NULL""",
                (target, source),
            )


class PhotoReviewRepository:
    def __init__(
        self, conn: sqlite3.Connection, workspace_id: int | None, *, chunk_size: int = 800,
    ) -> None:
        self.conn = conn
        self.workspace_id = workspace_id
        self.chunk_size = chunk_size

    @staticmethod
    def _keeper_visible(row):
        """SQLite yields the visibility test as 0/1; a keeper-less row has no visibility to speak of."""
        if row.get("keeper_photo_id") is None:
            row["keeper_visible"] = None
        else:
            row["keeper_visible"] = bool(row.get("keeper_visible"))
        return row

    @staticmethod
    def _decode_comparison(row):
        """Decode the stored comparison JSON in place; a malformed value reads as None."""
        raw = row.get("comparison")
        if isinstance(raw, str):
            try:
                row["comparison"] = json.loads(raw)
            except json.JSONDecodeError:
                row["comparison"] = None
        return row

    def set_rating(
        self, photo_id: int, rating: int, *, verify_workspace: bool = True,
    ) -> None:
        """Set a photo's rating (0-5); the caller's unit of work commits.

        ``verify_workspace=True`` (the default) raises ``ValueError`` if the
        photo is not visible in the library. Pass False from background jobs that already scope
        their photo lists, or from undo/redo where the edit history is
        already library-scoped.
        """
        if verify_workspace:
            self._verify_photo(photo_id)
        self.conn.execute(
            "UPDATE photos SET rating = ? WHERE id = ?", (rating, photo_id)
        )

    def set_ratings(
        self, photo_ids: Collection[int], rating: int, *, verify_workspace: bool = True,
    ) -> None:
        """Set the rating of several photos in one transaction.

        ``verify_workspace=True`` checks every photo first and raises
        ``ValueError`` before writing if any is outside the library.
        """
        self._set_many(
            photo_ids,
            "rating",
            rating,
            verify_workspace=verify_workspace,
        )

    def set_flag(
        self, photo_id: int, flag: str, *, verify_workspace: bool = True,
    ) -> None:
        """Set a photo's flag (``'none'``, ``'flagged'``, ``'rejected'``).

        ``verify_workspace`` works as in ``set_rating``. No commit: the
        caller's unit of work owns it.
        """
        if verify_workspace:
            self._verify_photo(photo_id)
        self.conn.execute(
            """UPDATE photos SET flag = ?,
               working_copy_evicted_mtime = CASE WHEN ?='flagged' AND flag IS NOT 'flagged'
                   THEN NULL ELSE working_copy_evicted_mtime END WHERE id = ?""", (flag, flag, photo_id)
        )

    def set_wildlife_excluded(self, photo_id: int, excluded: bool) -> None:
        self.conn.execute(
            "UPDATE photos SET wildlife_excluded = ? WHERE id = ?",
            (1 if excluded else 0, photo_id),
        )

    def flag_ranked_candidate(self, photo_id: int) -> bool:
        """Record a provisional winner without overwriting any existing choice.

        The condition and write are one statement so a concurrent photographer
        decision cannot be replaced between a separate read and update. The
        ordinary invalidation trigger leaves this ranking write unattributed.
        """
        if self.workspace_id is None:
            raise RuntimeError("Catalog unavailable")
        changed = self.conn.execute(
            f"""UPDATE photos SET flag='flagged', working_copy_evicted_mtime=NULL WHERE id=? AND (flag='none' OR flag IS NULL)
               AND EXISTS (SELECT 1 FROM photo_workspace_visibility
                           WHERE photo_id=photos.id AND workspace_id=?)
               AND NOT EXISTS (SELECT 1 FROM current_flag_attribution a
                               WHERE a.photo_id=photos.id AND a.flag IS photos.flag
                                 AND {_MANUAL_FLAG})""",
            (photo_id, self.workspace_id),
        ).rowcount
        return bool(changed)

    def wildlife_excluded_states(self, photo_ids: Iterable[int]) -> dict[int, int]:
        """``{photo_id: 0 or 1}`` for the named photos the library can see.

        Missing photos and photos outside the library are absent.
        """
        if self.workspace_id is None:
            raise RuntimeError("Catalog unavailable")
        states = {}
        for chunk in self._chunks(photo_ids):
            placeholders = ",".join("?" for _ in chunk)
            rows = self.conn.execute(
                f"""SELECT p.id, COALESCE(p.wildlife_excluded, 0) AS excluded
                    FROM photos p
                    WHERE p.id IN ({placeholders})
                      AND EXISTS (
                          SELECT 1 FROM photo_workspace_visibility wf
                          WHERE wf.photo_id = p.id
                            AND wf.workspace_id = ?
                      )""",
                [*chunk, self.workspace_id],
            ).fetchall()
            for row in rows:
                states[row["id"]] = int(row["excluded"])
        return states

    def set_flags(
        self, photo_ids: Collection[int], flag: str, *, verify_workspace: bool = True,
    ) -> None:
        """Set the flag of several photos in one transaction; see ``set_ratings``."""
        self._set_many(
            photo_ids,
            "flag",
            flag,
            verify_workspace=verify_workspace,
        )

    def _set_many(self, photo_ids, column, value, *, verify_workspace):
        if not photo_ids:
            return
        if verify_workspace:
            for photo_id in photo_ids:
                self._verify_photo(photo_id)
        for chunk in self._chunks(photo_ids):
            placeholders = ",".join("?" for _ in chunk)
            if column == "flag" and value == "flagged":
                self.conn.execute(
                    f"""UPDATE photos SET working_copy_evicted_mtime=NULL
                        WHERE flag IS NOT 'flagged' AND id IN ({placeholders})""", chunk,
                )
            self.conn.execute(
                f"UPDATE photos SET {column} = ? WHERE id IN ({placeholders})",
                [value, *chunk],
            )

    def set_current_flag_note(
        self, photo_ids, flag, description, *, source=None, reason=None,
        keeper_photo_id=None, comparison=None,
    ):
        """Publish only inside the flag writer's unit of work, with no history dependency.

        ``keeper_photo_id`` names the photo kept instead of these (a
        relational reject) and ``comparison`` the measurement that decided it
        (a JSON-ready dict); both apply to every id given, so a caller with a
        different keeper per photo calls once per photo.
        """
        if self.workspace_id is None:
            raise RuntimeError("Catalog unavailable")
        if not self.conn.in_transaction:
            raise RuntimeError("Current flag attribution requires the flag write transaction")
        comparison_json = json.dumps(comparison) if comparison is not None else None
        self.conn.executemany(
            """INSERT OR REPLACE INTO current_flag_attribution
               (photo_id, workspace_id, flag, source, reason, description, keeper_photo_id, comparison)
               SELECT id, ?, flag, ?, ?, ?, ?, ? FROM photos WHERE id=? AND flag IS ?""",
            [(self.workspace_id, source, reason, description, keeper_photo_id, comparison_json, pid, flag)
             for pid in photo_ids],
        )

    def current_flag_note(self, photo_id):
        """Current visible note; manual confirmations do not impersonate agent notes.

        A note is visible when it says who decided, why, or which photo was
        kept instead. ``keeper_filename`` is None when the keeper has since
        been deleted from the catalog.
        """
        if self.workspace_id is None:
            raise RuntimeError("Catalog unavailable")
        row = self.conn.execute(
            """SELECT a.flag, a.source, a.reason, a.description, a.created_at AS at,
                      a.keeper_photo_id, a.comparison, k.filename AS keeper_filename,
                      k.flag AS keeper_flag, kv.photo_id IS NOT NULL AS keeper_visible
               FROM current_flag_attribution a JOIN photos p ON p.id=a.photo_id
               LEFT JOIN photos k ON k.id=a.keeper_photo_id AND a.keeper_deleted_at IS NULL
               LEFT JOIN photo_workspace_visibility kv ON kv.photo_id=k.id AND kv.workspace_id=?
               WHERE a.photo_id=? AND a.workspace_id=? AND a.flag IS p.flag
                 AND (a.source IS NOT NULL OR a.reason IS NOT NULL
                      OR a.keeper_photo_id IS NOT NULL)""",
            (self.workspace_id, photo_id, self.workspace_id),
        ).fetchone()
        return self._decode_comparison(self._keeper_visible(dict(row))) if row else None

    def orphaned_rejections(self):
        """Rejects in the visible scope whose keeper no longer justifies them.

        A reject recorded in favor of another photo stands only while that
        photo is still in the catalog and not itself rejected. Each row
        carries ``orphan_reason``: ``keeper_deleted`` or ``keeper_rejected``.
        """
        if self.workspace_id is None:
            raise RuntimeError("Catalog unavailable")
        rows = self.conn.execute(
            """SELECT a.photo_id, p.filename, a.keeper_photo_id, k.filename AS keeper_filename,
                      a.comparison, a.description, a.created_at AS at,
                      CASE WHEN k.id IS NULL THEN 'keeper_deleted' ELSE 'keeper_rejected' END
                        AS orphan_reason
               FROM current_flag_attribution a
               JOIN photos p ON p.id=a.photo_id AND p.flag IS a.flag
               JOIN photo_workspace_visibility v ON v.photo_id=p.id AND v.workspace_id=?
               LEFT JOIN photos k ON k.id=a.keeper_photo_id AND a.keeper_deleted_at IS NULL
               WHERE a.flag='rejected' AND a.keeper_photo_id IS NOT NULL
                 AND (k.id IS NULL OR k.flag='rejected')
               ORDER BY a.created_at DESC, a.photo_id""",
            (self.workspace_id,),
        ).fetchall()
        return [self._decode_comparison(dict(row)) for row in rows]

    def culling_flag_states(self, photo_ids):
        """Read flag and its current confirmation together, within visible scope.

        The attribution trigger invalidates every flag write. Only an explicit
        review write subsequently publishes attribution; a missing legacy row
        is unknown, and an attributed automated source is not a photographer.
        Flags are global, so a real manual decision remains valid when its photo
        is visible in another workspace. No catalog flag is changed here.
        ``keeper_visible`` says whether the keeper can be shown in this
        workspace (its thumbnail route answers 404 otherwise).
        """
        if self.workspace_id is None:
            raise RuntimeError("Catalog unavailable")
        result = {}
        for chunk in self._chunks(photo_ids):
            placeholders = ",".join("?" for _ in chunk)
            rows = self.conn.execute(
                f"""SELECT p.id, p.flag,
                    CASE WHEN {_MANUAL_FLAG} THEN p.flag END AS confirmed_flag,
                    CASE WHEN a.workspace_id=? THEN a.source END AS flag_source,
                    CASE WHEN a.workspace_id=? THEN a.reason END AS flag_reason,
                    a.keeper_photo_id, k.filename AS keeper_filename, a.comparison,
                    {photo_visible_in_workspace_sql("k.id")} AS keeper_visible
                    FROM photos p
                    LEFT JOIN current_flag_attribution a ON a.photo_id=p.id AND a.flag IS p.flag
                    LEFT JOIN photos k ON k.id=a.keeper_photo_id AND a.keeper_deleted_at IS NULL
                    WHERE {photo_visible_in_workspace_sql("p.id")} AND p.id IN ({placeholders})""",
                [self.workspace_id, self.workspace_id, self.workspace_id, self.workspace_id,
                 self.workspace_id, self.workspace_id, *chunk],
            )
            result.update({row["id"]: self._decode_comparison(self._keeper_visible(dict(row))) for row in rows})
        return result

    def flag_attributions(self, photo_ids):
        """Capture exact current attribution before a reversible explicit write."""
        result = {}
        for chunk in self._chunks(photo_ids):
            placeholders = ",".join("?" for _ in chunk)
            rows = self.conn.execute(
                f"""SELECT a.* FROM current_flag_attribution a
                    JOIN photos p ON p.id=a.photo_id AND p.flag IS a.flag
                    WHERE a.photo_id IN ({placeholders})""", chunk,
            )
            result.update({row["photo_id"]: dict(row) for row in rows})
        return result

    def confirm_duplicate_choices(self, winner_id, loser_ids):
        """Publish an explicit duplicate choice inside its metadata transaction.

        Keeping a copy preserves its flag; it does not turn an unflagged copy
        into a flagged keeper. An explicit clear is still a confirmed decision.
        Duplicate resolution has no flag-only Undo entry: its metadata merge
        is not reversible independently of these choices.
        """
        row = self.conn.execute("SELECT flag FROM photos WHERE id=?", (winner_id,)).fetchone()
        if row is None:
            raise ValueError("Duplicate winner no longer exists")
        flag = row[0] or "none"
        if row[0] is None:
            self.set_flag(winner_id, flag, verify_workspace=False)
        self.set_current_flag_note([winner_id], flag, "Kept this duplicate copy")
        self.set_current_flag_note(loser_ids, "rejected", "Rejected duplicate copies by user choice")

    def transfer_flag_for_merge(self, source_id, surviving_id, flag):
        """Carry only the winning queue photo's matching current attribution.

        Capture before the flag UPDATE invalidates attribution, including when
        the survivor itself wins. Unknown or stale evidence stays unknown.
        The merge owns the transaction and the losing photo's deletion.
        """
        state = self.flag_attributions([source_id]).get(source_id)
        self.conn.execute("UPDATE photos SET flag = ? WHERE id = ?", (flag, surviving_id))
        if state is not None and state["flag"] == flag:
            # A reject absorbed by its own keeper cannot be rejected in favor of
            # itself; a stamped reference names a deleted keeper whose id the
            # survivor merely reused, and stays.
            own_keeper = (
                state.get("keeper_photo_id") == surviving_id
                and state.get("keeper_deleted_at") is None
            )
            self.conn.execute(
                """INSERT INTO current_flag_attribution
                   (photo_id,workspace_id,flag,source,reason,description,created_at,
                    keeper_photo_id,comparison,keeper_deleted_at)
                   VALUES (?,?,?,?,?,?,?,?,?,?)""",
                (surviving_id, state["workspace_id"], flag, state["source"],
                 state["reason"], state["description"], state["created_at"],
                 None if own_keeper else state.get("keeper_photo_id"),
                 None if own_keeper else state.get("comparison"),
                 None if own_keeper else state.get("keeper_deleted_at")),
            )

    def record_flag_attribution_history(self, edit_id, photo_ids, before, after):
        """Keep replay metadata with its edit; history pruning cascades it away."""
        if not self.conn.in_transaction:
            raise RuntimeError("Flag replay metadata requires the flag write transaction")
        self.conn.executemany(
            "INSERT INTO flag_attribution_history VALUES(?,?,?,?)",
            [(edit_id, pid, json.dumps(before[pid]) if pid in before else None,
              json.dumps(after[pid]) if pid in after else None) for pid in photo_ids],
        )

    def restore_flag_attribution_history(self, edit_id, photo_id, *, undo):
        """Restore only captured metadata; legacy replay never manufactures it."""
        field = "old_state" if undo else "new_state"
        row = self.conn.execute(
            f"SELECT {field} FROM flag_attribution_history WHERE edit_id=? AND photo_id=?",
            (edit_id, photo_id),
        ).fetchone()
        if row is None or row[0] is None:
            return
        state = json.loads(row[0])
        if state["photo_id"] != photo_id:
            raise ValueError("Flag attribution belongs to a different photo")
        self.republish_flag_note(photo_id, state)

    def republish_flag_note(self, photo_id, state):
        """Re-insert a captured attribution row, if the photo still holds its flag.

        ``state`` is a row as ``flag_attributions`` captured it (comparison
        as stored JSON). Rows captured before the keeper columns existed
        carry none of those keys. Used by replay and by an Apply that
        rewrites an unchanged reject's flag, whose trigger would otherwise
        drop the relation the user already saved.
        """
        if not self.conn.in_transaction:
            raise RuntimeError("Current flag attribution requires the flag write transaction")
        self.conn.execute(
            """INSERT OR REPLACE INTO current_flag_attribution
               (photo_id,workspace_id,flag,source,reason,description,created_at,
                keeper_photo_id,comparison,keeper_deleted_at)
               SELECT p.id,(SELECT id FROM catalog_settings WHERE id=?),p.flag,?,?,?,?,?,?,? FROM photos p
               WHERE p.id=? AND p.flag IS ?""",
            (state["workspace_id"], state["source"], state["reason"], state["description"],
             state["created_at"], state.get("keeper_photo_id"), state.get("comparison"),
             state.get("keeper_deleted_at"), photo_id, state["flag"]),
        )

    def _verify_photo(self, photo_id):
        if self.workspace_id is None:
            raise RuntimeError("Catalog unavailable")
        row = self.conn.execute(
            "SELECT 1 FROM photos p "
            "JOIN photo_workspace_visibility wf ON wf.photo_id = p.id "
            "WHERE p.id = ? AND wf.workspace_id = ?",
            (photo_id, self.workspace_id),
        ).fetchone()
        if row is None:
            raise ValueError(
                f"Photo {photo_id} does not belong to the library"
            )

    def _chunks(self, values: Iterable[int]) -> Iterator[list[int]]:
        values = list(values)
        return (
            values[index:index + self.chunk_size]
            for index in range(0, len(values), self.chunk_size)
        )
