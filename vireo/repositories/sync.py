"""Persistence for the pending XMP sync queue (``pending_changes``).

Callers reach it as ``db.pending_changes`` (a fresh repository per access,
see ``Database.pending_changes``); the reads and the simple writes have no
forwarding wrappers on ``Database``.

Queue a change with :meth:`queue` and cancel one with :meth:`cancel`, which
queues the inverse of a captured keyword intent that may already have
reached a sidecar (it checks :meth:`keyword_sidecar_alias`). ``Database``
owns the catalog key and decides whether flag sync is on;
``services/pending_changes.py`` decides when a clear also drops equivalent
flat removals (``clear_pending`` and ``clear_pending_by_token``, through
:meth:`clear_equivalent_flat_removals`).

Queries resolve the catalog key on demand. Several of these methods only
consult it once a row turns up (the staged sync scopes or the sync
claim), so the repository takes the resolver (``Database._ws_id``) rather
than an id and resolves it only at those points. Methods that
take an optional ``workspace_id`` fall back to it the same way.

No method here commits: the route, job or service that queues or retires
a change owns the unit of work (``db.transaction()``).
"""

import json
import os
import sqlite3
import uuid
from collections.abc import Callable, Collection, Iterable, Iterator, Mapping, Sequence
from typing import Any

from keyword_normalization import keyword_match_key, normalize_keyword_display
from sidecar_identity import sidecar_paths_alias

# How a staged-scope read names a pending row: its ``change_token``, or
# ``("id", id)`` for rows that predate the column.
ChangeIdentity = str | tuple[str, int]
# ``(identity, change_id, photo_id)`` for each library row, then the
# ``photos_here``, ``photos_elsewhere`` and ``photos_here_with_sibling_edits``
# counts.
StagedScope = tuple[list[tuple[ChangeIdentity, int, int]], int, int, int]


class SyncRepository:
    def __init__(
        self,
        conn: sqlite3.Connection,
        resolve_workspace_id: Callable[[], int],
        *,
        chunk_size: int = 800,
    ) -> None:
        self.conn = conn
        self._resolve_workspace_id = resolve_workspace_id
        self.chunk_size = chunk_size

    def remap_photo_keyword_intents(self, losing: int, survivor: int) -> None:
        """Retain each workspace's keyword work before a photo-row collapse."""
        for row in self.conn.execute(
            "SELECT id FROM pending_changes WHERE photo_id=? AND change_type IN ('keyword_add','keyword_remove','keyword_remove_flat')",
            (losing,),
        ).fetchall():
            self.conn.execute('UPDATE pending_changes SET photo_id=?, change_token=? WHERE id=?',
                              (survivor, str(uuid.uuid4()), row['id']))

    @property
    def workspace_id(self) -> int:
        """The fixed catalog key for library queries."""
        return self._resolve_workspace_id()

    def _chunks(self, values: Iterable[Any], size: int | None = None) -> Iterator[list[Any]]:
        size = self.chunk_size if size is None else size
        values = list(values)
        return (
            values[index:index + size]
            for index in range(0, len(values), size)
        )

    # -- reads ----------------------------------------------------------------

    def count(self) -> int:
        """Return pending changes count."""
        return self.conn.execute(
            "SELECT COUNT(*) FROM pending_changes WHERE workspace_id = ?",
            (self.workspace_id,),
        ).fetchone()[0]

    def list_all(self) -> list[sqlite3.Row]:
        """Return all pending changes ordered by creation time."""
        return self.conn.execute(
            "SELECT * FROM pending_changes WHERE workspace_id = ? ORDER BY created_at, id",
            (self.workspace_id,),
        ).fetchall()

    def pending_folders(self) -> list[sqlite3.Row]:
        return self.conn.execute(
            """SELECT DISTINCT f.id, f.path FROM pending_changes pc
               JOIN photos p ON p.id = pc.photo_id
               JOIN folders f ON f.id = p.folder_id
               WHERE pc.workspace_id = ? ORDER BY f.path""",
            (self.workspace_id,),
        ).fetchall()

    def list_for_review(
        self, workspace_id: int, *, folder_id: int | None = None, photo_ids: Sequence[int] | None = None,
    ) -> list[sqlite3.Row]:
        """``workspace_id``'s pending changes with each photo's filename and folder.

        Oldest first (``created_at``, then ``id``). Each row is the full
        ``pending_changes`` row plus ``filename``, ``folder_id`` and
        ``folder_path`` (None when the folder row is gone).
        """
        # Keep a large import in one bound parameter, and an empty import empty.
        extra, params = "", []
        if folder_id is not None:
            extra = " AND p.folder_id = ?"
            params.append(folder_id)
        if photo_ids is not None:
            extra += " AND pc.photo_id IN (SELECT value FROM json_each(?))"
            params.append(json.dumps(photo_ids))
        return self.conn.execute(
            f"""
            SELECT pc.*, p.filename, p.folder_id, f.path AS folder_path
            FROM pending_changes pc
            JOIN photos p ON p.id = pc.photo_id
            LEFT JOIN folders f ON f.id = p.folder_id
            WHERE pc.workspace_id = ?{extra}
            ORDER BY pc.created_at, pc.id
            """,
            (workspace_id, *params),
        ).fetchall()

    def status_counts(self) -> list[sqlite3.Row]:
        """Totals and per-type counts of the queue, read in one statement.

        The first row has ``change_type`` NULL, ``changes`` the queue length
        and ``photos`` the distinct photo count; each later row is one
        ``change_type`` with its ``changes`` count (``photos`` 0).
        """
        return self.conn.execute(
            """SELECT NULL AS change_type, COUNT(*) AS changes,
                      COUNT(DISTINCT photo_id) AS photos
               FROM pending_changes WHERE workspace_id = ?
               UNION ALL
               SELECT change_type, COUNT(*), 0
               FROM pending_changes WHERE workspace_id = ? GROUP BY change_type""",
            (self.workspace_id, self.workspace_id),
        ).fetchall()

    def count_queued_location_photos(self) -> int:
        """Photos with a queued ``location`` change that carry a location keyword."""
        return self.conn.execute(
            """SELECT COUNT(DISTINCT pc.photo_id)
               FROM pending_changes pc
               JOIN photo_keywords pk ON pk.photo_id = pc.photo_id
               JOIN keywords k ON k.id = pk.keyword_id
               WHERE pc.workspace_id = ? AND pc.change_type = 'location'
                 AND k.type = 'location'""",
            (self.workspace_id,),
        ).fetchone()[0]

    def get_by_ids(self, change_ids: Iterable[int]) -> list[sqlite3.Row]:
        """The library's pending rows among ``change_ids``, chunked."""
        changes = []
        for chunk in self._chunks(change_ids):
            placeholders = ",".join("?" for _ in chunk)
            changes.extend(self.conn.execute(
                f"SELECT * FROM pending_changes "
                f"WHERE id IN ({placeholders}) AND workspace_id = ?",
                list(chunk) + [self.workspace_id],
            ).fetchall())
        return changes

    def delete_workspace(self, workspace_id: int) -> list[sqlite3.Row]:
        """Delete every pending change in ``workspace_id`` and return the rows.

        The rows are read before the delete. Does not commit: the discard
        route holds ``BEGIN IMMEDIATE`` across its revision check, this
        delete and the history record.
        """
        changes = self.conn.execute(
            "SELECT * FROM pending_changes WHERE workspace_id = ?",
            (workspace_id,),
        ).fetchall()
        self.conn.execute(
            "DELETE FROM pending_changes WHERE workspace_id = ?",
            (workspace_id,),
        )
        return changes

    def staged_scope_by_photos(self, photo_ids: Collection[int]) -> StagedScope:
        """Photo-id scoped variant of :meth:`staged_scope`.

        Used by the post-transfer residual check for a NAS send: the
        tracked-merge path in ``send_pending_archive`` reparents each staged
        photo onto the destination folder id, so a folder-id-scoped re-read
        would miss any edit queued during the copy and the completed job
        would falsely claim no metadata missed the transfer. Photo ids
        survive the reparent, so the caller captures them before the move
        and passes them here. Return shape matches :meth:`staged_scope`.
        """
        here_photos, here_changes, other_photos = set(), [], set()
        if not photo_ids:
            return here_changes, 0, 0, 0
        for chunk in self._chunks(photo_ids):
            placeholders = ",".join("?" * len(chunk))
            for row in self.conn.execute(
                f"SELECT id, photo_id, workspace_id, change_token "
                f"FROM pending_changes "
                f"WHERE photo_id IN ({placeholders})",
                tuple(chunk),
            ):
                if row["workspace_id"] == self.workspace_id:
                    identity = row["change_token"] or ("id", row["id"])
                    here_changes.append((identity, row["id"], row["photo_id"]))
                    here_photos.add(row["photo_id"])
                else:
                    other_photos.add(row["photo_id"])
        return (
            here_changes,
            len(here_photos),
            len(other_photos - here_photos),
            len(other_photos & here_photos),
        )

    def staged_scope(self, folder_ids: Iterable[int]) -> StagedScope:
        """Return ``(changes, photos_here, photos_elsewhere, photos_here_with_sibling_edits)``.

        ``changes`` is a list of ``(identity, change_id, photo_id)``, where
        ``identity`` is the row's ``change_token`` -- a uuid assigned at
        insert. Callers comparing one read against the next must key on it
        rather than on the id: ``pending_changes.id`` is a bare rowid SQLite
        re-issues to the next insert, so a change queued right after a sync
        cleared one can arrive wearing the id that just left, and look to the
        caller like a row it has already dealt with. The column is nullable
        with no backfill, so rows predating it fall back to the id and keep
        exactly the exposure they have always had.

        ``change_ids`` and ``photos_here`` cover the library only,
        matching what ``sync.sync_to_xmp`` will actually write: the queue is
        library-scoped by design and the ordinary sync job respects that.

        ``photos_elsewhere`` counts photos whose only queued edits belong to
        another workspace. The sidecar is global to the photo, so those edits
        are real and this sync will not write them -- the banner has to say so
        rather than let a number read as "everything is covered".

        ``photos_here_with_sibling_edits`` counts photos in ``photos_here``
        that *also* have queued edits in a sibling workspace. Those photos are
        already promised by the "here" number, so they must not double-count
        into ``photos_elsewhere`` (which would read as extra photos rather
        than the same photo carrying two workspaces' edits). The overlap is
        reported separately so the UI can still warn that the sibling's
        changes on those photos will remain unwritten after the pre-transfer
        sync -- the sidecar is shared and only the library's edits
        travel with it.
        """
        here_photos, here_changes, other_photos = set(), [], set()
        # The photo id rides along so a caller can tell which photos a pass
        # actually wrote without a second query.
        for chunk in self._chunks(folder_ids):
            placeholders = ",".join("?" * len(chunk))
            for row in self.conn.execute(
                f"SELECT pc.id, pc.photo_id, pc.workspace_id, pc.change_token "
                f"FROM pending_changes pc "
                f"JOIN photos p ON p.id = pc.photo_id "
                f"WHERE p.folder_id IN ({placeholders})",
                tuple(chunk),
            ):
                if row["workspace_id"] == self.workspace_id:
                    identity = row["change_token"] or ("id", row["id"])
                    here_changes.append((identity, row["id"], row["photo_id"]))
                    here_photos.add(row["photo_id"])
                else:
                    other_photos.add(row["photo_id"])
        return (
            here_changes,
            len(here_photos),
            len(other_photos - here_photos),
            len(other_photos & here_photos),
        )

    def keyword_removal_keys(self, photo_id: int, hierarchical: bool = False) -> set[str]:
        """Return normalized keyword keys awaiting removal for a photo.

        Reads across workspaces because photo metadata is global even though
        the sync queue is presented per workspace. ``keyword_remove_flat``
        suppresses flat XMP re-imports only; callers processing hierarchical
        entries request ``hierarchical=True`` and receive full removals only.
        """
        change_types = (
            ("keyword_remove",)
            if hierarchical
            else ("keyword_remove", "keyword_remove_flat")
        )
        placeholders = ",".join("?" for _ in change_types)
        rows = self.conn.execute(
            f"""SELECT value FROM pending_changes
                WHERE photo_id = ?
                  AND change_type IN ({placeholders})""",
            [photo_id, *change_types],
        ).fetchall()
        return {
            key
            for row in rows
            if (key := keyword_match_key(row["value"]))
        }

    def keyword_sidecar_alias(self, photo_id: int, workspace_id: int, value: str) -> bool:
        """Return whether another queued keyword edit reaches this sidecar."""
        needs_inverse = False
        # Resolve all candidate sidecars, as sync does: differing
        # basenames or folder spellings may still alias one file.
        # Do not conservatively treat unrelated homonyms as shared;
        # that would turn a cancelled add into a destructive removal.
        candidates = self.conn.execute(
            "SELECT DISTINCT f.path, p.filename FROM photos p "
            "JOIN folders f ON f.id = p.folder_id "
            "JOIN pending_changes pc ON pc.photo_id = p.id "
            "WHERE p.id != ? AND pc.workspace_id = ? AND pc.value = ? COLLATE NOCASE "
            "AND pc.change_type IN ('keyword_add', 'keyword_remove', 'keyword_remove_flat')",
            (photo_id, workspace_id, value),
        ).fetchall()
        if candidates:
            own = self.conn.execute(
                "SELECT f.path, p.filename FROM photos p JOIN folders f ON f.id = p.folder_id "
                "WHERE p.id = ?", (photo_id,),
            ).fetchone()
            if own is not None:
                def sidecar_path(row):
                    return os.path.join(row["path"], os.path.splitext(row["filename"])[0] + ".xmp")

                own_path = os.path.realpath(sidecar_path(own))
                for path in {sidecar_path(row) for row in candidates}:
                    if sidecar_paths_alias(own_path, os.path.realpath(path)):
                        needs_inverse = True
                        break
        return needs_inverse

    # -- writes ---------------------------------------------------------------

    def queue(
        self,
        photo_id: int,
        change_type: str,
        value: str,
        workspace_id: int | None = None,
    ) -> str | None:
        """Add a change to the sync queue, skipping redundant intents (no commit).

        See ``Database.queue_change``. Returns the inserted pending change
        token, or None if already queued.
        """
        # Normalization choke point for sidecar-bound keyword names: the
        # queued value is written verbatim into XMP by sync_to_xmp, so a
        # stray-quote variant here would leak into sidecars even though
        # add_keyword stores the clean spelling. Normalizing in one place
        # also keeps the (photo_id, change_type, value) dedupe below and
        # the add/remove cancellation in app.py working on one spelling.
        if change_type in ("keyword_add", "keyword_remove", "keyword_remove_flat"):
            value = normalize_keyword_display(value)
            if not value:
                return None
        ws_id = workspace_id if workspace_id is not None else self.workspace_id
        if change_type == "rating":
            latest = self.conn.execute(
                "SELECT id, value FROM pending_changes WHERE photo_id = ? "
                "AND change_type = 'rating' AND workspace_id = ? ORDER BY id DESC LIMIT 1",
                (photo_id, ws_id),
            ).fetchone()
            existing = latest is not None and latest["value"] == value
            if existing:
                existing = self.conn.execute(
                    "SELECT 1 FROM pending_changes WHERE workspace_id = ? "
                    "AND id > ? AND photo_id != ? AND change_type = 'rating' LIMIT 1",
                    (ws_id, latest["id"], photo_id),
                ).fetchone() is None
        elif change_type in ("keyword_add", "keyword_remove", "keyword_remove_flat"):
            latest = self.conn.execute(
                "SELECT id, change_type, value FROM pending_changes WHERE photo_id = ? "
                "AND workspace_id = ? AND value = ? COLLATE NOCASE AND change_type IN "
                "('keyword_add', 'keyword_remove', 'keyword_remove_flat') "
                "ORDER BY created_at DESC, id DESC LIMIT 1",
                (photo_id, ws_id, value),
            ).fetchone()
            existing = (latest is not None and latest["change_type"] == change_type
                        and latest["value"] == value)
            if existing:
                # Another photo can share this sidecar. Do not discard a
                # repeated intent after an intervening edit on that photo.
                existing = self.conn.execute(
                    "SELECT 1 FROM pending_changes WHERE workspace_id = ? AND id > ? "
                    "AND photo_id != ? AND value = ? COLLATE NOCASE AND change_type IN "
                    "('keyword_add', 'keyword_remove', 'keyword_remove_flat') LIMIT 1",
                    (ws_id, latest["id"], photo_id, value),
                ).fetchone() is None
        else:
            existing = self.conn.execute(
                "SELECT id FROM pending_changes WHERE photo_id = ? AND change_type = ? AND value = ? AND workspace_id = ?",
                (photo_id, change_type, value, ws_id),
            ).fetchone()
        if existing:
            return None
        change_token = str(uuid.uuid4())
        self.conn.execute(
            "INSERT INTO pending_changes (photo_id, change_type, value, change_token, workspace_id) VALUES (?, ?, ?, ?, ?)",
            (photo_id, change_type, value, change_token, ws_id),
        )
        return change_token

    def queue_merged_rating(self, photo_id: int, rating: int, workspace_ids: Iterable[int]) -> None:
        """Supersede old ratings, even for partial syncs or a previously linked workspace."""
        self.conn.execute(
            "DELETE FROM pending_changes WHERE photo_id = ? AND change_type = 'rating'",
            (photo_id,),
        )
        for workspace_id in workspace_ids:
            self.queue(photo_id, "rating", str(rating), workspace_id=workspace_id)

    def claim_for_sync(self, changes: Sequence[Mapping[str, Any]]) -> list[sqlite3.Row]:
        """Mark selected edits as possibly written and return surviving rows.

        See ``pending_changes.claim_pending_changes_for_sync``, whose unit of
        work commits the claim. Does not commit.
        """
        claimed = {}
        for chunk in self._chunks(changes, size=400):
            placeholders = ",".join("(?, ?)" for _ in chunk)
            params = [part for c in chunk for part in (c["id"], c["change_token"] or "")]
            rows = self.conn.execute(
                f"""UPDATE pending_changes SET sync_started = 1
                    WHERE workspace_id = ?
                      AND (id, COALESCE(change_token, '')) IN (VALUES {placeholders})
                    RETURNING *""",
                [self.workspace_id, *params],
            ).fetchall()
            claimed.update({(c["id"], c["change_token"]): c for c in rows})
        return [claimed[key] for c in changes
                if (key := (c["id"], c["change_token"])) in claimed]

    def keyword_intents_for_photo(self, photo_id: int) -> list[sqlite3.Row]:
        """All workspace keyword intents for a shared photo, including detached scopes."""
        return self.conn.execute(
            "SELECT * FROM pending_changes WHERE photo_id=? AND change_type IN "
            "('keyword_add', 'keyword_remove', 'keyword_remove_flat') ORDER BY id", (photo_id,),
        ).fetchall()

    def retained_keyword_ancestor_names(self, photo_id: int) -> set[str]:
        """Ancestor labels needed by still-attached keyword hierarchies."""
        return {row['name'] for row in self.conn.execute(
            "WITH RECURSIVE ancestors(id, name, parent_id) AS ("
            "SELECT p.id, p.name, p.parent_id FROM photo_keywords pk "
            "JOIN keywords k ON k.id=pk.keyword_id JOIN keywords p ON p.id=k.parent_id "
            "WHERE pk.photo_id=? UNION "
            "SELECT p.id, p.name, p.parent_id FROM keywords p JOIN ancestors a ON p.id=a.parent_id"
            ") SELECT name FROM ancestors", (photo_id,),
        )}

    def retire_keyword_intents(self, photo_id: int, values: Collection[str]) -> list[sqlite3.Row]:
        """Retire selected spellings globally; caller retains captured-write repair work.

        Must run in the caller's writer transaction. Returning the old tokens
        and claim state lets a domain decision replace them in authorized
        visible scopes without letting an old sync acknowledge the new rows.
        """
        removed = []
        for chunk in self._chunks(list(dict.fromkeys(values))):
            marks = ','.join('?' for _ in chunk)
            removed.extend(self.conn.execute(
                "DELETE FROM pending_changes WHERE photo_id=? AND change_type IN "
                "('keyword_add', 'keyword_remove', 'keyword_remove_flat') "
                f"AND value IN ({marks}) RETURNING *", [photo_id, *chunk],
            ).fetchall())
        return removed

    def flat_keyword_removals(self, photo_id: int, value: str) -> list[dict[str, Any]]:
        """The queued ``keyword_remove_flat`` rows for one photo and keyword.

        Every workspace's, since the sidecar they target belongs to the photo,
        matched case-insensitively. Returned as ``{"workspace_id", "value"}``
        dicts.
        """
        return [dict(row) for row in self.conn.execute(
            """SELECT workspace_id, value FROM pending_changes
               WHERE photo_id = ? AND change_type = 'keyword_remove_flat'
                 AND value = ? COLLATE NOCASE""",
            (photo_id, value),
        )]

    def cancel(
        self,
        photo_id: int,
        change_type: str | None = None,
        value: str | None = None,
        workspace_id: int | None = None,
    ) -> int:
        """Delete matching pending changes, preserving captured keyword intents.

        Return the number of rows removed.

        If a keyword may already have reached a writer, cancelling it queues
        its inverse in the same transaction. The inverse is also marked as
        possibly written: further toggles must keep explicit repair work
        until a sync acknowledges it, even if the first write fails.

        """
        ws_id = workspace_id if workspace_id is not None else self._resolve_workspace_id()
        return self._cancel(photo_id, ws_id, change_type, value, removal="keyword_remove")

    def cancel_dropped_keyword_adds(self, photo_id: int, dropped: set[str]) -> None:
        """Retire only additions superseded by a successful sidecar read, across workspaces."""
        for row in self.keyword_intents_for_photo(photo_id):
            if row["change_type"] == "keyword_add" and keyword_match_key(row["value"]) in dropped:
                # A captured flat addition can still finish. Its inverse must
                # leave any same-named segments in Lightroom hierarchies intact.
                self._cancel(photo_id, row["workspace_id"], "keyword_add", row["value"],
                             removal="keyword_remove_flat")

    def _cancel(
        self, photo_id: int, ws_id: int, change_type: str | None, value: str | None, *, removal: str,
    ) -> int:
        removed = self.delete_matching(photo_id, ws_id, change_type=change_type, value=value)
        inverse = {"keyword_add": removal, "keyword_remove": "keyword_add"}
        for row in removed:
            if row["change_type"] in inverse and (
                row["sync_started"] or self.keyword_sidecar_alias(photo_id, ws_id, row["value"])
            ):
                kind = inverse[row["change_type"]]
                self.queue(photo_id, kind, row["value"], workspace_id=ws_id)
                self.mark_sync_started(photo_id, ws_id, kind, row["value"])
        return len(removed)

    def delete_matching(
        self,
        photo_id: int,
        workspace_id: int,
        change_type: str | None = None,
        value: str | None = None,
    ) -> list[sqlite3.Row]:
        """Delete a photo's pending changes in one workspace; return the rows.

        Does not commit: ``Database.remove_pending_changes`` queues any
        inverse in the same transaction.
        """
        clauses = ["photo_id = ?", "workspace_id = ?"]
        params = [photo_id, workspace_id]
        if change_type is not None:
            clauses.append("change_type = ?")
            params.append(change_type)
        if value is not None:
            clauses.append("value = ?")
            params.append(value)

        return self.conn.execute(
            f"DELETE FROM pending_changes WHERE {' AND '.join(clauses)} RETURNING *",
            params,
        ).fetchall()

    def mark_sync_started(self, photo_id: int, workspace_id: int, change_type: str, value: str) -> None:
        """Flag matching rows as possibly written. Does not commit."""
        self.conn.execute(
            "UPDATE pending_changes SET sync_started = 1 "
            "WHERE photo_id = ? AND workspace_id = ? AND change_type = ? AND value = ?",
            (photo_id, workspace_id, change_type, value),
        )

    def remove_token(self, change_token: str) -> int:
        """Delete a single pending change by immutable token (no commit). Returns rows removed."""
        cur = self.conn.execute(
            "DELETE FROM pending_changes WHERE change_token = ? AND workspace_id = ?",
            (change_token, self.workspace_id),
        )
        return cur.rowcount

    def delete_by_ids(
        self,
        change_ids: Sequence[int],
        *,
        clear_equivalent_flat_removals: bool = False,
        expected_tokens: Sequence[str | None] | None = None,
    ) -> list[sqlite3.Row]:
        """Delete pending changes by id (token-checked when tokens are given).

        See ``pending_changes.clear_pending``. Returns the flat keyword removals
        that were cleared when ``clear_equivalent_flat_removals`` is true
        (else an empty list). Does not commit.
        """
        workspace_id = self.workspace_id
        synced_changes = []
        if expected_tokens is None:
            for chunk in self._chunks(change_ids):
                placeholders = ",".join("?" for _ in chunk)
                if clear_equivalent_flat_removals:
                    rows = self.conn.execute(
                        f"""SELECT photo_id, change_type, value
                            FROM pending_changes
                            WHERE id IN ({placeholders}) AND workspace_id = ?
                              AND change_type = 'keyword_remove_flat'""",
                        [*chunk, workspace_id],
                    ).fetchall()
                    synced_changes.extend(rows)
                self.conn.execute(
                    f"DELETE FROM pending_changes WHERE id IN ({placeholders}) AND workspace_id = ?",
                    [*chunk, workspace_id],
                )
        else:
            if len(expected_tokens) != len(change_ids):
                raise ValueError(
                    "expected_tokens must be the same length as change_ids"
                )
            tokened = [tok for tok in expected_tokens if tok is not None]
            legacy_ids = [
                cid for cid, tok in zip(change_ids, expected_tokens, strict=True)
                if tok is None
            ]
            for chunk in self._chunks(tokened):
                placeholders = ",".join("?" for _ in chunk)
                if clear_equivalent_flat_removals:
                    rows = self.conn.execute(
                        f"""SELECT photo_id, change_type, value
                            FROM pending_changes
                            WHERE change_token IN ({placeholders})
                              AND workspace_id = ?
                              AND change_type = 'keyword_remove_flat'""",
                        [*chunk, workspace_id],
                    ).fetchall()
                    synced_changes.extend(rows)
                self.conn.execute(
                    f"DELETE FROM pending_changes "
                    f"WHERE change_token IN ({placeholders}) "
                    f"AND workspace_id = ?",
                    [*chunk, workspace_id],
                )
            for chunk in self._chunks(legacy_ids):
                placeholders = ",".join("?" for _ in chunk)
                if clear_equivalent_flat_removals:
                    rows = self.conn.execute(
                        f"""SELECT photo_id, change_type, value
                            FROM pending_changes
                            WHERE id IN ({placeholders})
                              AND workspace_id = ?
                              AND change_token IS NULL
                              AND change_type = 'keyword_remove_flat'""",
                        [*chunk, workspace_id],
                    ).fetchall()
                    synced_changes.extend(rows)
                self.conn.execute(
                    f"DELETE FROM pending_changes "
                    f"WHERE id IN ({placeholders}) "
                    f"AND workspace_id = ? "
                    f"AND change_token IS NULL",
                    [*chunk, workspace_id],
                )
        return synced_changes

    def delete_by_tokens(
        self, change_tokens: Iterable[str], *, clear_equivalent_flat_removals: bool = False,
    ) -> list[sqlite3.Row]:
        """Delete pending changes named by their immutable tokens.

        See ``pending_changes.clear_pending_by_token``. Returns the flat keyword
        removals that were cleared when ``clear_equivalent_flat_removals`` is
        true (else an empty list). Does not commit.
        """
        workspace_id = self.workspace_id
        synced_changes = []
        for chunk in self._chunks(change_tokens):
            placeholders = ",".join("?" for _ in chunk)
            if clear_equivalent_flat_removals:
                synced_changes.extend(self.conn.execute(
                    f"""SELECT photo_id, change_type, value
                        FROM pending_changes
                        WHERE change_token IN ({placeholders}) AND workspace_id = ?
                          AND change_type = 'keyword_remove_flat'""",
                    [*chunk, workspace_id],
                ).fetchall())
            self.conn.execute(
                f"DELETE FROM pending_changes WHERE change_token IN ({placeholders}) "
                f"AND workspace_id = ?",
                [*chunk, workspace_id],
            )
        return synced_changes

    def clear_equivalent_flat_removals(
        self, changes: Iterable[Mapping[str, Any] | sqlite3.Row],
    ) -> None:
        """Clear shared-sidecar flat removals represented by ``changes``.

        Every ``keyword_remove_flat`` change in ``changes`` drops the queued
        flat removals of the same photo and keyword (case-insensitively) in
        every workspace, since they all target the photo's one sidecar.
        Does not commit.
        """
        shared_flat_removals = {
            (change["photo_id"], change["value"])
            for change in changes
            if change["change_type"] == "keyword_remove_flat"
        }
        if shared_flat_removals:
            self.conn.executemany(
                """DELETE FROM pending_changes
                   WHERE photo_id = ?
                     AND change_type = 'keyword_remove_flat'
                     AND value = ? COLLATE NOCASE""",
                shared_flat_removals,
            )
