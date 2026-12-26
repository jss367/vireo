"""Persistence for pending NAS transfers (``pending_archives``).

A row is an import's retained local originals waiting for the user to send
them to the NAS (see the top-level ``pending_archives`` module for the
transfer itself). Listing and discarding transfers use the catalog key.
The send job updates a transfer using its unique ID.

Callers reach it as ``db.pending_archives`` (a fresh repository per access,
see ``Database.pending_archives``); there are no forwarding wrappers on
``Database``. The ``pending_archives`` module's ``register_pending_archive``
and ``get_pending_archive`` run their SQL here (``register``, ``get``), both
scoped to the library.
"""

import json
import sqlite3
from collections.abc import Callable, Iterable, Iterator
from contextlib import contextmanager
from typing import Any

from sql_chunks import chunked


@contextmanager
def pending_transfer_errors() -> Iterator[None]:
    """Translate the trigger messages stored in existing catalogs."""
    try:
        yield
    except sqlite3.IntegrityError as exc:
        if str(exc) == "Pending NAS transfer workspace no longer exists":
            raise sqlite3.IntegrityError("The library for this NAS transfer is unavailable.") from None
        if str(exc) == "Send pending photos to NAS before deleting this workspace":
            raise sqlite3.IntegrityError("Send pending photos to the NAS before upgrading the library.") from None
        raise


class PendingArchiveRepository:
    def __init__(self, conn: sqlite3.Connection,
                 workspace_id_fn: Callable[[], int]) -> None:
        self.conn = conn
        self.workspace_id_fn = workspace_id_fn

    def register(
        self, archive_id: str, destination: str, staging_destination: str, target: Any,
    ) -> None:
        """Record a transfer for the library (kept if the id exists; no commit).

        ``target`` is stored as JSON in ``target_json``.
        """
        with pending_transfer_errors():
            self.conn.execute(
                "INSERT OR IGNORE INTO pending_archives "
                "(id, workspace_id, destination, staging_destination, target_json) VALUES (?, ?, ?, ?, ?)",
                (archive_id, self.workspace_id_fn(), destination, staging_destination, json.dumps(target)),
            )

    def get(self, archive_id: str) -> sqlite3.Row | None:
        """One of the library's transfers by id, or None."""
        return self.conn.execute(
            "SELECT * FROM pending_archives WHERE id = ? AND workspace_id = ?",
            (archive_id, self.workspace_id_fn()),
        ).fetchone()

    def update_target(self, archive_id: str, target: Any) -> None:
        """Persist confirmed mount evidence in the library (no commit)."""
        self.conn.execute(
            "UPDATE pending_archives SET target_json = ?, error = '' WHERE id = ? AND workspace_id = ?",
            (json.dumps(target), archive_id, self.workspace_id_fn()),
        )

    def open_staging_paths(self) -> list[str]:
        """Retained originals for filesystem overlap checks."""
        return [row["staging_destination"] for row in self.conn.execute(
            "SELECT staging_destination FROM pending_archives WHERE state != 'complete'"
        )]

    def open_with_review_collection(self) -> list[sqlite3.Row]:
        """The library's transfers not yet ``complete``, oldest first.

        Each row is every ``pending_archives`` column plus
        ``review_collection_id`` and ``collection_name`` from the import's
        review collection, both NULL when that collection is gone or belongs
        to another workspace.
        """
        return self.conn.execute(
            "SELECT a.*, c.id AS review_collection_id, c.name AS collection_name FROM pending_archives a "
            "LEFT JOIN collections c ON c.id = a.collection_id AND c.workspace_id = a.workspace_id "
            "WHERE a.workspace_id = ? AND a.state != 'complete' ORDER BY a.created_at",
            (self.workspace_id_fn(),),
        ).fetchall()

    def delete(self, archive_id: str) -> None:
        """Forget one of the library's transfers (the row only; no commit)."""
        self.conn.execute(
            "DELETE FROM pending_archives WHERE id = ? AND workspace_id = ?",
            (archive_id, self.workspace_id_fn()),
        )

    def cataloged_photo_totals(self, folder_ids: Iterable[int]) -> tuple[int, int | None]:
        """Count main photo files in a transfer tree, regardless of library visibility.

        Catalog sizes are estimates, not a measurement of disk allocation or
        a recursive inventory. Sidecars, companions and unindexed files can
        add bytes. Rejected photos still transfer and must be counted.
        """
        count = size = unknown = 0
        for ids in chunked(sorted(set(folder_ids))):
            row = self.conn.execute(
                "SELECT COUNT(*) AS n, COALESCE(SUM(MAX(COALESCE(file_size, 0), 0)), 0) AS bytes, "
                "COALESCE(SUM(CASE WHEN file_size IS NULL OR file_size < 0 THEN 1 ELSE 0 END), 0) AS unknown "
                f"FROM photos WHERE folder_id IN ({','.join('?' * len(ids))})",
                ids,
            ).fetchone()
            count += row["n"]
            size += row["bytes"]
            unknown += row["unknown"]
        return count, None if unknown else size

    def set_state(self, archive_id: str, state: str, error: str = "") -> None:
        """Set a transfer's ``state`` and ``error`` by id, in any workspace (no commit)."""
        self.conn.execute(
            "UPDATE pending_archives SET state = ?, error = ? WHERE id = ?",
            (state, error, archive_id),
        )

    def attach_collection(self, col_id: int | None, pending_archive_id: str) -> None:
        self.conn.execute(
            "UPDATE pending_archives SET collection_id = COALESCE(?, collection_id) WHERE id = ?",
            (col_id, pending_archive_id),
        )

    def completed_row(self, pending_archive_id: str) -> sqlite3.Row | None:
        return self.conn.execute(
            "SELECT 1 FROM pending_archives WHERE id = ? AND state = 'complete'", (pending_archive_id,),
        ).fetchone()
