"""Behavior pins for the pending-NAS-transfer domain of ``Database``.

The behavior tests go through the ``db.pending_archives`` accessor; the
structural tests at the end pin the accessor's shape and keep the old
forwarding wrappers gone.
"""

import ast
import contextlib
import inspect
import sqlite3
import textwrap

import pytest
from db import Database
from repositories.pending_archives import PendingArchiveRepository, pending_transfer_errors


def _archive(db, archive_id, *, workspace_id=None, state="pending",
             collection_id=None, created_at="2026-01-01 00:00:00"):
    db.conn.execute(
        "INSERT INTO pending_archives (id, workspace_id, collection_id, destination, "
        "staging_destination, target_json, state, created_at) "
        "VALUES (?, ?, ?, ?, ?, '{}', ?, ?)",
        (archive_id, workspace_id or db.catalog_key, collection_id,
         f"/nas/{archive_id}", f"/staging/{archive_id}", state, created_at),
    )
    db.conn.commit()


def _committed(db, archive_id):
    with contextlib.closing(sqlite3.connect(db._db_path)) as conn:
        return conn.execute(
            "SELECT state, error FROM pending_archives WHERE id = ?", (archive_id,),
        ).fetchone()


def test_transfer_guard_errors_use_library_terms(db):
    missing = PendingArchiveRepository(db.conn, lambda: db.catalog_key + 1)
    with pytest.raises(sqlite3.IntegrityError, match="library for this NAS transfer is unavailable"):
        missing.register("missing", "/nas", "/staging", {})

    _archive(db, "waiting")
    with pytest.raises(sqlite3.IntegrityError, match="Send pending photos to the NAS before upgrading the library"):
        with pending_transfer_errors():
            db.conn.execute("DELETE FROM catalog_settings WHERE id=?", (db.catalog_key,))
    assert db.pending_archives.get("waiting") is not None


def test_open_with_review_collection(db):
    db.commit()
    review = db.collections.add("Review", "[]")
    db.commit()
    _archive(db, "late", created_at="2026-02-01 00:00:00", collection_id=review)
    _archive(db, "early", created_at="2026-01-01 00:00:00", state="sending")
    _archive(db, "done", state="complete")
    rows = db.pending_archives.open_with_review_collection()
    # Not complete, the library only, oldest first.
    assert [r["id"] for r in rows] == ["early", "late"]
    by_id = {r["id"]: r for r in rows}
    assert by_id["late"]["review_collection_id"] == review
    assert by_id["late"]["collection_name"] == "Review"
    assert by_id["early"]["review_collection_id"] is None
    # Every table column rides along.
    assert by_id["early"]["staging_destination"] == "/staging/early"
    assert by_id["early"]["state"] == "sending"



def test_set_state_writes_by_id(db):
    db.commit()
    _archive(db, "a")
    db.pending_archives.set_state("a", "pending", "disk full")
    db.commit()
    assert not db.in_transaction
    assert tuple(_committed(db, "a")) == ("pending", "disk full")
    db.pending_archives.set_state("a", "complete")
    db.commit()
    assert tuple(_committed(db, "a")) == ("complete", "")
    # Needs no active workspace: the send job addresses the transfer by id.
    db.pending_archives.set_state("a", "sending")
    db.commit()
    assert tuple(_committed(db, "a")) == ("sending", "")


def test_register_writes_once_per_id(db):
    ws = db.catalog_key
    db.pending_archives.register("a1", "/nas/a1", "/staging/a1", {"host": "nas", "port": 22})
    db.commit()
    assert not db.in_transaction
    assert _committed(db, "a1")[0] == "pending"
    # A second register for the same id keeps the first row.
    db.pending_archives.register("a1", "/nas/other", "/staging/other", {})
    db.commit()
    row = db.pending_archives.get("a1")
    assert (row["workspace_id"], row["destination"], row["staging_destination"]) == (
        ws, "/nas/a1", "/staging/a1",
    )
    assert row["target_json"] == '{"host": "nas", "port": 22}'
    assert db.pending_archives.get("missing") is None


def test_module_helpers_read_and_write_through_the_accessor(db):
    from pending_archives import get_pending_archive, register_pending_archive

    register_pending_archive(db, "m1", "/nas/m1", "/staging/m1", ["x"])
    archive = get_pending_archive(db, "m1")
    assert isinstance(archive, dict)
    assert (archive["id"], archive["target_json"]) == ("m1", '["x"]')
    assert get_pending_archive(db, "nope") is None


# -- structure ------------------------------------------------------------------


def test_pending_archives_is_a_fresh_repository_on_the_connection_per_access(db):
    """``db.pending_archives`` builds a new repository each time, never a cached one.

    The workspace is passed as ``Database._ws_id`` itself, uncalled, so building
    the repository resolves nothing and every scoped method resolves the
    active workspace when it runs.
    """
    first, second = db.pending_archives, db.pending_archives
    assert isinstance(first, PendingArchiveRepository)
    assert first is not second
    assert first.conn is db.conn
    assert first.workspace_id_fn == db._ws_id


def test_pending_archives_has_no_forwarding_wrappers_on_database():
    """The domain is reached through ``db.pending_archives``; Database keeps no aliases."""
    for name in ("get_open_pending_archives", "delete_pending_archive", "set_pending_archive_state"):
        assert not hasattr(Database, name), f"Database.{name} came back; call db.pending_archives"
    accessor = Database.__dict__["pending_archives"]
    assert isinstance(accessor, property)
    source = textwrap.dedent(inspect.getsource(accessor.fget))
    attrs = {
        node.attr
        for node in ast.walk(ast.parse(source))
        if isinstance(node, ast.Attribute)
        and isinstance(node.value, ast.Name)
        and node.value.id == "self"
    }
    assert "_pending_archive_repository" in attrs
    assert "conn" not in attrs
