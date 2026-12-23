"""Behavior and accessor pins for the photo-visibility domain of ``Database``.

Moves, imports and catalog reads that depend on photo-only grants are covered
end to end in ``test_photo_workspace_visibility.py``. This file pins the
``db.photo_visibility`` accessor itself: a fresh repository per access, which
methods resolve the active workspace (and where they raise without one), and
that the old forwarding wrappers stay gone.
"""

import ast
import inspect
import textwrap

import pytest
from db import Database
from library_setup import unlink_library_folders
from repositories.photo_visibility import (
    PhotoVisibilityRepository,
    photo_visible_in_workspace_sql,
)
from services import photo_ingest, workspace_folders


def _photo(db, name="bird.jpg"):
    fid = workspace_folders.add_folder(db, f"/photos/{name}", name=name)
    return fid, photo_ingest.add_photo(
        db, folder_id=fid, filename=name, extension=".jpg",
        file_size=1000, file_mtime=1.0,
    )


def test_per_photo_visibility_test_matches_the_view(db):
    """The per-row fragment and ``photo_workspace_visibility`` name the same photos.

    One photo per way of being visible: through a linked folder, through a
    photo grant alone, through both, and not at all.
    """
    home = db.catalog_key
    db.commit()
    _, by_folder = _photo(db, "folder.jpg")
    both_folder, by_both = _photo(db, "both.jpg")
    grant_folder, by_grant = _photo(db, "grant.jpg")
    hidden_folder, _hidden = _photo(db, "hidden.jpg")
    db.workspace_folders.remove(home, grant_folder)
    db.photo_visibility.grant(home, [by_both, by_grant])
    db.conn.execute(
        "DELETE FROM workspace_folders WHERE folder_id = ?", (hidden_folder,),
    )
    db.commit()

    def by_fragment(workspace_id):
        return {row[0] for row in db.conn.execute(
            f"SELECT p.id FROM photos p WHERE {photo_visible_in_workspace_sql('p.id')}",
            (workspace_id, workspace_id),
        )}

    def by_view(workspace_id):
        return {row[0] for row in db.conn.execute(
            "SELECT photo_id FROM photo_workspace_visibility WHERE workspace_id = ?",
            (workspace_id,),
        )}

    assert by_view(home) == {by_folder, by_both, by_grant}
    assert by_fragment(home) == by_view(home)


@pytest.mark.parametrize("column", ["id", "p.id; DROP TABLE photos", "p.id = 1 OR p.id", ""])
def test_per_photo_visibility_test_takes_only_a_qualified_column(column):
    with pytest.raises(ValueError, match="qualified photo id column"):
        photo_visible_in_workspace_sql(column)


def test_visible_photo_ids_keeps_order_drops_unknown_and_dedupes(db):
    _, a = _photo(db, "a.jpg")
    _, b = _photo(db, "b.jpg")
    assert db.photo_visibility.visible_photo_ids([b, 999_999_999, a, b]) == [b, a]


def test_individual_grant_and_revocation_after_folder_removal(db):
    _, pid = _photo(db)
    unlink_library_folders(db)
    assert db.photo_visibility.visible_photo_ids([pid]) == []
    db.photo_visibility.grant(db.catalog_key, [pid])
    db.commit()
    assert db.photo_visibility.visible_photo_ids([pid]) == [pid]
    db.photo_visibility.revoke_grants(db.catalog_key, [pid])
    db.commit()
    assert db.photo_visibility.visible_photo_ids([pid]) == []


def test_name_size_matches_reads_visible_photos_in_path_order(db):
    """Staging recovery's archive candidates: name and size, visible in the library."""
    home = db.catalog_key
    other = db.catalog_key + 1
    db.commit()
    _, b_pid = _photo(db, "b/bird.jpg")
    _, a_pid = _photo(db, "a/bird.jpg")
    _, resized = _photo(db, "c/bird.jpg")
    db.conn.execute("UPDATE photos SET filename = 'bird.jpg'")
    db.conn.execute("UPDATE photos SET file_size = 999 WHERE id = ?", (resized,))
    db.commit()

    rows = db.photo_visibility.name_size_matches(home, "bird.jpg", "1000")
    assert [(r["photo_id"], r["filename"], r["file_size"], r["folder_path"]) for r in rows] == [
        (a_pid, "bird.jpg", 1000, "/photos/a/bird.jpg"),
        (b_pid, "bird.jpg", 1000, "/photos/b/bird.jpg"),
    ]
    assert db.photo_visibility.name_size_matches(other, "bird.jpg", 1000) == []


# -- structure ------------------------------------------------------------------

_REMOVED_PHOTO_VISIBILITY_WRAPPERS = (
    "grant_workspace_photos",
    "revoke_workspace_photo_grants_for_folders",
    "grant_verified_twin_photos",
    "grant_verified_twin_photos_tracked",
    "revoke_photo_grants",
    "demote_folders_to_missing",
    "photo_move_affected_workspaces",
    "preserve_photo_visibility_for_move",
    "filter_photo_ids_in_workspace",
)


def test_photo_visibility_is_a_fresh_repository_on_the_connection_per_access(db):
    """``db.photo_visibility`` builds a new repository each time, never a cached one.

    The workspace is passed as ``Database._ws_id`` itself, uncalled, so building
    the repository resolves nothing.
    """
    first, second = db.photo_visibility, db.photo_visibility
    assert isinstance(first, PhotoVisibilityRepository)
    assert first is not second
    assert first.conn is db.conn
    assert first.workspace_id_fn == db._ws_id


def test_photo_visibility_has_no_forwarding_wrappers_on_database():
    """The domain is reached through ``db.photo_visibility``; Database keeps no aliases."""
    for name in _REMOVED_PHOTO_VISIBILITY_WRAPPERS:
        assert not hasattr(Database, name), f"Database.{name} came back; call db.photo_visibility"
    accessor = Database.__dict__["photo_visibility"]
    assert isinstance(accessor, property)
    source = textwrap.dedent(inspect.getsource(accessor.fget))
    attrs = {
        node.attr
        for node in ast.walk(ast.parse(source))
        if isinstance(node, ast.Attribute)
        and isinstance(node.value, ast.Name)
        and node.value.id == "self"
    }
    assert "_photo_visibility_repository" in attrs
    assert "conn" not in attrs
