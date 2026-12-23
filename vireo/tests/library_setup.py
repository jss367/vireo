"""Library membership fixtures for tests that exercise access to retained records."""

from services import workspace_folders


def unlink_library_folders(db):
    """Keep catalog rows and files while removing their folder grants."""
    with db.transaction():
        for folder_id in db.workspace_folders.linked_ids(db.catalog_key):
            workspace_folders.remove_workspace_folder(db, db.catalog_key, folder_id)
