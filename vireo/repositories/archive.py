"""Catalog access for reviewed archive operations."""

import os

from repositories.photo_visibility import photo_visible_in_workspace_sql
from sql_chunks import chunked


class ArchiveRepository:
    def __init__(self, conn):
        self.conn = conn

    def selection(self, workspace_id, folders):
        if workspace_id is None:
            return {r[0] for r in self.conn.execute("SELECT id FROM photos")}
        return {r[0] for r in self.conn.execute("""
            SELECT photo_id, folder_id FROM photo_workspace_visibility WHERE workspace_id=?
        """, (workspace_id,)) if folders is None or r[1] in folders}

    def rows(self, workspace_id, ids=None):
        """Only an explicit whole-catalog request may span workspaces."""
        where, params = "", []
        if workspace_id is not None:
            where = " AND " + photo_visible_in_workspace_sql("p.id")
            params.extend((workspace_id, workspace_id))
        for group in ([None] if ids is None else chunked(sorted(ids))):
            selected = "" if group is None else f" AND p.id IN ({','.join('?' for _ in group)})"
            # Release the read cursor before inspecting files on slow volumes.
            yield from self.conn.execute(f"""
                SELECT p.id, p.folder_id, p.filename, p.companion_path, f.path,
                       p.timestamp, p.file_mtime, p.exif_data
                FROM photos p JOIN folders f ON f.id=p.folder_id
                WHERE 1=1 {where} {selected} ORDER BY p.id
            """, [*params, *(group or [])]).fetchall()

    def directory(self, path):
        return self.conn.execute("""
            SELECT p.id, p.filename, p.companion_path
            FROM folders f JOIN photos p ON p.folder_id=f.id
            WHERE f.path=?
        """, (path,)).fetchall()

    def affected(self, ids, workspace):
        """Count memberships in one pass, including photo-only grants."""
        ids = set(ids)
        if not ids:
            return []
        counts = {}
        for row in self.conn.execute("""
            SELECT v.photo_id, w.id, w.name FROM photo_workspace_visibility v
            JOIN catalog_settings w ON w.id=v.workspace_id WHERE v.workspace_id != ?
        """, (workspace,)):
            if row["photo_id"] in ids:
                key = (row["name"], row["id"])
                counts[key] = counts.get(key, 0) + 1
        return [{"id": wid, "name": name, "photo_count": n} for (name, wid), n in sorted(counts.items())]

    def memberships(self, photo_id):
        """Probe just this photo when checking each group inside a write transaction."""
        return {r[0] for r in self.conn.execute("""
            SELECT wf.workspace_id FROM photos p JOIN workspace_folders wf ON wf.folder_id=p.folder_id
            WHERE p.id=? UNION SELECT workspace_id FROM workspace_photos WHERE photo_id=?
        """, (photo_id, photo_id))}

    def repoint(self, record, folder_id):
        """Compare the catalog source again inside the caller's write transaction."""
        cursor = self.conn.execute("""
            UPDATE photos SET folder_id=?, filename=?, companion_path=?,
                              last_move_source_folder_path=?
            WHERE id=? AND filename=? AND companion_path IS ?
              AND folder_id=(SELECT id FROM folders WHERE path=?)
        """, (folder_id, os.path.basename(record["target"]), record["new_pair"],
              os.path.dirname(record["source"]), record["id"],
              os.path.basename(record["source"]), record["pair"], os.path.dirname(record["source"])))
        if cursor.rowcount != 1:
            raise ValueError("The catalog path or companion changed. Review the plan again.")
