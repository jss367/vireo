"""Persistence for the ``db_meta`` key/value table.

``db_meta`` holds catalog-wide markers (one-shot migration flags, version
stamps), so the repository takes no catalog key. Callers reach it as
``db.meta`` (a fresh repository per access, see ``Database.meta``).
"""


class MetaRepository:
    def __init__(self, conn):
        self.conn = conn

    def get(self, key):
        """Return the db_meta value for `key`, or None if unset."""
        row = self.conn.execute(
            "SELECT value FROM db_meta WHERE key = ?", (key,)
        ).fetchone()
        return row["value"] if row else None

    def set(self, key, value):
        """Upsert a db_meta row (no commit: the caller's unit owns it)."""
        self.conn.execute(
            "INSERT INTO db_meta (key, value) VALUES (?, ?) "
            "ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            (key, str(value)),
        )

    def prefixed(self, prefix):
        """Read a family of catalog markers without matching other namespaces."""
        return {row["key"]: row["value"] for row in self.conn.execute(
            "SELECT key, value FROM db_meta WHERE key >= ? AND key < ? ORDER BY key",
            (prefix, prefix + chr(0x10ffff)),
        )}

    def count_prefixed(self, prefix):
        return self.conn.execute(
            "SELECT count(*) FROM db_meta WHERE key >= ? AND key < ?", (prefix, prefix + chr(0x10ffff)),
        ).fetchone()[0]

    def unset(self, key):
        self.conn.execute("DELETE FROM db_meta WHERE key = ?", (key,))
