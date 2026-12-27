"""The one place production code deletes ``photos`` rows.

Collections hold static membership as ``photo_ids`` lists inside their rules
JSON, so no foreign key drops a member when its photo goes away. ``photos``
has no AUTOINCREMENT either: SQLite gives the next insert the highest id in
the table plus one, so a freed id at the top is handed out again. An id left
behind in a collection would make whichever photo later takes it join that
collection. Every path that removes a ``photos`` row therefore deletes it
through ``photo_row_deletion``, which rewrites every workspace's collections
for the rows it removed before the block exits.
``test_every_photo_row_delete_goes_through_photo_row_deletion`` fails on a
``DELETE FROM photos`` anywhere else.

The caller still owns everything else a delete needs: moving or dropping the
row's non-cascading dependents first, the transaction, and the commit. A
caller that merges a row into a survivor maps it to the survivor so the
collections follow the photo; a plain delete maps it to None.
"""

import contextlib
import logging

from repositories.collections import remap_collection_photo_ids
from repositories.identity_alternatives import IdentityMergeConflict, remap_photo_identities
from repositories.photo_review import remap_flag_attribution_keepers
from repositories.photo_versions import remap_photo_versions
from repositories.species_choices import SpeciesChoiceRepository
from sql_chunks import chunked

log = logging.getLogger(__name__)


def _remap_observations(conn, losing, survivor):
    """Carry the original frame even when a RAW absorbs a differently cropped JPEG."""
    if not conn.execute("SELECT 1 FROM subject_observations WHERE photo_id=?", (losing,)).fetchone():
        return
    conflict = conn.execute("""
        SELECT 1 FROM subject_observations a JOIN subject_observations b
          ON a.frame_id=b.frame_id AND a.box=b.box
        WHERE a.photo_id=? AND b.photo_id=?""", (losing, survivor)).fetchone()
    missing = conn.execute("""
        SELECT 1 FROM subject_observations o JOIN subject_identifications i ON i.observation_id=o.id
        WHERE o.photo_id=? AND i.keyword_id IS NOT NULL AND NOT EXISTS (
            SELECT 1 FROM photo_keywords pk WHERE pk.photo_id=? AND pk.keyword_id=i.keyword_id)
        """, (losing, survivor)).fetchone()
    if conflict or missing:
        raise IdentityMergeConflict(
            f"Photos {losing} and {survivor} have overlapping subject decisions or conflicting species. "
            "Keep both photos until the identifications have been reconciled."
        )
    conn.execute("UPDATE subject_observations SET photo_id=? WHERE photo_id=?", (survivor, losing))
    conn.execute("""UPDATE edit_history_items SET photo_id=? WHERE photo_id=? AND edit_id IN (
        SELECT id FROM edit_history WHERE action_type IN
        ('subject_identification','subject_identification_superseded'))""", (survivor, losing))


def _remap_reviewed_gps(conn, mapping):
    """Carry reviewed coordinates; distinct decisions require reconciliation.

    There is no review timestamp that can select a winner. Keep both photos
    on a conflict instead of implicitly discarding a correction or its evidence.
    The caller owns the transaction, including rollback of earlier carries.
    """
    for losing, survivor in mapping.items():
        if survivor is None or losing == survivor:
            continue
        source = conn.execute(
            "SELECT latitude, longitude, evidence FROM reviewed_gps WHERE photo_id = ?",
            (losing,),
        ).fetchone()
        if source is None:
            continue
        target = conn.execute(
            "SELECT latitude, longitude, evidence FROM reviewed_gps WHERE photo_id = ?",
            (survivor,),
        ).fetchone()
        if target is not None and tuple(source) != tuple(target):
            raise IdentityMergeConflict(
                f"Photos {losing} and {survivor} have conflicting reviewed GPS decisions. "
                "Reconcile their corrections and evidence before merging these photo rows."
            )
        if target is None:
            conn.execute("UPDATE reviewed_gps SET photo_id = ? WHERE photo_id = ?", (survivor, losing))


class PhotoRowDeletion:
    """Deletes ``photos`` rows and remembers where their collection entries go."""

    def __init__(self, conn):
        self.conn = conn
        self._collection_remap = {}

    def delete(self, mapping):
        """Delete each photo row ``mapping`` names, in the caller's transaction.

        ``mapping`` maps a photo id to the id that absorbed it, or to None
        when the photo is simply gone. The collections are rewritten once,
        when the ``photo_row_deletion`` block exits: the rewrite parses every
        collection's rules, so doing it per row would make a loop of N merges
        cost N passes over every collection.
        """
        _remap_reviewed_gps(self.conn, mapping)
        remap_photo_identities(self.conn, mapping)
        for losing, survivor in mapping.items():
            if survivor is not None and survivor != losing:
                self.conn.execute("""
                    INSERT OR IGNORE INTO library_snapshot_members(view_id, photo_id)
                    SELECT view_id, ? FROM library_snapshot_members WHERE photo_id=?
                """, (survivor, losing))
                _remap_observations(self.conn, losing, survivor)
                self.conn.execute("UPDATE OR IGNORE publications SET photo_id=? WHERE photo_id=?", (survivor, losing))
                self.conn.execute("UPDATE photo_exports SET photo_id=? WHERE photo_id=?", (survivor, losing))
                self.conn.execute('UPDATE assignment_reviews SET photo_id=? WHERE photo_id=?', (survivor, losing))
                self.conn.execute("UPDATE edit_history_items SET photo_id=? WHERE photo_id=? AND edit_id IN "
                                  "(SELECT id FROM edit_history WHERE action_type='assignment_review')", (survivor, losing))
        remap_photo_versions(self.conn, mapping)
        remap_flag_attribution_keepers(self.conn, mapping)
        SpeciesChoiceRepository(self.conn).remap_photos(mapping)
        ids = list(dict.fromkeys(mapping))
        for chunk in chunked(ids):
            marks = ",".join("?" for _ in chunk)
            self.conn.execute(f"DELETE FROM photos WHERE id IN ({marks})", chunk)
        self._collection_remap.update(mapping)

    @contextlib.contextmanager
    def atomic_merge(self, losing_id):
        """Forget one pair's deferred collection mapping if its merge fails.

        The SQL half of a failed pair is the caller's to undo: it runs the
        block inside a savepoint (``with db.transaction():``).
        """
        was_mapped = losing_id in self._collection_remap
        previous = self._collection_remap.get(losing_id)
        completed = False
        try:
            yield
            completed = True
        finally:
            if not completed:
                if was_mapped:
                    self._collection_remap[losing_id] = previous
                else:
                    self._collection_remap.pop(losing_id, None)

    def _rewrite_collections(self):
        remap, self._collection_remap = self._collection_remap, {}
        return remap_collection_photo_ids(self.conn, remap)


@contextlib.contextmanager
def photo_row_deletion(conn):
    """Yield a ``PhotoRowDeletion``; rewrite collections when the block exits.

    The rewrite joins the caller's transaction and never commits. It also
    runs when the block raises: a caller that rolls back undoes it with the
    deletes, and one that commits the rows it did delete must not leave them
    in collections. A failure of that rewrite is logged rather than raised,
    so it cannot hide the error that ended the block.
    """
    deletion = PhotoRowDeletion(conn)
    try:
        yield deletion
    except BaseException:
        try:
            deletion._rewrite_collections()
        except Exception:
            log.exception(
                "Could not remove deleted photos from collections after an error"
            )
        raise
    deletion._rewrite_collections()
