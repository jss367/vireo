"""Persistence for keyword provenance: the association writers and their flows.

This module is the single home of every ``photo_keywords`` writer that
creates or converges an association, plus the flows that call those writers
in the middle of their own transaction:

- ``tag``: the one association writer (behind
  ``services.keyword_tagging.tag_photo``), whose upsert folds the incoming
  stamp against the existing row;
- ``merge_keyword_into``: a keyword merge, which repoints associations onto
  the survivor and folds provenance where a photo carried both keywords;
- ``link_keyword_to_place``: attaching a Google place to a keyword, which
  may repoint its associations onto the canonical place row;
- the flows that call a writer mid-flight: ``upsert_one_keyword``,
  ``upsert_location_parent_chain`` and ``merge_duplicate_location_roots``
  (merge through ``merge_keyword_into``) and ``accept_prediction`` (tags
  through ``tag``, then queues the sidecar change);
- ``carry_companion_keywords``: RAW/JPEG companion pairing, which copies the
  JPEG row's associations onto its RAW before the JPEG row is deleted;
  ``scanner`` reaches it through the ``db.keyword_provenance`` accessor.

``test_keyword_provenance_contract`` keys the convergence points to this
module by their method names here (``tag``, ``merge_keyword_into``,
``link_keyword_to_place``, ``carry_companion_keywords``) and reads the
``source`` of every call of ``tag``. ``tag`` takes ``source`` keyword-only
and without a default: the fail-safe default (``KEYWORD_SOURCE_MANUAL``)
lives on ``services.keyword_tagging.tag_photo``.

The repository takes its connection and, optionally, the catalog key resolver
(``Database._ws_id``); the catalog-wide writers never resolve it. The flows
compose the repositories of the other domains they touch on the same
connection: keyword rows (``KeywordRepository``), taxon identity
(``KeywordMergeRepository``, and ``TaxonCatalog`` for ``SpeciesResolver``),
the species photos carry (``PhotoSpeciesRepository``), predictions,
species curation, the keyword tree, location rows and the XMP sync queue
(``SyncRepository``). The provenance lattice comes from
``repositories.keyword_source``, the one definition ``db`` re-exports.

No writer here commits: the route, job or service that calls it owns the
transaction (``with db.transaction():``).
"""

import json
import logging
import sqlite3

from compare import compare_prediction_to_keywords
from keyword_normalization import keyword_match_key, normalize_keyword_display
from repositories import chunks
from repositories.edit_history import edit_prediction_ids
from repositories.effective_config import active_effective_config
from repositories.identity_alternatives import retarget_candidate_names
from repositories.keyword_identity_sql import (
    embedded_keyword_associations_for_merge,
    free_sibling_name,
    keywords_claim_different_taxa,
)
from repositories.keyword_merges import KeywordMergeRepository
from repositories.keyword_source import (
    KEYWORD_SOURCE_CONFLICT_SQL,
    keyword_source_max,
    keyword_source_max_sql,
)
from repositories.keyword_taxa import KeywordTaxonRepository
from repositories.keyword_tree import KeywordTreeRepository
from repositories.keywords import KeywordRepository, TaxonCatalog
from repositories.locations import LocationRepository
from repositories.photo_species import PhotoSpeciesRepository
from repositories.prediction_review import prediction_review_join, prediction_review_status
from repositories.prediction_rules import DECIDED_PREDICTION_STATUSES
from repositories.predictions import PredictionRepository
from repositories.retained_regions import retained_region_sql
from repositories.species_curation import SpeciesCurationRepository
from repositories.subject_observations import protect_confirmations
from repositories.sync import SyncRepository
from settings_source import config_value

log = logging.getLogger(__name__)



# -- merge_keyword_into steps -------------------------------------------------
#
# The steps ``KeywordProvenanceRepository.merge_keyword_into`` runs, in order.
# Each step takes the connection, and any façade method it calls, as
# arguments. (Private repository methods called through ``self`` would work
# too: ``test_moved_writers_reach_each_other_only_through_the_facade`` only
# forbids ``self.<name>`` calls to methods ``Database`` delegates to.)
# None of them commits: the merge's caller does. The ``photo_keywords``
# provenance fold and association move stay inline in ``merge_keyword_into``,
# the convergence point ``test_keyword_provenance_contract`` keys by name.

# ``edit_history`` action types whose entries can name a keyword id: the
# parent ``new_value`` rewrite and the JSON ``old_value`` payload pass both
# scope to these.
_MERGE_KEYWORD_ID_ACTIONS = (
    'keyword_add', 'keyword_remove', 'prediction_accept',
    'species_replace',
)


def _read_merge_rows(conn, src_id, dst_id):
    """Return the ``(src, dst)`` keyword rows the merge reads; either may be None."""
    src = conn.execute(
        "SELECT name, type, type_chosen, is_species, latitude, longitude, accuracy_m, taxon_id, "
        "source_taxon_id, place_id FROM keywords WHERE id = ?",
        (src_id,),
    ).fetchone()
    dst = conn.execute(
        "SELECT name, type, is_species, place_id FROM keywords WHERE id = ?",
        (dst_id,),
    ).fetchone()
    return src, dst


def _transfer_place_id(conn, src, dst, src_id, dst_id):
    """Move the source's Google ``place_id`` onto a destination that lacks one.

    Runs before the source row is deleted. Without this, merging a coordless
    sibling on top of a place-bearing sibling (or the reverse) silently drops
    the Google place link — repeat startup repair of duplicate location roots
    would otherwise strip the place ID from a repaired child (e.g. ``United
    States -> California`` present as both a coordless branch and a
    place-bearing branch).

    When the transfer happens, the destination's coordinates are forced to
    match the source's — the metadata fold (``_fold_keyword_metadata``) only
    fills coordless rows via ``COALESCE(latitude, ?)``, so a destination that
    carried unrelated stale coords would otherwise represent the incoming
    Google place at the wrong point (saved-suggestion ranking and map markers
    then use the stale location instead of the place's actual coordinates).
    """
    if (
        src is not None
        and dst is not None
        and src["place_id"] is not None
        and dst["place_id"] is None
    ):
        # The partial ``UNIQUE(place_id) WHERE place_id IS NOT NULL`` index
        # requires clearing the source first before moving the value.
        conn.execute(
            "UPDATE keywords SET place_id = NULL WHERE id = ?",
            (src_id,),
        )
        conn.execute(
            "UPDATE keywords SET place_id = ?, latitude = ?, longitude = ?, accuracy_m = ? "
            "WHERE id = ?",
            (src["place_id"], src["latitude"], src["longitude"], src["accuracy_m"], dst_id),
        )


def _fold_keyword_metadata(conn, src, dst, dst_id):
    """Fold the source's non-link metadata into the destination.

    ``is_species``, coordinates, ``taxon_id`` and ``source_taxon_id`` fill in
    where the destination lacks its own, so deleting the source can't silently
    drop species/location info that only the duplicate carried. The one
    exception is a species-bearing source retyped into a non-taxonomy
    destination, which clears every species claim instead (see below).
    No-op when the source row is missing.
    """
    if src is None:
        return
    # A species-bearing row being RETYPED into a non-taxonomy
    # destination must not leak its species flag or taxon link
    # onto the survivor: species queries `is_species = 1 OR
    # type = 'taxonomy'` would otherwise keep matching every
    # photo already tagged with that individual/general row
    # (see update_keyword's retype-into-peer path, and the
    # migration's general→specific-type fold). "Species-
    # bearing" is `type='taxonomy'` OR `is_species=1` — legacy
    # rows can still be `type='general', is_species=1` on
    # upgraded DBs, and retyping them into an individual/general
    # peer would otherwise take the else branch below and stamp
    # is_species=1 onto the non-taxonomy destination. Gated on
    # `src.type != dst.type` so same-type case-variant collapses
    # (e.g. two `general, is_species=1` rows merging under one
    # normalized spelling) still keep their metadata-fold
    # behavior.
    leaks_species_into_nontaxonomy = (
        dst is not None
        and dst["type"] != "taxonomy"
        and src["type"] != dst["type"]
        and (src["type"] == "taxonomy" or src["is_species"] == 1)
    )
    if leaks_species_into_nontaxonomy:
        # Retype-into-peer path (see update_keyword): the survivor
        # is deliberately non-taxonomy, so the row must not stay
        # matched by species queries. Suppressing the source's
        # is_species/taxon_id is not enough — the destination may
        # carry a legacy is_species=1 (dirty pre-invariant data on
        # 'individual'/'general' rows) or a stale taxon_id, and
        # keeping either lets `is_species = 1 OR type = 'taxonomy'`
        # keep matching every photo that already used the dst row.
        # Clear all species claims (taxon_id AND source_taxon_id)
        # alongside the metadata fold; a lingering iNat
        # source_taxon_id would keep the survivor resolving to a
        # species identity the retype was meant to drop.
        conn.execute(
            """UPDATE keywords
               SET is_species        = 0,
                   accuracy_m        = CASE WHEN latitude IS NULL AND longitude IS NULL
                                            THEN ? ELSE accuracy_m END,
                   latitude          = COALESCE(latitude, ?),
                   longitude         = COALESCE(longitude, ?),
                   taxon_id          = NULL,
                   source_taxon_id   = NULL,
                   type_chosen       = MAX(type_chosen, ?)
               WHERE id = ?""",
            (src["accuracy_m"], src["latitude"], src["longitude"], src["type_chosen"], dst_id),
        )
    else:
        # Fold ``source_taxon_id`` alongside ``taxon_id``: a
        # source row can carry an iNat id without a resolved local
        # taxon (see ``add_source_species``), and
        # ``keywords_claim_different_taxa`` treats a bare
        # ``source_taxon_id`` as identity. Without this COALESCE
        # the recursive child collapse would drop the only
        # external taxon claim and leave the survivor an unlinked
        # species row.
        conn.execute(
            """UPDATE keywords
               SET is_species        = CASE WHEN ? = 1 THEN 1 ELSE is_species END,
                   accuracy_m        = CASE WHEN latitude IS NULL AND longitude IS NULL
                                            THEN ? ELSE accuracy_m END,
                   latitude          = COALESCE(latitude, ?),
                   longitude         = COALESCE(longitude, ?),
                   taxon_id          = COALESCE(taxon_id, ?),
                   source_taxon_id   = COALESCE(source_taxon_id, ?),
                   type_chosen       = MAX(type_chosen, ?)
               WHERE id = ?""",
            (src["is_species"], src["accuracy_m"], src["latitude"], src["longitude"],
             src["taxon_id"], src["source_taxon_id"], src["type_chosen"], dst_id),
        )


def _retarget_source_spelling(
    conn, src, dst, src_id, dst_id, *, pending_source_only, chunks,
    rename_photo_preferences_species,
):
    """Repoint rows keyed on the source's *name* onto the destination's name.

    Covers pending sidecar edits (``_retarget_pending_changes``) and species
    curation (``_retarget_species_curation``). Applies only when both rows
    exist and their names differ.
    """
    if src is not None and dst is not None:
        src_name = src["name"]
        dst_name = dst["name"]
        if src_name and dst_name and src_name != dst_name:
            if src['is_species'] or src['type'] == 'taxonomy':
                retarget_candidate_names(conn, src_name, dst_name)
            _retarget_pending_changes(
                conn, src_name, dst_name, src_id, dst_id,
                pending_source_only=pending_source_only, chunks=chunks,
            )
            _retarget_species_curation(
                conn, src, dst, src_name, dst_name, src_id, dst_id,
                rename_photo_preferences_species=rename_photo_preferences_species,
            )


def _retarget_pending_changes(
    conn, src_name, dst_name, src_id, dst_id, *, pending_source_only, chunks,
):
    """Rewrite unsynced keyword_add/keyword_remove rows onto the survivor name.

    Without this, the merge deletes the source row but leaves the pending
    change referring to the old spelling, so the next ``sync_to_xmp`` writes
    a keyword the DB no longer has.

    A pending row that would collide with an existing (photo_id, change_type,
    dst_name) row is dropped rather than duplicated — matches the dedupe
    contract queue_change enforces. The rewrite is scoped to photos actually
    tagged with either row: a value-only rewrite would otherwise affect every
    workspace whose pending_changes carry the same name string for a keyword
    row that was not merged. Captured before the photo_keywords UPDATE so the
    query still sees the src tags.

    Explicit merges set ``pending_source_only`` so only photos currently
    carrying the source have their pending edits rewritten. A photo that
    already removed the source must still remove that old spelling from its
    sidecar, even when it also carries the destination keyword.
    """
    affected_pcx = [
        r["photo_id"] for r in conn.execute(
            "SELECT DISTINCT photo_id FROM photo_keywords WHERE keyword_id IN (?, ?)",
            (src_id, src_id if pending_source_only else dst_id),
        ).fetchall()
    ]
    for chunk in chunks(affected_pcx):
        placeholders = ",".join("?" for _ in chunk)
        conn.execute(
            f"""DELETE FROM pending_changes
                WHERE change_type IN ('keyword_add', 'keyword_remove')
                  AND value = ?
                  AND photo_id IN ({placeholders})
                  AND EXISTS (
                      SELECT 1 FROM pending_changes pc2
                      WHERE pc2.photo_id = pending_changes.photo_id
                        AND pc2.change_type = pending_changes.change_type
                        AND pc2.value = ?
                        AND COALESCE(pc2.workspace_id, -1)
                            = COALESCE(pending_changes.workspace_id, -1)
                  )""",
            [src_name, *chunk, dst_name],
        )
        conn.execute(
            f"""UPDATE pending_changes
                SET value = ?
                WHERE change_type IN ('keyword_add', 'keyword_remove')
                  AND value = ?
                  AND photo_id IN ({placeholders})""",
            [dst_name, src_name, *chunk],
        )


def _retarget_species_curation(
    conn, src, dst, src_name, dst_name, src_id, dst_id, *,
    rename_photo_preferences_species,
):
    """Rename species curation rows keyed to the source name onto the survivor.

    Applies when either row is a species/taxonomy keyword. The eligible
    curation queries compare those strings exact against the surviving
    keywords.name, so highlights/representatives keyed to the source spelling
    would silently disappear after a merge even though the tag itself was
    retained. Mirrors the scoped rename _normalize_keyword_row_name runs on
    the survivor; scoped to (photo, workspace) pairs that carried either row
    so an unrelated workspace's same-species curation is not retargeted onto
    a name it doesn't have tagged.
    """
    is_species_merge = (
        src["is_species"] == 1 or src["type"] == "taxonomy"
        or dst["is_species"] == 1 or dst["type"] == "taxonomy"
    )
    if is_species_merge:
        tag_rows = conn.execute(
            """SELECT DISTINCT pk.photo_id, wf.workspace_id
               FROM photo_keywords pk
               JOIN photos p ON p.id = pk.photo_id
               JOIN photo_workspace_visibility wf ON wf.photo_id = p.id
               WHERE pk.keyword_id IN (?, ?)""",
            (src_id, dst_id),
        ).fetchall()
        photo_workspace_pairs = [
            (r["photo_id"], r["workspace_id"]) for r in tag_rows
        ]
        if photo_workspace_pairs:
            rename_photo_preferences_species(
                src_name, dst_name,
                photo_workspace_pairs=photo_workspace_pairs,
            )


def _retarget_edit_history(conn, src_id, dst_id, *, chunks, edit_prediction_ids, source_max):
    """Retarget edit_history entries that name ``src_id`` onto ``dst_id``.

    Undo/redo then lands on the survivor instead of a deleted row. Without
    this, undo of a recent keyword_add / keyword_remove / prediction_accept /
    species_replace looks up src_id, gets no keyword row (it's about to be
    deleted), and marks the entry undone without reversing the effect: the
    tag stays on the photo and the pending sidecar change (already rewritten
    to the survivor spelling by ``_retarget_pending_changes``) is left in
    place. Applies globally across workspaces — workspace_id scopes WHO ran
    the edit, not which keyword row it references.

    First drops (or, for prediction accepts, retires to status-only) the items
    on photos that already carried the survivor, which cannot be retargeted
    honestly (``_drop_unretargetable_history_items``); then rewrites the bare
    ids (``_retarget_bare_history_ids``) and the JSON payloads
    (``_retarget_history_json_payloads``). The survivor's pre-existing photos
    are read here, before the photo_keywords move adds the source's photos
    to them.
    """
    src_str = str(src_id)
    dst_str = str(dst_id)
    preexisting_dst_photos = [
        r["photo_id"] for r in conn.execute(
            "SELECT photo_id FROM photo_keywords WHERE keyword_id = ?",
            (dst_id,),
        ).fetchall()
    ]
    _drop_unretargetable_history_items(
        conn, src_str, dst_str, preexisting_dst_photos,
        chunks=chunks, edit_prediction_ids=edit_prediction_ids,
    )
    _retarget_bare_history_ids(conn, src_str, dst_str)
    _retarget_history_json_payloads(conn, src_id, dst_id, preexisting_dst_photos)
    _retarget_identity_history(conn, src_id, dst_id, set(preexisting_dst_photos), source_max)
    from repositories.species_provenance import retarget_keyword_history
    retarget_keyword_history(conn, src_id, dst_id, source_max)


def _rewrite_identity_links(data, src_id, dst_id, source_max):
    """Retarget a snapshot's links, folding converged provenance as tags do."""
    links = {}
    for link in data['links']:
        kid = dst_id if link['keyword_id'] == src_id else link['keyword_id']
        source = link['source']
        if kid in links:
            source = source_max(links[kid]['source'], source)
        links[kid] = {**link, 'keyword_id': kid, 'source': source}
    data['links'] = list(links.values())


def _retarget_identity_history(conn, src_id, dst_id, preexisting, source_max):
    """Preserve uncertainty replay while retiring mutations of existing dst tags."""
    rows = conn.execute(
        "SELECT i.id, i.photo_id, i.old_value, i.new_value FROM edit_history_items i "
        "JOIN edit_history e ON e.id=i.edit_id WHERE e.action_type='identity_alternatives'",
    ).fetchall()
    for row in rows:
        try:
            before, after = json.loads(row['old_value']), json.loads(row['new_value'])
        except (TypeError, ValueError):
            continue
        if not all(isinstance(data, dict) and isinstance(data.get('links'), list) for data in (before, after)):
            continue
        links = [link for data in (before, after) for link in data['links']]
        if not all(isinstance(link, dict) and 'keyword_id' in link and 'source' in link for link in links):
            continue
        if not any(link['keyword_id'] == src_id for link in links):
            continue
        owns_survivor = any(link['keyword_id'] == dst_id for link in links)
        protect_survivor = row['photo_id'] in preexisting and not owns_survivor
        if protect_survivor:
            # Retirement preserves the association's actual post-merge stamp.
            # A removed historical source must not upgrade an independent tag;
            # a source still attached now participates in the real merge fold.
            destination = conn.execute(
                'SELECT source FROM photo_keywords WHERE photo_id=? AND keyword_id=?',
                (row['photo_id'], dst_id),
            ).fetchone()
            source = conn.execute(
                'SELECT source FROM photo_keywords WHERE photo_id=? AND keyword_id=?',
                (row['photo_id'], src_id),
            ).fetchone()
            protected_source = source_max(destination[0], source[0] if source else None)
        for data in (before, after):
            _rewrite_identity_links(data, src_id, dst_id, source_max)
            if protect_survivor:
                data['links'] = [link for link in data['links'] if link['keyword_id'] != dst_id]
                data['links'].append({'keyword_id': dst_id, 'source': protected_source})
        conn.execute(
            'UPDATE edit_history_items SET old_value=?, new_value=? WHERE id=?',
            (json.dumps(before, sort_keys=True), json.dumps(after, sort_keys=True), row['id']),
        )


def _retire_tag_mutations(conn, rows, edit_prediction_ids):
    """Delete each history item, or retire a prediction accept to status-only.

    A prediction accept has two effects: the tag and review status. When a
    merge makes its tag redundant, retain the status effect and metadata so
    undo/redo still restores every prediction.
    """
    for row in rows:
        if row["action_type"] != "prediction_accept":
            conn.execute("DELETE FROM edit_history_items WHERE id = ?", (row["id"],))
            continue
        try:
            meta = json.loads(row["old_value"] or "{}")
        except (TypeError, ValueError):
            meta = {}
        if not isinstance(meta, dict):
            meta = {}
        meta["prediction_ids"] = edit_prediction_ids(meta, row["old_value"])
        meta["no_tag"] = True
        conn.execute(
            "UPDATE edit_history_items SET old_value = ? WHERE id = ?",
            (json.dumps(meta), row["id"]),
        )


def _drop_unretargetable_history_items(
    conn, src_str, dst_str, preexisting_dst_photos, *, chunks, edit_prediction_ids,
):
    """Drop history items a src→dst retarget would make lie about the survivor.

    Pre-existing survivor tags: for an edit recorded against src_id, an item
    whose photo already carried dst_id at merge time can't be retargeted
    honestly — the UPDATE OR IGNORE on photo_keywords leaves the survivor row
    untouched and drops the src row, so an undo/redo of the retargeted entry
    would touch the user's pre-existing survivor tag that was never part of
    that edit. Drop those items before retargeting so undo/redo iterates 0 (or
    the still-legitimate) items only. Covers these action types:

      * `keyword_add`: undo calls untag_photo(pid, entry.new_value) per item;
        the retargeted entry.new_value = dst_id would remove the survivor.
      * `prediction_accept`: undo uses item.new_value for the tag. Retire
        only that tag mutation by converting the item to ``no_tag``; its
        prediction-status history remains undoable.
      * `keyword_remove`: undo tags on the survivor (INSERT OR IGNORE — no-op
        if dst pre-existed), BUT redo calls untag_photo(pid, entry.new_value);
        the retargeted entry.new_value = dst_id would strip the survivor on
        redo.
      * `species_replace`: undo calls untag_photo(pid, item.new_value) before
        restoring the old species (see `_apply_undo`); the retargeted
        item.new_value = dst_id would remove the survivor tag the edit never
        actually created. Redo similarly untags item.new_value again.
        Symmetric case on the OLD side: for a prior replace where src was the
        OLD species being swapped out, redo iterates old_kids (bare-string or
        JSON `keyword_ids`) and untags each — a src→dst retarget of those
        references would strip the pre-existing survivor. Drop those items
        too (bare-string in ``_drop_replaced_old_species_items``, JSON in
        ``_retarget_history_json_payloads``).

    Each chunk of pre-existing survivor photos runs the four passes in order.
    """
    for chunk in chunks(preexisting_dst_photos):
        ph = ",".join("?" for _ in chunk)
        _retire_src_adds_on_preexisting_survivor(
            conn, ph, chunk, src_str, dst_str, edit_prediction_ids,
        )
        _retire_later_redundant_adds(
            conn, ph, chunk, src_str, dst_str, edit_prediction_ids,
        )
        _drop_removes_of_preexisting_survivor(conn, ph, chunk, src_str, dst_str)
        _drop_replaced_old_species_items(conn, ph, chunk, src_str)


def _retire_src_adds_on_preexisting_survivor(
    conn, ph, chunk, src_str, dst_str, edit_prediction_ids,
):
    """Retire src-tagging items on photos that already carried the survivor.

    keyword_add + prediction_accept + species_replace: item.new_value =
    str(kid). Deleting a species_replace item here loses the
    retag-old-species side of that per-photo swap on undo/redo, but leaving
    it retargeted would silently untag the user's pre-existing survivor.
    Prediction accepts instead keep a status-only record.

    Identity is per item: for a mixed-alias prediction_accept batch (see
    api_accept_predictions), the parent edit's ``new_value`` records only the
    first alias, while each item's ``new_value`` records its own resolved
    keyword id. Requiring the parent to also equal ``src`` would miss items
    in that batch whose alias is the one being merged, and the survivor
    retarget would then silently untag a pre-existing ``dst`` tag on undo.
    For ``keyword_add`` and ``species_replace`` the parent and item always
    agree, so dropping the parent match only widens coverage where it was
    under-matching before.

    Status-only accepts must retain their prediction undo record, and do not
    count as earlier/later tag additions in these checks.
    """
    _retire_tag_mutations(conn, conn.execute(
        f"""SELECT id, old_value,
                   (SELECT action_type FROM edit_history
                    WHERE id = edit_history_items.edit_id) AS action_type
            FROM edit_history_items
            WHERE new_value = ?
              AND photo_id IN ({ph})
              AND edit_id IN (
                  SELECT id FROM edit_history
                  WHERE action_type IN (
                      'keyword_add', 'species_replace'
                  ) OR (
                      action_type = 'prediction_accept'
                      AND COALESCE(edit_history_items.old_value, '') NOT LIKE '%"no_tag"%'
                  )
              )
              AND NOT EXISTS (
                  SELECT 1
                  FROM edit_history_items ehi2
                  JOIN edit_history eh2
                    ON eh2.id = ehi2.edit_id
                  WHERE ehi2.photo_id = edit_history_items.photo_id
                    AND ehi2.new_value IN (?, ?)
                    AND eh2.action_type IN (
                        'keyword_add',
                        'prediction_accept',
                        'species_replace'
                    )
                    AND (eh2.action_type != 'prediction_accept'
                         OR COALESCE(ehi2.old_value, '') NOT LIKE '%"no_tag"%')
                    AND ehi2.id > edit_history_items.id
              )""",
        [src_str, *chunk, src_str, dst_str],
    ).fetchall(), edit_prediction_ids)


def _retire_later_redundant_adds(
    conn, ph, chunk, src_str, dst_str, edit_prediction_ids,
):
    """Retire a later add made redundant by an earlier source add.

    When the source add happened first and a later add created the current
    survivor association, the later add becomes the redundant operation after
    src and dst converge. The guarded cleanup in
    ``_retire_src_adds_on_preexisting_survivor`` deliberately preserves the
    earlier source item; retire the later tag mutation instead so
    latest-first undo leaves the merged tag in place until the original
    source add is itself undone. Restrict this to add-like actions whose
    whole per-photo effect is the tag association; species_replace has an
    old-species restoration side that cannot be discarded.

    The earlier-source lookup matches on the item's own ``new_value`` alone,
    not the parent edit's, so a mixed-alias prediction_accept batch (whose
    parent records only the first alias) still counts as the earlier source
    add for a later redundant item.
    """
    _retire_tag_mutations(conn, conn.execute(
        f"""SELECT id, old_value,
                   (SELECT action_type FROM edit_history
                    WHERE id = edit_history_items.edit_id) AS action_type
            FROM edit_history_items
            WHERE photo_id IN ({ph})
              AND new_value IN (?, ?)
              AND edit_id IN (
                  SELECT id FROM edit_history
                  WHERE action_type = 'keyword_add' OR (
                      action_type = 'prediction_accept'
                      AND COALESCE(edit_history_items.old_value, '') NOT LIKE '%"no_tag"%'
                  )
              )
              AND EXISTS (
                  SELECT 1
                  FROM edit_history_items ehi1
                  JOIN edit_history eh1
                    ON eh1.id = ehi1.edit_id
                  WHERE ehi1.photo_id = edit_history_items.photo_id
                    AND ehi1.new_value = ?
                    AND eh1.action_type IN (
                        'keyword_add', 'prediction_accept'
                    )
                    AND (eh1.action_type != 'prediction_accept'
                         OR COALESCE(ehi1.old_value, '') NOT LIKE '%"no_tag"%')
                    AND ehi1.id < edit_history_items.id
              )""",
        [*chunk, src_str, dst_str, src_str],
    ).fetchall(), edit_prediction_ids)


def _drop_removes_of_preexisting_survivor(conn, ph, chunk, src_str, dst_str):
    """Drop src keyword_remove items whose photo genuinely held the survivor.

    keyword_remove: item.new_value is '' by convention (see record_edit call
    sites in app.py); the keyword id lives in item.old_value. Drop the item
    ONLY when the survivor genuinely pre-existed THIS remove — i.e., no later
    edit added the merged keyword back to the same photo. If dst was tagged
    AFTER this remove, the current photo_keywords row does not prove
    pre-existence and dropping the item breaks undo: latest-first undo of the
    later add first strips dst_id, and this remove's undo would then no-op
    (no item), leaving the merged keyword missing when the earlier remove is
    reversed. Keeping the item is safe in that case:

      * undo of remove → tag_photo(pid, dst) is INSERT OR IGNORE and a no-op
        if dst is already present;
      * redo of remove → untag_photo(pid, dst) is consistent with replaying
        the historical remove of what became the merged keyword.

    "Later add" covers keyword_add / prediction_accept and the tagging half
    of species_replace (item.new_value = str(kid)). Src-spelled adds count
    too — pre-migration they refer to what will become the merged keyword.
    """
    conn.execute(
        f"""DELETE FROM edit_history_items
            WHERE old_value = ?
              AND photo_id IN ({ph})
              AND edit_id IN (
                  SELECT id FROM edit_history
                  WHERE new_value = ?
                    AND action_type = 'keyword_remove'
              )
              AND NOT EXISTS (
                  SELECT 1
                  FROM edit_history_items ehi2
                  JOIN edit_history eh2
                    ON eh2.id = ehi2.edit_id
                  WHERE ehi2.photo_id = edit_history_items.photo_id
                    AND ehi2.new_value IN (?, ?)
                    AND eh2.action_type IN (
                        'keyword_add',
                        'prediction_accept',
                        'species_replace'
                    )
                    AND (eh2.action_type != 'prediction_accept'
                         OR COALESCE(ehi2.old_value, '') NOT LIKE '%"no_tag"%')
                    AND ehi2.id > edit_history_items.id
              )""",
        [src_str, *chunk, src_str, src_str, dst_str],
    )


def _drop_replaced_old_species_items(conn, ph, chunk, src_str):
    """Drop bare-string species_replace items that swapped src out.

    species_replace: item.old_value = str(old_kid) (bare-string form) for a
    prior replace where src_id was the OLD species being swapped out. The
    bare-string retarget (``_retarget_bare_history_ids``) would rewrite that
    to dst_str; _apply_redo then iterates old_kids=[dst_id] and
    untag_photo(pid, dst_id), stripping the survivor tag that pre-existed the
    merge and was never created by that edit. Drop the item — same tradeoff
    as the new_value / species_replace case in
    ``_retire_src_adds_on_preexisting_survivor``.
    """
    conn.execute(
        f"""DELETE FROM edit_history_items
            WHERE old_value = ?
              AND photo_id IN ({ph})
              AND edit_id IN (
                  SELECT id FROM edit_history
                  WHERE action_type = 'species_replace'
              )""",
        [src_str, *chunk],
    )


def _retarget_bare_history_ids(conn, src_str, dst_str):
    """Rewrite bare keyword-id strings in edit_history and its items."""
    _kw_placeholders = ",".join("?" * len(_MERGE_KEYWORD_ID_ACTIONS))
    # 1) edit_history.new_value: the canonical keyword id per entry.
    conn.execute(
        f"""UPDATE edit_history
            SET new_value = ?
            WHERE new_value = ?
              AND action_type IN ({_kw_placeholders})""",
        (dst_str, src_str, *_MERGE_KEYWORD_ID_ACTIONS),
    )
    # 2) edit_history_items new_value / old_value: bare keyword-id
    #    strings, but only the specific (action_type, column) pairs
    #    that actually store keyword ids. record_edit populates:
    #      keyword_add       → new_value=str(kid), old_value=''
    #      keyword_remove    → old_value=str(kid), new_value=''
    #      species_replace   → old_value=str(old_kid), new_value=str(kid)
    #      prediction_accept → old_value=str(prediction_id),
    #                          new_value=str(kid)
    #    prediction_accept.old_value is the prediction id, NOT a
    #    keyword id (see api_accept_prediction and _edit_prediction_id
    #    which falls back to the bare string). A blanket rewrite over
    #    every column would corrupt any prediction id whose numeric
    #    value happens to equal src_id — undo/redo would then act on
    #    the wrong prediction. Restrict each rewrite to the action
    #    types whose column contains a keyword id.
    _kw_id_by_col = {
        "new_value": (
            "keyword_add", "species_replace", "prediction_accept",
        ),
        "old_value": ("keyword_remove", "species_replace"),
    }
    for col, actions in _kw_id_by_col.items():
        col_placeholders = ",".join("?" * len(actions))
        conn.execute(
            f"""UPDATE edit_history_items
                SET {col} = ?
                WHERE {col} = ?
                  AND edit_id IN (
                      SELECT id FROM edit_history
                      WHERE action_type IN ({col_placeholders})
                  )""",
            (dst_str, src_str, *actions),
        )


def _retarget_history_json_payloads(conn, src_id, dst_id, preexisting_dst_photos):
    """Rewrite ``keyword_id``/``keyword_ids`` in JSON ``old_value`` payloads.

    species_replace and metadata-carrying keyword_add/prediction_accept
    entries store {"keyword_id": ..., "keyword_ids": [...], ...}. Load,
    rewrite, re-serialize per row. Scoped to values that look like JSON so
    bare id strings (already handled by ``_retarget_bare_history_ids``) are
    skipped cheaply. Uses ? for the LIKE prefix to keep the format string
    free of literal SQL wildcard characters.

    For species_replace items whose photo already carried the survivor before
    the merge, a src→dst rewrite of the JSON old_kids would make _apply_redo
    untag the pre-existing survivor (see ``_drop_replaced_old_species_items``);
    drop those items instead of retargeting them.
    """
    _kw_placeholders = ",".join("?" * len(_MERGE_KEYWORD_ID_ACTIONS))
    preexisting_set = set(preexisting_dst_photos)
    json_rows = conn.execute(
        f"""SELECT ehi.id, ehi.photo_id, ehi.old_value, eh.action_type
            FROM edit_history_items ehi
            JOIN edit_history eh ON eh.id = ehi.edit_id
            WHERE eh.action_type IN ({_kw_placeholders})
              AND ehi.old_value IS NOT NULL
              AND ehi.old_value LIKE ?""",
        (*_MERGE_KEYWORD_ID_ACTIONS, '{%'),
    ).fetchall()
    for row in json_rows:
        try:
            data = json.loads(row["old_value"])
        except (TypeError, ValueError):
            continue
        if not isinstance(data, dict):
            continue
        if (
            _payload_references_keyword(data, src_id)
            and row["action_type"] == "species_replace"
            and row["photo_id"] in preexisting_set
        ):
            conn.execute(
                "DELETE FROM edit_history_items WHERE id = ?",
                (row["id"],),
            )
            continue
        if _rewrite_payload_keyword_ids(data, src_id, dst_id):
            conn.execute(
                "UPDATE edit_history_items SET old_value = ? WHERE id = ?",
                (json.dumps(data, sort_keys=True), row["id"]),
            )


def _payload_references_keyword(data, keyword_id):
    """True if a history payload's ``keyword_id`` or ``keyword_ids`` names it."""
    references_src = False
    raw_kid = data.get("keyword_id")
    if raw_kid is not None:
        try:
            if int(raw_kid) == keyword_id:
                references_src = True
        except (TypeError, ValueError):
            pass
    if not references_src:
        for k in _payload_keyword_id_list(data):
            try:
                if int(k) == keyword_id:
                    references_src = True
                    break
            except (TypeError, ValueError):
                continue
    return references_src


def _payload_keyword_id_list(data):
    """A history payload's ``keyword_ids``, or ``[]`` when it is not a list.

    Every writer stores a list, but a malformed payload (a bare int or a
    string) must not abort a keyword merge or be iterated character by
    character, so the reference check and the rewrite pass both read the
    field through here and ignore anything else.
    """
    raw_kids = data.get("keyword_ids")
    return raw_kids if isinstance(raw_kids, list) else []


def _rewrite_payload_keyword_ids(data, src_id, dst_id):
    """Repoint ``src_id`` to ``dst_id`` in a payload, in place; True if changed."""
    dirty = False
    raw_kid = data.get("keyword_id")
    if raw_kid is not None:
        try:
            if int(raw_kid) == src_id:
                data["keyword_id"] = dst_id
                dirty = True
        except (TypeError, ValueError):
            pass
    raw_kids = _payload_keyword_id_list(data)
    if raw_kids:
        rewritten = []
        changed = False
        for k in raw_kids:
            try:
                k_int = int(k)
            except (TypeError, ValueError):
                rewritten.append(k)
                continue
            if k_int == src_id:
                k_int = dst_id
                changed = True
            rewritten.append(k_int)
        if changed:
            # Dedup preserving order: if the destination id was
            # already in the list, don't repeat it after rewrite.
            seen = []
            for k in rewritten:
                if k not in seen:
                    seen.append(k)
            data["keyword_ids"] = seen
            dirty = True
    return dirty


def _reparent_children(
    conn, src_id, dst_id, *, pending_source_only, merges,
    merge_keyword_into, reparent_disambiguated,
):
    """Move the source's children under the destination before it is deleted.

    Without this the keywords.parent_id FK aborts the merge mid-way. Each
    child is placed by ``_reparent_child``. Cycles are impossible: parent_id
    chains are acyclic by construction.

    Returns the number of keyword rows the recursive child merges folded away
    (0 when none collided into a same-typed sibling).
    """
    merged = 0
    children = conn.execute(
        "SELECT id, name, type, place_id, taxon_id, source_taxon_id, is_species "
        "FROM keywords WHERE parent_id = ?",
        (src_id,),
    ).fetchall()
    for child in children:
        merged += _reparent_child(
            conn, child, dst_id,
            pending_source_only=pending_source_only, merges=merges,
            merge_keyword_into=merge_keyword_into,
            reparent_disambiguated=reparent_disambiguated,
        )
    return merged


def _reparent_child(
    conn, child, dst_id, *, pending_source_only, merges,
    merge_keyword_into, reparent_disambiguated,
):
    """Reparent one child under ``dst_id``, merging or disambiguating on collision.

    A child whose name matches an existing sibling under the destination
    merges into that sibling recursively (through the façade's
    ``merge_keyword_into``) only when both share the same ``type`` and do
    not claim different taxa or different Google places — "Birds > Heron"
    and "birds > Heron" must converge on one Heron. Match uses
    ``keyword_match_key`` (ASCII case fold on the display-normalized name),
    the same key every lookup and dedup path uses, so a case-only variant is
    a collision even though SQLite's UNIQUE(name, parent_id) index is BINARY.
    When the existing sibling has a different ``type`` (e.g. a 'general'
    Macro vs. a 'genre' Macro), the dedup boundary is (LOWER(name),
    parent_id, type), so they are NOT duplicates; both are preserved by
    disambiguating the migrating child's name with an id suffix.

    Returns the number of keyword rows a recursive merge folded away, else 0.
    """
    # Detect the collision explicitly: SQLite's UNIQUE(name, parent_id)
    # is BINARY, so `foo` reparenting under a destination that already
    # holds `Foo` would UPDATE cleanly and leave two semantic peers no
    # keyword lookup (all folded through ``keyword_match_key``) could
    # tell apart. Fold every sibling's name to check for either shape
    # of collision, and only reparent when the folded slot is free.
    siblings = conn.execute(
        "SELECT id, name, type, place_id, taxon_id, source_taxon_id, is_species "
        "FROM keywords WHERE parent_id = ? AND id != ?",
        (dst_id, child["id"]),
    ).fetchall()
    child_key = keyword_match_key(child["name"])
    existing = next(
        (s for s in siblings if keyword_match_key(s["name"]) == child_key),
        None,
    )
    if existing is None:
        conn.execute(
            "UPDATE keywords SET parent_id = ? WHERE id = ?",
            (dst_id, child["id"]),
        )
        return 0
    # Every disambiguation below has to dodge the whole sibling
    # set, not just the row it collided with: the suffixed name
    # can itself be occupied (a user typed it, or an earlier
    # disambiguation produced it), and a second
    # UNIQUE(name, parent_id) violation here is uncaught.
    taken = {row["name"] for row in siblings}
    if keywords_claim_different_taxa(merges, existing, child):
        # Two same-named species rows that resolve to DIFFERENT
        # taxa. A recursive merge keeps the destination's taxon
        # claim (COALESCE folds only fill missing fields), so
        # every photo under the migrating row would silently
        # come out tagged as the other species. Same reasoning
        # as the distinct place case below; keep both rows
        # instead.
        reparent_disambiguated(
            child, dst_id, free_sibling_name(
                taken, child["name"], f"id-{child['id']}"),
        )
    elif (
        existing["type"] == "location"
        and child["type"] == "location"
        and existing["place_id"] is not None
        and child["place_id"] is not None
        and existing["place_id"] != child["place_id"]
    ):
        # Two location siblings sharing (name, parent_id) but
        # pointing at distinct Google places (e.g. two direct
        # ``United States -> Springfield`` rows created from
        # different place IDs). A recursive merge here would
        # delete the migrating row and silently retag its
        # photos onto a sibling that represents a different
        # Google place. Disambiguate the migrating child with a
        # place-id suffix so both Google places survive.
        reparent_disambiguated(
            child, dst_id, free_sibling_name(
                taken, child["name"], child["place_id"][-8:]),
        )
    elif existing["type"] == child["type"]:
        return merge_keyword_into(
            child["id"], existing["id"], pending_source_only=pending_source_only,
        )
    else:
        # Same name + parent but different type: outside the
        # (LOWER(name), parent_id, type) dedup boundary, so
        # preserve both by renaming the migrating child rather
        # than retagging photos across types.
        reparent_disambiguated(
            child, dst_id, free_sibling_name(
                taken, child["name"], f"id-{child['id']}"),
        )
    return 0



LOCATION_COMPONENT_RANKS = {
    "country": 10,
    "administrative_area_level_1": 20,
    "administrative_area_level_2": 30,
    "administrative_area_level_3": 40,
    "administrative_area_level_4": 50,
    "administrative_area_level_5": 60,
    "administrative_area_level_6": 70,
    "administrative_area_level_7": 80,
    "locality": 90,
    "postal_town": 90,
    "sublocality": 100,
    "sublocality_level_1": 100,
    "sublocality_level_2": 110,
    "sublocality_level_3": 120,
    "sublocality_level_4": 130,
    "sublocality_level_5": 140,
    "neighborhood": 150,
}


def location_component_rank(component):
    """Return a broad-to-narrow rank for useful location components."""
    types = component.get("types") if isinstance(component, dict) else []
    if not isinstance(types, list):
        return None
    ranks = [
        LOCATION_COMPONENT_RANKS[t]
        for t in types
        if isinstance(t, str) and t in LOCATION_COMPONENT_RANKS
    ]
    if not ranks:
        return None
    return min(ranks)


def location_parent_components(components, leaf_name="", leaf_types=None):
    """Return address components suitable for keyword parents.

    Google address components can include street numbers, routes, postal
    codes, rooms, and other address fragments. Those are useful for a
    formatted address, but they make noisy keyword parents such as "1200"
    or "94107". Keep administrative/geographic levels only and sort by
    component type so postal-code placement in Google's response cannot
    become the root of the hierarchy.
    """
    leaf_type_set = (
        {t for t in (leaf_types or []) if isinstance(t, str)}
        if isinstance(leaf_types, list)
        else set()
    )
    candidates = []
    seen = set()
    leaf_norm = leaf_name.strip().casefold() if isinstance(leaf_name, str) else ""
    for index, comp in enumerate(components or []):
        if not isinstance(comp, dict):
            continue
        name = (comp.get("name") or comp.get("long_name") or "").strip()
        if not name:
            continue
        rank = location_component_rank(comp)
        if rank is None:
            continue
        types = tuple(t for t in comp.get("types", []) if isinstance(t, str))
        candidates.append((rank, index, name, types))

    leaf_component = None
    if leaf_norm and leaf_type_set:
        leaf_matches = [
            item for item in candidates
            if item[2].casefold() == leaf_norm
            and any(
                t in leaf_type_set and t in LOCATION_COMPONENT_RANKS
                for t in item[3]
            )
        ]
        if leaf_matches:
            # If a leaf has the same text as multiple admin levels
            # ("New York" city and state), drop only the narrowest
            # matching component and keep the broader parent.
            leaf_component = max(leaf_matches, key=lambda item: item[0])

    normalized = []
    for candidate in candidates:
        rank, index, name, _types = candidate
        if leaf_component is not None and candidate == leaf_component:
            continue
        key = (rank, name.casefold())
        if key in seen:
            continue
        seen.add(key)
        normalized.append((rank, index, {"name": name}))
    normalized.sort(key=lambda item: (item[0], item[1]))
    return [item[2] for item in normalized]


def _no_workspace():
    raise RuntimeError("Catalog unavailable")


class KeywordProvenanceRepository:
    def __init__(self, conn, resolve_workspace_id=None):
        self.conn = conn
        # ``Database._ws_id``, uncalled. The catalog-wide writers (``tag``,
        # ``carry_companion_keywords``) never resolve it, so a repository
        # built without one (``MovesMergeRepository``'s carry) serves them.
        self._resolve_workspace_id = resolve_workspace_id or _no_workspace

    @property
    def workspace_id(self):
        """The fixed catalog key for library queries."""
        return self._resolve_workspace_id()

    def _species_curation(self):
        """The species-curation renames, on this connection and workspace."""
        return SpeciesCurationRepository(self.conn, self._resolve_workspace_id)

    def _locations(self):
        """The location rows, on this connection; root merges go through this repository."""
        return LocationRepository(self.conn, self._resolve_workspace_id)

    def _pending_changes(self):
        """The XMP sync queue, on this connection and workspace."""
        return SyncRepository(self.conn, self._resolve_workspace_id)

    def effective_config(self):
        """The global settings with the library's overrides applied."""
        return active_effective_config(self.conn, self._resolve_workspace_id)

    def tag(
        self, photo_id, keyword_id, *, source, species_provenance=None, carrying=False,
    ):
        """Associate a keyword with a photo.

        Args:
            source: Durable provenance for the association. The stamp lives on
                    the row, so authorship survives ``prune_edit_history``
                    discarding the ``keyword_add`` entry.

                    Defaults to ``KEYWORD_SOURCE_MANUAL`` because that is the
                    fail-safe answer: a call site that forgets to declare
                    provenance leaves an association that retirement passes
                    refuse to delete, rather than one they silently erase.
                    Only the sidecar readers (scanner, XMP reconcile) may pass
                    ``KEYWORD_SOURCE_UNKNOWN``, and they must do it
                    explicitly — the contract test enumerates them.

                    An existing stamp is never downgraded: the upsert stores
                    the lattice max of the existing and incoming values, so
                    re-tagging with ``KEYWORD_SOURCE_UNKNOWN`` keeps a
                    recorded ``'manual'`` (and a future ``'accept'`` re-tag
                    would too).
            species_provenance: Optional pre-serialized species evidence JSON
                    (the loser's row in a merge). The shared conflict clause
                    folds it in only when the surviving row has no evidence of
                    its own, so a user-recorded identification on the winner
                    is never overwritten by a loser's.

        Does not commit: the caller's unit of work owns the transaction.
        """
        self.conn.execute(
            "INSERT INTO photo_keywords "
            "(photo_id, keyword_id, source, species_provenance) "
            "VALUES (?, ?, ?, ?) " + KEYWORD_SOURCE_CONFLICT_SQL,
            (photo_id, keyword_id, source, species_provenance),
        )
        # An explicit independent tag keeps the species even after the last
        # subject changes. Reading our own XMP back is not new authorship.
        if source is not None and not carrying:
            self.conn.execute(
                "DELETE FROM subject_keyword_projections WHERE photo_id=? AND keyword_id=?",
                (photo_id, keyword_id),
            )

    def carry_companion_keywords(self, companion_id, primary_id):
        """Copy a companion row's keyword associations onto its primary.

        Joins the caller's transaction and does not commit. Moved from
        ``scanner._transfer_companion_keywords``.
        """
        companion_keywords = embedded_keyword_associations_for_merge(
            self.conn, companion_id, primary_id, include_non_embedded=True,
        )
        for kw in companion_keywords:
            # Move the association's provenance with it: pairing a RAW with
            # its camera JPEG must not turn the user's hand-added keywords
            # into "unknown" rows a retirement pass would treat as generated.
            # Species evidence rides along for the same reason -- a RAW
            # whose only representation of a reviewer's identification is
            # the companion's row must not silently become a bare
            # ``manual_unspecified``/``imported_unknown`` on the primary.
            # The shared conflict clause keeps whichever side's claim is
            # stronger when the primary already carries the keyword, and
            # keeps the primary's existing evidence over the incoming one.
            self.conn.execute(
                "INSERT INTO photo_keywords "
                "(photo_id, keyword_id, source, species_provenance) "
                "VALUES (?, ?, ?, ?) " + KEYWORD_SOURCE_CONFLICT_SQL,
                (primary_id, kw["id"], kw["source"], kw["species_provenance"]),
            )

    def merge_keyword_into(self, src_id, dst_id, *, pending_source_only=False):
        """Merge keyword ``src_id`` into ``dst_id`` and delete the source.

        Repoints everything that refers to the source onto the destination,
        in this order: import aliases; the Google place link and the row's
        species/location metadata; pending sidecar edits and species curation
        keyed on the source spelling; edit history that names the source id;
        the photo associations, folding provenance where a photo carried both
        keywords; and the source's children, which merge recursively into a
        same-named, same-typed sibling and are otherwise reparented. Each
        step's helper documents the rule it enforces.

        Explicit merges set ``pending_source_only`` so only photos currently
        carrying the source have their pending edits rewritten (see
        ``_retarget_pending_changes``).

        Returns the number of keyword rows merged away (>= 1), counting
        recursive child merges. Caller commits.
        """
        protect_confirmations(self.conn, src_id)
        merged = 1
        self.conn.execute(
            'UPDATE keyword_import_aliases SET keyword_id = ? WHERE keyword_id = ?',
            (dst_id, src_id),
        )
        src, dst = _read_merge_rows(self.conn, src_id, dst_id)
        _transfer_place_id(self.conn, src, dst, src_id, dst_id)
        _fold_keyword_metadata(self.conn, src, dst, dst_id)
        # The pending-change, curation and edit-history retargets read
        # photo_keywords as it stood before the merge, so they run before the
        # association move below.
        _retarget_source_spelling(
            self.conn, src, dst, src_id, dst_id,
            pending_source_only=pending_source_only,
            chunks=chunks,
            rename_photo_preferences_species=self._species_curation().rename_photo_preferences,
        )
        _retarget_edit_history(
            self.conn, src_id, dst_id,
            chunks=chunks, edit_prediction_ids=edit_prediction_ids,
            source_max=keyword_source_max,
        )
        # Preserve durable authorship before collapsing association conflicts.
        # UPDATE OR IGNORE below leaves the destination row untouched when a
        # photo already carries both keywords; without this fold, deleting the
        # source would also delete its only ``source='manual'`` stamp. The
        # fold runs in both directions — a weaker destination is raised to the
        # source's claim, and a stronger destination keeps its own.
        src_source_sql = (
            "(SELECT src_pk.source FROM photo_keywords src_pk "
            "WHERE src_pk.photo_id = dst_pk.photo_id "
            "AND src_pk.keyword_id = :src_id)"
        )
        self.conn.execute(
            f"""UPDATE photo_keywords AS dst_pk
               SET source = {keyword_source_max_sql(
                   "dst_pk.source", src_source_sql,
               )}, species_provenance = COALESCE(dst_pk.species_provenance,
                   (SELECT species_provenance FROM photo_keywords src_pk
                    WHERE src_pk.photo_id=dst_pk.photo_id AND src_pk.keyword_id=:src_id))
               WHERE dst_pk.keyword_id = :dst_id
                 AND EXISTS (
                     SELECT 1 FROM photo_keywords src_pk
                     WHERE src_pk.photo_id = dst_pk.photo_id
                       AND src_pk.keyword_id = :src_id
                 )""",
            {"dst_id": dst_id, "src_id": src_id},
        )
        # Source confirmations were ruled out above. On photos that carried
        # both tags the source is an independent reason to keep the destination
        # even after the last subject confirmation is withdrawn.
        self.conn.execute(
            """DELETE FROM subject_keyword_projections
               WHERE keyword_id = ? AND photo_id IN (
                   SELECT photo_id FROM photo_keywords WHERE keyword_id = ?
               )""",
            (dst_id, src_id),
        )
        # Move photo associations (ignore if already exists for dst_id),
        # then drop the leftovers. Non-conflicting rows carry their source
        # column through the UPDATE unchanged.
        self.conn.execute(
            "UPDATE OR IGNORE photo_keywords SET keyword_id = ? WHERE keyword_id = ?",
            (dst_id, src_id),
        )
        self.conn.execute("DELETE FROM photo_keywords WHERE keyword_id = ?", (src_id,))
        merged += _reparent_children(
            self.conn, src_id, dst_id,
            pending_source_only=pending_source_only,
            merges=KeywordMergeRepository(self.conn),
            merge_keyword_into=self.merge_keyword_into,
            reparent_disambiguated=KeywordTreeRepository(
                self.conn, self._resolve_workspace_id,
            ).reparent_disambiguated,
        )
        self.conn.execute("DELETE FROM keywords WHERE id = ?", (src_id,))
        return merged

    def upsert_location_parent_chain(
        self,
        components,
        leaf_name="",
        leaf_types=None,
        exclude_keyword_id=None,
    ):
        """Upsert a chain of parent location keywords from ``address_components``.

        Walks broadest → narrowest, returning the list of visited keyword ids
        in broadest → narrowest order. Returns an empty list if ``components``
        is empty / all entries lack a name. The deepest (narrowest) parent is
        ``chain[-1]`` if non-empty. ``exclude_keyword_id`` prevents an
        existing selected place from being reused as its own parent when its
        display name differs from the matching address component. Caller is
        responsible for the surrounding transaction.
        """
        chain: list[int] = []
        parent_id = None
        for comp in location_parent_components(components, leaf_name, leaf_types):
            if not comp.get("name"):
                continue
            component_id = self.upsert_one_keyword(
                name=comp["name"],
                parent_id=parent_id,
                place_id=None,
                latitude=None,
                longitude=None,
                reuse_location_component=True,
            )
            if component_id == exclude_keyword_id:
                continue
            parent_id = component_id
            chain.append(component_id)
        return chain

    def merge_duplicate_location_roots(self):
        """Collapse same-name ``type='location'`` roots into a single row.

        Retyping a place-bearing taxonomy root at startup can leave two
        location rows with the same ``name`` and ``parent_id IS NULL``
        because SQLite's ``UNIQUE(name, parent_id)`` index does not enforce
        NULL parents. Multiple coordless duplicates without any competing
        place-bearing root describe the same neutral hierarchy anchor and
        must collapse so children stay under one shared parent.

        Whenever any place-bearing root exists at this name, coordless
        roots are neutral hierarchy anchors that
        ``_upsert_one_keyword`` installs (or preserves) for
        component-only references — Google's per-component
        ``address_components`` carry no ``place_id``, so we cannot prove
        which specific Google place the caller meant. Merging a
        coordless anchor into the place-bearing root would silently
        reparent its descendants under that Google place — the wrong
        answer once a second same-name Google place appears. Leave
        place-bearing roots and their coordless anchors alone; only
        consolidate coordless duplicates so ambiguous children still
        share one shared parent.

        Each duplicate folds into its survivor through ``merge_keyword_into``.
        """
        duplicates = self.conn.execute(
            "SELECT name FROM keywords "
            "WHERE type = 'location' AND parent_id IS NULL "
            "GROUP BY name HAVING COUNT(*) > 1"
        ).fetchall()
        merged = 0
        for dup in duplicates:
            candidates = self.conn.execute(
                "SELECT id, place_id, latitude, longitude FROM keywords "
                "WHERE name = ? AND parent_id IS NULL AND type = 'location' "
                "ORDER BY id",
                (dup["name"],),
            ).fetchall()
            if len(candidates) < 2:
                continue
            place_bearing = [c for c in candidates if c["place_id"] is not None]
            coordless = [c for c in candidates if c["place_id"] is None]
            if place_bearing:
                # Any place-bearing root at this name means coordless
                # anchors cannot be safely merged into it: address
                # components have no place_id, so coordless-anchor
                # descendants may refer to a different Google place with
                # the same name. Preserve place-bearing roots alongside
                # coordless anchors; only collapse coordless duplicates
                # into a single shared anchor.
                if len(coordless) < 2:
                    continue
                survivor_id = coordless[0]["id"]
                for cand in coordless[1:]:
                    merged += self.merge_keyword_into(
                        cand["id"], survivor_id,
                    )
                continue
            # No place-bearing roots — every candidate is coordless.
            # Legacy duplicate anchors describe the same neutral parent
            # and can safely merge into the oldest survivor.
            survivor_id = candidates[0]["id"]
            for cand in candidates[1:]:
                merged += self.merge_keyword_into(cand["id"], survivor_id)
        return merged

    def _check_place_link_target(self, keyword_id, details):
        """Reject a place link to a missing or non-location keyword."""
        if not details.get("place_id"):
            raise ValueError("link_keyword_to_place requires details['place_id']")

        row = self.conn.execute(
            "SELECT type FROM keywords WHERE id = ?", (keyword_id,),
        ).fetchone()
        if row is None:
            raise ValueError(f"keyword id {keyword_id} does not exist")
        # Reject non-location keywords. place_id is globally unique, so
        # attaching one to (say) a species or general keyword would let later
        # location upserts resolve to a non-location row, after which
        # set_photo_location rejects it and the place is effectively unusable
        # until the row is manually cleaned up.
        if row["type"] != "location":
            raise ValueError(
                f"keyword id {keyword_id} is type '{row['type']}', not 'location'"
            )

    def _absorb_into_canonical_place(self, keyword_id, canonical_id):
        """Fold ``keyword_id`` into the row that already owns its place.

        Moves its children, photo associations and import aliases onto
        ``canonical_id``, then deletes the emptied row.
        """
        # FK on keywords.parent_id is enforced (foreign_keys=ON),
        # so any descendants of the old keyword would block the
        # final DELETE FROM keywords. Reparent them onto the
        # canonical row first — the canonical row represents the
        # same place, so its descendants inherit cleanly.
        # Per-child reparent so a UNIQUE(name, parent_id) clash
        # in the canonical's existing subtree (a child with the
        # same name) doesn't blow up the bulk UPDATE. On clash,
        # disambiguate the migrating child's name with a short
        # id suffix — preserves both rows' photo links rather
        # than losing data.
        children = self.conn.execute(
            "SELECT id, name FROM keywords WHERE parent_id = ?",
            (keyword_id,),
        ).fetchall()
        for child in children:
            try:
                self.conn.execute(
                    "UPDATE keywords SET parent_id = ? WHERE id = ?",
                    (canonical_id, child["id"]),
                )
            except sqlite3.IntegrityError:
                disambiguated = f"{child['name']} (id-{child['id']})"
                try:
                    self.conn.execute(
                        "UPDATE keywords SET parent_id = ?, name = ? "
                        "WHERE id = ?",
                        (canonical_id, disambiguated, child["id"]),
                    )
                except sqlite3.IntegrityError as inner_err:
                    raise RuntimeError(
                        f"child keyword '{child['name']}' "
                        f"(id={child['id']}) collides with the "
                        f"canonical row's subtree even after "
                        f"disambiguation"
                    ) from inner_err
        # Re-point photo_keywords from old → canonical, carrying
        # each association's durable provenance and species evidence
        # with it. On a conflict the canonical row keeps the stronger
        # of the two claims rather than silently dropping a stamp,
        # and keeps its existing species evidence over the incoming
        # one.
        self.conn.execute(
            f"""INSERT INTO photo_keywords (photo_id, keyword_id, source, species_provenance)
                           SELECT photo_id, ?, source, species_provenance
                           FROM photo_keywords WHERE keyword_id = ?
                           {KEYWORD_SOURCE_CONFLICT_SQL}""",
            (canonical_id, keyword_id),
        )
        self.conn.execute(
            "DELETE FROM photo_keywords WHERE keyword_id = ?",
            (keyword_id,),
        )
        # Preserve remembered import paths before the foreign-key
        # cascade deletes aliases of the absorbed place.
        self.conn.execute(
            'UPDATE keyword_import_aliases SET keyword_id = ? WHERE keyword_id = ?',
            (canonical_id, keyword_id),
        )
        # Delete the now-empty old keyword row.
        self.conn.execute(
            "DELETE FROM keywords WHERE id = ?", (keyword_id,),
        )
        return {"keyword_id": canonical_id, "merged": True}

    def _place_link_name_clash(self, new_name, parent_id, keyword_id):
        """Another keyword holding the ``(new_name, parent_id)`` slot, if any."""
        if parent_id is None:
            name_clash = self.conn.execute(
                "SELECT id FROM keywords "
                "WHERE name = ? AND parent_id IS NULL AND id != ?",
                (new_name, keyword_id),
            ).fetchone()
        else:
            name_clash = self.conn.execute(
                "SELECT id FROM keywords "
                "WHERE name = ? AND parent_id = ? AND id != ?",
                (new_name, parent_id, keyword_id),
            ).fetchone()
        return name_clash

    def link_keyword_to_place(self, keyword_id, details):
        """Attach Google place data to an existing keyword.

        ``details`` has the same shape as :meth:`upsert_place_chain`'s input.
        Builds the parent chain, then tries to UPDATE the target keyword with
        ``place_id``, coords, name, and the deepest parent's id. If another
        keyword already has the target ``place_id`` (UNIQUE collision on the
        partial index), the existing canonical row absorbs all
        ``photo_keywords`` rows from the target, and the now-empty target
        row is deleted.

        Returns ``{"keyword_id": <final id>, "merged": <bool>}``. ``merged``
        is True when an existing place-bearing row absorbed the target.
        """
        self._check_place_link_target(keyword_id, details)

        place_id = details["place_id"]
        new_name = details.get("name", "")
        lat = details.get("lat")
        lng = details.get("lng")
        components = details.get("address_components") or []

        chain = self.upsert_location_parent_chain(
            components,
            leaf_name=new_name,
            leaf_types=details.get("types"),
        )
        parent_id = chain[-1] if chain else None

        # If the chain itself reused this very keyword anywhere — as the
        # deepest parent OR as a non-leaf ancestor (e.g. a free-text
        # "United States" promoted into the country slot while deeper
        # levels like NY/Manhattan were also discovered) — the UPDATE
        # below would create a cycle by reparenting the row onto a
        # descendant of itself. Guard by checking the full visited chain.
        if keyword_id in chain:
            # The keyword we were asked to "link" got reused inside the
            # chain. Nothing to merge from photo_keywords (it is already
            # the canonical row for its slot), so just return it.
            return {"keyword_id": keyword_id, "merged": False}

        update_sql = (
            "UPDATE keywords SET "
            "  place_id = ?, "
            "  accuracy_m = NULL, latitude = ?, "
            "  longitude = ?, "
            "  name = ?, "
            "  parent_id = ? "
            "WHERE id = ?"
        )
        try:
            self.conn.execute(
                update_sql,
                (place_id, lat, lng, new_name, parent_id, keyword_id),
            )
            return {"keyword_id": keyword_id, "merged": False}
        except sqlite3.IntegrityError:
            # Two distinct constraints can fail here:
            #   (a) UNIQUE(place_id) — another row already has this
            #       place_id → merge case.
            #   (b) UNIQUE(name, parent_id) — another row already
            #       owns this (name, parent_id) slot with a different
            #       (or NULL) place_id → name-collision case.
            # Disambiguate by checking which.
            canonical = self.conn.execute(
                "SELECT id FROM keywords WHERE place_id = ?", (place_id,),
            ).fetchone()
            if canonical is not None and canonical["id"] != keyword_id:
                # Case (a): merge.
                return self._absorb_into_canonical_place(
                    keyword_id, canonical["id"],
                )

            # Case (b): name collision — a *different* keyword already
            # holds the (new_name, parent_id) slot. Disambiguate the
            # name by appending a short place_id suffix and retry.
            # Same approach as _upsert_one_keyword's leaf-collision path.
            name_clash = self._place_link_name_clash(
                new_name, parent_id, keyword_id,
            )
            if name_clash is None:
                # Neither place_id nor name conflict — shouldn't happen
                # but re-raise rather than swallow.
                raise
            suffix = place_id[-8:]
            disambiguated = f"{new_name} ({suffix})"
            try:
                self.conn.execute(
                    update_sql,
                    (place_id, lat, lng, disambiguated, parent_id, keyword_id),
                )
                return {"keyword_id": keyword_id, "merged": False}
            except sqlite3.IntegrityError as inner_err:
                raise RuntimeError(
                    f"keyword '{new_name}' (parent_id={parent_id}) "
                    f"collides with an existing row even after disambiguation"
                ) from inner_err

    def _claim_location_component_for_place(
        self, name, parent_id, place_id, latitude, longitude,
    ):
        """Give an administrative place to its matching hierarchy row.

        Returns the reused row's id, or ``None`` when no matching coordless
        location row can take the place.
        """
        existing_place = self.conn.execute(
            "SELECT id FROM keywords WHERE place_id = ?",
            (place_id,),
        ).fetchone()
        if parent_id is None:
            existing_component = self.conn.execute(
                "SELECT id, type FROM keywords "
                "WHERE name = ? COLLATE NOCASE AND parent_id IS NULL "
                "  AND place_id IS NULL "
                "ORDER BY CASE WHEN type = 'location' THEN 0 "
                "  WHEN type = 'taxonomy' THEN 1 ELSE 2 END, "
                "  (name = ?) DESC, id "
                "LIMIT 1",
                (name, name),
            ).fetchone()
        else:
            existing_component = self.conn.execute(
                "SELECT id, type FROM keywords "
                "WHERE name = ? COLLATE NOCASE AND parent_id = ? "
                "  AND place_id IS NULL "
                "ORDER BY (name = ?) DESC, id "
                "LIMIT 1",
                (name, parent_id, name),
            ).fetchone()
        if (
            existing_component is not None
            and (
                existing_component["type"] == "location"
                or self._locations().restore_misclassified_ancestor(
                    existing_component["id"],
                    allow_leaf=True,
                )
            )
        ):
            if (
                existing_place is not None
                and existing_place["id"] != existing_component["id"]
            ):
                # Legacy admin disambiguation could leave a suffixed
                # place-bearing row (e.g. "California (suffix)")
                # alongside the matching coordless hierarchy row.
                # Re-selecting the same Google place would otherwise
                # fail the ON CONFLICT(place_id) DO UPDATE with
                # UNIQUE(name, parent_id) and re-suffix instead of
                # reusing the hierarchy row. Merge the suffixed row
                # into the hierarchy row and let it own the place
                # metadata so future assignments settle on one row.
                self.merge_keyword_into(
                    existing_place["id"], existing_component["id"],
                )
            self.conn.execute(
                "UPDATE keywords SET place_id = ?, type = 'location', "
                "is_species = 0, taxon_id = NULL, accuracy_m = NULL, latitude = ?, "
                "longitude = ? WHERE id = ?",
                (
                    place_id,
                    latitude,
                    longitude,
                    existing_component["id"],
                ),
            )
            return existing_component["id"]
        return None

    def _claim_coordless_clash_for_place(
        self, name, parent_id, place_id, latitude, longitude,
    ):
        """Give a place to the coordless location row its insert clashed with.

        Returns the reused row's id, or ``None`` when the place is already
        stored or the clashing row cannot take it.
        """
        place_row = self.conn.execute(
            "SELECT id FROM keywords WHERE place_id = ?",
            (place_id,),
        ).fetchone()
        if place_row is None:
            if parent_id is None:
                clash = self.conn.execute(
                    "SELECT id, type, place_id FROM keywords "
                    "WHERE name = ? AND parent_id IS NULL",
                    (name,),
                ).fetchone()
            else:
                clash = self.conn.execute(
                    "SELECT id, type, place_id FROM keywords "
                    "WHERE name = ? AND parent_id = ?",
                    (name, parent_id),
                ).fetchone()
            if (
                clash is not None
                and clash["place_id"] is None
                and (
                    clash["type"] == "location"
                    or self._locations().restore_misclassified_ancestor(
                        clash["id"],
                        allow_leaf=True,
                    )
                )
            ):
                self.conn.execute(
                    "UPDATE keywords SET place_id = ?, accuracy_m = NULL, latitude = ?, "
                    "longitude = ? WHERE id = ?",
                    (place_id, latitude, longitude, clash["id"]),
                )
                return clash["id"]
        return None

    def _upsert_place_keyword(
        self, name, parent_id, place_id, latitude, longitude,
        reuse_location_component,
    ):
        """The ``place_id`` dedupe mode of ``upsert_one_keyword``."""
        if reuse_location_component:
            component_id = self._claim_location_component_for_place(
                name, parent_id, place_id, latitude, longitude,
            )
            if component_id is not None:
                return component_id
        insert_sql = (
            "INSERT INTO keywords "
            "(name, parent_id, type, place_id, latitude, longitude) "
            "VALUES (?, ?, 'location', ?, ?, ?) "
            "ON CONFLICT(place_id) WHERE place_id IS NOT NULL DO UPDATE SET "
            "  name = excluded.name, "
            "  parent_id = excluded.parent_id, "
            "  type = 'location', "
            "  is_species = 0, "
            "  taxon_id = NULL, "
            "  accuracy_m = CASE WHEN latitude IS excluded.latitude AND longitude IS excluded.longitude "
            "                    THEN accuracy_m END, "
            "  latitude = excluded.latitude, "
            "  longitude = excluded.longitude "
            "RETURNING id"
        )
        try:
            cur = self.conn.execute(
                insert_sql, (name, parent_id, place_id, latitude, longitude),
            )
            return cur.fetchone()["id"]
        except sqlite3.IntegrityError:
            if reuse_location_component:
                clash_id = self._claim_coordless_clash_for_place(
                    name, parent_id, place_id, latitude, longitude,
                )
                if clash_id is not None:
                    return clash_id
            # ON CONFLICT(place_id) handles same-place-id re-picks. The
            # remaining failure mode is the table-level UNIQUE(name,
            # parent_id): a *different* keyword (different place_id, or
            # NULL place_id) already occupies this slot. Disambiguate the
            # new row's name by appending a short place_id suffix and
            # retry. Realistic case: two distinct Google places with the
            # same name under the same parent (e.g. two parks named
            # "Riverside Park" in the same state).
            suffix = place_id[-8:]
            disambiguated = f"{name} ({suffix})"
            try:
                cur = self.conn.execute(
                    insert_sql,
                    (disambiguated, parent_id, place_id, latitude, longitude),
                )
                return cur.fetchone()["id"]
            except sqlite3.IntegrityError as inner_err:
                raise RuntimeError(
                    f"keyword '{name}' (parent_id={parent_id}) collides "
                    f"with an existing row even after disambiguation"
                ) from inner_err

    def _find_coordless_location(
        self, name, parent_id, reuse_location_component,
    ):
        """The existing row ``upsert_one_keyword`` may reuse without a place id."""
        if parent_id is None:
            if reuse_location_component:
                # Google's address_components carry no per-component
                # place_id, so when the DB has any place-bearing root at
                # this name (e.g. Georgia the state saved with a
                # place_id), we cannot prove that a component-only parent
                # of the same name refers to that specific Google place —
                # a later same-name second place (Georgia the country)
                # would misparent under the first one's root. Reuse a
                # coordless root when one exists (safe shared anchor);
                # otherwise fall through to inserting a fresh coordless
                # anchor rather than silently attaching under whichever
                # place-bearing row happens to have the lower id.
                candidates = self.conn.execute(
                    "SELECT id, type, place_id FROM keywords "
                    "WHERE name = ? COLLATE NOCASE AND parent_id IS NULL "
                    "  AND type IN ('location', 'taxonomy') "
                    "ORDER BY "
                    "  CASE WHEN type = 'location' THEN 0 ELSE 1 END, "
                    "  CASE WHEN place_id IS NULL THEN 0 ELSE 1 END, "
                    "  (name = ?) DESC, id",
                    (name, name),
                ).fetchall()
                existing = None
                if candidates:
                    top = candidates[0]
                    if top["place_id"] is None:
                        existing = top
            else:
                # Case-insensitive, like ``add_keyword``: "paris" must
                # reuse the "Paris" row rather than start a second place.
                existing = self.conn.execute(
                    "SELECT id, type FROM keywords "
                    "WHERE name = ? COLLATE NOCASE AND parent_id IS NULL "
                    "  AND type = 'location' AND place_id IS NULL "
                    "ORDER BY (name = ?) DESC, id LIMIT 1",
                    (name, name),
                ).fetchone()
        else:
            existing = self.conn.execute(
                "SELECT id, type FROM keywords "
                "WHERE name = ? COLLATE NOCASE AND parent_id = ? "
                "  AND type = 'location' "
                + ("" if reuse_location_component else "AND place_id IS NULL ")
                + "ORDER BY (name = ?) DESC, id LIMIT 1",
                (name, parent_id, name),
            ).fetchone()
        return existing

    def _insert_coordless_location(
        self, name, parent_id, latitude, longitude, reuse_location_component,
    ):
        """Insert a location row with no place id, reusing a safe clash."""
        try:
            cur = self.conn.execute(
                "INSERT INTO keywords "
                "(name, parent_id, type, place_id, latitude, longitude) "
                "VALUES (?, ?, 'location', NULL, ?, ?)",
                (name, parent_id, latitude, longitude),
            )
            return cur.lastrowid
        except sqlite3.IntegrityError as integrity_err:
            # UNIQUE(name, parent_id) violated by a row our type-filtered
            # SELECT didn't see. Find out what's actually there.
            if parent_id is None:
                clash = self.conn.execute(
                    "SELECT id, type, place_id FROM keywords "
                    "WHERE name = ? AND parent_id IS NULL",
                    (name,),
                ).fetchone()
            else:
                clash = self.conn.execute(
                    "SELECT id, type, place_id FROM keywords "
                    "WHERE name = ? AND parent_id = ?",
                    (name, parent_id),
                ).fetchone()
            if clash is None:
                # Should be unreachable — re-raise the original error
                # rather than swallow it.
                raise
            if (
                clash["type"] == "location"
                and (
                    clash["place_id"] is None
                    or reuse_location_component
                )
            ):
                # Defensive: our narrow SELECT missed it (shouldn't happen,
                # but reusing it is safe and idempotent).
                return clash["id"]
            if self._locations().restore_misclassified_ancestor(
                clash["id"],
                allow_leaf=reuse_location_component,
            ):
                # Older taxonomy marking could retype an administrative
                # location node such as United States -> California even
                # though location children still hung below it. Reuse the
                # repaired node instead of making every later Google-place
                # assignment fail on the stale type.
                return clash["id"]
            raise RuntimeError(
                f"keyword '{name}' (parent_id={parent_id}) exists with "
                f"type={clash['type']!r}, can't reuse for location chain"
            ) from integrity_err

    def upsert_one_keyword(
        self, name, parent_id, place_id=None, latitude=None, longitude=None,
        reuse_location_component=False,
    ):
        """Insert-or-fetch a single ``type='location'`` keyword row.

        Two dedupe modes:

        * ``place_id`` is given: dedupe on the partial unique index over
          ``place_id``. If a row with that ``place_id`` already exists, update
          its name/parent/coords (the user just re-picked the same Google
          place) and return its id.
        * ``place_id`` is ``None``: dedupe on ``(name, parent_id)`` among rows
          whose ``place_id`` is also NULL. SELECT-then-INSERT (rather than
          ``INSERT OR IGNORE``) so we never collide a coordless parent row
          with a place_id-bearing leaf that happens to share a name+parent.
        * ``reuse_location_component`` is true only for administrative address
          components. In that case, a matching location hierarchy row can be
          reused even if it already carries a place id. A coordless matching
          row can also absorb the selected administrative place's id and
          coordinates instead of creating a suffixed duplicate.

        Cross-type collision handling: the table-level ``UNIQUE(name,
        parent_id)`` constraint doesn't filter by ``type``, so a pre-existing
        keyword of a *different* type with the same ``(name, parent_id)`` can
        cause our INSERT to raise ``sqlite3.IntegrityError``. Rather than
        silently merging into an unrelated keyword (which would corrupt the
        user's existing tags), we catch that error, re-SELECT to confirm
        what's actually there, and raise a descriptive ``RuntimeError``. If
        the existing row turns out to be a coordless ``type='location'``
        row that our narrow SELECT somehow missed, we defensively return its
        id.
        """
        name = normalize_keyword_display(name)
        if not name:
            raise ValueError("keyword name is empty after normalization")
        if place_id is not None:
            return self._upsert_place_keyword(
                name, parent_id, place_id, latitude, longitude,
                reuse_location_component,
            )

        existing = self._find_coordless_location(
            name, parent_id, reuse_location_component,
        )
        if existing:
            if existing["type"] == "location":
                return existing["id"]
            if self._locations().restore_misclassified_ancestor(
                existing["id"],
                allow_leaf=reuse_location_component,
            ):
                return existing["id"]

        return self._insert_coordless_location(
            name, parent_id, latitude, longitude, reuse_location_component,
        )

    def _accept_target_row(
        self, ws, photo_id, this_pred_id, kid, species, replace_species,
        replace_taxonomy, curation_moves,
    ):
        """Accept one target row and tag its photo; return its
        ``affected`` entry, or ``None`` when there is nothing to
        record (see ``_affected_entry``).

        Curation moves for replaced species are gathered into
        ``curation_moves`` (``{source_name: [(photo_id, ws), ...]}``)
        rather than applied here, so ``accept_prediction`` can move the
        whole group at once and keep comparisons between its members."""
        # Every accepted row resolves its own detection's losers,
        # including the entry row. Doing it here rather than up front
        # is what keeps an out-of-scope entry row untouched.
        _reject_detection_alternatives(self.conn, ws, this_pred_id)
        PredictionRepository(self.conn, self._resolve_workspace_id).update_status(
            this_pred_id, "accepted",
        )
        old_species = []
        already_has_species = photo_id in PhotoSpeciesRepository(self.conn, self._resolve_workspace_id).get_photos_with_equivalent_species(
            [photo_id], kid
        )
        if replace_species:
            old_species = _strip_replaced_species(
                self.conn, ws, photo_id, this_pred_id, kid, species,
                replace_taxonomy,
                effective_config=self.effective_config,
                remove_pending_changes=self._pending_changes().cancel,
                queue_change=self._pending_changes().queue,
                species_root_name_for_taxon=KeywordTaxonRepository(self.conn).species_root_name_for_taxon,
                rename_photo_preferences_species=(
                    lambda source_name, _species, pairs:
                    curation_moves.setdefault(source_name, []).extend(pairs)
                ),
            )
        changed_tag = not already_has_species
        if changed_tag:
            self.tag(
                photo_id, kid, source="manual",
            )
            self._pending_changes().queue(photo_id, "keyword_add", species)
        return _affected_entry(
            photo_id, this_pred_id, old_species, changed_tag,
            replace_species,
        )

    def prediction_acceptance_plan(self, prediction_id, limited_photo_ids=None, limited_pred_ids=None):
        """Resolve the proposed species and burst members without making a decision."""
        ws = self.workspace_id
        pred = _fetch_entry_prediction(self.conn, ws, prediction_id)
        if not pred:
            return None
        from species_identity import SpeciesResolver
        identity = SpeciesResolver(db=TaxonCatalog(self.conn)).consensus(pred)
        has_explicit_evidence, source_taxon_id = _explicit_source_taxon(
            pred, identity,
        )

        species = _species_label_to_accept(
            pred, identity, has_explicit_evidence, source_taxon_id,
        )
        targets = _acceptance_targets(
            self.conn, ws, pred, prediction_id,
            limited_photo_ids, limited_pred_ids,
            DECIDED_PREDICTION_STATUSES,
        )
        return species, identity, source_taxon_id, targets

    def accept_prediction(
        self,
        prediction_id,
        replace_species=False,
        photo_ids=None,
        prediction_ids=None,
        species_taxonomy=...,
    ):
        """Accept a prediction: mark as accepted and add species keyword.

        If the prediction belongs to a group, derives the consensus species
        from the individual votes and applies that to all photos.

        When ``replace_species`` is True, every photo that receives the new
        keyword first has its existing species/taxonomy keywords removed, so
        grouped photos are replaced consistently rather than accumulating both
        the old and new species tags. Each entry in the returned ``affected``
        list carries the ``old_species`` names that were stripped from that
        photo (empty when ``replace_species`` is False).

        Replacement requires explicit ``species_taxonomy`` (None opts out).
        ``photo_ids`` limits a grouped accept to matching group members;
        ``prediction_ids`` is the stricter, row-level form of the same limit.
        Independently of either, group expansion only ever *discovers*
        undecided rows (see ``_acceptance_targets``). Both limits are settled
        before the first write, so a call whose scope excludes every
        candidate row is a true no-op: it returns
        ``accepted_prediction_ids: []`` with ``keyword_id`` set to the
        existing keyword for the resolved species (``None`` when no such
        keyword exists yet).

        The returned ``accepted_prediction_ids`` lists every prediction row
        this call marked accepted, so a caller looping over a submitted batch
        can skip rows a previous grouped accept already covered instead of
        re-accepting them into duplicate history items.

        ``species_key`` is the resolved consensus identity, independent of
        the particular keyword alias used to tag the photos. Batch callers
        compare this key and record each result's actual ``keyword_id`` for
        undo/redo rather than requiring equivalent aliases to share an ID.

        Does not commit: the caller's unit of work (the prediction-decision
        lock) makes the accept atomic.
        """
        ws = self.workspace_id
        limited_photo_ids = _int_id_set(photo_ids)
        limited_pred_ids = _int_id_set(prediction_ids)
        replace_taxonomy = _replacement_taxonomy(replace_species, species_taxonomy)
        plan = self.prediction_acceptance_plan(prediction_id, limited_photo_ids, limited_pred_ids)
        if plan is None:
            return None
        species, identity, source_taxon_id, targets = plan
        if not targets:
            return _out_of_scope_result(self.conn, species, identity)

        PredictionRepository(self.conn, self._resolve_workspace_id).require_identifiable_subjects([pred_id for _, pred_id in targets])
        source_args = {"source_taxon_id": source_taxon_id} if source_taxon_id is not None else {}
        kid = KeywordRepository(self.conn, self._resolve_workspace_id).add(
            species, is_species=True, **source_args,
        )
        species = _stored_keyword_name(self.conn, kid, species)
        # list of {"photo_id", "prediction_id", "old_species"}
        affected = []
        # Every row flipped to accepted, even status-only accepts with no
        # ``affected`` entry, so batch callers can skip rows already covered.
        accepted_pred_ids = []
        # {old species name: [(photo_id, ws), ...]} over every target, so a
        # comparison between two group members moves with them together.
        curation_moves = {}

        for target_photo_id, target_pred_id in targets:
            accepted_pred_ids.append(target_pred_id)
            entry = self._accept_target_row(
                ws, target_photo_id, target_pred_id, kid, species,
                replace_species, replace_taxonomy, curation_moves,
            )
            if entry is not None:
                affected.append(entry)

        _move_curation_preferences(
            self._species_curation().rename_photo_preferences,
            curation_moves, species,
        )
        return _accepted_result(
            species, identity, kid, affected, accepted_pred_ids, targets,
        )


# ``accept_prediction``'s steps. Each takes the connection and the bound
# façade methods it calls explicitly. (Private repository methods called
# through ``self`` would work too; what the structural tests forbid is a
# ``self.<name>`` call to a method ``Database`` delegates to, and handing the
# repository's bare ``self`` to a helper.)


def _move_curation_preferences(rename_photo_preferences, curation_moves, species):
    """Move each replaced species' photo preferences onto ``species``."""
    for source_name, pairs in curation_moves.items():
        rename_photo_preferences(
            source_name, species, list(dict.fromkeys(pairs)),
        )


def _accepted_result(species, identity, kid, affected, accepted_pred_ids, targets):
    """``accept_prediction``'s return value once its writes are done."""
    return {
        "species": species,
        "species_key": identity.key,
        "keyword_id": kid,
        "affected": affected,
        "accepted_prediction_ids": accepted_pred_ids,
        "photo_ids": list(dict.fromkeys(
            photo_id for photo_id, _pred_id in targets
        )),
    }


def _int_id_set(ids):
    """``ids`` as a set of ints, or ``None`` when no limit was given."""
    if ids is None:
        return None
    return {int(pid) for pid in ids}


def _replacement_taxonomy(replace_species, species_taxonomy):
    """``(taxonomy, compare_prediction_to_keywords)`` for a replace-species accept.

    With a loaded taxonomy (the caller's ``load_local_taxonomy()``),
    replace_species also protects keywords a neighbouring subject's
    prediction supports as broader/same/narrower; ``(None, None)`` protects
    exact-name keywords only.
    """
    if replace_species and species_taxonomy is Ellipsis:
        raise ValueError(
            "replace_species requires species_taxonomy; pass a loaded taxonomy "
            "or explicitly pass None for exact-name protection only"
        )
    if replace_species and species_taxonomy is not None:
        return species_taxonomy, compare_prediction_to_keywords
    return None, None


def _fetch_entry_prediction(conn, ws, prediction_id):
    """The prediction row the caller named, with its review group and photo."""
    return conn.execute(
        f"""SELECT pr.*,
                  pr.classifier_model AS model,
                  pr_rev.group_id AS group_id,
                  pr_rev.individual AS individual,
                  d.photo_id
           FROM predictions pr
           JOIN detections d ON d.id = pr.detection_id
           {prediction_review_join('pr')}
           WHERE pr.id = ?""",
        (ws, prediction_id),
    ).fetchone()


def _explicit_source_taxon(pred, identity):
    """Return ``(has_explicit_evidence, source_taxon_id)`` for the accept.

    A pure name lookup can flag a same-name keyword the async
    ``mark_species_keywords`` pass has not linked yet. Routing the
    accept through ``add_source_species`` on that inferred
    id refuses to reuse the unlinked row and mints a suffixed
    duplicate; only explicit prediction evidence (a stored
    ``source_taxon_id`` or a native tol/iNat scientific name)
    earns that source-specific path.
    """
    native_scientific = pred["scientific_name"] if (
        pred["labels_fingerprint"] == "tol" or pred["model"].startswith("iNat")
    ) else None
    has_explicit_evidence = pred["source_taxon_id"] is not None or bool(native_scientific)
    source_taxon_id = identity.taxon_id if has_explicit_evidence else None
    return has_explicit_evidence, source_taxon_id


def _species_label_to_accept(pred, identity, has_explicit_evidence, source_taxon_id):
    """The species name the accept tags, before ``add_keyword`` normalizes it."""
    if has_explicit_evidence:
        species = identity.display_name if source_taxon_id else (identity.scientific_name or identity.display_name)
    else:
        # Preserve the raw label (or burst winner) for legacy
        # predictions: ``add_keyword``'s name-based dedup will
        # reuse an existing same-name keyword, even one
        # ``mark_species_keywords`` has not linked yet, without
        # introducing a suffixed duplicate.
        species = pred["species"]
        if pred["group_id"] and pred["individual"]:
            try:
                votes = json.loads(pred["individual"])
                if isinstance(votes, dict) and votes:
                    species = max(votes, key=lambda sp: votes[sp])
            except (TypeError, ValueError):
                pass
    return species


def _acceptance_targets(
    conn, ws, pred, prediction_id, limited_photo_ids, limited_pred_ids,
    decided_statuses,
):
    """The ``(photo_id, prediction_id)`` rows this accept will act on.

    Settle scope before the first write.

    ``limited_photo_ids`` / ``limited_pred_ids`` exist to make this
    call a no-op outside the caller's submitted scope, so *every*
    mutation — sibling rejection, keyword creation, status flips —
    has to sit behind that decision rather than beside it. This
    method used to reject the entry row's alternatives up front,
    which silently resolved rows the caller never submitted while
    the return value truthfully reported no accepts. The row set is
    therefore computed from reads only; nothing writes until it is
    non-empty.

    ``limited_photo_ids`` (the caller's ``photo_ids``) lets callers apply a
    grouped accept to a filtered subset without changing hidden photos.
    ``limited_pred_ids`` (``prediction_ids``) is the stricter form of the
    same limit, for callers that already know the exact prediction rows
    they are acting on: the grouped accept touches only those rows. Prefer
    it over ``photo_ids`` whenever the caller has a submitted id list. A
    photo is not a unique key for a prediction — one photo can carry
    several rows in the same burst group (one per classifier model, or per
    detection) — so a photo-id limit lets a grouped accept reach a row on
    an allowed photo that the caller never submitted. ``photo_ids``
    remains for callers whose intent really is "these photos" (highlight
    confirm, accept subject), where the row set is chosen by this method.

    Independently of either limit, group expansion only ever *discovers*
    undecided rows: a group member already ``accepted`` or ``rejected`` is
    left alone unless the caller named it (as the entry row, or in
    ``prediction_ids``). Accepting one burst member must not resurrect a
    sibling the user rejected in Review, nor re-flip a long-accepted one
    into a history item whose "previous" status never happened.
    """
    # If grouped, accept every prediction in the group (in this
    # workspace) that survives the caller's scope.
    if pred["group_id"]:
        group_preds = conn.execute(
            f"""SELECT pr.id, d.photo_id, pr_rev.status AS status
               FROM predictions pr
               {prediction_review_join('pr', required=True)}
               JOIN detections d ON d.id = pr.detection_id
               JOIN photos ph ON ph.id = d.photo_id
               JOIN photo_workspace_visibility wf
                 ON wf.photo_id = ph.id AND wf.workspace_id = ?
               WHERE pr_rev.group_id = ? AND pr.classifier_model = ?""",
            (ws, ws, pred["group_id"], pred["model"]),
        ).fetchall()
        return [
            (gp["photo_id"], gp["id"])
            for gp in group_preds
            if _in_caller_scope(
                gp["photo_id"], gp["id"], limited_photo_ids, limited_pred_ids,
            )
            and _expansion_may_discover(
                gp["id"], gp["status"], prediction_id, limited_pred_ids,
                decided_statuses,
            )
        ]
    if _in_caller_scope(
        pred["photo_id"], prediction_id, limited_photo_ids, limited_pred_ids,
    ):
        return [(pred["photo_id"], prediction_id)]
    return []


def _in_caller_scope(photo_id, this_pred_id, limited_photo_ids, limited_pred_ids):
    """Does the row pass both of the caller's limits?"""
    photo_allowed = (
        limited_photo_ids is None
        or photo_id in limited_photo_ids
    )
    # The row-level limit, checked independently: a group
    # member's photo being in scope does not make every row
    # that member carries in scope.
    row_allowed = (
        limited_pred_ids is None
        or this_pred_id in limited_pred_ids
    )
    return photo_allowed and row_allowed


def _expansion_may_discover(
    this_pred_id, status, prediction_id, limited_pred_ids, decided_statuses,
):
    """May group expansion *discover* this row?

    Group expansion reaches rows the caller never named — that is
    its whole point — so it must not reach rows whose decision is
    already made. Without this, accepting one burst member from
    Review re-accepts a sibling the user explicitly rejected
    earlier (tagging that photo with the species it was denied)
    and re-flips long-accepted siblings, whose "previous" status
    in the resulting history item is then a fiction: undo would
    knock them back to pending. ``reviewed`` is treated the same
    as ``accepted`` / ``rejected`` here: the user marked the row
    reviewed to say "I looked and chose not to act", and
    expanding a group into it would silently flip that decision
    to ``accepted`` without any audit trail describing the
    overwrite.

    Rows the caller *named* are exempt, because then the caller,
    not the expansion, chose them: the entry row itself, and any
    row listed in ``limited_pred_ids``. ``batch-accept`` never
    lists a decided row (``_decided_prediction_ids`` filters them
    out first), so in practice this only ever exempts a row a
    route was pointed at directly.
    """
    if this_pred_id == prediction_id:
        return True
    if (
        limited_pred_ids is not None
        and this_pred_id in limited_pred_ids
    ):
        return True
    return status not in decided_statuses


def _out_of_scope_result(conn, species, identity):
    """The no-op result for an accept whose scope excludes every row.

    Nothing this caller submitted is acceptable here, so leave
    the database exactly as it was and report no changes.
    ``add_keyword`` is a write too (it creates the species row),
    so it also waits behind the scope decision; the read-only
    lookup keeps ``keyword_id``/``species`` meaningful for
    callers reconciling one batch's species without inventing a
    keyword for an accept that never happened.
    """
    display = normalize_keyword_display(species)
    existing = conn.execute(
        """SELECT id, name FROM keywords
           WHERE name = ? COLLATE NOCASE
           ORDER BY id LIMIT 1""",
        (display,),
    ).fetchone()
    return {
        "species": existing["name"] if existing else display,
        "species_key": identity.key,
        "keyword_id": existing["id"] if existing else None,
        "affected": [],
        "accepted_prediction_ids": [],
        "photo_ids": [],
    }


def _stored_keyword_name(conn, kid, species):
    """The stored spelling of the keyword the accept tags with.

    Re-read the stored keyword name so the queued sidecar changes,
    curation renames, and returned history payload all reflect the
    row actually tagged. add_keyword normalizes punctuation and
    applies the species casing convention, so the stored spelling
    can differ from the raw prediction label; using the raw value
    downstream would queue pending add/remove pairs that no longer
    cancel and write the un-normalized label to XMP.
    """
    stored = conn.execute(
        "SELECT name FROM keywords WHERE id = ?", (kid,)
    ).fetchone()
    if stored and stored["name"]:
        species = stored["name"]
    return species


def _reject_detection_alternatives(conn, ws, this_pred_id):
    """Resolve the losing rows on one accepted row's detection.

    Rejects siblings for the same
    (detection, classifier_model, labels_fingerprint) in this
    workspace (covers both accepting an alternative and accepting the
    top-1). Scoping by fingerprint is critical — without it, accepting
    a prediction from a new label set would mark old label-set rows as
    rejected, silently rewriting review state for unrelated
    fingerprints. Review state is library-scoped, so we upsert each
    row rather than UPDATE the base predictions table.

    Run per accepted row, and only for rows this call accepts: a
    grouped accept decides every member's detection, so leaving the
    other members' alternatives at 'alternative' would keep photos in
    Review's queue that this call already settled — and would make it
    unsafe for a batch caller to skip a submitted row that a grouped
    accept covered. Equally, a row the caller's scope excludes must
    not have its alternatives resolved, so this never runs for the
    entry row before scope is settled.
    """
    row = conn.execute(
        """SELECT detection_id, classifier_model, labels_fingerprint
           FROM predictions WHERE id = ?""",
        (this_pred_id,),
    ).fetchone()
    if row is None:
        return
    sibs = conn.execute(
        f"""SELECT pr.id FROM predictions pr
           {prediction_review_join('pr')}
           WHERE pr.detection_id = ?
             AND pr.classifier_model = ?
             AND pr.labels_fingerprint = ?
             AND pr.id != ?
             AND {prediction_review_status()} IN ('pending', 'alternative')""",
        (ws, row["detection_id"], row["classifier_model"],
         row["labels_fingerprint"], this_pred_id),
    ).fetchall()
    for s in sibs:
        conn.execute(
            """INSERT INTO prediction_review
                 (prediction_id, workspace_id, status, reviewed_at)
               VALUES (?, ?, 'rejected', datetime('now'))
               ON CONFLICT(prediction_id, workspace_id)
               DO UPDATE SET status = 'rejected',
                             reviewed_at = datetime('now')""",
            (s["id"], ws),
        )


def _strip_replaced_species(
    conn, ws, photo_id, this_pred_id, kid, species, replace_taxonomy, *,
    effective_config, remove_pending_changes, queue_change,
    species_root_name_for_taxon, rename_photo_preferences_species,
):
    """Strip the photo's stale species keywords for ``replace_species``.

    Removes every species/taxonomy keyword on the photo that is neither the
    target species nor held by another subject on the photo (see
    ``_species_rows_to_replace``), queues the matching sidecar removals, and
    migrates curated species state onto the new species. Returns the names
    of the stripped rows (``old_species``).
    """
    to_remove = _species_rows_to_replace(
        conn, ws, photo_id, this_pred_id, kid, replace_taxonomy,
        effective_config=effective_config,
    )
    old_species = [row["name"] for row in to_remove]
    for row in to_remove:
        protect_confirmations(conn, row["id"], photo_id)
        conn.execute(
            """DELETE FROM photo_keywords
               WHERE photo_id = ? AND keyword_id = ?""",
            (photo_id, row["id"]),
        )
    _queue_replaced_species_removals(
        photo_id, old_species, species,
        remove_pending_changes=remove_pending_changes,
        queue_change=queue_change,
    )
    _migrate_replaced_species_curation(
        ws, photo_id, to_remove, species,
        species_root_name_for_taxon=species_root_name_for_taxon,
        rename_photo_preferences_species=rename_photo_preferences_species,
    )
    return old_species


def _species_rows_to_replace(
    conn, ws, photo_id, this_pred_id, kid, replace_taxonomy, *,
    effective_config,
):
    """The photo's species keyword rows a replace should strip.

    Replace corrects *this subject's* identity, so it must
    not strip a species that belongs to a different detection
    (another subject) on the same photo. Any species named by
    a live prediction on another box is protected; without
    this, correcting the teal's ID wiped the American Wigeon
    confirmed on the neighbouring box. On a single-detection
    photo no box is protected, so every species keyword is
    replaced exactly as before.
    """
    neighbour_species = _live_neighbour_species(
        conn, ws, photo_id, this_pred_id,
        effective_config=effective_config,
    )
    protected = {
        keyword_match_key(s) for s in neighbour_species
    }
    existing = conn.execute(
        """SELECT k.id, k.name, k.taxon_id
           FROM photo_keywords pk
           JOIN keywords k ON k.id = pk.keyword_id
           LEFT JOIN taxa t ON t.id = k.taxon_id
           WHERE pk.photo_id = ?
             AND (k.is_species = 1 OR k.type = 'taxonomy')
             AND (t.rank = 'species' OR t.rank IS NULL)""",
        (photo_id,),
    ).fetchall()
    _is_target_species = _target_species_matcher(conn, kid)
    return [
        row for row in existing
        if not _is_target_species(row)
        and keyword_match_key(row["name"]) not in protected
        and not _supported_by_neighbour_taxonomy(
            row["name"], neighbour_species, replace_taxonomy,
        )
    ]


def _live_neighbour_species(conn, ws, photo_id, this_pred_id, *, effective_config):
    """Species named by live predictions on the photo's *other* detections.

    Mirror Compare's visibility filter when picking which
    neighbouring predictions may protect a species keyword:
      * skip 'alternative' rows (Compare drops them at
        web/predictions.py's api_predictions_compare, alongside
        'rejected');
      * skip detections below the library's effective
        detector_confidence — Compare marks those "dormant"
        and excludes their subjects entirely.
    Without this, a below-threshold neighbour or an
    alternative row on a real neighbour would keep an
    already-stale species keyword on the photo — replace
    would leave it in place and never queue a
    keyword_remove, so the sidecar would still list the
    dead species.
    """
    this_det = conn.execute(
        "SELECT detection_id FROM predictions WHERE id = ?",
        (this_pred_id,),
    ).fetchone()
    this_det_id = this_det["detection_id"] if this_det else None
    _det_threshold = config_value(effective_config(), "detector_confidence")
    # Restrict to the latest labels_fingerprint per
    # (detection, classifier_model) — mirrors get_predictions
    # and the review/summary paths so stale rows from a prior
    # label set on a re-classified neighbouring detection do
    # not spuriously protect an obsolete species keyword.
    # Fold both sides through keyword_match_key so a raw
    # prediction species like `‘apapane` matches the stored
    # keyword `apapane` (add_keyword normalizes on write, so
    # a lower(trim(species)) SQL fold would otherwise miss
    # the still-live neighbour and queue its removal).
    return [
        row["species"] for row in conn.execute(
            f"""SELECT DISTINCT pr.species AS species
               FROM predictions pr
               JOIN detections d ON d.id = pr.detection_id
               {prediction_review_join('pr')}
               WHERE d.photo_id = ?
                 AND pr.detection_id IS NOT ?
                 AND {prediction_review_status()}
                     NOT IN ('rejected', 'alternative')
                 AND {retained_region_sql('d')}
                 AND pr.labels_fingerprint = (
                     SELECT pr2.labels_fingerprint
                     FROM predictions pr2
                     WHERE pr2.detection_id = pr.detection_id
                       AND pr2.classifier_model
                           = pr.classifier_model
                     ORDER BY pr2.created_at DESC, pr2.id DESC
                     LIMIT 1
                 )""",
            (ws, photo_id, this_det_id, _det_threshold),
        ).fetchall()
        if row["species"]
    ]


def _target_species_matcher(conn, kid):
    """Return a predicate: is this keyword row the target species ``kid``?

    Mirror get_photos_with_equivalent_species: when another
    taxonomy/species keyword row shares the target's match
    key but points at a different taxon (e.g. legacy
    ``Robin`` alongside taxonomy ``robin``), the unlinked
    same-key row on the photo is ambiguous — it could be
    either species. Treating it as the target here would
    exclude it from ``to_remove``, so Replace Keywords
    would leave the wrong species attached while adding
    the correct one. Detect the homonym conflict once and
    gate the NULL-taxon fallback below.

    The same guard applies when the *target* is unlinked:
    a linked same-key row is a distinct species that must
    not be folded into the unlinked target, or Replace
    Keywords would exclude the linked homonym from
    ``to_remove`` and leave the wrong species attached.
    """
    target_row = conn.execute(
        "SELECT name, taxon_id FROM keywords WHERE id = ?",
        (kid,),
    ).fetchone()
    _target_key = keyword_match_key(target_row["name"])
    _target_homonym_conflict = False
    if target_row["taxon_id"] is not None:
        for _hrow in conn.execute(
            """SELECT name FROM keywords
               WHERE (is_species = 1 OR type = 'taxonomy')
                 AND taxon_id IS NOT NULL
                 AND taxon_id != ?""",
            (target_row["taxon_id"],),
        ).fetchall():
            if keyword_match_key(_hrow["name"]) == _target_key:
                _target_homonym_conflict = True
                break
    else:
        for _hrow in conn.execute(
            """SELECT name FROM keywords
               WHERE (is_species = 1 OR type = 'taxonomy')
                 AND taxon_id IS NOT NULL
                 AND id != ?""",
            (kid,),
        ).fetchall():
            if keyword_match_key(_hrow["name"]) == _target_key:
                _target_homonym_conflict = True
                break

    def _is_target_species(row):
        if target_row["taxon_id"] is not None:
            if row["taxon_id"] == target_row["taxon_id"]:
                return True
            return (
                row["taxon_id"] is None
                and not _target_homonym_conflict
                and keyword_match_key(row["name"])
                == _target_key
            )
        # Unlinked target: when a distinct linked row shares
        # this match key, only the exact target keyword row
        # is safe to treat as equivalent.
        if _target_homonym_conflict:
            return row["id"] == kid
        return (
            keyword_match_key(row["name"]) == _target_key
        )

    return _is_target_species


def _supported_by_neighbour_taxonomy(kw_name, neighbour_species, replace_taxonomy):
    """Does a neighbouring subject's prediction support this keyword?

    Compare treats a neighbouring subject's prediction as
    supporting an existing keyword under the taxonomy —
    match (same taxon), refinement (existing is broader
    than the prediction), broader (existing is more
    specific than the prediction). See compare.py's
    compare_prediction_to_keywords and the "keyword
    support" counters in templates/id_conflicts.html. Without
    this, a photo tagged with a broader ancestor keyword
    (e.g. Anatidae) that is only "held down" by a
    neighbour's American Wigeon prediction is stripped
    when a different box is replaced, and its curation
    (highlights, representatives) gets migrated onto the
    new species — the wrong subject. With no taxonomy
    available the check quietly no-ops and we fall back
    to exact-text protection, matching prior behaviour.
    """
    _replace_taxonomy, _compare_pred_to_kws = replace_taxonomy
    if not _replace_taxonomy or not neighbour_species:
        return False
    if _compare_pred_to_kws is None:
        return False
    for pred_species in neighbour_species:
        cmp_result = _compare_pred_to_kws(
            pred_species, [kw_name], _replace_taxonomy,
        )
        if cmp_result["category"] in (
            "match", "refinement", "broader",
        ):
            return True
    return False


def _queue_replaced_species_removals(
    photo_id, old_species, species, *, remove_pending_changes, queue_change,
):
    """Queue a sidecar ``keyword_remove`` for each stripped species.

    The DB rows are gone, but sync_to_xmp only strips a
    keyword from the sidecar when a matching keyword_remove
    pending change exists. Queue one per removed species so a
    "replace" actually clears the stale tags downstream. A
    still-pending add for the same keyword cancels out
    instead of stacking (mirrors queue_keyword_remove).
    """
    new_species_lower = species.lower()
    for old_name in old_species:
        if old_name.lower() == new_species_lower:
            continue
        cancelled = remove_pending_changes(
            photo_id, "keyword_add", old_name,
        )
        if cancelled == 0:
            queue_change(
                photo_id, "keyword_remove", old_name,
            )


def _migrate_replaced_species_curation(
    ws, photo_id, to_remove, species, *, species_root_name_for_taxon,
    rename_photo_preferences_species,
):
    """Move the photo's curated species state onto the new species.

    Migrate the photo's highlights alongside the replaced species tag.
    Without this, a photo highlighted under the old species keeps rows in
    species_representatives / photo_preferences under a name it no longer
    carries, so it stops driving Highlights and Life List for the new
    species. Mirrors the migration in api_highlights_relabel.
    """
    curation_sources = _curation_source_names(
        to_remove, species_root_name_for_taxon,
    )
    for source_name in curation_sources:
        rename_photo_preferences_species(
            source_name, species, [(photo_id, ws)],
        )


def _curation_source_names(to_remove, species_root_name_for_taxon):
    """Every exact species name curation rows for the stripped rows may use.

    Curation is canonicalized on write, so when
    the retired duplicate-species repair detached the
    root ``Verdin`` and leaves a hierarchy alias like
    ``Desert Verdin`` attached, existing highlights and
    representatives remain keyed on the canonical root
    ``Verdin``. Renaming only from the raw removed row
    name (the alias) would miss those rows and strand
    the curation under the old species. Look up the
    canonical root spelling for each removed row's
    taxon and rename from both source names so either
    layout migrates. Sidecar removes still use
    the raw ``old_name`` because the XMP file carries
    the alias, not the root spelling.
    Dedupe by exact source name. Both Python's
    ``str.lower()`` and the ASCII-fold ``keyword_match_key``
    collapse intentionally distinct rows: ``str.lower()``
    folds non-ASCII case (``"Éclair".lower() == "éclair"``),
    and ``keyword_match_key`` folds ASCII case-variant
    homonyms like legacy ``Robin`` vs taxonomy ``robin``
    that ``add_keyword`` deliberately keeps as separate
    rows. Either fold would drop the second distinct
    removed row's spelling from the curation rename source
    list, leaving highlights / representatives keyed on it
    stranded under a species the photo no longer carries.
    Curation rows are keyed by the exact stored species
    name, so exact-string dedup preserves every distinct
    source without renaming the same source twice.
    """
    curation_sources = []
    seen_sources = set()
    for row in to_remove:
        for candidate in (row["name"], species_root_name_for_taxon(row["taxon_id"])):
            if not candidate or candidate in seen_sources:
                continue
            seen_sources.add(candidate)
            curation_sources.append(candidate)
    return curation_sources


def _affected_entry(photo_id, this_pred_id, old_species, changed_tag, replace_species):
    """The ``affected`` entry for one accepted row, or ``None``.

    Record every mutation, and — for regular accepts — also
    record status-only no-ops so the prediction-status flip
    is auditable and undoable. Three cases feed ``affected``:
      * ``changed_tag`` — the target species tag was newly
        added and undo must untag it;
      * ``old_species`` — replace_species stripped stale
        species rows and undo must retag them;
      * neither, with ``replace_species=False`` — the photo
        already carried the target via an equivalent
        hierarchical/root row so nothing was tagged or
        untagged, but ``update_prediction_status`` still
        flipped this prediction to ``accepted``. The accept
        API records ``prediction_accept`` history from
        ``affected`` alone, so without this branch the
        status change would be silently non-auditable and
        undo could not restore ``pending`` on the accepted
        prediction (or its siblings). ``changed_tag=False``
        with empty ``old_species`` marks the entry as
        status-only so ``_apply_undo`` / ``_apply_redo``
        skip tag mutations while still reversing the review
        state.
    Replacement omits unchanged tags from this list. Its history captures
    every targeted photo independently so status-only changes still replay.
    """
    if changed_tag or old_species:
        return {
            "photo_id": photo_id,
            "prediction_id": this_pred_id,
            "old_species": old_species,
            "changed_tag": changed_tag,
        }
    if not replace_species:
        return {
            "photo_id": photo_id,
            "prediction_id": this_pred_id,
            "old_species": [],
            "changed_tag": False,
        }
    return None
