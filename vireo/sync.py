"""Sync engine: reconcile database and XMP sidecars."""

import json
import logging
import os
import time
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass, field

from db import KEYWORD_SOURCE_UNKNOWN
from keyword_identity import (
    drop_parent_keywords,
    drop_stale_vireo_location_keywords,
    filter_removed_import_aliases,
    keyword_paths,
    path_key,
    resolve_import_path,
    resolve_merge_target,
    validate_import_locations,
)
from keyword_normalization import keyword_match_key, normalize_keyword_display
from services import keyword_tagging, moves_merge, pending_changes, photo_locations
from sidecar_identity import missing_sidecar_identity
from xmp import SidecarEditor, read_keyword_snapshot

log = logging.getLogger(__name__)

# Publishing a sidecar is network-latency bound -- temp-file create, fsync,
# ACL and xattr copy, rename -- not CPU bound, so writes to different files
# overlap almost perfectly. Eight keeps a NAS busy without flooding an SMB
# connection's request queue, and the GIL is released for every one of those
# syscalls.
_SYNC_MAX_WORKERS = 8

# Bound replay after interruption without a SQLite commit for every sidecar.
# Check elapsed time at completed group boundaries, so a stalled write never
# gets acknowledged. The row limit also bounds batches on fast local storage.
_SYNC_CHECKPOINT_SECONDS = 5.0
_SYNC_CHECKPOINT_CHANGES = 500


def _resolve_xmp_paths(db, photo_ids, folder_paths=None):
    """Map photo ids to sidecar paths with two queries instead of 2N.

    Resolving one photo at a time ran the recursive folder-tree CTE and a
    full photo-detail SELECT per photo; ``sync_from_xmp`` already hoists the
    folder map. Photos whose row no longer exists are absent from the result,
    which is how the caller detects them. Photos outside the library folder
    map fail the accessibility check unless a more specific path applies.

    A pending NAS transfer passes ``folder_paths`` for the catalog, since
    the staging tree may already have been removed from the library.
    Sync-only permissions let a remapped edit reach the surviving photo's
    sidecar without adding other photos in the folder to the library.
    Kept photo-scoped end-to-end: ``get_sync_only_photo_paths`` returns
    ``{photo_id: folder_path}``, and only the granted photo's row picks up
    that path -- an unrelated photo sitting in the same folder with its
    own inaccessible pending edit resolves to no path and fails
    "folder not accessible", exactly as it did before the grant. A
    caller-supplied ``folder_paths`` is trusted as-is and skips both
    layers -- callers who need the sync-only grants pass them in.
    """
    if folder_paths is not None:
        folders = folder_paths
        granted_paths = {}
    else:
        folders = {f["id"]: f["path"] for f in db.folders.tree()}
        # Photo-scoped, never unioned into ``folders``: widening the grant
        # back to folder scope would let an unrelated photo in the same
        # folder resolve to a valid sidecar path on the next sync.
        granted_paths = moves_merge.get_sync_only_photo_paths(db)
    paths = {}
    for photo_id, (folder_id, filename) in db.photos.get_filenames(photo_ids).items():
        base = os.path.splitext(filename)[0]
        folder_path = folders.get(folder_id) or granted_paths.get(photo_id, "")
        paths[photo_id] = os.path.join(folder_path, base + ".xmp")
    return paths


def _xmp_sync_setting_enabled(db, key):
    """Return whether the library enables one XMP-write setting.

    A config file that cannot be read must not abort a sync: every one of
    these settings is off by default, and defaulting to "don't write" leaves
    the queue intact for the next run instead of writing something the user
    may not have asked for.
    """
    try:
        import config as cfg

        return bool(db.get_effective_config(cfg.load()).get(key, False))
    except Exception:  # broad: config reads raise a wide set; the setting reads as off
        log.warning("Failed to read %s config", key, exc_info=True)
        return False


def _xmp_sync_setting_state(db, key):
    """Return ``"on"``/``"off"``/``"unknown"`` for one XMP-write setting.

    ``"unknown"`` means the config read failed (parse error or IO error).
    Callers that gate destructive cleanup on the setting must not treat
    ``"unknown"`` as an explicit off: a location-keywords cleanup, for
    instance, would strip the previously-written marker and keywords and
    clear the pending row, so a later config fix would not requeue anything.
    Callers only gating writes can keep treating ``"unknown"`` as "don't
    write" (per ``_xmp_sync_setting_enabled`` above) -- that path leaves
    the queue alone.

    Uses ``config.load_strict`` rather than ``config.load``: the ordinary
    loader catches parse/IO exceptions and returns ``DEFAULTS``, so a
    corrupt config would silently return the default False for this key,
    which is exactly the destructive off/on we need to distinguish from a
    read failure.
    """
    try:
        import config as cfg

        val = bool(db.get_effective_config(cfg.load_strict()).get(key, False))
        return "on" if val else "off"
    except Exception:  # broad: config reads raise a wide set; the setting reads as unknown
        log.warning("Failed to read %s config", key, exc_info=True)
        return "unknown"


def _sync_flags_to_xmp_enabled(db):
    """Return whether the library should write flags to XMP."""
    return _xmp_sync_setting_enabled(db, "sync_flags_to_xmp")


def _write_assigned_location_to_xmp_enabled(db):
    """Return whether the library should write assigned GPS to XMP."""
    return _xmp_sync_setting_enabled(db, "write_assigned_location_to_xmp")


def _write_location_keywords_to_xmp_enabled(db):
    """Return whether the library should write location keywords."""
    return _xmp_sync_setting_enabled(db, "write_location_keywords_to_xmp")


def _write_location_keywords_to_xmp_state(db):
    """Return ``"on"``/``"off"``/``"unknown"`` for the location-keywords setting.

    Cleanup is destructive (drops the marker and every entry it names), so
    we need to tell an explicit False from a transient config read failure.
    """
    return _xmp_sync_setting_state(db, "write_location_keywords_to_xmp")


_KEYWORD_CHANGE_TYPES = ("keyword_add", "keyword_remove", "keyword_remove_flat")


def _select_changes(changes, change_ids):
    """Restrict ``changes`` to ``change_ids`` plus their paired keyword changes.

    Auto-includes any unselected pending keyword_add / keyword_remove
    changes that share a (photo_id, normalized key) with a selected one.
    Both remove_keywords() (for keyword_remove) and the add-canonicalization
    pass in ``_remove_planned_keywords`` match by normalized key, so a
    rename's paired add(clean) + remove(legacy variant) split across two
    syncs lets each half clobber the sidecar entry the other half writes --
    the add-only sync strips the legacy ``<rdf:li>`` before writing the
    clean spelling, and a later remove-only sync strips the clean spelling
    under the same normalized match. Sync both sides together whenever the
    user picks either.
    """
    selected_ids = {int(cid) for cid in change_ids}
    kw_index = defaultdict(list)
    for c in changes:
        if c["change_type"] in _KEYWORD_CHANGE_TYPES and c["value"]:
            key = (c["photo_id"], keyword_match_key(c["value"]))
            kw_index[key].append(c["id"])
    groups = [set(ids) for ids in kw_index.values()]
    for c in changes:
        if c['change_type'] == 'keyword_merge':
            merge = json.loads(c['value'])
            group = {c['id']}
            for path in (merge['source_path'], merge['target_path']):
                group.update(kw_index.get((c['photo_id'], keyword_match_key(path[-1])), []))
            groups.append(group)
    # Include transitive pairs when several merges are still waiting to sync.
    previous_count = -1
    while previous_count != len(selected_ids):
        previous_count = len(selected_ids)
        for group in groups:
            if group & selected_ids:
                selected_ids.update(group)
    return [c for c in changes if c["id"] in selected_ids]


@dataclass
class _PhotoSyncPlan:
    """Everything one photo's pending changes ask us to write to its sidecar."""

    keywords_to_add: set = field(default_factory=set)
    keywords_to_remove: set = field(default_factory=set)
    # ``keyword_remove_flat`` is queued when a detached root spelling still
    # appears as an ancestor segment of a preserved hierarchy leaf. A regular hierarchical ``keyword_remove``
    # would strip that preserved ``lr:hierarchicalSubject`` entry; flat-only
    # removal touches only the stale ``dc:subject`` line.
    keywords_to_remove_flat: set = field(default_factory=set)
    hierarchy_replacements: dict = field(default_factory=dict)
    hierarchies_to_add: set = field(default_factory=set)
    keyword_merges: list = field(default_factory=list)
    rating: int | None = None
    flag: str | None = None
    edit_recipe_json: str | None = None
    photo_versions_json: str | None = None
    sync_location: bool = False
    cleanup_location: bool = False
    # The keyword half of a ``location`` change, gated by its own setting:
    # GPS puts the photo on a map, keywords put the place name in Lightroom's
    # keyword list, and the user can want either without the other.
    sync_location_keywords: bool = False
    cleanup_location_keywords: bool = False
    # (change_id, change_token) per supported change. The clear runs after
    # the sidecar write, by which time a reused rowid can name a different
    # row -- see pending_changes.clear_pending_by_token.
    supported_changes: list = field(default_factory=list)
    unsupported_changes: list = field(default_factory=list)


def _plan_photo_sync(photo_changes, sync_flags, sync_locations,
                     sync_location_keywords_state="off"):
    """Fold one photo's pending changes into a ``_PhotoSyncPlan``.

    ``sync_location_keywords_state`` is a tri-state:

    - ``"on"``      -- the queued ``location`` change writes keywords.
    - ``"off"``     -- the queued ``location`` change runs cleanup.
    - ``"unknown"`` -- config read failed; leave the ``location`` change
      unsupported so a future sync with a readable config can decide.
      Silently running cleanup here would strip the previously-written
      marker and keywords and clear the pending row, so a later config
      fix would not requeue anything.
    """
    plan = _PhotoSyncPlan()
    keyword_adds = {}
    keyword_removes = {}
    flat_removes = {}
    for c in photo_changes:
        kind = c["change_type"]
        if kind == "keyword_add":
            key = keyword_match_key(c["value"])
            keyword_adds[key] = c["value"]
            keyword_removes.pop(key, None)
            flat_removes.pop(key, None)
        elif kind == "keyword_remove":
            key = keyword_match_key(c["value"])
            keyword_removes[key] = c["value"]
            # Legacy normalization renames can put add(clean) before
            # remove(quoted/imported spelling). Keep that pair together;
            # current edits are display-normalized before they are queued.
            if c["value"] == normalize_keyword_display(c["value"]):
                keyword_adds.pop(key, None)
        elif kind == "keyword_remove_flat":
            key = keyword_match_key(c["value"])
            flat_removes[key] = c["value"]
            keyword_adds.pop(key, None)
        elif kind == "keyword_merge":
            plan.keyword_merges.append(json.loads(c['value']))
        elif kind == "rating":
            plan.rating = int(c["value"])
        elif kind == "flag":
            if not sync_flags:
                plan.unsupported_changes.append(c)
                continue
            plan.flag = c["value"] or "none"
        elif kind == "location":
            if sync_location_keywords_state == "unknown":
                # A transient malformed config must not be interpreted as
                # an explicit off: cleanup would strip the previously-
                # written marker and keywords and clear the pending row,
                # stranding the sidecars until a manual backfill.
                plan.unsupported_changes.append(c)
                continue
            if sync_locations:
                plan.sync_location = True
            else:
                plan.cleanup_location = True
            if sync_location_keywords_state == "on":
                plan.sync_location_keywords = True
            else:
                plan.cleanup_location_keywords = True
        elif kind == "photo_versions":
            plan.photo_versions_json = c["value"] or ""
        elif kind == "edit_recipe":
            plan.edit_recipe_json = c["value"] or ""
        else:
            continue
        plan.supported_changes.append((c["id"], c["change_token"]))
    plan.keywords_to_add = set(keyword_adds.values())
    plan.keywords_to_remove = set(keyword_removes.values())
    plan.keywords_to_remove_flat = set(flat_removes.values())
    return plan


def _remove_planned_keywords(editor, plan):
    """Strip sidecar keywords the plan removes or is about to re-add.

    Removals run BEFORE additions. remove_keywords() compares by normalized
    match key, so a remove of `‘apapane` matches any `<rdf:li>` whose text
    normalizes to `apapane` -- including a clean `apapane` we would otherwise
    have just added. A rename that queues remove `‘apapane` and add `apapane`
    for the same photo would then have its newly-written clean entry stripped
    along with the old quoted one, clearing pending changes and leaving the
    sidecar without the keyword. Applying the remove first strips only the
    pre-existing quoted variant; the subsequent add_keywords then writes the
    clean spelling.

    Removals are split by whether they're paired with an add for the same
    normalized key. A paired remove+add is a normalization-only rename (e.g.
    remove `‘Birds` + add `Birds`); hierarchical mode would then strip
    unrelated hierarchies like `Animals|Birds|Hawk` because remove_keywords()
    matches by any pipe-segment key. Use flat-only removal for those paired
    removes so the rename only touches the flat `dc:subject` legacy entry.
    Solo removes keep hierarchical semantics so real keyword deletions still
    drop pipe-segment matches.
    """
    if plan.keywords_to_remove or plan.keywords_to_remove_flat:
        paired_keys = {keyword_match_key(kw) for kw in plan.keywords_to_add}
        paired_keys.discard("")
        paired_removes = {
            kw for kw in plan.keywords_to_remove
            if keyword_match_key(kw) in paired_keys
        }
        solo_removes = plan.keywords_to_remove - paired_removes
        if solo_removes:
            editor.remove_keywords(solo_removes)
        # Merge repair-queued flat-only removes with the rename-paired flat
        # removes: both take exactly the ``hierarchical=False`` code path.
        flat_removes = paired_removes | plan.keywords_to_remove_flat
        if flat_removes:
            editor.remove_keywords(flat_removes, hierarchical=False)

    # Strip any sidecar dc:subject entry that normalizes to a keyword we're
    # about to add. add_keywords() dedupes with an exact-string set
    # difference, so a pure keyword_add for `apapane` against a legacy
    # sidecar `‘apapane` would append a second <rdf:li>. Canonicalizing
    # first collapses variants into the clean spelling written next. Use the
    # flat-only mode: a hierarchical remove (which drops any entry whose
    # segment matches) would delete unrelated hierarchies such as
    # `Animals|Birds|Hawk` when we add flat `Birds`. ``keep_exact`` leaves an
    # entry that is already the clean spelling alone, so re-syncing a sidecar
    # that already carries the keyword stays a no-op instead of deleting and
    # re-appending the same text.
    if plan.keywords_to_add:
        editor.remove_keywords(
            plan.keywords_to_add, hierarchical=False, keep_exact=True,
        )


def _write_photo_sync(xmp_path, plan, assigned_location=None, location_path=None,
                      create_missing_sidecars=False):
    """Apply a ``_PhotoSyncPlan`` to the photo's sidecar, in dependency order.

    Every mutation lands in one ``SidecarEditor``, so the sidecar is parsed
    once and republished once no matter how many change types the photo
    queued. The ordering below still matters: it decides what the single
    published tree contains.

    ``assigned_location`` and ``location_path`` are passed in rather than
    looked up here because the writers run on a pool thread and the SQLite
    connection belongs to the caller's thread.

    ``create_missing_sidecars`` only affects a rating-only photo, the one
    mutation that otherwise declines to create a sidecar; see
    ``SidecarEditor.set_rating``.
    """
    editor = SidecarEditor(xmp_path)
    if plan.sync_location_keywords and plan.keyword_merges:
        # Remove the old marker-owned entries before merge rewrites create
        # the new hierarchy. Otherwise that hierarchy appears pre-existing
        # to set_location_keywords and loses its cleanup ownership.
        editor.remove_vireo_location_keywords()
    if plan.hierarchy_replacements:
        editor.replace_keyword_hierarchies(plan.hierarchy_replacements)
    _remove_planned_keywords(editor, plan)

    # Apply keyword additions after removals so a same-photo remove+add
    # pair does not cancel out (see _remove_planned_keywords).
    if plan.keywords_to_add:
        # An ordinary ``keyword_add`` for the same leaf a prior location
        # write authored (say, the user adds "Paris" while the photo's
        # location has always been "France|Paris") would land on an entry
        # already in ``dc:subject`` -- ``add_keywords`` is a no-op there --
        # and a later ``remove_vireo_location_keywords`` or a place-change
        # in this same sync would then strip the leaf under the marker's
        # flat ownership claim, leaving the user's keyword absent. Transfer
        # ownership away from the location marker BEFORE the add, so the
        # subsequent cleanup respects the transfer and leaves the flat
        # entry alone. Hierarchical ownership is untouched because
        # ``keyword_add`` writes ``dc:subject`` only.
        editor.release_location_flat_ownership_for(plan.keywords_to_add)
        editor.add_keywords(
            flat_keywords=plan.keywords_to_add, hierarchical_keywords=plan.hierarchies_to_add
        )

    # Apply the flag before the rating: a flag creates a sidecar if needed,
    # while a rating intentionally only updates existing ones.
    if plan.flag is not None:
        editor.set_pick_flag(plan.flag)

    # Location keywords go in after the queued keyword adds and removes so
    # that a hierarchical remove sharing a segment with the place chain (say,
    # a removed keyword named after the town) cannot strip the hierarchy this
    # write is putting back.
    if plan.sync_location_keywords:
        # An empty chain is the "no location any more" case, and
        # set_location_keywords() routes it to the same removal the disabled
        # setting takes.
        editor.set_location_keywords(location_path or ())
    elif plan.cleanup_location_keywords:
        editor.remove_vireo_location_keywords()

    if plan.sync_location:
        loc = assigned_location
        if loc and loc.get("latitude") is not None and loc.get("longitude") is not None:
            editor.set_gps_location(
                loc["latitude"],
                loc["longitude"],
                source=loc.get("source") or "assigned",
            )
        else:
            editor.remove_vireo_gps_location()
    elif plan.cleanup_location:
        editor.remove_vireo_gps_location()

    if plan.photo_versions_json is not None:
        editor.set_photo_versions(plan.photo_versions_json)
    if plan.edit_recipe_json is not None:
        editor.set_edit_recipe(plan.edit_recipe_json)

    # Apply the rating after every operation that can create a sidecar.
    # Rating alone intentionally remains a no-op for missing XMP, but a
    # selected keyword, flag, location, or edit write should make the
    # same-photo rating persist rather than silently clear it.
    if plan.rating is not None:
        editor.set_rating(plan.rating, create=create_missing_sidecars)

    # One publish for the whole photo. Nothing is written when no mutation
    # changed anything -- re-syncing an already-correct sidecar costs a read.
    editor.commit()


# How many distinct failure reasons a sync reports up to the job layer. A NAS
# that rejects every write produces one reason repeated thousands of times;
# the summary exists to name the cause, not to reproduce the log.
_MAX_REPORTED_FAILURE_REASONS = 5


def _failure_reason(exc):
    """Path-free failure cause for grouping identical failures across photos.

    ``str(OSError)`` renders as ``[Errno 13] Permission denied: '/path/to.xmp'``
    -- the trailing per-file path makes every entry unique, so counting raw
    error strings would turn one NAS-wide EACCES into thousands of distinct
    ``(1 photo)`` reasons and defeat the summary. Rebuild the message from
    ``errno`` / ``strerror`` so the per-photo path drops out.
    """
    if isinstance(exc, OSError) and exc.strerror:
        if exc.errno is not None:
            return f"[Errno {exc.errno}] {exc.strerror}"
        return exc.strerror
    return str(exc)


def _sync_result(synced, failures):
    """Build the sync result, telling the job layer whether it actually worked.

    ``ok`` / ``errors`` are the JobRunner's partial-failure convention: a run
    that wrote 10 sidecars and failed on 2,230 must land in history as
    "failed", not "completed", so the UI cannot report success over a NAS
    that rejected every write.
    """
    # Count each (reason, photo_id) pair once: a photo with two queued
    # unsupported changes of the same type produces two failure records with
    # identical reasons, but the summary reports "photos", not records.
    seen = set()
    counts = Counter()
    for f in failures:
        reason = f.get("reason") or f["error"]
        key = (reason, f.get("photo_id"))
        if key in seen:
            continue
        seen.add(key)
        counts[reason] += 1
    reasons = [
        f"{reason} ({count} photo{'s' if count != 1 else ''})"
        for reason, count in counts.most_common(_MAX_REPORTED_FAILURE_REASONS)
    ]
    remaining = len(counts) - len(reasons)
    if remaining > 0:
        reasons.append(f"...and {remaining} more distinct error(s)")
    return {
        "synced": synced,
        "failed": len(failures),
        "failures": failures,
        "ok": not failures,
        "errors": reasons,
    }


def _plan_merged_keyword_hierarchies(db, plans):
    """Apply durable merge work only to its recorded photo and keyword identity."""
    if not any(plan.keyword_merges for plan in plans.values()):
        return
    rows = db.keyword_tree.parent_rows()
    paths = keyword_paths(rows)
    location_leaves = photo_locations.get_photo_location_keyword_ids(db, [
        pid for pid, plan in plans.items() if plan.sync_location_keywords
    ])
    for photo_id, plan in plans.items():
        if not plan.keyword_merges:
            continue
        tagged = db.photo_keywords.get_for_photo(photo_id)
        tagged_ids = {k['id'] for k in tagged}
        tagged_names = {keyword_match_key(k['name']) for k in tagged}
        tagged_paths = {path_key(paths[k['id']]) for k in tagged}
        for merge in plan.keyword_merges:
            source_path = merge['source_path']
            target_id = resolve_merge_target(db, merge)
            target_path = paths.get(target_id)
            old_hierarchy = '|'.join(source_path)
            if target_id in tagged_ids:
                plan.hierarchy_replacements[old_hierarchy] = '|'.join(target_path)
                if target_id != location_leaves.get(photo_id):
                    plan.keywords_to_add.add(target_path[-1])
                    if len(target_path) > 1:
                        plan.hierarchies_to_add.add('|'.join(target_path))
            else:
                if path_key(source_path) not in tagged_paths:
                    plan.hierarchy_replacements[old_hierarchy] = None
                if target_path and keyword_match_key(target_path[-1]) not in tagged_names:
                    plan.keywords_to_add.discard(target_path[-1])
                    plan.keywords_to_remove_flat.add(target_path[-1])
                if target_path and path_key(target_path) not in tagged_paths:
                    plan.hierarchy_replacements['|'.join(target_path)] = None
                # Keep an unrelated same-named tag when its own hierarchy is
                # still assigned to this photo.
                if target_path and keyword_match_key(target_path[-1]) in tagged_names:
                    plan.keywords_to_remove.discard(target_path[-1])
            if keyword_match_key(source_path[-1]) not in tagged_names:
                plan.keywords_to_remove_flat.add(source_path[-1])


def _ordered_sidecar_steps(db, changes, sync_flags, sync_locations, location_keywords_state):
    """Keep cross-photo queue order without splitting a keyword rename/merge.

    Same-photo normalization pairs must stay together (remove the old spelling
    before adding the new one). Place each such operation at its final queue
    position; other edits retain their order. Ratings run last, still in queue
    order, so a keyword/flag that creates missing XMP can carry a prior rating.
    """
    remaining = {c["id"] for c in changes}
    positions = {c["id"]: index for index, c in enumerate(changes)}
    operations = []
    for change in changes:
        if change["id"] not in remaining:
            continue
        if change["change_type"] in (*_KEYWORD_CHANGE_TYPES, "keyword_merge"):
            operation = _select_changes(changes, [change["id"]])
        else:
            operation = [change]
        remaining.difference_update(c["id"] for c in operation)
        operations.append((change["change_type"] == "rating",
                           max(positions[c["id"]] for c in operation), operation))
    operations.sort(key=lambda op: op[:2])
    runs = []
    for _, _, operation in operations:
        photo_id = operation[0]["photo_id"]
        if runs and runs[-1][0] == photo_id:
            runs[-1][1].extend(operation)
        else:
            runs.append((photo_id, list(operation)))
    steps = []
    for photo_id, rows in runs:
        plan = _plan_photo_sync(rows, sync_flags, sync_locations, location_keywords_state)
        _plan_merged_keyword_hierarchies(db, {photo_id: plan})
        steps.append((photo_id, plan))
    return steps


def _sidecar_target_identities(resolved_paths):
    """Distinguish actual files without treating case spelling as identity.

    Most sidecars have just one resolved spelling and need no extra stat.
    Conservative alias groups need filesystem evidence: on macOS, realpath
    can preserve different spellings of the same file. Missing files use the
    containing directory's case semantics, just as keyword cancellation does.
    Unreadable identities stay coupled; each write still uses its own path.
    """
    aliases = defaultdict(set)
    for path in resolved_paths.values():
        aliases[os.path.normcase(path).casefold()].add(path)
    identities = {}
    for canonical, paths in aliases.items():
        if len(paths) == 1:
            path = next(iter(paths))
            identities[path] = ("path", path)
            continue
        group = {}
        for path in paths:
            try:
                stat = os.stat(path)
            except FileNotFoundError:
                # Probe inside the parent: even Windows directories may
                # distinguish these names. Without evidence keep the retry
                # sequence coupled so a failed add cannot outlive a removal.
                identity = missing_sidecar_identity(path)
                if identity is None:
                    break
                group[path] = ("missing", identity)
            except OSError:
                break
            else:
                if not stat.st_ino:
                    break
                group[path] = ("file", stat.st_dev, stat.st_ino)
        else:
            identities.update(group)
            continue
        identities.update(dict.fromkeys(paths, ("unknown", canonical)))
    return identities


def sync_to_xmp(db, progress_callback=None, change_ids=None, create_missing_sidecars=False,
                folder_paths=None, require_workspace_membership=True, status_callback=None, scope=None, revision=None):
    """Write pending changes to XMP sidecars.

    Args:
        db: Database instance
        progress_callback: optional callable(current, total)
        status_callback: optional callable(dict) with processed (current), total,
            synced and failed photo counts and a monotonic checkpoint count.
            Called on the caller's thread; a checkpoint means successful queue
            cleanup committed. A photo with supported and unsupported changes
            can count as both synced and failed.
        scope: a saved import or single folder selected in Review Changes.
        revision: expected snapshot of pending changes within that scope.
        change_ids: optional pending_changes ids to sync. When provided, any
            other queued changes are left pending.
        create_missing_sidecars: write a sidecar for a rating-only photo
            instead of skipping it. Off for the ordinary sync job, which
            would otherwise litter a sidecar beside every rated photo and
            can retry later anyway. On for the sync that runs before a NAS
            transfer, where "later" does not exist: the transfer deletes the
            local originals, and a cleared-but-unwritten rating is gone.
        folder_paths: optional ``{folder_id: path}`` map that resolves
            sidecar paths in place of the library's folder tree.
            The pre-transfer sync for a pending NAS archive passes one
            covering every catalog folder because the staging tree may have
            been unlinked from its owning workspace -- membership is not
            what defines the transfer, the path is -- and the library-
            scoped map would otherwise fail every photo as "folder not
            accessible".
        require_workspace_membership: gate the assigned-location lookup on
            the photo being visible in the library. Off for the
            pre-transfer sync of a pending NAS archive: the same
            unlinked-staging shape that ``folder_paths`` covers for path
            resolution also breaks ``get_assigned_photo_location``, whose
            default verification would refuse an unlinked photo and fail
            every queued ``location`` change with "photo not in workspace"
            -- another way "Sync metadata and send to NAS" would silently
            miss a supported change on files it can otherwise reach.

    Returns:
        dict with synced, failed, failures counts
    """
    # Validate again after waiting for the job lock, under the same
    # writer lock as the claim. Never expand a stale selection.
    from services import sync_scope

    if scope is None:
        changes = db.pending_changes.list_all()
        if change_ids is not None:
            changes = _select_changes(changes, change_ids)
    with db.transaction(immediate=scope is not None):
        if scope is not None:
            changes = _select_changes(sync_scope.checked_rows(db, scope, revision, change_ids), change_ids)
        changes = pending_changes.claim_pending_changes_for_sync(db, changes)
    if not changes:
        return _sync_result(0, [])

    run = _XmpSyncRun(
        db, changes,
        progress_callback=progress_callback,
        status_callback=status_callback,
        create_missing_sidecars=create_missing_sidecars,
        folder_paths=folder_paths,
        require_workspace_membership=require_workspace_membership,
    )
    # Everything that needs the database happens here, on the caller's
    # thread: the sidecar writers below run on a pool and must not touch the
    # connection.
    run.plan_photos()
    run.load_location_paths()
    run.load_assigned_locations()
    run.resolve_sidecar_targets()
    run.group_by_sidecar()
    run.plan_sidecar_writes()
    run.write_sidecars()

    failures = run.failures_in_queue_order()
    log.info("Sync complete: %d synced, %d failed", run.synced, len(failures))
    return _sync_result(run.synced, failures)


def _exception_failure(photo_id, error):
    return {
        "photo_id": photo_id,
        "error": str(error),
        "reason": _failure_reason(error),
    }


class _XmpSyncRun:
    """One ``sync_to_xmp`` pass over the claimed pending changes."""

    def __init__(
        self, db, changes, *,
        progress_callback, status_callback, create_missing_sidecars,
        folder_paths, require_workspace_membership,
    ):
        self.db = db
        self.changes = changes
        self.progress_callback = progress_callback
        self.status_callback = status_callback
        self.create_missing_sidecars = create_missing_sidecars
        self.folder_paths = folder_paths
        self.require_workspace_membership = require_workspace_membership

        self.by_photo = defaultdict(list)
        for c in changes:
            self.by_photo[c["photo_id"]].append(c)

        self.sync_flags = _sync_flags_to_xmp_enabled(db)
        self.sync_locations = _write_assigned_location_to_xmp_enabled(db)
        # Tri-state so a config read failure ("unknown") is not treated as an
        # explicit off -- cleanup would otherwise strip the marker on every
        # queued location change and clear the pending row, stranding the
        # sidecars until manual backfill. See _plan_photo_sync.
        self.sync_location_keywords_state = _write_location_keywords_to_xmp_state(db)
        self.sync_location_keywords = self.sync_location_keywords_state == "on"

        self.xmp_paths = {}
        self.prepare_failures = {}
        self.plans = {}
        self.folder_accessible = {}
        self.location_paths = {}
        self.locations = {}
        self.accessible_photos = []
        self.resolved_paths = {}
        self.resolve_errors = {}
        self.by_sidecar = defaultdict(list)
        self.sidecar_for_photo = {}
        self.write_steps = {}

        self.results = {}
        self.total = 0
        self.completed = 0
        self.synced = 0
        self.failed = 0
        self.synced_tokens = []
        self.synced_legacy_ids = []
        self.checkpoint = 0
        self.last_checkpoint = None

    # -- preparation (caller's thread) -------------------------------

    def plan_photos(self):
        self.xmp_paths = _resolve_xmp_paths(
            self.db, list(self.by_photo), folder_paths=self.folder_paths,
        )
        for photo_id, photo_changes in self.by_photo.items():
            self._plan_photo(photo_id, photo_changes)

        _plan_merged_keyword_hierarchies(self.db, self.plans)

    def _plan_photo(self, photo_id, photo_changes):
        xmp_path = self.xmp_paths.get(photo_id)
        if not xmp_path:
            self.prepare_failures[photo_id] = {
                "photo_id": photo_id, "error": "photo not found in DB",
            }
            return

        # Check if the folder exists (NAS might be offline). Cache the answer
        # per folder: on a slow or offline mount this is a network round trip,
        # and a folder holds thousands of photos.
        folder = os.path.dirname(xmp_path)
        if folder not in self.folder_accessible:
            self.folder_accessible[folder] = os.path.isdir(folder)
        if not self.folder_accessible[folder]:
            self.prepare_failures[photo_id] = {
                "photo_id": photo_id,
                "error": f"folder not accessible: {folder}",
                # Strip the per-folder path so many photos on an offline NAS
                # summarise as one cause instead of one per subfolder.
                "reason": "folder not accessible",
            }
            return

        try:
            self.plans[photo_id] = _plan_photo_sync(
                photo_changes, self.sync_flags, self.sync_locations,
                self.sync_location_keywords_state,
            )
        except Exception as e:  # broad: per-photo boundary; a malformed queue row fails only its own photo
            log.warning("Could not plan XMP sync for photo %s", photo_id, exc_info=True)
            # A malformed queue row -- a rating whose value is NULL or not an
            # integer, which the schema permits -- must fail its own photo, as
            # it did when planning ran inside the per-photo try, rather than
            # abort every other photo's write.
            self.prepare_failures[photo_id] = _exception_failure(photo_id, e)

    def load_location_paths(self):
        # Names, unlike coordinates, come out of one batched query: a shoot
        # shares a place, and a 38,000-photo backfill cannot afford a chain walk
        # per photo. No workspace check here -- ``pending_changes.list_all`` is already
        # library-scoped, and the sidecar path these names are written to was
        # resolved under the same membership and sync-only rules above.
        if self.sync_location_keywords:
            keyword_photo_ids = [
                photo_id for photo_id, plan in self.plans.items()
                if plan.sync_location_keywords
            ]
            self.location_paths = photo_locations.get_photo_location_paths(self.db, keyword_photo_ids)

    def load_assigned_locations(self):
        if not self.sync_locations:
            return
        for photo_id, plan in list(self.plans.items()):
            if not plan.sync_location:
                continue
            try:
                self.locations[photo_id] = photo_locations.get_assigned_photo_location(
                    self.db, photo_id,
                    verify_workspace=self.require_workspace_membership,
                    # A sync-only grant authorizes writing this sidecar;
                    # the path map above already honors it, and the
                    # membership test here would otherwise refuse the same
                    # photo and leave the edit queued forever.
                    allow_sync_only=True,
                )
            except Exception as e:  # broad: per-photo boundary; the lookup fails only its own photo
                log.warning("Could not read location for XMP sync of photo %s", photo_id, exc_info=True)
                # Historically this lookup ran inside the per-photo try, so a
                # photo the library can no longer see failed alone rather
                # than aborting the run.
                del self.plans[photo_id]
                self.prepare_failures[photo_id] = _exception_failure(photo_id, e)

    def resolve_sidecar_targets(self):
        """Resolve targets on the pool before scheduling writes.

        A sidecar symlink can join different basenames; a lock alone
        serialized those aliases in arbitrary worker order. Grouping by the
        full target preserves queue order for them too. Keep each original
        write path: case-folding may conservatively group distinct files on a
        case-sensitive volume, which must stay distinct.
        """
        xmp_paths = self.xmp_paths
        self.accessible_photos = [
            pid for pid in self.by_photo
            if (path := xmp_paths.get(pid)) and self.folder_accessible.get(os.path.dirname(path))
        ]
        paths = list(dict.fromkeys(xmp_paths[pid] for pid in self.accessible_photos))
        if paths:
            with ThreadPoolExecutor(max_workers=min(_SYNC_MAX_WORKERS, len(paths))) as pool:
                futures = {pool.submit(os.path.realpath, path): path for path in paths}
                for future in as_completed(futures):
                    path = futures[future]
                    try:
                        self.resolved_paths[path] = future.result()
                    except (OSError, ValueError) as error:
                        self.resolve_errors[path] = error

    def group_by_sidecar(self):
        # Keep conservative aliases on one worker, including preparation failures.
        # Their identity may only become clear after a sibling creates its sidecar.
        for photo_id in self.accessible_photos:
            path = self.xmp_paths[photo_id]
            if path in self.resolve_errors:
                error = self.resolve_errors[path]
                self.prepare_failures[photo_id] = _exception_failure(photo_id, error)
                self.plans.pop(photo_id, None)
                continue
            canonical_key = os.path.normcase(self.resolved_paths[path]).casefold()
            self.by_sidecar[canonical_key].append(photo_id)
            self.sidecar_for_photo[photo_id] = canonical_key

    def plan_sidecar_writes(self):
        shared_changes = defaultdict(list)
        for change in self.changes:
            key = self.sidecar_for_photo.get(change["photo_id"])
            if (key is not None and len(self.by_sidecar[key]) > 1
                    and change["photo_id"] in self.plans):
                shared_changes[key].append(change)
        for key, photo_ids in self.by_sidecar.items():
            if len(photo_ids) == 1:
                pid = photo_ids[0]
                self.write_steps[key] = [(pid, self.plans[pid])] if pid in self.plans else []
            else:
                self.write_steps[key] = _ordered_sidecar_steps(
                    self.db, shared_changes[key], self.sync_flags, self.sync_locations,
                    self.sync_location_keywords_state,
                )

    # -- writes (pool workers) ---------------------------------------

    def _write_sidecar_group(self, canonical_key):
        """Attempt ordered writes, then couple failures by the resulting files.

        Never stop a conservative alias group at its first failure: another
        spelling may be an unrelated, not-yet-created file. Once all writes
        were attempted, stat can distinguish that new file from a failed path
        on case-sensitive storage, or prove both spellings name one file on
        case-insensitive storage. The latter must retain its entire sequence
        for retry, including any preparation failures.
        """
        xmp_paths = self.xmp_paths
        resolved_paths = self.resolved_paths
        photo_ids = self.by_sidecar[canonical_key]
        errors = {
            pid: RuntimeError(self.prepare_failures[pid]["error"])
            for pid in photo_ids if pid in self.prepare_failures
        }
        for photo_id, plan in self.write_steps[canonical_key]:
            try:
                _write_photo_sync(
                    xmp_paths[photo_id], plan, self.locations.get(photo_id),
                    self.location_paths.get(photo_id),
                    create_missing_sidecars=self.create_missing_sidecars,
                )
            except Exception as e:  # broad: per-photo boundary; XMP writing raises undocumented errors
                log.warning("XMP sidecar write failed for photo %s", photo_id, exc_info=True)
                errors.setdefault(photo_id, e)
        if not errors:
            return dict.fromkeys(photo_ids)
        identities = _sidecar_target_identities({
            xmp_paths[pid]: resolved_paths[xmp_paths[pid]] for pid in photo_ids
        })
        failed_targets = {
            identities[resolved_paths[xmp_paths[pid]]]: error for pid, error in errors.items()
        }
        return {
            pid: failed_targets.get(identities[resolved_paths[xmp_paths[pid]]])
            for pid in photo_ids
        }

    # -- completion (caller's thread) --------------------------------

    def write_sidecars(self):
        self.total = len(self.by_photo)
        self.completed = len(self.prepare_failures.keys() - self.sidecar_for_photo.keys())
        self.failed = self.completed
        self.last_checkpoint = time.monotonic()

        self._report_progress()
        if self.by_sidecar:
            workers = min(_SYNC_MAX_WORKERS, len(self.by_sidecar))
            with ThreadPoolExecutor(
                max_workers=workers, thread_name_prefix="xmp-sync",
            ) as pool:
                futures = [pool.submit(self._write_sidecar_group, p) for p in self.by_sidecar]
                for future in as_completed(futures):
                    self._record_outcomes(future.result())
                    # Never checkpoint a partially completed sidecar group.
                    if (len(self.synced_tokens) + len(self.synced_legacy_ids)
                            >= _SYNC_CHECKPOINT_CHANGES
                            or time.monotonic() - self.last_checkpoint
                            >= _SYNC_CHECKPOINT_SECONDS):
                        self._flush_completed()
                    self._report_progress()

        self._flush_completed()
        self._report_progress()

    def _record_outcomes(self, outcomes):
        self.results.update(outcomes)
        self.completed += len(outcomes)
        for photo_id, error in outcomes.items():
            if error is not None:
                self.failed += 1
                continue
            plan = self.plans[photo_id]
            if plan.unsupported_changes:
                self.failed += 1
            if plan.supported_changes:
                self.synced += 1
                for change_id, token in plan.supported_changes:
                    if token:
                        self.synced_tokens.append(token)
                    else:
                        self.synced_legacy_ids.append(change_id)

    def _flush_completed(self):
        if not self.synced_tokens and not self.synced_legacy_ids:
            return
        # Immutable tokens protect edits replaced while the write was in flight.
        if self.synced_tokens:
            with self.db.transaction():
                pending_changes.clear_pending_by_token(
                    self.db, self.synced_tokens, clear_equivalent_flat_removals=True,
                )
            self.synced_tokens.clear()
        if self.synced_legacy_ids:
            # A legacy rowid may now name a newly queued, tokened edit.
            with self.db.transaction():
                pending_changes.clear_pending(
                    self.db, self.synced_legacy_ids,
                    expected_tokens=[None] * len(self.synced_legacy_ids),
                    clear_equivalent_flat_removals=True,
                )
            self.synced_legacy_ids.clear()
        self.checkpoint += 1
        self.last_checkpoint = time.monotonic()

    def _report_progress(self):
        if self.status_callback:
            self.status_callback({
                "current": self.completed, "total": self.total, "synced": self.synced,
                "failed": self.failed, "checkpoint": self.checkpoint,
            })
        if self.progress_callback:
            self.progress_callback(self.completed, self.total)

    def failures_in_queue_order(self):
        """Report failures in queue order regardless of worker completion order."""
        failures = []
        for photo_id in self.by_photo:
            if photo_id in self.prepare_failures:
                failures.append(self.prepare_failures[photo_id])
            plan = self.plans.get(photo_id)
            if plan is None:
                continue
            error = self.results.get(photo_id)
            if error is not None:
                failures.append(_exception_failure(photo_id, error))
                log.warning("Failed to sync photo %d: %s", photo_id, error)
                continue
            for c in plan.unsupported_changes:
                failures.append({
                    "photo_id": photo_id,
                    "change_id": c["id"],
                    "error": f"unsupported change type: {c['change_type']}",
                })
        return failures


def _read_sidecar_keywords(db, photo_id, xmp_path):
    """Read a sidecar's keywords, minus stale locations and pending removals.

    Returns ``(xmp_keywords, xmp_keywords_by_key, imported_hierarchies,
    pending_removals, pending_hierarchical_removals)``, or ``None`` when the
    sidecar is missing, unreadable or corrupt (the reader logs which).
    """
    # Read current XMP keywords. Compare with a normalized match key on
    # both sides so an XMP variant like `‘apapane` matches a DB row
    # stored as `apapane` (add_keyword normalizes on insert). A plain
    # `.lower()` comparison would treat them as different names, making
    # the add-side an INSERT-OR-IGNORE no-op and then prune the DB tag
    # because the raw DB name is not in the raw XMP set -- leaving the
    # photo untagged.
    #
    # Skip XMP entries whose normalized match key is empty (e.g. a
    # lone ASCII or smart quote). add_keyword() now raises ValueError
    # for names that normalize to empty, so keeping such entries would
    # abort the whole sidecar reconcile on a malformed edge-quote
    # keyword instead of ignoring it and processing the rest.
    snapshot = read_keyword_snapshot(xmp_path)
    if snapshot is None:
        return None
    xmp_keywords, sidecar_hierarchies = snapshot[:2]
    # Vireo-written location keywords for a place the user has since
    # changed describe the sidecar's past, not the photo's present.
    xmp_keywords, sidecar_hierarchies = drop_stale_vireo_location_keywords(
        db, photo_id, xmp_path, xmp_keywords, sidecar_hierarchies,
        location_metadata=snapshot[2:],
    )
    xmp_keywords, sidecar_hierarchies = drop_parent_keywords(
        db, xmp_keywords, sidecar_hierarchies, compared_photo=photo_id,
    )
    pending_removals = db.pending_changes.keyword_removal_keys(photo_id)
    pending_hierarchical_removals = db.pending_changes.keyword_removal_keys(
        photo_id, hierarchical=True,
    )
    # Chained, not re-read: the alias filter runs on the hierarchy
    # list the stale-location filter already pruned, so a queued
    # location change still suppresses the sidecar's old place.
    xmp_keywords, imported_hierarchies = filter_removed_import_aliases(
        db, photo_id, xmp_keywords, sidecar_hierarchies,
        pending_removals, pending_hierarchical_removals,
    )
    xmp_keywords_by_key = {}
    for kw in xmp_keywords:
        key = keyword_match_key(kw)
        if not key or key in pending_removals:
            continue
        xmp_keywords_by_key.setdefault(key, kw)
    return (
        xmp_keywords, xmp_keywords_by_key, imported_hierarchies,
        pending_removals, pending_hierarchical_removals,
    )


def _confirmed_hierarchy_aliases(
    db, photo_id, xmp_keywords_by_key, imported_hierarchies,
    pending_hierarchical_removals,
):
    """Keyword ids the sidecar's confirmed hierarchies resolve to, by leaf key."""
    # Confirmed imported paths remain valid even if the linked place
    # was subsequently renamed. Preserve the resolved association
    # during the removal pass as well as the add pass.
    aliases_by_key = defaultdict(set)
    hierarchical_keywords = [
        hierarchy for hierarchy in imported_hierarchies
        if not any(keyword_match_key(part) in pending_hierarchical_removals
                   for part in hierarchy.split('|'))
    ]
    validate_import_locations(db, photo_id, list(xmp_keywords_by_key.values()),
                              hierarchical_keywords, additive=False)
    for hierarchy in hierarchical_keywords:
        parts = hierarchy.split('|')
        resolved = resolve_import_path(db.keyword_merges, parts)
        if resolved is not None:
            aliases_by_key[keyword_match_key(parts[-1])].add(resolved)
    return aliases_by_key


def _untag_keywords_missing_from_sidecar(
    db, photo_id, db_keywords, xmp_keywords_by_key, resolved_ids,
    pending_flat_only_removals,
):
    """Drop the photo's non-location keywords the sidecar no longer carries."""
    dropped = set()
    for kw in db_keywords:
        kw_key = keyword_match_key(kw["name"])
        preserve_hierarchy = (
            kw["parent_id"] is not None
            and kw_key in pending_flat_only_removals
        )
        # A location is assigned in Vireo and only copied outward, and
        # whether it appears in the sidecar at all depends on a
        # setting. Pruning it here would let a reconcile silently
        # unassign the place -- including every place assigned while
        # location keyword writes were off.
        if kw["type"] == "location":
            continue
        if kw_key not in xmp_keywords_by_key and kw['id'] not in resolved_ids and not preserve_hierarchy:
            # Reconcile is not an undoable edit (``record_edit`` never runs
            # here), so suppress the species-evidence snapshot that would
            # otherwise leak into a later unrelated ``record_edit`` call on
            # the same ``Database`` instance.
            keyword_tagging.untag_photo(db, photo_id, kw["id"], _record_history=False)
            dropped.add(kw_key)

    if dropped:
        db.pending_changes.cancel_dropped_keyword_adds(photo_id, dropped)


def sync_from_xmp(db, photo_ids):
    """Re-read XMP sidecars and update database keywords.

    Return the number of successful reads. An existing transaction belongs
    to the caller, including commit/rollback.

    Args:
        db: Database instance
        photo_ids: list of photo ids to re-sync
    """
    synced = 0
    folders = {f["id"]: f["path"] for f in db.folders.tree()}

    for photo_id in photo_ids:
        photo = db.photos.get(photo_id)
        if not photo:
            continue

        folder_path = folders.get(photo["folder_id"], "")
        base = os.path.splitext(photo["filename"])[0]
        xmp_path = os.path.join(folder_path, base + ".xmp")

        if not os.path.exists(xmp_path):
            continue

        # Serialize the sidecar read, DB reconciliation, and mtime stamp as
        # one writer transaction. Background migrations use the same SQLite
        # writer lock, so they cannot act on a pre-reconciliation association
        # snapshot between this read and the final xmp_mtime update.
        owns_transaction = not db.in_transaction
        if owns_transaction:
            db.begin_immediate()
        try:
            sidecar = _read_sidecar_keywords(db, photo_id, xmp_path)
            if sidecar is None:
                # Removed, unreadable or corrupt since the check above.
                # Reconciling would read that as a sidecar with no keywords
                # and untag every keyword the photo has.
                # An outer repair still needs its lock for the history comparison.
                if owns_transaction:
                    db.rollback()
                continue
            (
                xmp_keywords, xmp_keywords_by_key, imported_hierarchies,
                pending_removals, pending_hierarchical_removals,
            ) = sidecar
            pending_flat_only_removals = (
                pending_removals - pending_hierarchical_removals
            )

            # Get current DB keywords
            db_keywords = db.photo_keywords.get_for_photo(photo_id)
            db_keywords_by_key = {
                keyword_match_key(k["name"]): k for k in db_keywords
            }
            aliases_by_key = _confirmed_hierarchy_aliases(
                db, photo_id, xmp_keywords_by_key, imported_hierarchies,
                pending_hierarchical_removals,
            )
            resolved_ids = set()

            # A confirmed hierarchical alias is sufficient even when the
            # sidecar omits its flat dc:subject entry. Process both sources
            # so the removal pass cannot discard that linked location.
            for kw_key in xmp_keywords_by_key.keys() | aliases_by_key.keys():
                aliases = aliases_by_key.get(kw_key, set())
                if not aliases and kw_key in db_keywords_by_key:
                    continue
                imported_ids = sorted(aliases) if aliases else [
                    db.keywords.add(xmp_keywords_by_key[kw_key], _resolve_alias=True)
                ]
                for kid in imported_ids:
                    resolved_ids.add(kid)
                    # Reconciling from a sidecar cannot establish authorship.
                    keyword_tagging.tag_photo(db, 
                        photo_id,
                        kid,
                        source=KEYWORD_SOURCE_UNKNOWN,
                    )

            _untag_keywords_missing_from_sidecar(
                db, photo_id, db_keywords, xmp_keywords_by_key, resolved_ids,
                pending_flat_only_removals,
            )

            # Update xmp_mtime in the same transaction as reconciliation.
            xmp_mtime = os.path.getmtime(xmp_path)
            db.scanning.set_xmp_mtime(photo_id, xmp_mtime)
            if owns_transaction:
                db.commit()
        except Exception:  # broad: roll back only our transaction, then propagate every reconciliation error
            if owns_transaction:
                db.rollback()
            raise

        synced += 1
        log.info(
            "Synced XMP -> DB for photo %d: %d keywords", photo_id, len(xmp_keywords)
        )
    return synced
