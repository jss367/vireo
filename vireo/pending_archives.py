"""Durable originals awaiting the user's decision to send them to the NAS.

These records do not expire with job history or preview caches. The source
directory is exclusive to one import (including its recovery retries).
"""

import contextlib
import json
import logging
import os

from path_guard import contains_resolved
from services import workspace_folders

LIVE_STATUSES = {"running", "queued", "pausing", "paused"}

log = logging.getLogger(__name__)


def _staging_archive_id(managed_staging_root):
    """The pending-transfer id of an import's staging root (its folder name)."""
    return os.path.basename(os.path.normpath(managed_staging_root))


def retain_unsent_staging(db, target, reason):
    """Offer an import's staged originals in Send to NAS when its automatic move did not finish.

    ``target`` is the move target the import snapshotted when it was
    enqueued (``plan_staged_import``), whose ``managed_staging_root`` holds
    one folder named after the final destination. Records the same transfer
    a deferred import records, so the Send to NAS banner lists these photos
    and moves them with the saved target, never today's Settings. ``reason``
    says why the automatic move did not finish; the banner shows it.

    Returns the transfer id, or None when nothing is left in staging.
    """
    root = target.get("managed_staging_root")
    if not root:
        return None
    try:
        with os.scandir(root) as entries:
            leaves = [entry for entry in entries if entry.is_dir(follow_symlinks=False)]
    except FileNotFoundError:
        return None
    if len(leaves) != 1:
        log.warning("Staging root %s holds %d folders; not offering it in Send to NAS",
                    root, len(leaves))
        return None
    leaf = leaves[0]
    archive_id = _staging_archive_id(root)
    destination = os.path.join(target["mount_path"], leaf.name)
    with db.transaction():
        db.pending_archives.register(archive_id, destination, leaf.path, dict(target))
        db.pending_archives.set_state(archive_id, "pending", reason)
    return archive_id


def complete_if_sent(db, managed_staging_root):
    """Close an import's pending transfer once its staging root is gone.

    A chained move removes the staging folders it emptied. When the last one
    goes, nothing is left to send, so a transfer an earlier failed move
    recorded no longer belongs in the Send to NAS banner. A no-op when no
    transfer was recorded or the root still holds files.
    """
    if os.path.exists(managed_staging_root):
        return
    with db.transaction():
        db.pending_archives.set_state(_staging_archive_id(managed_staging_root), "complete")


def register_pending_archive(db, archive_id, destination, staging_destination, target):
    with db.transaction():
        db.pending_archives.register(archive_id, destination, staging_destination, target)


def get_pending_archive(db, archive_id):
    row = db.pending_archives.get(archive_id)
    return dict(row) if row else None


def active_archive_jobs(runner, workspace_id):
    # A move must wait for processing, exports, deletions, and other writers.
    # Jobs that touch no photo or folder path opt out through
    # blocks_local_transitions (jobs.CATALOG_INDEPENDENT_JOB_TYPES).
    return [j for j in runner.list_jobs()
            if j.get("workspace_id") == workspace_id
            and j.get("status") in LIVE_STATUSES
            and j.get("blocks_local_transitions", True)
            # Jobs that step aside for a transfer; see job_runner.turns.
            and not j.get("parked") and not j.get("yields_turn")]


def _check_archive_mount_confirmation(identities, confirmed_identities):
    """A caller's explicit confirmation must match saved evidence and the live mount.

    Matching only the live snapshot is not enough: another tab may have recorded
    different identities between proposal and submission, and the mount may have
    since reverted to the one named on the original prompt. Reject when the
    confirmation names an identity that already differs from what is saved, so
    the stale tab never dispatches a transfer that the worker would reject.
    """
    from import_staging import _archive_mount_identities

    if (not isinstance(confirmed_identities, dict) or not confirmed_identities
            or not confirmed_identities.keys() <= identities.keys()):
        raise ValueError("The NAS destination changed since confirmation. Try Send to NAS again to review it.")
    saved = json.loads(json.dumps({root: identities[root] for root in confirmed_identities}))
    if confirmed_identities != saved:
        raise ValueError("The NAS destination changed since confirmation. Try Send to NAS again to review it.")
    current = _archive_mount_identities({root: True for root in confirmed_identities})
    if (any(identity is None for identity in current.values())
            or confirmed_identities != json.loads(json.dumps(current))):
        raise ValueError("The NAS destination changed since confirmation. Try Send to NAS again to review it.")


def prepare_archive_mount(db, archive, confirmed_identities=None):
    """Offer explicit recovery of missing evidence, never replace known evidence.

    Confirmation is bound to the live identities shown to the caller. The
    transfer will check the persisted identities again before copying and
    before committing the move.
    """
    from import_staging import _archive_mount_identities, check_staged_mount

    target = json.loads(archive["target_json"])
    if target.get("transport") != "mounted":
        return None
    identities = target.get("mount_identities") or {}
    missing = [root for root, identity in identities.items() if identity is None]
    if not missing:
        if confirmed_identities is not None:
            _check_archive_mount_confirmation(identities, confirmed_identities)
        return None
    baseline = target.get("mount_baseline") or {}
    current = _archive_mount_identities({root: True for root in missing})
    proposed = {**identities, **current}
    # Check availability and all known identities before offering recovery.
    check_staged_mount(archive["destination"], baseline, proposed)
    proposal = json.loads(json.dumps(current))
    if confirmed_identities is None:
        return proposal
    if confirmed_identities != proposal:
        raise ValueError("The NAS destination changed since confirmation. Try Send to NAS again to review it.")
    target["mount_identities"] = proposed
    with db.transaction():
        db.pending_archives.update_target(archive["id"], target)
    archive["target_json"] = json.dumps(target)
    return None


def send_pending_archive(db, archive, *, vireo_dir, guard_folder, progress_cb, control=None, verification_cb=None):
    """Move the remaining directory through the verified move implementation.

    The saved target is authoritative; never resolve the destination from
    today's Settings or from a caller-supplied path. Move the whole import
    root so retained originals, sidecars, and published files travel together.
    """
    import config
    import move
    from import_staging import check_staged_mount

    source = archive["staging_destination"]
    target = json.loads(archive["target_json"])
    root = target["managed_staging_root"]
    root_real, source_real = os.path.realpath(root), os.path.realpath(source)
    if (not contains_resolved(os.path.realpath(os.path.join(vireo_dir, "staging")), root_real)
            or not contains_resolved(root_real, source_real)
            or os.path.realpath(os.path.dirname(source)) != root_real
            or source_real == root_real):
        raise ValueError("The local originals no longer match their saved location.")
    if not os.path.isdir(source):
        raise ValueError("Local originals are unavailable. Reconnect their storage before sending to NAS.")
    folder_id = workspace_folders.add_folder(db, source)
    error = guard_folder(db, folder_id)
    if error:
        raise ValueError(error)
    destination = target["mount_path"]
    remote = None
    check_mount = None
    if target.get("transport") == "mounted":
        def check_mount():
            check_staged_mount(archive["destination"], target.get("mount_baseline"), target.get("mount_identities"))
        check_mount()
    else:
        effective = db.get_effective_config(config.load())
        rsync = move.resolve_rsync_bin(effective.get("rsync_bin", "") or "")
        ssh = move.resolve_ssh_bin(effective.get("ssh_bin", "") or "")
        if not rsync or not move.is_gnu_rsync(rsync) or not ssh:
            raise ValueError("GNU rsync and OpenSSH are required to send to this NAS target.")
        remote = move.build_remote_move_spec(target, "", rsync, ssh)
    result = move.move_folder(
        db, folder_id, destination, progress_cb=progress_cb,
        merge=True, remote=remote, allow_tracked_merge=True,
        **({"verification_cb": verification_cb} if verification_cb else {}),
        thumb_cache_dir=os.path.join(vireo_dir, "thumbnails"),
        **({"control": control} if control else {}),
        **({"pre_commit_check": check_mount} if check_mount else {}),
    )
    if result.get("errors") or result.get("needs_merge"):
        raise ValueError("; ".join(result.get("errors") or ["The NAS transfer needs attention."]))
    # No rmtree: only verified move_folder may delete originals. Empty import
    # parents can be removed after successful catalog publication.
    with contextlib.suppress(OSError):
        os.rmdir(root)
    summary = "Remaining photos sent to NAS"
    if result.get("destination_changed"):
        summary = f"NAS copy could not be confirmed. Check the originals kept at {source}. {result['cleanup_error']}"
    elif result.get("cleanup_error"):
        summary += f"; local cleanup needs attention at {source}: {result['cleanup_error']}"
    return {**result, "ok": True, "summary": summary}
