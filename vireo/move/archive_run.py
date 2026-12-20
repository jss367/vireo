"""Execute only approved archive entries, stopping on the first changed file."""

import os
from contextlib import ExitStack

from move.archive_files import guard_root, safe_directory, signature
from move.archive_plan import Planner, locations, scope, target_folder
from move.transfer import _copy_and_verify
from pipeline_locks import release_archive_destination, try_reserve_archive_destination
from services.local_folder import local_root_for_folder
from services.local_workspace import folder_has_local_workspace, stage_boundary_lock


def check_files(record, evidence=None):
    for index, item in enumerate(record["files"]):
        if signature(item["source"]) != item["signature"]:
            raise ValueError(f"Source changed: {item['source']}")
        if evidence is not None and signature(item["target"]) != evidence[index]:
            raise ValueError(f"Copy changed: {item['target']}")
        if evidence is None and os.path.lexists(item["target"]):
            raise ValueError(f"Destination occupied: {item['target']}")


def copy_group(record):
    """A failed transfer leaves all originals, even if some copies succeeded."""
    check_files(record)
    evidence = []
    for item in record["files"]:
        dest = item["target"]
        parent = os.path.dirname(dest)
        root = item["root"]
        safe_directory(parent)
        if guard_root(root[0]) != root or guard_root(parent)[1] != root[1]:
            raise ValueError(f"Destination volume or folder changed: {parent}")
        os.makedirs(parent, exist_ok=True)
        safe_directory(parent)
        if os.stat(parent).st_dev != root[1]:
            raise ValueError(f"Destination volume changed: {parent}")
        if not _copy_and_verify(item["source"], dest):
            raise ValueError(f"Verification failed: {dest}")
        evidence.append(signature(dest))
    check_files(record, evidence)
    return evidence


def update_catalog(db, row, record, plan, evidence):
    parent = os.path.dirname(record["target"])
    with stage_boundary_lock():
        for fid in (row["folder_id"], db.folders.id_by_path(parent)):
            if fid is not None and (local_root_for_folder(db, fid) is not None
                                    or folder_has_local_workspace(db, fid)[0]):
                raise ValueError("A local copy is active. Sync it before moving photos.")
        with db.transaction():
            db.moves_merge.insert_folder_if_absent(
                parent, os.path.basename(parent), db.folders.nearest_ancestor_id(parent))
            fid = db.folders.id_by_path(parent)
            visible = db.archive.memberships(record["id"])
            linked = {r[0] for r in db.workspace_folders.direct_workspaces_for_folder(fid)}
            if linked - visible:
                raise ValueError("Destination workspace access changed. Review a new plan.")
            if plan["options"]["scope"] != "catalog" and db.require_workspace_id() not in visible:
                raise ValueError("The photo left this workspace.")
            # Preserve access to these photos only. A folder grant would
            # silently add unrelated destination siblings to a workspace.
            for workspace in visible:
                db.photo_visibility.grant(workspace, [record["id"]])
            db.archive.repoint(record, fid)
            db.archive_plans.completed(plan["id"], record["id"], evidence)


def verify_plan(db, plan, records, guard, progress):
    """Re-inventory the whole approved subset before the first write."""
    options = plan["options"]
    if guard_root(options["root"][0]) != options["root"]:
        raise ValueError("The destination volume or directory changed.")
    if options["action"] != "organize":
        workspace = None if options["scope"] == "catalog" else db.require_workspace_id()
        selected = folders = None
    else:
        workspace, selected, folders = scope(db, options)
    if selected is not None and not records.keys() <= selected:
        raise ValueError("Photos left the reviewed selection.")
    planner = Planner(db, options, guard)
    places = locations(db, records) if "{" in options["template"] else {}
    rows = {}
    for index, row in enumerate(db.archive.rows(workspace, records)):
        if index % 100 == 0:
            progress(index, len(records), "Rechecking approved files")
        saved = records[row["id"]]
        if folders is not None and row["folder_id"] not in folders:
            raise ValueError("A photo left the selected folders.")
        if options["action"] == "organize":
            directory, status, _ = target_folder(row, options, places)
            if status or planner.canonical(directory) != os.path.dirname(saved["target"]):
                raise ValueError("Date or location changed. Analyze the archive again.")
        checked = planner.inspect(row, places, saved)
        if checked["status"] != "ready" or checked["pair"] != saved["pair"]:
            raise ValueError(f"Plan changed for {saved['source']}. {checked['detail']}")
        rows[row["id"]] = {"folder_id": row["folder_id"]}
    if len(rows) != len(records):
        raise ValueError("Photos left the workspace or catalog. Analyze again.")
    if db.archive.affected(records, db.require_workspace_id()) != plan["summary"]["affected"]:
        raise ValueError("Other workspace access changed. Review a new plan.")
    return rows


def transfer(db, plan, records, rows, progress):
    moved = 0
    for pid, record in records.items():
        progress(moved, len(records), "Copying and verifying originals")
        safe_directory(os.path.dirname(record["source"]))
        evidence = copy_group(record)
        update_catalog(db, rows[pid], record, plan, evidence)
        # Only the exact verified paths are ever removed. Do not sweep
        # directories or infer which newly appeared files might belong.
        check_files(record, evidence)
        for index, item in enumerate(record["files"]):
            if (signature(item["source"]) != item["signature"]
                    or signature(item["target"]) != evidence[index]):
                raise ValueError("File changed after copying. Remaining originals were kept.")
            os.unlink(item["source"])
        moved += 1
    return moved


def execute(db, store, plan, guard, progress, job_id, invalidate):
    pid = plan["id"]
    records = {r["id"]: r for r in store.records(pid, "ready")}
    if not records or len(records) != plan["summary"]["counts"].get("ready"):
        raise ValueError("No pending changes. Review another plan.")
    with ExitStack() as stack:
        destination = plan["options"]["destination"]
        if not try_reserve_archive_destination(destination):
            raise ValueError("Another job is using this destination.")
        stack.callback(release_archive_destination, destination)
        store.claim(pid, job_id)
        result = "interrupted"
        try:
            rows = verify_plan(db, plan, records, guard, progress)
            moved = transfer(db, plan, records, rows, progress)
            result = "finished"
            return {"ok": True, "moved": moved, "plan_id": pid}
        finally:
            store.finish(pid, result)
            with db.transaction():
                db.folders.update_counts()
            db.invalidate_new_images_cache_for_workspace(db.require_workspace_id())
            db.invalidate_new_images_cache_for_workspaces([w["id"] for w in plan["summary"]["affected"]])
            invalidate()
