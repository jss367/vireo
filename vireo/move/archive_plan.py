"""Build archive reviews from catalog metadata and a read-only filesystem inventory."""

import os
import re
import shutil
from collections import Counter, defaultdict
from pathlib import Path

from capture_time import _capture_datetime
from file_identity import catalog_folder_aliases, catalog_folder_path
from move.archive_files import Inventory, guard_root, safe_directory, signature, validate_name
from move.dates import _photo_capture_datetime
from services.local_folder import local_root_for_folder
from services.local_workspace import folder_has_local_workspace

LOCAL_DESTINATION = "Choose a destination outside a local working copy."


def local_copy_active(db, fid):
    return fid is not None and (local_root_for_folder(db, fid) is not None
                                or folder_has_local_workspace(db, fid)[0])


def check_destination(db, directory):
    """Refuse directories inside a managed local copy, even ones not cataloged yet.

    Discarding a local copy removes its whole directory tree, so files
    archived into a new subfolder there would lose their only copy.
    """
    fid = db.folders.id_by_path(directory)
    if fid is None:
        fid = db.folders.nearest_ancestor_id(directory)
    if local_copy_active(db, fid):
        raise ValueError(LOCAL_DESTINATION)


def ids(values):
    if not isinstance(values, list) or not values or any(type(i) is not int or i < 1 for i in values):
        raise ValueError("Select one or more items.")
    return set(values)


def scope(db, options):
    kind = options.get("scope")
    workspace = db.require_workspace_id()
    if kind == "catalog":
        return None, None, None
    if kind == "workspace":
        return workspace, None, None
    if kind == "folders":
        roots = ids(options.get("folders"))
        if db.workspace_folders.visible_ids(workspace, roots) != roots:
            raise ValueError("Select folders in this workspace.")
        folders = {fid for root in roots for fid in db.folders.subtree_ids(root)}
        return workspace, None, folders
    if kind == "selection":
        return workspace, ids(options.get("photos")), None
    if kind == "collection":
        cid = options.get("collection")
        collection = db.collections.get(cid) if type(cid) is int else None
        if not collection or collection["visual_json"]:
            raise ValueError("Select a nonvisual collection in this workspace.")
        return workspace, set(db.collections.get_photo_ids(cid)), None
    raise ValueError("Choose an archive scope.")


def validate(options):
    destination = options.get("destination")
    if not isinstance(destination, str) or not os.path.isabs(destination) or "\x00" in destination:
        raise ValueError("Choose an absolute destination on a local or mounted drive.")
    safe_directory(destination)
    template = options.get("template")
    if not isinstance(template, str) or not template or len(template) > 180:
        raise ValueError("Choose a folder layout.")
    literals = re.sub(r"%(?:Y|m|d)|\{(?:country|continent|place|type)\}", "", template)
    if any(c in literals for c in "%{}\\:") or len(template.split("/")) > 12:
        raise ValueError("Use only the listed tokens and forward slashes.")
    for part in template.split("/"):
        validate_name(part)
    if type(options.get("country_level", 1)) is not int or options.get("country_level", 1) not in (1, 2):
        raise ValueError("Choose a country level.")
    if "{continent}" in template and options.get("country_level") != 2:
        raise ValueError("Choose Continent / Country for this layout.")
    return {**options, "root": guard_root(destination)}


def target_folder(row, options, places):
    template = options["template"]
    taken = _capture_datetime(row)
    fallback = False
    if "%" in template:
        if taken is None:
            taken = _photo_capture_datetime(row)
            fallback = True
        if taken is None:
            return None, "date", "No capture or modification date."
        template = taken.strftime(template)
    parts = places.get(row["id"], [])
    level = options.get("country_level", 1)
    data = {
        "place": parts[-1] if parts else "",
        "country": parts[level - 1] if len(parts) >= level else "",
        "continent": parts[0] if len(parts) >= 2 else "",
        "type": Path(row["filename"]).suffix[1:].upper(),
    }
    for field in re.findall(r"\{(\w+)\}", template):
        if not data[field]:
            return None, "location", f"No {field} at the selected location level."
        validate_name(data[field])
    relative = template.format(**data)
    for part in relative.split("/"):
        validate_name(part)
    folder = os.path.join(options["destination"], *relative.split("/"))
    if fallback and options.get("use_modified") is not True:
        return folder, "date", "Missing capture date. Suggested path uses file modification time."
    return folder, "", "Using file modification time" if fallback else ""


def catalog_rows(db, workspace, selected, folders):
    """Keep large EXIF payloads out of memory between photos."""
    for row in db.archive.rows(workspace, selected):
        if folders is None or row["folder_id"] in folders:
            yield row


def locations(db, selected):
    return db.locations.get_photo_paths(db.locations.get_photo_leaves(list(selected)))


def base_record(row):
    return {"id": row["id"], "source": os.path.join(row["path"], row["filename"]),
            "target": "", "pair": row["companion_path"], "files": []}


class Planner:
    def __init__(self, db, options, guard):
        self.db = db
        self.options = options
        self.guard = guard
        self.inventory = Inventory(db, options["developed"])
        self.aliases = catalog_folder_aliases(db)
        self.destinations = {}
        self.guards = {}
        self.linked = {}

    def check_folder(self, fid):
        if fid is None:
            return
        if fid not in self.guards:
            self.guards[fid] = self.guard(self.db, fid)
        if self.guards[fid]:
            raise ValueError(self.guards[fid])

    def canonical(self, directory):
        if directory not in self.destinations:
            self.inventory.validate_dir(directory)
            target = catalog_folder_path(self.db, directory, aliases=self.aliases)
            check_destination(self.db, target)
            fid = self.db.folders.id_by_path(target)
            self.check_folder(fid)
            self.linked[target] = {row[0] for row in self.db.workspace_folders.direct_workspaces_for_folder(fid)} if fid else set()
            self.destinations[directory] = target
        return self.destinations[directory]

    def route(self, row, record, places, prior, reverse):
        name = row["filename"]
        validate_name(name)
        if prior:
            path = prior["source" if reverse else "target"]
            directory, target = os.path.split(path)
            validate_name(target)
            reason = ""
        else:
            directory, status, reason = target_folder(row, self.options, places)
            target = name
            if directory:
                record["target"] = os.path.join(directory, name)
            if status:
                return status, reason
        directory = self.canonical(directory)
        record["target"] = os.path.join(directory, target)
        if record["target"] == record["source"]:
            return "unchanged", "Already in place"
        self.check_folder(row["folder_id"])
        if self.linked[directory] and self.linked[directory] - self.db.archive.memberships(row["id"]):
            raise ValueError("This folder would share the photo with another workspace. Choose another destination.")
        desired = os.path.splitext(target)[0] if target != name else None
        status, detail = self.inventory.place(
            row, record, directory, not prior and self.options.get("rename") is True, desired)
        if prior and status == "ready":
            check_saved(record, prior, reverse)
        return status, " · ".join(filter(None, (detail, reason)))

    def inspect(self, row, places, prior=None, reverse=False):
        record = base_record(row)
        try:
            self.inventory.validate_dir(row["path"])
            validate_name(row["filename"])
            signature(record["source"])
            status, detail = self.route(row, record, places, prior, reverse)
        except FileNotFoundError as exc:
            status, detail = "missing", f"Missing file: {exc.filename}"
        except (OSError, ValueError) as exc:
            status, detail = "review", str(exc)
        record.update(status=status, detail=detail)
        return record


def check_saved(record, prior, reverse):
    if reverse:
        for item in prior["files"]:
            parent = os.path.dirname(item["source"])
            if not os.path.isdir(parent) or os.stat(parent).st_dev != item["signature"][0]:
                raise ValueError(f"Reconnect the original folder before reversing: {parent}")
        expected = {(f["target"], f["source"]): stamp for f, stamp in
                    zip(prior["files"], prior["completed"], strict=True)}
    else:
        expected = {(f["source"], f["target"]): f["signature"] for f in prior["files"]}
    actual = {(f["source"], f["target"]): f["signature"] for f in record["files"]}
    if actual != expected:
        raise ValueError("Source, destination or companions changed since the saved plan.")


def summarize(db, records, root):
    counts = Counter()
    folders = defaultdict(Counter)
    ready = []
    size = 0
    for r in records:
        counts[r["status"]] += 1
        if r["target"]:
            folders[os.path.dirname(r["target"])][r["status"]] += 1
        if r["status"] == "ready":
            ready.append(r["id"])
            size += sum(item["signature"][2] for item in r["files"])
    return {"total": len(records), "counts": counts, "folders": dict(folders),
            "bytes": size, "free": shutil.disk_usage(root[0]).free,
            "affected": db.archive.affected(ready, db.require_workspace_id())}


def build(db, store, options, guard, progress, *, parent=None, reverse=False, exclude=None):
    prior = {}
    if parent:
        original = store.get(parent)
        if exclude and (reverse or original["state"] != "review"):
            raise ValueError("Exclude photos from an unused plan only.")
        if not exclude and original["state"] == "review":
            raise ValueError("This plan has not run yet.")
        options = original["options"]
        prior = {r["id"]: r for r in store.records(parent, "moved" if reverse else "ready")}
        if exclude:
            omitted = ids(exclude)
            if not omitted <= prior.keys():
                raise ValueError("Only photos in this review can be excluded.")
            prior = {pid: item for pid, item in prior.items() if pid not in omitted}
        if not prior:
            raise ValueError("No eligible photos in this plan.")
        workspace = None if options["scope"] == "catalog" else db.require_workspace_id()
        selected, folders = set(prior), None
    else:
        workspace, selected, folders = scope(db, options)
    options = validate(options)
    planner = Planner(db, options, guard)
    if selected is None:
        selected = db.archive.selection(workspace, folders)
    places = locations(db, selected) if "{" in options["template"] and not prior else {}
    records = []
    for index, row in enumerate(catalog_rows(db, workspace, selected, folders)):
        if index % 100 == 0:
            progress(index, len(selected), "Checking folders and files")
        records.append(planner.inspect(row, places, prior.get(row["id"]), reverse))
    if len(records) != len(selected):
        raise ValueError("The catalog selection changed. Review a new plan.")
    progress(len(records), len(records), "Saving review")
    summary = summarize(db, records, options["root"])
    action = "reverse" if reverse else "resume" if parent else "organize"
    if exclude or (parent and not reverse and options["action"] == "reverse"):
        action = options["action"]
    with db.transaction():
        return store.save({**options, "action": action}, records, summary, parent)
