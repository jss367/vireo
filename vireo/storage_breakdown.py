"""Human-readable categories for storage outside the main cache counters."""

import os
import re

from services.storage_cleanup import cleanup_for, is_old_catalog
from services.storage_paths import location_id


def describe_auxiliary_storage(path, db_path):
    """Return a category and explanation; the original path remains visible."""
    name = os.path.basename(path)
    db_name = os.path.basename(db_path)
    if is_old_catalog(path, db_path):
        return "Old catalogs", "An earlier catalog may contain unique edits. Keep it unless you have verified your backup."
    if name in {
        "config.json", "models.json", "runtime.json", "runtime.lock", "runtime.json.tmp",
        "gui-clients", "gui-clients.lock", "hf-cache-access.lock", "labels_active.json", ".DS_Store",
    }:
        return "Application settings and support files", "Keep these settings and files that help Vireo and your system run."
    if name == "backups" or (
        name.startswith(db_name + ".bak")
        or re.fullmatch(re.escape(db_name) + r"\.pre-v\d+\.bak", name)
    ):
        return "Catalog backups", "Daily catalog backups, and snapshots from upgrades and restores. Restore one from Settings."
    if path in (f"{db_path}-wal", f"{db_path}-shm", f"{db_path}-journal"):
        return "Database support files", "Live database transaction and coordination files. Keep these with the catalog."
    descriptions = {
        "originals": ("Full-resolution renders", "Generated full-resolution images, including display and paired-photo renders."),
        "staging": ("Local import originals", "Photos kept locally for review or import recovery; these may be the only remaining copies."),
        "taxonomy": ("Species reference data", "Species names and classification reference data."),
        "taxonomy.json": ("Species reference data", "Species names and classification reference data."),
        "aba_checklist.json": ("ABA Checklist", "Your copy of the ABA Checklist supplies bird rarity codes. Download it again in Highlights → Checklist."),
        "external-edits": ("External editor files", "Images prepared for or returned from an external editor."),
        "external-dng": ("External editor files", "Converted files saved by earlier versions of Vireo."),
        "edit-masks": ("Editing masks", "Masks used by photo edits."),
        "local-folders": ("Managed local originals", "Shared folder copies and sync records. Use Work Locally to sync or discard."),
        "local-workspaces": ("Managed local originals", "Whole-library local copies and sync records. Use Work Locally to sync or discard."),
        "computation-cache": ("Saved computation results", "Stored analysis results used to reuse previous computations."),
        "card_cleanup": ("Memory card cleanup records", "Records used to track memory card cleanup."),
        "inat-uploads": ("iNaturalist transfer files", "Images prepared for iNaturalist uploads and exports."),
        "inat-exports": ("iNaturalist transfer files", "Images prepared for iNaturalist uploads and exports."),
        "website-renders": ("Website photo renders", "Finished website JPEGs, kept so publishing again renders only photos that changed."),
        "encounter-evaluation": ("Encounter evaluation results", "Saved test runs and review data. Check for manual reviews before removing old runs."),
        "com.vireo.app": ("Application logs", "Desktop diagnostics. Clearing older logs keeps the current log."),
        "tol-artifacts": ("Species identification data", "Tree of Life reference files. Vireo could not verify these as an unused download."),
        "masks": ("Additional mask files", "Data outside the tracked mask totals. Use Masks to manage tracked variants."),
        "labels": ("Species lists", "Regional species lists for identification. Manage saved lists in Settings."),
        "logs": ("Application logs", "Diagnostic logs from Vireo."),
    }
    if name in descriptions:
        return descriptions[name]
    if re.fullmatch(r"pipeline_results_ws[1-9][0-9]*\.json", name):
        return "Processing results", "Saved encounter and burst results for the library."
    if re.fullmatch(r"culling_results_ws[1-9][0-9]*\.json", name):
        return "Culling results", "Saved keeper recommendations for the library."
    if re.search(r"\.log(?:\.\d+)?$", name):
        return "Application logs", "Diagnostic logs from Vireo."
    return "Other files", "Vireo could not identify these files. Inspect them before removing anything."


def group_auxiliary_storage(entries, db_path):
    """Group measured paths without losing their individual sizes or names."""
    categories = {}
    for entry in entries:
        path = entry["path"]
        name, description = describe_auxiliary_storage(path, db_path)
        item = {**entry, "location": location_id(path)}
        cleanup = cleanup_for(path, db_path)
        if cleanup and cleanup.size <= entry["size"]:
            item["cleanup"] = {"kind": cleanup.kind, "size": cleanup.size, "token": cleanup.token}
            if cleanup.kind == "species":
                name = "Unused species identification data"
                description = ("No installed model uses these BioCLIP 2.5 reference files. "
                               "You can download them again with the model.")
            elif cleanup.kind == "logs" and os.path.isfile(path):
                description = "An older diagnostic log. Clearing it keeps the current log."
        category = categories.setdefault(name, {
            "name": name, "size": 0, "entries": [],
            "action": {
                "Application settings and support files": "keep",
                "Database support files": "keep",
                "Species lists": "labels",
                "Additional mask files": "masks",
                "Other files": "inspect",
            }.get(name, "review"),
        })
        category["size"] += entry["size"]
        category["entries"].append({**item, "description": description})
    for category in categories.values():
        category["entries"].sort(key=lambda entry: (-entry["size"], entry["path"]))
    return sorted(categories.values(), key=lambda category: (-category["size"], category["name"]))
