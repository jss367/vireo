"""Carry analysis provenance through the same catalog commit as the verified copy."""

import json
import os
import sys
import unicodedata
import uuid
from collections import Counter
from dataclasses import asdict

from analysis_moves import digest_file, observe
from services.volumes import network_volume_roots, path_on_network_volume

from .mounted_verify import _file_signature


def _local(path, roots):
    # Outside macOS only assume a local filesystem on a known local root device.
    if sys.platform == "darwin":
        return not path_on_network_volume(path, roots)
    if sys.platform.startswith("linux"):
        try:
            return os.stat(path).st_dev == os.stat("/").st_dev
        except OSError:
            return False
    return False


def _candidate(root, row):
    path = os.path.join(row["folder_path"], row["filename"])
    if os.path.basename(path) != row["filename"]:
        return None
    relative = os.path.relpath(path, root)
    if relative == ".." or relative.startswith(".." + os.sep):
        return None
    return relative


class AnalysisMoves:
    def __init__(self, db, root, rows):
        """``rows`` are the catalog photos under ``root`` the move carries."""
        self.db = db
        self.attempt = uuid.uuid4().hex
        rows = list(rows)
        ids = db.moves_merge.analyzed_move_ids(row["id"] for row in rows)
        self.paths = {row["id"]: name for row in rows
                      if row["id"] in ids and (name := _candidate(root, row))}
        self.root = root
        self.before = {}
        self.results = {}
        self.records = []
        self.roots = network_volume_roots() if self.paths else None
        names = Counter(unicodedata.normalize("NFC", name).casefold() for name in self.paths.values())
        if self.paths and _local(root, self.roots):
            for pid, name in self.paths.items():
                if names[unicodedata.normalize("NFC", name).casefold()] != 1:
                    continue
                try:
                    path = os.path.join(root, name)
                    state = observe(path)
                    if state.realpath == os.path.join(os.path.realpath(root), name):
                        self.before[pid] = state
                except OSError:
                    continue

    def prepare(self, transfer, progress, control):
        """Run before the noncancelable commit. A resume replaces this attempt's observations."""
        if not self.paths:
            return
        self.records.clear()
        old = self.db.moves_merge.analysis_moves(self.paths)
        target = transfer.target
        dest = target.merge_reconcile_base if target.merge_into_tracked is not None else target.catalog_path
        local = not transfer.remote and _local(dest, self.roots)
        for index, (pid, name) in enumerate(self.paths.items()):
            if control:
                control.checkpoint()
            progress(index, len(self.paths), name, "Checking analysis sources")
            self.results[pid] = "unverified_source"
            if pid not in self.before:
                continue
            try:
                self._prepare_one(pid, name, transfer, dest, local, old.get(pid), control)
            except OSError:
                self.results[pid] = "source_unavailable"

    def _prepare_one(self, pid, name, transfer, dest, local, old, control):
        path = os.path.join(self.root, name)
        before = self.before[pid]
        if (transfer.source_record.get(name) != _file_signature(path) or observe(path) != before):
            self.results[pid] = "source_changed"
            return
        ancestors = [asdict(before)]
        if old and old["confirmed"] and old["pin"] and json.loads(old["pin"]) == ancestors[0]:
            ancestors.extend(json.loads(old["ancestors"]))
        destination = os.path.join(dest, name)
        pin = digest = None
        if local:
            entry = transfer.destination_record.get(name)
            state = observe(destination)
            if (not entry or state.realpath != os.path.join(os.path.realpath(dest), name)
                    or entry[1] != _file_signature(destination) or state.size != before.size):
                self.results[pid] = "destination_changed"
                return
            pin = json.dumps(asdict(state))
        else:
            digest = digest_file(path, before, control.checkpoint if control else None)
        self.records.append((destination, self.attempt, json.dumps(ancestors), pin, digest,
                             before.size, pid, *os.path.split(destination)))
        self.results[pid] = "bound" if pin else "pending"

    def stage(self):
        self.db.moves_merge.stage_analysis_moves(self.paths, self.records)

    def finish(self, complete):
        if self.records and complete:
            with self.db.transaction():
                self.db.moves_merge.confirm_analysis_moves(self.attempt)
        rows = self.db.moves_merge.analysis_moves(self.paths)
        outcomes = []
        for pid, reason in self.results.items():
            status = "unassociated"
            if reason in ("bound", "pending"):
                row = rows.get(pid)
                if not row or row["attempt"] != self.attempt:
                    reason = "mapping_not_retained"
                elif not row["confirmed"]:
                    reason = "incomplete_move"
                else:
                    status = reason
                    reason = "verified_local_copy" if status == "bound" else "verify_mounted_bytes_on_use"
            outcomes.append(dict(photo_id=pid, status=status, reason=reason))
        counts = Counter(row["status"] for row in outcomes)
        return {**{k: counts[k] for k in ("pending", "bound", "unassociated")}, "photos": outcomes}
