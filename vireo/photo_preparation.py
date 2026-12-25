"""Private publication measurements and recent comparisons, shared by all destinations.

A comparison describes a set of candidates. A measurement describes exactly one
source and rendering, so a new challenger or a narrower trip can reuse it.
The catalog is authoritative. Lost or unreadable cache entries cost a recompute.
"""

import json
import logging
import os
import threading
from pathlib import Path

from artifact_flight import atomic_write_bytes
from site_selections import _digest, _settings, catalog_inputs
from sql_chunks import chunked

log = logging.getLogger(__name__)
_WRITE_LOCK = threading.Lock()
_MAX_SCOPES = 12


def _read(path):
    try:
        data = json.loads(path.read_bytes())
        content = data["content"]
        if data["checksum"] == _digest(content) and isinstance(content, dict):
            return content
    except FileNotFoundError:
        pass
    except (OSError, ValueError, KeyError, TypeError, RecursionError):
        log.warning("Could not read photo preparation. Recomputing.", exc_info=True)
    return {}


def _scope(entry, photos):
    return _digest((entry.get("taxon_id"), sorted(p["id"] for p in photos)))


def _ranking(entry, photos):
    decision = entry.get("best_decision") or {}
    # Compact cards omit false flags. Life List and Highlights can order
    # the same candidates differently (e.g. one frame per burst first).
    return _digest((decision.get("tied_photo_ids") or [],
                    sorted((p["id"], p.get("highlight_score"), p.get("highlight_rank"),
                            p.get("flag") or "none", p.get("species_presence") or "subject",
                            bool(p.get("scored_on_other_subject"))) for p in photos)))


class PreparationCache:
    def __init__(self, run, cache_dir):
        self.db = run.db
        catalog = _digest(os.path.abspath(run.db._db_path))[:20]
        self.root = Path(cache_dir) / "photo-preparation" / f"{catalog}-{run.db.catalog_key}"
        self.settings = _digest(_settings(run))
        self.pending = {}
        self.path = None
        self.inputs = {}
        self.stamps = {}
        self.records = {}
        self.hits = set()
        self.complete = True

    def _path(self, species):
        return self.root / (_digest(species.casefold()) + ".json")

    def known(self, species):
        return self._path(species).is_file()

    def status(self, entry, photos):
        """Check catalog inputs without opening originals. Jobs also verify files."""
        if not photos or not entry.get("species"):
            return None
        data = _read(self._path(entry["species"]))
        groups = data.get("groups", {})
        if not groups:
            return None
        record = groups.get(_scope(entry, photos))
        if record is None:
            # Highlights has no taxon ID. A name alone never authorizes
            # reuse across rows, even if the candidate counts match.
            current = {p["id"] for p in photos}
            compatible = [g for g in groups.values() if g["taxon"] == entry.get("taxon_id")
                          or "taxon_id" not in entry or g["highlights"]]
            matches = [g for g in compatible if set(g["ids"]) == current]
            if len(matches) != 1:
                sizes = [len(g["ids"]) for g in compatible if set(g["ids"]) < current]
                return {"state": "new", "count": len(current) - max(sizes)} if sizes else None
            record = matches[0]
        if record["settings"] != self.settings or record["ranking"] != _ranking(entry, photos):
            return {"state": "changed"}
        for batch in chunked(list(record["inputs"]), 128):
            current = catalog_inputs(self.db, [int(pid) for pid in batch])
            if not current or any(current[int(pid)] != record["inputs"][pid] for pid in batch):
                return {"state": "changed"}
        result = record["result"]
        if any(pid not in record["ids"] for pid in (result.get("primary"), result.get("inat")) if pid):
            return None
        ids = {result.get("primary"), result.get("inat")}
        return {**result, "photos": [
            {k: p.get(k) for k in ("id", "filename", "timestamp", "location_name")} for p in photos if p["id"] in ids
        ]}

    def attach(self, entry, photos):
        status = self.status(entry, photos)
        if status:
            entry["preparation"] = status

    def begin(self, entry):
        self.path = self._path(entry["species"]) if entry.get("species") else None
        self.inputs = {}
        self.stamps = {}
        self.complete = True
        self.records = _read(self.path).get("photos", {}) if self.path else {}

    def register(self, pid, catalog, source):
        self.inputs[str(pid)] = catalog
        self.stamps[pid] = _digest((self.settings, catalog, source))

    def get(self, pid, kind):
        row = self.records.get(str(pid))
        if row and pid in self.stamps and row["stamp"] == self.stamps[pid] and kind in row:
            self.hits.add(pid)
            return row[kind]
        return None

    def put(self, pid, kind, value):
        if self.path is None or pid not in self.stamps:
            return
        row = self.records.get(str(pid), {})
        if row.get("stamp") != self.stamps[pid]:
            row = {"stamp": self.stamps[pid]}
        row[kind] = value
        self.records[str(pid)] = row
        self._pending()["photos"][str(pid)] = row

    def _pending(self):
        return self.pending.setdefault(self.path, {"photos": {}, "groups": {}})

    def remember(self, entry, result):
        if self.path is None or not self.complete or not self.inputs:
            return
        photos = entry["photos"]
        self._pending()["groups"][_scope(entry, photos)] = {
            "ids": [p["id"] for p in photos], "taxon": entry.get("taxon_id"),
            "highlights": "taxon_id" not in entry,
            "inputs": self.inputs, "ranking": _ranking(entry, photos),
            "settings": self.settings, "result": result,
        }

    def save(self):
        """Merge concurrent jobs, keeping several trips without retaining old edits forever."""
        for path, changes in self.pending.items():
            try:
                with _WRITE_LOCK:
                    data = _read(path)
                    groups = data.setdefault("groups", {})
                    for key, group in changes["groups"].items():
                        groups.pop(key, None)
                        groups[key] = group
                    while len(groups) > _MAX_SCOPES:
                        del groups[next(iter(groups))]
                    ids = {str(pid) for group in groups.values() for pid in group["ids"]}
                    photos = data.setdefault("photos", {})
                    photos.update(changes["photos"])
                    data["photos"] = {k: v for k, v in photos.items() if k in ids}
                    payload = {"content": data, "checksum": _digest(data)}
                    atomic_write_bytes(json.dumps(payload).encode(), str(path))
            except (OSError, ValueError):
                log.warning("Could not save photo preparation.", exc_info=True)
        self.pending.clear()
