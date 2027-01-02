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
from edit_recipe import normalize_recipe
from publication_quality import REVIEW_EVIDENCE, framed_subject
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


def recommendation_ids(result):
    """Include an optional comparison without changing either destination's default."""
    return {result[key] for key in ("primary", "inat", "alternative") if result.get(key)}


def _ranking(entry, photos):
    decision = entry.get("best_decision") or {}
    # Compact cards omit false flags. Life List and Highlights can order
    # the same candidates differently (e.g. one frame per burst first).
    publication_id = decision.get("photo_id") if decision.get("kind") == "publication" else None
    return _digest((publication_id, bool(decision.get("agent_selected")), decision.get("tied_photo_ids") or [],
                    sorted((p["id"], p.get("highlight_score"), p.get("highlight_rank"),
                            p.get("flag") or "none", p.get("species_presence") or "subject",
                            bool(p.get("scored_on_other_subject")), bool(p.get("eye_reliable"))) for p in photos)))


def _saved_crop_change(render, recipe):
    """Only a saved crop can change how a whole-frame detection is measured."""
    if not (recipe or {}).get("crop"):
        return None
    if not render or "box" not in render:
        return "Vireo needs to check the subject in a saved crop."
    box = render["box"]
    if framed_subject(box, recipe) != box:
        return "The detector outlined the whole photo. Vireo now checks the subject inside your saved crop."
    return None


def _exposure_change(render, recipe):
    # Even a decision to keep the unedited original may change. A saved
    # edit bypasses automatic tone comparisons altogether.
    if not recipe:
        return "Vireo needs to recheck automatic edits for highlight detail and subject exposure."
    return None


def _background_change(render, recipe):
    # The new color check can favor an edit even when the old comparison
    # kept the original. Smoothing is only considered after that comparison.
    if not recipe:
        return "Vireo needs to recheck bright colors and background noise in automatic edits."
    return None


def _noise_change(render, recipe):
    if not recipe:
        return "Vireo needs to recheck noise in automatic edits at full resolution."
    return None


def _crop_change(render, recipe):
    if not recipe:
        return "Vireo needs to recheck automatic crops of small and dark subjects."
    return None


# Only list changes confined to the render step. Each check must cover
# every challenger, including photos that lost or failed the quality check.
# A gap (ranking, sampling or any unclassified change) stops reuse entirely.
_RENDER_CHANGES = {4: _saved_crop_change, 5: _exposure_change, 6: _background_change, 11: _exposure_change,
                   12: _exposure_change, 13: _noise_change, 15: _crop_change}


def _compatible_settings(settings):
    version, *other = settings
    checks = ()
    previous = {}
    while version in _RENDER_CHANGES:
        checks = (_RENDER_CHANGES[version], *checks)
        version -= 1
        previous[_digest((version, *other))] = checks
    return previous


def _render_change(checks, render, recipe):
    for check in checks:
        if reason := check(render, recipe):
            return reason
    return None


def _comparison_render(data, record, pid):
    # Trips share one measurement per photo. Another trip may have replaced
    # it after an edit. Never let that box clear a different comparison.
    row = data.get("photos", {}).get(pid, {})
    expected = record["inputs"][pid]
    if "catalog" in row:
        return row.get("render") if row["catalog"] == expected else None
    if any(group["inputs"].get(pid, expected) != expected for group in data["groups"].values()):
        return None
    return row.get("render")


class PreparationCache:
    def __init__(self, run, cache_dir):
        self.db = run.db
        catalog = _digest(os.path.abspath(run.db._db_path))[:20]
        self.root = Path(cache_dir) / "photo-preparation" / f"{catalog}-{run.db.catalog_key}"
        settings = _settings(run)
        self.settings = _digest(settings)
        self.weights = run.representative_weights
        self.previous = _compatible_settings(settings)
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
        if reason := self._change_reason(record, data, entry, photos):
            return {"state": "changed", "reason": reason}
        result = record["result"]
        ids = recommendation_ids(result)
        if not ids.issubset(record["ids"]):
            return None
        return {**result, "photos": [
            {k: p.get(k) for k in ("id", "filename", "timestamp", "location_name", "offline")} for p in photos if p["id"] in ids
        ]}

    def _change_reason(self, record, data, entry, photos):
        checks = self.previous.get(record["settings"])
        if record["settings"] != self.settings and not checks:
            return "The photo selection rules, settings or models changed."
        if record.get("weights") != self.weights or record["ranking"] != _ranking(entry, photos):
            return "The photo ranking or your picks changed."
        for batch in chunked(list(record["inputs"]), 128):
            ids = [int(pid) for pid in batch]
            rows = self.db.photos.publication_inputs(ids)
            current = catalog_inputs(self.db, ids, rows)
            if not current or any(current[int(pid)] != record["inputs"][pid] for pid in batch):
                return "A photo, its edits or its subject information changed."
            if checks:
                for pid in batch:
                    render = _comparison_render(data, record, pid)
                    try:
                        recipe = normalize_recipe(rows[int(pid)]["recipe_json"])
                    except (ValueError, TypeError, OverflowError):
                        return "Vireo could not verify a saved edit."
                    if reason := _render_change(checks, render, recipe):
                        return reason
        return None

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

    def begin_review(self, entry):
        """Keep private review measurements independent of destination selections."""
        self.begin(entry)
        if self.path is None:
            raise ValueError("Choose a species before starting a review.")
        self.path = self.root / ("review-" + self.path.name)
        self.records = _read(self.path).get("photos", {})
        self._pending()["groups"]["review"] = {"ids": [p["id"] for p in entry["photos"]]}

    def begin_selection(self, entries):
        """Reuse and keep the edits of exact photos chosen across species.

        Nothing is compared, so each photo stands alone: one that its own
        species already measured needs no second look. Save as often as you
        like, because an interrupted run leaves only finished photos behind.
        """
        self.path = self.root / "selection.json"
        self.inputs = {}
        self.stamps = {}
        self.records = {}
        species = dict.fromkeys(self._path(e["species"]) for e in entries if e.get("species"))
        for path in (*species, self.path):
            self.records.update(_read(path).get("photos", {}))
        ids = sorted({p["id"] for e in entries for p in e["photos"]})
        self._pending()["groups"][_digest(ids)] = {"ids": ids}

    def register(self, pid, catalog, source, recipe):
        self.inputs[str(pid)] = catalog
        self.stamps[pid] = _digest((self.settings, catalog, source))
        row = self.records.get(str(pid))
        if not row or row["stamp"] == self.stamps[pid]:
            return
        # Reuse only when the original files, catalog and every other
        # setting match. Keep an affected render out of the new stamp.
        for settings, checks in self.previous.items():
            if row["stamp"] == _digest((settings, catalog, source)):
                row = dict(row, stamp=self.stamps[pid])
                if _render_change(checks, row.get("render"), recipe):
                    # A review's evidence was measured on that rendering.
                    row = {k: v for k, v in row.items() if k != "render" and not k.startswith(REVIEW_EVIDENCE)}
                self.records[str(pid)] = row
                break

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
        row["catalog"] = self.inputs[str(pid)]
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
            "inputs": self.inputs, "ranking": _ranking(entry, photos), "weights": self.weights,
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
