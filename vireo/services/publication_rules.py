"""Opt-in rules over Library selections. Recheck eligibility before sending a frame."""

from __future__ import annotations

import json
import logging
import sqlite3
import threading
import time
import uuid
from typing import TYPE_CHECKING

import config
from db import Database
from export import export_metadata_selection
from job_runner.lineage import JobLineage
from job_runner.work_control import JobCancelled
from library_view import digest
from services import google_publication as publication
from services.library_views import ResolvedView

if TYPE_CHECKING:
    from collections.abc import Callable

    from google_photos import GooglePhotos
    from jobs import JobRunner
    from services.service_types import JobDict, JsonDict
    from services.visual_scope import VisualScope

log = logging.getLogger(__name__)


def sources(db: Database) -> dict[str, str]:
    items = {"five": "Five stars", "highlights": "Manually chosen Highlights"}
    for view in db.library.list_saved():
        if not view["deleted"]:
            items[f"view-{view['id']}"] = "Saved view · " + view["name"]
    for row in db.collections.list_for_picker():
        if not db.collections.needs_review_window(row["id"]):
            items[f"collection-{row['id']}"] = "Collection · " + row["name"]
    return items


def _definition(db: Database, source: str) -> str:
    if source.startswith("view-"):
        view = db.library.saved(int(source.split("-")[1]))
        if view["deleted"]:
            raise ValueError("The saved view was deleted.")
        # Renaming, pinning or grouping bumps the view revision but not its photos.
        # A snapshot's membership is fixed when it is created, so the view id binds it.
        return digest([view["definition"], view["snapshot"]])
    if source.startswith("collection-"):
        row = db.collections.get(int(source.split("-")[1]))
        if not row:
            raise ValueError("The collection no longer exists.")
        rules = json.loads(row["rules"])
        # Membership is the changing input of a manually populated collection.
        # A switch to an entirely different filter still requires new consent.
        if (isinstance(rules, list) and len(rules) == 1 and rules[0].get("field") == "photo_ids"):
            rules = "manual"
        return digest([rules, row["visual_json"]])
    return source


def matches(db: Database, rule: JsonDict, visual: VisualScope) -> list[int]:
    source = rule["source"]
    if db.library.catalog() != rule["catalog"] or _definition(db, source) != rule["definition"]:
        raise ValueError("The photo source changed. Review and recreate this publishing rule.")
    if source == "five":
        ids = db.collections.query_photo_ids([{"field": "rating", "op": ">=", "value": 5}],
                                              include_offline_folders=True)
    elif source == "highlights":
        choices = db.species_curation.get_highlights(eligible_only=True)
        ids = list(dict.fromkeys(pid for group in choices.values() for pid in group))
    else:
        key = int(source.split("-")[1])
        body: JsonDict = {"saved_id": key} if source.startswith("view-") else {
            "collection_id": key, "view": {"version": 1, "source": {"kind": "library"}},
        }
        view = ResolvedView(db, body, visual)
        ids = db.library.identities(view.rel)
    rows = db.photos.flags_ratings_and_eyes(ids)
    return [pid for pid in ids if pid in rows and rows[pid]["flag"] != "rejected"]


def presets() -> dict[str, JsonDict]:
    return {item["name"]: publication.settings(item["settings"]) for item in config.get_export_presets()
            if item["settings"].get("format") == "jpg"}


def describe(rule: JsonDict) -> JsonDict:
    return {k: rule[k] for k in ("id", "name", "album", "preset", "enabled", "metadata")}


def configure(db: Database, google: GooglePhotos, visual: VisualScope, body: JsonDict) -> JsonDict:
    account = google.current(body.get("connection", ""))
    source, preset = body.get("source"), body.get("preset")
    choices, available = sources(db), presets()
    if not isinstance(source, str) or source not in choices or not isinstance(preset, str) or preset not in available:
        raise ValueError("Choose an available source and a saved JPEG preset.")
    options = available[preset]
    include = body.get("include_existing") is True
    rule: JsonDict = dict(catalog=db.library.catalog(), source=source, name=choices[source], definition=_definition(db, source),
                album=publication.album_title(body.get("album", "")), preset=preset, options=options,
                metadata=export_metadata_selection(options["metadata_fields"])["description"], enabled=True)
    ids = matches(db, rule, visual)
    revision = digest([account["connection"], rule, ids, include])
    if "revision" not in body:
        return dict(revision=revision, name=rule["name"], count=len(ids), metadata=rule["metadata"], account=account["email"],
                    quality=options["quality"], max_size=options["max_size"])
    if body["revision"] != revision:
        raise ValueError("The rule or matching photos changed. Review them again.")
    with google.lock:
        data = google.current(account["connection"])
        rules = data.setdefault("rules", [])
        if any(all(r[k] == rule[k] for k in ("catalog", "source", "album")) for r in rules):
            raise ValueError("A rule already connects this source and album. Remove it before replacing it.")
        rule.update(id=uuid.uuid4().hex, excluded=[] if include else ids)
        rules.append(rule)
        google.save(data)
    return {"ok": True}


def change(db: Database, google: GooglePhotos, body: JsonDict) -> None:
    with google.lock:
        data = google.current(body.get("connection", ""))
        for rule in data["rules"]:
            if rule["catalog"] == db.library.catalog() and rule["id"] == body.get("id"):
                if body.get("action") == "remove":
                    data["rules"].remove(rule)
                elif body.get("action") in ("pause", "resume"):
                    rule["enabled"] = body["action"] == "resume"
                    if rule["enabled"]:
                        rule["generation"] = uuid.uuid4().hex
                else:
                    raise ValueError("Unknown publishing rule action.")
                google.save(data)
                return
        raise ValueError("Rule unavailable. Refresh settings.")


class PublishingSchedule:
    """Each match must survive two checks, including after restart or resume."""

    def __init__(self, google: GooglePhotos, db_path: str, media: str, visual: VisualScope,
                 runner: Callable[[], JobRunner]) -> None:
        self.google = google
        self.path = db_path
        self.media = media
        self.visual = visual
        self.runner = runner
        self.stopped = threading.Event()
        self.timer: threading.Timer | None = None
        self.waiting: dict[str, set[int]] = {}
        self.retry: dict[str, float] = {}

    def stop(self) -> None:
        self.stopped.set()
        if self.timer:
            self.timer.cancel()

    def schedule(self) -> None:
        if not self.stopped.is_set():
            self.timer = threading.Timer(60, self.tick)
            self.timer.daemon = True
            self.timer.start()

    def tick(self) -> None:
        try:
            if self.stopped.is_set():
                return
            account = self.google.read()
            rules = account.get("rules", [])
            if not rules:
                self.waiting.clear()
                self.retry.clear()
                return
            with Database(self.path, initialize_schema=False) as db:
                for rule in rules:
                    key = rule.get("generation", rule["id"])
                    if rule["catalog"] != db.library.catalog() or not rule["enabled"]:
                        self.waiting.pop(key, None)
                        continue
                    if self.stopped.is_set() or self.retry.get(key, 0) > time.monotonic():
                        continue
                    try:
                        ready = self.ready(db, rule, account)
                        if not ready:
                            continue
                    except ValueError:
                        # Let the job report an invalid source and apply the retry delay.
                        ready = set()
                    self.runner().start_singleton(
                        "google-photos", self._worker(rule, ready), singleton_key=rule["id"],
                        workspace_id=db.catalog_key, pausable=True,
                        lineage=JobLineage.system("Google Photos rule · " + rule["name"]),
                    )
        except (OSError, RuntimeError, ValueError, sqlite3.Error):
            log.warning("Could not check Google Photos publishing rules", exc_info=True)
        finally:
            self.schedule()

    def ready(self, db: Database, rule: JsonDict, account: JsonDict) -> set[int]:
        """An idle rule should not add a job to history every minute."""
        key = rule.get("generation", rule["id"])
        ids = matches(db, rule, self.visual)
        history = db.photo_exports.deliveries(publication.DESTINATION, account["profile"], rule["album"], ids)
        candidates = set(ids).difference(rule["excluded"], history)
        ready = self.waiting.get(key, set()) & candidates
        self.waiting[key] = candidates
        return ready

    def _worker(self, rule: JsonDict, ready: set[int]) -> Callable[[JobDict], JsonDict]:
        def work(job: JobDict) -> JsonDict:
            result = None
            try:
                with Database(self.path, initialize_schema=False) as db:
                    result = self.run(db, job, rule, ready)
                    return result
            finally:
                if not result or not result.get("ok"):
                    self.retry[rule.get("generation", rule["id"])] = time.monotonic() + 900
        return work

    def run(self, db: Database, job: JobDict, rule: JsonDict, ready: set[int]) -> JsonDict:
        google, runner = self.google, self.runner()
        account = google.read()

        def checkpoint() -> None:
            if (self.stopped.is_set() or runner.is_cancelled(job["id"])
                    or not account.get("connection") or rule not in google.current(account["connection"]).get("rules", [])):
                raise JobCancelled("Publishing rule stopped")

        def progress(current: int, total: int, name: str) -> None:
            runner.push_event(job["id"], "progress", dict(phase="Google Photos", current=current,
                                                         total=total, current_file=name))

        checkpoint()
        version = db.scanning.data_version()
        ids = matches(db, rule, self.visual)
        members = set(ids)

        def eligible(pid: int) -> bool:
            nonlocal version, members
            current = db.scanning.data_version()
            if version != current:
                members = set(matches(db, rule, self.visual))
                version = current
            return pid in members

        ready = ready & members
        if not ready:
            return {"ok": True, "noop": True}
        plan = publication.prepare(db, google, self.media, {
            **rule["options"], "album": rule["album"], "photo_ids": [pid for pid in ids if pid in ready],
        })
        if plan.connection != account["connection"]:
            raise ValueError("Google account changed. Check the publishing rule.")
        result = publication.deliver(db, google, plan, changed=False, checkpoint=checkpoint, progress=progress,
                                     eligible=eligible, paused=lambda: runner.pause_requested(job["id"]))
        if plan.skipped:
            result["errors"].append(f"{plan.skipped} photos unavailable. Check the originals.")
            result["ok"] = False
        return result
