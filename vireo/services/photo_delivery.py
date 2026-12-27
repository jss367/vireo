"""Prepare reviewed images and track local files separately from remote attachments."""
from __future__ import annotations

import logging
import os
import sqlite3
import uuid
from contextlib import closing
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import TYPE_CHECKING

from config import config_value
from services import export_history, library_sources

if TYPE_CHECKING:
    from sqlite3 import Row

    from db import Database
    from services.service_types import JsonDict

log = logging.getLogger(__name__)


@dataclass
class View:
    photo: Row
    path: str
    recipe: JsonDict | None
    quality: int
    automatic: bool = False
    export_id: str | None = None

    @property
    def pid(self) -> int:
        return self.photo["id"]


def render_view(db: Database, media: str, photo: Row, override: JsonDict | None, directory: str) -> View:
    """Render privately. GPS and other observation details leave only through explicit fields."""
    from export import load_export_image, save_publication_jpeg

    pid = photo["id"]
    recipe = override or db.get_photo_edit_recipe(pid)
    quality = config_value(db.effective_config(), "working_copy_quality")
    path = os.path.join(directory, f"{pid}.jpg")
    with closing(load_export_image(
        photo, media, {photo["folder_id"]: photo["folder_path"]}, recipe=recipe, exif_data=photo["exif_data"],
    )) as image:
        save_publication_jpeg(image, path, quality)
    return View(photo, path, recipe, quality, bool(override))


@dataclass
class Delivery:
    db: Database
    views: list[View]
    operation: str = field(default_factory=lambda: str(uuid.uuid4()))
    copies: list[JsonDict] = field(default_factory=list)
    warnings: list[str] = field(default_factory=list)

    def prepare(self, data: JsonDict, media: str, *, review: bool = False) -> None:
        from inat_export import save_finished_jpeg
        from publication import resolve_preview

        # A later RAW decode may take seconds. Recheck the whole reviewed set
        # together before creating permanent copies or contacting iNaturalist.
        for view in self.views:
            token = (data.get("publication_token") if view.pid == data["photo_id"]
                     else data.get("view_tokens", {}).get(str(view.pid)))
            resolve_preview(self.db, view.pid, token, media)

        destination = data.get("copy_destination")
        if destination is not None and "copy_preset" in data:
            raise ValueError("Choose an exact copy or a separate export preset.")
        if destination is not None:
            if not isinstance(destination, str) or not os.path.isabs(destination) or "\0" in destination:
                raise ValueError("Choose an absolute folder for local copies.")
            if not os.path.isdir(destination) and not os.path.isdir(os.path.dirname(destination)):
                raise ValueError("Local copy folder unavailable. Connect the drive or choose another folder.")
            library_sources.reserve_output(self.db, destination)
            for view in self.views:
                path = save_finished_jpeg(view.path, destination, view.photo["filename"])
                self.copies.append(dict(photo_id=view.pid, path=path))
                try:
                    fields = ["description"] if review and data.get("description") else []
                    view.export_id = export_history.record_jpeg(
                        self.db, view.photo, path, view.quality, view.recipe, fields, "iNaturalist upload copy", view.automatic,
                    )
                    self.copies[-1]["id"] = view.export_id
                except (OSError, ValueError, sqlite3.Error):
                    self.warnings.append(f"Saved {path}, but could not record its history.")
        if "copy_preset" in data:
            self._preset(media, data["copy_preset"])
        entries = [dict(photo_id=v.pid, status="unsent", details=dict(
            recipe=v.recipe, automatic=v.automatic, export_id=v.export_id, review=review, quality=v.quality,
        )) for v in self.views]
        with self.db.transaction():
            self.db.photo_exports.publish(self.operation, "iNaturalist", datetime.now(UTC).isoformat(), entries)
            self.db.photo_exports.outcome(self.operation, self.views[0].pid, "unconfirmed")

    def _preset(self, media: str, preset: JsonDict) -> None:
        from config import get_export_presets
        from export import export_photos, normalize_export_preset_settings

        if not isinstance(preset, dict) or preset not in get_export_presets():
            raise ValueError("The export preset changed. Review your settings again.")
        options = normalize_export_preset_settings(preset["settings"])
        destination = options["destination"]
        if not destination or not os.path.isabs(destination) or not os.path.isdir(destination):
            raise ValueError("Connect the export drive or choose another preset.")
        options.update(recipe_overrides={v.pid: v.recipe for v in self.views},
                       automatic_ids=[v.pid for v in self.views if v.automatic],
                       preset_name=preset["name"], collect_receipts=True)
        library_sources.reserve_photo_outputs(self.db, options)
        result = export_photos(self.db, media, [v.pid for v in self.views], destination, options)
        receipts = {row["photo_id"]: row for row in result["receipts"]}
        for view in self.views:
            if view.pid in receipts:
                view.export_id = receipts[view.pid]["id"]
                self.copies.append(receipts[view.pid])
        if result["exported"] != len(self.views):
            raise ValueError("Preset export incomplete. Check export history before retrying.")
        if result.get("history_error_count"):
            self.warnings.append("Some local exports could not be recorded in history.")

    def mark(self, view: View, status: str, obs_id: int | None = None, url: str | None = None) -> None:
        try:
            with self.db.transaction():
                if status == "attached" and obs_id is not None and url is not None:
                    self.db.inat.record_submission(view.pid, obs_id, url)
                receipt = {"observation_id": obs_id} if obs_id is not None else None
                self.db.photo_exports.outcome(self.operation, view.pid, status, receipt)
        except sqlite3.Error:
            log.exception("Could not record iNaturalist delivery")
            self.warnings.append("Publication history could not be updated. Check iNaturalist before retrying.")

    def result(self) -> JsonDict:
        return {**({"copies": self.copies} if self.copies else {}),
                **({"warnings": self.warnings} if self.warnings else {})}
