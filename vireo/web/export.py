"""Export presets, photo and complete-site exports, and website publishing."""

from __future__ import annotations

import json
import logging
import os
import sqlite3
import time
from collections.abc import Callable, Iterable
from contextlib import ExitStack
from functools import partial
from statistics import median
from typing import TYPE_CHECKING

import config as cfg
from app_paths import media_root
from config import config_value, read_raw_config_file, settings_write_lock
from db import Database
from flask import Blueprint, g, jsonify, request
from highlights_payload import HighlightsQuery, build_highlights_payload, build_life_list_payload
from publication_species import SelectionReview
from services import (
    ebird,
    export_history,
    folder_publication,
    library_actions,
    library_sources,
    site_front_page,
    site_source,
    website_contenders,
    website_queue,
)
from services.photo_versions import export_version_options
from source_volumes import SourceVolumes
from web.app_hooks import claim_search_lane
from web.background_jobs import make_background_job

if TYPE_CHECKING:
    from flask.typing import ResponseReturnValue
    from publication import Publication
    from services.service_types import JobDict, JsonDict, JsonError
    from site_render import FrontPage
    from web.background_jobs import JobLaunch
    from web.web_types import AppConfig, GetDb, GetRunner, ResolveVisual

#: A photo edited during each of these is reported instead of published again.
_PUBLISH_ATTEMPTS = 3


def _site_output_cost(db: Database, options: JsonDict) -> float | None:
    """Typical active seconds per requested placement, including site assembly."""
    try:
        rows = db.job_history.publication_timings(db.catalog_key)
    except sqlite3.Error:
        logging.getLogger(__name__).warning("Site timing history unavailable", exc_info=True)
        return None
    samples = []
    for config, timing in rows:
        try:
            previous = json.loads(config)
            if previous != options:
                continue
            sample = json.loads(timing)
            placements, seconds = sample["placements"], sample["seconds"]
        except (TypeError, ValueError, KeyError):
            continue
        if (isinstance(placements, int) and 0 < placements < 2**63 and isinstance(seconds, (int, float))
                and 0 < seconds < 365 * 86400):
            samples.append(seconds / placements)
    return median(samples) if samples else None


def _prepare_publication(
    ctx: JobLaunch, job: JobDict, db: Database, media_dir: str, options: JsonDict,
    life_list: JsonDict, highlights: JsonDict, cache_dir: str, checked: SelectionReview, updating: str = "",
) -> Publication:
    from publication import Publication, prepare_site
    from site_selections import SiteSelections
    from website_renders import WebsiteRenders

    cost = _site_output_cost(db, options)
    kept = 0
    if options.get("species_preset"):
        groups = [*life_list["species"], *highlights["buckets"], highlights["unidentified"]]
        kept = len(WebsiteRenders(media_dir).known_ids() & {p["id"] for g in groups for p in g["photos"]})

    def comparing(checked: int, skipped: int, total: int, filename: str) -> None:
        ctx.runner.push_event(job["id"], "progress", {
            "phase": updating + (
                "Preparing selected photos" if options.get("species_preset") else "Comparing publication candidates"),
            "current_file": filename,
            "phase_label": "Candidates checked or skipped",
            "phase_current": checked + skipped, "phase_total": total,
            "checked": checked, "skipped": skipped, "reused": run.reused,
            "later_seconds": cost * max(run.placements - kept, 0) if cost else None,
        })

    run = Publication(db, media_dir, db.effective_config(), progress=comparing,
                      checkpoint=lambda: ctx.checkpoint(job),
                      selections=SiteSelections(cache_dir, ctx.db_path, db.catalog_key), cache_dir=cache_dir)
    run.changed.extend(checked.changed)
    prepare_site(run, life_list, highlights, options)
    return run


def _report_preparation(result: JsonDict, run: Publication, photo_ids: set[int], seconds: float) -> None:
    """Keep the choices of a site published in full, and describe them in ``result``."""
    if result["data_files"] and not result["errors"]:
        run.save_preparation()
    result["preparation"] = run.summary(photo_ids)
    # Only a run that rendered every photo says how long rendering takes.
    if not result.get("reused_images"):
        result["preparation"]["output_timing"] = {"placements": run.placements, "seconds": seconds}


def _changed_while_publishing(names: Iterable[str]) -> str:
    return f"Photos changed while publishing ({', '.join(names)})."


def _publish_or_list_problems(
    publish: Callable[[JobDict, Database, str], JsonDict], job: JobDict, db: Database,
) -> JsonDict:
    """Run ``publish``, again when chosen photos changed before the site was written.

    Finished edits and renders are kept, so another attempt works only on the
    photos that changed. When chosen photos need review first, the result
    lists every one.
    """
    from publication import PhotosChanged, ReviewNeeded

    updated: dict[str, None] = {}
    for attempt in range(1, _PUBLISH_ATTEMPTS + 1):
        count = len(updated)
        updating = f"Updating {count:,} changed photo{'' if count == 1 else 's'} · " if count else ""
        try:
            result = publish(job, db, updating)
        except PhotosChanged as exc:
            if attempt == _PUBLISH_ATTEMPTS:
                raise
            updated.update(dict.fromkeys(exc.names))
            continue
        except ReviewNeeded as exc:
            result = {"ok": False, "errors": exc.problems}
        except ValueError as exc:
            if not updated:
                raise
            raise ValueError(f"{_changed_while_publishing(updated)} {exc}") from exc
        if updated:
            result["updated_photos"] = list(updated)
            if not result.get("ok") and result.get("errors"):
                first, *others = result["errors"]
                result["errors"] = [f"{_changed_while_publishing(updated)} {first}", *others]
        return result
    raise AssertionError("the last attempt returns or raises")


def _composite_progress(kind: str, count: int, current: int, total: int, phase: str) -> JsonDict:
    """Separate per-frame passes from the one-off stitching and encoding steps."""
    event: JsonDict = {"current": current, "total": total, "phase": phase, "current_file": phase,
                       "phase_current": None, "phase_total": None, "phase_label": None}
    if current < count:
        label = {"hdr": "Merging exposures", "panorama": "Loading photos", "focus-stack": "Aligning photos"}
        event.update(phase_current=current, phase_total=count, phase_label=label[kind])
    elif kind != "hdr":
        offset = count + int(kind == "panorama")
        if offset <= current < offset + count:
            event.update(phase_current=current - offset, phase_total=count, phase_label="Blending photos")
    return event


def _photo_export_work(
    ctx: JobLaunch, photo_ids: list[int], destination: str, *, vireo_dir: str,
    options: JsonDict, reveal_after_export: bool, list_files: bool, library: bool = False,
) -> Callable[..., JsonDict]:
    """The ``export`` job's work function for an already-validated request."""
    options = {**options, "collect_files": reveal_after_export or list_files, "reveal_after_export": reveal_after_export}

    def work(job: JobDict) -> JsonDict:
        from export import export_photos, reveal_exported_files

        thread_db = ctx.thread_db()
        if library:
            site_source.bind(thread_db, photo_ids)

        job["_start_time"] = time.time()
        job["progress"]["total"] = len(photo_ids)

        def progress_cb(current: int, total: int, filename: str) -> None:
            job["progress"]["current"] = current
            job["progress"]["total"] = total
            job["progress"]["current_file"] = filename
            ctx.runner.push_event(job["id"], "progress", {
                "current": current,
                "total": total,
                "current_file": filename,
                "rate": round(
                    current / max(time.time() - job["_start_time"], 0.01), 1
                ),
                "phase": "Exporting photos",
            })

        result = export_photos(
            db=thread_db,
            vireo_dir=vireo_dir,
            photo_ids=photo_ids,
            destination=destination,
            options=options,
            progress_cb=progress_cb,
            cancel_check=lambda: ctx.runner.is_cancelled(job["id"]),
            cancel_only_check=lambda: ctx.runner.cancellation_requested(job["id"]),
            volumes=SourceVolumes(ctx.runner, job),
        )
        exported_files = result.pop("files", [])
        result["revealed"] = bool(
            reveal_after_export
            and exported_files
            and not ctx.runner.is_cancelled(job["id"])
            and reveal_exported_files(exported_files)
        )
        if list_files:
            result["files"] = exported_files
        # Per-photo export failures fail the job (the runner folds them in).
        result["ok"] = not result.get("errors")
        return result

    return work


#: Most photos a preflight will list file by file (``list_files``).
MAX_LISTED_FILES = 500


def _preflight_location_summary(db: Database, preview: JsonDict) -> JsonDict:
    """Count only unique planned outputs, excluding hidden and skipped photos."""
    from export_metadata import is_place_point

    ids = list(dict.fromkeys(item["photo_id"] for item in preview["files"]))
    located = db.locations.get_effective(ids, verify_workspace=False).values()
    from_place = [location for location in located if is_place_point(location)]
    return {
        "photo_count": len(ids),
        "gps_count": len(located),
        "approximate_count": len(from_place),
        "unknown_accuracy_count": sum(1 for location in from_place if location.get("accuracy_m") is None),
        "place_count": len(db.locations.get_photo_leaves(ids)),
    }


def _preflight_summary(db: Database, preview: JsonDict, metadata: JsonDict, listing: JsonDict) -> JsonDict:
    renames = preview["renames"]
    folders = preview["destination_folders"]
    return {
        "rename_count": len(renames),
        "renames": renames[:20],
        "truncated": len(renames) > 20,
        "first_output_path": preview["files"][0]["path"] if preview["files"] else None,
        "destination_folder_count": len(folders),
        "destination_folders": folders[:20],
        "metadata": metadata,
        "location_summary": _preflight_location_summary(db, preview),
        **listing,
    }


def _preflight_listing(
    db: Database, preview: JsonDict, hidden: list[int], fields: list[str], version_options: JsonDict,
) -> JsonDict:
    """Every output with what it would carry, and why other photos are left out."""
    from export import describe_export_files

    return {
        "files": describe_export_files(db, preview["files"], fields, version_options.get("recipe_overrides")),
        "skipped": [*({"photo_id": pid, "reason": "not visible in this library"} for pid in hidden),
                    *preview["skipped"]],
    }


def _expected_content(body: JsonDict, photo_ids: list[int]) -> dict[int, tuple[str, str]] | None:
    """Each photo's previewed ``(path, content key)``, when the body has them.

    They must cover exactly the photos to export, once each, so a photo that
    left the library since the preview is refused, not silently dropped.
    Raises ``ValueError`` when they do not, or are malformed.
    """
    raw = body.get("expected_content")
    if raw is None:
        return None
    malformed = ValueError("expected_content must map photo ids to a previewed path and content_key")
    if not isinstance(raw, dict):
        raise malformed
    expected = {}
    for pid, entry in raw.items():
        values = (entry.get("path"), entry.get("content_key")) if isinstance(entry, dict) else (None, None)
        if not pid.isdecimal() or not all(isinstance(value, str) for value in values):
            raise malformed
        expected[int(pid)] = values
    if sorted(expected) != sorted(photo_ids):
        raise ValueError("The photos to export differ from the previewed ones.")
    return expected


def create_export_blueprint(
    get_db: GetDb,
    json_error: JsonError,
    get_runner: GetRunner,
    db_path: str,
    config: AppConfig,
    *,
    resolve_visual: ResolveVisual,
) -> Blueprint:
    """Build the export blueprint.

    ``config`` is the Flask app's config mapping (``THUMB_CACHE_DIR``).
    Presets live in the settings file, hence ``config``'s raw reader and
    write lock; site publishing renders the same ``highlights_payload`` Life
    List / Highlights payloads the pages use. ``resolve_visual`` is the app's
    ``VisualScope.resolve``.
    """
    blueprint = Blueprint("export", __name__)
    background_job = make_background_job(get_runner, get_db, db_path, Database)

    @blueprint.route("/api/jobs/panorama", methods=["POST"], defaults={"kind": "panorama"})
    @blueprint.route("/api/jobs/hdr", methods=["POST"], defaults={"kind": "hdr"})
    @blueprint.route("/api/jobs/focus-stack", methods=["POST"], defaults={"kind": "focus-stack"})
    @background_job
    def api_job_panorama(ctx: JobLaunch, kind: str) -> ResponseReturnValue:
        """Create a composite from the library selection."""
        from focus_stack import create_focus_stack
        from hdr_merge import create_hdr
        from panorama import create_panorama, validate_options

        try:
            options: JsonDict = validate_options(request.get_json(silent=True), kind=kind)
        except ValueError as exc:
            return json_error(str(exc))
        db = get_db()
        ids = options["photo_ids"]
        if set(db.photo_visibility.visible_photo_ids(ids)) != set(ids):
            return json_error("Every selected photo must be available in the library")
        if options["destination"] and not os.path.isdir(options["destination"]):
            return json_error("Choose an existing destination folder")
        effective_cfg = db.get_effective_config(cfg.load())
        vireo_dir = media_root(config["THUMB_CACHE_DIR"])
        reveal = options.pop("reveal")

        def work(job: JobDict) -> JsonDict:
            from export import reveal_exported_files

            def progress(current: int, total: int, phase: str) -> None:
                event = _composite_progress(kind, len(ids), current, total, phase)
                ctx.runner.push_event(job["id"], "progress", event)

            thread_db = ctx.thread_db()
            try:
                kwargs = {**options, "checkpoint": lambda: ctx.checkpoint(job), "progress": progress}
                if kind == "hdr":
                    result = create_hdr(thread_db, vireo_dir, **kwargs)
                elif kind == "focus-stack":
                    result = create_focus_stack(thread_db, vireo_dir, **kwargs, config=effective_cfg)
                else:
                    result = create_panorama(thread_db, vireo_dir, **kwargs, config=effective_cfg)
                result["revealed"] = bool(
                    reveal and not ctx.runner.cancellation_requested(job["id"])
                    and reveal_exported_files([result["path"]])
                )
                return result
            finally:
                thread_db.close()

        return ctx.start(kind, work, config={**options, "reveal": reveal})

    @blueprint.get("/api/photos/<int:photo_id>/exports")
    def photo_exports(photo_id: int) -> ResponseReturnValue:
        db = get_db()
        if not db.photos.get(photo_id, verify_workspace=True):
            return json_error("Photo not found", 404)
        response = jsonify(photo_id=photo_id, exports=export_history.history(db, photo_id),
                           publications=db.photo_exports.publications(photo_id))
        if request.args.get("download") == "1":
            response.headers["Content-Disposition"] = f'attachment; filename="photo-{photo_id}-exports.json"'
        response.headers["Cache-Control"] = "no-store"
        return response

    @blueprint.post("/api/photos/<int:photo_id>/exports/<export_id>/<action>")
    def export_file_action(photo_id: int, export_id: str, action: str) -> ResponseReturnValue:
        from export import open_with_default_app, reveal_exported_files

        db = get_db()
        if action not in ("open", "reveal", "relink") or not db.photos.get(photo_id, verify_workspace=True):
            return json_error("Export not found", 404)
        rows = db.photo_exports.records(photo_id, export_id)
        if not rows:
            return json_error("Export not found", 404)
        row = rows[0]
        body = request.get_json(silent=True)
        try:
            if action == "relink":
                if not isinstance(body, dict) or body.get("previous_path") != row["path"]:
                    return json_error("The export location changed. Refresh the history.", 409)
                path = export_history.verified_path(row, body.get("path"))
                with db.transaction():
                    if not db.photo_exports.relink(photo_id, export_id, row["path"], path):
                        return json_error("The export location changed. Refresh the history.", 409)
            else:
                path = export_history.verified_path(row, row["path"])
                ok = open_with_default_app(path) if action == "open" else reveal_exported_files([path])
                if not ok:
                    return json_error("Could not open the file or its folder.", 409)
        except OSError:
            return json_error("File unavailable. Connect the drive or locate the exported image.", 409)
        except ValueError as exc:
            return json_error(str(exc), 409)
        return jsonify(ok=True, path=path)

    @blueprint.route("/api/export/presets")
    def api_export_presets_list() -> ResponseReturnValue:
        """List saved export presets (global; shared by every workspace)."""
        import config as cfg

        return jsonify({"presets": cfg.get_export_presets()})

    @blueprint.route("/api/export/presets", methods=["POST"])
    def api_export_presets_save() -> ResponseReturnValue:
        """Create or replace a saved export preset by name."""
        import config as cfg
        from export import (
            normalize_export_preset_name,
            normalize_export_preset_settings,
        )

        body = request.get_json(silent=True)
        if not isinstance(body, dict):
            return json_error("request body must be a JSON object")
        try:
            name = normalize_export_preset_name(body.get("name"))
            settings = normalize_export_preset_settings(body.get("settings"))
        except ValueError as exc:
            return json_error(str(exc))
        replace = body.get("replace", False)
        if not isinstance(replace, bool):
            return json_error("replace must be a boolean")

        preset = {"name": name, "settings": settings}
        with settings_write_lock:
            raw = read_raw_config_file()
            existing = raw.get("export_presets")
            existing = existing if isinstance(existing, list) else []
            replaced = any(
                isinstance(entry, dict) and entry.get("name") == name
                for entry in existing
            )
            if replaced and not replace:
                return json_error(
                    f"export preset {name!r} already exists",
                    status=409,
                    code="export_preset_exists",
                )
            presets = [
                entry for entry in existing
                if isinstance(entry, dict) and entry.get("name") != name
            ]
            presets.append(preset)
            presets.sort(key=lambda entry: str(entry.get("name", "")).casefold())
            raw["export_presets"] = presets
            cfg.save(raw)
        return jsonify({"ok": True, "replaced": replaced, "preset": preset})

    @blueprint.route("/api/export/presets/<name>", methods=["DELETE"])
    def api_export_presets_delete(name: str) -> ResponseReturnValue:
        """Delete a saved export preset."""
        import config as cfg

        with settings_write_lock:
            raw = read_raw_config_file()
            existing = raw.get("export_presets")
            existing = existing if isinstance(existing, list) else []
            remaining = [
                entry for entry in existing
                if not (isinstance(entry, dict) and entry.get("name") == name)
            ]
            if len(remaining) == len(existing):
                return json_error(f"unknown export preset {name!r}", status=404)
            raw["export_presets"] = remaining
            cfg.save(raw)
        return jsonify({"ok": True})

    @blueprint.post("/api/jobs/prepare-export")
    @background_job
    def api_prepare_folder_export(ctx: JobLaunch) -> ResponseReturnValue:
        """Compare a pinned Library selection without exporting or changing edits."""
        body = request.get_json(silent=True)
        if not isinstance(body, dict) or body.get("mode") not in ("edit", "best", "species"):
            return json_error("Choose how to prepare these photos.")
        try:
            _, ids = library_actions.verify(get_db(), body.get("library_manifest"), "export")
        except ValueError as exc:
            return json_error(str(exc), 409)

        def work(job: JobDict) -> JsonDict:
            def progress(checked: int, skipped: int, total: int, filename: str) -> None:
                ctx.runner.push_event(job["id"], "progress", {
                    "phase": "Preparing export", "current": checked + skipped,
                    "total": total, "current_file": filename,
                })

            with ctx.thread_db() as db:
                site_source.bind(db, ids)
                return folder_publication.prepare(
                    db, media_root(config["THUMB_CACHE_DIR"]), os.path.dirname(ctx.db_path), ids,
                    body["mode"] == "best", lambda: ctx.checkpoint(job), progress, species=body["mode"] == "species",
                )

        return ctx.start("prepare-export", work, pausable=True)

    @blueprint.route("/api/jobs/export/preflight", methods=["POST"])
    def api_job_export_preflight() -> ResponseReturnValue:
        """Preview filenames, destinations and the explicit metadata selection.

        ``first_output_path`` is the first planned file after numbering conflicts.
        ``list_files`` adds every output path with its location and edit state,
        and the photos that would not be written. Set preview_only to compute
        a live summary without recording approval to start a Library job.
        """
        body = request.get_json(silent=True) or {}
        if "library_manifest" in body:
            try:
                library_actions.bind(get_db(), body, "export", start=False)
                folder_publication.restrict(body)
            except ValueError as exc:
                return json_error(str(exc), 409)
        return _preview_export(body)

    def _preview_export(body: JsonDict) -> ResponseReturnValue:
        raw_ids = body.get("photo_ids", [])
        destination = body.get("destination", "")
        export_to_subfolder = body.get("export_to_subfolder", False)
        naming_template = body.get("naming_template", "{original}")
        output_format = body.get("format", body.get("output_format", "jpg"))
        max_size = body.get("max_size")

        if not raw_ids:
            return json_error("photo_ids required")
        try:
            photo_ids = [int(pid) for pid in raw_ids]
        except (ValueError, TypeError):
            return json_error("photo_ids must be integers")
        if not isinstance(destination, str):
            return json_error("destination must be a string")
        destination = destination.strip()
        if destination and not os.path.isabs(destination):
            return json_error("destination must be an absolute path")
        if not isinstance(export_to_subfolder, bool):
            return json_error("export_to_subfolder must be a boolean")
        if not isinstance(naming_template, str):
            return json_error("naming_template must be a string")

        try:
            from export import (
                ExportPreflightError,
                export_metadata_selection,
                normalize_max_size,
                normalize_output_format,
                normalize_subfolder_name,
                preview_export,
            )
            output_format = normalize_output_format(output_format)["extension"]
            max_size = normalize_max_size(max_size)
            metadata = export_metadata_selection(body.get("metadata_fields"))
            subfolder_name = (
                normalize_subfolder_name(body.get("subfolder_name"))
                if export_to_subfolder else None
            )
        except ValueError as exc:
            return json_error(str(exc))

        db = get_db()
        list_files = body.get("list_files") is True
        if list_files and len(photo_ids) > MAX_LISTED_FILES:
            return json_error(f"list_files covers at most {MAX_LISTED_FILES} photos")
        visible_set = set(db.photo_visibility.visible_photo_ids(photo_ids))
        hidden = [pid for pid in photo_ids if pid not in visible_set]
        photo_ids = [pid for pid in photo_ids if pid in visible_set]
        if not photo_ids:
            return json_error("no exportable photos in the library")

        try:
            version_options = export_version_options(db, photo_ids, body, media_root(config["THUMB_CACHE_DIR"]))
            version_options.update(folder_publication.overrides(db, body, media_root(config["THUMB_CACHE_DIR"])))
            version_options.update(ebird.export_options(db, body, photo_ids))
        except ValueError as exc:
            return json_error(str(exc), 409)
        vireo_dir = media_root(config["THUMB_CACHE_DIR"])
        effective_cfg = db.get_effective_config(cfg.load())

        try:
            preview = preview_export(
                db=db,
                photo_ids=photo_ids,
                destination=destination,
                options={
                    **version_options,
                    "naming_template": naming_template,
                    "format": output_format,
                    "export_to_subfolder": export_to_subfolder,
                    "subfolder_name": subfolder_name,
                    "max_size": max_size,
                    "working_copy_max_size": config_value(effective_cfg, "working_copy_max_size"),
                    "vireo_dir": vireo_dir,
                },
            )
        except ExportPreflightError as exc:
            return json_error(str(exc), status=409)
        # Canceling a browser request cannot stop a preflight already running
        # here. Only the explicit review may replace the approved settings.
        if "library_manifest" in body and body.get("preview_only") is not True:
            files = _preflight_listing(db, preview, hidden, metadata["requested_fields"], version_options)["files"]
            try:
                library_actions.approve_export(db, body, files)
            except ValueError as exc:
                return json_error(str(exc), 409)
        listing = (_preflight_listing(db, preview, hidden, metadata["requested_fields"], version_options)
                   if list_files else {})
        return jsonify(_preflight_summary(db, preview, metadata, listing))

    @blueprint.route("/api/jobs/export", methods=["POST"])
    @background_job
    def api_job_export(ctx: JobLaunch) -> ResponseReturnValue:
        """Export selected photos to a destination directory."""
        body = request.get_json(silent=True) or {}
        if "library_manifest" in body:
            try:
                library_actions.bind(get_db(), body, "export", start=True)
                folder_publication.restrict(body)
            except ValueError as exc:
                return json_error(str(exc), 409)
        return _enqueue_export(ctx, body)

    def _enqueue_export(ctx: JobLaunch, body: JsonDict) -> ResponseReturnValue:
        raw_ids = body.get("photo_ids", [])
        destination = body.get("destination", "")
        export_to_subfolder = body.get("export_to_subfolder", False)
        naming_template = body.get("naming_template", "{original}")
        max_size = body.get("max_size")
        quality = body.get("quality", 92)
        output_format = body.get("format", body.get("output_format", "jpg"))
        metadata_fields = body.get("metadata_fields", [])
        reveal_after_export = body.get("reveal_after_export", False)

        if not raw_ids:
            return json_error("photo_ids required")
        try:
            photo_ids = [int(pid) for pid in raw_ids]
        except (ValueError, TypeError):
            return json_error("photo_ids must be integers")
        if not isinstance(destination, str):
            return json_error("destination must be a string")
        destination = destination.strip()
        if destination and not os.path.isabs(destination):
            return json_error("destination must be an absolute path")
        if not isinstance(export_to_subfolder, bool):
            return json_error("export_to_subfolder must be a boolean")
        if not isinstance(reveal_after_export, bool):
            return json_error("reveal_after_export must be a boolean")
        try:
            from export import (
                MAX_EXPORT_PRESET_NAME_LEN,
                normalize_max_size,
                normalize_metadata_fields,
                normalize_output_format,
                normalize_quality,
                normalize_subfolder_name,
            )
            output_format_info = normalize_output_format(output_format)
            output_format = output_format_info["extension"]
            quality = normalize_quality(quality)
            metadata_fields = normalize_metadata_fields(metadata_fields)
            max_size = normalize_max_size(max_size)
            subfolder_name = (
                normalize_subfolder_name(body.get("subfolder_name"))
                if export_to_subfolder else None
            )
        except ValueError as exc:
            return json_error(str(exc))

        db = get_db()

        # Filter to only photos visible in the library,
        # preserving the caller's original ordering (and any repeats).
        visible_set = set(db.photo_visibility.visible_photo_ids(photo_ids))
        photo_ids = [pid for pid in photo_ids if pid in visible_set]
        if not photo_ids:
            return json_error("no exportable photos in the library")
        try:
            version_options = export_version_options(db, photo_ids, body, media_root(config["THUMB_CACHE_DIR"]))
            version_options.update(folder_publication.overrides(db, body, media_root(config["THUMB_CACHE_DIR"])))
            version_options.update(ebird.export_options(db, body, photo_ids))
            expected_content = _expected_content(body, photo_ids)
        except ValueError as exc:
            return json_error(str(exc), 409)
        vireo_dir = media_root(config["THUMB_CACHE_DIR"])
        effective_cfg = db.get_effective_config(cfg.load())
        wc_max_size = config_value(effective_cfg, "working_copy_max_size")

        work = _photo_export_work(
            ctx, photo_ids, destination, vireo_dir=vireo_dir,
            reveal_after_export=reveal_after_export, list_files=body.get("list_files") is True,
            # A review request sees photos only through its private projection.
            # Carry the already-filtered targets into the worker's connection.
            library="library_manifest" in body or g.get("library_review") is not None,
            options={
                "naming_template": naming_template,
                "max_size": max_size,
                "quality": quality,
                "format": output_format,
                "working_copy_max_size": wc_max_size,
                "metadata_fields": metadata_fields,
                "export_to_subfolder": export_to_subfolder,
                "subfolder_name": subfolder_name,
                "expected_content": expected_content,
                "preset_name": (body["preset_name"][:MAX_EXPORT_PRESET_NAME_LEN]
                                if isinstance(body.get("preset_name"), str) else None),
                **version_options,
            },
        )

        return _start_photo_export(ctx, work, body, {
            "photo_ids": photo_ids,
            "destination": destination,
            "destination_mode": "custom" if destination else "original",
            "export_to_subfolder": export_to_subfolder,
            "subfolder_name": subfolder_name,
            "naming_template": naming_template,
            "format": output_format,
            "metadata_fields": metadata_fields,
            "reveal_after_export": reveal_after_export,
        })

    def _start_photo_export(
        ctx: JobLaunch, work: Callable[..., JsonDict], body: JsonDict, config_snapshot: JsonDict,
    ) -> ResponseReturnValue:
        try:
            library_sources.reserve_photo_outputs(get_db(), config_snapshot)
        except ValueError as exc:
            return json_error(str(exc))
        with ExitStack() as cleanup:
            on_never_started = None
            if "library_manifest" in body:
                token = body["library_manifest"]
                work = library_actions.guard_job(get_db(), db_path, token, "export", work)
                on_never_started = partial(library_actions.release, db_path, token)
                cleanup.callback(on_never_started)
            result = ctx.start("export", work, pausable=True, config=config_snapshot,
                               on_never_started=on_never_started)
            cleanup.pop_all()
            return result

    @blueprint.post("/api/jobs/<job_id>/reveal-export")
    def api_reveal_export(job_id: str) -> ResponseReturnValue:
        """Reveal only outputs recorded by this library's photo export job."""
        from export import reveal_export_folders, reveal_exported_files
        from job_runner.history import TERMINAL_STATUSES, JobHistoryUnavailable

        db, runner = get_db(), get_runner()
        job = runner.get(job_id)
        if job is None:
            try:
                rows = runner.get_history(db, limit=1, job_id=job_id)
            except JobHistoryUnavailable as exc:
                return json_error(str(exc), 503, code="job_history_unavailable")
            job = rows[0] if rows else None
        if not job or job.get("type") != "export" or job.get("workspace_id") != db.catalog_key:
            return json_error("This export is no longer in the library’s job history.", 404)
        result = job.get("result")
        if job.get("status") not in TERMINAL_STATUSES or not isinstance(result, dict):
            return json_error("This export has no finished photos to reveal.", 409)

        count = result.get("exported")
        path = result.get("single_file")
        folders = result.get("written_destinations")
        if count == 1 and isinstance(path, str) and os.path.isabs(path):
            if not os.path.isfile(path):
                return json_error("The exported photo is missing or its drive is offline.", 409)
            revealed = reveal_exported_files([path])
        elif (isinstance(count, int) and count > 1 and isinstance(folders, list) and folders
              and all(isinstance(folder, str) and os.path.isabs(folder) for folder in folders)):
            revealed = reveal_export_folders(folders)
        else:
            return json_error("This export has no recorded output to reveal.", 409)
        if not revealed:
            return json_error("Could not show all exported photos. Check that the destination is accessible.", 409)
        return jsonify({"ok": True})

    def _publish_site_bool(body: JsonDict, key: str, default: bool) -> tuple[bool, str | None]:
        """``(value, None)``, or ``(False, message)`` for a non-boolean."""
        raw = body.get(key, default)
        if isinstance(raw, str):
            normalized = raw.strip().lower()
            if normalized in {"1", "true", "yes", "on"}:
                return True, None
            if normalized in {"0", "false", "no", "off"}:
                return False, None
            return False, f"{key} must be a boolean"
        if not isinstance(raw, bool):
            return False, f"{key} must be a boolean"
        return raw, None

    def _publish_site_image_options(body: JsonDict) -> tuple[JsonDict, str | None]:
        """``({"max_size", "quality"}, None)``, or ``({}, message)``."""
        max_size = body.get("max_size", 2400)
        if max_size in ("", None):
            max_size = None
        elif isinstance(max_size, bool):
            return {}, "max_size must be a number"
        else:
            try:
                max_size = int(max_size)
            except (TypeError, ValueError):
                return {}, "max_size must be a number"
        quality = body.get("quality", 88)
        if isinstance(quality, bool):
            return {}, "quality must be a number"
        try:
            quality = int(quality)
        except (TypeError, ValueError):
            return {}, "quality must be a number"
        return {"max_size": max_size, "quality": max(1, min(quality, 100))}, None

    def _parse_publish_site_options(body: object,require_destination: bool = False) -> tuple[JsonDict, str | None]:
        """``(options, None)``, or ``({}, message)`` for a bad body."""
        if not isinstance(body, dict):
            return {}, "request body must be a JSON object"

        destination = body.get("destination", "")
        if not isinstance(destination, str):
            return {}, "destination must be a string"
        destination = destination.strip()
        if require_destination and not destination:
            return {}, "destination required"
        if destination and not os.path.isabs(destination):
            return {}, "destination must be an absolute path"

        try:
            photos_per_species = int(body.get("photos_per_species", 1))
            limit_per_bucket = int(body.get("limit_per_bucket", 3))
        except (TypeError, ValueError):
            return {}, "photos_per_species and limit_per_bucket must be numbers"
        preset = body.get("species_preset")
        if preset is not None and preset not in ("life", "highlights", "portfolio", "unknown"):
            return {}, "Unknown species photo selection"
        if preset and not 0 <= photos_per_species <= 100:
            return {}, "Choose a photo count from 1 to 100 or All."
        photos_per_species = max(0 if preset else 1, min(photos_per_species, 100))
        if preset and "limit_per_bucket" not in body:
            limit_per_bucket = photos_per_species
        if preset and not 0 <= limit_per_bucket <= 100:
            return {}, "Choose a gallery count from 1 to 100 or All."
        limit_per_bucket = max(0 if preset else 1, min(limit_per_bucket, 100))

        auto_prepare, error = _publish_site_bool(body, "auto_prepare", False)
        if error:
            return {}, error
        include_life_list, error = _publish_site_bool(body, "include_life_list", True)
        if error:
            return {}, error
        include_highlights, error = _publish_site_bool(body, "include_highlights", False)
        if error:
            return {}, error
        include_locations, error = _publish_site_bool(body, "include_locations", False)
        if error:
            return {}, error
        if not include_life_list and not include_highlights:
            return {}, "select Life List, Highlights, or both"
        include_pages, error = _publish_site_bool(body, "include_pages", True)
        if error:
            return {}, error
        include_map, error = _publish_site_bool(body, "include_map", False)
        if error:
            return {}, error
        family_home, error = _publish_site_bool(body, "family_home", False)
        if error:
            return {}, error
        cover_id = body.get("cover_id")
        if cover_id is not None and (type(cover_id) is not int or cover_id < 1):
            return {}, "cover_id must be a positive photo ID"
        error = site_front_page.request_error(body)
        if error:
            return {}, error
        site_title = body.get("site_title", "")
        if not isinstance(site_title, str):
            return {}, "site_title must be a string"
        site_title = " ".join(site_title.split())
        if len(site_title) > 120:
            return {}, "site_title must be at most 120 characters"

        image_options, error = _publish_site_image_options(body)
        if error:
            return {}, error

        return {
            "destination": destination,
            "auto_prepare": auto_prepare,
            "include_life_list": include_life_list,
            "photos_per_species": photos_per_species,
            "include_highlights": include_highlights,
            "limit_per_bucket": limit_per_bucket,
            **({"species_preset": preset} if preset else {}),
            "include_locations": include_locations,
            "include_pages": include_pages,
            "site_title": site_title,
            "include_map": include_map and include_pages,
            "family_home": family_home and include_pages and include_life_list,
            "cover_id": cover_id,
            "front_page_collection": body.get("front_page_collection"),
            **image_options,
        }, None

    def _empty_published_life_list(photos_per_species: int) -> JsonDict:
        return {
            "species": [],
            "meta": {
                "species_count": 0,
                "photo_count": 0,
                "photos_per_species": photos_per_species,
            },
        }

    def _empty_published_highlights(limit_per_bucket: int) -> JsonDict:
        return {
            "buckets": [],
            "unidentified": {
                "photo_count": 0,
                "photos": [],
                "loaded_count": 0,
                "has_more": False,
            },
            "folders": [],
            "meta": {"total_in_scope": 0, "eligible": 0,
                     "limit_per_bucket": limit_per_bucket},
            "scope": "workspace",
        }

    def _build_publish_site_payloads(
        db: Database, options: JsonDict, checked: SelectionReview, *, launch: JsonDict | None = None,
        rules: list[JsonDict] | None = None, front_page: FrontPage | None = None,
    ) -> tuple[JsonDict, JsonDict]:
        from highlights_payload import species_site_payloads
        from publication import preparation_status
        from representative_feedback import site_policy

        feedback = site_policy(db)
        if options.get("species_preset"):
            life_list, gallery = species_site_payloads(
                db, options, settle=checked.settle, rules=rules, feedback=feedback,
                front_page=front_page.photo_ids if front_page else (),
            )
            if launch is not None and launch.get("selection_token") != _selection_token(life_list, gallery):
                raise ValueError("Species choices changed. Review the website selection again.")
            life_list["meta"]["publication_preferences_applied"] = True
            return life_list, gallery
        full = launch is not None and options["auto_prepare"]
        preparation = preparation_status(db, config["THUMB_CACHE_DIR"]) if options["auto_prepare"] and not full else None
        if options["include_life_list"]:
            life_list = build_life_list_payload(
                db,
                photos_per_species=None if full else options["photos_per_species"],
                include_lineage=True, preparation=preparation, feedback=feedback,
            )
        else:
            life_list = _empty_published_life_list(
                options["photos_per_species"],
            )
        if options["include_highlights"]:
            highlights = build_highlights_payload(db, HighlightsQuery(
                scope="workspace",
                min_quality=0.0,
                limit_per_bucket=options["limit_per_bucket"],
            ), all_candidates=full, preparation=preparation, feedback=feedback)
        else:
            highlights = _empty_published_highlights(
                options["limit_per_bucket"],
            )
        life_list["meta"]["publication_preferences_applied"] = True
        return life_list, highlights

    def _selection_token(life_list: JsonDict, highlights: JsonDict) -> str:
        from library_view import digest

        groups = [*life_list["species"], *highlights["buckets"], highlights["unidentified"]]
        return digest([(g.get("taxon_id"), g.get("species"), [p["id"] for p in g["photos"]]) for g in groups])

    def _publish_site_photo_ids(life_list: JsonDict, highlights: JsonDict) -> set[int]:
        photo_ids = {
            p["id"]
            for entry in life_list.get("species", [])
            for p in ([entry.get("best")] + (entry.get("photos") or []))
            if p and p.get("id")
        }
        for bucket in highlights.get("buckets", []):
            photo_ids.update(
                p["id"] for p in (bucket.get("photos") or []) if p.get("id")
            )
        unidentified = highlights.get("unidentified") or {}
        photo_ids.update(
            p["id"] for p in (unidentified.get("photos") or []) if p.get("id")
        )
        return photo_ids

    def _publish_site_page_count(life_list: JsonDict, highlights: JsonDict, options: JsonDict, points: dict) -> int:
        """HTML pages the publish writes (the stylesheet is not a page)."""
        if not options["include_pages"]:
            return 0
        from site_render import plan_page_paths

        return sum(
            1 for path in plan_page_paths(life_list, highlights, points=points) if path.endswith(".html")
        )

    @blueprint.get("/api/website/sites")
    def saved_sites() -> ResponseReturnValue:
        db = get_db()
        return jsonify(sites=site_source.sites(db), collections=site_front_page.choices(db))

    @blueprint.get("/api/website/destination")
    def api_website_destination() -> ResponseReturnValue:
        db = get_db()
        workspace_id = db.catalog_key
        destination = db.catalog_settings.get_ui_state(workspace_id).get("website_destination")
        # An empty string is a deliberate clear. Only consult older jobs on first use.
        if not isinstance(destination, str):
            destination = db.job_history.last_publish_destination(workspace_id)
        return jsonify(workspace_id=workspace_id, destination=destination or "")

    @blueprint.put("/api/website/destination")
    def api_set_website_destination() -> ResponseReturnValue:
        body = request.get_json(silent=True)
        if not isinstance(body, dict) or not isinstance(body.get("destination"), str):
            return json_error("destination must be a string")
        destination = body["destination"].strip()
        if destination and not os.path.isabs(destination):
            return json_error("destination must be an absolute path")
        db = get_db()
        workspace_id = db.catalog_key
        if type(body.get("workspace_id")) is not int or body["workspace_id"] != workspace_id:
            return json_error("The library changed. Reopen Website.", 409)
        with db.transaction(immediate=True):
            state = db.catalog_settings.get_ui_state(workspace_id)
            state["website_destination"] = destination
            db.catalog_settings.update(workspace_id, ui_state=state)
        return jsonify(ok=True)

    @blueprint.route("/api/jobs/publish-site/preflight", methods=["POST"])
    def api_job_publish_site_preflight() -> ResponseReturnValue:
        """Return exact content and unique-photo counts for a site publish."""
        options, error = _parse_publish_site_options(
            request.get_json(silent=True),
        )
        if error:
            return json_error(error)
        from site_publish import cover_choices, map_points

        db = get_db()
        claim_search_lane(db)
        try:
            body = request.get_json()
            summary, members = site_source.resolve(db, body)
            rules = site_source.view_rules(db, body)
            front_page = site_front_page.chosen(db, options)
            site_source.bind(db, members)
        except ValueError as exc:
            return json_error(str(exc))
        checked = SelectionReview(db)
        life_list, highlights = _build_publish_site_payloads(
            db, options, checked, rules=rules, front_page=front_page,
        )
        photo_ids = _publish_site_photo_ids(life_list, highlights)
        available = map_points(db, photo_ids)
        points = available if options["include_map"] else {}
        extra: JsonDict = site_front_page.summary(front_page, photo_ids)
        if options.get("species_preset"):
            extra["selection_token"] = _selection_token(life_list, highlights)
            extra["label_checks"] = {"changed": checked.changed, "kept": checked.kept}
            extra["unmeasured"] = checked.unmeasured
            if options["auto_prepare"]:
                extra["preparation"] = {"without_edits": len(photo_ids) - len(db.edits.get_photo_recipes(photo_ids))}
        elif options["auto_prepare"]:
            entries = life_list["species"]
            groups = [*entries, *highlights["buckets"]]
            states = [(e.get("preparation") or {}).get("state") for e in groups]
            extra["preparation"] = {
                "ready": states.count("ready"), "review": states.count("review"),
                "pending": len(groups) - states.count("ready") - states.count("review"),
                "without_edits": len(photo_ids) - len(db.edits.get_photo_recipes(photo_ids)),
                "unresolved": sum((e.get("best_decision") or {}).get("kind") in ("tie", "unanalyzed") for e in entries),
                "candidates": sum(e["photo_count"] for e in entries),
            }
        if options["include_map"]:
            extra["mapped_photos"] = len(points)
        if options["include_pages"] and request.get_json().get("cover_choices") is True:
            extra["covers"] = cover_choices(life_list, highlights)
        return jsonify({
            **summary, **extra,
            "life_list_species": life_list.get("meta", {}).get(
                "species_count", 0,
            ),
            "highlight_buckets": len(highlights.get("buckets", [])),
            "checklist_photos": sum(len(e["photos"]) for e in life_list.get("species", [])),
            "gallery_photos": sum(len(b["photos"]) for b in highlights.get("buckets", []))
            + len((highlights.get("unidentified") or {}).get("photos") or []),
            "unidentified_photos": len(
                (highlights.get("unidentified") or {}).get("photos") or []
            ),
            "image_count": len(photo_ids),
            "gps_count": len(available),
            "data_file_count": 3,
            "page_count": _publish_site_page_count(life_list, highlights, options, points),
        })

    @blueprint.route("/api/website/contenders", methods=["POST"])
    def api_website_contenders() -> ResponseReturnValue:
        """The photos to measure for the species a publish would pick unmeasured.

        Takes the body of a publish request. ``process`` holds the stage
        settings of a Process run that measures ``photo_ids`` and changes no
        species name, flag or review result.
        """
        options, error = _parse_publish_site_options(request.get_json(silent=True))
        if error:
            return json_error(error)
        if not options.get("species_preset"):
            return json_error("Choose a photo selection before measuring its species.")
        db = get_db()
        claim_search_lane(db)
        checked = SelectionReview(db)
        try:
            body = request.get_json()
            _, members = site_source.resolve(db, body)
            rules = site_source.view_rules(db, body)
            site_source.bind(db, members)
            _build_publish_site_payloads(db, options, checked, rules=rules)
        except ValueError as exc:
            return json_error(str(exc))
        return jsonify(website_contenders.choose(db, checked.unmeasured_moments))

    def _refresh_site_selection(
        db: Database, body: JsonDict, options: JsonDict, folder: str, checkpoint: Callable[[], None],
    ) -> tuple[list[int], list[JsonDict], FrontPage | None]:
        """Recompute the authorized view once, then freeze it for the normal publish checks."""
        if os.path.realpath(options["destination"]) != folder:
            raise ValueError("The destination folder changed. Choose the website folder again.")
        site_source.protect_destination(db, folder, body["library_source"])
        library_sources.reserve_output(db, folder)
        summary, members = site_source.resolve(db, body)
        if not members:
            raise ValueError("No photos are ready in the saved view. Check the Website page.")
        rules = site_source.view_rules(db, body)
        front_page = site_front_page.chosen(db, options)
        body["source_token"] = summary["source_token"]
        site_source.bind(db, members, launch=body)
        checked = SelectionReview(db, checkpoint)
        life_list, highlights = _build_publish_site_payloads(
            db, options, checked, rules=rules, front_page=front_page,
        )
        if not _publish_site_photo_ids(life_list, highlights):
            raise ValueError("No photos are ready in the saved view. Check the Website page.")
        if options.get("species_preset"):
            body["selection_token"] = _selection_token(life_list, highlights)
        return members, rules, front_page

    def _submit_publication(
        ctx: JobLaunch, work: Callable[[JobDict], JsonDict], job_config: JsonDict, body: JsonDict, folder: str,
    ) -> ResponseReturnValue:
        after = body.get("after_job")
        if not after:
            job_id = ctx.start_job("publish-site", work, pausable=True, config=job_config)
        else:
            try:
                job_id, joined, existing = ctx.runner.start_singleton(
                    "publish-site", work, singleton_key=folder, workspace_id=ctx.workspace_id,
                    pausable=True, config=job_config, after_job=after,
                )
            except ValueError as exc:
                return json_error(str(exc), 409)
            if joined:
                assert existing is not None
                if existing["config"] != job_config or (existing.get("queue_gate") or {}).get("after") != after:
                    return json_error("This folder already has a website export. Check Queue in Jobs.", 409)
                return jsonify(job_id=job_id, queued=True)
        if body.get("review_after_inspection"):
            website_queue.remember(get_db(), job_id, folder)
        if (ctx.runner.get(job_id) or {}).get("status") == "queued":
            return jsonify(job_id=job_id, queued=True)
        return jsonify(job_id=job_id)

    @blueprint.route("/api/jobs/publish-site", methods=["POST"])
    @background_job
    def api_job_publish_site(ctx: JobLaunch) -> ResponseReturnValue:
        """Publish selected workspace website data and optimized photos."""
        body = request.get_json(silent=True)
        options, error = _parse_publish_site_options(body, require_destination=True)
        if error:
            return json_error(error)
        assert isinstance(body, dict)
        after = body.get("after_job")
        if after is not None and (not isinstance(after, str) or not after or after == "hold"):
            return json_error("Choose a prerequisite job.")
        if after:
            parent = ctx.runner.get(after)
            if (not parent or parent.get("ephemeral") or parent.get("workspace_id") != ctx.workspace_id
                    or parent["status"] in ("failed", "cancelled")):
                return json_error("Choose an available job in this library.", 409)
        if not isinstance(body.get("review_after_inspection", False), bool):
            return json_error("Choose whether to review the full library.")
        if after and (body.get("refresh_selection") is not True or not isinstance(body.get("library_source"), dict)):
            return json_error("Choose a view and allow Vireo to refresh its photo selection after the job succeeds.")
        if (after or body.get("review_after_inspection")) and request.headers.get("X-Vireo-Review"):
            return json_error("Open Website outside the Library review to queue follow-ups.", 409)
        destination = options["destination"]
        db = get_db()
        try:
            _, members = site_source.resolve(db, body, launch=True)
            rules = site_source.view_rules(db, body)
            front_page = site_front_page.chosen(db, options)
            site_source.protect_destination(db, destination, body.get("library_source"))
            library_sources.reserve_output(db, destination)
        except ValueError as exc:
            return json_error(str(exc))
        return _launch_publication(ctx, body, options, members, rules, front_page)

    def _launch_publication(
        ctx: JobLaunch, body: JsonDict, options: JsonDict, members: list[int] | None,
        rules: list[JsonDict], front_page: FrontPage | None,
    ) -> ResponseReturnValue:
        destination = options["destination"]
        folder = os.path.realpath(destination)
        db = get_db()
        vireo_dir = media_root(config["THUMB_CACHE_DIR"])
        wc_max_size = config_value(db.get_effective_config(cfg.load()), "working_copy_max_size")

        def work(job: JobDict) -> JsonDict:
            nonlocal members, rules, front_page
            with ctx.thread_db() as thread_db:
                if body.get("after_job"):
                    members, rules, front_page = _refresh_site_selection(
                        thread_db, body, options, folder, lambda: ctx.checkpoint(job),
                    )
                else:
                    site_source.bind(thread_db, members, launch=body)
                return _publish_or_list_problems(publish, job, thread_db)

        def publish(job: JobDict, thread_db: Database, updating: str) -> JsonDict:
            from site_publish import publish_site

            checked = SelectionReview(thread_db, lambda: ctx.checkpoint(job))
            life_list, highlights = _build_publish_site_payloads(
                thread_db, options, checked, launch=body, rules=rules, front_page=front_page,
            )
            run = None
            if options["auto_prepare"]:
                run = _prepare_publication(ctx, job, thread_db, vireo_dir, options, life_list, highlights,
                                           config["THUMB_CACHE_DIR"], checked, updating)
            photo_ids = _publish_site_photo_ids(life_list, highlights)
            if members is not None:
                site_source.validate_publication(thread_db, body["library_source"], options,
                                                 members, photo_ids, bool(run))
            else:
                site_source.protect_destination(thread_db, destination, None)
            if run and (not photo_ids or (options["cover_id"] and options["cover_id"] not in photo_ids)):
                reason = ("The selected cover is unavailable." if photo_ids else
                          "No photos ready. Review the selection in Highlights.")
                if run.prepared and not photo_ids:
                    run.prepared.save()
                return {"ok": False, "preparation": run.summary(photo_ids), "errors": [reason]}
            started = time.monotonic()
            paused = job.get("paused_seconds", 0)

            def active_seconds() -> float:
                return time.monotonic() - started - (job.get("paused_seconds", 0) - paused)

            def progress_cb(current: int, total: int, filename: str) -> None:
                ctx.runner.push_event(job["id"], "progress", {
                    "current": current, "total": total, "current_file": filename,
                    "rate": round(current / max(active_seconds(), .01), 1), "phase": updating + "Publishing website",
                    "later_seconds": None, "phase_current": None, "phase_total": None, "phase_label": None,
                })

            progress_cb(0, len(photo_ids), "")

            def commit() -> bool:
                site_source.protect_destination(thread_db, destination, body.get("library_source"))
                if run:
                    run.validate_or_keep(photo_ids)
                return ctx.runner.begin_uncancellable(job["id"])

            result = publish_site(
                db=thread_db,
                vireo_dir=vireo_dir,
                destination=destination,
                life_list=life_list,
                highlights=highlights,
                options={
                    **options, "working_copy_max_size": wc_max_size,
                    "recipe_overrides": run.overrides(photo_ids) if run else {},
                    "front_page": front_page,
                },
                progress_cb=progress_cb,
                cancel_check=lambda: ctx.runner.is_cancelled(job["id"]),
                begin_commit=commit,
            )
            # A committed site can have skipped photos. Their errors do not fail it.
            if run:
                _report_preparation(result, run, photo_ids, active_seconds())
            elif options.get("species_preset"):
                result["label_checks"] = {"changed": checked.changed, "kept": checked.kept}
            result["ok"] = bool(result["data_files"])
            if result["ok"]:
                site_source.remember(thread_db, body.get("library_source"), options, photo_ids)
            # The runner deduplicates identical messages from same-named files.
            result["errors_total"] = len(result["errors"])
            return result

        # Persist the scope for replay, but require a new preview token.
        job_config = {**options, "library_source": body["library_source"]} if members is not None else options
        if body.get("after_job"):
            members = None  # The queue keeps the view, without retaining a library-sized list.
            job_config["review_after_inspection"] = body.get("review_after_inspection", False)
        return _submit_publication(ctx, work, job_config, body, folder)

    @blueprint.route("/api/jobs/<job_id>/published-site", methods=["POST"])
    def api_published_site_action(job_id: str) -> ResponseReturnValue:
        """Open a publish job's website in the browser, or show it in the file manager.

        Body: ``{"action": "open" | "reveal"}``. The page comes from the job's
        own result, never from the request, so this opens only a site Vireo
        wrote. A publish that wrote no pages (or stopped before replacing the
        site) answers 409.
        """
        body = request.get_json(silent=True)
        action = body.get("action") if isinstance(body, dict) else None
        if action not in ("open", "reveal"):
            return json_error("action must be 'open' or 'reveal'")
        job = get_runner().get(job_id) or website_queue.publication(get_db(), get_runner(), job_id)
        if not job or job.get("type") != "publish-site":
            return json_error("publish job not found", 404)
        result = job.get("result")
        index_file = result.get("index_file") if isinstance(result, dict) else None
        if not isinstance(index_file, str) or not os.path.isfile(index_file):
            return json_error("this publish did not write a website", 409)

        from export import open_with_default_app, reveal_exported_files

        if action == "open":
            if not open_with_default_app(index_file):
                return jsonify({"ok": False, "reason": "could not open the website", "path": index_file})
        elif not reveal_exported_files([index_file]):
            return jsonify({"ok": False, "reason": "could not show the folder", "path": index_file})
        return jsonify({"ok": True, "path": index_file})

    @blueprint.route("/api/jobs/export-site/preflight", methods=["POST"])
    def api_job_export_site_preflight() -> ResponseReturnValue:
        from site_export import preview_workspace_export

        db = get_db()
        try:
            summary, members = site_source.resolve(db, request.get_json(silent=True) or {})
            site_source.bind(db, members)
        except ValueError as exc:
            return json_error(str(exc))
        return jsonify({**preview_workspace_export(db, scoped=members is not None), **summary})

    @blueprint.route("/api/jobs/export-site", methods=["POST"])
    @background_job
    def api_job_export_site(ctx: JobLaunch) -> ResponseReturnValue:
        """Export every library photo, albums, metadata, and life list."""
        body = request.get_json(silent=True)
        if not isinstance(body, dict):
            return json_error("request body must be a JSON object")
        destination = body.get("destination")
        if not isinstance(destination, str) or not destination.strip():
            return json_error("destination required")
        destination = destination.strip()
        if not os.path.isabs(destination) or "\x00" in destination:
            return json_error("destination must be an absolute folder path")
        include_locations = body.get("include_locations", False)
        if not isinstance(include_locations, bool):
            return json_error("include_locations must be a boolean")
        try:
            _, members = site_source.resolve(get_db(), body, launch=True)
        except ValueError as exc:
            return json_error(str(exc))
        effective = get_db().get_effective_config(cfg.load())
        vireo_dir = media_root(config["THUMB_CACHE_DIR"])

        def work(job: JobDict) -> JsonDict:
            from site_export import export_site

            thread_db = ctx.thread_db()
            started = time.time()

            def progress(current: int, total: int, filename: str, phase: str) -> None:
                payload = {
                    "current": current, "total": total,
                    "current_file": filename, "phase": phase,
                    "rate": round(current / max(time.time() - started, 0.01), 1),
                }
                job["progress"].update(payload)
                ctx.runner.push_event(job["id"], "progress", payload)

            try:
                site_source.bind(thread_db, members, launch=body)
                return export_site(
                    thread_db, vireo_dir, destination,
                    reserve_output=lambda path: library_sources.reserve_output(thread_db, path),
                    build_life_list=build_life_list_payload,
                    resolve_visual=resolve_visual,
                    options={
                        "include_locations": include_locations, "scoped": members is not None,
                        "working_copy_max_size": config_value(effective, "working_copy_max_size"),
                    },
                    progress_cb=progress,
                    checkpoint=lambda: ctx.checkpoint(job),
                    cancel_check=lambda: ctx.runner.cancellation_requested(job["id"]),
                    begin_commit=lambda: ctx.runner.begin_uncancellable(job["id"]),
                )
            finally:
                thread_db.close()

        return ctx.start(
            "export-site", work, pausable=True,
            config={"destination": destination, "include_locations": include_locations,
                    **({"library_source": body["library_source"]} if members is not None else {})},
        )

    return blueprint
