"""iNaturalist: submission prep, token save, direct upload and JPEG export.

``/api/inat/prepare`` prefills the submission modal, ``/api/inat/token``
validates and saves a token, ``/api/inat/review`` uploads only a photo, ``/api/inat/submit`` and
``/api/inat/submit-batch`` upload observations (rendering the photo's edit
recipe first), and ``/api/inat/export`` writes edited JPEGs carrying only
the metadata the user ticked. ``/api/inat/possible-duplicates`` compares
observations under review with those the account already has.
"""

from __future__ import annotations

import contextlib
import json
import logging
import math
import os
import sqlite3
import tempfile
from collections.abc import Callable
from typing import TYPE_CHECKING, Any

from app_paths import media_root
from config import config_value, read_raw_config_file, settings_write_lock
from db import Database
from file_replace import replace_file
from flask import Blueprint, current_app, jsonify, request
from inat_oauth import OAuthError
from keyword_normalization import keyword_match_key
from render_fingerprint import cache_save_options as _render_cache_save_options
from render_fingerprint import metadata_cache_matches as _render_metadata_cache_matches
from render_fingerprint import render_cache_fields as _camera_render_cache_fields
from render_source import (
    companion_image_can_replace_raw_result as _companion_image_can_replace_raw_result,
)
from render_source import (
    image_is_smaller_than_expected as _image_is_smaller_than_expected,
)
from render_source import path_satisfies_recipe_render as _path_satisfies_recipe_render
from render_source import (
    recipe_render_source as _recipe_render_source,
)
from render_source import (
    recipe_source_dimensions as _recipe_source_dimensions,
)
from services import location_picks, photo_locations
from services.photo_delivery import Delivery, View, render_view
from services.retained_cache import guarded_reader, reader_guard
from species_identity import SpeciesResolver, resolved_prediction_taxonomy
from web.background_jobs import make_background_job
from web.inat_oauth import register_inat_oauth
from web.location_edits import accuracy_error
from web.operations import Operation, operation_job
from web.operations import start as start_operation
from web.request_args import MAX_SELECTION_PHOTOS
from working_copy_cache import working_copy_publication_guard

if TYPE_CHECKING:
    from sqlite3 import Row
    from types import ModuleType

    from flask.typing import ResponseReturnValue
    from float_image import FloatImage
    from PIL import Image
    from services.service_types import JobDict, JsonDict, JsonError
    from services.visual_scope import VisualScope
    from species_identity import SpeciesIdentity
    from web.background_jobs import JobLaunch
    from web.web_types import AppConfig, GetDb, GetRunner

log = logging.getLogger(__name__)

# The submission dialog answers this error code with a field for a new manual token.
TOKEN_NEEDED = "inat_token_needed"


def _remember_inat_login(login: str) -> None:
    """Keep the username outside browser storage, which a new origin empties."""
    import config as cfg

    with settings_write_lock:
        raw = read_raw_config_file()
        if raw.get("inat_login") != login:
            raw["inat_login"] = login
            cfg.save(raw)


def _prediction_scientific_name(db: Database, pred: Row) -> str | None:
    """The binomial an iNaturalist observation may carry for ``pred``.

    A custom-label prediction's stored name can be another species' guess
    (legacy burst enrichment put Amazona rhodocorytha on "Lilac-crowned
    Amazon"), so resolve its label instead. None when nothing verifies it;
    callers then fall back to the label.
    """
    return resolved_prediction_taxonomy(pred, SpeciesResolver(db=db))["scientific_name"]


def _confirmed_species_identity(resolver: SpeciesResolver, entry: dict[str, str]) -> SpeciesIdentity:
    """Identity of one confirmed species keyword (``get_species_for_photos``
    entry with ``include_identities``): its linked taxon when it has one,
    otherwise whatever its name resolves to."""
    name, key = entry["name"], entry["key"]
    if key.startswith("taxon:") and key[6:].isdecimal():
        return resolver.resolve(name, source={"taxon_id": int(key[6:])})
    return resolver.display(name)


def _option_dedup_keys(name: str, identity: SpeciesIdentity) -> set[str]:
    """Signature for the picker's dedup set. Authoritative identity keys
    (``taxon:``/``scientific:``) stand alone so two taxa sharing a common
    display name don't collapse into one option; the normalized name is used
    only when the resolver had no identity to pin."""
    if identity.key.startswith(("taxon:", "scientific:")):
        return {identity.key}
    return {"name:" + keyword_match_key(name)}


def _species_options(db: Database, photo_id: int, primary: Row | None, min_conf: float | None) -> list[JsonDict]:
    """Every species on the photo, for the submission dialog's picker.

    Confirmed species keywords come first, then each detection's top
    current prediction that no confirmed keyword already names (so a photo
    of two animals offers both, not just the single best guess). The entry
    naming ``primary`` -- the top prediction the response's single-valued
    fields have always carried -- is marked ``primary``. An iNaturalist
    observation records one taxon, so the user picks among these.
    """
    resolver = SpeciesResolver(db=db)
    options: list[JsonDict] = []
    seen: list[set[str]] = []

    def add(
        name: str, scientific: str | None, source: str, confidence: float | None, identity: SpeciesIdentity,
        location_pick: str | None = None,
    ) -> None:
        if not name:
            return
        keys = _option_dedup_keys(name, identity)
        if any(keys & other for other in seen):
            return
        seen.append(keys)
        options.append({
            "species": name,
            "scientific_name": scientific or "",
            "source": source,
            "confidence": confidence,
            "primary": False,
            # The sentence for a species a nearby-species list chose over a
            # higher-scored guess (``services.location_picks``), else None.
            "location_pick": location_pick,
        })

    confirmed = db.photo_species.get_species_for_photos(
        [photo_id], include_identities=True,
    ).get(photo_id, [])
    for entry in confirmed:
        identity = _confirmed_species_identity(resolver, entry)
        add(entry["name"], identity.scientific_name, "confirmed", None, identity)
    for row in db.predictions.get_top_per_detection_for_photo(
        photo_id, min_detector_confidence=min_conf,
    ):
        add(row["species"], _prediction_scientific_name(db, row), "prediction",
            row["confidence"], resolver.prediction(row), location_picks.row_sentence(row))
    if primary:
        primary_keys = _option_dedup_keys(
            primary["species"], resolver.prediction(primary),
        )
        for keys, option in zip(seen, options, strict=True):
            if keys & primary_keys:
                option["primary"] = True
                break
    return options


def _tag_error(item: JsonDict) -> str | None:
    """Validate only the explicit selection. Never publish tags from a fresh catalog lookup."""
    tags = item.get("tags", [])
    if not isinstance(tags, list) or any(
        not isinstance(tag, str) or not tag.strip() or any(c in tag for c in "\x00\r\n")
        for tag in tags
    ):
        return "Tags must be a list of nonempty, single-line names."
    if any(len(tag) > 256 for tag in tags) or len(", ".join(tags)) > 750:
        return "Use up to 256 characters per tag and 750 characters across all tags."
    return None


def _normalize_export_submissions(submissions: list[object]) -> tuple[list[JsonDict], str | None]:
    """Coerce ``/api/inat/export`` submissions; ``(items, error message)``, ``[]`` on error."""
    normalized_submissions: list[JsonDict] = []
    for item in submissions:
        if not isinstance(item, dict):
            return [], "each submission must be an object"
        # A JSON value: int() rejects anything unusable.
        raw_photo_id: Any = item.get("photo_id")
        if isinstance(raw_photo_id, (bool, float)):
            return [], "photo_id must be an integer"
        try:
            photo_id = int(raw_photo_id)
        except (TypeError, ValueError):
            return [], "photo_id must be an integer"
        if error := _tag_error(item):
            return [], error
        normalized = dict(item)
        normalized["photo_id"] = photo_id
        if normalized.get("include_location", False):
            # JSON values: float() rejects anything unusable.
            latitude: Any = normalized.get("latitude")
            longitude: Any = normalized.get("longitude")
            if isinstance(latitude, bool) or isinstance(longitude, bool):
                return [], "latitude and longitude must be finite numbers"
            try:
                latitude = float(latitude)
                longitude = float(longitude)
            except (TypeError, ValueError):
                return [], "latitude and longitude must be finite numbers"
            if not math.isfinite(latitude) or not math.isfinite(longitude):
                return [], "latitude and longitude must be finite numbers"
            if not -90 <= latitude <= 90 or not -180 <= longitude <= 180:
                return [], "latitude or longitude is out of range"
            if error := accuracy_error(normalized.get("positional_accuracy")):
                return [], error
            normalized["latitude"] = latitude
            normalized["longitude"] = longitude
        normalized_submissions.append(normalized)
    return normalized_submissions, None


def _inat_export_metadata(item: JsonDict) -> JsonDict:
    """The metadata an export writes: only the fields the user ticked."""
    metadata: JsonDict = {}
    if "tags" in item:
        metadata["tags"] = item["tags"]
    if item.get("include_taxon", False):
        taxon_name = str(
            item.get("taxon_name") or ""
        ).strip()
        if taxon_name:
            metadata["taxon_name"] = taxon_name
    if item.get("include_date", False):
        observed_on = str(
            item.get("observed_on") or ""
        ).strip()
        if observed_on:
            # The modal discloses a calendar date, not capture
            # time or timezone, so export only that snapshot.
            metadata["timestamp"] = observed_on[:10]
    if item.get("include_location", False):
        latitude = item.get("latitude")
        longitude = item.get("longitude")
        if (
            latitude not in (None, "")
            and longitude not in (None, "")
        ):
            metadata["latitude"] = latitude
            metadata["longitude"] = longitude
            if item.get("positional_accuracy") is not None:
                metadata["positional_accuracy"] = item["positional_accuracy"]
    if item.get("include_description", False):
        description = str(
            item.get("description") or ""
        ).strip()
        if description:
            metadata["description"] = description[:10000]
    return metadata


def _inat_export_work(
    ctx: JobLaunch, submissions: list[JsonDict], *, destination: str, vireo_dir: str, quality: int, wc_max_size: int,
    reveal: bool, prepare_batch: bool,
) -> Callable[..., JsonDict]:
    """The ``inat-export`` job's work function over normalized submissions."""
    from inat_batch import UploadBatch
    from inat_export import (
        InatExportError,
        export_inat_photo,
        reveal_inat_exports,
    )
    from publication import resolve_preview

    def work(job: JobDict) -> JsonDict:
        batch = UploadBatch(destination) if prepare_batch else None
        folder = str(batch.photos) if batch else destination
        thread_db = ctx.thread_db()
        exported = []
        errors = []
        total = len(submissions)
        job["progress"]["total"] = total
        try:
            for index, item in enumerate(submissions, start=1):
                if ctx.runner.is_cancelled(job["id"]):
                    break
                photo_id = item["photo_id"]
                photo = thread_db.photos.get(
                    photo_id, verify_workspace=True,
                )
                filename = photo["filename"] if photo else ""
                try:
                    if not photo:
                        raise InatExportError("Photo not found")
                    metadata = _inat_export_metadata(item)
                    override = resolve_preview(thread_db, photo_id, item.get("publication_token"), vireo_dir)
                    path = export_inat_photo(
                        thread_db,
                        vireo_dir,
                        photo_id,
                        destination,
                        metadata,
                        quality=quality,
                        working_copy_max_size=wc_max_size,
                        recipe_override=override,
                        batch=batch,
                    )
                    exported.append({
                        "photo_id": photo_id,
                        "path": path,
                        "filename": os.path.basename(path),
                    })
                except (InatExportError, OSError, ValueError) as exc:
                    # ``filename`` names the photo in the job's error
                    # list ("bird.jpg: render failed"), which the runner
                    # builds from these entries.
                    errors.append({
                        "photo_id": photo_id,
                        "filename": filename,
                        "error": str(exc),
                    })
                finally:
                    job["progress"]["current"] = index
                    job["progress"]["current_file"] = filename
                    ctx.runner.push_event(job["id"], "progress", {
                        "current": index,
                        "total": total,
                        "current_file": filename,
                        "phase": "Exporting for iNaturalist",
                    })

            revealed = False
            cancelled = ctx.runner.is_cancelled(job["id"])
            manifest = None
            if batch and not cancelled and not errors:
                try:
                    manifest = str(batch.finish())
                except (ValueError, OSError) as exc:
                    errors.append({"filename": "manifest.json", "error": str(exc)})
            if exported and reveal and not cancelled and (not batch or manifest):
                revealed = reveal_inat_exports([item["path"] for item in exported], folder)
            # Like export and move: a photo that failed to export fails
            # the job, so 5 of 10 exported doesn't read as "completed".
            # The counts stay in the result for the summary and modal.
            return {
                "ok": not errors,
                "exported": exported,
                "errors": errors,
                "destination": folder,
                "revealed": revealed,
                **({"manifest": manifest} if batch else {}),
            }
        finally:
            thread_db.close()

    return work


def _inat_retry_load_from_original(
    img: Image.Image | FloatImage | None, source_path: str, using_working_copy: bool, fallback_path: str,
    load_kwargs: JsonDict, expected_meta: JsonDict,
) -> tuple[Image.Image | FloatImage | None, str, bool]:
    """Retry a failed working-copy decode from the original.

    Returns ``(img, source_path, using_working_copy)``; on a successful
    retry ``expected_meta`` is re-keyed to the original.
    """
    from image_loader import load_image

    if img is None and using_working_copy and fallback_path and (
        os.path.isfile(fallback_path)
        and os.path.abspath(fallback_path)
        != os.path.abspath(source_path)
    ):
        # Working copy was evicted between validation and decode;
        # retry from the original before the companion fallback so
        # RAW primaries still use the highlight-preserving decode.
        retry_img = load_image(
            fallback_path, max_size=None, **load_kwargs,
        )
        if retry_img is not None:
            source_mtime = expected_meta["source_mtime"]
            with contextlib.suppress(OSError):
                source_mtime = os.path.getmtime(fallback_path)
            expected_meta["source_path"] = fallback_path
            expected_meta["source_mtime"] = source_mtime
            return retry_img, fallback_path, False
    return img, source_path, using_working_copy


def _inat_companion_fallback(
    photo: Row, img: Image.Image | FloatImage | None, source_path: str, primary_is_raw: bool,
) -> Image.Image | FloatImage | None:
    """Swap a failed or undersized RAW decode for the companion JPEG.

    Returns the image to render (possibly ``img`` itself, possibly None);
    an ``img`` that is replaced is closed.
    """
    from image_loader import load_image

    expected_w, expected_h = 0, 0
    needs_companion = False
    if primary_is_raw:
        # libraw may return the embedded JPEG when demosaic fails — see
        # _external_edit_handoff_path for the same gate. Without this an
        # unsupported RAW would upload clipped/undersized pixels to
        # iNaturalist even when a usable sidecar JPEG exists. Both axes
        # checked via the shared helper.
        expected_w, expected_h = _recipe_source_dimensions(photo)
        needs_companion = img is None or _image_is_smaller_than_expected(
            img, expected_w, expected_h,
        )
    if needs_companion:
        # Mirror _external_edit_handoff_path: libraw may fail to decode
        # this RAW variant, but the full-size companion JPEG can still
        # carry the recipe for iNaturalist. Without this fallback the
        # upload silently fails for RAW+JPEG pairs whose RAW is
        # unsupported. Cache key stays on the RAW source — see comment
        # in _external_edit_handoff_path for the contract trade-off.
        companion_path = photo["companion_path"]
        folder_path = photo["folder_path"]
        if folder_path and companion_path:
            companion_abs = os.path.join(folder_path, companion_path)
            if (
                os.path.exists(companion_abs)
                and os.path.abspath(companion_abs)
                != os.path.abspath(source_path)
            ):
                companion_img = load_image(companion_abs, max_size=None)
                # Prefer companion when it covers the expected size on
                # both axes — a long-edge-only check misses cases like a
                # 6000x3376 embedded preview "tying" a 6000x4000 sidecar
                # and losing the short-edge content.
                if companion_img is not None and _companion_image_can_replace_raw_result(
                    companion_img, img, expected_w, expected_h,
                ):
                    if img is None:
                        log.info(
                            "iNat upload RAW decode failed for photo %s; "
                            "falling back to companion JPEG %s",
                            photo["id"], companion_abs,
                        )
                    else:
                        log.info(
                            "iNat upload RAW decode fell back to "
                            "undersized embedded JPEG (%dx%d) for "
                            "photo %s; using companion JPEG %s (%dx%d)",
                            img.size[0], img.size[1], photo["id"],
                            companion_abs,
                            companion_img.size[0],
                            companion_img.size[1],
                        )
                        img.close()
                    img = companion_img
                elif companion_img is not None:
                    companion_img.close()
    return img


def _plain_upload_copy(source: str, directory: str, photo_id: int) -> tuple[str, None] | tuple[None, str]:
    """Send only pixels. Location is an explicit field on the observation.

    Even an unedited additional view can contain its own EXIF or XMP GPS.
    Decode before creating the observation and never fall back to the original.
    """
    from image_loader import load_image

    path = os.path.join(directory, f"{photo_id}.jpg")
    try:
        image = load_image(source, max_size=None)
        if image is None:
            return None, "Could not read the photo for upload."
        with image, image.convert("RGB") as pixels:
            pixels.info.clear()
            pixels.save(path, format="JPEG", quality=95, subsampling=0)
    except (OSError, ValueError):
        return None, "Could not prepare a metadata-free photo for upload."
    return path, None


def _write_inat_upload_render(
    img: Image.Image | FloatImage, recipe: JsonDict, photo: Row, vireo_dir: str, out_dir: str, out_path: str,
    meta_path: str, expected_meta: JsonDict, primary_path: str,
) -> None:
    """Render ``recipe`` onto ``img`` and publish the JPEG and its cache key.

    Closes ``img`` (and the render) whether or not the write succeeds.
    """
    import config as cfg
    import local_masks as _local_masks
    from image_edits import apply_recipe_to_loaded_image

    rendered = None
    tmp_path = None
    fd = None
    try:
        rendered = apply_recipe_to_loaded_image(
            img, recipe,
            camera_metadata=photo,
            native_size=_recipe_source_dimensions(photo),
            local_mask=_local_masks.load_snapshot(
                vireo_dir, photo["id"], recipe,
            ),
        )
        quality = config_value(cfg.load(), "working_copy_quality")
        fd, tmp_path = tempfile.mkstemp(
            prefix=f".{photo['id']}.", suffix=".jpg.tmp", dir=out_dir,
        )
        os.close(fd)
        fd = None
        options = _render_cache_save_options(photo, recipe, primary_path, image=rendered)
        # Pillow can inherit a source JPEG comment. Keep only our cache marker.
        rendered.info.pop("comment", None)
        rendered.save(tmp_path, format="JPEG", quality=quality, **options)
        replace_file(tmp_path, out_path)
        expected_meta.update(_camera_render_cache_fields(photo, recipe, image=rendered))
        with open(meta_path, "w", encoding="utf-8") as f:
            json.dump(expected_meta, f, sort_keys=True)
    except Exception:  # broad: close and remove the unpublished temporary upload, then re-raise
        if fd is not None:
            with contextlib.suppress(OSError):
                os.close(fd)
        with contextlib.suppress(OSError):
            if tmp_path:
                os.unlink(tmp_path)
        raise
    finally:
        if rendered is not None:
            rendered.close()
        if rendered is not img:
            img.close()


def _valid_observation_point(lat: object, lng: object) -> bool:
    return (isinstance(lat, (float, int)) and isinstance(lng, (float, int))
            and not isinstance(lat, bool) and not isinstance(lng, bool)
            and -90 <= lat <= 90 and -180 <= lng <= 180)


def _observation_accuracy_error(data: JsonDict) -> str | None:
    radius = data.get("positional_accuracy")
    if radius is not None and not _valid_observation_point(data.get("latitude"), data.get("longitude")):
        return "Accuracy requires valid coordinates."
    return accuracy_error(radius)


def _observation_defaults(
    db: Database, photo: Row, photo_id: int, data: JsonDict, pred: Row | None,
) -> tuple[str | None, str | None, float | None, float | None, int | None]:
    """Return taxon, observed date, point and positional accuracy for an observation.

    ``data`` overrides the prediction's taxon and the capture date; the
    photo's effective location is returned for the caller to override.
    """
    default_taxon = (
        (_prediction_scientific_name(db, pred) or pred["species"]) if pred else None
    )
    taxon = data.get("taxon_name", default_taxon)
    observed_on = (
        data["observed_on"]
        if "observed_on" in data
        else (photo["timestamp"][:10] if photo["timestamp"] else None)
    )
    loc = photo_locations.get_effective_photo_location(db, photo_id)
    photo_lat = loc["latitude"] if loc else None
    photo_lng = loc["longitude"] if loc else None
    # Explicit coordinates belong to the submitted observation. Never
    # borrow a saved radius for a different point or an omitted location.
    radius = data.get("positional_accuracy") if "latitude" in data else (loc or {}).get("accuracy_m")
    return taxon, observed_on, photo_lat, photo_lng, radius


def _duplicate_check_items(items: object) -> tuple[list[JsonDict], str | None]:
    """The observations to compare with existing ones, or why they cannot be."""
    if (not isinstance(items, list) or not 0 < len(items) <= MAX_SELECTION_PHOTOS
            or not all(isinstance(item, dict) for item in items)):
        return [], "Choose observations to check."
    for item in items:
        extra = item.get("additional_photo_ids", [])
        ids = [item.get("photo_id"), *(extra if isinstance(extra, list) else [None])]
        if len(ids) > 20 or any(type(pid) is not int or not 0 < pid < 2**63 for pid in ids):
            return [], "Choose up to 20 photos for each observation."
        if not all(isinstance(item.get(key, ""), str) for key in ("taxon_name", "observed_on")):
            return [], "Enter the species and date as text."
        if item.get("taxon_id") is not None and type(item["taxon_id"]) is not int:
            return [], "Invalid iNaturalist taxon."
    return items, None


class InatTokenGeneration:
    """Per-app counter that lets only the newest token write win.

    ``/api/inat/token`` validates a token against iNaturalist before saving
    it, and that remote call can finish out of order. Every token write --
    a modal save starting validation, or a settings write that changes
    ``inat_token`` -- calls :meth:`advance`; a modal save persists only if
    :attr:`current` still equals the value it saw when it started.

    One instance is created per app and shared by the iNaturalist and
    settings blueprints. It has no lock of its own: every read of
    :attr:`current` and every :meth:`advance` call must happen while
    holding ``settings_write_lock``, which also serializes the config-file
    writes the counter guards.
    """

    def __init__(self) -> None:
        self.current = 0

    def advance(self) -> None:
        """Invalidate in-flight modal validations after any token write."""
        self.current += 1


def create_inat_blueprint(
    get_db: GetDb,
    json_error: JsonError,
    get_runner: GetRunner,
    db_path: str,
    config: AppConfig,
    *,
    token_generation: InatTokenGeneration,
    visual: VisualScope,
) -> Blueprint:
    """Build the iNaturalist blueprint.

    ``config`` is the Flask app's config mapping (``THUMB_CACHE_DIR``).
    The token route reads and writes the settings file under
    ``config.settings_write_lock``, and shares ``token_generation`` (the
    app's one :class:`InatTokenGeneration`) with the settings writes that
    change ``inat_token``.
    """
    blueprint = Blueprint("inat", __name__)
    oauth = register_inat_oauth(blueprint)
    background_job = make_background_job(get_runner, get_db, db_path, Database)

    @blueprint.get("/api/inat/species-match")
    def api_inat_species_match() -> ResponseReturnValue:
        from inat_export import linked_species

        name = request.args.get("name", "").strip()
        match = linked_species(SpeciesResolver(db=get_db()), name)
        if not match:
            return json_error("No unique linked species found. Try the scientific name.", 404)
        return jsonify({"name": match["scientific"], "common_name": match["common"], "id": match["taxon_id"]})

    @blueprint.get("/api/inat/locations")
    def api_inat_locations() -> ResponseReturnValue:
        places = get_db().locations.located_keywords_in_workspace(include_unlocated=True)
        return jsonify([{"id": row["id"], "name": row["name"],
                         "located": row["latitude"] is not None and row["longitude"] is not None}
                        for row in sorted(places, key=lambda row: row["name"].casefold())])

    @blueprint.get("/api/inat/account-species")
    def api_inat_account_species() -> ResponseReturnValue:
        import inat

        login = request.args.get("login", "").strip()
        if not login or len(login) > 100 or not all(c.isalnum() or c in "_-" for c in login):
            return json_error("Enter an iNaturalist username.")
        try:
            if "location_id" in request.args:
                location_id = request.args.get("location_id", type=int)
                places = get_db().locations.located_keywords_in_workspace()
                place = next((row for row in places if row["id"] == location_id), None)
                if place is None:
                    return json_error("Select a location with coordinates.")
                return jsonify(inat.account_species(login, {
                    "lat": place["latitude"], "lng": place["longitude"], "radius": 10,
                }))
            observer = inat.account_species(login)
        except inat.InatApiError as exc:
            return json_error(str(exc), 502)
        _remember_inat_login(observer["login"])
        return jsonify(observer)

    @blueprint.post("/api/inat/views")
    def api_inat_views() -> ResponseReturnValue:
        """Rank additional views within the current observation's scope."""
        from services.inat_views import suggest
        from web.life_list import trip_scope

        db = get_db()
        body = request.get_json(silent=True)
        if not isinstance(body, dict):
            return json_error("Choose a photo.")
        ids, exclude = body.get("selected"), body.get("exclude", [])
        if (not isinstance(ids, list) or not 1 <= len(ids) <= 20 or not isinstance(exclude, list)
                or len(exclude) > MAX_SELECTION_PHOTOS
                or any(type(i) is not int or not 0 < i < 2**63 for i in ids + exclude)
                or len(set(ids)) != len(ids)):
            return json_error("Choose up to 20 distinct views.")
        try:
            trip = trip_scope(db, visual, preparing=True)
        except ValueError as exc:
            return json_error(str(exc))
        return jsonify(views=suggest(db, os.path.dirname(db_path), ids, set(exclude), trip or {}))

    def search_account() -> tuple[str, str | None]:
        """The account to search for duplicates, and its token when Vireo has a working one.

        Without a token the search still reads what the account shows publicly.
        """
        import config as cfg
        import inat

        account = oauth.account()
        if account.login:
            try:
                return account.login, oauth.token(account)
            except OAuthError as exc:
                log.warning("Searching public observations only: %s", exc)
                return account.login, None
        user_cfg = cfg.load()
        saved = user_cfg.get("inat_token")
        user = inat.validate_token(saved) if saved else None
        if user and user.get("login"):
            return user["login"], saved
        return user_cfg.get("inat_login") or "", None

    @blueprint.post("/api/inat/possible-duplicates")
    def api_inat_possible_duplicates() -> ResponseReturnValue:
        """Compare reviewed observations with those the account already has. Writes nothing."""
        import inat
        from services.inat_duplicates import DuplicateCheck, coverage

        items, invalid = _duplicate_check_items((request.get_json(silent=True) or {}).get("observations"))
        if invalid:
            return json_error(invalid)
        db = get_db()
        ids = {pid for item in items for pid in (item["photo_id"], *item.get("additional_photo_ids", []))}
        if not all(db.workspace_folders.photo_in_workspace(pid, db.catalog_key) for pid in ids):
            return json_error("Photo not found in the library.", 404)
        failed = False
        try:
            login, token = search_account()
            if login:
                check = DuplicateCheck(db, lambda start, end: inat.observations_between(login, start, end, token))
                return jsonify(retry=False, results=[
                    {"photo_id": found["photo_id"], "matches": found["matches"], "checked": bool(found["start"]),
                     "coverage": coverage(found, login, public_only=token is None)}
                    for found in map(check.find, items)
                ])
        except inat.InatApiError as exc:
            log.warning("Duplicate search failed: %s", exc)
            failed = True
        # Vireo's own uploads can still be compared without the account.
        check = DuplicateCheck(db, None)
        reason = "Vireo could not search iNaturalist" if failed else "No iNaturalist account is set up"
        note = reason + ", so only observations sent from Vireo were compared."
        return jsonify(retry=failed, results=[
            {"photo_id": item["photo_id"], "matches": check.find(item)["matches"], "checked": False, "coverage": note}
            for item in items
        ])

    @blueprint.post("/api/jobs/prepare-inat")
    @background_job
    def api_prepare_inat(ctx: JobLaunch) -> ResponseReturnValue:
        """Prepare one observation for review or save recommendations for a filtered list."""
        from highlights_payload import build_life_list_payload
        from publication import Publication
        from services.inat_preparation import prepare_all
        from web.life_list import trip_scope

        data = request.get_json(silent=True) or {}
        try:
            trip = trip_scope(get_db(), visual, preparing=True)
        except ValueError as exc:
            return json_error(str(exc))
        if trip is None or not isinstance(data, dict):
            return json_error("Select a species and a photo from the trip list.")
        rows = data.get("entries", [data])
        if not isinstance(rows, list) or not rows:
            return json_error("Choose at least one species from the trip list.")
        seen = set()
        for row in rows:
            if (not isinstance(row, dict) or not isinstance(row.get("species"), str)
                    or not row["species"].strip() or type(row.get("taxon_id")) is not int
                    or type(row.get("photo_id")) is not int or row["taxon_id"] in seen):
                return json_error("Select each species once with a photo from the trip list.")
            seen.add(row["taxon_id"])
        media_dir = media_root(config["THUMB_CACHE_DIR"])

        def work(job: JobDict) -> JsonDict:
            with contextlib.closing(ctx.thread_db()) as db:
                if "entries" in data:
                    return prepare_all(
                        db, trip, rows, config["THUMB_CACHE_DIR"], lambda: ctx.checkpoint(job),
                        lambda event: ctx.runner.push_event(job["id"], "progress", event),
                    )
                entries = build_life_list_payload(
                    db, photos_per_species=None, species_filter=data["species"], taxon_id=data["taxon_id"], trip=trip,
                )["species"]
                if len(entries) != 1 or not any(p["id"] == data["photo_id"] for p in entries[0]["photos"]):
                    return {"ok": False, "errors": ["The trip list changed. Refresh it and try again."]}
                entry = entries[0]

                def progress(checked: int, skipped: int, total: int, filename: str) -> None:
                    ctx.runner.push_event(job["id"], "progress", {
                        "phase": "Comparing photos for iNaturalist", "current_file": filename,
                        "current": checked + skipped, "total": total,
                    })

                run = Publication(db, media_dir, db.effective_config(), cache_dir=config["THUMB_CACHE_DIR"],
                                  checkpoint=lambda: ctx.checkpoint(job), progress=progress)
                result = run.prepare_for_review(entry, life=True)
                # A review reopened from Jobs must keep the same taxon and
                # account check as the comparison that requested it.
                login = data.get("login")
                if (result["ok"] and entry.get("inat_id") and entry.get("scientific_name")
                        and isinstance(login, str) and 0 < len(login) <= 100
                        and all(c.isalnum() or c in "_-" for c in login)):
                    result["comparison"] = {
                        "login": login, "name": entry["scientific_name"], "id": entry["inat_id"],
                    }
                return result

        from web.job_recovery import comparison_config
        entries = [{key: row[key] for key in ("species", "taxon_id", "photo_id")} for row in rows]
        selection = {"entries": entries} if "entries" in data else dict(entries[0], login=data.get("login"))
        if "library_source" in data:
            selection["library_source"] = data["library_source"]
        return ctx.start("prepare-inat", work, pausable=True, config=comparison_config("prepare-inat", selection))

    def prepare_edit(db: Database, pid: int) -> JsonDict:
        from publication import Publication, resolve_preview

        token = request.headers.get("X-Vireo-Publication")
        if not token:
            return {}
        media_dir = media_root(config["THUMB_CACHE_DIR"])
        if token == "auto":
            if db.get_photo_edit_recipe(pid):
                return {}
            run = Publication(db, media_dir, db.effective_config(), identification=True)
            try:
                version = run.explicit(pid)
            except (OSError, ValueError):
                return {"publication_warning": "Could not compare edits. Check the original before sending."}
            if not version or not version.automatic:
                return {"publication_warning": run.review[0]} if run.review else {}
            token = run.preview(pid)
        return {"publication_token": token, "publication_recipe": resolve_preview(db, pid, token, media_dir)}

    @blueprint.route("/api/inat/prepare/<int:photo_id>")
    def api_inat_prepare(photo_id: int) -> ResponseReturnValue:
        """Prepare iNaturalist submission data for a photo."""
        import config as cfg

        db = get_db()
        photo = db.photos.get_with_folder_path(photo_id)
        if not photo:
            return json_error("Photo not found", 404)
        if not db.workspace_folders.photo_in_workspace(photo_id, db.catalog_key):
            return json_error(
                f"Photo {photo_id} does not belong to the library", 403,
            )

        # Use the current-fingerprint helper so a photo with cached
        # predictions from multiple label sets doesn't prefill iNat with
        # a species from a stale label set. Apply the effective library
        # detector_confidence floor so we never prefill a taxon from a
        # detection the UI threshold hides.
        min_conf = config_value(db.get_effective_config(cfg.load()), "detector_confidence")
        pred = db.predictions.get_top_for_photo(
            photo_id, min_detector_confidence=min_conf,
        )

        species = pred["species"] if pred else ""
        scientific = (_prediction_scientific_name(db, pred) or "") if pred else ""

        loc = photo_locations.get_effective_photo_location(db, photo_id)
        lat = loc["latitude"] if loc else None
        lng = loc["longitude"] if loc else None
        # The browser uploader does not document query parameters for
        # pre-filling an observation. In particular, taxon_name is an
        # observation-search parameter, not an uploader parameter. Open the
        # generic uploader and keep the prepared metadata in this response for
        # Vireo's authenticated direct-upload flow.
        upload_url = "https://www.inaturalist.org/observations/upload"

        # Check submission history
        subs = db.inat.get_submissions([photo_id])
        already = photo_id in subs

        user_cfg = cfg.load()
        account = oauth.account()
        mode = "direct" if account.login or user_cfg.get("inat_token") else "quick"
        from publication import saved_preview

        try:
            prepared = prepare_edit(db, photo_id)
            prepared["saved_token"] = saved_preview(db, photo_id)
        except ValueError as exc:
            return json_error(str(exc), 409)

        return jsonify({
            **prepared,
            "species": species,
            "scientific_name": scientific,
            "confidence": pred["confidence"] if pred else 0,
            # Why the prefilled species is not the highest-scored guess, when
            # a nearby-species list chose it; None otherwise.
            "location_pick": location_picks.row_sentence(pred),
            # Every species on the photo (confirmed keywords, then each
            # detection's top prediction); the fields above stay the primary.
            "species_options": _species_options(db, photo_id, pred, min_conf),
            "tag_options": [row["name"] for row in db.photo_keywords.get_for_photo(photo_id)],
            "timestamp": photo["timestamp"],
            "latitude": lat,
            "longitude": lng,
            "positional_accuracy": (loc or {}).get("accuracy_m"),
            "filename": photo["filename"],
            # The view picker opens on this folder, around this photo.
            "folder_id": photo["folder_id"],
            "edit_recipe": db.get_photo_edit_recipe(photo_id),
            "upload_url": upload_url,
            "mode": mode,
            "oauth_login": account.login,
            "direct_upload_enabled": mode == "direct",
            "photo_upload_requires_token": mode != "direct",
            "already_submitted": already,
            "existing_observation_url": subs[photo_id]["observation_url"] if already else None,
        })

    @blueprint.route("/api/inat/validate-token", methods=["POST"])
    def api_inat_validate_token() -> ResponseReturnValue:
        """Validate an iNaturalist API token."""
        import inat
        body = request.json or {}
        token = body.get("token", "")
        if not token:
            return json_error("Token is required")
        try:
            result = inat.validate_token(token)
        except inat.InatApiError as exc:
            return json_error(str(exc), 502)
        if result is None:
            return json_error("Invalid or expired token", 401)
        return jsonify(result)

    @blueprint.route("/api/inat/token", methods=["POST"])
    def api_inat_save_token() -> ResponseReturnValue:
        """Validate and save an iNaturalist token from the submission modal."""
        import config as cfg
        import inat

        if oauth.account().login:
            return json_error("Disconnect iNaturalist in Settings before switching to a manual token.", 409)
        body = request.get_json(silent=True) or {}
        token = str(body.get("token") or "").strip()
        if not token:
            return json_error("Token is required")
        with settings_write_lock:
            token_generation.advance()
            request_generation = token_generation.current
            token_at_validation_start = read_raw_config_file().get(
                "inat_token", "",
            )
        try:
            user = inat.validate_token(token)
        except inat.InatApiError as exc:
            return json_error(str(exc), 502)
        if user is None:
            return json_error("Invalid or expired token", 401)

        # Preserve the raw config shape instead of writing cfg.load(), which
        # would pin every default into config.json.  Invalid tokens never reach
        # disk; validation and persistence are one user action in this flow.
        # Only the newest validation request may persist: remote validation can
        # finish out of order when a modal is closed and reopened, and an older
        # response must not overwrite the token chosen by the newer flow.
        with settings_write_lock:
            if request_generation != token_generation.current:
                return json_error(
                    "A newer token validation superseded this request", 409,
                )
            raw = read_raw_config_file()
            if raw.get("inat_token", "") != token_at_validation_start:
                return json_error(
                    "The iNaturalist token changed while this request was "
                    "being validated", 409,
                )
            raw["inat_token"] = token
            cfg.save(raw)
        return jsonify({"ok": True, "login": user.get("login")})

    @blueprint.route("/api/inat/export", methods=["POST"])
    @background_job
    def api_inat_export(ctx: JobLaunch) -> ResponseReturnValue:
        """Export edited JPEGs with only the selected iNaturalist metadata."""
        import config as cfg

        body = request.get_json(silent=True) or {}
        destination = str(body.get("destination") or "").strip()
        submissions = body.get("submissions")
        if not destination:
            return json_error("destination is required")
        if not os.path.isabs(destination):
            return json_error("destination must be an absolute path")
        if not isinstance(submissions, list) or not submissions:
            return json_error("submissions array is required")
        if len(submissions) > MAX_SELECTION_PHOTOS:
            return json_error(
                f"too many photos in selection: {len(submissions)} sent, at most {MAX_SELECTION_PHOTOS} per request",
                400,
            )
        submissions, invalid = _normalize_export_submissions(submissions)
        if invalid is not None:
            return json_error(invalid)

        db = get_db()
        effective_cfg = db.get_effective_config(cfg.load())
        quality = config_value(effective_cfg, "working_copy_quality")
        wc_max_size = config_value(effective_cfg, "working_copy_max_size")
        vireo_dir = media_root(config["THUMB_CACHE_DIR"])
        reveal = bool(body.get("reveal", False))
        prepare_batch = body.get("prepare_batch", False)
        if not isinstance(prepare_batch, bool):
            return json_error("prepare_batch must be a boolean")
        if prepare_batch and any(
            item.get("include_taxon") is not True or not str(item.get("taxon_name") or "").strip()
            for item in submissions
        ):
            return json_error("Include a species for every photo or turn off scientific filenames.")

        work = _inat_export_work(
            ctx, submissions,
            destination=destination,
            vireo_dir=vireo_dir,
            quality=quality,
            wc_max_size=wc_max_size,
            reveal=reveal, prepare_batch=prepare_batch,
        )

        return ctx.start(
            "inat-export",
            work,
            pausable=True,
            config={
                "photo_ids": [item["photo_id"] for item in submissions],
                "destination": destination,
            },
        )

    def _inat_edit_recipe_source(photo: Row, recipe: JsonDict, fallback_path: str) -> tuple[str, bool]:
        from image_loader import RAW_EXTENSIONS

        vireo_dir = media_root(config["THUMB_CACHE_DIR"])
        folders = {photo["folder_id"]: photo["folder_path"]}
        primary_is_raw = (
            os.path.splitext(photo["filename"])[1].lower() in RAW_EXTENSIONS
        )
        if recipe.get("crop"):
            source_path, using_working_copy = _recipe_render_source(
                photo, recipe, 0, vireo_dir, folders,
            )
            return source_path or fallback_path, bool(using_working_copy)

        # For RAW primaries, skip the working-copy short-circuit while the
        # RAW source is available: legacy working copies predate the
        # highlight-preserving RAW decode and would feed iNat a clipped JPEG
        # to apply the recipe to. If the RAW source is offline/missing, the
        # working copy is the only local fallback.
        wc_rel = photo["working_copy_path"]
        if wc_rel and (
            not primary_is_raw or not os.path.exists(fallback_path)
        ):
            wc_path = (
                wc_rel if os.path.isabs(wc_rel)
                else os.path.join(vireo_dir, wc_rel)
            )
            if (
                os.path.exists(wc_path)
                and (not recipe or _path_satisfies_recipe_render(wc_path, photo, recipe, 0))
            ):
                return wc_path, True

        companion_path = photo["companion_path"]
        raw_source_available = os.path.exists(fallback_path)
        # RAW primaries are decoded with RAW_DECODE_LINEAR later;
        # only use the clipped camera JPEG when the RAW source is offline.
        if companion_path and (not primary_is_raw or not raw_source_available):
            companion = os.path.join(photo["folder_path"], companion_path)
            if (
                os.path.exists(companion)
                and (not recipe or _path_satisfies_recipe_render(companion, photo, recipe, 0))
            ):
                return companion, False
        return fallback_path, False

    def upload_recipe(db: Database, photo: Row) -> JsonDict | None:
        from image_loader import RAW_EXTENSIONS

        recipe = db.get_photo_edit_recipe(photo["id"])
        if recipe or os.path.splitext(photo["filename"])[1].lower() not in RAW_EXTENSIONS:
            return recipe
        return {}

    def _inat_upload_photo_path(
        db: Database, photo: Row, fallback_path: str, directory: str, override: JsonDict | None,
    ) -> tuple[str, None] | tuple[None, str]:
        vireo_dir = media_root(config["THUMB_CACHE_DIR"])
        recipe = override or upload_recipe(db, photo)
        if recipe is None:
            return _plain_upload_copy(fallback_path, directory, photo["id"])

        from edit_recipe import recipe_to_json
        from image_edits import EDIT_MATH_VERSION
        from image_loader import RAW_DECODE_LINEAR, RAW_EXTENSIONS, load_image

        source_path, using_working_copy = _inat_edit_recipe_source(
            photo, recipe, fallback_path,
        )
        fallback_available = bool(
            fallback_path and os.path.isfile(fallback_path)
        )
        # When the original is offline the working copy is the only usable
        # local source; the retry-from-original recovery below cannot save us.
        # Hold the publication/eviction guard through the exists → getmtime →
        # decode window so quota enforcement cannot unlink the working copy
        # mid-upload. Guard is an RLock, so nested acquisitions inside
        # load_image are safe.
        pin_working_copy = using_working_copy and not fallback_available
        source_pin_cm = (
            working_copy_publication_guard()
            if pin_working_copy else contextlib.nullcontext()
        )
        with source_pin_cm:
            if not source_path or not os.path.isfile(source_path):
                if using_working_copy and fallback_available:
                    # Quota enforcement can unlink the working copy between
                    # recipe-source resolution and this existence check.
                    source_path = fallback_path
                    using_working_copy = False
                else:
                    return None, f"{photo['filename']}: source file missing"

            out_dir = os.path.join(vireo_dir, "inat-uploads")
            os.makedirs(out_dir, exist_ok=True)
            out_path = os.path.join(out_dir, f"{photo['id']}.jpg")
            meta_path = os.path.join(out_dir, f"{photo['id']}.json")
            try:
                source_mtime = os.path.getmtime(source_path)
            except FileNotFoundError:
                if using_working_copy and fallback_available:
                    source_path = fallback_path
                    using_working_copy = False
                    source_mtime = os.path.getmtime(source_path)
                else:
                    return None, f"{photo['filename']}: source file missing"
            recipe_json = recipe_to_json(recipe) or ""
            # Include the edit-math version so a math bump invalidates this
            # cached render — the JPEG is keyed by recipe/source/mtime, none
            # of which change when only the per-pixel rendering math does, so
            # without this we'd keep submitting stale renders to iNaturalist
            # after a deploy.
            expected_meta = {
                "recipe": recipe_json,
                "source_path": source_path,
                "source_mtime": source_mtime,
                "edit_math_version": EDIT_MATH_VERSION,
                "strip_source_metadata": True,
                **_camera_render_cache_fields(photo, recipe, source_path),
            }
            try:
                if os.path.isfile(out_path) and os.path.isfile(meta_path):
                    with open(meta_path, encoding="utf-8") as f:
                        cached_meta = json.load(f)
                    if _render_metadata_cache_matches(
                        out_path, cached_meta, expected_meta, photo, recipe, fallback_path,
                    ):
                        return out_path, None
            except (OSError, ValueError, TypeError):
                pass

            # Derive the decode mode from the primary photo's extension rather
            # than source_path so a future change to source_path resolution
            # (working copy, companion JPEG fallback, etc.) cannot silently
            # bypass RAW_DECODE_LINEAR for a RAW primary.
            primary_is_raw = os.path.splitext(photo["filename"])[1].lower() in RAW_EXTENSIONS
            load_kwargs = {"raw_decode": RAW_DECODE_LINEAR} if primary_is_raw else {}
            img = load_image(source_path, max_size=None, **load_kwargs)
            img, source_path, using_working_copy = _inat_retry_load_from_original(
                img, source_path, using_working_copy, fallback_path,
                load_kwargs, expected_meta,
            )
        img = _inat_companion_fallback(photo, img, source_path, primary_is_raw)
        if img is None:
            return None, f"{photo['filename']}: failed to load image"
        _write_inat_upload_render(
            img, recipe, photo, vireo_dir, out_dir, out_path, meta_path,
            expected_meta, fallback_path,
        )
        return out_path, None

    def _offline_original_has_render_source(db: Database, photo: Row) -> bool:
        """Whether an edit recipe can render from a local copy of ``photo``."""
        recipe = upload_recipe(db, photo)
        wc_rel = photo["working_copy_path"]
        wc_abs = (
            wc_rel if wc_rel and os.path.isabs(wc_rel)
            else os.path.join(
                media_root(config["THUMB_CACHE_DIR"]), wc_rel,
            )
            if wc_rel else None
        )
        companion_abs = (
            os.path.join(photo["folder_path"], photo["companion_path"])
            if photo["companion_path"] else None
        )
        return bool(
            recipe is not None
            and (
                (wc_abs and os.path.isfile(wc_abs))
                or (companion_abs and os.path.isfile(companion_abs))
            )
        )

    def prepare_views(
        db: Database, photo: Row, data: JsonDict, directory: str,
    ) -> tuple[list[View], ResponseReturnValue | None]:
        """Validate all attachments and their order before any remote write."""
        extra = data.get("additional_photo_ids", [])
        if (not isinstance(extra, list) or len(extra) > 19
                or any(type(pid) is not int or not 0 < pid < 2**63 for pid in extra)
                or len(set(extra)) != len(extra) or photo["id"] in extra):
            return [], json_error("Select up to 20 distinct photos for one observation.")
        selected = [photo["id"], *extra]
        order = data.get("view_order", selected)
        tokens = data.get("view_tokens", {})
        if (not isinstance(order, list) or any(type(pid) is not int for pid in order)
                or sorted(order) != sorted(selected) or not isinstance(tokens, dict)
                or not set(tokens) <= {str(pid) for pid in extra}):
            return [], json_error("Refresh the observation and check the selected views.")
        rows = {photo["id"]: photo}
        for pid in extra:
            other = db.photos.get_with_folder_path(pid)
            if not other or not db.workspace_folders.photo_in_workspace(pid, db.catalog_key):
                return [], json_error("Additional photo unavailable in this library", 404)
            rows[pid] = other
        from publication import resolve_preview

        media = media_root(config["THUMB_CACHE_DIR"])
        private = any(k in data for k in ("view_order", "view_tokens", "copy_destination", "copy_preset"))
        uploads = []
        for pid in order:
            view = rows[pid]
            token = data.get("publication_token") if pid == photo["id"] else tokens.get(str(pid))
            source = os.path.join(view["folder_path"], view["filename"])
            if not os.path.isfile(source) and not _offline_original_has_render_source(db, view):
                return [], json_error("Photo file not found on disk", 404)
            try:
                override = resolve_preview(db, pid, token, media)
                if os.path.isfile(source) and (private or token is not None):
                    uploads.append(render_view(db, media, view, override, directory))
                else:
                    # Offline RAW frames may have only a smaller working copy.
                    # The full-size folder renderer deliberately rejects those.
                    path, error = _inat_upload_photo_path(db, view, source, directory, override)
                    if path is None:
                        return [], json_error(error or "Photo could not be prepared", 500)
                    if (private or token is not None) and os.path.dirname(path) != directory:
                        import shutil
                        path = shutil.copyfile(path, os.path.join(directory, f"offline-{pid}.jpg"))
                    recipe = override or db.get_photo_edit_recipe(pid)
                    quality = 95 if upload_recipe(db, view) is None else config_value(db.effective_config(), "working_copy_quality")
                    uploads.append(View(view, path, recipe, quality, bool(override)))
            except ValueError as exc:
                return [], json_error(str(exc), 409)
            except OSError as exc:
                return [], json_error(str(exc), 500)
        return uploads, None

    def upload_token(user_cfg: JsonDict, submissions: list[JsonDict]) -> str:
        import inat

        account = oauth.account()
        if any(sub.get("oauth_login", account.login) != account.login for sub in submissions):
            raise OAuthError("The iNaturalist account changed. Review the photo again.", 409)
        if any(sub.get("expected_login") is not None and not isinstance(sub["expected_login"], str)
               for sub in submissions):
            raise OAuthError("Invalid iNaturalist account.")
        expected = {sub["expected_login"] for sub in submissions if sub.get("expected_login")}
        if account.login:
            if expected and expected != {account.login}:
                raise OAuthError("Connect the selected iNaturalist account in Settings → Integrations.", 403)
            return oauth.token(account)
        token = user_cfg.get("inat_token")
        wanted = f" for {next(iter(expected))}" if len(expected) == 1 else ""
        if not token:
            raise OAuthError(
                f"Add an iNaturalist token{wanted} to send this observation.", code=TOKEN_NEEDED,
            )
        if expected:
            try:
                user = inat.validate_token(token)
            except inat.InatApiError as exc:
                raise OAuthError(str(exc), 502) from exc
            if not user:
                raise OAuthError(
                    f"The saved iNaturalist token has expired. Paste a new token{wanted}.",
                    401, code=TOKEN_NEEDED,
                )
            if expected != {user.get("login")}:
                raise OAuthError(
                    f"The saved iNaturalist token belongs to {user.get('login') or 'another account'}. "
                    f"Paste a token{wanted}.",
                    403, code=TOKEN_NEEDED,
                )
        return token

    @blueprint.route("/api/inat/review", methods=["POST"])
    @guarded_reader("inat-uploads")
    def api_inat_review() -> ResponseReturnValue:
        """Stage one photo. Only the user can save the observation on iNaturalist."""
        import shutil

        import config as cfg
        import inat
        from inat_export import InatExportError, write_inat_metadata

        data = request.json or {}
        if not isinstance(data, dict) or type(data.get("photo_id")) is not int:
            return json_error("An integer photo_id is required.")
        if data.get("additional_photo_ids"):
            return json_error("Review on iNaturalist supports one photo at a time.")
        # Never infer coordinates from the catalog or put protected GPS into
        # a URL. The form cannot inherit an obscured or private setting.
        if invalid := _observation_accuracy_error(data):
            return json_error(invalid, 400)
        lat, lng = data.get("latitude"), data.get("longitude")
        if lat is not None or lng is not None:
            if data.get("geoprivacy") != "open":
                return json_error("Omit coordinates before reviewing a protected location on iNaturalist.")
            if not _valid_observation_point(lat, lng):
                return json_error("Enter a valid latitude and longitude or clear both.")

        token = upload_token(cfg.load(), [data])
        db = get_db()
        pid = data["photo_id"]
        photo = db.photos.get_with_folder_path(pid)
        if not photo or not db.workspace_folders.photo_in_workspace(pid, db.catalog_key):
            return json_error("Photo not found in the library.", 404)
        with contextlib.ExitStack() as files:
            directory = files.enter_context(tempfile.TemporaryDirectory(prefix="vireo-inat-"))
            uploads, error = prepare_views(db, photo, data, directory)
            if error:
                return error
            # Notes travel via XMP. Never rewrite an edited render in the shared cache.
            path = os.path.join(directory, "review.jpg")
            delivery = Delivery(db, uploads)
            try:
                shutil.copyfile(uploads[0].path, path)
                uploads[0].path = path
                write_inat_metadata(path, {"description": data.get("description")}, for_review=True)
                delivery.prepare(data, media_root(config["THUMB_CACHE_DIR"]), review=True)
            except (OSError, InatExportError, ValueError, sqlite3.Error) as exc:
                return jsonify(error=f"Nothing uploaded. {exc}", before_upload=True, **delivery.result()), 400
            try:
                url = inat.upload_for_review(
                    token, path, taxon_id=data.get("taxon_id"), taxon_name=data.get("taxon_name"),
                    observed_on=data.get("observed_on"), latitude=lat, longitude=lng,
                    positional_accuracy=data.get("positional_accuracy"),
                )
            except inat.InatAuthError as exc:
                return rejected_token(delivery, token, str(exc))
            except (inat.InatApiError, OSError, ValueError) as exc:
                return jsonify(error=str(exc), **delivery.result()), 502
            delivery.mark(uploads[0], "review")
        return jsonify({"review_url": url, **delivery.result()})

    @blueprint.route("/api/inat/submit", methods=["POST"])
    @guarded_reader("inat-uploads")
    def api_inat_submit() -> ResponseReturnValue:
        """Submit a single observation to iNaturalist."""
        with contextlib.ExitStack() as files:
            return submit_one(files, get_db(), request.json or {})

    @blueprint.post("/api/jobs/inat-submit")
    @operation_job
    def submit_observations(ctx: JobLaunch) -> ResponseReturnValue:
        submissions = (request.get_json(silent=True) or {}).get("submissions")
        if not isinstance(submissions, list) or not submissions or not all(isinstance(s, dict) for s in submissions):
            return json_error("Choose observations to submit.")

        def work(op: Operation) -> JsonDict:
            results = []
            errors = []
            total = len(submissions)
            submitted = []
            summary = f"0 of {total} observations submitted"
            for index, item in enumerate(submissions):
                if op.runner.is_cancelled(op.id):
                    break
                op.progress("Submitting to iNaturalist", index, total, unit="observations")
                try:
                    with reader_guard("inat-uploads"), contextlib.ExitStack() as files:
                        reply = current_app.make_response(submit_one(files, op.db, item))
                    result = reply.get_json()
                except OAuthError as exc:
                    result = {"error": str(exc), "code": exc.code}
                result["photo_id"] = item.get("photo_id")
                results.append(result)
                if result.get("error"):
                    errors.append(f"Observation {index + 1} — {result['error']}")
                if result.get("observation_id"):
                    submitted.append(dict(photo_id=result["photo_id"], observation_id=result["observation_id"],
                                          partial=bool(result.get("partial"))))
                summary = (f"{len(results) - len(errors)} of {total} observations submitted · "
                           f"{len(errors)} errors · {total - len(results)} unattempted")
                op.checkpoint_result(summary=summary, errors=list(errors), submitted=list(submitted))
                op.progress("Submitting to iNaturalist", len(results), total, unit="observations")
                if result.get("code") == TOKEN_NEEDED:
                    break
            saved = op.response(jsonify(results=results), summary)
            saved.update(ok=not errors, errors=errors, submitted=submitted)
            return saved

        return start_operation(ctx, "inat-submit", submissions, work, exclusive=True, config={"total": len(submissions)})

    def submit_one(
        files: contextlib.ExitStack, db: Database, data: JsonDict, token: str | None = None,
    ) -> ResponseReturnValue:
        import config as cfg
        import inat

        user_cfg = cfg.load()
        if error := _tag_error(data) or _observation_accuracy_error(data):
            return json_error(error)
        token = token or upload_token(user_cfg, [data])
        photo_id = data.get("photo_id")
        if not photo_id:
            return json_error("photo_id is required")

        photo = db.photos.get_with_folder_path(photo_id)
        if not photo:
            return json_error("Photo not found", 404)
        if not db.workspace_folders.photo_in_workspace(photo_id, db.catalog_key):
            return json_error(
                f"Photo {photo_id} does not belong to the library", 403,
            )

        directory = files.enter_context(tempfile.TemporaryDirectory(prefix="vireo-inat-"))
        uploads, error = prepare_views(db, photo, data, directory)
        if error:
            return error

        # Only send the observation fields reviewed for the original selection.
        min_conf = config_value(db.get_effective_config(user_cfg), "detector_confidence")
        pred = db.predictions.get_top_for_photo(
            photo_id, min_detector_confidence=min_conf, location_pick=False,
        )

        taxon, observed_on, photo_lat, photo_lng, radius = _observation_defaults(
            db, photo, photo_id, data, pred,
        )
        has_latitude = "latitude" in data
        has_longitude = "longitude" in data
        if has_latitude != has_longitude:
            return json_error(
                "latitude and longitude must be provided together", 400,
            )
        if has_latitude:
            lat = data["latitude"]
            lng = data["longitude"]
        else:
            lat = photo_lat
            lng = photo_lng

        from inat_export import InatExportError
        delivery = Delivery(db, uploads)
        try:
            delivery.prepare(data, media_root(config["THUMB_CACHE_DIR"]))
        except (ValueError, OSError, InatExportError, sqlite3.Error) as exc:
            return jsonify(error=f"Nothing uploaded. {exc}", before_upload=True, **delivery.result()), 400

        try:
            obs_id, obs_url = inat.submit_observation(
                token=token,
                taxon_id=data.get("taxon_id"),
                photo_path=uploads[0].path,
                taxon_name=taxon,
                observed_on=observed_on,
                latitude=lat,
                longitude=lng,
                positional_accuracy=radius,
                description=data.get("description"),
                tags=data.get("tags"),
                geoprivacy=data.get("geoprivacy", "open"),
            )
        except inat.InatAuthError as e:
            return rejected_token(delivery, token, str(e))
        except inat.InatPartialUploadError as e:
            delivery.mark(uploads[0], "unconfirmed", e.observation_id)
            if isinstance(e.__cause__, inat.InatAuthError):
                oauth.invalidate(token)
            return jsonify({
                "error": str(e),
                "partial": True, **delivery.result(),
                "observation_id": e.observation_id,
                "observation_url": e.observation_url,
            }), 502
        except inat.InatApiError as e:
            return jsonify(error=str(e), **delivery.result()), 502
        except (OSError, ValueError, KeyError, IndexError, TypeError):
            return jsonify(error="Upload unconfirmed. Check iNaturalist before trying again.",
                           unconfirmed=True, **delivery.result()), 502

        delivery.mark(uploads[0], "attached", obs_id, obs_url)
        return attach_extra_views(delivery, inat, token, obs_id, obs_url)

    def rejected_token(delivery: Delivery, token: str, message: str) -> ResponseReturnValue:
        delivery.mark(delivery.views[0], "unsent")
        oauth.invalidate(token)
        if oauth.account().login:
            return jsonify(error=message, code="unauthorized", **delivery.result()), 401
        return jsonify(error="The saved iNaturalist token has expired. Paste a new token.",
                       code=TOKEN_NEEDED, **delivery.result()), 401

    def attach_extra_views(
        delivery: Delivery, inat: ModuleType, token: str, obs_id: Any, obs_url: Any,
    ) -> ResponseReturnValue:
        """Preserve the created observation even if a later attachment fails."""
        from requests import RequestException

        for view in delivery.views[1:]:
            delivery.mark(view, "unconfirmed", obs_id)
            try:
                inat.upload_photo(token, obs_id, view.path)
            except (inat.InatApiError, inat.InatAuthError, OSError, ValueError, RequestException) as exc:
                if isinstance(exc, inat.InatAuthError):
                    oauth.invalidate(token)
                return jsonify({"error": f"Observation created. Check attachment {view.photo['filename']}: {exc}",
                                "partial": True, "observation_id": obs_id, "observation_url": obs_url,
                                **delivery.result()}), 502
            delivery.mark(view, "attached", obs_id, obs_url)
        return jsonify({"observation_id": obs_id, "observation_url": obs_url, **delivery.result()})

    @blueprint.route("/api/inat/submit-batch", methods=["POST"])
    @guarded_reader("inat-uploads")
    def api_inat_submit_batch() -> ResponseReturnValue:
        """Submit multiple observations to iNaturalist."""
        import config as cfg

        user_cfg = cfg.load()
        submissions = (request.json or {}).get("submissions", [])
        if not isinstance(submissions, list) or not submissions or not all(isinstance(s, dict) for s in submissions):
            return json_error("submissions array is required")
        token = upload_token(user_cfg, submissions)

        db = get_db()
        results = []
        for sub in submissions:
            with contextlib.ExitStack() as files:
                response = current_app.make_response(submit_one(files, db, sub, token))
                result = response.get_json()
                result.pop("request_id", None)
                result.pop("code", None)
                results.append({"photo_id": sub.get("photo_id"), **result})

        return jsonify({"results": results})

    @blueprint.route("/api/inat/submissions")
    def api_inat_submissions() -> ResponseReturnValue:
        """Return submission records for a set of photo IDs."""
        raw = request.args.get("photo_ids", "")
        if not raw:
            return json_error("photo_ids parameter is required")
        try:
            photo_ids = [int(x.strip()) for x in raw.split(",") if x.strip()]
        except ValueError:
            return json_error("photo_ids must be comma-separated integers")

        db = get_db()
        subs = db.inat.get_submissions(photo_ids)
        # Convert keys to strings for JSON
        return jsonify({str(k): v for k, v in subs.items()})

    return blueprint
