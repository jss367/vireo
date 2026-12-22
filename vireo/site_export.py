"""Portable, complete workspace exports with shared photos and album manifests."""

from __future__ import annotations

import copy
import json
import logging
import shutil
from datetime import UTC, datetime
from pathlib import Path
from tempfile import TemporaryFile, mkdtemp

from config import config_value
from export import _DevelopedDirIndex, _get_photo_exif_data, load_export_image
from site_publish import _write_json, slugify

log = logging.getLogger(__name__)

README = """# Photo site export

This folder contains a snapshot of the active Vireo workspace. All catalogued
photos are included, regardless of publication, classification, flags, or album
membership. Unavailable photos remain in the metadata with an error and no image.
See site.json for completion status and errors. A run with errors is incomplete.

- photos/: full-resolution JPEG renders including saved edits, quality 95.
  These are rendered copies, not original RAW files or an editable catalog backup.
- photos.json: every photo's ID, original filename, capture date, rating, flag,
  species, keywords, album IDs, saved edits, and available title/caption/notes metadata.
  Location keywords and coordinates are included only when requested.
- albums/<collection ID>-<name>/album.json: each saved collection as an album,
  including its membership at export time. Collection definitions (filter rules
  and visual-search prompts) are included only when location export is enabled,
  because they can contain coordinates or location keywords. Photos in multiple
  albums are stored once; each album references the shared photo ID and image.
  Empty albums are preserved. Unresolvable collections have status "error" and
  unknown membership (null), never a silently broadened or empty result.
- life-list.json: the complete life list in canonical JSON, with no per-species
  photo limit. It follows the Life List page's species inclusion rules.
- site.json: format version, counts, album index, export options, and errors.

All image and manifest paths are relative to this export's root directory.
Photo and collection IDs disambiguate duplicate names. An image value of null
means the image could not be exported; its error explains why. Life-list photos
outside the export snapshot also have a null image.

Each export creates a new folder and leaves existing exports untouched.
Cancellation or a fatal failure removes the new, incomplete folder.
"""


VIEW_README = """# Photo view export

This folder contains the selected Vireo view. Each available photo appears once
as a full-resolution JPEG with saved edits. The photos.json file lists metadata,
relative image paths and errors. The life-list.json file covers species in this
view. The site.json file records counts and completion status. This export
excludes album definitions, original files and catalog history.
"""


def _caption_fields(exif_data):
    try:
        data = json.loads(exif_data) if isinstance(exif_data, str) else exif_data
    except (ValueError, TypeError):
        data = {}
    data = data if isinstance(data, dict) else {}
    # Scanner metadata is grouped by ExifTool namespace; older imports may
    # contain flat tags. Prefer XMP text, then IPTC and EXIF fallbacks.
    candidates = [data.get(group, {}) for group in ("XMP", "IPTC", "EXIF")] + [data]
    fields = {}
    for name, keys in {
        "title": ("XMP:Title", "Title", "ObjectName"),
        "caption": ("XMP:Description", "Description", "ImageDescription", "Caption-Abstract"),
        "notes": ("UserComment", "Comment"),
    }.items():
        fields[name] = next((
            tags[k] for tags in candidates if isinstance(tags, dict)
            for k in keys if isinstance(tags.get(k), str)
        ), None)
    return fields


def preview_workspace_export(db, *, scoped=False):
    """Estimate JPEG space from catalog dimensions without opening originals."""
    photo_ids = sorted(db.collections.query_photo_ids([], include_offline_folders=True))
    gps_count = estimated_bytes = unknown_dimensions = 0
    for offset in range(0, len(photo_ids), 500):
        batch = photo_ids[offset:offset + 500]
        gps_count += len(db.locations.get_effective(batch, verify_workspace=False))
        for photo in db.photos.get_by_ids(batch).values():
            # Quality 95 JPEG size depends on detail and cropping. Budget
            # half a byte per pixel, assuming 24 MP for missing dimensions.
            pixels = (photo["width"] or 0) * (photo["height"] or 0)
            if pixels <= 0:
                unknown_dimensions += 1
                pixels = 24_000_000
            estimated_bytes += pixels // 2
    return {
        "photo_count": len(photo_ids),
        "album_count": 0 if scoped else len(db.collections.list_all()),
        "gps_count": gps_count,
        "estimated_jpeg_bytes": estimated_bytes,
        "unknown_dimensions": unknown_dimensions,
    }


def _capture_metadata(db, build_life_list, resolve_visual, include_locations,
                      snapshot, progress, *, scoped=False):
    """Materialize all database reads while the caller holds one read snapshot."""
    photo_ids = sorted(db.collections.query_photo_ids([], include_offline_folders=True))
    eligible = set(photo_ids)
    total = len(photo_ids)
    albums = []
    memberships = {}
    errors = []
    for row in ([] if scoped else db.collections.list_all()):
        progress(0, total, row["name"], "Reading albums")
        album = {"id": row["id"], "name": row["name"], "status": "complete"}
        album["manifest"] = f"albums/{row['id']}-{slugify(row['name'])[:80]}/album.json"
        try:
            rules = json.loads(row["rules"])
            visual = json.loads(row["visual_json"]) if row["visual_json"] else None
            if include_locations:
                album.update(rules=rules, visual=visual)
            if visual is not None:
                info, ids, _ = resolve_visual(
                    db, rules, visual, include_offline_folders=True,
                )
                if ids is None:
                    raise ValueError(f"Visual search unavailable: {info['status']}")
            else:
                ids = db.collections.query_photo_ids(rules, include_offline_folders=True)
            album["photo_ids"] = sorted(eligible.intersection(ids))
            for pid in album["photo_ids"]:
                memberships.setdefault(pid, []).append(row["id"])
        except (ValueError, TypeError, KeyError) as exc:
            album.update(status="error", photo_ids=None, error=str(exc))
            errors.append(f"Album {row['name']}: {exc}")
        albums.append(album)

    progress(0, total, "", "Reading life list")
    life_list = copy.deepcopy(build_life_list(db, photos_per_species=None))
    # The Browse tree omits offline folders. Keep their real paths here so
    # missing sources are reported (or a developed/working copy can be used).
    folders = db.workspace_folders.visible_folder_paths(db.require_workspace_id())
    for offset in range(0, total, 200):
        progress(offset, total, "", "Reading photo metadata")
        batch = photo_ids[offset:offset + 200]
        photos = db.photos.get_by_ids(batch)
        recipes = db.edits.get_photo_recipes(batch)
        exif = _get_photo_exif_data(db, batch)
        keywords = db.photo_keywords.get_for_photos(batch)
        species = db.photo_species.get_species_for_photos(batch, include_identities=True)
        locations = db.locations.get_effective(
            batch, verify_workspace=False,
        ) if include_locations else {}
        for pid in batch:
            photo = dict(photos[pid])
            record = {key: photo.get(key) for key in (
                "id", "filename", "timestamp", "rating", "flag",
            )}
            record.update(_caption_fields(exif.get(pid)))
            record.update(
                album_ids=memberships.get(pid, []),
                species=species.get(pid, []),
                keywords=[k for k in keywords.get(pid, [])
                          if include_locations or k.get("type") != "location"],
                edits=recipes.get(pid), image=None,
            )
            if include_locations:
                location = locations.get(pid) or {}
                record.update(latitude=location.get("latitude"), longitude=location.get("longitude"))
            json.dump({"photo": photo, "record": record, "exif": exif.get(pid)}, snapshot)
            snapshot.write('\n')
    snapshot.seek(0)
    return total, albums, errors, life_list, folders


def export_site(db, vireo_dir, destination, *, build_life_list, resolve_visual,
                options=None, progress_cb=None, checkpoint=None, begin_commit=None,
                cancel_check=None, reserve_output=None):
    """Export one metadata snapshot, releasing its transaction before rendering.

    Photo metadata is staged in a temporary file in bounded batches. The
    source database is never read during rendering. A failed photo or album
    produces an explicitly incomplete export; cancellation and fatal errors
    remove only this run's new folder.
    """
    options = options or {}
    include_locations = options.get("include_locations", False)

    def progress(current, total, name, phase, *, reading_snapshot=False):
        if reading_snapshot:
            # Never wait through a pause with the catalog transaction open.
            if cancel_check and cancel_check():
                from job_runner.work_control import JobCancelled
                raise JobCancelled("Site export cancelled")
        elif checkpoint:
            checkpoint()
        if progress_cb:
            progress_cb(current, total, name, phase)

    progress(0, 0, "", "Preparing site export")
    workspace_id = db.require_workspace_id()
    with TemporaryFile(mode="w+t", encoding="utf-8") as snapshot:
        db.begin()
        try:
            captured = _capture_metadata(
                db, build_life_list, resolve_visual, include_locations, snapshot,
                lambda *args: progress(*args, reading_snapshot=True), scoped=options.get("scoped", False),
            )
        finally:
            db.rollback()
        return _render_snapshot(
            snapshot, captured, workspace_id, vireo_dir, destination, options,
            progress, begin_commit, reserve_output,
        )


def _render_snapshot(snapshot, captured, workspace_id, vireo_dir, destination,
                     options, progress, begin_commit, reserve_output):
    total, albums, errors, life_list, folders = captured
    include_locations = options.get("include_locations", False)
    progress(0, total, "", "Preparing exported photos")
    index = _DevelopedDirIndex()
    parent = Path(destination)
    parent.mkdir(parents=True, exist_ok=True)
    stamp = datetime.now(UTC).strftime("%Y%m%d-%H%M%S")
    output = Path(mkdtemp(prefix=f"site-export-{stamp}-", dir=parent))
    images = {}
    exported = 0
    try:
        if reserve_output:
            reserve_output(str(output))
        (output / "photos").mkdir()
        with (output / "photos.json").open("w", encoding="utf-8") as stream:
            stream.write('[\n')
            for current, line in enumerate(snapshot):
                entry = json.loads(line)
                photo, record = entry["photo"], entry["record"]
                pid = photo["id"]
                filename = photo.get("filename") or f"photo-{pid}"
                progress(current, total, filename, "Exporting photos")
                path = f"photos/{pid}-{slugify(Path(filename).stem)[:80]}.jpg"
                try:
                    img = load_export_image(
                        photo, vireo_dir, folders, recipe=record["edits"],
                        exif_data=entry["exif"], max_size=None,
                        wc_max=config_value(options, "working_copy_max_size"),
                        developed_dir=options.get("developed_dir", ""),
                        developed_index=index,
                    )
                    try:
                        save_img = img if img.mode in ("RGB", "L") else img.convert("RGB")
                        try:
                            save_img.save(output / path, "JPEG", quality=95)
                        finally:
                            if save_img is not img:
                                save_img.close()
                    finally:
                        img.close()
                    record["image"] = path
                    images[pid] = path
                    exported += 1
                except Exception as exc:  # broad: per-photo boundary; the failure is listed in the export's errors
                    log.warning("Site export failed for photo %s", pid, exc_info=True)
                    (output / path).unlink(missing_ok=True)
                    record["error"] = str(exc)
                    errors.append(f"Photo {pid} ({filename}): {exc}")
                if current:
                    stream.write(',\n')
                json.dump(record, stream, ensure_ascii=False)
                progress(current + 1, total, filename, "Exporting photos")
            stream.write('\n]\n')

        progress(total, total, "", "Writing export manifests")
        for album in albums:
            album["photos"] = (
                [{"id": pid, "image": images.get(pid)} for pid in album["photo_ids"]]
                if album["photo_ids"] is not None else None
            )
            _write_json(output / album["manifest"], album)
        for entry in life_list.get("species", []):
            if not include_locations:
                entry["locations"] = []
            for photo in [entry.get("best"), *entry.get("photos", [])]:
                if photo:
                    photo["image"] = images.get(photo["id"])
        _write_json(output / "life-list.json", life_list)
        _write_json(output / "site.json", {
            "schema_version": 1,
            "generated_at": datetime.now(UTC).isoformat(),
            **({"scope": "view"} if options.get("scoped") else {"workspace_id": workspace_id}),
            "status": "incomplete" if errors else "complete",
            "include_locations": include_locations,
            "photo_count": total,
            "exported_images": exported,
            "photos": "photos.json", "life_list": "life-list.json",
            "albums": [{k: a[k] for k in ("id", "name", "manifest", "status")} for a in albums],
            "errors": errors,
        })
        (output / "README.md").write_text(VIEW_README if options.get("scoped") else README, encoding="utf-8")
        progress(total, total, "", "Finishing site export")
        if begin_commit and not begin_commit():
            from job_runner.work_control import JobCancelled
            raise JobCancelled("Site export cancelled")
        return {
            "ok": not errors,
            "destination": str(output), "exported_images": exported,
            "photo_count": total, "album_count": len(albums), "errors": errors,
        }
    except BaseException:
        shutil.rmtree(output)
        raise
