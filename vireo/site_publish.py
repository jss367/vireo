"""Export Vireo workspace data as static-site-ready JSON and images."""

from __future__ import annotations

import contextlib
import copy
import errno
import json
import logging
import os
import re
import shutil
import sqlite3
import threading
import uuid
from datetime import UTC, datetime
from io import BytesIO
from pathlib import Path
from tempfile import TemporaryFile, mkdtemp
from weakref import WeakValueDictionary

from config import config_value
from export import (
    _get_photo_exif_data,
    camera_jpeg_report,
    load_export_image,
    save_publication_jpeg,
    used_camera_jpeg,
)
from site_render import GUIDE_PATHS, FamilyGuide, build_pages, foreign_files, plan_page_paths
from website_renders import WebsiteRender, WebsiteRenders

log = logging.getLogger(__name__)

# Pages a publish writes only when asked, removed from the site otherwise.
_OPTIONAL_PAGES = ("map.html", "highlights.html", "families.html", *GUIDE_PATHS)
_SLUG_RE = re.compile(r"[^a-z0-9]+")
# Local filesystem details: a published site must never reveal where the
# originals live on the user's disk.
_PRIVATE_PHOTO_FIELDS = {"mask_path", "folder_path", "folder_name"}
# Galleries and cards load these instead of the full image, so a Life List of
# a few hundred species stays quick to open.
THUMB_LONG_EDGE = 640
THUMB_QUALITY = 82
_RESOURCE_ERRORS = {
    errno.ENOSPC, getattr(errno, "EDQUOT", errno.ENOSPC), errno.EROFS,
    errno.ENOMEM, errno.EMFILE, errno.ENFILE,
}
_PUBLISH_LOCKS = WeakValueDictionary()
_PUBLISH_LOCKS_GUARD = threading.Lock()


class PublishRecoveryError(RuntimeError):
    """A failed publish whose backup files must be retained for recovery."""


def slugify(value, fallback="item"):
    """Return a lowercase URL/file safe slug."""
    slug = _SLUG_RE.sub("-", str(value or "").lower()).strip("-")
    return slug or fallback


def _photo_refs(life_list, highlights):
    refs = {}

    def add(photo, context):
        if not photo or not photo.get("id"):
            return
        refs.setdefault(photo["id"], []).append((photo, context))

    for species in life_list.get("species", []):
        context = species.get("species") or "life-list"
        add(species.get("best"), context)
        for photo in species.get("photos") or []:
            add(photo, context)

    for bucket in highlights.get("buckets", []):
        context = bucket.get("species") or "highlights"
        for photo in bucket.get("photos") or []:
            add(photo, context)

    unidentified = highlights.get("unidentified") or {}
    for photo in unidentified.get("photos") or []:
        add(photo, "unidentified")

    return refs


def cover_choices(life_list, highlights):
    """Offer only the distinct photos selected for this publication."""
    return [
        {"id": pid, "species": refs[0][1], "filename": refs[0][0].get("filename", "")}
        for pid, refs in _photo_refs(life_list, highlights).items()
    ]


def map_points(db, photo_ids):
    """Round before rendering. Never put raw coordinates into the manifests."""
    points = {}
    for pid, location in db.locations.get_effective(photo_ids).items():
        lat, lon = location["latitude"], location["longitude"]
        if -90 <= lat <= 90 and -180 <= lon <= 180:
            points[pid] = (round(lat, 1), round(lon, 1))
    return points


def _rel_image_path(photo, context):
    stem = os.path.splitext(photo.get("filename") or "")[0]
    name = slugify(stem, fallback=f"photo-{photo['id']}")
    prefix = slugify(context, fallback="photo")
    return f"images/photos/{prefix}-{photo['id']}-{name}.jpg"


def _rel_thumb_path(rel_image_path):
    return "images/thumbs/" + rel_image_path.rsplit("/", 1)[-1]


def _render_image(vireo_dir, photo, options, folders, recipe, exif_data):
    """Render and encode one photo; ``(render, used the camera's JPEG)``."""
    max_size, quality, wc_max = _output_settings(options)
    try:
        img = load_export_image(
            photo, vireo_dir, folders, recipe=recipe, exif_data=exif_data,
            max_size=max_size, wc_max=wc_max,
        )
        # Encode both JPEGs before touching staging. A codec can raise OSError
        # for one bad image. A write error affects the whole destination.
        with contextlib.closing(img):
            camera_jpeg = used_camera_jpeg(img)
            image = BytesIO()
            save_publication_jpeg(img, image, quality)
            image_size = img.size
            img.thumbnail((THUMB_LONG_EDGE, THUMB_LONG_EDGE))
            thumb = BytesIO()
            save_publication_jpeg(img, thumb, THUMB_QUALITY)
            return WebsiteRender(image.getvalue(), image_size, thumb.getvalue(), img.size), camera_jpeg
    except MemoryError as exc:
        raise MemoryError("Not enough memory to publish. Try a smaller image size.") from exc


def _output_settings(options):
    """``(max_size, quality, wc_max)`` as the renderer takes them."""
    max_size = options.get("max_size")
    return (None if max_size is None else int(max_size), int(options.get("quality", 88)),
            int(config_value(options, "working_copy_max_size")))


def _finished_render(vireo_dir, photo, options, folders, recipe, exif_data, renders):
    """The photo's kept render, or a new one, which is kept for the next publish."""
    def key():
        return renders.key(photo, folders.get(photo["folder_id"], ""), recipe, exif_data,
                           (*_output_settings(options), THUMB_LONG_EDGE, THUMB_QUALITY))

    before = key()
    if before and (kept := renders.load(photo["id"], before)):
        return kept, False
    render, camera_jpeg = _render_image(vireo_dir, photo, options, folders, recipe, exif_data)
    # A later version can decode a RAW this one could not, so that render is
    # not kept. Neither is one whose original changed while it was read.
    if before and not camera_jpeg and key() == before:
        renders.save(photo["id"], before, render)
    return render, camera_jpeg


def _export_image(vireo_dir, photo, rel_path, destination, options, folders,
                  recipe, exif_data, camera_jpegs, renders):
    """Write the photo and its thumbnail; ``(fields, None)`` or ``(None, error)``.

    ``fields`` are the published image paths and pixel sizes, which the site's
    pages read so a gallery can lay out before its images load. A photo whose
    edit was applied to the camera's JPEG joins ``camera_jpegs``, which stays
    out of the published data.
    """
    try:
        render, camera_jpeg = _finished_render(vireo_dir, photo, options, folders, recipe, exif_data, renders)
    except MemoryError:
        raise
    except Exception as exc:  # broad: image libraries raise varied exceptions for individual photos
        if isinstance(exc, OSError) and exc.errno in _RESOURCE_ERRORS:
            raise
        log.warning("Could not publish photo %s", photo.get("id"), exc_info=True)
        reason = str(exc) or type(exc).__name__
        return None, f"{photo.get('filename') or photo.get('id')}: {reason}"

    thumb_rel = _rel_thumb_path(rel_path)
    for relative, jpeg in ((rel_path, render.image), (thumb_rel, render.thumb)):
        out_path = Path(destination) / relative
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_bytes(jpeg)
    if camera_jpeg:
        camera_jpegs.append(photo["filename"])
    return {
        "image": rel_path, "image_width": render.image_size[0], "image_height": render.image_size[1],
        "thumb": thumb_rel, "thumb_width": render.thumb_size[0], "thumb_height": render.thumb_size[1],
    }, None


def _write_json(path, payload):
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as f:
        json.dump(payload, f, indent=2, ensure_ascii=False)
        f.write("\n")


def _highlight_photos(highlights):
    for bucket in highlights.get("buckets", []):
        yield from bucket.get("photos") or []
    unidentified = highlights.get("unidentified") or {}
    yield from unidentified.get("photos") or []


def _strip_private_photo_fields(db, highlights, include_locations):
    highlights.pop("folders", None)

    photos = list(_highlight_photos(highlights))
    for photo in photos:
        for field in _PRIVATE_PHOTO_FIELDS:
            photo.pop(field, None)

    if include_locations:
        return
    # ``keyword_names`` is a comma-joined list of every keyword on the photo,
    # location keywords included. Rebuild it from the typed rows rather than
    # splitting the string, since keyword names can themselves contain commas.
    ids = [p["id"] for p in photos if p.get("id") and "keyword_names" in p]
    keywords = db.photo_keywords.get_for_photos(ids) if ids else {}
    for photo in photos:
        if "keyword_names" not in photo:
            continue
        photo["keyword_names"] = ",".join(
            k["name"] for k in keywords.get(photo.get("id"), [])
            if k.get("type") != "location"
        )


def publish_site(db, vireo_dir, destination, life_list, highlights=None, options=None,
                 progress_cb=None, cancel_check=None, begin_commit=None):
    """Write a static website: its pages, JSON manifests and optimized photos.

    Args:
        db: Database for this catalog.
        vireo_dir: Vireo data directory, for resolving working copies.
        destination: absolute output directory.
        life_list: payload matching ``/api/life-list``.
        highlights: payload matching ``/api/highlights``.
        options: max_size, quality, working_copy_max_size,
            include_locations, include_map, cover_id, family_home, front_page (a
            ``site_render.FrontPage``), include_pages (default true: write the HTML
            pages, scripts and stylesheet as well as the data) and site_title.
        progress_cb: optional callback(current, total, current_file).
        cancel_check: optional callable; stop before the next photo when true.
        begin_commit: optional callable that honors a pending pause, rejects
            cancellation, and prevents later pause/cancellation through job
            completion; false aborts before replacing any published files.
    """
    Path(destination).mkdir(parents=True, exist_ok=True)
    staging = mkdtemp(prefix=".vireo-publish-", dir=destination)
    retain_backup = False
    try:
        return _publish_site(
            db, vireo_dir, destination, staging, life_list, highlights, options,
            progress_cb, cancel_check, begin_commit,
        )
    except PublishRecoveryError:
        retain_backup = True
        raise
    finally:
        if not retain_backup:
            shutil.rmtree(staging, ignore_errors=True)


def _write_site_data(data_dir, published_life_list, published_highlights,
                     exported, generated_at, site_title, page_paths):
    """Write the site manifest and section JSON; the files' site paths."""
    site_manifest = {
        "schema_version": 1,
        "generated_at": generated_at,
        "title": site_title,
        "sections": {
            "life_list": "data/life-list.json",
            "highlights": "data/highlights.json",
        },
        "pages": page_paths,
        "counts": {
            "life_list_species": published_life_list.get("meta", {}).get("species_count", 0),
            "life_list_photos": published_life_list.get("meta", {}).get("photo_count", 0),
            "highlight_buckets": len(published_highlights.get("buckets", [])),
            "exported_images": exported,
        },
    }
    published_life_list.setdefault("meta", {})["generated_at"] = generated_at
    published_highlights.setdefault("meta", {})["generated_at"] = generated_at

    _write_json(data_dir / "site.json", site_manifest)
    _write_json(data_dir / "life-list.json", published_life_list)
    _write_json(data_dir / "highlights.json", published_highlights)

    data_files = ["data/site.json", "data/life-list.json", "data/highlights.json"]
    return data_files


def _foreign_pages_error(destination, paths):
    """The refusal for pages Vireo would overwrite but did not write, or None."""
    foreign = foreign_files(destination, paths)
    if not foreign:
        return None
    shown = ", ".join(foreign[:3]) + (f" and {len(foreign) - 3} more" if len(foreign) > 3 else "")
    return (
        f"{shown} in {destination} {'was' if len(foreign) == 1 else 'were'} not made by "
        "Vireo, so publishing stopped instead of replacing "
        f"{'it' if len(foreign) == 1 else 'them'}. Choose an empty folder, or turn off "
        "\"Build website pages\" to publish only the data and photos."
    )


def _export_photos(db, vireo_dir, staging, refs, options, progress_cb, cancel_check, renders):
    """Export every referenced photo into staging; ``(image_paths, exported, errors,
    published, camera_jpegs)``.

    Each published reference gains the exported ``image`` and ``thumb`` paths
    and their pixel sizes. Stops early when ``cancel_check`` turns true.
    """
    photo_ids = sorted(refs)
    photos_map = db.photos.get_by_ids(photo_ids) if photo_ids else {}
    recipes = db.edits.get_photo_recipes(photo_ids)
    # An edit saved during a long comparison always takes precedence.
    overrides = options.get("recipe_overrides", {})
    automatic = overrides.keys() - recipes.keys()
    recipes.update({pid: overrides[pid] for pid in automatic})
    exif_data = _get_photo_exif_data(db, photo_ids)
    folders = {f["id"]: f["path"] for f in db.folders.tree()}
    image_paths = []
    published = []
    camera_jpegs = []
    exported = 0
    errors = []

    total = len(photo_ids)
    for i, photo_id in enumerate(photo_ids, start=1):
        if cancel_check and cancel_check():
            break
        db_photo_row = photos_map.get(photo_id)
        if not db_photo_row:
            name = refs[photo_id][0][0].get("filename") or f"Photo {photo_id}"
            errors.append(f"{name}: photo not found in database")
            if progress_cb:
                progress_cb(i, total, "")
            continue
        db_photo = dict(db_photo_row)

        context = refs[photo_id][0][1]
        rel_path = _rel_image_path(db_photo, context)
        fields, err = _export_image(
            vireo_dir, db_photo, rel_path, staging, options, folders,
            recipes.get(photo_id), exif_data.get(photo_id), camera_jpegs, renders,
        )
        if fields:
            exported += 1
            image_paths.extend([fields["image"], fields["thumb"]])
            published.append({"photo_id": photo_id, "status": "published", "details": {
                "image": fields["image"], "recipe": recipes.get(photo_id),
                "automatic": photo_id in automatic, "quality": int(options.get("quality", 88)),
                "max_size": options.get("max_size"), "include_locations": bool(options.get("include_locations")),
            }})
            for ref, _context in refs[photo_id]:
                ref.update(fields)
        elif err:
            errors.append(err)

        if progress_cb:
            progress_cb(i, total, db_photo.get("filename") or "")
    return image_paths, exported, errors, published, camera_jpegs


def _write_pages(staging_path, published_life_list, published_highlights,
                 site_title, generated_at, points, options):
    """Stage the HTML, scripts and stylesheet and return their site paths."""
    pages = build_pages(
        published_life_list, published_highlights,
        title=site_title, generated_at=generated_at, points=points,
        cover_id=options.get("cover_id"), front_page=options.get("front_page"),
        family_guide=FamilyGuide(home=bool(options.get("family_home"))),
    )
    for page in pages:
        out_path = staging_path / page.path
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(page.content, encoding="utf-8")
    return [page.path for page in pages]


def _publish_site(db, vireo_dir, destination, staging, life_list, highlights,
                  options, progress_cb, cancel_check, begin_commit):
    options = options or {}
    highlights = highlights or {"buckets": [], "meta": {}}
    include_locations = bool(options.get("include_locations", False))
    include_pages = bool(options.get("include_pages", True))
    site_title = str(options.get("site_title") or "").strip()

    destination_path = Path(destination)
    staging_path = Path(staging)
    unpublished = {"destination": destination, "data_files": [], "pages": [],
                   "index_file": None, "exported_images": 0, "errors": []}

    published_life_list = copy.deepcopy(life_list)
    published_highlights = copy.deepcopy(highlights)
    _strip_private_photo_fields(db, published_highlights, include_locations)
    if not include_locations:
        for entry in published_life_list.get("species", []):
            entry["locations"] = []

    # Refuse before exporting anything, so a folder holding someone's own
    # site costs no export time; the rendered paths are checked again below.
    refs = _photo_refs(published_life_list, published_highlights)
    if include_pages:
        points = map_points(db, list(refs)) if options.get("include_map") else {}
        planned = plan_page_paths(published_life_list, published_highlights, points=points)
        refusal = _foreign_pages_error(destination, planned)
        if refusal:
            return {**unpublished, "errors": [refusal]}

    renders = WebsiteRenders(vireo_dir)
    image_paths, exported, errors, published, camera_jpegs = _export_photos(
        db, vireo_dir, staging, refs, options, progress_cb, cancel_check, renders,
    )
    unpublished.update(exported_images=exported, errors=errors)

    # Keep the previous manifests when cancellation leaves this publish
    # incomplete; otherwise they would advertise photos we never exported.
    if cancel_check and cancel_check():
        return unpublished

    if refs and not exported:
        return {**unpublished, "photo_count": len(refs)}

    generated_at = datetime.now(UTC).isoformat()
    page_paths = []
    if include_pages:
        page_paths = _write_pages(
            staging_path, published_life_list, published_highlights,
            site_title, generated_at, points, options,
        )
        refusal = _foreign_pages_error(destination, page_paths)
        if refusal:
            return {**unpublished, "errors": [*errors, refusal]}
    data_files = _write_site_data(
        staging_path / "data", published_life_list, published_highlights, exported,
        generated_at, site_title, page_paths,
    )
    if not _commit_site(destination_path, staging_path,
                        image_paths + data_files + page_paths,
                        cancel_check, begin_commit):
        return unpublished

    if published:
        try:
            for entry in published:
                entry["details"]["folder"] = str(destination)
            with db.transaction():
                db.photo_exports.publish(str(uuid.uuid4()), "Website", generated_at, published)
        except sqlite3.Error:
            log.exception("Published site but could not record membership")
            errors.append("Website published. Its photo history could not be saved.")

    return {
        "destination": destination,
        "data_files": data_files,
        "pages": page_paths,
        "index_file": str(destination_path / "index.html") if page_paths else None,
        "exported_images": exported,
        "photo_count": len(refs),
        "errors": errors,
        **renders.report(),
        **camera_jpeg_report(camera_jpegs),
    }


def _commit_site(destination_path, staging_path, paths, cancel_check=None, begin_commit=None):
    """Serialize commits to one destination, with rollback on write failure."""
    # POSIX normcase preserves spelling even on case-insensitive macOS
    # volumes. Over-serializing distinct case-sensitive paths is harmless.
    key = os.path.normcase(os.path.realpath(destination_path)).casefold()
    with _PUBLISH_LOCKS_GUARD:
        lock = _PUBLISH_LOCKS.setdefault(key, threading.Lock())
    while not lock.acquire(timeout=0.1):
        if cancel_check and cancel_check():
            return False
    try:
        return _commit_site_locked(destination_path, staging_path, paths,
                                   cancel_check, begin_commit)
    finally:
        lock.release()


def _commit_site_locked(destination_path, staging_path, paths, cancel_check, begin_commit):
    # A map or gallery page shared earlier must not remain reachable after
    # opting out. Include its removal in the same backup and rollback as the new pages.
    removed = [
        page for page in _OPTIONAL_PAGES
        if "index.html" in paths and page not in paths and (destination_path / page).is_file()
        and not foreign_files(destination_path, [page])
    ]
    paths = [*paths, *removed]
    # Check every destination before modifying any published content. Existing
    # files may be writable even when their directories cannot be modified.
    for rel_path in paths:
        if cancel_check and cancel_check():
            return False
        out_path = destination_path / rel_path
        out_path.parent.mkdir(parents=True, exist_ok=True)
        if out_path.is_symlink() and not out_path.exists():
            raise ValueError(f"Publish destination is a broken symbolic link: {out_path}")
        if out_path.exists():
            os.close(os.open(out_path, os.O_WRONLY))
        else:
            with TemporaryFile(dir=out_path.parent):
                pass

    # Reserve the previous generation before touching any live bytes. Backups
    # live under the writable staging root, so existing writable files in
    # protected child directories remain supported. A backup failure leaves
    # the published site unchanged.
    originals = {}
    backup_dir = staging_path / "rollback"
    backup_dir.mkdir()
    for index, rel_path in enumerate(paths):
        if cancel_check and cancel_check():
            return False
        out_path = destination_path / rel_path
        backup = None
        if out_path.exists():
            backup = backup_dir / str(index)
            shutil.copyfile(out_path, backup)
            with backup.open("rb+") as saved:
                os.fsync(saved.fileno())
            shutil.copystat(out_path, backup)
        originals[rel_path] = backup
    _write_json(staging_path / "recovery.json", {
        rel: str(backup.relative_to(staging_path)) if backup else None
        for rel, backup in originals.items()
    })

    # Keep staging cancellable, then coordinate writes with the job runner's
    # lock so a late Stop cannot interrupt the published files.
    can_commit = begin_commit() if begin_commit is not None else not (
        cancel_check and cancel_check()
    )
    if not can_commit:
        return False

    modified = []
    try:
        for rel_path in paths:
            # Include the current file: copyfile may truncate it before raising.
            modified.append(rel_path)
            if rel_path in removed:
                (destination_path / rel_path).unlink()
                continue
            # Keep the existing inode's ownership, ACLs, and mode.
            shutil.copyfile(staging_path / rel_path, destination_path / rel_path)
    except BaseException as error:  # broad: restore the previous site on any failure, interrupt included, then re-raise
        # Discard the staged NEW bytes first to make room for restoration
        # after ENOSPC. Never discard a backup until recovery has succeeded.
        for rel_path in paths:
            with contextlib.suppress(OSError):
                (staging_path / rel_path).unlink()
        failed = []
        for rel_path in reversed(modified):
            out_path = destination_path / rel_path
            backup = originals[rel_path]
            try:
                if backup is None:
                    out_path.unlink(missing_ok=True)
                else:
                    # Restore in place, including under protected directories.
                    # This also preserves ownership/ACLs on the original inode.
                    with backup.open("rb") as saved, out_path.open("wb") as live:
                        shutil.copyfileobj(saved, live)
                        live.flush()
                        os.fsync(live.fileno())
                    shutil.copystat(backup, out_path)
            except OSError:
                failed.append(rel_path)
        if failed:
            raise PublishRecoveryError(
                f"Publishing failed ({error}); could not restore {len(failed)} file(s). "
                f"Previous site files and recovery.json are preserved in {staging_path}"
            ) from error
        raise

    return True
