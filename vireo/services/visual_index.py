"""Prepare local description search without producing species predictions."""

from __future__ import annotations

from typing import TYPE_CHECKING

from job_contract import ProgressInterval, progress_event
from services.visual_scope import visual_search_model

if TYPE_CHECKING:
    from collections.abc import Callable

    from db import Database
    from services.service_types import JsonDict
    from source_volumes import SourceVolumes


def setup_plan(db: Database) -> JsonDict:
    """Offer the smallest built-in encoder only if there is no usable install."""
    from model_manifest import KNOWN_MODELS

    model, reason = visual_search_model(db)
    if reason or not model:
        model = next(m for m in KNOWN_MODELS if m["id"] == "bioclip-vit-b-16")
    return {
        "catalog": db.library.catalog(), "model_id": model["id"], "model": model["name"],
        "download_mb": model["size_mb"] if reason else 0,
        **db.library.visual_index_plan(model["name"]),
    }


def build_index(
    db: Database, plan: JsonDict, media_dir: str,
    checkpoint: Callable[[], None], report: Callable[[JsonDict], None], *, volumes: SourceVolumes,
) -> JsonDict:
    """Fill gaps in increasing ID order. Each completed photo survives cancellation."""
    from classifier import ImageEncoder
    from image_loader import load_working_image
    from models import get_models, supports_text_search

    checkpoint()
    if db.library.catalog() != plan["catalog"]:
        raise ValueError("The library changed. Reopen visual search setup.")
    model = next((m for m in get_models() if m["id"] == plan["model_id"] and m["downloaded"]), None)
    if not model or model["name"] != plan["model"] or not supports_text_search(model):
        raise ValueError("The search model changed. Reopen visual search setup.")
    total = plan["pending"]
    done = indexed = failed = after = 0
    errors: list[str] = []
    interval = ProgressInterval()
    encoder = None
    phase = "Indexing photos for visual search"
    while done < total:
        checkpoint()
        batch = db.library.visual_index_batch(model["name"], after, plan["last_id"])
        if not batch:
            break
        if encoder is None:
            report(progress_event("Loading " + model["name"], 0, 0))
            encoder = ImageEncoder(model["weights_path"])
        for photo in batch[:total - done]:
            checkpoint()
            after = photo["id"]
            if interval.due(done, total, phase):
                report(progress_event(phase, done, total, photo["filename"], unit="photos"))
            image = volumes.read(
                photo["path"], load_working_image, photo, media_dir, folders={photo["folder_id"]: photo["path"]},
                local=bool(photo["working_copy_path"]), failed=lambda image: image is None,
            )
            if image is None:
                failed += 1
                if len(errors) < 10:
                    errors.append(f"Could not read {photo['filename']}")
            else:
                with image:
                    vector = encoder.encode(image)
                checkpoint()
                with db.transaction():
                    indexed += int(db.library.save_visual_vector(photo, model["name"], vector))
            done += 1
    report(progress_event(phase, done, total, unit="photos"))
    return {
        "model": model["name"], "indexed": indexed, "skipped": total - indexed - failed,
        "failed": failed, "errors": errors, "errors_total": failed, "ok": failed == 0,
    }
