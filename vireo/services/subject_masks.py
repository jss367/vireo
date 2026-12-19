"""Subject-mask workflows: the active variant, stale cleanup, stage scopes.

Each function composes the workspace-effective ``detector_confidence``
(through ``Database.get_effective_config``), the photo scope where one
applies (``StatsRepository.scope_clause``) and the ``db.masks_features``
read or write that runs the SQL. Functions that read config or a scope check
for an active workspace first, so with none they raise ``RuntimeError``
before reading config or staging a scope.

The masks-directory containment check for file deletes is
``repositories.masks_features.safe_remove_mask_file``; the repository gets
the masks directory from ``Database._masks_dir_real`` when it is built.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

import config as cfg
from config import config_value
from detection_id import PromptFrameError, detection_prompt_runtime
from services import stage_counts

if TYPE_CHECKING:
    from collections.abc import Iterable, Mapping, Sequence

    from db import Database
    from PIL import Image
    from services.service_types import JsonDict


def reuse_segmentation_miss(
    db: Database, photo_id: int, detection_id: int, variant: str | None, path: str,
) -> bool:
    """Check the file generation too when the original is reachable."""
    miss = db.masks_features.segmentation_miss(photo_id, detection_id, variant)
    if not miss or not miss["generation"]:
        return bool(miss)
    from analysis_moves import earlier
    from frame_identity import generation_matches
    from image_loader import aligned_source_state

    try:
        state = aligned_source_state(path)
    except OSError:
        # Offline, the catalog snapshot is the only available evidence.
        return True
    return generation_matches(miss["generation"], state, earlier(state))


def record_segmentation_miss(
    db: Database, photo_id: int, variant: str | None, entry: Mapping[str, Any],
    runtime: str | None, proxy: Image.Image,
) -> None:
    """Publish only an answer to the prompt we actually processed."""
    with db.transaction(immediate=True, retry_busy=True):
        require_current_prompt(db, entry["detection_id"], runtime, entry["prompt"])
        db.masks_features.record_segmentation_miss(
            photo_id, entry["detection_id"], variant or "sam2-small",
            getattr(proxy, "info", {}).get("vireo_source_generation"),
        )


def require_current_prompt(
    db: Database, detection_id: int, runtime: str | None, prompt: Sequence[float],
) -> None:
    """Check the segmented box after the first mask write holds SQLite's writer lock."""
    row = db.detections.row(detection_id)
    if (row is None or row["subject_verdict"] is not None
            or detection_prompt_runtime(dict(row)) != runtime
            or tuple(row["box_" + key] for key in "xywh") != tuple(prompt)):
        raise PromptFrameError("Subject detection changed during mask extraction; retry on the current frame")


def set_active_mask_variant(
    db: Database, photo_id: int, variant: str, *,
    weak_rescue_min_conf: float | None = None,
) -> None:
    """Mark `variant` as active for `photo_id` and denormalize its
    fields into the photos row (mask_path + per-mask features) so
    downstream readers (scoring, pipeline) see the active mask.

    Does not commit: bulk callers (e.g. the
    ``/api/pipeline/active-mask-variant`` endpoint) batch many per-photo
    updates into one unit of work instead of paying a WAL fsync per photo.
    """
    effective = db.get_effective_config(cfg.load())
    min_conf = config_value(effective, "detector_confidence")
    db.masks_features.set_active_variant(
        photo_id, variant, min_conf,
        weak_rescue_min_conf=weak_rescue_min_conf,
    )


def delete_stale_masks(db: Database, detector_confidence: float | None = None) -> int:
    """Remove rows + files for masks whose prompt no longer matches
    the current primary detection. Skips active variants (caller can
    re-run them through the pipeline instead of dropping the
    currently-displayed mask).

    ``detector_confidence`` is forwarded to ``find_stale`` so the
    deletion set matches the count the storage card shows.
    """
    repo = db.masks_features
    with db.transaction():
        stale = repo.find_stale(detector_confidence=detector_confidence)
        return repo.delete_stale(stale)


def sam_variant_rerun_warning(
    db: Database,
    sam2_variant: str | None,
    photo_ids: Iterable[int] | None = None,
    min_conf: float | None = None,
    selected_max_ratio: float = 0.25,
    alternate_min_ratio: float = 0.80,
) -> JsonDict | None:
    """Warn when selected SAM coverage is poor but another variant is high.

    The target set matches the extract-masks stage's existing-photo
    eligibility: active-workspace photos in scope with at least one real
    detection above the workspace detector-confidence floor. This keeps a
    workspace-level SAM configuration from looking empty just because a
    different variant already produced masks for those same target photos.
    """
    if not sam2_variant or sam2_variant == "unknown":
        return None
    floor: float = (
        min_conf if min_conf is not None
        else config_value(db.get_effective_config(cfg.load()), "detector_confidence")
    )

    # Resolve the workspace before staging the photo scope, as the
    # eagerly scoped repository did.
    db.require_workspace_id()
    repo = db.masks_features
    scope_sql, scope_params = stage_counts.staged_scope_clause(db, photo_ids)
    return repo.sam_variant_rerun_warning(
        sam2_variant, floor, scope_sql, scope_params,
        selected_max_ratio=selected_max_ratio,
        alternate_min_ratio=alternate_min_ratio,
    )


def get_photos_missing_masks(
    db: Database, folder_ids: Sequence[int] | None = None,
) -> list[JsonDict]:
    """Get photos that have detections but no masks yet.

    Returns photos that have at least one detection in the current workspace
    but no mask_path set. Each row includes the selected primary
    detection box.

    Args:
        folder_ids: optional list of folder IDs to filter by.
                    If None, returns all workspace photos without masks.
    Returns:
        list of dicts with id, folder_id, filename, detection_box (JSON string), detection_conf
    """
    # Resolve the workspace before reading the config, as the eagerly
    # scoped repository did.
    db.require_workspace_id()
    repo = db.masks_features
    min_conf = config_value(db.get_effective_config(cfg.load()), "detector_confidence")
    return repo.photos_missing_masks(folder_ids, min_conf)


def list_photos_for_eye_keypoint_stage(
    db: Database, photo_ids: Iterable[int] | None = None,
) -> list[dict[str, Any]]:
    """Return photos eligible for the eye-focus keypoint stage.

    Eligibility:
      * photo is in the active workspace (via workspace_folders)
      * mask_path is set (SAM2 produced a subject mask)
      * has at least one non-synthetic detection (excludes full-image
        rows that exist only to anchor predictions)
      * has at least one prediction on that detection
      * has not been attempted with the current keypoint model fingerprint
        yet. The stage stamps eye_kp_fingerprint even when no trustworthy
        eye is found, so no-eye photos do not rerun forever.
      * (optional) photo.id is in ``photo_ids`` when provided — lets the
        caller scope the stage to a collection so a pipeline run doesn't
        touch unrelated photos elsewhere in the workspace

    Returns one row per photo. Only the effective primary detection
    can supply eye predictions, resolved with the same
    threshold-aware ordering (``repositories.subject_order.primary_order_sql``) that
    mask extraction and ``set_active_mask_variant`` use: user
    override in ``photo_subject_choices`` → subject-analysis quality
    score → detector confidence. Anchoring on the current floor
    (not the detection cached in ``photo_subject_state``) means a
    workspace raising ``detector_confidence`` above the previously
    stored subject still surfaces the new primary for the eye stage.
    A weak-rescued frame has no region at that floor: its subject is
    found at the floor its rescue recorded
    (``repositories.subject_order.measured_subject_sql``), while the
    workspace has weak-detection rescue on.
    Within the chosen detection, predictions carrying routable
    taxonomy info (``taxonomy_class`` or ``scientific_name`` set)
    rank ahead of predictions missing both, so a top-confidence but
    taxonomy-less prediction never masks a routable one that
    ``_resolve_keypoint_model`` could actually run. Each row is a
    dict with the fields the eye stage needs to run without further
    DB calls: id, folder_id, filename, width, height, mask_path,
    box_x/y/w/h (normalized 0-1), species_conf, taxonomy_class,
    scientific_name, species.
    """
    from catalog_stamps import EYE_KP_FINGERPRINT_VERSION
    # Resolve the workspace before reading the config or staging the
    # photo scope (an empty scope returns early), as the eagerly scoped
    # repository did.
    db.require_workspace_id()
    repo = db.masks_features
    min_conf = config_value(db.get_effective_config(cfg.load()), "detector_confidence")
    if photo_ids is not None:
        photo_ids = list(photo_ids)
        if not photo_ids:
            return []
    extra_where, scope_params = stage_counts.staged_scope_clause(db, photo_ids)
    return repo.list_photos_for_eye_keypoint_stage(
        min_conf, extra_where, scope_params,
        eye_kp_fingerprint_version=EYE_KP_FINGERPRINT_VERSION,
        rescue=stage_counts.weak_rescue_enabled(db),
    )


def load_active_mask(db: Database, photo_id: int) -> Image.Image | None:
    """The photo's active SAM mask as a PIL 'L' image, or None."""
    import io

    from PIL import Image

    for _attempt in range(3):
        variant = db.masks_features.active_variant(photo_id)
        mask_row = db.masks_features.get_mask(photo_id, variant) if variant else None
        if not mask_row or not mask_row.get("path"):
            return None
        try:
            with open(mask_row["path"], "rb") as handle:
                mask_bytes = handle.read()
            with Image.open(io.BytesIO(mask_bytes)) as img:
                return img.convert("L").copy()
        except (OSError, ValueError):
            continue
    return None
