"""Browse's reads that compose more than one repository call.

The summary panel's aggregates (with the effective library detector floor
resolved lazily), whether a rule tree compiles at all, and the stack-projected
counts, positions and id lists Browse pages and selects with. The SQL lives in
``db.photos`` and ``db.collections``; ``rules_resolvable`` compiles through
``Database.build_query_from_rules``, the forwarder the predictions repository
binds by name, so a patch of it reaches this check too.
"""

from __future__ import annotations

import os
from pathlib import Path
from typing import TYPE_CHECKING, Any

import config as cfg
from app_paths import media_root
from config import config_value
from staging_recovery import staging_base

if TYPE_CHECKING:
    from collections.abc import Mapping

    from db import Database
    from repositories.catalog_read_cache import CatalogReadCache
    from services.service_types import JsonDict


def folder_tree(db: Database, thumb_dir: str) -> list[JsonDict]:
    folders = [dict(row) for row in db.folders.tree()]
    mark_staged_folders(folders, thumb_dir)
    return folders


def mark_staged_folders(folders: list[JsonDict], thumb_dir: str) -> None:
    """Identify staged originals even before a transfer is registered.

    Compare catalog paths lexically. Resolving every folder on disk would
    block Browse on unavailable network volumes.
    """
    base = staging_base(media_root(thumb_dir))
    prefix = os.path.normcase(os.path.abspath(base)) + os.sep
    for folder in folders:
        path = folder["path"]
        if path and os.path.normcase(os.path.abspath(path)).startswith(prefix):
            folder["is_staged"] = True


def get_browse_summary(
    db: Database, folder_id: int | None = None, collection_id: int | None = None,
    rules: Any = None, *, cache: CatalogReadCache | None = None,
) -> JsonDict:
    """Return summary stats for the browse panel, scoped to the library and filters.

    ``rules`` (a universal-filter rule tree) restricts every aggregate to
    the matching photo set, exactly like the collection_id subquery path —
    the summary panel must describe the same photos the filtered grid
    shows. Raises ValueError on malformed rules.
    """
    def detector_confidence() -> float:
        return config_value(db.get_effective_config(cfg.load()), "detector_confidence")

    def compute(floor: float | None = None) -> JsonDict:
        with db.transaction(join=True):
            db.hold_read_snapshot()
            return db.photos.get_browse_summary(
                folder_id=folder_id, collection_id=collection_id, rules=rules,
                detector_confidence=detector_confidence if floor is None else lambda: floor,
            )

    # Rule trees can depend on the clock or external visual-search state.
    # A caller's open transaction can also contain private, uncommitted edits.
    if (cache is None or rules is not None or collection_id is not None
            or db.in_transaction or db._db_path == ":memory:"):
        return compute()
    floor = detector_confidence()
    return cache.read(Path(db._db_path), (db.catalog_key, folder_id, floor), lambda: compute(floor))


def rules_resolvable(db: Database, rules: Any) -> bool:
    """Return True if a rule tree can be resolved to SQL clauses without
    executing them.

    Callers (notably ``/api/browse/init``) use this to flag degraded
    collections at first paint without running the full
    ``COUNT(DISTINCT p.id)`` per collection — that N+1 is what the
    Browse client's async ``loadCollectionCounts()`` was built to
    avoid. Only the query-building step is exercised.
    """
    try:
        db.collections.build_query_from_rules(rules)
    except ValueError:
        return False
    return True


def count_browse_stacks(
    db: Database, rules: Any, collection_id: int | None = None, folder_id: int | None = None,
    include_offline_folders: bool = False, stack_config: Mapping[str, Any] | None = None,
) -> int:
    """Count logical Browse items after stack projection."""
    return db.collections.browse_stack_totals(
        rules, collection_id=collection_id, folder_id=folder_id,
        include_offline_folders=include_offline_folders,
        stack_config=stack_config,
    )["total"]


def query_browse_stack_position(
    db: Database, rules: Any, photo_id: int, sort: str = "date",
    collection_id: int | None = None, folder_id: int | None = None,
    include_offline_folders: bool = False, stack_config: Mapping[str, Any] | None = None,
) -> int | None:
    """Return the zero-based position of the Browse item *containing*
    ``photo_id`` once stacks are projected, or ``None`` when the photo
    does not match.

    Stacked Browse pages logical items, not photos, so a hidden burst
    frame has no page of its own — the page that shows it is the one its
    cover sits on. Ranking the covers and joining back through
    ``_stack_key`` answers for members and singles alike, which is what
    lets a re-sort keep a selected stack member without Browse having to
    silently turn Stacks off the way focused deep links do.

    ``stack_config`` must be the grouping the caller pages with
    (``query_browse_stacks``): stacks are a configured projection of the
    result set, so a position read under different settings describes a
    different grid.

    Raises ValueError on malformed rules.
    """
    found = db.collections.query_browse_stack_position_first(
        rules, [photo_id], sort=sort, collection_id=collection_id,
        folder_id=folder_id,
        include_offline_folders=include_offline_folders,
        stack_config=stack_config,
    )
    return found[1] if found is not None else None


def query_photo_position(
    db: Database, rules: Any, photo_id: int, sort: str = "date",
    collection_id: int | None = None, folder_id: int | None = None,
    include_offline_folders: bool = False,
) -> int | None:
    """Return a photo's zero-based position in a universal-filter result
    set, or ``None`` when it does not match — the rules analog of
    ``get_photo_position``. One-ID shorthand for
    ``query_photo_position_first``.
    """
    found = db.collections.query_photo_position_first(
        rules, [photo_id], sort=sort, collection_id=collection_id,
        folder_id=folder_id,
        include_offline_folders=include_offline_folders,
    )
    return found[1] if found is not None else None


def get_collection_photo_ids_stacked(
    db: Database, collection_id: int, sort: str = "date",
    stack_config: Mapping[str, Any] | None = None,
) -> list[int]:
    """Return every photo ID matching a collection, in stack-projected
    order. See ``_stacked_photo_ids``.

    Without this, Select-all-matching with Stacks enabled would seed
    Best Batch, Burst Review, and the export-preview filename from a
    hidden member whenever a stack's quality-ranked cover isn't its
    earliest member under the selected sort.
    """
    return db.collections._stacked_photo_ids(
        [], sort=sort, collection_id=collection_id,
        stack_config=stack_config,
    )


def query_photo_ids_stacked(
    db: Database, rules: Any, sort: str = "date", collection_id: int | None = None,
    folder_id: int | None = None, stack_config: Mapping[str, Any] | None = None,
) -> list[int]:
    """Return every photo ID matching a universal-filter rule tree, in
    stack-projected order — the rules analog of
    ``get_collection_photo_ids_stacked``.

    Without this, Select-all-matching with Stacks enabled in the
    workspace, folder, dashboard-collection, or unsaved-filter paths
    would seed Best Batch, Burst Review, and the export-preview filename
    from a hidden member whenever a stack's quality-ranked cover isn't
    its earliest member under the selected sort.
    """
    return db.collections._stacked_photo_ids(
        rules, sort=sort, collection_id=collection_id, folder_id=folder_id,
        stack_config=stack_config,
    )
