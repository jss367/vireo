"""Catalog settings, active labels and default collections."""

from __future__ import annotations

import json
from typing import TYPE_CHECKING, Any

from config import config_value
from repositories.collections import normalize_browse_stack_config

if TYPE_CHECKING:
    from db import Database
    from repositories.collections import BrowseStackConfig
    from services.service_types import JsonDict


def browse_stack_settings(db: Database, global_config: JsonDict | None = None) -> BrowseStackConfig:
    """Resolve Browse's stack settings for the library.

    Reads through ``get_effective_config`` so a per-workspace override of
    ``browse_stack_time_gap`` / ``browse_stack_split_mode`` applies — a
    workspace of 20fps flight sequences and one of hand-held portraits
    want different gaps.
    """
    if global_config is None:
        return normalize_browse_stack_config(None)
    return normalize_browse_stack_config(
        db.get_effective_config(global_config)
    )


def catalog_detector_confidence(db: Database, global_config: JsonDict) -> float:
    """Use the effective catalog threshold for mask retention."""
    raw = db.catalog_settings.get(db.catalog_key)
    try:
        overrides = json.loads(raw["config_overrides"] or "{}") if raw else {}
    except (ValueError, TypeError):
        overrides = {}
    default = config_value(global_config, "detector_confidence")
    if isinstance(overrides, dict) and "detector_confidence" in overrides:
        try:
            return float(overrides["detector_confidence"])
        except (ValueError, TypeError):
            pass
    try:
        return float(default)
    except (ValueError, TypeError):
        return 0.2


def get_workspace_active_labels(db: Database) -> list[Any] | None:
    """Return the active_labels list from catalog settings, or None."""
    ws = db.catalog_settings.get(db.catalog_key)
    if not ws or not ws["config_overrides"]:
        return None
    try:
        overrides = json.loads(ws["config_overrides"]) if isinstance(ws["config_overrides"], str) else ws["config_overrides"]
        if not isinstance(overrides, dict):
            return None
        labels = overrides.get("active_labels")
        return labels if isinstance(labels, list) else None
    except (json.JSONDecodeError, TypeError):
        return None


def classification_labels(db: Database) -> list[str] | None:
    """Use the library's selected lists, falling back to the global selection."""
    return get_workspace_active_labels(db)


def set_workspace_active_labels(db: Database, labels_files: list[str]) -> None:
    """Store active_labels in the catalog settings."""
    ws = db.catalog_settings.get(db.catalog_key)
    overrides: Any = {}
    if ws and ws["config_overrides"]:
        try:
            overrides = json.loads(ws["config_overrides"]) if isinstance(ws["config_overrides"], str) else ws["config_overrides"]
        except (json.JSONDecodeError, TypeError):
            overrides = {}
        if not isinstance(overrides, dict):
            overrides = {}
    overrides["active_labels"] = labels_files
    with db.transaction():
        db.catalog_settings.update(db.catalog_key, config_overrides=overrides)


def create_default_collections_for_catalog(db: Database) -> None:
    """Create any missing default smart collections."""
    with db.transaction():
        db.collections.create_defaults(workspace_id=db.catalog_key)
