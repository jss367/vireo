"""Schema metadata for Vireo config keys.

Parallel to ``config.DEFAULTS`` — provides type, category, scope, label, and
description per leaf key. Used by the schema-rendered settings UI to generate
widgets and validate values. Drift between ``DEFAULTS`` and ``SCHEMA`` is
enforced by ``vireo/tests/test_config_schema.py``.
"""

import math

# Prefixes whose leaf keys are intentionally NOT covered by SCHEMA.
#   - setup_complete: internal state flag (not a user-facing setting)
#   - ingest.recent_destinations: auto-populated MRU list, not a knob
#   - keyboard_shortcuts.*: managed by a dedicated curated UI section
#   - export_presets: structured settings managed by the export dialogs
EXCLUDED = (
    "setup_complete",
    "ingest.recent_destinations",
    "ingest.last_import_destination",
    "keyboard_shortcuts",
    # Legacy single-editor field; superseded by `external_editors`. Hidden
    # from the schema-rendered settings UI but still read by config.get_editors
    # for one-cycle migration of users who set the old string.
    "external_editor",
    # List of {name, path} dicts — has custom settings UI rather than a
    # generic widget, so it lives outside SCHEMA.
    "external_editors",
    # List of remote-target dicts — custom settings UI (Remote targets
    # section), so it lives outside SCHEMA like external_editors.
    "remote_targets",
    # List of validated {name, settings} dicts — managed by the shared export
    # preset UI and its dedicated API, not the generic settings editor.
    "export_presets",
    # List of {id, label, group, rules} dicts — the quick-filter row of the
    # filter bar, managed by the Quick filters section in Settings and
    # validated by filter_shortcuts.normalize() on write.
    "filter_shortcuts",
)


CATEGORIES = (
    "Detection",
    "Pipeline",
    "Culling",
    "Metadata",
    "Display",
    "Working copy",
    "Preview",
    "Ingest",
    "Paths",
    "Integrations",
    "Behavior",
)


# Each entry: type, category, scope, label, desc (required) + optional
# min/max/step/enum/enum_labels/items_enum.
SCHEMA = {
    "retained_cache_max_mb": {
        "type": "int", "min": 0, "max": 1048576, "category": "Paths", "scope": "global",
        "label": "Retained generated files limit (MB)",
        "desc": "Shared limit for full-resolution renders, upload renders and imported computation objects. External editor files are preserved. "
                "Daily maintenance removes oldest payloads after a one-hour write grace period. Renders are retained unless independent catalog sources are fully readable and unchanged. 0 removes eligible payloads after the grace period; protected files remain. "
                "Removed computation objects require reimport or recomputation; originals and exports are retained.",
    },
    "retained_cache_max_age_days": {
        "type": "int", "min": 0, "max": 3650, "category": "Paths", "scope": "global",
        "label": "Retained generated files age limit (days)",
        "desc": "Daily maintenance removes generated files older than this age using their latest filesystem access, write or change timestamp. "
                "0 disables age expiry; the byte limit still applies.",
    },
    "catalog_backup_dir": {
        "type": "path", "category": "Paths", "scope": "global",
        "label": "Pre-upgrade snapshot folder",
        "desc": "Daily and manual backups stay beside the catalog. Before an update changes the catalog's structure, Vireo saves a copy of the catalog and keeps the copies from the last three such updates. "
                "Empty keeps them next to the catalog. Choose a folder on an external drive or NAS to move them there after Vireo starts; "
                "while that folder is disconnected, new copies wait next to the catalog and move when it is back.",
    },
    "catalog_backup_keep": {
        "type": "int", "min": 0, "max": 30, "category": "Behavior", "scope": "global",
        "label": "Daily catalog backups kept",
        "desc": "Vireo copies the catalog once a day into the backups folder beside it and keeps this many copies, deleting the oldest. "
                "Each copy is about the size of the catalog. 0 turns off the daily backup; Back up now in Settings still keeps the newest copy.",
    },
    "edit_suggestions_per_species": {
        "type": "int", "min": 0, "max": 20, "category": "Behavior", "scope": "both",
        "label": "Suggested edits per species",
        "desc": "Process prepares a suggested edit (tone, noise reduction and a crop when the subject is clear) for this many top photos of each species, "
                "and Vireo prepares one for each photo you pick or highlight. A suggestion changes nothing until you accept it on Highlights. "
                "0 turns suggested edits off.",
    },
    "species_location_checks": {
        "type": "bool", "category": "Behavior", "scope": "both",
        "label": "Check species against nearby observations",
        "desc": "Vireo asks iNaturalist which species have research-grade observations within 50 km of each photo's location, rounded to a half-degree grid. "
                "A Process run does this for photos that have a location and a prediction of a bird, mammal, reptile, amphibian, insect, plant or fungus, and keeps each answer for 90 days; the request carries the rounded position and that group, never the photo or its exact coordinates. "
                "Review then says whether a predicted species is on the list for the photo's location. It never hides, rejects or accepts a prediction, and a species missing from the list is not ruled out. "
                "Review lists a pending prediction of a species missing from the list under Questionable detections, names the species of the same genus that are on the list, and says when the list has one model's species and not another's. "
                "The list changes which species Vireo shows only through the next setting, \u201cLet nearby observations decide between models\u201d. "
                "Off: no request is made to iNaturalist, no nearby-species result is shown, and no list decides between models.",
    },
    "species_location_picks": {
        "type": "bool", "category": "Behavior", "scope": "both",
        "label": "Let nearby observations decide between models",
        "desc": "When two classifier models name different species for the same subject, the higher-scored one is not on iNaturalist's list for the photo's location and the other one is, "
                "Vireo shows the species on the list: on Highlights and what follows its choice (the best photo of each species, Confirm, the Process inspector, suggested edits), in the lightbox caption and in the iNaturalist prefill. "
                "It applies only when exactly one of the species the models name is on the list, every model's species could be checked, both species are the same kind of animal or plant, "
                "and the species on the list has at least the score set below. Each place that shows the species says it was chosen by location and names the species it replaced with both scores. "
                "The photo is then treated as a guess with the chosen species' own score: under the confidence the Highlights page asks for (70% unless you change it there), it is listed in \u201cLow-confidence guesses\u201d and no longer in the other species' row. "
                "It never changes a photo you have tagged with a species, a prediction you accepted or rejected, Review's order, Cull's groups or an encounter's label, and it accepts nothing. "
                "A Process run or a classify job makes these choices from the lists already stored; no extra request is sent. Needs \u201cCheck species against nearby observations\u201d on. "
                "Off: Vireo shows the highest-scored species everywhere, at once.",
    },
    "species_location_pick_min_score": {
        "type": "float", "min": 0.0, "max": 1.0, "step": 0.05, "category": "Behavior", "scope": "both",
        "label": "Lowest score nearby observations can promote",
        "desc": "A species on the nearby list replaces a higher-scored one only when its own model gave it at least this score (0.3 is 30%). "
                "It keeps a near-certain guess from losing to one a model barely considered: with 0.3, a 99% species never gives way to a 1% one. "
                "A change applies at the next Process run or classify job that covers the photo; Review says when this floor kept a species from being shown.",
    },
    "grouping_history_max_mb": {
        "type": "int", "min": 0, "max": 1048576, "category": "Behavior", "scope": "global",
        "label": "Grouping undo snapshots per workspace (MB)",
        "desc": "Retires oldest completed grouping undo snapshots above this payload budget. Photo edits remain undoable. "
                "Snapshots awaiting redo are protected and may exceed the limit. 0 retains only snapshots awaiting redo.",
    },
    "numbered_navigation_mode": {
        "type": "enum",
        "enum": ["tab_order", "fixed_pages"],
        "enum_labels": {"tab_order": "Follow tab order", "fixed_pages": "Fixed pages"},
        "category": "Behavior", "scope": "global",
        "label": "Numbered navigation shortcuts",
        "desc": "Cmd/Ctrl+1–9 follows the current pinned tab order or always opens "
                "Import, Browse, Process, Review, Identify, By species, Jobs, Highlights, and Possible misses.",
    },
    "move_keep_visible_in_other_workspaces": {
        "type": "bool", "category": "Behavior", "scope": "global",
        "label": "Keep moved photos visible in other workspaces",
        "desc": "Remembers the checkbox on the Move page. Only the moved photos retain visibility.",
    },
    # --- Detection / classification --------------------------------------
    "classification_threshold": {
        "type": "float", "min": 0.0, "max": 1.0, "step": 0.01,
        "category": "Detection", "scope": "both",
        "label": "Classification threshold",
        "desc": "Minimum confidence for a species prediction to be kept.",
    },
    "detector_confidence": {
        "type": "float", "min": 0.0, "max": 1.0, "step": 0.01,
        "category": "Detection", "scope": "both",
        "label": "Detector confidence",
        "desc": "Minimum confidence for a wildlife detection bounding box.",
    },
    "detection_padding": {
        # scope=global: only consumers are cfg.load().get(...) in app.py;
        # promote to "both" only after wiring those reads to
        # db.get_effective_config(cfg.load()).
        "type": "float", "min": 0.0, "max": 1.0, "step": 0.01,
        "category": "Detection", "scope": "global",
        "label": "Detection padding",
        "desc": "Padding around detected bounding boxes before classification (fraction of bbox size).",
    },
    "top_k_predictions": {
        "type": "int", "min": 1, "max": 50,
        "category": "Detection", "scope": "both",
        "label": "Top-K predictions",
        "desc": "Number of top species predictions to keep per detection.",
    },
    "redundancy_threshold": {
        # scope=global: culling.analyze_for_culling reads cfg.load() (not
        # db.get_effective_config), so a workspace override here would be
        # silently ignored.
        "type": "float", "min": 0.0, "max": 1.0, "step": 0.01,
        "category": "Detection", "scope": "global",
        "label": "Redundancy threshold",
        "desc": "Cosine-similarity threshold for collapsing near-duplicate detections.",
    },

    # --- Behavior / general ----------------------------------------------
    "grouping_window_seconds": {
        "type": "int", "min": 0, "max": 3600,
        "category": "Behavior", "scope": "both",
        "label": "Grouping window (seconds)",
        "desc": "Time gap that separates one shoot/encounter from the next.",
    },
    "similarity_threshold": {
        "type": "float", "min": 0.0, "max": 1.0, "step": 0.01,
        "category": "Behavior", "scope": "both",
        "label": "Similarity threshold",
        "desc": "Cosine-similarity threshold above which two photos are visual duplicates.",
    },
    "max_edit_history": {
        # scope=global: Database.prune_edit_history reads cfg.get(...) so a
        # workspace override would not change actual pruning behavior.
        "type": "int", "min": 0, "max": 100000,
        "category": "Behavior", "scope": "global",
        "label": "Edit history limit",
        "desc": "Maximum number of undo-able edits kept per workspace.",
    },
    "keyword_case": {
        # scope=global: Database.add_keyword reads cfg.get("keyword_case"), so
        # a workspace override would not change keyword capitalization.
        "type": "enum",
        "enum": ["auto", "title", "lower"],
        "enum_labels": {
            "auto": "Auto-detect",
            "title": "Title Case (House Finch)",
            "lower": "Sentence case (House finch)",
        },
        "category": "Behavior", "scope": "global",
        "label": "Keyword case",
        "desc": "Capitalization convention for species keywords.",
    },
    "sync_flags_to_xmp": {
        "type": "bool",
        "category": "Metadata", "scope": "both",
        "label": "Sync pick/reject flags to XMP",
        "desc": "Write Vireo pick/reject flags to XMP sidecars using Lightroom-compatible pick metadata.",
    },
    "write_assigned_location_to_xmp": {
        "type": "bool",
        "category": "Metadata", "scope": "both",
        "label": "Write assigned locations to XMP",
        "desc": "Write Vireo-assigned location coordinates to XMP sidecars so Lightroom exports can include GPS metadata.",
    },
    "write_location_keywords_to_xmp": {
        "type": "bool",
        "category": "Metadata", "scope": "both",
        "label": "Write location keywords to XMP",
        "desc": (
            "Write the assigned place and its parent places into XMP sidecars "
            "as keywords (dc:subject leaf plus an lr:hierarchicalSubject path "
            "such as United States|California|Kumeyaay Lake), so a catalog "
            "app reading the sidecar shows the location as a keyword. "
            "Turning this off queues "
            "a location change for every located photo in the affected "
            "workspace(s), so the next sync removes the keywords Vireo wrote."
        ),
    },
    "scan_workers": {
        "type": "int", "min": 0, "max": 64,
        "category": "Behavior", "scope": "global",
        "label": "Scan workers",
        "desc": "Worker thread count for scans (0 = auto).",
    },

    # --- Culling ----------------------------------------------------------
    # NOTE: scope is "global" — the cull workflow (cull.html init via
    # /api/config, culling.analyze_for_culling default-fill via cfg.load())
    # reads only the global config, so a workspace override here would be
    # silently ignored. Promote to "both" only after wiring those consumers
    # to db.get_effective_config(cfg.load()).
    "cull_time_window": {
        "type": "int", "min": 0, "max": 3600,
        "category": "Culling", "scope": "global",
        "label": "Cull time window (seconds)",
        "desc": "Burst window for the cull workflow — photos within this gap are eligible for grouping.",
    },
    "cull_phash_threshold": {
        "type": "int", "min": 0, "max": 64,
        "category": "Culling", "scope": "global",
        "label": "Cull pHash threshold",
        "desc": "Maximum perceptual-hash distance for two photos to be considered visually similar.",
    },

    # --- Display ----------------------------------------------------------
    "time_format": {
        "type": "enum", "enum": ["system", "12h", "24h"],
        "enum_labels": {"system": "System default", "12h": "12-hour", "24h": "24-hour"},
        "category": "Display", "scope": "global",
        "label": "Time format",
        "desc": "Use the system default, 12-hour, or 24-hour clock for displayed times. "
                "Photo capture times keep the camera's recorded local time.",
    },
    "photos_per_page": {
        "type": "int", "min": 10, "max": 500,
        "category": "Display", "scope": "global",
        "label": "Photos per page",
        "desc": "Page size in browse views.",
    },
    "thumbnail_size": {
        "type": "int", "min": 100, "max": 1024,
        "category": "Display", "scope": "global",
        "label": "Thumbnail size (px)",
        "desc": "Maximum dimension for thumbnails (used in browse grid).",
    },
    "thumbnail_quality": {
        "type": "int", "min": 1, "max": 100,
        "category": "Display", "scope": "global",
        "label": "Thumbnail quality",
        "desc": "JPEG quality for thumbnails (1–100).",
    },
    "browse_thumb_default": {
        "type": "int", "min": 80, "max": 600,
        "category": "Display", "scope": "global",
        "label": "Default browse thumbnail size",
        "desc": "Initial slider position for thumbnail size in the browse view.",
    },
    "browse_card_fields": {
        "type": "list_string",
        "items_enum": [
            "filename", "location_status", "rating", "flag", "color_label",
            "sharpness", "species", "dimensions", "file_size", "capture_date",
            "extension", "quality_score", "prediction_confidence",
        ],
        "category": "Display", "scope": "global",
        "label": "Browse card fields",
        "desc": "Which metadata badges appear on each photo card in browse.",
    },
    "browse_stack_time_gap": {
        "type": "float", "min": 0.0, "max": 600.0, "step": 0.5,
        "category": "Display", "scope": "both",
        "label": "Stacks: burst time gap (s)",
        "desc": (
            "Browse's Stacks toggle first collapses exact duplicates, then "
            "groups camera bursts: consecutive frames from one folder where "
            "each gap between shots is no longer than this and every frame "
            "has the same species and location keywords. Untagged frames "
            "inside a tagged run stay out of the tagged stack until they are "
            "tagged, and frames with no capture time never join a burst. "
            "Stacks are built from the photos your filters match, with gaps "
            "measured between those photos, so filtering out frames can split "
            "a run or join two. Selecting a stacked card selects every frame "
            "in it."
        ),
    },
    "browse_stack_split_mode": {
        "type": "enum",
        "enum": ["break", "partition"],
        "enum_labels": {
            "break": "Break the run at every keyword change",
            "partition": "One stack per keyword set in the run",
        },
        "category": "Display", "scope": "both",
        "label": "Stacks: keyword changes",
        "desc": (
            "What happens when species or location keywords change part-way "
            "through a burst (untagged counts as its own keyword set). "
            "Breaking keeps shooting order, so a run tagged A, B, A becomes "
            "three stacks; partitioning regroups it into two."
        ),
    },
    "open_in_browser": {
        "type": "bool",
        "category": "Display", "scope": "global",
        "label": "Open in default browser on launch (skip the app window)",
        "desc": (
            "Desktop app only. When enabled, launching Vireo opens this UI "
            "in your default web browser instead of the in-app window. "
            "The Flask backend and tray icon keep running. "
            "Takes effect after restart."
        ),
    },

    # --- Subject identification -------------------------------------------
    # Workspace-overridable. Photos with at least one keyword of one of
    # these types drop out of "Needs Identification" and are skipped by
    # the classifier. PUT /api/workspaces/<id>/subject-types persists the
    # override into config_overrides.
    "subject_types": {
        "type": "list_string",
        "items_enum": ["taxonomy", "individual", "location", "genre", "general"],
        "category": "Behavior", "scope": "both",
        "label": "What counts as identified",
        "desc": "Keyword types that mark a photo as 'identified' for queue and classifier purposes.",
    },

    # --- Working copy -----------------------------------------------------
    "working_copy_max_size": {
        "type": "int", "min": 512, "max": 16384,
        "category": "Working copy", "scope": "global",
        "label": "Working copy max size (px)",
        "desc": "Largest dimension of the JPEG working copy extracted from RAW files.",
    },
    "working_copy_quality": {
        "type": "int", "min": 1, "max": 100,
        "category": "Working copy", "scope": "global",
        "label": "Working copy quality",
        "desc": "JPEG quality for the working copy (1–100).",
    },
    "working_copy_cache_max_mb": {
        "type": "int", "min": 0, "max": 1048576,
        "category": "Working copy", "scope": "global",
        "label": "Working copy cache max (MB)",
        "desc": "On-disk budget for generated working copies. Oldest files are removed first.",
    },

    # --- Preview ----------------------------------------------------------
    "preview_max_size": {
        "type": "int", "min": 0, "max": 8192,
        "category": "Preview", "scope": "global",
        "label": "Preview max size (px)",
        "desc": "Largest dimension for inline preview images. Set to 0 to serve originals instead of cached previews.",
    },
    "preview_quality": {
        "type": "int", "min": 1, "max": 100,
        "category": "Preview", "scope": "global",
        "label": "Preview quality",
        "desc": "JPEG quality for inline previews (1–100).",
    },
    "preview_cache_max_mb": {
        "type": "int", "min": 0, "max": 65536,
        "category": "Preview", "scope": "global",
        "label": "Preview cache max (MB)",
        "desc": "On-disk cache budget for generated previews.",
    },

    # --- Paths / external tools ------------------------------------------
    "scan_roots": {
        "type": "list_string",
        "category": "Paths", "scope": "global",
        "label": "Scan roots",
        "desc": "Top-level folders Vireo scans for photos.",
    },
    "darktable_bin": {
        "type": "path",
        "category": "Paths", "scope": "global",
        "label": "darktable-cli path",
        "desc": "Absolute path to the darktable-cli binary.",
    },
    "darktable_style": {
        "type": "string",
        "category": "Paths", "scope": "global",
        "label": "Darktable style",
        "desc": "Darktable style name to apply when developing.",
    },
    "darktable_output_format": {
        "type": "enum",
        "enum": ["jpg", "tiff"],
        "enum_labels": {"jpg": "JPEG", "tiff": "TIFF"},
        "category": "Paths", "scope": "global",
        "label": "Darktable output format",
        "desc": "File format for developed photos.",
    },
    "darktable_output_dir": {
        "type": "path",
        "category": "Paths", "scope": "global",
        "label": "Darktable output directory",
        "desc": 'Where developed photos are saved. Empty = create a "developed" subfolder next to originals.',
    },
    "darktable_auto_convert_dng": {
        "type": "bool",
        "category": "Paths", "scope": "global",
        "label": "Auto-convert unsupported Nikon NEFs to DNG",
        "desc": "Before darktable development, convert Nikon High Efficiency NEF files to DNG when needed.",
    },
    "dng_converter_bin": {
        "type": "path",
        "category": "Paths", "scope": "global",
        "label": "Adobe DNG Converter path",
        "desc": "Optional path to Adobe DNG Converter. Leave empty to auto-detect the app.",
    },
    "rsync_bin": {
        "type": "path",
        "category": "Paths", "scope": "global",
        "label": "GNU rsync path (remote moves)",
        "desc": "Path to a GNU rsync binary for remote (SSH) folder moves. "
                "macOS ships openrsync, which can't do rsync-over-SSH. "
                "Leave empty to auto-detect.",
    },
    "ssh_bin": {
        "type": "path",
        "category": "Paths", "scope": "global",
        "label": "OpenSSH client path (remote moves)",
        "desc": "Optional path to ssh.exe for remote import, archive, and moves. "
                "Leave empty to auto-detect Windows OpenSSH or PATH.",
    },

    # --- Integrations -----------------------------------------------------
    "inat_token": {
        "type": "secret",
        "category": "Integrations", "scope": "global",
        "label": "iNaturalist token",
        "desc": "API token for iNaturalist (used for taxonomy / observations).",
    },
    "hf_token": {
        "type": "secret",
        "category": "Integrations", "scope": "global",
        "label": "Hugging Face token",
        "desc": "API token for Hugging Face (used for model downloads).",
    },
    "google_maps_api_key": {
        "type": "secret",
        "category": "Integrations", "scope": "global",
        "label": "Google Maps API key",
        "desc": "Used for location autocomplete on photo keywords. Add an HTTP referrer restriction in the Google Cloud console (e.g. localhost:8080/*).",
    },
    "google_maps_prefer_english": {
        "type": "bool",
        "category": "Integrations", "scope": "global",
        "label": "Prefer English place names",
        "desc": "Ask Google Maps for English names and addresses when available.",
    },

    # --- Ingest -----------------------------------------------------------
    # NOTE: scope=global for all three. Ingest endpoints currently read
    # these only from request bodies with hardcoded fallbacks
    # ("%Y/%Y-%m-%d", "both", True) — neither cfg.load() nor
    # db.get_effective_config(...) is consulted, so a workspace override
    # would be silently ignored. The UI exposes them so they round-trip
    # through Export/Import; promote to "both" only after wiring the ingest
    # endpoints (and the import page initializer) to the effective config.
    "ingest.folder_template": {
        "type": "string",
        "category": "Ingest", "scope": "global",
        "label": "Ingest folder template",
        "desc": "Destination subfolders using date codes and optional {file_type} (e.g. {file_type}/%Y/%Y-%m-%d separates JPEG and RAW).",
    },
    "ingest.skip_duplicates": {
        "type": "bool",
        "category": "Ingest", "scope": "global",
        "label": "Skip duplicates on ingest",
        "desc": "Skip files whose hash already exists in the database.",
    },
    "ingest.file_types": {
        "type": "enum",
        "enum": ["both", "raw", "jpg"],
        "enum_labels": {"both": "RAW + JPEG", "raw": "RAW only", "jpg": "JPEG only"},
        "category": "Ingest", "scope": "global",
        "label": "Ingest file types",
        "desc": "Which file types to import.",
    },

    # --- Pipeline (scoring weights & rejection thresholds) ---------------
    "pipeline.default_process_id": {
        # Workspace-scoped pointer to a saved_processes row: the process the
        # import→process chaining hook runs after import (read via
        # db.get_effective_config(cfg.load())). None = "import only" (the
        # DEFAULTS value); `nullable` lets a workspace override back to null
        # and the settings UI renders that option.
        #
        # Stored/validated as an ``int`` so config_schema stays DB-agnostic:
        # existence of the id is checked at the endpoint against the DB, not
        # here. For DISPLAY, ``api_settings_schema`` swaps this entry to an
        # ``enum`` and injects the live saved-process list as
        # ``enum``/``enum_labels`` so the widget renders as a picker.
        "type": "int",
        "nullable": True,
        "null_label": "Import only (no processing)",
        "category": "Pipeline", "scope": "workspace",
        "label": "Default process (after import)",
        "desc": (
            "Which saved process runs automatically after an import on this "
            "workspace. Manage processes on the Process page; “Import only” "
            "means no automatic processing."
        ),
    },
    "pipeline.w_focus": {
        "type": "float", "min": 0.0, "max": 1.0, "step": 0.01,
        "category": "Pipeline", "scope": "both",
        "label": "Score weight: focus",
        "desc": "Weight of focus quality in the photo score.",
    },
    "pipeline.w_exposure": {
        "type": "float", "min": 0.0, "max": 1.0, "step": 0.01,
        "category": "Pipeline", "scope": "both",
        "label": "Score weight: exposure",
        "desc": "Weight of exposure quality in the photo score.",
    },
    "pipeline.w_composition": {
        "type": "float", "min": 0.0, "max": 1.0, "step": 0.01,
        "category": "Pipeline", "scope": "both",
        "label": "Score weight: composition",
        "desc": "Weight of composition quality in the photo score.",
    },
    "pipeline.w_area": {
        "type": "float", "min": 0.0, "max": 1.0, "step": 0.01,
        "category": "Pipeline", "scope": "both",
        "label": "Score weight: subject area",
        "desc": "Weight of subject size in frame.",
    },
    "pipeline.w_noise": {
        "type": "float", "min": 0.0, "max": 1.0, "step": 0.01,
        "category": "Pipeline", "scope": "both",
        "label": "Score weight: noise",
        "desc": "Weight of noise penalty in the photo score.",
    },
    "pipeline.reject_crop_complete": {
        "type": "float", "min": 0.0, "max": 1.0, "step": 0.01,
        "category": "Pipeline", "scope": "both",
        "label": "Reject: complete crop",
        "desc": "Reject threshold for complete-crop detection.",
    },
    "pipeline.reject_focus": {
        "type": "float", "min": 0.0, "max": 1.0, "step": 0.01,
        "category": "Pipeline", "scope": "both",
        "label": "Relative focus rejection (inactive)",
        "desc": "Legacy setting retained for compatibility; relative focus cannot establish absolute defocus.",
    },
    "pipeline.reject_clip_high": {
        "type": "float", "min": 0.0, "max": 1.0, "step": 0.01,
        "category": "Pipeline", "scope": "both",
        "label": "Reject: highlight clipping",
        "desc": "Reject threshold for blown highlights.",
    },
    "pipeline.reject_composite": {
        "type": "float", "min": 0.0, "max": 1.0, "step": 0.01,
        "category": "Pipeline", "scope": "both",
        "label": "Reject: exposure, crop and subject size",
        "desc": "Suggest a reject when a photo's exposure, crop completeness and subject size together"
                " score below this. Focus, noise and background rank a photo within its encounter"
                " and are not counted.",
    },
    "pipeline.sam2_variant": {
        "type": "enum",
        "enum": ["sam2-tiny", "sam2-small", "sam2-base-plus", "sam2-large"],
        "enum_labels": {
            "sam2-tiny": "SAM2 Tiny",
            "sam2-small": "SAM2 Small",
            "sam2-base-plus": "SAM2 Base+",
            "sam2-large": "SAM2 Large",
        },
        "category": "Pipeline", "scope": "both",
        "label": "SAM2 variant",
        "desc": "SAM2 model variant used for pipeline mask extraction.",
    },
    "pipeline.dinov2_variant": {
        "type": "enum",
        "enum": ["vit-s14", "vit-b14", "vit-l14"],
        "enum_labels": {
            "vit-s14": "DINOv2 ViT-S/14",
            "vit-b14": "DINOv2 ViT-B/14",
            "vit-l14": "DINOv2 ViT-L/14",
        },
        "category": "Pipeline", "scope": "both",
        "label": "DINOv2 variant",
        "desc": "DINOv2 model variant used for pipeline feature embeddings.",
    },
    "pipeline.proxy_longest_edge": {
        "type": "int", "min": 1024, "max": 2048,
        "category": "Pipeline", "scope": "both",
        "label": "Proxy longest edge",
        "desc": "Maximum proxy image dimension used for masking and embeddings.",
    },
    "pipeline.miss_enabled": {
        "type": "bool",
        "category": "Pipeline", "scope": "both",
        "label": "Miss-detection enabled",
        "desc": 'Enable detection of "missed" subject shots.',
    },
    "pipeline.miss_det_confidence": {
        "type": "float", "min": 0.0, "max": 1.0, "step": 0.01,
        "category": "Pipeline", "scope": "both",
        "label": "Miss: detection confidence",
        "desc": "Confidence gate for miss detection.",
    },
    "pipeline.miss_det_confidence_burst": {
        "type": "float", "min": 0.0, "max": 1.0, "step": 0.01,
        "category": "Pipeline", "scope": "both",
        "label": "Miss: burst confidence",
        "desc": "Looser confidence inside a burst.",
    },
    "pipeline.miss_bbox_area_min": {
        "type": "float", "min": 0.0, "max": 1.0, "step": 0.001,
        "category": "Pipeline", "scope": "both",
        "label": "Miss: min bbox area",
        "desc": "Minimum bbox area as fraction of frame.",
    },
    "pipeline.miss_bbox_area_min_singleton": {
        "type": "float", "min": 0.0, "max": 1.0, "step": 0.001,
        "category": "Pipeline", "scope": "both",
        "label": "Miss: min bbox area (singleton)",
        "desc": "Minimum bbox area for non-burst frames.",
    },
    "pipeline.miss_oof_ratio": {
        "type": "float", "min": 0.0, "max": 1.0, "step": 0.01,
        "category": "Pipeline", "scope": "both",
        "label": "Focus review: subject/background gradient ratio",
        "desc": "Uncalibrated Tenengrad ratio for review candidates; does not establish absolute defocus.",
    },
    "pipeline.miss_classifier_override_conf": {
        "type": "float", "min": 0.0, "max": 1.01, "step": 0.01,
        "category": "Pipeline", "scope": "both",
        "label": "Miss: classifier-override confidence",
        "desc": (
            "If any stored classifier prediction on a photo's detections "
            "is at least this confident, the photo cannot be flagged "
            "no_subject. Set to 1.01 to disable."
        ),
    },
    "pipeline.check_faint_regions": {
        "type": "bool",
        "category": "Pipeline", "scope": "both",
        "label": "Check faint animal regions with iNat21",
        "desc": (
            "When a photo has no subject, check the strongest animal box below the "
            "detector threshold if its confidence is at least 10% and under 20%. Keep it when "
            "iNat21 identifies a bird, mammal, reptile or amphibian at 50% or higher. "
            "Turning this off stops new checks. Previously kept regions remain in the catalog."
        ),
    },
    "pipeline.weak_detection_rescue_enabled": {
        "type": "bool",
        "category": "Pipeline", "scope": "both",
        "label": "Rescue weak detections in sequences",
        "desc": (
            "Classify and group weak animal detections only when strong "
            "detections bracket the same short photo sequence. Cached full-image "
            "predictions can also bridge brief detector dropouts when species "
            "and animal-box positions agree with both surrounding frames."
        ),
    },
    "pipeline.weak_detection_confidence": {
        "type": "float", "min": 0.0, "max": 1.0, "step": 0.01,
        "category": "Pipeline", "scope": "both",
        "label": "Weak-detection confidence",
        "desc": (
            "Lower confidence floor for classifying weak boxes in sequences; "
            "the normal detector threshold is unchanged. A lower-confidence "
            "box can still be grouped when a confident full-image prediction "
            "and nearby matching subjects independently support it."
        ),
    },
    "pipeline.eye_detect_enabled": {
        "type": "bool",
        "category": "Pipeline", "scope": "both",
        "label": "Eye-focus detection enabled",
        "desc": "Enable eye-focus detection.",
    },
    "pipeline.eye_classifier_conf_gate": {
        "type": "float", "min": 0.0, "max": 1.0, "step": 0.01,
        "category": "Pipeline", "scope": "both",
        "label": "Eye: classifier confidence",
        "desc": "Classifier confidence gate for eye-focus.",
    },
    "pipeline.eye_detection_conf_gate": {
        "type": "float", "min": 0.0, "step": 0.01,
        "category": "Pipeline", "scope": "both",
        "label": "Eye: minimum keypoint score",
        "desc": "Minimum raw model score for eye-focus; not a probability. Scores and thresholds may exceed one.",
    },
    "pipeline.eye_window_k": {
        "type": "float", "min": 0.0, "max": 1.0, "step": 0.01,
        "category": "Pipeline", "scope": "both",
        "label": "Eye: window k",
        "desc": "Window size factor for eye-focus measurement.",
    },
    "pipeline.reject_eye_focus": {
        "type": "float", "min": 0.0, "max": 1.0, "step": 0.01,
        "category": "Pipeline", "scope": "both",
        "label": "Relative eye rejection (inactive)",
        "desc": "Legacy setting retained for compatibility; eye percentile cannot establish absolute defocus.",
    },
    "pipeline.burst_time_gap": {
        "type": "float", "min": 0.0, "max": 600.0, "step": 0.5,
        "category": "Pipeline", "scope": "both",
        "label": "Burst: time gap (s)",
        "desc": "Maximum time gap between frames in a burst.",
    },
    "pipeline.burst_embedding_threshold": {
        "type": "float", "min": 0.0, "max": 1.0, "step": 0.01,
        "category": "Pipeline", "scope": "both",
        "label": "Burst: embedding threshold",
        "desc": "Embedding similarity threshold for burst grouping.",
    },
    "pipeline.burst_lambda": {
        "type": "float", "min": 0.0, "max": 1.0, "step": 0.01,
        "category": "Pipeline", "scope": "both",
        "label": "Burst: lambda",
        "desc": "MMR-style diversity weight inside a burst.",
    },
    "pipeline.burst_max_keep": {
        "type": "int", "min": 1, "max": 100,
        "category": "Pipeline", "scope": "both",
        "label": "Burst: max keep",
        "desc": "Maximum frames to keep per burst.",
    },
    "pipeline.encounter_lambda": {
        "type": "float", "min": 0.0, "max": 1.0, "step": 0.01,
        "category": "Pipeline", "scope": "both",
        "label": "Encounter: lambda",
        "desc": "MMR-style diversity weight across an encounter.",
    },
    "pipeline.encounter_max_keep": {
        "type": "int", "min": 1, "max": 100,
        "category": "Pipeline", "scope": "both",
        "label": "Encounter: max keep",
        "desc": "Maximum frames to keep per encounter.",
    },
    "pipeline.w_time": {
        "type": "float", "min": 0.0, "max": 1.0, "step": 0.01,
        "category": "Pipeline", "scope": "both",
        "label": "Diversity weight: time",
        "desc": "Weight of time component in diversity score.",
    },
    "pipeline.w_subj": {
        "type": "float", "min": 0.0, "max": 1.0, "step": 0.01,
        "category": "Pipeline", "scope": "both",
        "label": "Diversity weight: subject",
        "desc": "Weight of subject component in diversity score.",
    },
    "pipeline.w_global": {
        "type": "float", "min": 0.0, "max": 1.0, "step": 0.01,
        "category": "Pipeline", "scope": "both",
        "label": "Diversity weight: global",
        "desc": "Weight of global-embedding component in diversity score.",
    },
    "pipeline.w_species": {
        "type": "float", "min": 0.0, "max": 1.0, "step": 0.01,
        "category": "Pipeline", "scope": "both",
        "label": "Diversity weight: species",
        "desc": "Weight of species component in diversity score.",
    },
    "pipeline.w_meta": {
        "type": "float", "min": 0.0, "max": 1.0, "step": 0.01,
        "category": "Pipeline", "scope": "both",
        "label": "Diversity weight: metadata",
        "desc": "Weight of metadata component in diversity score.",
    },
    "pipeline.tau_enc": {
        # Min is strictly positive: encounters.sim_time divides by tau, so
        # zero would crash scoring with ZeroDivisionError on any finite dt.
        "type": "float", "min": 1.0, "max": 86400.0, "step": 1.0,
        "category": "Pipeline", "scope": "both",
        "label": "Encounter: time constant tau (s)",
        "desc": "Time constant for the sim_time decay between adjacent photos — smaller values make the time signal fall off faster.",
    },
    "pipeline.hard_cut_time": {
        "type": "float", "min": 0.0, "max": 86400.0, "step": 1.0,
        "category": "Pipeline", "scope": "both",
        "label": "Encounter: hard-cut time (s)",
        "desc": "Time gap that always splits an encounter.",
    },
    "pipeline.hard_cut_score": {
        "type": "float", "min": 0.0, "max": 1.0, "step": 0.01,
        "category": "Pipeline", "scope": "both",
        "label": "Encounter: hard-cut score",
        "desc": "Similarity score that always splits an encounter.",
    },
    "pipeline.soft_cut_score": {
        "type": "float", "min": 0.0, "max": 1.0, "step": 0.01,
        "category": "Pipeline", "scope": "both",
        "label": "Encounter: soft-cut score",
        "desc": "Similarity below which encounters are likely to split.",
    },
    "pipeline.species_hard_cut_confidence": {
        "type": "float", "min": 0.0, "max": 1.0, "step": 0.01,
        "category": "Pipeline", "scope": "both",
        "label": "Encounter: species split confidence",
        "desc": "Minimum mean classifier confidence required to split adjacent photos that strongly indicate different species.",
    },
    "pipeline.species_hard_cut_margin": {
        "type": "float", "min": 0.0, "max": 1.0, "step": 0.01,
        "category": "Pipeline", "scope": "both",
        "label": "Encounter: species split margin",
        "desc": "Minimum confidence lead over the runner-up species required for an automatic species boundary.",
    },
    "pipeline.merge_score": {
        "type": "float", "min": 0.0, "max": 1.0, "step": 0.01,
        "category": "Pipeline", "scope": "both",
        "label": "Encounter: merge score",
        "desc": "Similarity above which adjacent encounters merge.",
    },
    "pipeline.merge_max_gap": {
        "type": "float", "min": 0.0, "max": 86400.0, "step": 1.0,
        "category": "Pipeline", "scope": "both",
        "label": "Encounter: merge max gap (s)",
        "desc": "Maximum time gap that still allows a merge.",
    },
    "pipeline.merge_tau": {
        # Min is strictly positive: encounters merge math divides by merge_tau
        # (exp(-gap / merge_tau)), so zero would crash with ZeroDivisionError.
        "type": "float", "min": 1.0, "max": 86400.0, "step": 1.0,
        "category": "Pipeline", "scope": "both",
        "label": "Encounter: merge time constant tau (s)",
        "desc": "Time constant for the merge gap decay — smaller values make the merge signal fall off faster as the gap between segments grows.",
    },
    "pipeline.extract_full_metadata": {
        "type": "bool",
        "category": "Pipeline", "scope": "both",
        "label": "Extract full metadata",
        "desc": "Read full EXIF/XMP during pipeline scan (slower but more complete).",
    },
}


def deep_merge(base, override):
    """Merge override into base recursively so nested dicts are merged, not replaced."""
    result = dict(base)
    for k, v in override.items():
        if k in result and isinstance(result[k], dict) and isinstance(v, dict):
            result[k] = deep_merge(result[k], v)
        else:
            result[k] = v
    return result


# ---------------------------------------------------------------------------
# Dotted-path helpers
# ---------------------------------------------------------------------------


def is_excluded(dotted_key):
    """True if dotted_key is intentionally excluded from SCHEMA coverage."""
    return any(dotted_key == p or dotted_key.startswith(p + ".") for p in EXCLUDED)


def secret_keys():
    """Dotted keys of every secret-typed setting (tokens/API keys).

    Their *values* must never leave the machine in a settings export — the
    export/import endpoints use this list to omit them on the way out and to
    preserve the local values on the way back in.
    """
    return [k for k, spec in SCHEMA.items() if spec.get("type") == "secret"]


def schema_parent_prefixes():
    """Return the set of dotted prefixes that are parents of any SCHEMA key.

    For example, with ``pipeline.w_focus`` and ``ingest.folder_template`` in
    SCHEMA, this returns ``{"pipeline", "ingest"}``. Detects malformed
    imports that replace a schema-backed subtree with a non-object value.
    """
    out = set()
    for k in SCHEMA:
        parts = k.split(".")
        for i in range(1, len(parts)):
            out.add(".".join(parts[:i]))
    return out


def flatten(d, prefix=""):
    """Flatten a nested dict to a single dict keyed by dotted paths."""
    out = {}
    for k, v in d.items():
        path = f"{prefix}.{k}" if prefix else k
        if isinstance(v, dict):
            out.update(flatten(v, path))
        else:
            out[path] = v
    return out


def get_dotted(d, key, default=None):
    """Look up a value at a dotted path. Returns ``default`` if any segment is missing."""
    cur = d
    for part in key.split("."):
        if not isinstance(cur, dict) or part not in cur:
            return default
        cur = cur[part]
    return cur


def set_dotted(d, key, value):
    """Set a value at a dotted path, creating intermediate dicts as needed.

    Replaces non-dict intermediates (so set_dotted({"a": 1}, "a.b", 2) succeeds).
    """
    parts = key.split(".")
    cur = d
    for part in parts[:-1]:
        if part not in cur or not isinstance(cur[part], dict):
            cur[part] = {}
        cur = cur[part]
    cur[parts[-1]] = value


def delete_dotted(d, key):
    """Remove a leaf at a dotted path. Returns True if something was removed."""
    parts = key.split(".")
    cur = d
    for part in parts[:-1]:
        if part not in cur or not isinstance(cur[part], dict):
            return False
        cur = cur[part]
    return cur.pop(parts[-1], None) is not None


# ---------------------------------------------------------------------------
# Validation
# ---------------------------------------------------------------------------


class ValidationError(ValueError):
    """Raised by ``validate_value`` on invalid input."""


_TRUE_STRINGS = ("true", "1", "yes", "on")
_FALSE_STRINGS = ("false", "0", "no", "off", "")


def _coerce(raw, kind):
    if kind == "bool":
        if isinstance(raw, bool):
            return raw
        if isinstance(raw, int | float):
            return bool(raw)
        if isinstance(raw, str):
            low = raw.strip().lower()
            if low in _TRUE_STRINGS:
                return True
            if low in _FALSE_STRINGS:
                return False
        raise ValidationError(f"cannot coerce {raw!r} to bool")
    if kind == "int":
        # bool is a subclass of int in Python, so this check must come before
        # any int(...) call. JSON booleans arriving for a numeric field are a
        # client-side type error; silently converting True → 1 masks bugs.
        if isinstance(raw, bool):
            raise ValidationError(f"cannot coerce {raw!r} to int: bool is not a number")
        # JSON numeric values arrive as float when they have a decimal point.
        # Reject non-integral floats so {"key": 1.9} doesn't silently become 1.
        if isinstance(raw, float):
            if not math.isfinite(raw) or not raw.is_integer():
                raise ValidationError(
                    f"cannot coerce {raw!r} to int: not an integral value"
                )
            return int(raw)
        try:
            if isinstance(raw, str):
                return int(raw.strip())
            return int(raw)
        except (TypeError, ValueError) as e:
            raise ValidationError(f"cannot coerce {raw!r} to int: {e}") from e
    if kind == "float":
        # Same reasoning as int: bool subclasses int and must be rejected
        # before float(True) silently produces 1.0.
        if isinstance(raw, bool):
            raise ValidationError(f"cannot coerce {raw!r} to float: bool is not a number")
        try:
            value = float(raw)
        except (TypeError, ValueError) as e:
            raise ValidationError(f"cannot coerce {raw!r} to float: {e}") from e
        # Reject NaN and ±Inf — bound checks (`< min`, `> max`) skip NaN, so
        # a payload like {"value": "nan"} would otherwise pass validation and
        # poison downstream comparisons.
        if not math.isfinite(value):
            raise ValidationError(f"cannot coerce {raw!r} to float: not a finite number")
        return value
    if kind in ("string", "secret", "path", "enum"):
        if raw is None:
            return ""
        return str(raw)
    if kind == "list_string":
        if not isinstance(raw, list):
            raise ValidationError(f"expected list, got {type(raw).__name__}")
        return [str(x) for x in raw]
    raise ValidationError(f"unknown type kind {kind!r}")


def validate_value(key, raw):
    """Validate ``raw`` against ``SCHEMA[key]``.

    Returns the coerced value. Raises :class:`ValidationError` on any failure
    (unknown key, type mismatch, out-of-range, unknown enum value, etc.).

    Fields with ``nullable: True`` accept ``None`` (and the empty string, as
    the settings UI serializes a null <option> as ``value=""``) and return
    ``None`` — used for enums where "unset" is a meaningful third state
    distinct from any listed choice (e.g. ``pipeline.default_strategy`` where
    null means "import only, no processing").
    """
    if key not in SCHEMA:
        raise ValidationError(f"unknown setting {key!r}")
    spec = SCHEMA[key]
    kind = spec["type"]
    if spec.get("nullable") and (raw is None or raw == ""):
        return None
    value = _coerce(raw, kind)

    if kind in ("int", "float"):
        if "min" in spec and value < spec["min"]:
            raise ValidationError(f"{key} must be >= {spec['min']} (got {value})")
        if "max" in spec and value > spec["max"]:
            raise ValidationError(f"{key} must be <= {spec['max']} (got {value})")

    if kind == "enum" and value not in spec["enum"]:
        raise ValidationError(
            f"{key} must be one of {spec['enum']} (got {value!r})"
        )

    if kind == "list_string" and "items_enum" in spec:
        for item in value:
            if item not in spec["items_enum"]:
                raise ValidationError(
                    f"{key}: item {item!r} not in {spec['items_enum']}"
                )

    return value


_MISSING = object()


def _usable_number(value, kind):
    if isinstance(value, bool):
        return False
    if isinstance(value, int):
        # Python ints are arbitrary precision, so they cannot be NaN or
        # infinity. Calling ``math.isfinite`` on one raises OverflowError
        # once its magnitude exceeds the float range, which would break
        # every reader of a legacy config that stored such a value.
        return True
    if isinstance(value, float):
        if not math.isfinite(value):
            return False
        # A float stored where the schema wants an int (e.g. legacy
        # ``"photos_per_page": 50.5``) would pass to SQLite's ``LIMIT ?``
        # and raise ``IntegrityError: datatype mismatch``. Route the value
        # through ``_coerce`` instead: an integer-valued float becomes an
        # int, and a fractional one falls back to the default.
        return kind != "int"
    return False


def repair_types(config, defaults):
    """Replace numeric and boolean leaves that cannot be read as their type.

    Older write paths stored settings without validating them, so a
    ``config.json`` or a workspace's overrides can hold ``null``, ``"abc"``
    or an object where a number belongs, and every reader doing ``float()``
    or a comparison on it then fails. Each such leaf falls back to its
    value in ``defaults``, or is dropped when ``defaults`` has none (for a
    workspace, dropping it inherits the global value). A numeric string
    such as ``"0.5"`` is converted rather than discarded.

    Only the type is repaired. A number outside the schema's range is left
    alone: that may be a deliberate hand edit, and the write paths already
    refuse new out-of-range values. ``config`` is modified in place and
    returned.
    """
    for key, spec in SCHEMA.items():
        kind = spec["type"]
        if kind not in ("int", "float", "bool"):
            continue
        value = get_dotted(config, key, default=_MISSING)
        if value is _MISSING:
            continue
        if value is None and spec.get("nullable"):
            continue
        if kind == "bool" and isinstance(value, bool):
            continue
        if kind != "bool" and _usable_number(value, kind):
            continue
        try:
            if kind != "bool" and not isinstance(value, (str, int, float)):
                raise ValidationError(f"{key} is not a number")
            repaired = _coerce(value, kind)
        except ValidationError:
            repaired = get_dotted(defaults, key, default=_MISSING)
        if repaired is _MISSING:
            delete_dotted(config, key)
        else:
            set_dotted(config, key, repaired)
    return config
