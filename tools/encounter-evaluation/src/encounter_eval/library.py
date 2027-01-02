"""Read-only capture of live library evidence, with labels in separate records."""

from __future__ import annotations

import contextlib
import gzip
import json
import sqlite3
from collections import Counter, defaultdict
from datetime import UTC, date, datetime
from pathlib import Path

from .common import code_identity, configure_repo, digest, encode, write_json


def normalize(name):
    return " ".join(str(name or "").casefold().split())


class Taxonomy:
    def __init__(self, conn):
        aliases = defaultdict(set)
        self.display = {}
        for row in conn.execute("SELECT id, inat_id, name, common_name, rank FROM taxa"):
            if row["rank"] != "species":
                continue
            key = f"inat:{row['inat_id']}" if row["inat_id"] else f"taxon:{row['id']}"
            self.display[key] = row["common_name"] or row["name"]
            for name in (row["name"], row["common_name"]):
                if name:
                    aliases[normalize(name)].add(key)
        self.by_id = {}
        for row in conn.execute("SELECT id, inat_id FROM taxa WHERE rank = 'species'"):
            self.by_id[row["id"]] = f"inat:{row['inat_id']}" if row["inat_id"] else f"taxon:{row['id']}"
        for row in conn.execute("SELECT name, taxon_id FROM keywords WHERE taxon_id IS NOT NULL"):
            if row["taxon_id"] in self.by_id:
                aliases[normalize(row["name"])].add(self.by_id[row["taxon_id"]])
        self.aliases = {name: next(iter(keys)) for name, keys in aliases.items() if len(keys) == 1}

    def key(self, name, scientific_name=None):
        for candidate in (scientific_name, name):
            if candidate and normalize(candidate) in self.aliases:
                return self.aliases[normalize(candidate)]
        return "name:" + normalize(scientific_name or name)

    def prediction_key(self, name, identity):
        """Translate a production-resolved identity into evaluation taxonomy keys."""
        if identity and identity.startswith("taxon:"):
            return "inat:" + identity.removeprefix("taxon:")
        if identity and identity.startswith("scientific:"):
            return self.key(identity.removeprefix("scientific:"))
        if identity:
            # Keep unresolved names unresolved: keyword aliases cannot upgrade
            # the production resolver's deliberately conservative decision.
            return identity
        return "name:" + normalize(name)


class _MetaReader:
    """The ``db_meta`` read the loader makes through ``db.meta``."""

    def __init__(self, conn):
        self.conn = conn

    def get(self, key):
        row = self.conn.execute("SELECT value FROM db_meta WHERE key = ?", (key,)).fetchone()
        return row[0] if row else None


class FeatureReader:
    """Minimal read interface for the real pipeline loader; no app initialization.

    SQL matches Database's detection helpers. Keywords are hidden BEFORE weak
    rescue and other feature preparation, not merely removed afterward.
    """

    def __init__(self, conn, workspace):
        self.conn = conn
        self.workspace = workspace
        self.catalog_key = workspace

    def require_workspace_id(self):
        return self.workspace

    def _ws_id(self):
        """Support historical feature loaders used in paired comparisons."""
        return self.require_workspace_id()

    @contextlib.contextmanager
    def transaction(self, *, immediate=False, retry_busy=False, join=False):
        """Match ``Database.transaction`` on the read-only connection.

        The production loader stages its connection-local scope tables inside
        ``with db.transaction(join=True):`` to control transaction lifecycle
        on the live Database. ``open_library`` opens this connection with
        ``mode=ro`` and holds a single ``BEGIN``, so the main database stays
        read-only and TEMP writes participate in that open transaction. A
        SAVEPOINT rolls back a failed stage without disturbing the outer
        read, and no commit is needed because nothing writes the main
        database.
        """
        name = f"feature_reader_{id(self)}"
        self.conn.execute(f"SAVEPOINT {name}")
        try:
            yield
        except BaseException:
            with contextlib.suppress(sqlite3.OperationalError):
                self.conn.execute(f"ROLLBACK TO {name}")
                self.conn.execute(f"RELEASE {name}")
            raise
        self.conn.execute(f"RELEASE {name}")

    @property
    def photo_species(self):
        """``db.photo_species`` as the current loader reads it.

        The loader asks ``db.photo_species.get_species_for_photos(...)``; the
        reader answers that one read itself.
        """
        return self

    @property
    def keywords(self):
        """``db.keywords`` as historical loaders read it.

        Loaders before the keyword-repository split asked
        ``db.keywords.get_species_for_photos(...)``, and older ones called the
        ``Database`` wrapper ``get_species_keywords_for_photos``, which stays
        callable on the reader directly.
        """
        return self

    def get_species_for_photos(self, photo_ids, *, include_identities=False):
        return {}

    def get_species_keywords_for_photos(self, photo_ids, *, include_identities=False):
        return self.get_species_for_photos(photo_ids, include_identities=include_identities)

    @property
    def photo_review(self):
        """Read-only, label-blind flag interface required by the production loader."""
        return self

    def culling_flag_states(self, photo_ids):
        """Hide photographer decisions before inference, just like species labels.

        Do not query attribution or history, even when the source catalog has
        them. An empty result makes the loader clear flags and cached approval.
        """
        return {}

    @property
    def meta(self):
        """``db.meta`` as the current loader reads it: ``meta.get(key)``."""
        return _MetaReader(self.conn)

    def get_meta(self, key):
        """Support historical loaders, which called the old ``Database`` wrapper."""
        return self.meta.get(key)

    @property
    def detections(self):
        """``db.detections`` as the current loader reads it.

        ``services.detection_store.get_detections_for_photos`` resolves the
        floor and asks ``db.detections.get_for_photos(...)``; the reader
        answers that one read itself. ``get_detections_for_photos`` stays
        callable on the reader directly for historical loaders, which called
        the old ``Database`` method of that name.
        """
        return self

    def get_for_photos(self, photo_ids, min_conf, detector_model=None, *, include_rejected=False):
        return self.get_detections_for_photos(photo_ids, min_conf, detector_model,
                                              include_rejected=include_rejected)

    def get_detections_for_photos(self, photo_ids, min_conf, detector_model=None, *, include_rejected=False):
        """Retained detections at the floor, as ``detection_store.get_detections_for_photos`` reads them.

        A region the reviewer rejected as background (``subject_verdict``
        set) is not retained anywhere in production, so it must not set a
        photo's detection box, rescue a weak detection or carry its
        predictions into the evidence here either. A region the reviewer
        kept (``kept_subject``) is retained even below the floor.
        ``include_rejected`` mirrors the production repository read.
        """
        from repositories.retained_regions import retained_region_sql

        result = defaultdict(list)
        ids = list(dict.fromkeys(photo_ids))
        for start in range(0, len(ids), 400):
            chunk = ids[start:start + 400]
            sql = (f"SELECT * FROM detections WHERE photo_id IN ({','.join('?' for _ in chunk)})"
                   f" AND {retained_region_sql(include_rejected=include_rejected)}")
            params = [*chunk, min_conf]
            if detector_model is not None:
                sql += " AND detector_model = ?"
                params.append(detector_model)
            from repositories.subject_order import primary_order_sql
            for r in self.conn.execute(sql + " ORDER BY photo_id, " + primary_order_sql(), params):
                result[r["photo_id"]].append({
                    "id": r["id"], "x": r["box_x"], "y": r["box_y"], "w": r["box_w"], "h": r["box_h"],
                    "confidence": r["detector_confidence"], "category": r["category"],
                    "detector_model": r["detector_model"], "kept_subject": r["kept_subject"],
                })
        return result

    @property
    def pipeline_features(self):
        """Current loader reads and connection-local TEMP scopes on this reader.

        The repository never writes catalog tables or reads species keywords;
        the reader's empty keyword method still hides evaluation labels.
        ``open_library`` keeps the main database read-only and holds the read
        transaction, so staging TEMP scopes does not commit that snapshot.
        """
        from repositories.pipeline_features import PipelineFeaturesRepository

        return PipelineFeaturesRepository(self.conn)

    @property
    def model_runs(self):
        """``db.model_runs`` as the current loader reads it.

        The loader asks ``db.model_runs.get_detector_run_photo_ids(...)``; the
        reader answers that read itself. ``get_detector_run_photo_ids``
        stays callable on the reader directly for historical loaders, which
        called the old ``Database`` wrapper of that name. The loader's
        ``pinned_detector_photo_ids`` read goes to the real repository.
        """
        return self

    def pinned_detector_photo_ids(self, photo_ids, detector_model):
        """Photos whose detector output a reviewer accepted or rejected.

        The production query, so a session's analysis readiness matches the
        app's. It reads that a review exists, never the species it names.
        """
        from repositories.model_runs import ModelRunsRepository
        from repositories.prediction_review import AUTO_MATCH_REVIEW_MARKER

        return ModelRunsRepository(
            self.conn, auto_match_review_marker=AUTO_MATCH_REVIEW_MARKER,
        ).pinned_detector_photo_ids(photo_ids, detector_model)

    @property
    def taxa(self):
        """``db.taxa`` as ``species_identity.SpeciesResolver`` reads it."""
        from repositories.taxa import TaxaRepository

        return TaxaRepository(self.conn)

    def get_detector_run_photo_ids(self, detector_model, *, photo_ids=None):
        # Evaluation always loads explicit session IDs. The production loader
        # stages this scope before requesting detector completion evidence, and
        # names its photos; historical loaders name none.
        rows = self.conn.execute(
            """SELECT dr.photo_id FROM detector_runs dr WHERE dr.detector_model = ?
            AND dr.photo_id IN (SELECT id FROM pipeline_scope_ids)
            AND (dr.box_count = 0 OR EXISTS (SELECT 1 FROM detections d
                WHERE d.photo_id = dr.photo_id AND d.detector_model = dr.detector_model))""",
            (detector_model,),
        )
        found = {r[0] for r in rows}
        return found if photo_ids is None else found & set(photo_ids)


def timestamp(value):
    try:
        dt = datetime.fromisoformat(value)
        return dt.replace(tzinfo=UTC) if dt.tzinfo is None else dt.astimezone(UTC)
    except (ValueError, TypeError):
        return None


def split_for(key, seed):
    bucket = int(digest([seed, key])[:8], 16) % 100
    return "train" if bucket < 60 else "development" if bucket < 80 else "test"


def plan_sessions(rows, seed, gap_seconds=1800):
    """Same capture day across folders stays together; exact hashes also link days.

    No gold labels influence ordering, split membership, or gap decisions.
    Unhashed near-duplicates with different capture dates require manual audit.
    """
    parent = {}

    def find(key):
        parent.setdefault(key, key)
        while parent[key] != key:
            parent[key] = parent[parent[key]]
            key = parent[key]
        return key

    def join(a, b):
        a, b = find(a), find(b)
        parent[max(a, b)] = min(a, b)

    hashes = {}
    streams = defaultdict(list)
    for row in rows:
        dt = timestamp(row["timestamp"])
        day = dt.date().isoformat() if dt else "undated:" + row["folder_path"]
        row["day"] = day
        find(day)
        if row.get("file_hash"):
            prior = hashes.setdefault(row["file_hash"], day)
            join(day, prior)
        streams[(row["folder_id"], day)].append(row)
    sessions = []
    for (_folder, _day), photos in sorted(streams.items()):
        photos.sort(key=lambda p: (timestamp(p["timestamp"]) or datetime.max.replace(tzinfo=UTC),
                                   p["filename"], p["id"]))
        chunks = [[]]
        for photo in photos:
            if chunks[-1]:
                previous = timestamp(chunks[-1][-1]["timestamp"])
                current = timestamp(photo["timestamp"])
                if previous and current and (current - previous).total_seconds() > gap_seconds:
                    chunks.append([])
            chunks[-1].append(photo)
        for chunk in chunks:
            first = chunk[0]
            partition_key = find(first["day"])
            sessions.append({
                "id": digest([first["folder_path"], first["day"], first["filename"]])[:24],
                "partition_key": partition_key, "partition": split_for(partition_key, seed),
                "photos": chunk,
            })
    return sorted(sessions, key=lambda s: (s["partition_key"], s["id"]))


def open_library(path):
    # mode=ro prevents main-database writes while allowing connection-local TEMP
    # scopes required by load_photo_features. Never use immutable=1 on a live WAL.
    conn = sqlite3.connect(Path(path).expanduser().resolve().as_uri() + "?mode=ro", uri=True, timeout=5)
    conn.row_factory = sqlite3.Row
    # Historical feature loaders do not have or call this SQL function.
    with contextlib.suppress(ImportError):
        from focus_point import focus_area_json

        conn.create_function("vireo_focus_area", 1, focus_area_json, deterministic=True)
    conn.execute("BEGIN")
    # Legacy evaluation snapshots and current catalog exports share the
    # same read-only inventory queries. Never change the source catalog.
    if conn.execute("PRAGMA main.table_info(catalog_settings)").fetchone():
        conn.execute("CREATE TEMP VIEW workspaces AS SELECT * FROM main.catalog_settings")
    # New production loaders use source identities, and the detection floor
    # requires a NULL ``subject_verdict`` (a region the reviewer rejected as
    # background). Overlay legacy tables with connection-local views rather
    # than migrating the photographer's library: a catalog that predates the
    # verdict column has no rejected regions, so NULL retains every box.
    # A detector run with a NULL ``blank_frame`` has not been measured, which
    # is what every run in a catalog without that column is.
    for table, optional in {
        "predictions": ("source_taxon_id",),
        "prediction_review": ("individual",),
        "keywords": ("source_taxon_id",),
        # A catalog without ``segmentation_miss`` never saved a no-subject
        # answer, so NULL leaves every mask eligible as before.
        "photos": ("companion_path", "active_mask_variant", "quality_input_recipe", "exif_data",
                   "file_size", "file_mtime", "segmentation_miss"),
        "detector_runs": ("input_fingerprint", "blank_frame"),
        "detections": ("subject_verdict", "kept_subject", "runtime_fingerprint", "frame_id"),
        "classifier_match_scores": ("score_kind", "background_score"),
        # A catalog whose masks carry no size gives NULL, which the loader
        # reads as a mask that is not empty.
        "photo_masks": ("subject_size",),
    }.items():
        columns = {r["name"] for r in conn.execute(f"PRAGMA main.table_info({table})")}
        missing = [column for column in optional if column not in columns]
        if columns and missing:
            projection = ", ".join(
                "0 AS kept_subject" if column == "kept_subject" else f"NULL AS {column}"
                for column in missing
            )
            # Subject ordering breaks ties between score runs by their real
            # rowid. Views otherwise expose NULL for that implicit column.
            rowid = "rowid AS rowid, " if table == "classifier_match_scores" else ""
            conn.execute(f"CREATE TEMP VIEW {table} AS SELECT {rowid}*, {projection} FROM main.{table}")
    # Subject analysis was added after older evaluation catalogs were captured.
    # Empty TEMP views preserve their confidence ordering and absent suggestions,
    # while current catalogs retain their real analysis and manual choices.
    for table, columns in {
        "detection_subjects": ("detection_id", "crop", "quality_score", "exposure_ev"),
        "photo_subject_choices": ("photo_id", "detection_id"),
        "prediction_review": ("prediction_id", "workspace_id", "status", "individual"),
        "detection_evidence_reviews": ("detection_id", "decision"),
        "photo_subject_state": ("photo_id", "detection_id", "min_conf", "detector_model", "refresh_pending"),
        "subject_focus": ("detection_id", "af", "sharp", "continuity"),
        "subject_candidates": ("detection_id", "promoted", "detector_category", "classifier_model"),
        "workspace_photos": ("workspace_id", "photo_id"),
        "classifier_match_scores": ("rowid", "detection_id", "score_kind", "max_match_score",
                                    "background_score", "run_at"),
        "photo_masks": ("photo_id", "variant", "path", "detector_model",
                        "prompt_x", "prompt_y", "prompt_w", "prompt_h", "subject_size"),
    }.items():
        if not conn.execute(f"PRAGMA main.table_info({table})").fetchone():
            projection = ", ".join(f"NULL AS {column}" for column in columns)
            conn.execute(f"CREATE TEMP VIEW {table} AS SELECT {projection} WHERE 0")
    # Evaluation must never use confirmed identifications to decide which
    # detections survived. Mask the catalog view even in a current library.
    conn.execute("CREATE TEMP VIEW identified_regions AS SELECT NULL AS detection_id WHERE 0")
    # Legacy catalogs predate photo-specific grants. Mirror their folder-only
    # membership in a connection-local view; never migrate the source library.
    if not conn.execute("PRAGMA main.table_info(photo_workspace_visibility)").fetchone():
        grants = ""
        if conn.execute("PRAGMA main.table_info(workspace_photos)").fetchone():
            grants = (" UNION SELECT p.id, p.folder_id, wp.workspace_id FROM main.photos p"
                      " JOIN main.workspace_photos wp ON wp.photo_id = p.id")
        conn.execute("CREATE TEMP VIEW photo_workspace_visibility AS "
                     "SELECT p.id AS photo_id, p.folder_id, wf.workspace_id FROM main.photos p "
                     "JOIN main.workspace_folders wf ON wf.folder_id = p.folder_id" + grants)
    return conn


def _raw_evidence(reader, taxonomy):
    from repositories.retained_regions import retained_region_sql
    from species_identity import SpeciesResolver

    conn = reader.conn
    resolver = SpeciesResolver(db=reader)
    # Retain low-confidence boxes for evaluation. A rejected box or a likely
    # detail of another subject must not cast a second vote for a species.
    subjects = {}
    for row in conn.execute(f"""SELECT d.* FROM detections d JOIN pipeline_scope_ids s ON s.id = d.photo_id
                             WHERE {retained_region_sql("d", floor="0")} ORDER BY d.id"""):
        d = dict(row)
        d["sources"] = {}
        subjects[d["id"]] = d
    runs = {}
    for row in conn.execute("""SELECT cr.* FROM classifier_runs cr JOIN detections d ON d.id = cr.detection_id
                            JOIN pipeline_scope_ids s ON s.id = d.photo_id WHERE d.subject_verdict IS NULL"""):
        runs[(row["detection_id"], row["classifier_model"], row["labels_fingerprint"])] = dict(row)
    # Same most-recent fingerprint policy as production; retain every candidate
    # per detection/source instead of capping across otherwise distinct models.
    sql = """SELECT pr.* FROM predictions pr JOIN detections d ON d.id = pr.detection_id
        JOIN pipeline_scope_ids s ON s.id = d.photo_id
        WHERE d.subject_verdict IS NULL
        AND pr.labels_fingerprint = (SELECT pr2.labels_fingerprint FROM predictions pr2
            WHERE pr2.detection_id = pr.detection_id AND pr2.classifier_model = pr.classifier_model
            ORDER BY pr2.created_at DESC, pr2.id DESC LIMIT 1)
        ORDER BY pr.detection_id, pr.classifier_model, pr.confidence DESC, pr.id"""
    for row in conn.execute(sql):
        r = dict(row)
        if not r["species"] or r["detection_id"] not in subjects:
            continue
        source = subjects[r["detection_id"]]["sources"].setdefault(r["classifier_model"], {
            "model": r["classifier_model"], "labels_fingerprint": r["labels_fingerprint"],
            "mode": "exclusive", "mode_assumption": True, "predictions": [],
            "run": runs.get((r["detection_id"], r["classifier_model"], r["labels_fingerprint"])),
        })
        identity = resolver.prediction(r)
        taxon = taxonomy.prediction_key(identity.display_name, identity.key)
        source["predictions"].append({"taxon": taxon,
                                      "name": r["species"], "score": r["confidence"]})
    by_photo = defaultdict(list)
    for subject in subjects.values():
        subject["sources"] = list(subject["sources"].values())
        by_photo[subject["photo_id"]].append(subject)
    return by_photo



def inference_features(photo, taxonomy, evidence=()):
    """Serialize only inference inputs; never carry labels into experiments."""
    allowed = {"id", "folder_id", "filename", "timestamp", "latitude", "longitude", "focal_length",
               "burst_id", "dino_subject_embedding", "dino_global_embedding", "species_top5",
               "subjects", "top_species_by_model", "detection_box", "detection_conf", "subject_absent", "subject_present",
               "subject_uncertain", "weak_detection_context", "isolated_species_context", "grouping_species_top5"}
    result = {k: v for k, v in photo.items() if k in allowed}
    captured = timestamp(photo['timestamp'])
    result['timestamp'] = captured.isoformat() if captured else None
    result['evidence'] = list(evidence)
    result['species_keys'] = {}
    for entry in photo['species_top5']:
        identity = entry[3] if len(entry) > 3 else None
        result['species_keys'][identity or entry[0]] = taxonomy.prediction_key(entry[0], identity)
    return result

def prepare(db_path, output, *, workspace=None, seed=42, max_sessions=None,
            complete_folders=(), label_source="all", config=None, split_registry=None, repo=None, review_labels=None, capture_date=None,
            included_partitions=None, feature_loader=None):
    """Materialize a consistent comparison, then close the live DB before trials."""
    source_identity = code_identity(configure_repo(repo))
    if capture_date is not None:
        capture_date = date.fromisoformat(capture_date).isoformat()

    from config import DEFAULTS
    from encounters import DEFAULTS as GROUP_DEFAULTS
    from pipeline import load_photo_features

    loader = feature_loader or load_photo_features
    if included_partitions is not None:
        included_partitions = set(included_partitions)
        if not included_partitions or not included_partitions <= {'train', 'development', 'test'}:
            raise ValueError('Choose valid nonempty included partitions')

    cfg = {"detector_confidence": DEFAULTS["detector_confidence"],
           "classification_threshold": DEFAULTS["classification_threshold"],
           "pipeline": dict(DEFAULTS.get("pipeline", {}))}
    if config:
        unknown = set(config) - {"detector_confidence", "classification_threshold", "pipeline"}
        if unknown:
            raise ValueError(f"Unsupported config keys: {sorted(unknown)}")
        cfg.update({k: v for k, v in config.items() if k != "pipeline"})
        cfg["pipeline"].update(config.get("pipeline", {}))
    # No embedding variant filter by default: the real grouping implementation
    # tolerates mixed shapes. A supplied variant can explicitly constrain inputs.
    if not (config or {}).get("pipeline", {}).get("dinov2_variant"):
        cfg["pipeline"].pop("dinov2_variant", None)
    grouping = {**GROUP_DEFAULTS, **{k: v for k, v in cfg["pipeline"].items() if k in GROUP_DEFAULTS}}
    output = Path(output)
    (output / "inputs").mkdir(parents=True, exist_ok=True)
    conn = open_library(db_path)
    try:
        workspaces = [dict(r) for r in conn.execute("SELECT id, name FROM workspaces ORDER BY id")]
        if workspace is None:
            if len(workspaces) != 1:
                choices = ", ".join(f"{w['id']}: {w['name']}" for w in workspaces)
                raise ValueError(f"Choose --workspace explicitly ({choices})")
            workspace = workspaces[0]["id"]
        if workspace not in {w["id"] for w in workspaces}:
            raise ValueError(f"Unknown workspace {workspace}")
        namespace = digest([str(Path(db_path).expanduser().resolve()), workspace])[:16]
        registry_path = (Path(split_registry) if split_registry else
                         output.parent / f"split-membership-{namespace}.json")
        registry = json.loads(registry_path.read_text()) if registry_path.exists() else {"seed": seed, "days": {}}
        if registry["seed"] != seed:
            raise ValueError("Split registry uses a different seed; reuse that seed or choose a separate registry")
        rows = [dict(r) for r in conn.execute("""SELECT p.id, p.folder_id, p.filename, p.timestamp,
            p.file_hash, p.thumb_path, f.path AS folder_path FROM photos p
            JOIN folders f ON f.id = p.folder_id JOIN photo_workspace_visibility wf ON wf.photo_id = p.id
            WHERE wf.workspace_id = ? ORDER BY p.id""", (workspace,))]
        unknown_folders = set(complete_folders) - {r["folder_id"] for r in rows}
        if unknown_folders:
            raise ValueError(f"Complete-label folders not found in selected workspace: {sorted(unknown_folders)}")
        taxonomy = Taxonomy(conn)
        labels = defaultdict(lambda: {"taxa": set(), "sources": set()})
        for r in conn.execute("""SELECT pk.photo_id, pk.source, k.name, k.taxon_id, k.source_taxon_id FROM photo_keywords pk
            JOIN keywords k ON k.id = pk.keyword_id LEFT JOIN taxa t ON t.id = k.taxon_id
            JOIN photos p ON p.id = pk.photo_id JOIN photo_workspace_visibility wf ON wf.photo_id = p.id
            WHERE wf.workspace_id = ? AND (k.is_species = 1 OR k.type = 'taxonomy')
            AND (t.rank = 'species' OR t.rank IS NULL)""", (workspace,)):
            if label_source == "manual" and r["source"] != "manual":
                continue
            key = f"inat:{r['source_taxon_id']}" if r["source_taxon_id"] else taxonomy.by_id.get(r["taxon_id"], taxonomy.key(r["name"]))
            labels[r["photo_id"]]["taxa"].add(key)
            labels[r["photo_id"]]["sources"].add(r["source"] or "unknown")
        sessions = plan_sessions(rows, seed)
        # Preserve existing split membership as data grows. A newly discovered
        # duplicate linking previous partitions is quarantined, never reassigned.
        linked_days = defaultdict(set)
        for session in sessions:
            linked_days[session["partition_key"]].update(p["day"] for p in session["photos"])
        conflicts = set()
        for key, days in linked_days.items():
            prior = {registry["days"][d] for d in days if d in registry["days"]}
            partition = next(iter(prior)) if len(prior) == 1 else split_for(key, seed)
            if len(prior) > 1 or "quarantined" in prior:
                conflicts.add(key)
                partition = "quarantined"
            for day in days:
                registry["days"][day] = partition
        for session in sessions:
            session["partition"] = registry["days"][session["photos"][0]["day"]]
        reviewed = {}
        if review_labels:
            from .review import load_review_labels

            reviewed = load_review_labels(review_labels, db_path, workspace, rows)
            photo_partitions = {p["id"]: s["partition"] for s in sessions for p in s["photos"]}
            for pid, answer in reviewed.items():
                if photo_partitions[pid] != answer["review_partition"]:
                    raise ValueError(f"Reviewed photo {pid} changed partition; reconcile the split registry first")
                labels[pid] = answer
        eligible = [s for s in sessions if any(p["id"] in labels for p in s["photos"])
                    and s["partition"] != "quarantined"]
        # Limits select whole sessions by a seeded hash, never by label outcome.
        eligible.sort(key=lambda s: digest([seed, s["id"]]))
        if capture_date:
            eligible = [s for s in eligible if s['photos'][0]['day'] == capture_date]
        if included_partitions is not None:
            eligible = [s for s in eligible if s['partition'] in included_partitions]
        selected = eligible[:max_sessions] if max_sessions is not None else eligible
        inventory = {"workspace_photos": len(rows), "tagged_photos": len(labels),
                     "total_sessions": len(sessions), "eligible_sessions": len(eligible),
                     "selected_sessions": len(selected), "quarantined_day_clusters": len(conflicts)}
        entries = []
        counts = Counter()
        reader = FeatureReader(conn, workspace)
        for i, session in enumerate(selected):
            metadata = {p["id"]: p for p in session["photos"]}
            photos = loader(reader, config=cfg, photo_ids=list(metadata), effective_config=cfg)
            order = {pid: index for index, pid in enumerate(metadata)}
            photos.sort(key=lambda p: order[p["id"]])
            raw = _raw_evidence(reader, taxonomy)
            photos = [inference_features(photo, taxonomy, raw.get(photo['id'], [])) for photo in photos]
            answers, presentation = {}, {}
            for photo in photos:
                pid = photo["id"]
                meta = metadata[pid]
                presentation[str(pid)] = {"filename": meta["filename"], "folder": meta["folder_path"],
                                           "thumbnail": meta["thumb_path"], "file_hash": meta["file_hash"]}
                if pid in labels:
                    label = labels[pid]
                    answers[str(pid)] = {"taxa": sorted(label["taxa"]), "sources": sorted(label["sources"]),
                                         "complete": label.get("complete", meta["folder_id"] in complete_folders)}
                    counts["labeled_photos"] += 1
                    counts["manual_only_label_photos"] += label["sources"] == {"manual"}
                    counts["unknown_or_mixed_provenance_photos"] += label["sources"] != {"manual"}
                    counts["multiple_species_label_photos"] += len(label["taxa"]) > 1
                    counts["complete_roster_photos"] += answers[str(pid)]["complete"]
                    counts["labeled_photos_with_predictions"] += any(d["sources"] for d in raw.get(pid, []))
                counts["photos"] += 1
                counts["photos_with_predictions"] += any(d["sources"] for d in raw.get(pid, []))
            bundle = {"photos": photos, "answers": answers, "presentation": presentation}
            content = encode(bundle)
            name = f"inputs/{session['id']}.json.gz"
            with gzip.GzipFile(filename=str(output / name), mode="wb", mtime=0) as handle:
                handle.write(content.encode())
            entries.append({"id": session["id"], "partition": session["partition"], "path": name,
                            "digest": digest(bundle), "photo_count": len(photos), "label_count": len(answers)})
            if (i + 1) % 10 == 0:
                print(f"Prepared {i + 1}/{len(selected)} sessions", flush=True)
        manifest = {"format_version": 1, "created_at": datetime.now(UTC).isoformat(), "code": source_identity,
                    "workspace": workspace, "source_library": str(Path(db_path).expanduser().resolve()),
                    "seed": seed, "config": cfg, "grouping_config": grouping,
                    "label_source": label_source, "complete_folders": sorted(complete_folders),
                    "capture_date": capture_date,
                    "included_partitions": sorted(included_partitions) if included_partitions else None,
                    "review_labels": str(Path(review_labels).resolve()) if review_labels else None,
                    "reviewed_photo_count": len(reviewed),
                    "inventory": {**inventory, **dict(counts)}, "sessions": entries,
                    "taxonomy_display": taxonomy.display, "split_registry_digest": digest(registry),
                    "split_registry_path": str(registry_path.resolve()),
                    "data_digest": digest([entries, cfg, label_source, sorted(complete_folders)]),
                    "limitations": ["Labels are positive-only unless folder completeness is explicitly declared.",
                        "Exclusive classifier mode is assumed; custom multi-label sources need an adapter.",
                        "Latest stored source results may be stale or use label lists chosen after the shoot.",
                        "Cross-date near-duplicates without matching file hashes require split audit.",
                        "Capture streams use folders; multiple cameras in one folder are not separated."]}
    finally:
        conn.rollback()
        conn.close()
    registry_path.parent.mkdir(parents=True, exist_ok=True)
    write_json(registry_path, registry)
    write_json(output / "manifest.json", manifest)
    return manifest


def read_bundle(output, entry):
    with gzip.open(Path(output) / entry["path"], "rt", encoding="utf-8") as handle:
        bundle = json.load(handle)
    if digest(bundle) != entry["digest"]:
        raise ValueError(f"Input changed or corrupted: {entry['path']}")
    return bundle
