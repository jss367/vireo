"""Fold earlier photo sets into one catalog in the schema transaction.

The original membership sets are read-only operands for saved rules and
published sites. They never grant access to a file outside the library.
"""
from __future__ import annotations

import json
import sqlite3
import time
from typing import Any

from keyword_normalization import keyword_match_key

# Only caches, duplicate keys and archived settings are ever removed. Keep
# every photo, analysis result, edit, pending change and import review by ID.
MERGE_KEYS = {
    "workspace_folders": ("folder_id",),
    "workspace_photos": ("photo_id",),
    "workspace_sync_only_photos": ("photo_id",),
    "workspace_folder_removals": ("folder_id",),
    "prediction_review": ("prediction_id",),
    "photo_color_labels": ("photo_id",),
    "detection_evidence_reviews": ("detection_id",),
    "photo_preferences": ("purpose", "species"),
    "location_picks": ("detection_id",),
    "audit_runs": ("check_name",),
}
# SQLite prepares cascades even when the table is empty. Assert that
# all durable rows have moved before removing any obsolete parent.
_REKEYED = ("local_workspaces", "local_workspace_folders", "collections", "pending_changes",
            "edit_history", "new_image_snapshots", "import_reviews")
_CHILDREN = ("library_reviews", "edit_history_items", "edit_history_payloads", "flag_attribution_history",
             "new_image_snapshot_files", "archive_items", "import_review_members", "import_review_reports",
             "import_review_journal", "library_review_members", "import_review_events", "import_review_checks")
_CACHES = ("highlight_rankings", "highlight_ranking_sections", "highlight_ranking_photos",
           "highlight_ranking_dirty_photos", "highlight_ranking_dirty_species", "highlight_ranking_dirty_comparisons")
ARCHIVED = {
    **dict.fromkeys((*_REKEYED, "archive_plans", *_CHILDREN), "Empty cascade after verifying ownership transfer"),
    **dict.fromkeys(_CACHES, "Rankings computed for superseded subsets must be recalculated"),
    "pending_changes": "Archive previous queue entries before folding opposing sidecar writes",
    "catalog_settings": "Settings and tab layouts retained by origin",
    "library_previous_sites": "Respect explicitly cleared website destinations",
    "videos": "Duplicate paths archived with all versions and sightings",
    "video_sightings": "Duplicate sightings retained with their source versions",
    **dict.fromkeys(MERGE_KEYS, "Union of grants or archived versions sharing the same catalog key"),
}


def remember_previous_sites(conn: sqlite3.Connection) -> None:
    """Capture old destinations, including overlapping site roots and explicit clears."""

    tables = {row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    if not {"catalog_settings", "db_meta", "job_history"} <= tables:
        return
    if "ui_state" not in {r[1] for r in conn.execute("PRAGMA table_info(catalog_settings)")}:
        return
    for owner, raw in conn.execute("SELECT id,ui_state FROM catalog_settings"):
        try:
            state = json.loads(raw or "{}")
            if isinstance(state, str):
                state = json.loads(state)
        except (TypeError, ValueError):
            state = {}
        destination = state.get("website_destination") if isinstance(state, dict) else None
        if destination == "":
            conn.execute("DELETE FROM library_previous_sites WHERE origin=?", (owner,))
            continue
        last = conn.execute("""
            SELECT config FROM job_history WHERE workspace_id=? AND type='publish-site'
                AND CASE WHEN json_valid(config) THEN json_type(config,'$.destination') END='text'
                AND (? IS NULL OR json_extract(config,'$.destination')=?)
            ORDER BY started_at DESC, rowid DESC LIMIT 1
        """, (owner, destination, destination)).fetchone()
        options = json.loads(last[0]) if last else {}
        destination = destination or options.get("destination")
        if isinstance(destination, str) and destination:
            conn.execute("INSERT OR REPLACE INTO library_previous_sites VALUES (?,?,?)",
                         (owner, destination, json.dumps(options)))


def create_origin_tables(conn: sqlite3.Connection) -> None:
    conn.execute("""CREATE TABLE IF NOT EXISTS library_origins (
        id INTEGER PRIMARY KEY, name TEXT NOT NULL, settings TEXT NOT NULL
    )""")
    conn.execute("""CREATE TABLE IF NOT EXISTS library_origin_members (
        origin INTEGER REFERENCES library_origins(id), photo_id INTEGER REFERENCES photos(id) ON DELETE CASCADE,
        PRIMARY KEY(origin,photo_id)
    ) WITHOUT ROWID""")
    conn.execute("""CREATE TABLE IF NOT EXISTS library_history (
        kind TEXT NOT NULL, original_id INTEGER NOT NULL, origin INTEGER NOT NULL, record TEXT NOT NULL,
        PRIMARY KEY(kind,original_id,origin)
    )""")
    conn.execute("""CREATE TABLE IF NOT EXISTS library_conflicts (
        kind TEXT NOT NULL, item TEXT NOT NULL, alternatives TEXT NOT NULL, resolved INTEGER,
        PRIMARY KEY(kind,item)
    )""")


def _rewrite(value: Any) -> Any:
    if isinstance(value, list):
        return [_rewrite(v) for v in value]
    if not isinstance(value, dict):
        return value
    obj = {key: _rewrite(v) for key, v in value.items()}
    if obj.get("kind") == "workspace":
        obj["kind"] = "imported"
    if "workspace_id" in obj and "field" in obj:
        obj["workspace_id"] = None
    if "collection_id" in obj and "workspace" in obj:
        obj.pop("workspace")
    return obj


def _sources(conn: sqlite3.Connection, records: list[dict[str, Any]]) -> None:
    for record in records:
        origin = record["id"]
        conn.execute("INSERT INTO library_origins VALUES (?,?,?)", (origin, record["name"], json.dumps(record)))
        conn.execute("""INSERT INTO library_origin_members SELECT ?,photo_id
            FROM photo_workspace_visibility WHERE workspace_id=?""", (origin, origin))
        if not conn.execute("SELECT 1 FROM library_origin_members WHERE origin=?", (origin,)).fetchone():
            continue
        previous = conn.execute("SELECT outcome FROM library_transition WHERE workspace_id=?", (origin,)).fetchone()
        if previous and previous[0] not in ("pending", "empty"):
            continue
        if record["name"] == "Default" and len(records) == 1 and not record["pinned_at"]:
            continue
        name = record["name"]
        suffix = 1
        while conn.execute("SELECT 1 FROM library_views WHERE name=? COLLATE NOCASE", (name,)).fetchone():
            suffix += 1
            name = f"{record['name']} ({suffix})"
        definition = json.dumps({"version": 1, "source": {"kind": "library"}})
        pin = None
        if record['pinned_at']:
            pin = conn.execute("SELECT coalesce(max(pin_order),0)+1 FROM library_views").fetchone()[0]
        now = time.time()
        key = conn.execute("""INSERT INTO library_views
            (name,definition,created,updated,pin_order,group_name,snapshot)
            VALUES (?,?,?,?,?,'Imported views',1)""", (name, definition, now, now, pin)).lastrowid
        conn.execute("INSERT INTO library_snapshot_members SELECT ?,photo_id FROM library_origin_members WHERE origin=?",
                     (key, origin))
    for table, column in (("library_views", "definition"), ("library_sites", "source")):
        for rowid, data in conn.execute(f"SELECT rowid,{column} FROM {table}").fetchall():
            before = json.loads(data)
            after = _rewrite(before)
            if before != after:
                conn.execute(f"UPDATE {table} SET {column}=? WHERE rowid=?", (json.dumps(after), rowid))
    conn.execute("UPDATE library_manifests SET consumed=1")


def _rekey_rules(value: Any, catalog: int) -> Any:
    """Point navigation rules (dates, species, places, folders) at the catalog.

    They carry the key of the set they were built in, and collections only
    evaluate them when it matches the current catalog.
    """
    if isinstance(value, list):
        return [_rekey_rules(v, catalog) for v in value]
    if not isinstance(value, dict):
        return value
    obj = {key: _rekey_rules(v, catalog) for key, v in value.items()}
    if "workspace_id" in obj and "field" in obj:
        obj["workspace_id"] = catalog
    return obj


def _collection_references(value: Any, found: set[Any]) -> set[Any]:
    if isinstance(value, list):
        for v in value:
            _collection_references(v, found)
    elif isinstance(value, dict):
        if "collection_id" in value:
            found.add(value["collection_id"])
        for v in value.values():
            _collection_references(v, found)
    return found


def _referenced_collections(conn: sqlite3.Connection) -> set[Any]:
    tables = {row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    found: set[Any] = set()
    if "library_reviews" in tables:
        found.update(r[0] for r in conn.execute("SELECT collection_id FROM library_reviews"))
    for table, column in (("library_views", "definition"), ("library_sites", "source")):
        if table in tables:
            for (data,) in conn.execute(f"SELECT {column} FROM {table}"):
                try:
                    _collection_references(json.loads(data or "null"), found)
                except ValueError:
                    continue
    return found


def _collections(conn: sqlite3.Connection, catalog: int) -> None:
    from repositories.collections import DEFAULT_COLLECTIONS

    defaults = {name: rules for name, rules in DEFAULT_COLLECTIONS}
    referenced = _referenced_collections(conn)
    for key, origin, name, raw, visual in conn.execute(
            "SELECT id,workspace_id,name,rules,visual_json FROM collections WHERE workspace_id IS NOT NULL").fetchall():
        rules = _rekey_rules(json.loads(raw or "[]"), catalog)
        if name in defaults and rules == defaults[name]:
            # An unmodified default is catalog-wide and live, not a history
            # of one set. Keep the surviving copy unrestricted so it includes
            # later imports, and drop the duplicates the other sets carried.
            # A visual filter is a customization, so such a copy keeps its
            # history like any other collection.
            if origin == catalog:
                continue
            if key not in referenced and visual is None:
                conn.execute("DELETE FROM collections WHERE id=?", (key,))
                continue
        if isinstance(rules, list) and len(rules) == 1 and rules[0].get("field") == "photo_ids":
            ids = rules[0]["value"]
            # Keep the order and the import provenance of explicit lists.
            allowed = {r[0] for r in conn.execute("""SELECT value FROM json_each(?) j
                JOIN library_origin_members m ON j.value=m.photo_id WHERE m.origin=?""", (json.dumps(ids), origin))}
            rules[0]["value"] = [n for n in ids if n in allowed]
        else:
            group = {"mode": "all", "rules": rules} if isinstance(rules, list) else rules
            rules = [group, {"field": "imported_set", "value": origin}]
        conn.execute("UPDATE collections SET rules=?,workspace_id=? WHERE id=?", (json.dumps(rules), catalog, key))


def _archive(conn: sqlite3.Connection, table: str) -> None:
    columns = [r[1] for r in conn.execute(f"PRAGMA table_info({table})")]
    fields = ",".join(f"'{k}',r.{k}" for k in columns)
    if table == 'video_sightings':
        query = "videos v JOIN video_sightings r ON r.video_id=v.id"
        owner = 'v.workspace_id'
    else:
        query = f"{table} r"
        owner = 'r.workspace_id'
    conn.execute(f"""INSERT INTO library_history SELECT ?,row_number() OVER (),{owner},json_object({fields})
        FROM {query} WHERE {owner} IS NOT NULL""", (table,))


def _merge_records(conn: sqlite3.Connection, catalog: int) -> None:
    for table, keys in MERGE_KEYS.items():
        if table not in ("workspace_folders", "workspace_photos", "workspace_sync_only_photos",
                         "workspace_folder_removals", "audit_runs"):
            _archive(conn, table)
            match = ",".join(f"json_extract(record,'$.{k}')" for k in keys)
            # Distinct decisions stay available for deliberate resolution.
            values = {"photo_color_labels": "color", "prediction_review": "status",
                      "detection_evidence_reviews": "decision", "photo_preferences": "photo_id",
                      "location_picks": "prediction_id"}
            conn.execute(f"""INSERT INTO library_conflicts(kind,item,alternatives)
                SELECT kind,json_array({match}),json_group_array(json(record)) FROM library_history
                WHERE kind=? GROUP BY {match} HAVING count(DISTINCT json_extract(record,'$.{values[table]}'))>1""",
                         (table,))
        if table == "prediction_review":
            conn.execute("""DELETE FROM prediction_review AS p WHERE status='pending' AND EXISTS (
                SELECT 1 FROM prediction_review q WHERE p.prediction_id=q.prediction_id AND q.status!='pending')""")
        conn.execute(f"UPDATE OR IGNORE {table} SET workspace_id=? WHERE workspace_id<>?", (catalog, catalog))
        conn.execute(f"DELETE FROM {table} WHERE workspace_id<>?", (catalog,))
    conn.execute("""DELETE FROM workspace_folder_removals WHERE folder_id IN (SELECT folder_id FROM workspace_folders)""")


def _videos(conn: sqlite3.Connection, catalog: int) -> None:
    _archive(conn, "videos")
    _archive(conn, "video_sightings")
    conn.execute("UPDATE OR IGNORE videos SET workspace_id=?", (catalog,))
    for key, survivor in conn.execute("""SELECT a.id,b.id FROM videos a JOIN videos b ON a.path=b.path
        WHERE a.workspace_id<>? AND b.workspace_id=?""", (catalog, catalog)).fetchall():
        conn.execute("UPDATE OR IGNORE video_sightings SET video_id=? WHERE video_id=?", (survivor, key))
        conn.execute("DELETE FROM videos WHERE id=?", (key,))


def _merge_pending(conn: sqlite3.Connection) -> None:
    """Reconcile edits before two independent queues can look like a rename.

    An add and remove of the same normalized keyword in one queue mean
    “keep the canonical spelling”. Across queues they are competing edits
    to one sidecar. Keep the most recent decision and its entire pair.
    """
    conn.execute("""INSERT INTO library_history
        SELECT 'pending_changes',id,workspace_id,json_object(
            'id',id,'photo_id',photo_id,'change_type',change_type,'value',value,
            'change_token',change_token,'sync_started',sync_started,'created_at',created_at)
        FROM pending_changes WHERE workspace_id IS NOT NULL""")
    groups: dict[tuple[int, str, str], dict[int, list[tuple[int, str]]]] = {}
    for key, photo, owner, kind, value in conn.execute("""
            SELECT id,photo_id,workspace_id,change_type,value FROM pending_changes
            WHERE workspace_id IS NOT NULL AND change_type IN
                ('keyword_add','keyword_remove','rating','flag','edit_recipe')
            ORDER BY created_at,id"""):
        if kind in ("keyword_add", "keyword_remove"):
            if not value:
                continue
            group = (photo, "keyword", keyword_match_key(value))
        else:
            group = (photo, kind, "")
        # Reinsert the owner to keep its latest write last, even when
        # changes from another queue interleave the two halves of a rename.
        owners = groups.setdefault(group, {})
        changes = owners.pop(owner, [])
        changes.append((key, kind))
        owners[owner] = changes
    for (_, kind, _), owners in groups.items():
        if len(owners) < 2:
            continue
        latest = next(reversed(owners))
        keep = any(action == "keyword_add" for _, action in owners[latest])
        for owner, entries in owners.items():
            if owner == latest or (kind == "keyword" and keep == any(a == "keyword_add" for _, a in entries)):
                continue
            conn.executemany("DELETE FROM pending_changes WHERE id=?", [(key,) for key, _ in entries])


def _rekey(conn: sqlite3.Connection, catalog: int) -> None:
    _merge_pending(conn)
    conn.execute("""INSERT INTO library_history SELECT 'import_reviews',id,workspace_id,
        json_object('id',id,'run_key',run_key) FROM import_reviews""")
    for table in ("edit_history", "job_history"):
        conn.execute(f"""INSERT INTO library_history SELECT ?,rowid,workspace_id,json_object('id',id)
            FROM {table} WHERE workspace_id IS NOT NULL""", (table,))
    # Preserve IDs (including foreign keys from review journals) even if the
    # same assistant run key was used independently in two previous sets.
    for key, origin, name in conn.execute("SELECT id,workspace_id,run_key FROM import_reviews WHERE workspace_id<>?",
                                          (catalog,)).fetchall():
        candidate = name
        suffix = 0
        while conn.execute("SELECT 1 FROM import_reviews WHERE workspace_id=? AND run_key=?", (catalog, candidate)).fetchone():
            suffix += 1
            # The review API accepts at most 96 characters.
            candidate = f"{origin}-{key}-{suffix}-{name}"[:96]
        conn.execute("UPDATE import_reviews SET workspace_id=?,run_key=? WHERE id=?", (catalog, candidate, key))
    # An undo chain from one set cannot safely reverse changes made in
    # another. Keep each timeline intact and start a new live chain.
    conn.execute("UPDATE edit_history SET workspace_id=NULL WHERE workspace_id IS NOT NULL")
    for table in ("pending_archives", "pending_changes", "job_history", "current_flag_attribution",
                  "local_workspaces", "local_workspace_folders", "new_image_snapshots"):
        conn.execute(f"UPDATE {table} SET workspace_id=? WHERE workspace_id IS NOT NULL", (catalog,))

    conn.execute("UPDATE archive_plans SET workspace=?", (catalog,))


LOCAL_COPY_BLOCKER = "Finish the open local copies in the previous Vireo version before upgrading."


def local_copy_blocker(conn: sqlite3.Connection, table: str = "catalog_settings") -> str | None:
    """Why the earlier sets cannot be folded yet, or None.

    A local copy keeps its manifest and edited files under
    ``local-workspaces/<workspace_id>``. Only a copy already owned by the
    surviving set keeps that identity, so refuse any other before changes.
    """
    tables = {row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    if table not in tables or "local_workspaces" not in tables:
        return None
    columns = {row[1] for row in conn.execute(f"PRAGMA table_info({table})")}
    order = "last_opened_at DESC,id" if "last_opened_at" in columns else "id"
    owners = [row[0] for row in conn.execute(f"SELECT id FROM {table} ORDER BY {order}")]
    if len(owners) < 2:
        return None
    copies = [row[0] for row in conn.execute("SELECT workspace_id FROM local_workspaces")]
    if len(copies) > 1 or any(owner != owners[0] for owner in copies):
        return LOCAL_COPY_BLOCKER
    return None


def unify(conn: sqlite3.Connection) -> None:
    if conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='workspaces'").fetchone():
        conn.execute("ALTER TABLE workspaces RENAME TO catalog_settings")
    create_origin_tables(conn)
    if not conn.execute("SELECT 1 FROM sqlite_master WHERE name='catalog_settings'").fetchone():
        return
    if conn.execute("SELECT 1 FROM sqlite_master WHERE name='one_catalog'").fetchone():
        return
    rows = conn.execute("""SELECT * FROM catalog_settings ORDER BY last_opened_at DESC,id""")
    names = [item[0] for item in rows.description]
    records = [dict(zip(names, row, strict=True)) for row in rows]
    if not records:
        conn.execute("CREATE UNIQUE INDEX one_catalog ON catalog_settings((1))")
        return
    # A destination can have been edited between the folder rollout and
    # this upgrade. Capture the latest settings before moving job history.
    remember_previous_sites(conn)
    if "import_context" in {c[1] for c in conn.execute("PRAGMA table_info(library_sources)")}:
        conn.execute("ALTER TABLE library_sources DROP COLUMN import_context")
    catalog = records[0]["id"]
    if len(records) > 1 or records[0]["name"] not in ("Library", "Default") or conn.execute(
            "SELECT 1 FROM library_views UNION ALL SELECT 1 FROM library_previous_sites UNION ALL SELECT 1 FROM library_sites"
    ).fetchone():
        _sources(conn, records)
    conn.execute("""CREATE TEMP TABLE previous_library_ids AS
        SELECT id FROM photos WHERE folder_id IN (SELECT folder_id FROM library_folders)
        UNION SELECT photo_id FROM library_photos""")
    if len(records) > 1:
        blocker = local_copy_blocker(conn)
        if blocker:
            raise ValueError(blocker)
        conn.execute("""UPDATE workspace_folders SET is_root=1 WHERE folder_id IN
            (SELECT folder_id FROM workspace_folders WHERE is_root=1)""")
        _collections(conn, catalog)
        _merge_records(conn, catalog)
        _videos(conn, catalog)
        _rekey(conn, catalog)
        for table in _REKEYED:
            if conn.execute(f"SELECT 1 FROM {table} WHERE workspace_id<>?", (catalog,)).fetchone():
                raise sqlite3.IntegrityError(f"Unmigrated records in {table}")
        if conn.execute("SELECT 1 FROM archive_plans WHERE workspace<>?", (catalog,)).fetchone():
            raise sqlite3.IntegrityError("Unmigrated archive plan")
        conn.execute("DELETE FROM catalog_settings WHERE id<>?", (catalog,))
    conn.execute("UPDATE catalog_settings SET name='Library',last_opened_at=NULL,pinned_at=NULL")
    # Individually imported files are full library members, including for
    # editing, backup, review and CLI access. Never grant their siblings.
    conn.execute("""INSERT OR IGNORE INTO workspace_photos SELECT ?,photo_id FROM library_photos""", (catalog,))
    conn.execute("""INSERT OR IGNORE INTO workspace_folders SELECT ?,folder_id,0 FROM library_folders""", (catalog,))
    before = "SELECT id FROM previous_library_ids"
    after = "SELECT photo_id FROM photo_workspace_visibility"
    for left, right in ((before, after), (after, before)):
        if conn.execute(f"{left} EXCEPT {right}").fetchone():
            raise sqlite3.IntegrityError("The library upgrade would change photo membership")
    conn.execute("DROP TABLE temp.previous_library_ids")
    conn.execute("CREATE UNIQUE INDEX one_catalog ON catalog_settings((1))")
