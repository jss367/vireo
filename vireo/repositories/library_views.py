"""Read scopes for library views. A membership is a semi-join, never a count of grants."""

import json
import os
from typing import Any, NamedTuple

from repositories.collections import PHOTO_SORT_ORDERS, STACK_COVER_ORDER, CollectionRepository, species_keyword_from
from repositories.keyword_identity_sql import identity_sql
from repositories.navigation import date_counts
from repositories.photo_review import REJECTION_STATUS_SQL
from repositories.photo_sql import (
    LIBRARY_VISIBLE as _VISIBLE,
)
from repositories.photo_sql import (
    LIFE_LIST_ANCESTOR_SUPPRESSION_CLAUSE,
    PHOTO_DATE_ASC_ORDER,
    PHOTO_DATE_DESC_ORDER,
    VISUAL_VECTOR,
    location_keyword_exists_sql,
)
from repositories.top_species import TOP_SPECIES_RANKING_SQL
from settings_source import config_value

VIEW_RECOVERY_SECONDS = 30 * 24 * 60 * 60

_ONLINE = "f.status IN ('ok','partial')"
# The Folders and Dates sidebars need only these three columns. The neighbor
# index carries the row ID as well as folder and timestamp, even offline.
_LIBRARY_TIMESTAMPS = f"""SELECT p.id, p.folder_id, p.timestamp
    FROM photos p INDEXED BY idx_photos_neighbors JOIN folders f ON f.id=p.folder_id
    WHERE {_VISIBLE} IS TRUE"""
_TAG_LABEL = "coalesce(t.common_name, t.name, k.name)"
_TAG_TAXON = """LEFT JOIN taxa t ON t.id = CASE WHEN k.source_taxon_id IS NULL THEN k.taxon_id
                    ELSE (SELECT id FROM taxa WHERE inat_id = k.source_taxon_id) END"""


def _species_order(term, names, aliases, *, tags=False):
    """Search all spellings before paging, without filtering out members of a group."""
    keyword, scientific, taxon = ("k.name", "t.name", "t.id") if tags else (
        "keyword", "scientific_name", "taxon_id")
    alternate = f"json_extract(?, '$.' || min({taxon}))"
    params = []
    having = ""
    if term:
        having = (f"HAVING instr(lower(label), lower(?)) OR max(instr(lower({keyword}), lower(?)))"
                  f" OR instr(lower(min({scientific})), lower(?))")
        params.extend([term, term, term])
        if aliases:
            having += f" OR instr(lower({alternate}), lower(?))"
            params.extend([json.dumps(aliases), term])
    order = "label"
    if names == "ebird" and aliases:
        order = f"coalesce({alternate}, label)"
        params.append(json.dumps(aliases))
    elif names == "scientific":
        order = f"coalesce(min({scientific}), label)"
    return having, f"{order} COLLATE NOCASE, identity", params


class Relation(NamedTuple):
    sql: str
    params: list
    entire_library: bool = False


class _EntireLibrary(CollectionRepository):
    def __init__(self, conn, catalog_key):
        # Membership stays library-wide (see the overrides below), but color
        # labels, prediction reviews and settings are still stored under the
        # catalog key, so metadata, color and prediction rules bind it.
        super().__init__(conn, lambda: catalog_key)

    def filter_choices(self, field, *, rules=None, folder_id=None, q=None, limit=20, include_species=()):
        """Include offline photos and the species needed to rank photos alongside clips."""
        return self._filter_field_values(
            field, rules, q, limit, folder_id, collection_id=None,
            include_offline_folders=True, include_species=include_species,
        )

    def _owns_navigation_rule(self, owner):
        # Views store navigation rules without an owner. Earlier selections
        # may still name this catalog; any other owner is a different catalog.
        return owner is None or (type(owner) is int and owner == self.workspace_id)

    def _scope_rules(self, root, folder_join, condition, params):
        # Start with the narrower predicate (such as a capture year) instead
        # of building the union of all folder and photo grants first.
        where = f"{_VISIBLE} IS TRUE AND ({condition})" if condition else _VISIBLE
        return folder_join, "", "WHERE " + where, params

    def _navigation_visibility(self, scope, root):
        # Evaluate membership on the scan or narrower filter's index. SQLite's
        # multi-index OR otherwise constructs both full grant lists first.
        return _VISIBLE + " IS TRUE", []

    def navigation_counts(self, section, scope):
        if (section == "dates" and not scope.rules and scope.folder_id is None
                and scope.collection_id is None and getattr(scope, "include_offline", False)):
            return date_counts(self.conn, _LIBRARY_TIMESTAMPS, [], self.effective_config())
        return super().navigation_counts(section, scope)

    def stack_page(self, rules, folder, sort, page, size, anchor, stack_config):
        """Page by the first member in the requested order, then pick covers.

        Ungrouped photo sorts let us place cards without knowing their covers.
        Number narrow rows once for the page, its count and any anchor (even a
        hidden member). Only expand the selected cards for quality ranking and
        chronological member lists. The bounds row survives an empty page.
        """
        ctes, params = self._browse_stack_query_parts(
            rules, folder_id=folder, include_offline_folders=True, stack_config=stack_config,
        )
        rows = self.conn.execute(
            ctes + f"""
            , ordered AS (
                SELECT p.id, _stack_key, ROW_NUMBER() OVER (ORDER BY {PHOTO_SORT_ORDERS[sort]}) AS position
                FROM keyed JOIN photos p USING (id)
            ), cards AS MATERIALIZED (
                SELECT ROW_NUMBER() OVER (ORDER BY MIN(position)) AS card,
                       JSON_GROUP_ARRAY(id) AS ids, MAX(id = ?) AS anchored
                FROM ordered GROUP BY _stack_key
            ), bounds AS (
                SELECT COUNT(*) AS total,
                       COALESCE(MAX((card - 1) / ? + 1) FILTER (WHERE anchored), ?) AS page
                FROM cards
            ), wanted AS (
                SELECT card, ids FROM cards ORDER BY card
                LIMIT ? OFFSET (SELECT (page - 1) * ? FROM bounds)
            ), members AS (
                SELECT card, p.id, timestamp, filename, flag, quality_score,
                       subject_sharpness, sharpness, rating, width, height, file_size
                FROM wanted CROSS JOIN json_each(wanted.ids) j JOIN photos p ON p.id = j.value
            ), ranked AS (
                SELECT card, p.id, ROW_NUMBER() OVER (PARTITION BY card ORDER BY {STACK_COVER_ORDER}) AS rank,
                       ROW_NUMBER() OVER (PARTITION BY card ORDER BY {PHOTO_SORT_ORDERS[sort]}) AS place
                FROM members p ORDER BY card, {PHOTO_DATE_ASC_ORDER}
            ), covers AS (
                SELECT card, MAX(id) FILTER (WHERE rank = 1) AS cover_id,
                       MAX(id) FILTER (WHERE place = 1) AS lead_id, GROUP_CONCAT(id) AS member_ids
                FROM ranked GROUP BY card
            )
            SELECT b.page, b.total, c.member_ids AS _browse_stack_member_ids,
                   l.filename AS _stack_lead_filename, l.{self._stack_sort_spec(sort)["key"]} AS _stack_lead_key,
                   p.id, p.folder_id, p.filename, p.timestamp, p.rating, p.flag, f.status AS folder_status,
                   p.sharpness, p.width, p.height, p.file_size, p.extension, p.companion_path, p.quality_score
            FROM bounds b LEFT JOIN covers c ON TRUE
            LEFT JOIN photos p ON p.id = c.cover_id LEFT JOIN photos l ON l.id = c.lead_id
            LEFT JOIN folders f ON f.id = p.folder_id
            ORDER BY c.card
            """,
            [*params, anchor, size, page, size, size],
        ).fetchall()
        return rows[0]["page"], rows[0]["total"], [row for row in rows if row["id"] is not None]

    def get_folder_subtree_ids(self, folder_id):
        return [
            row[0]
            for row in self.conn.execute(
                """
            WITH RECURSIVE tree(id) AS (
              SELECT folder_id FROM library_visible_folders WHERE folder_id = ?
              UNION SELECT f.id FROM folders f JOIN tree ON f.parent_id = tree.id
            ) SELECT id FROM tree""",
                (folder_id,),
            )
        ]


class LibraryRepository:
    def __init__(self, conn, catalog_key):
        self.conn = conn
        self.catalog_key = catalog_key

    def source(self):
        return _EntireLibrary(self.conn, self.catalog_key)

    def relation(self, rules, folder=None):
        compiler = self.source()
        joins, extra, where, params = compiler.build_query_from_rules(rules, include_offline_folders=True)
        where, params = compiler._append_folder_restriction(folder, where, params)
        return Relation(
            f"SELECT p.id FROM photos p {joins} {extra} {where}",
            params,
            entire_library=not rules and folder is None,
        )

    def contains(self, photo_id):
        return bool(
            self.conn.execute(
                f"SELECT 1 FROM photos p WHERE p.id = ? AND {_VISIBLE}",
                (photo_id,),
            ).fetchone()
        )

    def has_visual_index(self, model: str) -> bool:
        """Check for a usable photo vector without counting or loading vectors."""
        return self.conn.execute(
            f"""SELECT 1 FROM photo_embeddings e JOIN photos p ON p.id=e.photo_id
                WHERE e.model=? AND {VISUAL_VECTOR} AND {_VISIBLE} IS TRUE LIMIT 1""",
            (model,),
        ).fetchone() is not None

    def visual_index_plan(self, model: str) -> dict:
        """Bound the run to existing library photos, including individual grants."""
        return dict(self.conn.execute(
            f"""SELECT count(*) FILTER (WHERE {_ONLINE}) AS pending,
                       count(*) FILTER (WHERE NOT ({_ONLINE})) AS offline,
                       coalesce(max(p.id), 0) AS last_id
                FROM photos p JOIN folders f ON f.id=p.folder_id
                WHERE {_VISIBLE} AND NOT EXISTS (
                    SELECT 1 FROM photo_embeddings e
                    WHERE e.photo_id=p.id AND e.model=? AND e.variant IN ('','visual')
                )""", (model,),
        ).fetchone())

    def visual_index_batch(self, model: str, after: int, last_id: int) -> list[dict]:
        """Release the read snapshot before decoding or waiting for inference."""
        return [dict(row) for row in self.conn.execute(
            f"""SELECT p.id, p.folder_id, f.path, p.filename, p.working_copy_path,
                       p.file_size, p.file_mtime, p.file_hash
                FROM photos p JOIN folders f ON f.id=p.folder_id
                WHERE p.id>? AND p.id<=? AND {_ONLINE} AND {_VISIBLE} IS TRUE
                  AND NOT EXISTS (SELECT 1 FROM photo_embeddings e
                      WHERE e.photo_id=p.id AND e.model=? AND e.variant IN ('','visual'))
                ORDER BY p.id LIMIT 128""", (after, last_id, model),
        )]

    def save_visual_vector(self, photo: dict, model: str, vector: bytes) -> bool:
        """Discard a delayed result if the source changed or left the library."""
        return self.conn.execute(
            f"""INSERT OR IGNORE INTO photo_embeddings(photo_id,model,variant,embedding)
                SELECT p.id, :model, 'visual', :vector FROM photos p JOIN folders f ON f.id=p.folder_id
                WHERE p.id=:id AND {_VISIBLE} AND {_ONLINE}
                  AND p.folder_id=:folder_id AND f.path=:path AND p.filename=:filename
                  AND p.working_copy_path IS :working_copy_path AND p.file_size IS :file_size
                  AND p.file_mtime IS :file_mtime AND p.file_hash IS :file_hash
                  AND NOT EXISTS (SELECT 1 FROM photo_embeddings e
                      WHERE e.photo_id=p.id AND e.model=:model AND e.variant='')""",
            {**photo, "model": model, "vector": vector},
        ).rowcount == 1

    def totals(self, rel, model):
        # On All photos the folder index already has both IDs needed for
        # visibility. Probe the embedding key once per photo without reading
        # either the large photo rows or the vectors. Filtered views start
        # from their own (usually much smaller) set of matching IDs.
        if rel.entire_library:
            source = f"""photos p INDEXED BY idx_photos_folder JOIN folders f ON f.id=p.folder_id
                         WHERE {_VISIBLE} IS TRUE"""
        else:
            source = f"({rel.sql}) s JOIN photos p ON p.id=s.id JOIN folders f ON f.id=p.folder_id"
        return dict(
            self.conn.execute(
                f"""
            SELECT COUNT(*) AS total, COUNT(*) FILTER (WHERE {_ONLINE}) AS available,
                   COUNT(*) FILTER (WHERE EXISTS (
                       SELECT 1 FROM photo_embeddings e
                       WHERE e.photo_id = p.id AND e.model = ? AND e.variant IN ('', 'visual')
                   )) AS indexed
            FROM {source}
        """,
                [model, *rel.params],
            ).fetchone()
        )

    def embeddings(self, rel, model):
        # Stream blobs into the scorer while the caller holds its read snapshot.
        yield from self.conn.execute(
            f"""
            SELECT e.photo_id, e.embedding FROM ({rel.sql}) s
            JOIN photo_embeddings e ON e.photo_id = s.id WHERE e.model = ? AND {VISUAL_VECTOR}
        """,
            [*rel.params, model],
        )

    def chosen_folder_paths(self, choice):
        """Keep the selected source paths so a staged folder can follow a merge."""
        ids = choice["id"] if isinstance(choice["id"], list) else [choice["id"]]
        return dict(self.conn.execute(
            """SELECT id, path FROM folders
               WHERE id IN (SELECT value FROM json_each(?))
                 AND id IN (SELECT folder_id FROM library_visible_folders)""",
            (json.dumps([*ids, *choice.get("exclude", [])]),),
        ))

    def folders(self, rel):
        visible = "library_visible_folders"
        source = _LIBRARY_TIMESTAMPS if rel.entire_library else (
            f"SELECT p.id, p.folder_id, p.timestamp FROM ({rel.sql}) s JOIN photos p ON p.id=s.id"
        )
        rows = [
            dict(r)
            for r in self.conn.execute(
                f"""
            WITH RECURSIVE direct AS (
                SELECT p.folder_id AS id, count(*) AS total, max(p.timestamp) AS latest
                FROM ({source}) p GROUP BY p.folder_id
            ), ancestors(id) AS (
                SELECT id FROM direct UNION
                SELECT f.parent_id FROM folders f JOIN ancestors a ON a.id=f.id WHERE f.parent_id IS NOT NULL
            )
            SELECT f.id, f.name, f.path, f.parent_id, f.status, coalesce(d.total, 0) AS total, d.latest
            FROM ancestors a JOIN folders f ON a.id=f.id LEFT JOIN direct d ON d.id=a.id
            WHERE f.id IN (SELECT folder_id FROM {visible})
            ORDER BY f.path COLLATE NOCASE
        """,
                rel.params,
            )
        ]

        by_id = {row["id"]: row for row in rows}
        for row in rows:
            parent = row
            seen = set()
            while parent and parent["id"] not in seen:
                seen.add(parent["id"])
                parent["subtree"] = parent.get("subtree", 0) + row["total"]
                parent = by_id.get(parent["parent_id"])
        return rows

    def details(self, rel, photo_id):
        row = self.conn.execute(
            f"""
            SELECT p.id, p.folder_id, p.filename, p.timestamp, p.rating, p.flag,
                   {REJECTION_STATUS_SQL} AS rejection_status, p.camera_model, p.camera_make, p.lens,
                   p.width, p.height, p.file_size, p.companion_path,
                   COALESCE(p.focal_length, CASE WHEN json_valid(p.exif_data)
                       THEN json_extract(p.exif_data, '$.EXIF.FocalLength') END) AS focal_length,
                   COALESCE(p.aperture, CASE WHEN json_valid(p.exif_data)
                       THEN json_extract(p.exif_data, '$.EXIF.FNumber') END) AS aperture,
                   COALESCE(p.iso, CASE WHEN json_valid(p.exif_data)
                       THEN json_extract(p.exif_data, '$.EXIF.ISO') END) AS iso,
                   COALESCE(p.shutter_speed, CASE WHEN json_valid(p.exif_data)
                       THEN json_extract(p.exif_data, '$.EXIF.ExposureTime') END) AS shutter_speed,
                   p.quality_score, p.sharpness,
                   f.path, f.status FROM ({rel.sql}) s JOIN photos p ON p.id = s.id
            JOIN folders f ON f.id = p.folder_id WHERE s.id = ?
        """,
            [*rel.params, photo_id],
        ).fetchone()
        if not row:
            raise ValueError("Photo is no longer in this view")
        tags = self.conn.execute(
            f"""
            SELECT k.name, k.type, {identity_sql()} AS identity
            FROM photo_keywords pk JOIN keywords k ON k.id = pk.keyword_id
            WHERE pk.photo_id = ? ORDER BY k.name
        """,
            (photo_id,),
        )
        return {**dict(row), "tags": [dict(t) for t in tags]}

    def highlight_members(self, rel, ids):
        """Intersect a short list with a possibly very large or saved view."""
        if not ids:
            return set()
        return {r[0] for r in self.conn.execute(
            f"SELECT id FROM ({rel.sql}) WHERE id IN (SELECT value FROM json_each(?))",
            [*rel.params, json.dumps(ids)],
        )}

    def group_candidates(self, rel, identities):
        """Only read the visible page's confirmed photos for cover selection."""
        return self.conn.execute(
            f"""
            SELECT DISTINCT {identity_sql()} AS identity, p.id, f.status, k.name
            FROM ({rel.sql}) s JOIN photos p ON p.id=s.id
            JOIN folders f ON f.id=p.folder_id
            JOIN photo_keywords pk ON pk.photo_id=p.id
            JOIN keywords k ON k.id=pk.keyword_id
            WHERE {_ONLINE} AND p.flag IS NOT 'rejected'
              AND (k.is_species=1 OR k.type='taxonomy')
              AND {identity_sql()} IN (SELECT value FROM json_each(?))
              {LIFE_LIST_ANCESTOR_SUPPRESSION_CLAUSE}
            """,
            [*rel.params, json.dumps(identities)],
        )

    def _by_date(self, repo, rules, page, size, sort):
        # Walking the timestamp index lets LIMIT stop after the last tie on
        # this page, instead of sorting every visible photo. Keep the shared
        # filename/id tie breaks and put undated photos last either way.
        folders, joins, where, params = repo.build_query_from_rules(rules, include_offline_folders=True)
        order = PHOTO_DATE_ASC_ORDER if sort == "date" else PHOTO_DATE_DESC_ORDER
        return self.conn.execute(
            f"""
            SELECT p.id, p.folder_id, p.filename, p.timestamp, p.rating, p.flag, f.status AS folder_status,
                   p.sharpness, p.width, p.height, p.file_size, p.extension, p.companion_path, p.quality_score
            FROM photos p INDEXED BY idx_photos_timestamp {folders} {joins}
            {where}
            ORDER BY {order} LIMIT ? OFFSET ?
            """,
            [*params, size, (page - 1) * size],
        ).fetchall()

    def _page_rows(self, rules, folder, sort, page, size, stacks, anchor, stack_config):
        repo = self.source()
        if stacks and sort in PHOTO_SORT_ORDERS:
            return repo.stack_page(rules, folder, sort, page, size, anchor, stack_config)
        # Group labels depend on the cover, and prediction sorts also need the
        # leading member's confidence. Use the full projection for those stacks.
        read = repo.query_browse_stacks if stacks else repo.query_photos
        args: dict[str, Any] = dict(folder_id=folder, include_offline_folders=True)
        if stacks:
            args["stack_config"] = stack_config
        period = len(rules) == 1 and rules[0].get("field") == "capture_period" and rules[0].get("op") == "under"
        indexed = sort in ("date", "date_desc") and (not rules or period) and folder is None and not stacks
        if indexed:
            # Switching tools carries the first visible photo along. When
            # it's still on this page, avoid ranking the library to find it.
            rows = self._by_date(repo, rules, page, size, sort)
            if anchor is None or any(row["id"] == anchor for row in rows):
                return page, None, rows
        if anchor is not None:
            locate = repo.query_browse_stack_position_first if stacks else repo.query_photo_position_first
            hit = locate(rules, [anchor], sort=sort, **args)
            if hit is not None:
                page = hit[1] // size + 1
        if indexed:
            rows = self._by_date(repo, rules, page, size, sort)
        else:
            rows = read(rules, page=page, per_page=size, sort=sort, **args)
        total = repo.browse_stack_totals(rules, **args)["total"] if stacks else None
        return page, total, rows

    def page(self, rules, folder, sort, page, size, stacks, anchor=None, stack_config=None):
        page, total, rows = self._page_rows(rules, folder, sort, page, size, stacks, anchor, stack_config)
        lead_key = self.source()._stack_sort_spec(sort)["key"]
        result = []
        for row in rows:
            item = dict(row)
            members = [int(v) for v in (item.get("_browse_stack_member_ids") or "").split(",") if v]
            result.append(
                {
                    **{
                        key: item.get(key)
                        for key in (
                            "id",
                            "filename",
                            "folder_id",
                            "companion_path",
                            "timestamp",
                            "rating",
                            "flag",
                            "folder_status",
                            "browse_group",
                            "width",
                            "height",
                            "file_size",
                            "extension",
                            "sharpness",
                            "quality_score",
                        )
                    },
                    "companion_extension": os.path.splitext(item.get("companion_path") or "")[1],
                    "members": members,
                    # The member that decides where a stack stands. Its cover is
                    # chosen on quality, so it is often another photo.
                    **({"lead": {lead_key: item["_stack_lead_key"], "filename": item["_stack_lead_filename"]}}
                       if len(members) > 1 else {}),
                    **({"stack_confidence": item["_stack_lead_prediction_confidence"]}
                       if "_stack_lead_prediction_confidence" in item else {}),
                }
            )
        self.attach_rejection_status(result)
        return {"photos": result, "card_total": total, "page": page}

    def attach_rejection_status(self, rows):
        """Look up only the rejected cards after paging, including stack covers."""
        rejected = {row["id"]: row for row in rows if row["flag"] == "rejected"}
        if not rejected:
            return
        for pid, status in self.conn.execute(
            f"""SELECT p.id, {REJECTION_STATUS_SQL} FROM photos p
                WHERE p.id IN (SELECT value FROM json_each(?))""",
            (json.dumps(list(rejected)),),
        ):
            rejected[pid]["rejection_status"] = status

    def retained(self, rel, ids):
        """Recheck a small batch without returning every ID in a large library."""
        return [row[0] for row in self.conn.execute(
            f"SELECT id FROM ({rel.sql}) WHERE id IN (SELECT value FROM json_each(?))",
            [*rel.params, json.dumps(ids)],
        )]

    def identities(self, rel):
        return [
            r[0]
            for r in self.conn.execute(
                f"""
            SELECT p.id FROM ({rel.sql}) s JOIN photos p ON p.id = s.id
            ORDER BY p.timestamp, p.id""",
                rel.params,
            )
        ]

    def equipment(self, rel, section):
        columns = (
            "p.lens AS model, NULL AS maker"
            if section == "lenses"
            else "coalesce(p.camera_model, '') AS model, coalesce(p.camera_make, '') AS maker"
        )
        return self.conn.execute(
            f"""
            WITH equipment AS (
                SELECT {columns}, count(*) AS total
                FROM ({rel.sql}) s JOIN photos p ON p.id=s.id
                GROUP BY maker COLLATE NOCASE, model COLLATE NOCASE
                HAVING trim(model) != '' OR trim(maker) != ''
            )
            SELECT min(maker) OVER (PARTITION BY maker COLLATE NOCASE) AS maker, model, total
            FROM equipment
        """,
            rel.params,
        ).fetchall()

    def imports(self, rel=None, key=None):
        # Import provenance is reliable only on a recorded, still-static import.
        # Never infer a shoot or import from filesystem modification dates.
        join = f"JOIN ({rel.sql}) s ON s.id=member.value" if rel is not None else ""
        args = list(rel.params) if rel is not None else []
        sql = f"""
            WITH members AS (
                SELECT c.id, c.name, c.import_recorded_at AS stamp, member.value AS photo
                FROM collections c
                JOIN json_each(CASE WHEN json_valid(c.rules) THEN c.rules END,'$[0].value') member
                JOIN photos p ON p.id=member.value AND {_VISIBLE}
                {join}
                WHERE c.import_recorded_at IS NOT NULL AND c.visual_json IS NULL
                  AND CASE WHEN json_valid(c.rules) THEN json_array_length(c.rules)=1
                      AND json_extract(c.rules,'$[0].field')='photo_ids'
                      AND json_type(c.rules,'$[0].value')='array' END
            )
        """
        if key is not None:
            ident, stamp = key
            if ident is None:
                return self.conn.execute(
                    sql + "SELECT DISTINCT photo FROM members WHERE substr(stamp,1,?)=?",
                    [*args, len(stamp), stamp],
                ).fetchall()
            return self.conn.execute(
                sql + "SELECT DISTINCT photo FROM members WHERE id=? AND stamp=?", [*args, ident, stamp]
            ).fetchall()
        return self.conn.execute(
            sql
            + """
            SELECT id, name, stamp, count(DISTINCT photo) AS total FROM members GROUP BY id
            UNION ALL
            SELECT NULL, NULL, substr(stamp,1,7), count(DISTINCT photo) FROM members GROUP BY substr(stamp,1,7)
            UNION ALL
            SELECT NULL, NULL, substr(stamp,1,4), count(DISTINCT photo) FROM members GROUP BY substr(stamp,1,4)
            ORDER BY stamp DESC
            """,
            args,
        ).fetchall()

    def days(self, rel):
        return self.conn.execute(
            f"""
            SELECT date(substr(p.timestamp,1,10)) AS day, count(*) AS total
            FROM ({rel.sql}) s JOIN photos p ON p.id=s.id
            WHERE day IS NOT NULL AND date(day, '+0 days') = substr(p.timestamp,1,10)
            GROUP BY day ORDER BY day
        """,
            rel.params,
        ).fetchall()

    def import_history(self, offset):
        # Never expose raw UI state, process settings or export destinations.
        origins = [dict(r) for r in self.conn.execute("""
            SELECT o.id, o.name,
              (SELECT count(*) FROM library_origin_members m WHERE m.origin=o.id) AS photos,
              (SELECT count(*) FROM library_history h WHERE h.origin=o.id AND h.kind='import_reviews') AS reviews
            FROM library_origins o ORDER BY o.name COLLATE NOCASE""")]
        names = {r["id"]: r["name"] for r in origins}
        labels = {
            "photo_color_labels": ("Photo label", "color"),
            "prediction_review": ("Prediction review", "status"),
            "detection_evidence_reviews": ("Detection review", "decision"),
            "photo_preferences": ("Preferred photo", "photo_id"),
            "location_picks": ("Location pick", "prediction_id"),
        }
        entries = []
        for row in self.conn.execute("""
            SELECT kind, item, alternatives FROM library_conflicts
            UNION ALL
            SELECT 'edit_history', e.description, o.name FROM library_history h
            JOIN edit_history e ON e.id=h.original_id JOIN library_origins o ON o.id=h.origin
            WHERE h.kind='edit_history'
            ORDER BY 1,2,3 LIMIT 51 OFFSET ?""", (offset,)):
            kind, item, data = row
            if kind == "edit_history":
                entries.append(dict(title=item, detail=data))
                continue
            label, field = labels[kind]
            title = label + " · " + " · ".join(map(str, json.loads(item)))
            values = [f"{names[r['workspace_id']]} — {r[field]}" for r in json.loads(data)]
            entries.append(dict(title=title, detail=" · ".join(values)))
        return dict(origins=origins, entries=entries[:50], more=len(entries)>50)

    def origins(self):
        return [dict(r) for r in self.conn.execute("SELECT id,name FROM library_origins ORDER BY name")]

    def catalog(self):
        return self.conn.execute("SELECT value FROM db_meta WHERE key = 'library_id'").fetchone()[0]

    def saved(self, view_id):
        row = self.conn.execute("SELECT * FROM library_views WHERE id = ?", (view_id,)).fetchone()
        if not row:
            raise ValueError("Unknown saved view")
        return dict(row)

    def list_saved(self):
        return [
            dict(row)
            for row in self.conn.execute("""
            SELECT id, name, revision, pin_order, deleted, snapshot, group_name,
                   json_extract(definition, '$.source.id') AS origin
            FROM library_views WHERE deleted IS NULL ORDER BY pin_order IS NULL, pin_order,
            group_name COLLATE NOCASE, name COLLATE NOCASE, id
        """)
        ]

    def recently_deleted(self, now: float) -> list[dict[str, Any]]:
        rows = self.conn.execute("""
            SELECT id, name, revision, snapshot, deleted + ? AS expires
            FROM library_views WHERE deleted > ? ORDER BY deleted DESC, id DESC
        """, (VIEW_RECOVERY_SECONDS, now - VIEW_RECOVERY_SECONDS))
        return [dict(row) for row in rows]

    def purge_expired_views(self, now: float) -> int:
        """Foreign keys remove snapshot memberships. The photos stay in the library."""
        return self.conn.execute(
            "DELETE FROM library_views WHERE deleted <= ?", (now - VIEW_RECOVERY_SECONDS,)
        ).rowcount

    def create(self, name, definition, now, snapshot=None, *, group=None, pin=None):
        result = self.conn.execute(
            """
            INSERT INTO library_views(name, definition, created, updated, snapshot, group_name, pin_order)
            VALUES (?, ?, ?, ?, ?, ?, ?)""",
            (name, definition, now, now, int(snapshot is not None), group, pin),
        )
        view_id = result.lastrowid
        if snapshot is not None:
            self.conn.execute(
                f"""
                INSERT INTO library_snapshot_members(view_id, photo_id)
                SELECT ?, id FROM ({snapshot.sql})""",
                [view_id, *snapshot.params],
            )
        return self.saved(view_id)

    def update(self, row, revision, now):
        cur = self.conn.execute(
            """
            UPDATE library_views SET name=?, definition=?, pin_order=?, group_name=?, deleted=?, updated=?,
                revision=revision+1 WHERE id=? AND revision=?""",
            (
                row["name"],
                row["definition"],
                row["pin_order"],
                row["group_name"],
                row["deleted"],
                now,
                row["id"],
                revision,
            ),
        )
        if cur.rowcount != 1:
            raise ValueError("This view changed. Refresh before editing.")
        return self.saved(row["id"])

    def next_pin(self):
        return self.conn.execute("SELECT coalesce(max(pin_order), 0) + 1 FROM library_views").fetchone()[0]

    def _tag_page(self, where, eligible, term, limit, offset, names, aliases):
        having, order, params = _species_order(term, names, aliases, tags=True)
        # Find represented identities first. An existence check can stop at
        # the first visible frame for each keyword. Keep aliases together and
        # rank photographs only for identities that made this page.
        return self.conn.execute(
            f"""
            SELECT {identity_sql()} AS identity, min({_TAG_LABEL}) AS label, count(*) OVER () AS groups_total
            FROM keywords k {_TAG_TAXON}
            WHERE EXISTS (
                SELECT 1 FROM photo_keywords pk JOIN photos p ON p.id=pk.photo_id
                JOIN folders f ON f.id=p.folder_id
                WHERE pk.keyword_id=k.id AND {_VISIBLE} IS TRUE {eligible}
            ) {where}
            GROUP BY identity {having}
            ORDER BY {order} LIMIT ? OFFSET ?
            """,
            [*params, limit, offset],
        ).fetchall()

    def summary_groups(self, rel, tool, limit, offset, term, *, life_order="name", names="common", aliases=None):
        # Aliases share an identity. COUNT(DISTINCT id) counts the photo once,
        # and equal copies of the winning id never change the first row.
        where = ""
        if tool in ("highlights", "life-list"):
            where = "AND (k.type = 'taxonomy' OR k.is_species = 1)"
        if tool == "life-list":
            where += " AND t.rank = 'species'"
        params = list(rel.params)
        total = None
        # Keep rejected-only groups out of the page count as well as the ranking.
        eligible = "AND p.flag IS NOT 'rejected'" if tool == "highlights" else ""
        ordering = {
            "name": "",
            "first": "first_seen IS NULL, first_seen, label COLLATE NOCASE, identity",
            "latest": "last_seen DESC, label COLLATE NOCASE, identity",
            "count": "total DESC, label COLLATE NOCASE, identity",
        }
        if life_order not in ordering:
            raise ValueError("Unknown Life List order")
        if rel.entire_library and life_order == "name" and limit > 0:
            page = self._tag_page(where, eligible, term, limit, offset, names, aliases)
            if not page:
                return {"groups": [], "card_total": 0}
            total = page[0]["groups_total"]
            placeholders = ",".join("?" for _ in page)
            where += f""" AND pk.keyword_id IN (
                SELECT k.id FROM keywords k WHERE {identity_sql()} IN ({placeholders})
            )"""
            params.extend(row["identity"] for row in page)
            term, offset = "", 0
        # Chronological numbering (including ties) is independent of display names.
        having, ordering["name"], extra = _species_order(term, names if life_order == "name" else "common", aliases)
        rows = self.conn.execute(
            f"""
            WITH members AS (
                SELECT s.id, {identity_sql()} AS identity, {_TAG_LABEL} AS catalog_label, k.name AS keyword,
                    t.id AS taxon_id, t.inat_id, t.name AS scientific_name, t.common_name,
                    p.rating, p.quality_score, p.timestamp, f.status
                FROM ({rel.sql}) s JOIN photos p ON p.id = s.id
                JOIN folders f ON f.id = p.folder_id
                JOIN photo_keywords pk ON pk.photo_id = s.id JOIN keywords k ON k.id = pk.keyword_id
                {_TAG_TAXON}
                WHERE 1 {where} {eligible}
            ), ranked AS (
                SELECT *, row_number() OVER (PARTITION BY identity
                    ORDER BY rating DESC, quality_score DESC, timestamp DESC, id) AS pos
                FROM members
            )
            SELECT identity, min(catalog_label) AS label, count(DISTINCT id) AS total,
                min(taxon_id) AS taxon_id, min(inat_id) AS inat_id,
                min(scientific_name) AS scientific_name, min(common_name) AS common_name,
                min(nullif(timestamp,'')) AS first_seen, max(nullif(timestamp,'')) AS last_seen,
                max(id) FILTER (WHERE pos=1) AS id, max(status) FILTER (WHERE pos=1) AS folder_status,
                count(*) OVER () AS groups_total
            FROM ranked GROUP BY identity {having}
            ORDER BY {ordering[life_order]} LIMIT ? OFFSET ?
        """,
            [*params, *extra, limit, offset],
        ).fetchall()
        if total is None:
            total = rows[0]["groups_total"] if rows else 0
        return {"groups": [dict(r, groups_total=total) for r in rows], "card_total": total}

    def cover_scores(self, ids: set[int]) -> dict[int, tuple[int, float]]:
        """Compare only photos already resolved into the same visible checklist."""
        return {pid: (rating or 0, quality or 0.0) for pid, rating, quality in self.conn.execute(
            """SELECT id, rating, quality_score FROM photos
               WHERE id IN (SELECT value FROM json_each(?))""", [json.dumps(list(ids))],
        )}

    def publishable_sightings(self, rel: Relation) -> Relation:
        """Keep unavailable sightings in the checklist but never suggest them for upload."""
        return Relation(
            f"""SELECT s.id FROM ({rel.sql}) s JOIN photos p ON p.id=s.id
                JOIN folders f ON f.id=p.folder_id WHERE {_ONLINE} AND p.flag IS NOT 'rejected'""",
            rel.params,
        )

    def checklist_window(self, rel: Relation, start: str, end: str) -> Relation:
        """Narrow a resolved view before reading individual dates and positions."""
        return Relation(
            f"""SELECT p.id FROM ({rel.sql}) s JOIN photos p ON p.id=s.id
                WHERE p.timestamp >= ? AND p.timestamp < ?
                AND length(p.timestamp) >= 16
                AND datetime(substr(p.timestamp,1,19)) >= datetime(?)
                AND datetime(substr(p.timestamp,1,19)) < datetime(?)""",
            [*rel.params, start[:10], end[:10] + "Z", start, end],
        )

    def checklist_photos(self, rel: Relation) -> list[dict]:
        """Use reviewed or camera coordinates, never a place label's center."""
        return [dict(r) for r in self.conn.execute(
            f"""SELECT p.id, p.filename, p.timestamp, p.folder_id, p.file_size, p.file_mtime,
                       coalesce(g.latitude,p.latitude) AS latitude, coalesce(g.longitude,p.longitude) AS longitude
                FROM ({rel.sql}) s JOIN photos p ON p.id=s.id LEFT JOIN reviewed_gps g ON g.photo_id=p.id""",
            rel.params,
        )]

    def checklist_members(self, rel):
        """One row per species and photo, even when several aliases match."""
        return self.conn.execute(
            f"""SELECT DISTINCT {identity_sql()} AS identity, p.id, p.filename, p.timestamp, p.quality_score
                FROM ({rel.sql}) s JOIN photos p ON p.id=s.id
                JOIN photo_keywords pk ON pk.photo_id=p.id JOIN keywords k ON k.id=pk.keyword_id
                {_TAG_TAXON}
                WHERE (k.type='taxonomy' OR k.is_species=1) AND t.rank='species'
                ORDER BY p.timestamp, p.id""", rel.params,
        )

    def checklist_places(self, rel, identities=None):
        """Names only for the photos of that species in this view."""
        page = "" if identities is None else f"AND {identity_sql()} IN (SELECT value FROM json_each(?))"
        params = rel.params if identities is None else [*rel.params, json.dumps(identities)]
        return self.conn.execute(
            f"""SELECT DISTINCT {identity_sql()} AS identity, place.name
                FROM ({rel.sql}) s JOIN photo_keywords pk ON pk.photo_id=s.id
                JOIN keywords k ON k.id=pk.keyword_id {_TAG_TAXON}
                JOIN photo_keywords loc ON loc.photo_id=s.id JOIN keywords place ON place.id=loc.keyword_id
                WHERE place.type='location' AND (k.type='taxonomy' OR k.is_species=1) AND t.rank='species'
                {page}
                ORDER BY place.name COLLATE NOCASE""", params,
        )

    def checklist_other_taxa(self, rel):
        """Broader or unlinked tags grouped for Explorer with their own drill-down identities."""
        return self.conn.execute(
            f"""SELECT {identity_sql()} AS identity, k.name, t.id AS taxon_id, t.rank AS taxon_rank,
                       COUNT(DISTINCT p.id) AS photo_count
                FROM ({rel.sql}) s JOIN photos p ON p.id=s.id
                JOIN photo_keywords pk ON pk.photo_id=p.id JOIN keywords k ON k.id=pk.keyword_id
                {_TAG_TAXON}
                WHERE (k.type='taxonomy' OR k.is_species=1) AND t.rank IS NOT 'species'
                      {LIFE_LIST_ANCESTOR_SUPPRESSION_CLAUSE}
                GROUP BY identity, k.name, t.id, t.rank ORDER BY k.name COLLATE NOCASE""", rel.params,
        ).fetchall()

    def dashboard(self, rel):
        rows = self.conn.execute(
            f"""
            SELECT CASE WHEN date(substr(p.timestamp,1,10), '+0 days')=substr(p.timestamp,1,10)
                THEN substr(p.timestamp,1,4) ELSE 'Unknown' END AS year,
                count(*) AS total, count(*) FILTER (WHERE {_ONLINE}) AS available,
                count(*) FILTER (WHERE p.flag='flagged') AS picks,
                count(*) FILTER (WHERE p.rating>=4) AS rated,
                count(*) FILTER (WHERE {location_keyword_exists_sql()}) AS places,
                count(*) FILTER (WHERE EXISTS (SELECT 1 {species_keyword_from()})) AS identified
            FROM ({rel.sql}) s JOIN photos p ON p.id=s.id JOIN folders f ON f.id=p.folder_id
            GROUP BY year ORDER BY year DESC
        """,
            rel.params,
        )
        return {"years": [dict(row) for row in rows], "samples": self._dashboard_samples(rel)}

    def _dashboard_samples(self, rel: Relation) -> list[dict]:
        """Prefer different capture days among the best cached thumbnails in the view."""
        # On All photos, test membership while walking the rating index so
        # a strip of eight frames doesn't require sorting the entire library.
        membership = f"{_VISIBLE} IS TRUE" if rel.entire_library else f"p.id IN ({rel.sql})"
        order = "picked DESC, rating DESC, quality_score DESC, id DESC"
        rows = self.conn.execute(
            f"""WITH candidates AS (
                    SELECT p.id, p.filename, substr(p.timestamp, 1, 10) AS day,
                           p.flag IS 'flagged' AS picked, p.rating, p.quality_score
                    FROM photos p
                    WHERE {membership} AND p.thumb_path IS NOT NULL AND p.flag IS NOT 'rejected'
                    ORDER BY p.rating DESC, p.id DESC LIMIT 512
                ), ranked AS (
                    SELECT *, row_number() OVER (PARTITION BY day ORDER BY {order}) AS position
                    FROM candidates
                )
                SELECT id, filename FROM ranked ORDER BY position, {order} LIMIT 8""",
            rel.params,
        )
        return [dict(row) for row in rows]

    def predicted_species(self, rel):
        """Use the exact winner and detector threshold used by the drill-down rule."""
        source = self.source()
        confidence = float(config_value(source.effective_config(), "detector_confidence"))
        rows = self.conn.execute(
            f"""WITH best AS (
                    {TOP_SPECIES_RANKING_SQL}
                    AND det.photo_id IN (SELECT id FROM ({rel.sql}))
                )
                SELECT species, count(*) AS count FROM best WHERE rn = 1
                GROUP BY species ORDER BY count DESC, species COLLATE NOCASE""",
            [source.workspace_id, confidence, *rel.params],
        )
        return [dict(row) for row in rows]

    def points(self, rel, limit=10_000, page=1):
        rows = self.conn.execute(
            f"""
            WITH points AS (
              SELECT p.id, p.filename, p.timestamp, p.rating, k.name AS place, k.accuracy_m,
                     CASE WHEN g.evidence GLOB 'pin:*' THEN 'pin'
                          WHEN g.evidence GLOB 'gpx:*' THEN 'gpx'
                          WHEN g.photo_id IS NOT NULL THEN 'reviewed'
                          WHEN p.latitude IS NOT NULL AND p.longitude IS NOT NULL THEN 'camera'
                          ELSE 'assigned' END AS source,
                     CASE WHEN g.photo_id IS NOT NULL THEN g.latitude
                          WHEN p.latitude IS NOT NULL AND p.longitude IS NOT NULL THEN p.latitude ELSE k.latitude END AS lat,
                     CASE WHEN g.photo_id IS NOT NULL THEN g.longitude
                          WHEN p.latitude IS NOT NULL AND p.longitude IS NOT NULL THEN p.longitude ELSE k.longitude END AS lng
              FROM ({rel.sql}) s JOIN photos p ON p.id=s.id
              LEFT JOIN reviewed_gps g ON g.photo_id=p.id
              LEFT JOIN keywords k ON k.id=(
                  SELECT place.id FROM photo_keywords pk JOIN keywords place ON place.id=pk.keyword_id
                  WHERE pk.photo_id=p.id AND place.type='location'
                  ORDER BY place.latitude IS NULL OR place.longitude IS NULL,
                           place.parent_id IS NULL, place.id DESC LIMIT 1)
            )
            SELECT id, filename, timestamp, rating, lat, lng, source, place,
                   CASE WHEN source='assigned' THEN accuracy_m END AS accuracy_m,
                   count(*) OVER () AS located FROM points WHERE lat BETWEEN -90 AND 90
            AND lng BETWEEN -180 AND 180 ORDER BY id LIMIT ? OFFSET ?
        """,
            [*rel.params, limit, (page - 1) * limit],
        ).fetchall()
        if not rows and page > 1:
            # A view can shrink while the user is browsing another batch.
            return self.points(rel, limit)
        return {"page": page, "points": [dict(r) for r in rows], "located": rows[0]["located"] if rows else 0, "limit": limit}

    def photo_point(self, photo_id):
        """Use the same point, source and accuracy as Map for the selected photo."""
        photo = Relation(f"SELECT p.id FROM photos p WHERE p.id=? AND {_VISIBLE}", [photo_id])
        return next(iter(self.points(photo, limit=1)["points"]), None)

    def selection_targets(self, ids):
        return self.targets(Relation("SELECT value AS id FROM json_each(?)", [json.dumps(ids)]))

    @staticmethod
    def editable_targets(rows):
        """Online photos accept catalog edits wherever Vireo keeps their files.

        Work Locally moves a folder's path in one transaction and keeps its
        photo rows, so an edit survives the copy, the sync back and a
        discard. Originals waiting for Send to NAS stay editable too. While
        a transfer runs, the job runner's reservation refuses every change
        that could disturb it and admits ratings and flags.
        """
        return all(r["status"] in ("ok", "partial") for r in rows)

    @staticmethod
    def files_moving(rows):
        """Whether Work Locally is still copying or syncing back a folder.

        An action that reads or writes originals waits for that to finish.
        """
        return any(r["local_state"] not in (None, "active") for r in rows)

    def can_edit(self, ids):
        return self.editable_targets(self.selection_targets(ids))

    def top_tags(self, rel: Relation) -> list[dict]:
        """Rank assigned species and places across all matching pages."""
        return [dict(row) for row in self.conn.execute(
            f"""SELECT k.name, k.type, COUNT(*) AS total
                FROM ({rel.sql}) s JOIN photo_keywords pk ON pk.photo_id=s.id
                JOIN keywords k ON k.id=pk.keyword_id
                WHERE k.type IN ('taxonomy', 'location') GROUP BY k.id
                ORDER BY k.type, total DESC, k.name COLLATE NOCASE, k.id""",
            rel.params,
        )]

    def place_points(self, ids: list[int]) -> dict[int, dict]:
        """Read only the saved pins for the places in the Inspector selection."""
        return {row["id"]: dict(row) for row in self.conn.execute(
            """SELECT id, place_id, latitude, longitude, accuracy_m FROM keywords
               WHERE type='location' AND id IN (SELECT value FROM json_each(?))""",
            (json.dumps(ids),),
        )}

    def keyword_choices(self, term: str, location: bool) -> list[dict]:
        """Suggest saved tags without computing subtree counts for the entire catalog."""
        return [dict(row) for row in self.conn.execute(
            f"""SELECT k.id, k.name, k.type, parent.name AS parent
               FROM keywords k LEFT JOIN keywords parent ON parent.id=k.parent_id
               WHERE (k.type='location')=? AND instr(lower(k.name),lower(?))
                 AND EXISTS (SELECT 1 FROM photo_keywords pk JOIN photos p ON p.id=pk.photo_id
                             WHERE pk.keyword_id=k.id AND {_VISIBLE} IS TRUE)
               ORDER BY k.name=? COLLATE NOCASE DESC, instr(lower(k.name),lower(?)),
                        k.name COLLATE NOCASE, k.id LIMIT 8""",
            (location, term, term, term),
        )]

    def preparation_sources(self, ids: list[int]) -> list[tuple]:
        """Catalog identities for a validated selection, independent of display order and ratings."""
        return [tuple(row) for row in self.conn.execute(
            """SELECT p.id, p.folder_id, f.path, f.status, p.filename, p.file_size,
                      p.file_mtime, p.file_hash, p.companion_path
               FROM photos p JOIN folders f ON f.id = p.folder_id
               WHERE p.id IN (SELECT value FROM json_each(?)) ORDER BY p.id""",
            (json.dumps(ids),),
        )]

    def targets(self, rel):
        return [
            dict(r)
            for r in self.conn.execute(
                f"""
            SELECT p.id, p.filename, p.folder_id, p.file_size, p.file_mtime, p.file_hash,
                p.companion_path, p.working_copy_path, p.rating, p.flag, f.path, f.status,
                edit.recipe_json, l.state AS local_state
            FROM ({rel.sql}) s JOIN photos p ON p.id=s.id JOIN folders f ON f.id=p.folder_id
            LEFT JOIN photo_edit_recipes edit ON edit.photo_id=p.id
            LEFT JOIN local_folder_mappings lm ON lm.folder_id=f.id
            LEFT JOIN local_folders l ON l.root_folder_id=lm.root_folder_id
            ORDER BY p.timestamp, p.id
        """,
                rel.params,
            )
        ]

    def save_manifest(self, header, rows):
        self.conn.execute(
            "DELETE FROM library_manifests WHERE created < ? AND consumed IS NULL", (header["created"] - 86400,)
        )
        self.conn.execute(
            """
            INSERT INTO library_manifests(token,created,owner,definition,settings,digest,action)
            VALUES (:token,:created,:owner,:definition,:settings,:digest,:action)
        """,
            header,
        )
        self.conn.executemany(
            """
            INSERT INTO library_targets(token,position,photo_id,state) VALUES (?,?,?,?)
        """,
            ((header["token"], index, pid, state) for index, (pid, state) in enumerate(rows)),
        )

    def manifest(self, token):
        h = self.conn.execute("SELECT * FROM library_manifests WHERE token=?", (token,)).fetchone()
        if not h:
            raise ValueError("Preview expired. Preview the view again.")
        rows = self.conn.execute(
            """
            SELECT photo_id,state FROM library_targets WHERE token=? ORDER BY position
        """,
            (token,),
        )
        return dict(h), {r[0]: r[1] for r in rows}

    def consume(self, token, now):
        cur = self.conn.execute(
            """
            UPDATE library_manifests SET consumed=? WHERE token=? AND consumed IS NULL
        """,
            (now, token),
        )
        if not cur.rowcount:
            raise ValueError("This preview has already been used")

    def finish_manifest(self, token):
        self.conn.execute("DELETE FROM library_manifests WHERE token=?", (token,))

    def set_preflight(self, token, payload):
        self.conn.execute(
            "UPDATE library_manifests SET preflight=? WHERE token=? AND consumed IS NULL", (payload, token)
        )

    def publication_members(self, rel=None):
        if rel is None:
            rel = Relation("SELECT photo_id AS id FROM temp.photo_workspace_visibility", [])
        return self.conn.execute(f"""
            SELECT p.id, p.folder_id, p.filename, p.file_size, p.file_mtime, p.file_hash,
                   p.rating, p.flag, p.quality_score, f.path, f.status, e.recipe_json,
                   p.timestamp, p.latitude, p.longitude, g.latitude, g.longitude,
                   (SELECT json_group_array(json_array(k.id,k.name,k.parent_id,k.is_species,k.type,
                          k.latitude,k.longitude,k.taxon_id,k.source_taxon_id) ORDER BY k.id)
                    FROM photo_keywords pk JOIN keywords k ON k.id=pk.keyword_id WHERE pk.photo_id=p.id)
            FROM ({rel.sql}) s JOIN photos p ON p.id=s.id JOIN folders f ON f.id=p.folder_id
            LEFT JOIN reviewed_gps g ON g.photo_id=p.id
            LEFT JOIN photo_edit_recipes e ON e.photo_id=p.id ORDER BY p.id
        """, rel.params)

    def bind_targets(self, context, ids):
        """Project only the frozen selection onto legacy readers on this private connection.

        A request or job owns its connection. Main database tables, triggers and
        grants are untouched. Include the fast path for single-photo lookups.
        """
        self.conn.execute("CREATE TEMP TABLE library_input(photo_id INTEGER PRIMARY KEY, workspace_id INTEGER)")
        self.conn.executemany("INSERT INTO library_input VALUES (?,?)", ((pid, context) for pid in ids))
        self._project_input()

    def save_review(self, collection, token, ids, source=None, created=None):
        """Record a fixed review set, the view it covers (``source``) and when it was made."""
        self.conn.execute("INSERT INTO library_reviews VALUES (?,?)", (collection, token))
        self.conn.executemany("INSERT INTO library_review_members VALUES (?,?)",
                              ((collection, pid) for pid in ids))
        if created is not None:
            self.conn.execute("DELETE FROM library_review_sources WHERE token NOT IN (SELECT token FROM library_reviews)")
            self.conn.execute("INSERT INTO library_review_sources VALUES (?,?,?)", (token, source, created))

    # Count what the review tools will show: members that are still in the library.
    _REVIEW_COLUMNS = """c.id AS collection, c.name, r.token AS review, c.import_recorded_at AS imported,
            s.created, (SELECT COUNT(*) FROM library_review_members m JOIN photos p ON p.id=m.photo_id
                WHERE m.collection_id=r.collection_id AND (p.folder_id IN (SELECT folder_id FROM library_folders)
                    OR p.id IN (SELECT photo_id FROM library_photos))) AS count
            FROM library_reviews r JOIN collections c ON c.id=r.collection_id
            LEFT JOIN library_review_sources s ON s.token=r.token"""

    def reviews(self, owner):
        return [dict(row) for row in self.conn.execute(
            f"SELECT {self._REVIEW_COLUMNS} WHERE c.workspace_id=? ORDER BY c.id DESC", (owner,))]

    def review_of(self, owner, source):
        """The newest fixed review set made from the whole of one view, if it still has photos."""
        row = self.conn.execute(
            f"""SELECT * FROM (SELECT {self._REVIEW_COLUMNS} WHERE c.workspace_id=? AND s.source=?)
                WHERE count > 0 ORDER BY created DESC, collection DESC LIMIT 1""", (owner, source)).fetchone()
        return dict(row) if row else None

    def tools_read_library(self, owner):
        """Whether the review tools, opened with no review set, read every library photo.

        They read the catalog's folder and photo grants. A library folder or an
        individually kept photo can lack one, and the tools then show fewer photos.
        """
        return not self.conn.execute("""
            SELECT 1 FROM library_folders l WHERE NOT EXISTS (
                SELECT 1 FROM main.workspace_folders w WHERE w.workspace_id=:owner AND w.folder_id=l.folder_id)
            UNION ALL
            SELECT 1 FROM library_photos l JOIN photos p ON p.id=l.photo_id WHERE NOT EXISTS (
                SELECT 1 FROM main.workspace_photos w WHERE w.workspace_id=:owner AND w.photo_id=l.photo_id)
              AND NOT EXISTS (
                SELECT 1 FROM main.workspace_folders w WHERE w.workspace_id=:owner AND w.folder_id=p.folder_id)
            LIMIT 1""", {"owner": owner}).fetchone()

    def whole_collection(self, owner):
        """The catalog's collection whose rules keep every photo, or None.

        ID Conflicts reads one collection, so the Library hands it this one to
        show the whole library. A renamed copy counts and an edited one does not.
        """
        row = self.conn.execute("""
            SELECT id FROM collections
            WHERE workspace_id=? AND visual_json IS NULL AND length(rules) < 64
              AND json_valid(rules) AND json(rules)='[{"field":"all"}]'
            ORDER BY id LIMIT 1""", (owner,)).fetchone()
        return int(row[0]) if row else None

    def review_members(self, collection):
        return [row[0] for row in self.conn.execute(
            "SELECT photo_id FROM library_review_members WHERE collection_id=? ORDER BY photo_id", (collection,)
        )]

    def review_target(self, token):
        row = self.conn.execute("""
            SELECT c.workspace_id, r.collection_id FROM library_reviews r
            JOIN collections c ON c.id=r.collection_id WHERE r.token=?
        """, (token,)).fetchone()
        return (int(row[0]), int(row[1])) if row else None

    def bind_review(self, token):
        target = self.review_target(token)
        if not target:
            return None
        # Never interpolate the URL token. The two numeric keys come from the
        # catalog, and SQLite cannot parameterize a view definition.
        owner, collection = target
        self.conn.execute(f"""CREATE TEMP VIEW library_input AS
            SELECT photo_id, {owner} AS workspace_id FROM main.library_review_members
            WHERE collection_id={collection}""")
        self._project_input()
        return owner

    def bind_import_review(self, owner, review):
        """Project the run on a private request or job connection for evidence readers."""
        if not self.conn.execute("""
            SELECT 1 FROM import_reviews r JOIN import_review_members m ON m.review_id=r.id
            WHERE r.id=? AND r.workspace_id=? AND m.library=1 LIMIT 1
        """, (review, owner)).fetchone():
            return False
        if self.conn.execute("SELECT 1 FROM sqlite_temp_master WHERE name='library_input'").fetchone():
            raise ValueError("Open the import review in its own window.")
        # The owner and review are numeric database keys. Main workspace
        # membership still governs any ordinary imports in a mixed run.
        self.conn.execute(f"""CREATE TEMP VIEW library_input AS
            SELECT m.photo_id, {int(owner)} AS workspace_id FROM main.import_review_members m
            WHERE m.review_id={int(review)} AND (m.library=1 OR EXISTS (
                SELECT 1 FROM main.photo_workspace_visibility v
                WHERE v.workspace_id={int(owner)} AND v.photo_id=m.photo_id))""")
        self._project_input()
        return True

    def _project_input(self):
        self.conn.execute("""CREATE TEMP VIEW photo_workspace_visibility AS
            SELECT i.photo_id, p.folder_id, i.workspace_id FROM library_input i
            JOIN photos p ON p.id=i.photo_id
            WHERE p.folder_id IN (SELECT folder_id FROM main.library_folders)
               OR p.id IN (SELECT photo_id FROM main.library_photos)""")
        self.conn.execute("""CREATE TEMP VIEW workspace_visible_folders AS
            SELECT DISTINCT folder_id, workspace_id, 1 AS is_root FROM photo_workspace_visibility""")
        self.conn.execute("""CREATE TEMP VIEW workspace_photos AS
            SELECT workspace_id, photo_id FROM photo_workspace_visibility""")
        self.conn.execute("""CREATE TEMP VIEW workspace_folders AS
            SELECT workspace_id, folder_id, is_root FROM workspace_visible_folders WHERE 0""")

    def previous_sites(self):
        return self.conn.execute("""
            SELECT p.*,w.name FROM library_previous_sites p LEFT JOIN library_origins w ON w.id=p.origin
            WHERE NOT EXISTS (SELECT 1 FROM library_sites s WHERE s.destination=p.destination)
            ORDER BY p.destination,p.origin
        """)

    def register_output(self, path):
        self.conn.execute("INSERT OR IGNORE INTO library_outputs VALUES (?)", (path,))

    def sites(self):
        return self.conn.execute("SELECT * FROM library_sites ORDER BY updated DESC").fetchall()

    def save_site(self, destination, source, settings, now):
        self.conn.execute("""INSERT INTO library_sites VALUES (?,?,?,?)
            ON CONFLICT(destination) DO UPDATE SET source=excluded.source,
                settings=excluded.settings, updated=excluded.updated""", (destination, source, settings, now))

    def sources(self):
        return [dict(row) for row in self.conn.execute("SELECT * FROM library_sources ORDER BY path")]

    def source_by_id(self, key):
        row = self.conn.execute("SELECT * FROM library_sources WHERE id=?", (key,)).fetchone()
        if not row:
            raise ValueError("Folder is no longer watched")
        return dict(row)

    def previous_roots(self):
        return [r[0] for r in self.conn.execute("""
            SELECT DISTINCT f.path FROM folders f JOIN workspace_folders w ON w.folder_id=f.id
            WHERE w.is_root=1 AND NOT EXISTS (SELECT 1 FROM library_sources s WHERE s.path=f.path)
            ORDER BY f.path
        """)]

    def latest_import(self):
        return self.conn.execute("SELECT coalesce(max(id),0) FROM photos").fetchone()[0]

    def existing_files(self, paths):
        # A previously unlinked record at the same path can still own edits.
        # A watcher must never silently reactivate it as a new photograph.
        return {r[0] for r in self.conn.execute("""
            SELECT json_extract(batch.value,'$[2]') FROM json_each(?) batch
            JOIN folders f ON f.path=json_extract(batch.value,'$[0]')
            JOIN photos p ON p.folder_id=f.id AND p.filename=json_extract(batch.value,'$[1]')
        """,
            (json.dumps([(*os.path.split(path), path) for path in paths]),))}

    def catalog_paths(self, root):
        prefix = os.path.join(root, "")
        return self.conn.execute(f"""
            SELECT p.id, p.filename, p.companion_path, f.path AS folder_path
            FROM folders f JOIN photos p ON p.folder_id=f.id
            WHERE (f.path=? OR substr(f.path,1,length(?))=?) AND {_VISIBLE}
        """, (root, prefix, prefix))

    def configure_source(self, key, source):
        args = [source[k] for k in ('path','identity','mode','recursive','exclusions','process_id')]
        if key is None:
            return self.conn.execute("""
                INSERT INTO library_sources(path,identity,mode,recursive,exclusions,process_id)
                VALUES (?,?,?,?,?,?)
            """, args).lastrowid
        self.conn.execute("""UPDATE library_sources SET path=?,identity=?,mode=?,recursive=?,exclusions=?,
            process_id=?,revision=revision+1,checked=NULL,status=NULL WHERE id=?""", [*args, key])
        return key

    def stop_source(self, key):
        self.conn.execute("DELETE FROM library_sources WHERE id=?", (key,))

    def source_result(self, source, now, status, job):
        self.conn.execute("""UPDATE library_sources SET checked=?,status=?,job=coalesce(?,job)
            WHERE id=? AND revision=?""", (now, status, job, source['id'], source['revision']))

    def outputs(self):
        return [row[0] for row in self.conn.execute("""
            SELECT destination FROM library_sites
            UNION SELECT destination FROM library_previous_sites
            UNION SELECT path FROM library_outputs
            UNION SELECT staging_destination FROM pending_archives
            UNION SELECT json_extract(result,'$.destination') FROM job_history
                WHERE type='export-site' AND json_valid(result)
            UNION SELECT CASE WHEN json_extract(config,'$.export_to_subfolder')
                       THEN rtrim(json_extract(config,'$.destination'),'/') || '/' || json_extract(config,'$.subfolder_name')
                       ELSE json_extract(config,'$.destination') END
                FROM job_history WHERE type IN ('export','publish-site') AND json_valid(config)
                AND json_extract(config,'$.destination') != ''
        """) if row[0]]

    def retain_photos(self, ids):
        ids = tuple(ids)
        self.conn.executemany("""INSERT OR IGNORE INTO workspace_photos(workspace_id,photo_id)
            SELECT c.id,p.id FROM catalog_settings c JOIN photos p ON p.id=?""", ((pid,) for pid in ids))
        self.conn.executemany("""INSERT INTO library_photos(photo_id,independent) SELECT id,1 FROM photos WHERE id=?
            ON CONFLICT(photo_id) DO UPDATE SET independent=1""", ((pid,) for pid in ids))

    def allow_edit_sync(self, context, ids):
        # The existing sync queue records a per-photo destination. Do not
        # grant a folder, or change any imported view, for a library edit.
        self.conn.execute("""INSERT OR IGNORE INTO workspace_sync_only_photos (workspace_id,photo_id)
            SELECT ?,value FROM json_each(?) WHERE value NOT IN
            (SELECT photo_id FROM main.photo_workspace_visibility WHERE workspace_id=?)""",
            (context, json.dumps(ids), context))
