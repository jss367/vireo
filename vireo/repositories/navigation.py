"""Workspace facets and their matching predicates for Browse and Highlights."""

import re
from datetime import date

# Capture days use the camera's local calendar, even with a UTC offset.
# Validate the date portion separately so SQLite cannot shift it across midnight.
_DAY = """CASE WHEN date(substr(p.timestamp, 1, 10), '+0 days') = substr(p.timestamp, 1, 10)
                AND substr(p.timestamp, 1, 4) != '0000' THEN substr(p.timestamp, 1, 10) END"""

# Resolve a place by its assigned identity, never a folder or a GPS guess.
# Place IDs are unique. Unlinked location keywords keep their local identity.
# UNION terminates malformed cycles.
_PLACES = """
    tags AS (
        SELECT id, name, parent_id,
               COALESCE('place:' || NULLIF(place_id, ''), 'keyword:' || id) AS identity
        FROM keywords WHERE type = 'location'
    ),
    places AS (
        SELECT t.identity, t.name, parent.identity AS parent
        FROM tags t LEFT JOIN tags parent ON parent.id = t.parent_id
    ),
    lineage(kid, identity) AS (
        SELECT id, identity FROM tags
        UNION
        SELECT l.kid, p.parent FROM lineage l JOIN places p USING (identity)
        WHERE p.parent IS NOT NULL
    )"""


def place_condition(op, value):
    if op == "unassigned" and value == "none":
        return ("""NOT EXISTS (SELECT 1 FROM photo_keywords pk JOIN keywords k ON k.id = pk.keyword_id
                                WHERE pk.photo_id = p.id AND k.type = 'location')""", [])
    if (op not in ("under", "only") or not isinstance(value, str)
            or not re.fullmatch(r"(?:place:.+|keyword:[1-9][0-9]*)", value)):
        raise ValueError("Invalid place selection")
    sql = f"""WITH RECURSIVE {_PLACES}
              SELECT photo_id FROM photo_keywords WHERE keyword_id IN (
                  SELECT kid FROM lineage WHERE identity = ?)"""
    params = [value]
    if op == "only":
        sql += """ EXCEPT SELECT photo_id FROM photo_keywords WHERE keyword_id IN (
                      SELECT l.kid FROM lineage l JOIN tags t ON t.id = l.kid
                      WHERE l.identity = ? AND t.identity != l.identity)"""
        params.append(value)
    return f"p.id IN ({sql})", params


def date_condition(op, value):
    if op == "unassigned" and value == "none":
        return f"({_DAY}) IS NULL", []
    if op != "under" or not isinstance(value, str) or not re.fullmatch(r"[0-9]{4}(?:-[0-9]{2}){0,2}", value):
        raise ValueError("Invalid capture date")
    start = date.fromisoformat(value + {4: "-01-01", 7: "-01", 10: ""}[len(value)])
    return f"substr(({_DAY}), 1, ?) = ?", [len(value), start.isoformat()[:len(value)]]


def folder_condition(op, value):
    if op != "exact" or type(value) is not int or not 0 < value < 2**63:
        raise ValueError("Invalid folder selection")
    return "p.folder_id = ?", [value]


def date_counts(conn, query, params):
    return conn.execute(f"""
        SELECT {_DAY} AS day, COUNT(*) AS total
        FROM ({query}) s JOIN photos p ON p.id = s.id GROUP BY day
    """, params).fetchall()


def folder_counts(conn, query, params):
    return conn.execute(f"""
        SELECT p.folder_id AS id, COUNT(*) AS total, MAX({_DAY}) AS latest
        FROM ({query}) s JOIN photos p ON p.id = s.id GROUP BY p.folder_id
    """, params).fetchall()


def place_counts(conn, query, params):
    return conn.execute(f"""
        WITH RECURSIVE scoped AS ({query}), {_PLACES},
        members AS (
            SELECT s.id, t.id AS kid, t.identity
            FROM scoped s JOIN photo_keywords pk ON pk.photo_id = s.id
            JOIN tags t ON t.id = pk.keyword_id
        ),
        counts AS (
            SELECT l.identity, COUNT(DISTINCT m.id) AS total,
                   COUNT(DISTINCT CASE WHEN m.identity != l.identity THEN m.id END) AS below
            FROM members m JOIN lineage l ON l.kid = m.kid GROUP BY l.identity
        )
        SELECT c.identity, p.name, p.parent, c.total, c.below
        FROM counts c JOIN places p USING (identity)
        UNION ALL
        SELECT 'none', 'No place tag', NULL, COUNT(*), 0
        FROM scoped WHERE id NOT IN (SELECT id FROM members)
        UNION ALL
        SELECT 'total', NULL, NULL, COUNT(*), 0 FROM scoped
    """, params).fetchall()


def group_label(group, alias="p"):
    """One group per card. Keep co-occurring labels together to avoid double selection."""
    if group == "day":
        return f"coalesce(({_DAY.replace('p.', alias + '.')}), 'Unknown date')"
    if group == "folder":
        return f"(SELECT path FROM folders WHERE id = {alias}.folder_id)"
    if group == "place":
        where = "k.type = 'location'"
        name = "COALESCE(parent.name || ' › ', '') || k.name"
        join = "LEFT JOIN keywords parent ON parent.id = k.parent_id AND parent.type = 'location'"
        empty = "No place tag"
    elif group == "species":
        where = "(k.type = 'taxonomy' OR k.is_species = 1)"
        name = "COALESCE(t.common_name, t.name, k.name)"
        join = """LEFT JOIN taxa t ON t.id = CASE WHEN k.source_taxon_id IS NULL THEN k.taxon_id
                  ELSE (SELECT id FROM taxa WHERE inat_id = k.source_taxon_id) END"""
        empty = "No identification"
    else:
        raise ValueError("Unknown photo grouping")
    return f"""COALESCE((SELECT group_concat(label, ' · ') FROM (
                SELECT DISTINCT {name} AS label
                FROM photo_keywords pk JOIN keywords k ON k.id = pk.keyword_id
                {join} WHERE pk.photo_id = {alias}.id AND {where} ORDER BY label
            )), '{empty}')"""


def grouped_order(sort, alias="p"):
    if not sort:
        return "", sort
    group, sep, base = sort.partition(":")
    if not sep or group not in ("day", "folder", "place", "species"):
        return "", sort
    return group_label(group, alias), base
