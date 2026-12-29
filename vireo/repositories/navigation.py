"""Workspace facets and their matching predicates for Browse and Highlights."""

import json
import re
from datetime import date

from repositories.audit_coverage import date_coverage, subject_settings

# Capture days use the camera's local calendar, even with a UTC offset.
# Validate the date portion separately so SQLite cannot shift it across midnight.
_DAY = """CASE WHEN date(substr(p.timestamp, 1, 10), '+0 days') = substr(p.timestamp, 1, 10)
                AND substr(p.timestamp, 1, 4) != '0000' THEN substr(p.timestamp, 1, 10) END"""

# Resolve a place by its assigned identity, never a folder or a GPS guess.
# Place IDs are unique. Unlinked location keywords keep their local identity.
# Follow parent_id by primary key. Joining on a constructed identity would
# scan the location tags at every step. UNION terminates malformed cycles.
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
    lineage(kid, identity, parent_id) AS (
        SELECT id, identity, parent_id FROM tags
        UNION
        SELECT l.kid, p.identity, p.parent_id FROM lineage l JOIN tags p ON p.id = l.parent_id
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
    if op == "range" and isinstance(value, str):
        start, separator, end = value.partition("/")
        if not separator or not (start or end):
            raise ValueError("Choose a start or end date")
        for bound in (start, end):
            if bound and date.fromisoformat(bound).isoformat() != bound:
                raise ValueError("Invalid capture date")
        if start and end and start > end:
            raise ValueError("The end date precedes the start date")
        # Keep the timestamp index usable and include the entire final camera day.
        predicates = [f"({_DAY}) IS NOT NULL"]
        params = []
        if start:
            predicates.append("p.timestamp >= ?")
            params.append(start)
        if end and end != date.max.isoformat():
            predicates.append("p.timestamp < ?")
            params.append((date.fromisoformat(end) + date.resolution).isoformat())
        return "(" + " AND ".join(predicates) + ")", params
    if op == "days" and isinstance(value, str):
        return _days_condition(value)
    if op != "under" or not isinstance(value, str) or not re.fullmatch(r"[0-9]{4}(?:-[0-9]{2}){0,2}", value):
        raise ValueError("Invalid capture date")
    start = date.fromisoformat(value + {4: "-01-01", 7: "-01", 10: ""}[len(value)])
    # The validated ISO prefix is a literal. GLOB can seek directly to its
    # timestamp range while the calendar check still rejects invalid dates.
    return f"(p.timestamp GLOB ? AND ({_DAY}) IS NOT NULL)", [start.isoformat()[:len(value)] + "*"]


# A day set joins one timestamp span per run of consecutive days, so the
# number of bound parameters stays within SQLite's limit.
_MAX_DAY_RUNS = 1000


def _any_of(terms):
    """Join ``terms`` with OR as a balanced tree.

    A flat ``a OR b OR c ...`` chain nests one level per term and would exceed
    SQLite's default expression depth (1,000) for large day sets. Balanced
    grouping keeps the depth logarithmic while SQLite still splits every OR
    term for index use, since parentheses add no node to its expression tree.
    """
    if len(terms) == 1:
        return terms[0]
    middle = len(terms) // 2
    return f"({_any_of(terms[:middle])} OR {_any_of(terms[middle:])})"


def _days_condition(value):
    """Match photos taken on any of the comma-separated camera days in ``value``."""
    days = set()
    for text in value.split(","):
        try:
            day = date.fromisoformat(text)
        except ValueError:
            raise ValueError("Invalid capture date") from None
        if day.isoformat() != text:
            raise ValueError("Invalid capture date")
        days.add(day)
    runs: list[list[date]] = []
    for day in sorted(days):
        if runs and runs[-1][1] + date.resolution == day:
            runs[-1][1] = day
        else:
            runs.append([day, day])
    if len(runs) > _MAX_DAY_RUNS:
        raise ValueError(f"Choose at most {_MAX_DAY_RUNS:,} separate runs of days")
    spans, params = [], []
    for first, last in runs:
        params.append(first.isoformat())
        if last == date.max:
            spans.append("p.timestamp >= ?")
        else:
            spans.append("(p.timestamp >= ? AND p.timestamp < ?)")
            params.append((last + date.resolution).isoformat())
    return f"(({_any_of(spans)}) AND ({_DAY}) IS NOT NULL)", params


def folder_condition(op, value):
    """Match photos in the chosen folders, or with ``under`` in their subfolders too.

    ``value`` is a list of folder ids or one bare id, which is how a view
    holds a single chosen folder.
    """
    if op == "under" and type(value) is int:
        value = [value]
    if isinstance(value, list) and value and all(type(i) is int and 0 < i < 2**63 for i in value):
        if op == "exact":
            return "p.folder_id IN (SELECT value FROM json_each(?))", [json.dumps(value)]
        if op == "under":
            return """p.folder_id IN (
                WITH RECURSIVE branches(id) AS (
                    SELECT value FROM json_each(?) UNION
                    SELECT f.id FROM folders f JOIN branches b ON f.parent_id=b.id
                ) SELECT id FROM branches
            )""", [json.dumps(value)]
    if op != "exact" or type(value) is not int or not 0 < value < 2**63:
        raise ValueError("Invalid folder selection")
    return "p.folder_id = ?", [value]


def date_counts(conn, query, params, config):
    # Validate each distinct local day once. The outer grouping also merges
    # missing and malformed prefixes into the single Unknown date bucket.
    return conn.execute(f"""
        SELECT {_DAY} AS day, SUM(n) AS total, SUM(audited) AS audited,
               substr(MAX(latest), 1, 10) AS last_audit
        FROM (
            SELECT substr(s.timestamp, 1, 10) AS timestamp, COUNT(*) AS n,
                   SUM(s.audited) AS audited, MAX(s.latest) AS latest
            FROM ({date_coverage(query)}) s
            GROUP BY 1
        ) p GROUP BY day
    """, [subject_settings(config), *params]).fetchall()


def folder_counts(conn, query, params):
    return conn.execute(f"""
        SELECT p.folder_id AS id, COUNT(*) AS total, MAX({_DAY}) AS latest
        FROM ({query}) p GROUP BY p.folder_id
    """, params).fetchall()


def tag_combinations(query, predicate):
    """Group photos before expanding ancestry, including photos with several tags.

    The navigation query returns each eligible ID once. Count that set once
    for the denominator, then let SQLite start from the keyword index for
    sparse tags or the filtered photos for narrow views. Each group carries
    its photo count only once to each distinct ancestor.
    """
    return f"""
        scoped AS NOT MATERIALIZED ({query}),
        totals AS MATERIALIZED (SELECT COUNT(*) AS n FROM scoped),
        tagged AS (
            SELECT json_group_array(pk.keyword_id) AS ids
            FROM photo_keywords pk JOIN keywords k ON k.id = pk.keyword_id
            JOIN scoped s ON s.id = pk.photo_id
            WHERE {predicate}
            GROUP BY pk.photo_id
        ),
        combinations AS MATERIALIZED (
            SELECT ids, COUNT(*) AS weight FROM tagged GROUP BY ids
        ),
        coverage AS (
            SELECT n, n - (SELECT COALESCE(SUM(weight), 0) FROM combinations) AS untagged
            FROM totals
        )"""


def place_counts(conn, query, params):
    combinations = tag_combinations(query, "k.type = 'location'")
    return conn.execute(f"""
        WITH RECURSIVE {combinations}, {_PLACES},
        paths AS (
            SELECT l.identity, c.weight, MAX(t.identity != l.identity) AS below
            FROM combinations c JOIN json_each(c.ids) j
            JOIN tags t ON t.id = j.value JOIN lineage l ON l.kid = t.id
            GROUP BY c.ids, l.identity
        ),
        counts AS (
            SELECT identity, SUM(weight) AS total, SUM(weight * below) AS below
            FROM paths GROUP BY identity
        )
        SELECT c.identity, p.name, p.parent, c.total, c.below
        FROM counts c JOIN places p USING (identity)
        UNION ALL
        SELECT 'none', 'No place tag', NULL, untagged, 0 FROM coverage
        UNION ALL
        SELECT 'total', NULL, NULL, n, 0 FROM coverage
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
