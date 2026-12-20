"""Represented taxonomy. Both the facet and the rule walk up from tags.

UNION deduplicates (keyword, taxon) pairs, including in a cyclic reference
taxonomy. A source ID takes precedence even when its local row is missing.
"""

import re

from repositories.keyword_identity_sql import identity_sql

_TAGS = f"""
    tags AS (
        SELECT k.id AS kid, k.name AS spelling, {identity_sql()} AS identity,
               CASE WHEN k.source_taxon_id IS NOT NULL THEN src.id
                    ELSE k.taxon_id END AS taxon_id
        FROM keywords k
        LEFT JOIN taxa src ON src.inat_id = k.source_taxon_id
        WHERE k.type = 'taxonomy' OR k.is_species = 1
    )"""


def _lineage(restriction=""):
    return f"""
    lineage(kid, taxon_id, identity) AS (
        SELECT kid, taxon_id, identity FROM tags {restriction}
        UNION
        SELECT l.kid, parent.id,
               COALESCE('inat:' || parent.inat_id, 'taxon:' || parent.id)
        FROM lineage l JOIN taxa child ON child.id = l.taxon_id
        JOIN taxa parent ON parent.id = child.parent_id
    )"""


def species_condition(op, value):
    """Return a noncorrelated membership subquery for the existing rule compiler."""
    if op == "unassigned" and value == "none":
        return ("""NOT EXISTS (SELECT 1 FROM photo_keywords pk
                    JOIN keywords k ON k.id = pk.keyword_id
                    WHERE pk.photo_id = p.id AND (k.type = 'taxonomy' OR k.is_species = 1))""", [])
    if (op not in ("under", "exact", "only") or not isinstance(value, str)
            or not re.fullmatch(r"(?:inat|taxon|keyword):[1-9][0-9]*", value)):
        raise ValueError("Invalid species navigation rule")
    direct = "SELECT kid FROM tags WHERE identity = ?"
    if op == "under":
        ids = "SELECT kid FROM lineage WHERE identity = ?"
    else:
        ids = direct
    sql = f"""WITH RECURSIVE {_TAGS}, {_lineage()}
              SELECT photo_id FROM photo_keywords WHERE keyword_id IN ({ids})"""
    params = [value]
    if op == "only":
        sql += """ EXCEPT SELECT photo_id FROM photo_keywords WHERE keyword_id IN (
                       SELECT l.kid FROM lineage l JOIN tags k ON k.kid = l.kid
                       WHERE l.identity = ? AND k.identity != l.identity)"""
        params.append(value)
    return f"p.id IN ({sql})", params


def species_counts(conn, query, params):
    """Roll up photo counts once per distinct combination of tags.

    A burst of 500 identically tagged photos walks each ancestor once with
    weight 500. Multiple paths to that ancestor still contribute only 500.
    The empty tag array accounts for photos with no identification.
    """
    rows = conn.execute(f"""
        WITH RECURSIVE scoped AS ({query}), {_TAGS},
        combinations AS MATERIALIZED (
            SELECT (
                SELECT json_group_array(pk.keyword_id)
                FROM photo_keywords pk JOIN keywords k ON k.id = pk.keyword_id
                WHERE pk.photo_id = s.id AND (k.type = 'taxonomy' OR k.is_species = 1)
            ) AS ids, COUNT(*) AS weight
            FROM scoped s GROUP BY ids
        ),
        members AS MATERIALIZED (
            SELECT c.ids, c.weight, k.kid, k.identity, k.spelling
            FROM combinations c JOIN json_each(c.ids) j JOIN tags k ON k.kid = j.value
        ),
        {_lineage("WHERE kid IN (SELECT kid FROM members)")},
        paths AS (
            SELECT l.identity, l.taxon_id, m.weight,
                   MAX(m.identity != l.identity) AS below,
                   MAX(m.identity = l.identity) AS direct
            FROM members m JOIN lineage l ON l.kid = m.kid
            GROUP BY m.ids, l.identity, l.taxon_id
        ),
        counts AS (
            SELECT identity, taxon_id, SUM(weight) AS total,
                   SUM(weight * below) AS below, SUM(weight * direct) AS direct
            FROM paths GROUP BY identity, taxon_id
        ),
        labels AS (
            SELECT identity, json_group_array(DISTINCT spelling)
                FILTER (WHERE spelling IS NOT NULL) AS aliases
            FROM members GROUP BY identity
        )
        SELECT c.*, COALESCE(labels.aliases, '[]') AS aliases,
               t.parent_id, t.name, t.common_name, t.rank FROM counts c
        LEFT JOIN labels USING (identity)
        LEFT JOIN taxa t ON t.id = c.taxon_id
        UNION ALL
        SELECT 'none', NULL, weight, 0, 0, '[]', NULL, NULL, NULL, NULL
        FROM combinations WHERE ids = '[]'
        UNION ALL
        SELECT 'total', NULL, COALESCE(SUM(weight), 0), 0, 0, '[]', NULL, NULL, NULL, NULL
        FROM combinations
    """, params)
    return [dict(row) for row in rows]
