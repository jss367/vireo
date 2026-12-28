"""Represented taxonomy. Both the facet and the rule walk up from tags.

UNION deduplicates (keyword, taxon) pairs, including in a cyclic reference
taxonomy. A source ID takes precedence even when its local row is missing.
"""

import json
import re

from repositories.keyword_identity_sql import identity_sql
from repositories.navigation import tag_combinations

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


_GROUP_RANKS = ("kingdom", "phylum", "class", "order", "family", "genus")


def taxon_condition(op, value):
    """Match photos with a tag in any of the listed groups, or with none of them.

    ``not_in`` keeps photos without an identification, as the Species and
    Keyword filters do.
    """
    if (op not in ("in", "not_in") or not isinstance(value, list)
            or not all(isinstance(v, str) and re.fullmatch(r"(?:inat|taxon):[1-9][0-9]*", v) for v in value)):
        raise ValueError("Choose taxonomic groups from the list")
    if not value:
        return ("0" if op == "in" else "1"), []
    # One walk up the taxonomy serves every listed group.
    return f"""p.id {"NOT IN" if op == "not_in" else "IN"} (
        WITH RECURSIVE {_TAGS}, {_lineage()}
        SELECT photo_id FROM photo_keywords WHERE photo_id IS NOT NULL AND keyword_id IN (
            SELECT kid FROM lineage WHERE identity IN (SELECT value FROM json_each(?))))""", [json.dumps(value)]


def required_species_groups(rules):
    """The groups every photo of a rule tree must have a species in.

    One set of identities per condition that has to hold; a photo needs a
    species in at least one identity of each set. A condition that could be
    met another way (one side of an "any" group), an exclusion, and a name
    linked to no taxon require nothing.
    """
    if isinstance(rules, dict) and "rules" not in rules:
        field, op, value = rules.get("field"), rules.get("op"), rules.get("value")
        values = [value] if field == "species_branch" and op in ("under", "exact", "only") else (
            value if field == "taxon" and op == "in" else [])
        if not isinstance(values, list) or not values or not all(
                isinstance(v, str) and v.startswith(("inat:", "taxon:")) for v in values):
            return []
        return [frozenset(values)]
    mode = rules.get("mode", "all") if isinstance(rules, dict) else "all"
    children = rules["rules"] if isinstance(rules, dict) else rules
    if not isinstance(children, list) or mode not in ("all", "any"):
        return []
    found = [required_species_groups(child) for child in children]
    if mode == "all":
        return [group for groups in found for group in groups]
    return [frozenset().union(*(g for groups in found for g in groups))] if found and all(found) else []


def ancestor_identities(conn, identities):
    """``{identity: every taxon identity it is or sits below}``.

    Each taxon on the way up counts under both its ``inat:<id>`` and its
    ``taxon:<id>`` spelling. An identity with no local row is only itself.
    """
    found = {identity: {identity} for identity in identities}
    for origin, taxon_id, inat_id in conn.execute("""
        WITH RECURSIVE wanted(origin) AS (SELECT value FROM json_each(?)),
        up(origin, id, parent_id, inat_id) AS (
            SELECT origin, t.id, t.parent_id, t.inat_id FROM wanted
            JOIN taxa t ON t.inat_id = CAST(substr(origin, 6) AS INTEGER) WHERE origin LIKE 'inat:%'
            UNION
            SELECT origin, t.id, t.parent_id, t.inat_id FROM wanted
            JOIN taxa t ON t.id = CAST(substr(origin, 7) AS INTEGER) WHERE origin LIKE 'taxon:%'
            UNION
            SELECT up.origin, t.id, t.parent_id, t.inat_id FROM up JOIN taxa t ON t.id = up.parent_id
        )
        SELECT origin, id, inat_id FROM up""", [json.dumps(sorted(found))]):
        found[origin].add(f"taxon:{taxon_id}")
        if inat_id is not None:
            found[origin].add(f"inat:{inat_id}")
    return found


def shared_group(groups, ancestors):
    """The taxa a species must be at or below to belong to a view of ``groups``.

    Groups that overlap leave what they have in common, which in a taxonomy
    is the lower of each nested pair. Groups with nothing in common ask for
    photos holding one species of each, so each adds its own. A group that
    only widens another then adds nothing.
    """
    def under(taxon, group):
        return not ancestors[taxon].isdisjoint(group)

    common = set(groups[0])
    for group in groups[1:]:
        common = {t for t in common if under(t, group)} | {t for t in group if under(t, common)}
    if common:
        return common

    def inside(lower, upper):
        return all(under(taxon, upper) for taxon in lower)

    return {taxon for group in groups for taxon in group
            if not any(inside(other, group) and not inside(group, other) for other in groups)}


def taxon_choices(conn, query, params, q, limit):
    """The groups above species rank that the queried photos belong to, largest first."""
    groups = [row for row in species_counts(conn, query, params) if row["rank"] in _GROUP_RANKS]
    choices = []
    for row in groups:
        label = row["common_name"] or row["name"]
        detail = row["rank"] if label == row["name"] else f"{row['name']}, {row['rank']}"
        if not q or conn.execute("SELECT vireo_keyword_text_match(?, ?, 0, 0)", (f"{label} {detail}", q)).fetchone()[0]:
            choices.append({"value": row["identity"], "label": label, "detail": detail, "count": row["total"]})
    return sorted(choices, key=lambda c: (-c["count"], c["label"].casefold(), c["value"]))[:limit]


def species_counts(conn, query, params):
    """Roll up photo counts once per distinct combination of tags.

    A burst of 500 identically tagged photos walks each ancestor once with
    weight 500. Multiple paths to that ancestor still contribute only 500.
    Count untagged photos by subtraction, without building an empty JSON
    array per photo or walking taxonomy for missing tags.
    """
    combinations = tag_combinations(query, "k.type = 'taxonomy' OR k.is_species = 1")
    rows = conn.execute(f"""
        WITH RECURSIVE {combinations}, {_TAGS},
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
        SELECT 'none', NULL, untagged, 0, 0, '[]', NULL, NULL, NULL, NULL FROM coverage
        UNION ALL
        SELECT 'total', NULL, n, 0, 0, '[]', NULL, NULL, NULL, NULL FROM coverage
    """, params)
    return [dict(row) for row in rows]
