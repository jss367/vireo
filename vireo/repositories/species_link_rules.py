"""Whether a keyword's name alone is enough to call it a species.

iNaturalist lists a common name for almost everything alive, so ordinary words
match some taxon: Sunrise is a fish, Saturn a butterfly, Joey another name for
a reef fish, and Alice, Car and Virginia are genera. A keyword that nobody said
was a species is linked on its name only when the name is unlikely to mean
anything else:

- a scientific name of two or more words, or the scientific name of a family
  or a higher rank;
- a taxon's preferred common name when it has two or more words;
- for a bird, mammal, reptile or amphibian, any listed name of two or more
  words, or one word of the preferred name ("Horse" for Domestic Horse);
- for a family or a higher rank, its preferred name in the singular or plural,
  and for one of those animals any listed name ("Shorebirds");
- any listed name of a taxon that belongs to a taxon the keyword is filed
  under ("Cow" under Mammals).

A species the user or a classifier confirmed is a stated identification and
does not pass through here.
"""

from __future__ import annotations

import re
import sqlite3
from collections.abc import Collection, Mapping
from dataclasses import dataclass
from typing import Any

from keyword_normalization import keyword_match_key

_TETRAPODS = frozenset({"aves", "mammalia", "reptilia", "amphibia"})
_HIGH_RANKS = frozenset({"kingdom", "phylum", "class", "order", "family"})


@dataclass(frozen=True)
class NamedTaxon:
    """The taxon a keyword name matched, with its ancestors' scientific names."""

    scientific_name: str
    common_name: str
    rank: str
    ancestors: frozenset[str]

    @classmethod
    def from_taxonomy(cls, entry: Mapping[str, Any]) -> NamedTaxon:
        """The taxon a ``taxonomy.Taxonomy.lookup`` result describes."""
        return cls(
            entry.get("scientific_name") or "", entry.get("common_name") or "",
            entry.get("rank") or "",
            frozenset(_words(name) for name in entry.get("lineage_names") or ()),
        )


def _words(name: str) -> str:
    """``name`` for comparison: case, punctuation and spacing do not count."""
    key = re.sub(r"['’‘`ʻʼ]", "", keyword_match_key(name).casefold())
    return " ".join(re.sub(r"\W+", " ", key).split())


def _singular(words: str) -> str:
    return words.removesuffix("s")


def names_taxon_plainly(name: str, taxon: NamedTaxon, filed_under: Collection[str] = ()) -> bool:
    """Whether ``name`` can be linked to ``taxon`` without anyone confirming it.

    ``filed_under`` holds the scientific names of the taxa the keyword's
    ancestors are linked to.
    """
    words = _words(name)
    several = " " in words
    scientific, common = _words(taxon.scientific_name), _words(taxon.common_name)
    high_rank = taxon.rank in _HIGH_RANKS
    if any(_words(parent) in taxon.ancestors for parent in filed_under):
        return True
    if words == scientific:
        return several or high_rank
    if words == common and several:
        return True
    if high_rank and _singular(words) == _singular(common):
        return True
    if taxon.rank == "genus" or not taxon.ancestors & _TETRAPODS:
        return False
    return several or high_rank or words in common.split()


def taxon_named_plainly(
    conn: sqlite3.Connection, name: str, taxon_id: int | None, parent_id: int | None = None,
) -> bool:
    """``names_taxon_plainly`` for a row of ``taxa`` and a keyword under ``parent_id``."""
    if taxon_id is None:
        return False
    rows = conn.execute(
        """WITH RECURSIVE up(id, parent_id, name, common_name, rank, depth) AS (
               SELECT id, parent_id, name, common_name, rank, 0 FROM taxa WHERE id = ?
               UNION ALL
               SELECT t.id, t.parent_id, t.name, t.common_name, t.rank, up.depth + 1
               FROM taxa t JOIN up ON t.id = up.parent_id WHERE up.depth < 30)
           SELECT name, common_name, rank FROM up ORDER BY depth""",
        (taxon_id,),
    ).fetchall()
    if not rows:
        return False
    scientific, common, rank = rows[0]
    taxon = NamedTaxon(
        scientific or "", common or "", rank or "", frozenset(_words(row[0] or "") for row in rows[1:]),
    )
    return names_taxon_plainly(name, taxon, keyword_ancestor_taxa(conn, parent_id))


def keyword_ancestor_taxa(conn: sqlite3.Connection, parent_id: int | None) -> list[str]:
    """Scientific names of the taxa linked to a keyword's parent and its ancestors."""
    if parent_id is None:
        return []
    return [row[0] for row in conn.execute(
        """WITH RECURSIVE up(parent_id, type, taxon_id, depth) AS (
               SELECT parent_id, type, taxon_id, 0 FROM keywords WHERE id = ?
               UNION ALL
               SELECT k.parent_id, k.type, k.taxon_id, up.depth + 1
               FROM keywords k JOIN up ON k.id = up.parent_id WHERE up.depth < 30)
           SELECT t.name FROM up JOIN taxa t ON t.id = up.taxon_id WHERE up.type = 'taxonomy'""",
        (parent_id,),
    )]
