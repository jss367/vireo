"""Read reviewed bird names against the taxonomy in a catalog snapshot."""

import json
from functools import cache
from pathlib import Path


@cache
def relationships():
    return json.loads((Path(__file__).parents[1] / "data" / "ebird_names_v2026.json").read_text(encoding="utf-8"))


def verified(records, inat_id, scientific, rank, taxonomic_class):
    """A retained scientific name after a split cannot establish identity."""
    if rank != "species" or taxonomic_class != "Aves":
        return None
    relation = records.get(str(inat_id))
    if relation and relation["scientific_name"] == scientific:
        return relation
    return None


def names_for_taxa(taxa, records, *, by_inat=True):
    names = {}
    for row in taxa.lineages(map(int, records), []):
        relation = verified(records, row["taxon_id"], row["scientific_name"], row["rank"], row["class_name"])
        if relation and relation["relationship"] == "match":
            names[row["taxon_id" if by_inat else "local_id"]] = relation["targets"][0]["common_name"]
    return names
