"""Reviewed iNaturalist to eBird/Clements v2026 relationships for bird names."""
from repositories.bird_names import names_for_taxa, verified
from repositories.bird_names import relationships as _relationships


def reviewed_relationship(entry):
    return verified(_relationships(), entry.get("inat_id"), entry.get("scientific_name"),
                    entry.get("taxon_rank"), (entry.get("taxonomic_class") or {}).get("name"))


def catalog_names(db, *, by_inat=False):
    """Map local or iNaturalist IDs to reviewed names valid in this taxonomy snapshot."""
    return names_for_taxa(db.taxa, _relationships(), by_inat=by_inat)


def add_ebird_names(entries):
    for entry in entries:
        relation = reviewed_relationship(entry)
        if relation and relation["relationship"] == "match":
            entry["ebird_common_name"] = relation["targets"][0]["common_name"]
        elif relation and relation["relationship"] == "split review":
            entry["ebird_split"] = [target["common_name"] for target in relation["targets"]]
