"""Taxon links for the species that conftest's seed tags on two photos."""


def link_seeded_species(db):
    """Link both tagged species to a taxon. The Highlights tab's Life List and
    the website checklist count only confirmed species that have one."""
    with db.transaction():
        for name, scientific in (("Red-tailed Hawk", "Buteo jamaicensis"),
                                 ("American Robin", "Turdus migratorius")):
            taxon = db.conn.execute(
                "INSERT INTO taxa (name, common_name, rank) VALUES (?, ?, 'species')", (scientific, name),
            ).lastrowid
            db.conn.execute("UPDATE keywords SET taxon_id=? WHERE name=?", (taxon, name))
