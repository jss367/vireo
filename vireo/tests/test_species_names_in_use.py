"""One species keeps the name the catalog already has for it."""

import pytest
from services import keyword_tagging, photo_ingest, species_choices, workspace_folders


@pytest.fixture
def kestrel(db):
    for row in (
        (1, 4672, "Falco tinnunculus", "Common Kestrel", "species"),
        (2, 145245, "Setophaga coronata", "Yellow-rumped Warbler", "species"),
        (3, 1, "Turdus migratorius", "American Robin", "species"),
        (4, 5, "Erithacus rubecula", "European Robin", "species"),
    ):
        db.conn.execute("INSERT INTO taxa (id, inat_id, name, common_name, rank) VALUES (?, ?, ?, ?, ?)", row)
    db.conn.executemany("INSERT INTO taxa_common_names (taxon_id, name, locale) VALUES (?, ?, 'en')", [
        (1, "common kestrel"), (1, "eurasian kestrel"), (2, "yellow-rumped warbler"),
        (3, "american robin"), (3, "robin"), (4, "european robin"), (4, "robin"),
    ])
    db.commit()
    return db


def _taxon(db, kid):
    return db.conn.execute("SELECT taxon_id FROM keywords WHERE id = ?", (kid,)).fetchone()[0]


def test_confirming_another_name_of_a_species_reuses_its_keyword(kestrel):
    kid = kestrel.keywords.add("Common kestrel", is_species=True)
    assert kestrel.keyword_taxa.resolve_species_display("Eurasian Kestrel") == "Common kestrel"
    assert kestrel.keywords.add("Eurasian Kestrel", is_species=True) == kid


def test_a_name_already_held_by_a_keyword_keeps_it(kestrel):
    first = kestrel.keywords.add("Common kestrel", is_species=True)
    second = kestrel.conn.execute(
        "INSERT INTO keywords (name, type, is_species, taxon_id) VALUES ('Eurasian kestrel', 'taxonomy', 1, 1)",
    ).lastrowid
    assert kestrel.keyword_taxa.resolve_species_display("Eurasian Kestrel") == "Eurasian kestrel"
    assert kestrel.keywords.add("Eurasian Kestrel", is_species=True) == second != first


def test_a_more_specific_label_is_not_the_species_name(kestrel):
    label = kestrel.conn.execute(
        "INSERT INTO keywords (name, type, is_species, taxon_id) VALUES (\"Audubon's warbler\", 'taxonomy', 1, 2)",
    ).lastrowid
    assert kestrel.keywords.add("Yellow-rumped Warbler", is_species=True) != label


def test_a_name_two_species_share_matches_neither(kestrel):
    european = kestrel.keywords.add("European Robin", is_species=True)
    assert kestrel.keyword_taxa.species_name_in_use("Robin") is None
    assert kestrel.keywords.add("Robin", is_species=True) != european


def test_a_name_filed_in_a_hierarchy_is_reused_as_a_root_of_that_name(kestrel):
    birds = kestrel.keywords.add("Birds")
    kestrel.conn.execute(
        "INSERT INTO keywords (name, parent_id, type, is_species, taxon_id) "
        "VALUES ('Common kestrel', ?, 'taxonomy', 1, 1)", (birds,))
    kid = kestrel.keywords.add("Eurasian Kestrel", is_species=True)
    assert (kestrel.keywords.name_of(kid), _taxon(kestrel, kid)) == ("Common kestrel", 1)


def test_an_unconfirmed_photo_under_another_name_can_be_a_highlight(kestrel, tmp_path):
    db = kestrel
    folder = workspace_folders.add_folder(db, str(tmp_path), name="Falcons")
    tagged, guessed = (photo_ingest.add_photo(db, folder, f"{n}.jpg", ".jpg", 1, 1.0) for n in "ab")
    keyword_tagging.tag_photo(db, tagged, db.keywords.add("Common kestrel", is_species=True))
    [detection] = db.detections.save(guessed, [
        {"box": {"x": .3, "y": .3, "w": .3, "h": .3}, "confidence": .9, "category": "animal"},
    ], "megadetector-v6")
    db.predictions.add(detection, "Eurasian Kestrel", .95, "one")
    db.commit()
    with db.transaction():
        species_choices.choose_best(db, "Eurasian Kestrel", guessed, over=[tagged])
    assert db.species_curation.get_highlights(eligible_only=True) == {"Common kestrel": [guessed]}


def test_a_highlight_saved_before_the_name_was_in_use_stays_reachable(kestrel, tmp_path):
    db = kestrel
    folder = workspace_folders.add_folder(db, str(tmp_path), name="Falcons")
    photo = photo_ingest.add_photo(db, folder, "a.jpg", ".jpg", 1, 1.0)
    [detection] = db.detections.save(photo, [
        {"box": {"x": .3, "y": .3, "w": .3, "h": .3}, "confidence": .9, "category": "animal"},
    ], "megadetector-v6")
    db.predictions.add(detection, "Eurasian Kestrel", .95, "one")
    db.commit()
    with db.transaction():
        species_choices.choose_best(db, "Eurasian Kestrel", photo)
    db.keywords.add("Common kestrel", is_species=True)
    db.commit()
    assert db.keyword_taxa.resolve_species_display("Eurasian Kestrel") == "Eurasian Kestrel"
    assert db.species_curation.get_highlights(species="Eurasian Kestrel") == {"Eurasian Kestrel": [photo]}
    # Confirming the name keeps it too, so the highlight and the tag agree.
    kid = db.keywords.add("Eurasian Kestrel", is_species=True)
    assert db.keywords.name_of(kid) == "Eurasian Kestrel"
