"""Which keyword names are linked to a species without anyone confirming them."""

import pytest
import schema
from db import Database
from repositories.species_link_rules import NamedTaxon, names_taxon_plainly

BIRD = ("Animalia", "Chordata", "Aves")
MAMMAL = ("Animalia", "Chordata", "Mammalia")
FISH = ("Animalia", "Chordata", "Actinopterygii")
INSECT = ("Animalia", "Arthropoda", "Insecta")


def _taxon(scientific, common, rank="species", lineage=BIRD):
    return NamedTaxon.from_taxonomy({
        "scientific_name": scientific, "common_name": common, "rank": rank, "lineage_names": list(lineage),
    })


@pytest.mark.parametrize("name, taxon", [
    ("Sunrise", _taxon("Aphareus sunrise", "Sunrise", lineage=FISH)),
    ("Joey", _taxon("Aplodactylus lophodon", "Rock Cale", lineage=FISH)),
    ("Hardhead", _taxon("Mylopharodon conocephalus", "Hardhead", lineage=FISH)),
    ("Saturn", _taxon("Zeuxidia amethystus", "Saturn", lineage=INSECT)),
    ("Red Centre", _taxon("Leucadendron discolor", "Piketberg Conebush", lineage=("Plantae",))),
    ("Maggie", _taxon("Gymnorhina tibicen", "Australian Magpie")),
    ("Alice", _taxon("Alice", None, "genus", INSECT)),
    ("Virginia", _taxon("Virginia", "Earthsnakes", "genus", ("Animalia", "Reptilia"))),
    ("Flora", _taxon("Plantae", "Plants", "kingdom", ())),
])
def test_an_ordinary_word_is_not_a_species(name, taxon):
    assert not names_taxon_plainly(name, taxon)


@pytest.mark.parametrize("name, taxon", [
    ("Osprey", _taxon("Pandion haliaetus", "Osprey")),
    ("Horse", _taxon("Equus caballus", "Domestic Horse", lineage=MAMMAL)),
    ("apapane", _taxon("Himatione sanguinea", "ʻApapane")),
    ("Eurasian kestrel", _taxon("Falco tinnunculus", "Common Kestrel")),
    ("western scrub jay", _taxon("Aphelocoma californica", "Western Scrub-Jay")),
    ("Zeuxidia amethystus", _taxon("Zeuxidia amethystus", "Saturn", lineage=INSECT)),
    ("Monarch butterfly", _taxon("Danaus plexippus", "Monarch Butterfly", lineage=INSECT)),
    ("bird", _taxon("Aves", "Birds", "class", ("Animalia", "Chordata"))),
    ("Shorebirds", _taxon("Charadriiformes", "Gulls and Allies", "order")),
    ("Columbidae", _taxon("Columbidae", "Pigeons and Doves", "family")),
])
def test_a_name_that_means_one_animal_is_linked(name, taxon):
    assert names_taxon_plainly(name, taxon)


def test_a_keyword_filed_under_the_animals_group_is_linked():
    cow = _taxon("Bos taurus", "Domestic Cattle", lineage=MAMMAL)
    assert not names_taxon_plainly("Cow", cow)
    assert names_taxon_plainly("Cow", cow, ["Mammalia"])
    assert not names_taxon_plainly("Cow", cow, ["Aves"])


class _Tax:
    def __init__(self, table):
        self.table = table

    def lookup(self, name):
        return self.table.get(name)


SATURN = {"taxon_id": 77, "scientific_name": "Zeuxidia amethystus", "common_name": "Saturn",
          "rank": "species", "lineage_names": list(INSECT)}
ROBIN = {"taxon_id": 12727, "scientific_name": "Turdus migratorius", "common_name": "American Robin",
         "rank": "species", "lineage_names": list(BIRD)}


@pytest.fixture
def taxa(db):
    for row in (
        (1, 3, "Aves", "Birds", "class", None),
        (2, 12727, "Turdus migratorius", "American Robin", "species", 1),
        (3, 47158, "Insecta", "Insects", "class", None),
        (4, 77, "Zeuxidia amethystus", "Saturn", "species", 3),
    ):
        db.conn.execute(
            "INSERT INTO taxa (id, inat_id, name, common_name, rank, parent_id) VALUES (?, ?, ?, ?, ?, ?)", row)
    db.commit()
    return _Tax({"Saturn": SATURN, "American Robin": ROBIN, "American robin": ROBIN})


def _kw(db, kid):
    row = db.conn.execute("SELECT type, is_species, taxon_id, type_chosen FROM keywords WHERE id = ?", (kid,))
    return tuple(row.fetchone())


def test_startup_and_new_keywords_leave_an_ordinary_word_alone(db, taxa):
    saturn, robin = db.keywords.add("Saturn"), db.keywords.add("American Robin")
    assert _kw(db, saturn) == ("general", 0, None, 0)
    assert _kw(db, robin) == ("taxonomy", 1, 2, 0)
    assert db.keyword_taxa.mark_species(taxa) == 0
    assert db.keywords.add("Saturn") == saturn
    assert _kw(db, saturn)[0] == "general"


def test_a_confirmed_species_is_linked_whatever_its_name(db, taxa):
    kid = db.keywords.add("Saturn", is_species=True)
    assert _kw(db, kid) == ("taxonomy", 1, 4, 0)


def test_the_type_the_user_chose_outlasts_every_taxonomy_pass(db, taxa):
    kid = db.keywords.add("American Robin")
    db.update_keyword(kid, type="general")
    assert _kw(db, kid) == ("general", 0, None, 1)
    assert db.keyword_taxa.mark_species(taxa) == 0
    assert db.keywords.add("American Robin") == kid
    db.update_keyword(kid, name="American robin")
    assert _kw(db, kid) == ("general", 0, None, 1)
    # Choosing Species again lets the pass link it.
    db.update_keyword(kid, type="taxonomy")
    assert db.keyword_taxa.mark_species(taxa) == 1
    assert _kw(db, kid) == ("taxonomy", 1, 2, 1)


def test_renaming_a_keyword_links_only_a_plain_name(db, taxa):
    kid = db.keywords.add("Planet")
    db.update_keyword(kid, name="Saturn")
    assert _kw(db, kid)[0] == "general"
    db.update_keyword(kid, name="American Robin")
    assert _kw(db, kid) == ("taxonomy", 1, 2, 0)


def test_merging_into_a_peer_keeps_the_choice(db, taxa):
    kept = db.keywords.add("Sunset", kw_type="genre")
    other = db.keywords.add("Sunset", kw_type="individual")
    assert db.update_keyword(other, type="genre") == kept
    assert _kw(db, kept) == ("genre", 0, None, 1)


def test_version_92_starts_with_no_type_chosen(tmp_path):
    with Database(str(tmp_path / "keywords.db")) as db:
        kid = db.keywords.add("Driftwood")
        db.commit()
        db.conn.execute("ALTER TABLE keywords DROP COLUMN type_chosen")
        db.conn.execute("PRAGMA user_version=91")
        schema._apply_pending(db.conn)
        assert _kw(db, kid) == ("general", 0, None, 0)
