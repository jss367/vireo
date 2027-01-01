"""Merging a species' several names into the one iNaturalist uses."""

import inat
import pytest
from services import double_species_names, keyword_tagging
from services.double_species_names import review


@pytest.fixture
def species(app_and_db, monkeypatch):
    """Tag photos with the given names of one species; returns the keyword IDs by name."""
    _app, db = app_and_db
    monkeypatch.setattr(type(db.keyword_taxa), "species_case_convention", lambda self: "lower")
    photos = [r["id"] for r in db.conn.execute("SELECT id FROM photos ORDER BY id")]

    def add(inat_id, scientific, common, names, *, on_record=(), rank="species"):
        taxon = db.conn.execute(
            "INSERT INTO taxa (inat_id, name, common_name, rank) VALUES (?, ?, ?, ?)",
            (inat_id, scientific, common, rank)).lastrowid
        db.conn.executemany("INSERT INTO taxa_common_names (taxon_id, name, locale) VALUES (?, ?, 'en')",
                            [(taxon, name) for name in on_record])
        ids = {}
        for name, count in names.items():
            # Inserted as an import leaves them: adding a species reuses the name it has.
            ids[name] = db.conn.execute(
                "INSERT INTO keywords (name, is_species, type, taxon_id) VALUES (?, 1, 'taxonomy', ?)",
                (name, taxon)).lastrowid
            for photo in photos[:count]:
                keyword_tagging.tag_photo(db, photo, ids[name])
        db.commit()
        return ids

    return db, add


def _inaturalist(monkeypatch, names, subspecies=None):
    asked = []

    def answer(taxon_ids):
        asked.extend(taxon_ids)
        return names, subspecies or {}

    monkeypatch.setattr(double_species_names, "current_species_names", answer)
    return asked


def test_the_merge_keeps_the_most_used_keyword_and_takes_inaturalists_name(species, monkeypatch):
    db, add = species
    ids = add(472766, "Falco tinnunculus", "Common Kestrel", {"Common kestrel": 2, "Eurasian kestrel": 1},
              on_record=("common kestrel", "eurasian kestrel"))
    add(1, "Pica pica", "Eurasian Magpie", {"Eurasian magpie": 1})
    asked = _inaturalist(monkeypatch, {472766: "Eurasian Kestrel"})
    found = review(db)
    assert found == {"kept": [], "merges": [{
        "scientific_name": "Falco tinnunculus", "name": "Eurasian kestrel", "target_id": ids["Common kestrel"],
        "keywords": [{"id": ids["Common kestrel"], "name": "Common kestrel", "photo_count": 2},
                     {"id": ids["Eurasian kestrel"], "name": "Eurasian kestrel", "photo_count": 1}],
        "unfamiliar": [],
    }]}
    assert asked == [472766]  # one name needs no question


def test_subspecies_names_stay_and_do_not_make_a_merge(species, monkeypatch):
    db, add = species
    add(145245, "Setophaga coronata", "Yellow-rumped Warbler",
        {"Yellow-rumped warbler": 2, "Audubon's warbler": 1})
    _inaturalist(monkeypatch, {145245: "Yellow-rumped Warbler"},
                 {145245: ["Audubon\u2019s Warbler", "Myrtle Warbler", "Yellow-rumped Warbler"]})
    found = review(db)
    assert found["merges"] == []
    assert [(k["name"], k["species"]) for k in found["kept"]] == [("Audubon's warbler", "Yellow-rumped Warbler")]


@pytest.mark.parametrize("keyword", [
    "Phylloscopus collybita tristis",  # listed by iNaturalist
    "Phylloscopus collybita ssp. caucasicus",  # not listed
    "Phylloscopus tristis",  # listed under another genus or species name
])
def test_a_scientific_subspecies_name_stays(species, monkeypatch, keyword):
    db, add = species
    add(15282, "Phylloscopus collybita", "Common Chiffchaff",
        {"Common chiffchaff": 2, "Phylloscopus collybita": 1, keyword: 1})
    _inaturalist(monkeypatch, {15282: "Common Chiffchaff"},
                 {15282: ["Phylloscopus collybita tristis", "Siberian Chiffchaff", "Phylloscopus tristis"]})
    found = review(db)
    assert [k["name"] for k in found["merges"][0]["keywords"]] == ["Common chiffchaff", "Phylloscopus collybita"]
    assert [k["name"] for k in found["kept"]] == [keyword]


def test_a_misspelling_is_familiar_and_a_pet_name_is_not(species, monkeypatch):
    db, add = species
    add(3582, "Gymnorhina tibicen", "Australian Magpie", {"Australian magpie": 2, "Maggie": 1},
        on_record=("australian magpie",))
    add(16782, "Pyrocephalus rubinus", "Vermilion Flycatcher",
        {"Vermilion flycatcher": 2, "Vermillion flycatcher": 1}, on_record=("vermilion flycatcher",))
    _inaturalist(monkeypatch, {3582: "Australian Magpie", 16782: "Vermilion Flycatcher"})
    unfamiliar = {m["name"]: m["unfamiliar"] for m in review(db)["merges"]}
    assert unfamiliar == {"Australian magpie": ["Maggie"], "Vermilion flycatcher": []}


def test_nothing_to_merge_asks_inaturalist_nothing(species, monkeypatch):
    db, add = species
    add(7, "Aves", "Birds", {"Birds": 1, "Bird": 1}, rank="class")
    asked = _inaturalist(monkeypatch, {})
    assert review(db) == {"merges": [], "kept": []} and asked == []


def test_the_offered_merge_goes_through_and_a_failed_request_is_reported(app_and_db, species, monkeypatch):
    app, _ = app_and_db
    db, add = species
    ids = add(472766, "Falco tinnunculus", "Common Kestrel", {"Common kestrel": 2, "Eurasian kestrel": 3})
    _inaturalist(monkeypatch, {472766: "Eurasian Kestrel"})
    client = app.test_client()
    [merge] = client.post("/api/keywords/double-names").get_json()["merges"]
    body = {"keyword_ids": [k["id"] for k in merge["keywords"]], "target_id": merge["target_id"],
            "overrides": {"name": merge["name"]}}
    token = client.post("/api/keywords/merge-preview", json=body).get_json()["preview_token"]
    assert client.post("/api/keywords/merge", json={**body, "preview_token": token}).status_code == 200
    rows = db.conn.execute("SELECT id, name FROM keywords WHERE id IN (?, ?)", tuple(ids.values())).fetchall()
    assert [tuple(r) for r in rows] == [(ids["Eurasian kestrel"], "Eurasian kestrel")]
    assert client.post("/api/keywords/double-names").get_json()["merges"] == []

    add(8, "Pica pica", "Eurasian Magpie", {"Eurasian magpie": 1, "European magpie": 1})

    def offline(taxon_ids):
        raise inat.InatApiError("Could not read species names from iNaturalist: offline")

    monkeypatch.setattr(double_species_names, "current_species_names", offline)
    response = client.post("/api/keywords/double-names")
    assert response.status_code == 502 and "offline" in response.get_json()["error"]


def test_names_are_read_in_batches_and_subspecies_filed_under_their_species(monkeypatch):
    calls = []

    class Reply:
        def __init__(self, rows):
            self.rows = rows

        def raise_for_status(self):
            pass

        def json(self):
            return {"results": self.rows}

    def get(url, params, timeout):
        calls.append((url.rsplit("/v1/")[1], params.get("page")))
        if "taxon_id" not in params:
            return Reply([{"id": int(i), "name": f"Avis {i}", "preferred_common_name": f"Bird {i}" if i != "2" else None}
                          for i in url.rsplit("/", 1)[1].split(",")])
        if params["taxon_id"].startswith("1,") and params["page"] == 1:
            return Reply([{"id": 900 + n, "name": f"Avis una {n}", "preferred_common_name": f"Form {n}", "ancestor_ids": [50, 1, 900 + n]}
                          for n in range(200)])
        return Reply([{"id": 2000, "name": "Avis una ultima", "preferred_common_name": None, "ancestor_ids": [1]}])

    monkeypatch.setattr(inat.requests, "get", get)
    names, subspecies = inat.current_species_names([*range(1, 32), 1])
    assert len(names) == 30 and 2 not in names and names[31] == "Bird 31"
    assert list(subspecies) == [1] and len(subspecies[1]) == 401
    assert {"Form 0", "Avis una 0", "Avis una ultima"} <= set(subspecies[1])
    assert [page for _, page in calls] == [None, 1, 2, None, 1]

    def broken(*args, **kwargs):
        raise inat.requests.ConnectionError("no network")

    monkeypatch.setattr(inat.requests, "get", broken)
    with pytest.raises(inat.InatApiError, match="species names"):
        inat.current_species_names([1])


@pytest.mark.parametrize("total", [1_250, None])
def test_every_subspecies_is_read_or_the_lookup_fails(monkeypatch, total):
    """A subspecies left out would be offered as another name of its species."""
    def page(path, **params):
        if path != "taxa":
            return [(1, "Avis una", "Bird", [1])]
        first = (params["page"] - 1) * params["per_page"]
        last = first + params["per_page"]
        return [(n, f"Avis una {n}", None, [1, n]) for n in range(first, last if total is None else min(last, total))]

    monkeypatch.setattr(inat, "_taxa_page", page)
    if total is None:
        with pytest.raises(inat.InatApiError, match="too many subspecies"):
            inat.current_species_names([1])
    else:
        assert len(inat.current_species_names([1])[1][1]) == total
