"""Tests for the Life List page and /api/life-list."""
import csv
import io
import json
import os

import pytest
from page_scripts import page_with_scripts
from PIL import Image
from services import keyword_tagging, photo_ingest, species_choices, workspace_folders


@pytest.fixture
def life_app(tmp_path, monkeypatch):
    """App seeded with two confirmed species, a taxon link, a location
    keyword, a rejected photo, and an untagged photo."""
    monkeypatch.setenv("HOME", str(tmp_path))
    import config as cfg
    import models
    from app import create_app
    from db import Database

    monkeypatch.setattr(cfg, "CONFIG_PATH", str(tmp_path / "config.json"))
    monkeypatch.setattr(
        models, "DEFAULT_MODELS_DIR", str(tmp_path / "vireo-models"),
    )
    monkeypatch.setattr(models, "CONFIG_PATH", str(tmp_path / "models.json"))

    db_path = str(tmp_path / "test.db")
    thumb_dir = str(tmp_path / "thumbs")
    os.makedirs(thumb_dir)

    db = Database(db_path)
    ws_id = db.catalog_key
    db.commit()
    db.verify_catalog_key(ws_id)
    fid = workspace_folders.add_folder(db, "/photos/2024", name="2024")

    # Cardinal: two keepers (p2 outscores p1) plus one rejected photo
    # that must not count.
    p1 = photo_ingest.add_photo(db, folder_id=fid, filename="card1.jpg", extension=".jpg",
                      file_size=1000, file_mtime=1.0,
                      timestamp="2024-01-15T10:00:00")
    p2 = photo_ingest.add_photo(db, folder_id=fid, filename="card2.jpg", extension=".jpg",
                      file_size=1000, file_mtime=2.0,
                      timestamp="2024-03-10T09:00:00")
    p_rej = photo_ingest.add_photo(db, folder_id=fid, filename="card3.jpg", extension=".jpg",
                         file_size=1000, file_mtime=3.0,
                         timestamp="2024-04-01T08:00:00")
    db.conn.execute(
        "UPDATE photos SET quality_score = 0.5 WHERE id = ?", (p1,))
    db.conn.execute(
        "UPDATE photos SET quality_score = 0.9 WHERE id = ?", (p2,))
    db.conn.execute(
        "UPDATE photos SET flag = 'rejected' WHERE id = ?", (p_rej,))

    # Sparrow: earlier capture, keyword linked to a taxon. No
    # quality_score — unscored photos must still make the life list.
    p3 = photo_ingest.add_photo(db, folder_id=fid, filename="sparrow1.jpg", extension=".jpg",
                      file_size=1000, file_mtime=4.0,
                      timestamp="2023-06-01T07:00:00")

    # Untagged photo: must not appear anywhere.
    photo_ingest.add_photo(db, folder_id=fid, filename="empty.jpg", extension=".jpg",
                 file_size=1000, file_mtime=5.0,
                 timestamp="2024-05-01T12:00:00")

    k_card = db.keywords.add("Northern Cardinal", is_species=True)
    db.commit()
    cur = db.conn.execute(
        "INSERT INTO taxa (name, common_name, rank) VALUES (?, ?, ?)",
        ("Passer domesticus", "House Sparrow", "species"))
    taxon_id = cur.lastrowid
    k_sparrow = db.keywords.add("House Sparrow", kw_type="taxonomy")
    db.commit()
    db.conn.execute(
        "UPDATE keywords SET taxon_id = ? WHERE id = ?", (taxon_id, k_sparrow))
    k_loc = db.keywords.add("Backyard", kw_type="location")
    db.commit()
    db.conn.commit()

    keyword_tagging.tag_photo(db, p1, k_card)
    keyword_tagging.tag_photo(db, p2, k_card)
    keyword_tagging.tag_photo(db, p_rej, k_card)
    keyword_tagging.tag_photo(db, p3, k_sparrow)
    keyword_tagging.tag_photo(db, p2, k_loc)
    db.commit()

    for pid in (p1, p2, p3):
        Image.new("RGB", (100, 100)).save(os.path.join(thumb_dir, f"{pid}.jpg"))

    app = create_app(db_path=db_path, thumb_cache_dir=thumb_dir)
    yield app, db, {"p1": p1, "p2": p2, "p3": p3, "folder": fid}
    db.close()


def _get_life_list(app):
    client = app.test_client()
    resp = client.get("/api/life-list")
    assert resp.status_code == 200
    return resp.get_json()


def _entry(data, species):
    matches = [e for e in data["species"] if e["species"] == species]
    assert len(matches) == 1, f"expected one entry for {species}"
    return matches[0]


def _add_cardinal_photos(db, ids, count, prefix="card-extra"):
    k_card = db.keywords.add("Northern Cardinal", is_species=True)
    db.commit()
    photo_ids = []
    for i in range(count):
        pid = photo_ingest.add_photo(
            db, folder_id=ids["folder"],
            filename=f"{prefix}-{i}.jpg",
            extension=".jpg",
            file_size=1000,
            file_mtime=20.0 + i,
            timestamp=f"2024-05-01T08:{i // 60:02d}:{i % 60:02d}",
        )
        keyword_tagging.tag_photo(db, pid, k_card)
        db.commit()
        photo_ids.append(pid)
    return photo_ids


def test_page_renders(life_app):
    app, _, _ = life_app
    client = app.test_client()
    resp = client.get("/life-list")
    assert resp.status_code == 200
    # The page script lives in vireo/static/life-list/; read the page the way
    # the browser assembles it.
    html = page_with_scripts(client, "/life-list")
    assert "Life List" in html
    assert "Export Life List" in html
    assert "Life List numbering" in html
    assert "Renumber for each view" in html
    assert "Taxonomic group" in html
    assert "Identification level" in html
    assert 'id="exportColumns"' in html
    assert "Top photo filename" in html
    assert "Quality score" in html
    assert "link.download = ''" in html
    assert 'id="publishLifeList"' not in html
    assert 'id="siteExportModal"' not in html


def test_website_page_renders(life_app):
    app, _, _ = life_app
    html = page_with_scripts(app.test_client(), "/website")
    assert 'id="publishLifeList" type="checkbox" checked' in html
    assert 'id="publishSpeciesPreset"' in html
    assert 'id="publishSpeciesCount"' in html
    assert 'per category' not in html
    assert "Include species checklist" in html
    assert 'id="publishHighlights" type="checkbox"' in html
    assert "Include photo gallery" in html
    assert "/api/jobs/publish-site/preflight" in html
    assert "Calculating what will be published" in html
    assert 'id="folderBrowser"' in html
    assert "publishFolderBrowser().open('destination')" in html


def test_groups_by_species_and_counts(life_app):
    app, _, _ = life_app
    data = _get_life_list(app)
    assert data["meta"]["species_count"] == 2
    # p1, p2, p3 — the rejected and untagged photos don't count.
    assert data["meta"]["photo_count"] == 3
    cardinal = _entry(data, "Northern Cardinal")
    assert cardinal["photo_count"] == 2
    sparrow = _entry(data, "House Sparrow")
    assert sparrow["photo_count"] == 1


def test_best_photo_is_highest_scored(life_app):
    app, _, ids = life_app
    data = _get_life_list(app)
    cardinal = _entry(data, "Northern Cardinal")
    assert cardinal["best"]["id"] == ids["p2"]
    # Photos are returned best-first for the lightbox set.
    assert [p["id"] for p in cardinal["photos"]] == [ids["p2"], ids["p1"]]


def test_life_list_defaults_to_100_and_pages_remaining_species_photos(life_app):
    app, db, ids = life_app
    _add_cardinal_photos(db, ids, 101)

    data = _get_life_list(app)
    cardinal = _entry(data, "Northern Cardinal")
    first_page_ids = {photo["id"] for photo in cardinal["photos"]}
    assert data["meta"]["photos_per_species"] == 100
    assert cardinal["photo_count"] == 103
    assert cardinal["loaded_count"] == 100
    assert cardinal["has_more"] is True
    assert len(first_page_ids) == 100

    resp = app.test_client().get(
        "/api/life-list/species",
        query_string={
            "species": "Northern Cardinal",
            "offset": 100,
            "limit": 100,
        },
    )
    assert resp.status_code == 200
    page = resp.get_json()
    assert page["photo_count"] == 103
    assert page["loaded_count"] == 103
    assert page["has_more"] is False
    assert len(page["photos"]) == 3
    assert first_page_ids.isdisjoint(photo["id"] for photo in page["photos"])


def test_life_list_species_page_validates_species(life_app):
    app, _, _ = life_app
    client = app.test_client()
    assert client.get("/api/life-list/species").status_code == 400
    assert client.get(
        "/api/life-list/species", query_string={"species": "Missing bird"}
    ).status_code == 404


def test_life_list_pick_promotes_lower_scored_photo(life_app):
    """A Pick is the lead Life List photo unless a highlight overrides it."""
    app, db, ids = life_app
    # p1's quality_score (0.5) is lower than p2's (0.9), proving that the
    # explicit Pick tier, rather than the algorithmic score, promoted it.
    db.photo_review.set_flag(ids["p1"], "flagged")
    db.commit()

    data = _get_life_list(app)
    cardinal = _entry(data, "Northern Cardinal")
    assert cardinal["best"]["id"] == ids["p1"]
    assert cardinal["best"]["flag"] == "flagged"
    assert cardinal["best_source"] == "pick"
    assert [p["id"] for p in cardinal["photos"]] == [ids["p1"], ids["p2"]]
    assert [p["flag"] for p in cardinal["photos"]] == ["flagged", "none"]


def test_life_list_highlight_stays_ahead_of_pick(life_app):
    app, db, ids = life_app
    db.photo_review.set_flag(ids["p2"], "flagged")
    db.commit()

    resp = app.test_client().post("/api/photo-preferences", json={
        "purpose": "life_list",
        "species": "Northern Cardinal",
        "photo_id": ids["p1"],
    })
    assert resp.status_code == 200

    cardinal = _entry(_get_life_list(app), "Northern Cardinal")
    assert cardinal["best"]["id"] == ids["p1"]
    assert cardinal["best"]["is_species_representative"] is True
    assert cardinal["best"]["is_highlighted"] is True
    assert cardinal["best_source"] == "highlight"
    assert [p["id"] for p in cardinal["photos"]] == [ids["p1"], ids["p2"]]
    assert cardinal["photos"][1]["flag"] == "flagged"


def test_life_list_photo_preference_overrides_best_photo(life_app):
    app, db, ids = life_app
    client = app.test_client()
    resp = client.post("/api/photo-preferences", json={
        "purpose": "life_list",
        "species": "Northern Cardinal",
        "photo_id": ids["p1"],
    })
    assert resp.status_code == 200

    data = _get_life_list(app)
    cardinal = _entry(data, "Northern Cardinal")
    assert cardinal["best"]["id"] == ids["p1"]
    assert cardinal["best"]["is_life_list_photo"] is True
    assert cardinal["best"]["is_species_representative"] is True
    assert cardinal["has_preferred_photo"] is True
    assert cardinal["best_source"] == "highlight"
    assert [p["id"] for p in cardinal["photos"][:2]] == [ids["p1"], ids["p2"]]
    assert db.species_curation.get_highlights("Northern Cardinal") == {
        "Northern Cardinal": [ids["p1"]],
    }

    highlights = client.get("/api/highlights?scope=workspace").get_json()
    cardinal_highlights = next(
        b for b in highlights["buckets"] if b["species"] == "Northern Cardinal"
    )
    assert cardinal_highlights["photos"][0]["id"] == ids["p1"]
    assert cardinal_highlights["photos"][0]["is_highlighted"] is True
    assert cardinal_highlights["photos"][0]["highlight_rank"] == 1


def test_representative_preference_puts_an_existing_highlight_first(life_app):
    app, db, ids = life_app
    with db.transaction():
        species_choices.add_highlight(db, "Northern Cardinal", ids["p1"])
        species_choices.add_highlight(db, "Northern Cardinal", ids["p2"])
    assert species_choices.ranked_in_scope(db, "Northern Cardinal") == [
        ids["p1"], ids["p2"],
    ]

    client = app.test_client()
    resp = client.post("/api/photo-preferences", json={
        "purpose": "species_representative",
        "species": "Northern Cardinal",
        "photo_id": ids["p2"],
    })
    assert resp.status_code == 200
    body = resp.get_json()
    assert body["over"] == [ids["p1"]]
    # Its number is its place on the page, not a stored value.
    assert "highlight_rank" not in body

    assert species_choices.ranked_in_scope(db, "Northern Cardinal") == [
        ids["p2"], ids["p1"],
    ]
    data = client.get("/api/highlights?scope=workspace").get_json()
    cardinal = next(
        b for b in data["buckets"] if b["species"] == "Northern Cardinal"
    )
    assert [
        (p["id"], p["highlight_rank"]) for p in cardinal["photos"]
        if p["is_highlighted"]
    ] == [(ids["p2"], 1), (ids["p1"], 2)]


def test_representative_preference_rolls_back_when_recording_the_choice_raises(
    life_app, monkeypatch,
):
    # The route makes the photo a highlight and then records the choice that
    # puts it first, in one unit of work. If recording raises, the highlight
    # must be rolled back rather than left open on the request connection,
    # where a later commit on it would persist it.
    from flask import g
    from repositories.species_choices import SpeciesChoiceRepository

    app, db, ids = life_app

    def boom(self, *args, **kwargs):
        raise RuntimeError("forced failure")

    monkeypatch.setattr(SpeciesChoiceRepository, "record", boom)

    # teardown_appcontext runs in reverse registration order, so this runs
    # before close_request_db and sees the request connection still open.
    seen = {}

    @app.teardown_appcontext
    def _record_request_db_state(exc):
        request_db = g.get("db")
        if request_db is not None:
            seen["in_transaction"] = request_db.in_transaction

    resp = app.test_client().post("/api/photo-preferences", json={
        "purpose": "life_list",
        "species": "Northern Cardinal",
        "photo_id": ids["p1"],
    })
    assert resp.status_code == 500
    assert seen == {"in_transaction": False}
    monkeypatch.undo()
    assert "Northern Cardinal" not in db.get_species_representatives()
    assert db.species_curation.get_highlights("Northern Cardinal") == {}


def test_representative_preference_makes_an_unscored_photo_a_highlight(life_app):
    # p3 (sparrow) has no quality_score, but Highlights admits unscored
    # photos at min_quality=0 so users can curate a pick before analysis.
    # Making an unscored photo the top highlight must store a highlight the
    # Highlights page still counts as eligible.
    app, db, ids = life_app

    resp = app.test_client().post("/api/photo-preferences", json={
        "purpose": "species_representative",
        "species": "House Sparrow",
        "photo_id": ids["p3"],
    })
    assert resp.status_code == 200
    body = resp.get_json()
    assert body["over"] == []
    assert "highlight_rank" not in body

    assert db.species_curation.get_highlights("House Sparrow", eligible_only=True) == {
        "House Sparrow": [ids["p3"]],
    }


def test_unscored_species_highlight_renders_as_highlighted(life_app):
    # An unscored photo saved as a species highlight must render as a chosen
    # highlight. species_curation.get_highlights(eligible_only=True) — used by the
    # render/order path — has to admit unscored rows the widened write path
    # now accepts, otherwise the just-saved highlight is silently dropped and
    # the highlight-selection filters misclassify it until analysis runs.
    app, db, ids = life_app
    client = app.test_client()

    resp = client.post("/api/species-highlights", json={
        "species": "House Sparrow",
        "photo_id": ids["p3"],
    })
    assert resp.status_code == 200

    # The eligibility-filtered read (what apply_highlight_preferences uses)
    # must include the unscored row.
    assert db.species_curation.get_highlights("House Sparrow", eligible_only=True) == {
        "House Sparrow": [ids["p3"]],
    }

    # And the rendered bucket marks it as a highlight.
    data = client.get("/api/highlights?scope=workspace").get_json()
    sparrow = next(
        b for b in data["buckets"] if b["species"] == "House Sparrow"
    )
    assert sparrow["has_highlight_selection"] is True
    p3_card = next(p for p in sparrow["photos"] if p["id"] == ids["p3"])
    assert p3_card["is_highlighted"] is True
    assert p3_card["highlight_rank"] == 1


def test_representatives_are_filtered_by_library_membership(life_app):
    app, db, _ = life_app
    species = "Rollup Cardinal"
    kid = db.keywords.add(species, is_species=True)
    db.commit()

    jan_fid = workspace_folders.add_folder(db, "/photos/january", name="january")
    jan_pid = photo_ingest.add_photo(
        db, folder_id=jan_fid, filename="jan-cardinal.jpg", extension=".jpg",
        file_size=1000, file_mtime=10.0, timestamp="2024-01-10T09:00:00",
    )
    keyword_tagging.tag_photo(db, jan_pid, kid)
    db.commit()
    db.set_species_representative(species, jan_pid)
    db.commit()

    feb_fid = workspace_folders.add_folder(db, "/photos/february", name="february")
    feb_pid = photo_ingest.add_photo(
        db, folder_id=feb_fid, filename="feb-cardinal.jpg", extension=".jpg",
        file_size=1000, file_mtime=20.0, timestamp="2024-02-10T09:00:00",
    )
    keyword_tagging.tag_photo(db, feb_pid, kid)
    db.commit()
    db.set_species_representative(species, feb_pid)
    db.commit()

    workspace_folders.remove_workspace_folder(db, db.catalog_key, feb_fid)
    assert db.species_curation.get_representative_lists()[species] == [jan_pid]
    workspace_folders.add_workspace_folder(db, db.catalog_key, feb_fid)
    workspace_folders.remove_workspace_folder(db, db.catalog_key, jan_fid)
    assert db.species_curation.get_representative_lists()[species] == [feb_pid]
    workspace_folders.add_workspace_folder(db, db.catalog_key, jan_fid)
    assert db.species_curation.get_representative_lists()[species] == [feb_pid, jan_pid]

    data = _get_life_list(app)
    entry = _entry(data, species)
    assert entry["best"]["id"] == feb_pid
    assert entry["best"]["is_species_representative"] is True
    assert entry["best_source"] == "highlight"
    assert [p["id"] for p in entry["photos"][:2]] == [feb_pid, jan_pid]
    assert [p["is_species_representative"] for p in entry["photos"][:2]] == [
        True, True,
    ]


def test_reselecting_representative_promotes_it(life_app):
    app, db, ids = life_app
    db.set_species_representative("Northern Cardinal", ids["p1"])
    db.set_species_representative("Northern Cardinal", ids["p2"])
    db.commit()
    assert db.species_curation.get_representative_lists()["Northern Cardinal"] == [
        ids["p2"], ids["p1"],
    ]

    db.set_species_representative("Northern Cardinal", ids["p1"])
    db.commit()
    assert db.species_curation.get_representative_lists()["Northern Cardinal"] == [
        ids["p1"], ids["p2"],
    ]

    data = _get_life_list(app)
    cardinal = _entry(data, "Northern Cardinal")
    assert cardinal["best"]["id"] == ids["p1"]
    assert [p["id"] for p in cardinal["photos"][:2]] == [ids["p1"], ids["p2"]]


def test_life_list_photo_preference_must_match_species(life_app):
    app, _, ids = life_app
    resp = app.test_client().post("/api/photo-preferences", json={
        "purpose": "life_list",
        "species": "Northern Cardinal",
        "photo_id": ids["p3"],
    })
    assert resp.status_code == 400


def test_clearing_representative_removes_legacy_fallbacks(life_app):
    app, db, ids = life_app
    db.species_curation.set_photo_preference("life_list", "Northern Cardinal", ids["p1"])
    db.species_curation.set_photo_preference("highlights", "Northern Cardinal", ids["p2"])
    db.commit()

    resp = app.test_client().delete("/api/photo-preferences", json={
        "purpose": "species_representative",
        "species": "Northern Cardinal",
    })
    assert resp.status_code == 200

    assert db.get_species_representatives() == {}
    data = _get_life_list(app)
    cardinal = _entry(data, "Northern Cardinal")
    assert cardinal["best"]["id"] == ids["p2"]
    assert cardinal["best_source"] == "algorithm"


def test_photo_preferences_highlights_purpose_adds_a_highlight_after_the_others(life_app):
    """POST /api/photo-preferences with purpose='highlights' must add the
    photo after the highlights already there, the same as
    ``POST /api/species-highlights`` — not put it first. Guards against
    legacy clients (or a cached Highlights page) whose POST would otherwise
    turn "add a highlight" into "make this the top highlight"."""
    app, db, ids = life_app
    client = app.test_client()
    with db.transaction():
        species_choices.add_highlight(db, "Northern Cardinal", ids["p1"])

    resp = client.post("/api/photo-preferences", json={
        "purpose": "highlights",
        "species": "Northern Cardinal",
        "photo_id": ids["p2"],
    })
    assert resp.status_code == 200
    body = resp.get_json()
    assert body["ok"] is True
    assert body["purpose"] == "highlights"
    assert body["added"] is True
    assert body["after"] == [ids["p1"]]
    assert "rank" not in body

    # The earlier highlight still leads.
    assert species_choices.ranked_in_scope(db, "Northern Cardinal") == [
        ids["p1"], ids["p2"],
    ]
    assert db.get_species_representatives() == {"Northern Cardinal": ids["p1"]}


def test_photo_preferences_highlights_delete_removes_one_highlight(life_app):
    """DELETE /api/photo-preferences with purpose='highlights' + photo_id
    must remove that one highlight and leave the species' others alone."""
    app, db, ids = life_app
    with db.transaction():
        species_choices.add_highlight(db, "Northern Cardinal", ids["p1"])
        species_choices.choose_best(db, "Northern Cardinal", ids["p2"])

    resp = app.test_client().delete("/api/photo-preferences", json={
        "purpose": "highlights",
        "species": "Northern Cardinal",
        "photo_id": ids["p1"],
    })
    assert resp.status_code == 200

    # The other highlight is untouched — DELETE with purpose=highlights
    # must not clear every highlight of the species.
    assert db.species_curation.get_highlights("Northern Cardinal") == {
        "Northern Cardinal": [ids["p2"]],
    }
    assert db.get_species_representatives() == {"Northern Cardinal": ids["p2"]}


def test_photo_preferences_highlights_delete_requires_photo_id(life_app):
    """DELETE with purpose='highlights' but no photo_id is ambiguous
    (that purpose removes one photo) and must 400 rather than clearing
    all highlights for the species."""
    app, db, ids = life_app
    with db.transaction():
        species_choices.add_highlight(db, "Northern Cardinal", ids["p1"])

    resp = app.test_client().delete("/api/photo-preferences", json={
        "purpose": "highlights",
        "species": "Northern Cardinal",
    })
    assert resp.status_code == 400
    # The highlight is still there.
    assert db.species_curation.get_highlights("Northern Cardinal") == {
        "Northern Cardinal": [ids["p1"]],
    }


def test_photo_preferences_highlights_rejects_predicted_only_photo(life_app):
    """A photo that neither carries the species nor sits in its Highlights
    bucket through a prediction cannot be added as a highlight of it."""
    app, _, ids = life_app
    # p3 belongs to House Sparrow, not Northern Cardinal — so it is not
    # a valid Northern Cardinal highlight.
    resp = app.test_client().post("/api/photo-preferences", json={
        "purpose": "highlights",
        "species": "Northern Cardinal",
        "photo_id": ids["p3"],
    })
    assert resp.status_code == 400


def test_a_highlight_leads_the_life_list(life_app):
    app, db, ids = life_app
    with db.transaction():
        species_choices.add_highlight(db, "Northern Cardinal", ids["p1"])

    data = _get_life_list(app)
    cardinal = _entry(data, "Northern Cardinal")
    # p2 scores higher, so only the highlight puts p1 first.
    assert cardinal["best"]["id"] == ids["p1"]
    assert cardinal["best"]["is_highlighted"] is True
    assert cardinal["best"]["highlight_rank"] == 1
    assert cardinal["best_source"] == "highlight"


def test_a_chosen_best_photo_leads_the_other_highlights_on_the_life_list(life_app):
    app, db, ids = life_app
    with db.transaction():
        species_choices.add_highlight(db, "Northern Cardinal", ids["p1"])
        species_choices.choose_best(db, "Northern Cardinal", ids["p2"])
        # Selecting p1 again makes it the newest selection, so only the
        # recorded choice keeps p2 ahead of it.
        db.set_species_representative("Northern Cardinal", ids["p1"])

    data = _get_life_list(app)
    cardinal = _entry(data, "Northern Cardinal")
    assert cardinal["best"]["id"] == ids["p2"]
    assert cardinal["best"]["is_species_representative"] is True
    assert cardinal["best_source"] == "highlight"
    assert cardinal["best_decision"]["kind"] == "highlight"
    assert [
        (p["id"], p["highlight_rank"]) for p in cardinal["photos"][:2]
    ] == [(ids["p2"], 1), (ids["p1"], 2)]


def test_ordered_highlights_control_highlights_bucket_order(life_app):
    app, _, ids = life_app
    client = app.test_client()
    resp = client.post("/api/species-highlights", json={
        "species": "Northern Cardinal",
        "photo_id": ids["p1"],
    })
    assert resp.status_code == 200

    data = client.get(
        "/api/highlights?scope=workspace&limit_per_bucket=1"
    ).get_json()
    cardinal = next(
        b for b in data["buckets"] if b["species"] == "Northern Cardinal"
    )
    assert cardinal["photos"][0]["id"] == ids["p1"]
    assert cardinal["photos"][0]["is_highlighted"] is True
    assert cardinal["photos"][0]["highlight_rank"] == 1
    assert cardinal["highlight_count"] == 1

    resp = client.post("/api/species-highlights", json={
        "species": "Northern Cardinal",
        "photo_id": ids["p2"],
    })
    assert resp.status_code == 200
    resp = client.patch("/api/species-highlights/order", json={
        "species": "Northern Cardinal",
        "photo_id": ids["p2"],
        "direction": "up",
    })
    assert resp.status_code == 200

    data = client.get(
        "/api/highlights?scope=workspace&limit_per_bucket=1"
    ).get_json()
    cardinal = next(
        b for b in data["buckets"] if b["species"] == "Northern Cardinal"
    )
    assert cardinal["photos"][0]["id"] == ids["p2"]
    assert cardinal["photos"][0]["highlight_rank"] == 1


def test_highlights_picks_sort_before_higher_scored_unflagged(life_app):
    app, db, ids = life_app
    db.photo_review.set_flag(ids["p1"], "flagged")
    db.commit()

    data = app.test_client().get("/api/highlights?scope=workspace").get_json()
    cardinal = next(
        b for b in data["buckets"] if b["species"] == "Northern Cardinal"
    )
    assert [p["id"] for p in cardinal["photos"][:2]] == [ids["p1"], ids["p2"]]
    assert cardinal["photos"][0]["flag"] == "flagged"
    assert cardinal["photos"][1]["flag"] == "none"


def test_highlights_bucket_best_score_ignores_pick_promotion(life_app):
    """Picking a lower-scored photo must not demote the whole species bucket.

    The Highlights UI ranks buckets by ``best_score`` for the default
    "Best photo first" sort. A pick moves the flagged photo to
    ``photos[0]`` for display, but ``best_score`` must still reflect the
    highest-scored photo in the bucket so the species isn't pushed down
    below buckets whose actual best photo is worse.
    """
    app, db, ids = life_app
    db.photo_review.set_flag(ids["p1"], "flagged")
    db.commit()

    data = app.test_client().get("/api/highlights?scope=workspace").get_json()
    cardinal = next(
        b for b in data["buckets"] if b["species"] == "Northern Cardinal"
    )
    picked = next(p for p in cardinal["photos"] if p["id"] == ids["p1"])
    unpicked = next(p for p in cardinal["photos"] if p["id"] == ids["p2"])
    # Sanity: p1 (picked) really is the lower-scored photo, so photos[0]'s
    # score would demote the bucket if best_score anchored to it.
    assert picked["highlight_score"] < unpicked["highlight_score"]
    assert cardinal["best_score"] == unpicked["highlight_score"]


def test_life_order_numbering_and_dates(life_app):
    app, _, _ = life_app
    data = _get_life_list(app)
    sparrow = _entry(data, "House Sparrow")
    cardinal = _entry(data, "Northern Cardinal")
    # Sparrow was photographed first (2023) so it's lifer #1.
    assert sparrow["number"] == 1
    assert cardinal["number"] == 2
    assert cardinal["first_seen"] == "2024-01-15T10:00:00"
    assert cardinal["last_seen"] == "2024-03-10T09:00:00"
    # Entries arrive in life order.
    assert [e["number"] for e in data["species"]] == [1, 2]


def test_taxon_names_attached(life_app):
    app, db, _ = life_app
    db.conn.execute("UPDATE taxa SET inat_id=13858 WHERE name='Passer domesticus'")
    db.commit()
    data = _get_life_list(app)
    sparrow = _entry(data, "House Sparrow")
    assert sparrow["scientific_name"] == "Passer domesticus"
    assert sparrow["common_name"] == "House Sparrow"
    assert sparrow["inat_id"] == 13858
    assert sparrow["taxon_id"] != sparrow["inat_id"]
    cardinal = _entry(data, "Northern Cardinal")
    assert cardinal["scientific_name"] is None


def test_taxonomic_rank_and_class_attached(life_app):
    app, db, _ = life_app
    aves = db.conn.execute(
        "INSERT INTO taxa (name, common_name, rank) VALUES (?, ?, ?)",
        ("Aves", "Birds", "class"),
    ).lastrowid
    db.conn.execute(
        "UPDATE taxa SET parent_id = ? WHERE name = ?",
        (aves, "Passer domesticus"),
    )
    db.conn.commit()

    data = _get_life_list(app)
    sparrow = _entry(data, "House Sparrow")
    assert sparrow["taxon_rank"] == "species"
    assert sparrow["taxonomic_class"] == {
        "id": aves,
        "name": "Aves",
        "common_name": "Birds",
    }

    # A legacy species flag without a linked reference taxon remains visible
    # and is explicitly filterable as unmatched/unknown in the List UI.
    cardinal = _entry(data, "Northern Cardinal")
    assert cardinal["taxon_rank"] is None
    assert cardinal["taxonomic_class"] is None


def _seed_higher_rank_accipiter(db, folder_id):
    aves = db.conn.execute(
        "INSERT INTO taxa (name, common_name, rank) VALUES (?, ?, ?)",
        ("Aves", "Birds", "class"),
    ).lastrowid
    accipiter = db.conn.execute(
        "INSERT INTO taxa (name, rank, parent_id) VALUES (?, ?, ?)",
        ("Accipiter", "genus", aves),
    ).lastrowid
    keyword_id = db.keywords.add("Accipiter", kw_type="taxonomy")
    db.commit()
    db.conn.execute(
        "UPDATE keywords SET taxon_id = ? WHERE id = ?",
        (accipiter, keyword_id),
    )
    photo_id = photo_ingest.add_photo(
        db, folder_id=folder_id,
        filename="accipiter.jpg",
        extension=".jpg",
        file_size=1000,
        file_mtime=6.0,
        timestamp="2024-06-01T12:00:00",
    )
    keyword_tagging.tag_photo(db, photo_id, keyword_id)
    db.commit()
    db.conn.commit()
    return {"aves": aves, "accipiter": accipiter, "photo": photo_id,
            "keyword": keyword_id}


def test_a_second_top_highlight_of_a_higher_rank_entry_is_recorded_over_the_first(life_app):
    """A genus entry's highlights are compared like a species': making a
    second photo the top highlight records it over the first, so the entry
    leads with it and is not left as an unsettled tie."""
    app, db, ids = life_app
    seed = _seed_higher_rank_accipiter(db, ids["folder"])
    second = photo_ingest.add_photo(
        db, folder_id=ids["folder"], filename="accipiter-2.jpg",
        extension=".jpg", file_size=1000, file_mtime=7.0,
        timestamp="2024-06-01T12:05:00",
    )
    keyword_tagging.tag_photo(db, second, seed["keyword"])
    db.commit()
    client = app.test_client()

    def make_top(photo_id):
        return client.post("/api/photo-preferences", json={
            "purpose": "life_list", "species": "Accipiter", "photo_id": photo_id,
        }).get_json()

    assert make_top(seed["photo"])["over"] == []
    assert make_top(second)["over"] == [seed["photo"]]

    entry = _entry(_get_life_list(app), "Accipiter")
    assert entry["best"]["id"] == second
    assert entry["best_decision"]["kind"] == "highlight"
    assert entry["best_decision"]["contender_ids"] == [second, seed["photo"]]


def test_higher_rank_taxonomy_identification_is_listed(life_app):
    app, db, ids = life_app
    seed = _seed_higher_rank_accipiter(db, ids["folder"])
    # Tag the same photo with an existing location keyword so the entry
    # must surface its location chip / CSV value like species-rank rows do.
    location_id = db.keywords.add("Backyard", kw_type="location")
    keyword_tagging.tag_photo(db, seed["photo"], location_id)
    db.commit()
    db.conn.commit()

    entry = _entry(_get_life_list(app), "Accipiter")
    assert entry["taxon_rank"] == "genus"
    assert entry["taxonomic_class"] == {
        "id": seed["aves"],
        "name": "Aves",
        "common_name": "Birds",
    }
    assert entry["locations"] == ["Backyard"]


def test_higher_rank_photo_can_be_life_list_representative(life_app):
    """A photo tagged only with a linked higher-rank taxonomy identification
    (genus/family/class) must expose the Life List representative row and
    accept ``POST /api/photo-preferences`` for the entry it renders under.

    Regression test for the eligibility guards in
    :func:`species_curation.get_photo_life_list_species` and
    :func:`_photo_can_be_life_list_preference` that previously filtered to
    ``t.rank = 'species' OR t.rank IS NULL`` — which hid the shared Make
    Top Highlight row on the higher-rank Life List entry and 400'd a
    top-highlight POST for the entry the user could actually see.
    """
    app, db, ids = life_app
    seed = _seed_higher_rank_accipiter(db, ids["folder"])
    client = app.test_client()

    # The shared Make Top Highlight row (browse context menu / lightbox
    # panel) reads the photo's life_list block, which comes from
    # ``species_curation.get_photo_life_list_species``. Without the broadened eligibility,
    # this list would be empty and the affordance would not render.
    detail = client.get(f"/api/photos/{seed['photo']}").get_json()
    assert [entry["species"] for entry in detail["life_list"]] == ["Accipiter"]

    # POST is gated by ``_photo_can_be_life_list_preference``. Without the
    # broadened guard this returned 400 for the entry the user could see.
    resp = client.post("/api/photo-preferences", json={
        "purpose": "life_list",
        "species": "Accipiter",
        "photo_id": seed["photo"],
    })
    assert resp.status_code == 200

    entry = _entry(_get_life_list(app), "Accipiter")
    assert entry["best"]["id"] == seed["photo"]
    assert entry["best"]["is_life_list_photo"] is True
    assert entry["best"]["is_species_representative"] is True
    assert entry["has_preferred_photo"] is True

    # The just-saved representative must survive
    # ``species_curation.get_representative_lists(eligible_only=True)`` — which is
    # what the lightbox / context menu re-reads via
    # ``GET /api/photos/<id>`` to decide whether the button is current.
    # Without the broadened eligibility EXISTS, the higher-rank row would
    # be dropped and ``is_current_photo`` would come back false, so the
    # UI would keep offering "Make Top Highlight" for a save that
    # already succeeded.
    assert db.species_curation.get_representative_lists(eligible_only=True) == {
        "Accipiter": [seed["photo"]],
    }
    detail_after = client.get(f"/api/photos/{seed['photo']}").get_json()
    accipiter_entry = next(
        e for e in detail_after["life_list"] if e["species"] == "Accipiter"
    )
    assert accipiter_entry["is_current_photo"] is True


def test_higher_rank_taxonomy_link_survives_mark_species_pass(life_app):
    """A linked higher-rank taxonomy identification (genus/family/class)
    must keep its ``taxon_id`` across the startup ``mark_species_keywords``
    pass, so ``species_curation.get_life_list_candidates`` continues to surface the entry's
    ``taxon_rank`` / ``scientific_name`` / ``taxonomic_class`` metadata
    used by the new Life List rank and class filters.

    Regression test for the startup marking path: previously the pass
    cleared ``taxon_id`` on any ``type='taxonomy'`` row whose current
    binding pointed at a non-species-rank taxon when the taxonomy lookup
    lacked a species-rank replacement — so an ``Accipiter`` genus entry
    would render correctly on the first request but lose its rank/class
    metadata on the next restart.
    """
    app, db, ids = life_app
    seed = _seed_higher_rank_accipiter(db, ids["folder"])

    class FakeTaxonomy:
        # Only the Accipiter genus is known; no species-rank alternative
        # exists (matches the concrete failure scenario in the review).
        def lookup(self, name):
            if name.lower() == "accipiter":
                return {"taxon_id": seed["accipiter"]}
            return None

        def is_taxon(self, name):
            return self.lookup(name) is not None

    # The pass makes no changes because the row is already fully typed
    # and its higher-rank binding is preserved.
    assert db.keyword_taxa.mark_species(FakeTaxonomy()) == 0
    row = db.conn.execute(
        "SELECT taxon_id, type, is_species FROM keywords WHERE id = ?",
        (seed["keyword"],),
    ).fetchone()
    assert row["taxon_id"] == seed["accipiter"]
    assert row["type"] == "taxonomy"
    assert row["is_species"] == 1

    entry = _entry(_get_life_list(app), "Accipiter")
    assert entry["taxon_rank"] == "genus"
    assert entry["taxonomic_class"] == {
        "id": seed["aves"],
        "name": "Aves",
        "common_name": "Birds",
    }


def _seed_robin_with_ancestor_keywords(db, folder_id):
    """Seed a photo tagged with a species (``American Robin``) plus every
    ancestor keyword up to class rank — the shape produced by a Lightroom
    catalog imported with ``includeParents`` (see ``vireo/catalog.py``)
    and by the classifier auto-accept path that treats ancestor tags as
    "broader labels for the same taxon" (see
    ``_can_auto_accept_detection_prediction`` in ``vireo/classify_job/store_predictions.py``).
    """
    aves = db.conn.execute(
        "INSERT INTO taxa (name, common_name, rank) VALUES (?, ?, ?)",
        ("Aves", "Birds", "class"),
    ).lastrowid
    passeriformes = db.conn.execute(
        "INSERT INTO taxa (name, rank, parent_id) VALUES (?, ?, ?)",
        ("Passeriformes", "order", aves),
    ).lastrowid
    turdidae = db.conn.execute(
        "INSERT INTO taxa (name, rank, parent_id) VALUES (?, ?, ?)",
        ("Turdidae", "family", passeriformes),
    ).lastrowid
    turdus = db.conn.execute(
        "INSERT INTO taxa (name, rank, parent_id) VALUES (?, ?, ?)",
        ("Turdus", "genus", turdidae),
    ).lastrowid
    robin = db.conn.execute(
        "INSERT INTO taxa (name, common_name, rank, parent_id) VALUES (?, ?, ?, ?)",
        ("Turdus migratorius", "American Robin", "species", turdus),
    ).lastrowid

    def _linked(name, taxon_id):
        kid = db.keywords.add(name, kw_type="taxonomy")
        db.commit()
        db.conn.execute(
            "UPDATE keywords SET taxon_id = ? WHERE id = ?", (taxon_id, kid))
        return kid

    k_robin = _linked("American Robin", robin)
    k_turdus = _linked("Turdus", turdus)
    k_turdidae = _linked("Turdidae", turdidae)
    k_aves = _linked("Aves", aves)
    photo_id = photo_ingest.add_photo(
        db, folder_id=folder_id,
        filename="robin.jpg",
        extension=".jpg",
        file_size=1000,
        file_mtime=7.0,
        timestamp="2024-07-01T12:00:00",
    )
    keyword_tagging.tag_photo(db, photo_id, k_robin)
    keyword_tagging.tag_photo(db, photo_id, k_turdus)
    keyword_tagging.tag_photo(db, photo_id, k_turdidae)
    keyword_tagging.tag_photo(db, photo_id, k_aves)
    db.commit()
    db.conn.commit()
    return {
        "photo": photo_id,
        "robin_kw": k_robin, "turdus_kw": k_turdus,
        "turdidae_kw": k_turdidae, "aves_kw": k_aves,
        "robin_taxon": robin, "turdus_taxon": turdus,
        "turdidae_taxon": turdidae, "aves_taxon": aves,
    }


def test_life_list_suppresses_ancestor_keywords_from_lightroom_import(life_app):
    """A species-tagged photo carrying Lightroom-imported ``includeParents``
    ancestor keywords (``Turdus`` / ``Turdidae`` / ``Aves``) must contribute
    only to the species bucket — the ancestor tags are broader labels for
    the same taxon, not independent Life List entries.

    Regression test for the removal of the ``t.rank = 'species'``
    hierarchy guards: without ancestor suppression, every ancestor keyword
    would inflate the Life List's species count and CSV exports with
    duplicate class/family/genus buckets that the classifier already
    treats as broader labels.
    """
    app, db, ids = life_app
    seed = _seed_robin_with_ancestor_keywords(db, ids["folder"])

    data = _get_life_list(app)
    species_seen = [entry["species"] for entry in data["species"]]
    # The three ancestor keywords on this photo must not appear as their
    # own Life List buckets alongside "American Robin".
    for ancestor in ("Turdus", "Turdidae", "Aves"):
        assert ancestor not in species_seen, (
            f"{ancestor} was inflated into its own bucket even though the "
            f"same photo is species-identified as American Robin"
        )
    robin_entry = _entry(data, "American Robin")
    # The species bucket itself must still resolve to a real photo.
    assert robin_entry["best"]["id"] == seed["photo"]


def test_life_list_locations_omit_ancestor_buckets(life_app):
    """The locations map returned by ``species_curation.get_life_list_locations`` must not
    attribute a species-photo's location to its ancestor keywords — the
    classifier's broader-label ancestors should not inherit every place
    the species was seen. Codex noted this drove inflated ancestor
    location chips and CSV values.
    """
    app, db, ids = life_app
    seed = _seed_robin_with_ancestor_keywords(db, ids["folder"])
    location_id = db.keywords.add("Backyard", kw_type="location")
    keyword_tagging.tag_photo(db, seed["photo"], location_id)
    db.commit()
    db.conn.commit()

    locations = db.species_curation.get_life_list_locations()
    assert "American Robin" in locations
    assert locations["American Robin"] == ["Backyard"]
    for ancestor in ("Turdus", "Turdidae", "Aves"):
        assert ancestor not in locations, (
            f"{ancestor} received the species' location even though "
            f"the ancestor bucket itself is suppressed from Life List"
        )


def test_life_list_ancestor_only_photo_still_listed(life_app):
    """Suppression must fire only when the same photo carries a descendant
    identification — a genus-only photo (no species tag) must still surface
    its higher-rank bucket. Without this guarantee the fix over-corrects
    and hides genuine higher-rank-only observations.
    """
    app, db, ids = life_app
    # Existing seed already has a genus-only Accipiter photo.
    _seed_higher_rank_accipiter(db, ids["folder"])

    entry = _entry(_get_life_list(app), "Accipiter")
    assert entry["taxon_rank"] == "genus"


def test_life_list_ancestor_representative_write_denied_when_descendant_exists(life_app):
    """When a photo carries both a species-rank identification and a linked
    ancestor keyword, ``POST /api/photo-preferences`` for the ancestor
    entry must return 400. Otherwise a Make Top Highlight call for
    ``Aves`` would succeed on a photo the Life List Aves bucket does not
    even render, leaving orphaned curation the next eligible-only reader
    silently drops.
    """
    app, db, ids = life_app
    seed = _seed_robin_with_ancestor_keywords(db, ids["folder"])
    client = app.test_client()

    # Setting the species-level representative is fine.
    resp_ok = client.post("/api/photo-preferences", json={
        "purpose": "life_list",
        "species": "American Robin",
        "photo_id": seed["photo"],
    })
    assert resp_ok.status_code == 200

    # Setting an ancestor-level representative on the same photo must be
    # rejected because the ancestor bucket does not include this photo.
    for ancestor in ("Aves", "Turdidae", "Turdus"):
        resp = client.post("/api/photo-preferences", json={
            "purpose": "life_list",
            "species": ancestor,
            "photo_id": seed["photo"],
        })
        assert resp.status_code == 400, (
            f"ancestor {ancestor} preference should be denied for a "
            f"photo whose Life List bucket is a descendant identification"
        )


def test_species_representative_lists_suppress_ancestor_with_descendant(life_app):
    """``species_curation.get_representative_lists(eligible_only=True)`` must drop
    an ancestor keyword's representative when the photo also carries a
    descendant identification. That reader powers ``is_current_photo`` on
    ``GET /api/photos/<id>``, so a lingering ancestor eligibility would
    make the lightbox re-offer "Make Top Highlight" on a photo the
    ancestor bucket does not render.
    """
    app, db, ids = life_app
    seed = _seed_robin_with_ancestor_keywords(db, ids["folder"])
    # Manually persist a curation row targeting the ancestor to prove the
    # eligibility reader (not the write path) drops it. Without ancestor
    # suppression on the EXISTS this photo would remain eligible for
    # ``Aves`` even though the Life List query hides that bucket.
    db.set_species_representative("Aves", seed["photo"])
    db.commit()
    db.conn.commit()

    eligible = db.species_curation.get_representative_lists(eligible_only=True)
    assert "Aves" not in eligible, (
        "Aves representative eligibility must be suppressed when the "
        "photo also carries American Robin"
    )


def test_life_list_keeps_unrelated_higher_rank_identifications(life_app):
    """A photo tagged with two unrelated higher-rank keywords (a class-level
    ``Aves`` and a class-level ``Mammalia`` where neither is an ancestor
    of the other) must keep both Life List entries. The suppression rule
    only fires for genuine ancestor/descendant pairs on the same photo.
    """
    app, db, ids = life_app
    aves = db.conn.execute(
        "INSERT INTO taxa (name, common_name, rank) VALUES (?, ?, ?)",
        ("Aves", "Birds", "class"),
    ).lastrowid
    mammalia = db.conn.execute(
        "INSERT INTO taxa (name, common_name, rank) VALUES (?, ?, ?)",
        ("Mammalia", "Mammals", "class"),
    ).lastrowid
    k_aves = db.keywords.add("Aves", kw_type="taxonomy")
    db.commit()
    db.conn.execute("UPDATE keywords SET taxon_id = ? WHERE id = ?", (aves, k_aves))
    k_mam = db.keywords.add("Mammalia", kw_type="taxonomy")
    db.commit()
    db.conn.execute("UPDATE keywords SET taxon_id = ? WHERE id = ?", (mammalia, k_mam))
    pid = photo_ingest.add_photo(
        db, folder_id=ids["folder"], filename="mixed.jpg", extension=".jpg",
        file_size=1000, file_mtime=8.0, timestamp="2024-08-01T09:00:00",
    )
    keyword_tagging.tag_photo(db, pid, k_aves)
    keyword_tagging.tag_photo(db, pid, k_mam)
    db.commit()
    db.conn.commit()

    data = _get_life_list(app)
    species_seen = {entry["species"] for entry in data["species"]}
    assert "Aves" in species_seen
    assert "Mammalia" in species_seen


def test_locations_from_location_keywords(life_app):
    app, _, _ = life_app
    data = _get_life_list(app)
    cardinal = _entry(data, "Northern Cardinal")
    assert cardinal["locations"] == ["Backyard"]
    sparrow = _entry(data, "House Sparrow")
    assert sparrow["locations"] == []


def test_unscored_photo_still_listed(life_app):
    app, _, ids = life_app
    data = _get_life_list(app)
    sparrow = _entry(data, "House Sparrow")
    assert sparrow["best"]["id"] == ids["p3"]
    assert sparrow["best"]["quality_score"] is None


def test_null_flag_photo_included(life_app):
    """Older or manually edited databases can have NULL flags; those photos
    are kept (treated like 'none'), not filtered out as rejected."""
    app, db, ids = life_app
    db.conn.execute(
        "UPDATE photos SET flag = NULL WHERE id IN (?, ?)",
        (ids["p2"], ids["p3"]))
    db.conn.commit()
    data = _get_life_list(app)
    assert data["meta"]["species_count"] == 2
    assert data["meta"]["photo_count"] == 3
    cardinal = _entry(data, "Northern Cardinal")
    assert cardinal["photo_count"] == 2
    # p2 (now NULL-flagged) carries the location tag — the locations
    # query must include it too.
    assert cardinal["locations"] == ["Backyard"]


def test_workspace_scoping(life_app):
    app, db, ids = life_app
    # Hide the folder from the active workspace: the life list empties.
    db.conn.execute(
        "DELETE FROM workspace_folders WHERE folder_id = ?", (ids["folder"],))
    db.conn.commit()
    data = _get_life_list(app)
    assert data["species"] == []
    assert data["meta"]["species_count"] == 0


def test_same_named_species_keywords_dedupe_photos(life_app):
    """A photo tagged with two species keywords sharing a display name
    (different parents — allowed by UNIQUE(name, parent_id)) must count
    once: photo_count and the lightbox set both dedupe by photo id."""
    app, db, ids = life_app
    # Two parent rows so the children can share a name.
    parent_a = db.keywords.add("Cardinalidae", kw_type="taxonomy")
    parent_b = db.keywords.add("Cardinalis", kw_type="taxonomy")
    twin_a = db.keywords.add(
        "Northern Cardinal", parent_id=parent_a, is_species=True)
    twin_b = db.keywords.add(
        "Northern Cardinal", parent_id=parent_b, is_species=True)
    db.commit()
    assert twin_a != twin_b
    keyword_tagging.tag_photo(db, ids["p2"], twin_a)
    keyword_tagging.tag_photo(db, ids["p2"], twin_b)
    db.commit()
    db.conn.commit()

    data = _get_life_list(app)
    cardinal = _entry(data, "Northern Cardinal")
    # Still two distinct photos (p1, p2) — not four.
    assert cardinal["photo_count"] == 2
    photo_ids = [p["id"] for p in cardinal["photos"]]
    assert sorted(photo_ids) == sorted([ids["p1"], ids["p2"]])
    assert len(photo_ids) == len(set(photo_ids))
    # Workspace-wide distinct-photo count is unaffected.
    assert data["meta"]["photo_count"] == 3


def test_life_list_export_json_attachment(life_app):
    app, _, _ = life_app
    resp = app.test_client().get("/api/life-list/export?format=json")
    assert resp.status_code == 200
    assert resp.headers["Content-Type"] == "application/json"
    assert "attachment" in resp.headers.get("Content-Disposition", "")
    assert "vireo-life-list-" in resp.headers.get("Content-Disposition", "")

    data = json.loads(resp.get_data(as_text=True))
    assert data["meta"]["species_count"] == 2
    cardinal = _entry(data, "Northern Cardinal")
    assert cardinal["locations"] == []


@pytest.mark.parametrize("fmt", ["json", "csv", "csv&detail=photos&photos=all", "txt", "files"])
def test_life_list_export_matching_only(life_app, fmt):
    app, _, _ = life_app
    client = app.test_client()
    entry = _entry(client.get("/api/life-list").get_json(), "Northern Cardinal")
    scope = {"entries": [{"species": entry["species"], "taxon_id": entry["taxon_id"]}]}
    resp = client.post(f"/api/life-list/export?format={fmt}", json=scope)
    assert resp.status_code == 200
    body = resp.get_data(as_text=True)
    assert "House Sparrow" not in body
    assert "Backyard" not in body
    if fmt == "files":
        assert body.splitlines() == ["card2.jpg"]
    else:
        assert "Northern Cardinal" in body
    if fmt == "json":
        data = resp.get_json()
        assert data["meta"]["species_count"] == 1
        assert data["meta"]["photo_count"] == 2
        assert data["species"][0]["number"] == entry["number"]


def test_matching_species_and_workspace_preview_during_transfer(life_app):
    app, db, _ = life_app
    client = app.test_client()
    entry = client.get("/api/life-list").get_json()["species"][0]
    with app._job_runner.workspace_mutation(db.catalog_key, exclusive=True, label="send"):
        assert client.post("/api/life-list/export", json={"entries": [entry]}).status_code == 200
        assert client.post("/api/jobs/export-site/preflight").status_code == 200


def test_library_trip_comparison_and_paging_during_transfer(life_app):
    app, db, ids = life_app
    client = app.test_client()
    view = {"version": 1, "catalog": db.library.catalog(), "source": {"kind": "library"}}
    body = {"library_source": {"view": view}}
    with app._job_runner.workspace_mutation(db.catalog_key, exclusive=True, label="send"):
        listing = client.post("/api/life-list?trip=1&photos_per_species=1", json=body)
        page = client.post("/api/life-list/species", json=body, query_string={
            "trip": 1, "species": "Northern Cardinal", "offset": 1,
        })
        assert (listing.status_code, page.status_code) == (200, 200)
        cardinal = _entry(listing.get_json(), "Northern Cardinal")
        assert [p["id"] for p in cardinal["photos"]] == [ids["p2"]]
        assert [p["id"] for p in page.get_json()["photos"]] == [ids["p1"]]
        blocked = client.post("/api/jobs/prepare-inat?trip=1", json=body)
        assert blocked.status_code == 409
        assert blocked.get_json()["code"] == "workspace_busy"


def test_life_list_export_never_falls_back_to_all_for_bad_scope(life_app):
    client = life_app[0].test_client()
    for body in [{}, {"entries": []}, {"entries": [None]}, {"entries": [{"species": "Unknown"}]}]:
        assert client.post("/api/life-list/export", json=body).status_code in {400, 409}


def test_life_list_export_species_csv_with_locations(life_app):
    app, _, _ = life_app
    resp = app.test_client().get(
        "/api/life-list/export?format=csv&include_locations=1"
    )
    assert resp.status_code == 200
    assert resp.headers["Content-Type"].startswith("text/csv")

    rows = list(csv.DictReader(io.StringIO(resp.get_data(as_text=True))))
    assert [r["species"] for r in rows] == ["House Sparrow", "Northern Cardinal"]
    cardinal = next(r for r in rows if r["species"] == "Northern Cardinal")
    assert cardinal["locations"] == "Backyard"
    assert cardinal["best_filename"] == "card2.jpg"


def test_life_list_export_species_csv_selected_columns(life_app):
    app, _, _ = life_app
    resp = app.test_client().get(
        "/api/life-list/export?format=csv"
        "&columns=species,photo_count,best_filename"
    )
    assert resp.status_code == 200

    reader = csv.DictReader(io.StringIO(resp.get_data(as_text=True)))
    assert reader.fieldnames == ["species", "photo_count", "best_filename"]
    rows = list(reader)
    cardinal = next(r for r in rows if r["species"] == "Northern Cardinal")
    assert cardinal == {
        "species": "Northern Cardinal",
        "photo_count": "2",
        "best_filename": "card2.jpg",
    }


def test_life_list_export_photo_csv_selected_columns(life_app):
    app, _, ids = life_app
    resp = app.test_client().get(
        "/api/life-list/export?format=csv&detail=photos&photos=all"
        "&columns=species,photo_id,filename"
    )
    assert resp.status_code == 200

    reader = csv.DictReader(io.StringIO(resp.get_data(as_text=True)))
    assert reader.fieldnames == ["species", "photo_id", "filename"]
    rows = list(reader)
    assert [int(row["photo_id"]) for row in rows] == [
        ids["p3"], ids["p2"], ids["p1"]
    ]


@pytest.mark.parametrize(
    "query, message",
    [
        ("format=csv&columns=", "select at least one csv column"),
        ("format=csv&columns=species,not_a_column", "unknown csv columns"),
        ("format=json&columns=species", "only supported for csv"),
    ],
)
def test_life_list_export_rejects_invalid_column_selection(
    life_app, query, message
):
    app, _, _ = life_app
    resp = app.test_client().get("/api/life-list/export?" + query)
    assert resp.status_code == 400
    assert message in resp.get_json()["error"]


def test_life_list_export_csv_escapes_formula_leading_cells(life_app):
    app, db, ids = life_app
    p_formula = photo_ingest.add_photo(
        db, folder_id=ids["folder"],
        filename="@formula.jpg",
        extension=".jpg",
        file_size=1000,
        file_mtime=10.0,
        timestamp="2024-06-01T08:00:00",
    )
    k_species = db.keywords.add("=2+2", is_species=True)
    k_location = db.keywords.add("+Backyard", kw_type="location")
    keyword_tagging.tag_photo(db, p_formula, k_species)
    keyword_tagging.tag_photo(db, p_formula, k_location)
    db.commit()

    resp = app.test_client().get(
        "/api/life-list/export?format=csv&include_locations=1"
    )
    rows = list(csv.DictReader(io.StringIO(resp.get_data(as_text=True))))
    formula_row = next(r for r in rows if r["species"] == "'=2+2")
    assert formula_row["locations"] == "'+Backyard"
    assert formula_row["best_filename"] == "'@formula.jpg"

    photo_resp = app.test_client().get(
        "/api/life-list/export?format=csv&detail=photos&photos=all"
        "&include_locations=1"
    )
    photo_rows = list(csv.DictReader(io.StringIO(photo_resp.get_data(as_text=True))))
    photo_row = next(r for r in photo_rows if r["species"] == "'=2+2")
    assert photo_row["filename"] == "'@formula.jpg"
    assert photo_row["locations"] == "'+Backyard"


def test_life_list_export_photo_csv_all_photos(life_app):
    app, _, ids = life_app
    resp = app.test_client().get(
        "/api/life-list/export?format=csv&detail=photos&photos=all"
    )
    assert resp.status_code == 200

    rows = list(csv.DictReader(io.StringIO(resp.get_data(as_text=True))))
    assert [int(r["photo_id"]) for r in rows] == [ids["p3"], ids["p2"], ids["p1"]]
    assert all(r["locations"] == "" for r in rows)


def test_life_list_export_all_photos_is_not_limited_to_page_count(life_app):
    app, db, ids = life_app
    extra_ids = _add_cardinal_photos(db, ids, 101)

    page_payload = _get_life_list(app)
    cardinal = _entry(page_payload, "Northern Cardinal")
    assert cardinal["photo_count"] == 103
    assert len(cardinal["photos"]) == 100
    assert cardinal["has_more"] is True

    resp = app.test_client().get(
        "/api/life-list/export?format=csv&detail=photos&photos=all"
    )
    rows = list(csv.DictReader(io.StringIO(resp.get_data(as_text=True))))
    cardinal_rows = [r for r in rows if r["species"] == "Northern Cardinal"]
    assert len(cardinal_rows) == 103
    exported_ids = {int(r["photo_id"]) for r in cardinal_rows}
    assert set(extra_ids).issubset(exported_ids)


def test_life_list_summary_exports_ignore_hidden_all_photo_scope(life_app):
    app, db, ids = life_app
    k_card = db.keywords.add("Northern Cardinal", is_species=True)
    db.commit()
    for i in range(13):
        pid = photo_ingest.add_photo(
            db, folder_id=ids["folder"],
            filename=f"card-hidden-scope-{i}.jpg",
            extension=".jpg",
            file_size=1000,
            file_mtime=40.0 + i,
            timestamp=f"2024-07-{i + 1:02d}T08:00:00",
        )
        keyword_tagging.tag_photo(db, pid, k_card)
        db.commit()

    resp = app.test_client().get("/api/life-list/export?format=json&photos=all")
    assert resp.status_code == 200
    data = json.loads(resp.get_data(as_text=True))
    cardinal = _entry(data, "Northern Cardinal")
    assert cardinal["photo_count"] == 15
    assert len(cardinal["photos"]) == 12
    assert data["meta"]["photos_per_species"] == 12

    csv_resp = app.test_client().get(
        "/api/life-list/export?format=csv&detail=species&photos=all"
    )
    rows = list(csv.DictReader(io.StringIO(csv_resp.get_data(as_text=True))))
    cardinal_row = next(r for r in rows if r["species"] == "Northern Cardinal")
    assert cardinal_row["photo_count"] == "15"


def test_life_list_file_export_keeps_duplicate_filenames_by_photo_id(life_app):
    app, db, ids = life_app
    k_card = db.keywords.add("Northern Cardinal", is_species=True)
    db.commit()
    other_folder = workspace_folders.add_folder(db, "/photos/2025", name="2025")
    for folder_id in (ids["folder"], other_folder):
        pid = photo_ingest.add_photo(
            db, folder_id=folder_id,
            filename="DSC_0001.JPG",
            extension=".JPG",
            file_size=1000,
            file_mtime=30.0 + folder_id,
            timestamp=f"2024-06-{folder_id:02d}T08:00:00",
        )
        keyword_tagging.tag_photo(db, pid, k_card)
        db.commit()

    resp = app.test_client().get("/api/life-list/export?format=file&photos=all")
    assert resp.status_code == 200
    assert resp.get_data(as_text=True).splitlines().count("DSC_0001.JPG") == 2


def test_life_list_export_text_and_file_lists(life_app):
    app, _, _ = life_app
    client = app.test_client()

    text_resp = client.get("/api/life-list/export?format=txt&include_locations=1")
    assert text_resp.status_code == 200
    text = text_resp.get_data(as_text=True)
    assert "#1 House Sparrow (Passer domesticus)" in text
    assert "locations: Backyard" in text

    files_resp = client.get("/api/life-list/export?format=file&photos=all")
    assert files_resp.status_code == 200
    assert files_resp.get_data(as_text=True).splitlines() == [
        "sparrow1.jpg",
        "card2.jpg",
        "card1.jpg",
    ]


def test_life_list_export_rejects_unknown_format(life_app):
    app, _, _ = life_app
    resp = app.test_client().get("/api/life-list/export?format=pdf")
    assert resp.status_code == 400


def test_life_list_bucket_survives_root_repair_spelling_drift(tmp_path, monkeypatch):
    """A photo may carry only the hierarchy leaf whose stored spelling
    differs from the canonical root (``verdin`` vs ``Verdin``), the shape
    the retired duplicate-species repair left behind.
    The Life List must bucket that photo under the canonical root name so
    curation on the root key applies and
    ``/api/life-list/species?species=Verdin`` still returns the photo.
    """
    monkeypatch.setenv("HOME", str(tmp_path))
    import config as cfg
    import models
    from app import create_app
    from db import Database

    monkeypatch.setattr(cfg, "CONFIG_PATH", str(tmp_path / "config.json"))
    monkeypatch.setattr(
        models, "DEFAULT_MODELS_DIR", str(tmp_path / "vireo-models"),
    )
    monkeypatch.setattr(models, "CONFIG_PATH", str(tmp_path / "models.json"))

    db_path = str(tmp_path / "test.db")
    thumb_dir = str(tmp_path / "thumbs")
    os.makedirs(thumb_dir)

    db = Database(db_path)
    ws_id = db.catalog_key
    db.commit()
    db.verify_catalog_key(ws_id)
    fid = workspace_folders.add_folder(db, "/photos", name="photos")
    taxon_id = db.conn.execute(
        "INSERT INTO taxa (inat_id, name, common_name, rank, kingdom) "
        "VALUES (2912, 'Auriparus flaviceps', 'Verdin', 'species', 'Animalia')"
    ).lastrowid
    db.conn.commit()

    pid_hier = photo_ingest.add_photo(
        db, folder_id=fid, filename="verdin1.jpg", extension=".jpg",
        file_size=100, file_mtime=1.0,
        timestamp="2024-01-05T09:00:00",
    )
    pid_root = photo_ingest.add_photo(
        db, folder_id=fid, filename="verdin2.jpg", extension=".jpg",
        file_size=100, file_mtime=2.0,
        timestamp="2024-02-10T09:00:00",
    )
    Image.new("RGB", (100, 100)).save(os.path.join(thumb_dir, f"{pid_hier}.jpg"))
    Image.new("RGB", (100, 100)).save(os.path.join(thumb_dir, f"{pid_root}.jpg"))

    parent = db.keywords.add("Penduline tits")
    nested = db.keywords.add("verdin", parent_id=parent)
    db.commit()
    db.conn.execute(
        "UPDATE keywords SET type = 'taxonomy', is_species = 1, taxon_id = ? "
        "WHERE id = ?",
        (taxon_id, nested),
    )
    # A top-level twin from before add_keyword reused the placed row.
    root = db.conn.execute(
        "INSERT INTO keywords (name, parent_id, is_species, type, taxon_id) "
        "VALUES ('Verdin', NULL, 1, 'taxonomy', ?)",
        (taxon_id,),
    ).lastrowid
    keyword_tagging.tag_photo(db, pid_hier, nested)
    keyword_tagging.tag_photo(db, pid_root, root)
    db.commit()
    db.conn.commit()

    # The hierarchical photo only carries the lower-cased leaf.
    hier_names = {
        row["name"] for row in db.photo_keywords.get_for_photo(pid_hier)
    }
    assert "verdin" in hier_names and "Verdin" not in hier_names

    app = create_app(db_path=db_path, thumb_cache_dir=thumb_dir)
    client = app.test_client()

    resp = client.get("/api/life-list")
    assert resp.status_code == 200
    data = resp.get_json()
    verdin_entries = [
        e for e in data["species"]
        if e["species"].lower() == "verdin"
    ]
    assert len(verdin_entries) == 1, (
        "hierarchy leaf and root must share one bucket keyed on canonical root"
    )
    verdin = verdin_entries[0]
    assert verdin["species"] == "Verdin"
    photo_ids = {p["id"] for p in verdin["photos"]}
    assert photo_ids == {pid_hier, pid_root}

    single = client.get(
        "/api/life-list/species", query_string={"species": "Verdin"},
    )
    assert single.status_code == 200
    single_data = single.get_json()
    assert single_data["species"] == "Verdin"
    assert {p["id"] for p in single_data["photos"]} == {pid_hier, pid_root}

    db.close()


def test_life_list_merges_apostrophe_variant_species_into_one_entry(life_app):
    """One bird must get ONE card and ONE lifer number.

    Regression: photos tagged ``Say's phoebe`` (ASCII U+0027) and
    ``Say’s phoebe`` (curly U+2019) produced two separate Life List
    cards — ``#47`` with 345 photos and ``#203`` with 27 — even though
    both keyword rows carried the same ``taxon_id``. The Life List
    buckets on the canonicalized name, and nothing folded the curly
    apostrophe, so the two spellings never met.
    """
    app, db, ids = life_app

    ascii_kw = db.keywords.add("Say's phoebe", is_species=True)
    curly_kw = db.keywords.add("Say’s phoebe", is_species=True)
    db.commit()
    # The fold happens at the storage choke point, so both spellings must
    # land on a single keyword row.
    assert curly_kw == ascii_kw

    for i, filename in enumerate(("say-ascii.jpg", "say-curly.jpg")):
        pid = photo_ingest.add_photo(
            db, folder_id=ids["folder"],
            filename=filename,
            extension=".jpg",
            file_size=1000,
            file_mtime=300.0 + i,
            timestamp=f"2026-02-0{i + 1}T09:00:00",
        )
        keyword_tagging.tag_photo(db, pid, ascii_kw)
        db.commit()

    data = _get_life_list(app)
    matches = [e for e in data["species"] if "phoebe" in e["species"].lower()]
    assert len(matches) == 1, (
        f"expected one phoebe entry, got {[m['species'] for m in matches]}"
    )
    assert matches[0]["species"] == "Say's phoebe"
    assert matches[0]["photo_count"] == 2


def test_life_list_alphabetical_key_ignores_apostrophe_variants():
    """Server-side sort key strips the same leading apostrophe variants
    the client's ``lifeListAlphabeticalName`` does, so lifer numbering
    tie-breaks agree with what the alphabetical view renders."""
    from highlights_payload import _life_list_alphabetical_key

    for prefix in ("ʻ", "ʼ", "'", "`", "´", "ʹ", "‘", "’", "‛"):
        assert (
            _life_list_alphabetical_key(prefix + "Apapane") == "apapane"
        ), f"prefix {prefix!r} (U+{ord(prefix):04X}) should be stripped"
    assert _life_list_alphabetical_key("Hutton's Vireo") == "hutton's vireo"
    assert _life_list_alphabetical_key("") == ""
    assert _life_list_alphabetical_key(None) == ""


def test_life_list_numbering_places_okina_species_under_a(life_app):
    """When ``first_seen`` ties (or both species are undated), lifer
    numbering must sort ``ʻApapane`` under A rather than after H, matching
    the client-side alphabetical view. Regression for the Codex review on
    PR #1366."""
    app, db, ids = life_app

    apapane_kw = db.keywords.add("ʻApapane", is_species=True)
    hutton_kw = db.keywords.add("Hutton's Vireo", is_species=True)
    db.commit()
    # Identical timestamps make the numbering tuple fall through to the
    # alphabetical tie-breaker, isolating the behavior under test.
    for filename, kw in (("apapane1.jpg", apapane_kw),
                         ("hutton1.jpg", hutton_kw)):
        pid = photo_ingest.add_photo(
            db, folder_id=ids["folder"],
            filename=filename,
            extension=".jpg",
            file_size=1000,
            file_mtime=100.0,
            timestamp="2022-01-01T00:00:00",
        )
        keyword_tagging.tag_photo(db, pid, kw)
        db.commit()
    db.conn.commit()

    data = _get_life_list(app)
    by_lower = {e["species"].lower(): e for e in data["species"]}
    # ``add_keyword`` title-cases species names, so the stored form is
    # ``Hutton'S Vireo``; compare case-insensitively to keep the test
    # focused on numbering rather than the casing heuristic.
    apapane = by_lower["ʻapapane"]
    hutton = by_lower["hutton's vireo"]
    assert apapane["first_seen"] == hutton["first_seen"], (
        "test setup should tie first_seen so numbering falls to the name key"
    )
    assert apapane["number"] < hutton["number"], (
        f"ʻApapane (#{apapane['number']}) must sort under A ahead of "
        f"Hutton's Vireo (#{hutton['number']})"
    )


@pytest.mark.parametrize("names,scientific", [
    (("Western cattle-egret", "Western cattle egret"), "Ardea ibis"),
    (("Northern Flicker", "Colaptes auratus"), "Colaptes auratus"),
])
@pytest.mark.parametrize("hierarchy_only", [False, True])
def test_life_list_groups_taxon_aliases_with_paging_and_curation(
    life_app, names, scientific, hierarchy_only,
):
    """Spelling and common/scientific aliases share one lifer and its selections."""
    app, db, ids = life_app
    parents = [None, None]
    if hierarchy_only:
        parents = [db.keywords.add("First hierarchy"), db.keywords.add("Second hierarchy")]
    keywords = [
        db.keywords.add(name, parent_id=parent, is_species=True)
        for name, parent in zip(names, parents, strict=True)
    ]
    taxon_id = db.conn.execute(
        "INSERT INTO taxa (name, rank) VALUES (?, 'species')", (scientific,),
    ).lastrowid
    db.conn.executemany(
        "UPDATE keywords SET taxon_id = ? WHERE id = ?",
        [(taxon_id, keyword) for keyword in keywords],
    )
    stored_names = [db.conn.execute(
        "SELECT name FROM keywords WHERE id = ?", (keyword,),
    ).fetchone()["name"] for keyword in keywords]
    photos = []
    for i in range(3):
        photo = photo_ingest.add_photo(
            db, folder_id=ids["folder"], filename=f"alias-{i}.jpg", extension=".jpg",
            file_size=1000, file_mtime=500.0 + i,
            timestamp=f"2026-05-0{i + 1}T09:00:00",
        )
        keyword_tagging.tag_photo(db, photo, keywords[i % 2])
        db.commit()
        photos.append(photo)
    # Carry both aliases on one photo: count it once and dedupe locations.
    keyword_tagging.tag_photo(db, photos[2], keywords[1])
    db.commit()
    for photo, name in zip(photos, ("France", "Hawaii", "France"), strict=True):
        keyword_tagging.tag_photo(db, photo, db.keywords.add(name, kw_type="location"))
        db.commit()
    # Highlights saved under both aliases; the most recent one was selected
    # under the second alias.
    db.species_curation.set_global_representative(stored_names[0], photos[0])
    db.species_curation.set_global_representative(stored_names[1], photos[2])
    db.species_curation.set_global_representative(stored_names[1], photos[1])
    db.commit()

    data = _get_life_list(app)
    matches = [entry for entry in data["species"] if entry["taxon_id"] == taxon_id]
    assert len(matches) == 1
    entry = matches[0]
    assert entry["species"] == stored_names[0]
    assert entry["photo_count"] == 3
    assert entry["first_seen"] == "2026-05-01T09:00:00"
    assert entry["last_seen"] == "2026-05-03T09:00:00"
    assert set(entry["locations"]) == {"France", "Hawaii"}
    assert len(entry["locations"]) == 2
    assert entry["preferred_photo_id"] == photos[1]
    assert entry["best"]["id"] == photos[1]
    by_id = {photo["id"]: photo for photo in entry["photos"]}
    for photo in photos:
        assert by_id[photo]["is_species_representative"] is True
        assert by_id[photo]["is_highlighted"] is True
    # One list across both spellings, newest selection first.
    assert [by_id[photo]["highlight_rank"] for photo in (photos[1], photos[2], photos[0])] == [
        1, 2, 3,
    ]
    assert data["meta"]["species_count"] == 3

    client = app.test_client()
    for alias in stored_names:
        pages = [client.get("/api/life-list/species", query_string={
            "species": alias, "offset": offset, "limit": 1,
        }).get_json() for offset in range(3)]
        assert all(page["species"] == stored_names[0] for page in pages)
        assert all(page["photo_count"] == 3 for page in pages)
        assert [page["photos"][0]["id"] for page in pages] == [
            photo["id"] for photo in entry["photos"]
        ]
        assert pages[-1]["has_more"] is False

    response = client.get(
        "/api/life-list/export?format=csv&detail=species&include_locations=1",
    )
    exported = list(csv.DictReader(io.StringIO(response.get_data(as_text=True))))
    assert len([row for row in exported if row["species"] == stored_names[0]]) == 1
    assert not any(row["species"] == stored_names[1] for row in exported)
    # Rendering never renames keywords or rewrites the saved selections.
    assert set(db.species_curation.get_representative_lists()) == set(stored_names)

    # An order saved under the second spelling still ranks the shared entry.
    db.species_choices.record(stored_names[1], photos[2], [photos[1]])
    db.commit()
    updated = next(row for row in _get_life_list(app)["species"] if row["taxon_id"] == taxon_id)
    assert updated["preferred_photo_id"] == photos[2]


def test_life_list_keeps_different_taxa_with_the_same_name_separate(life_app):
    app, db, ids = life_app
    for i, photo in enumerate((ids["p1"], ids["p2"])):
        parent = db.keywords.add(f"Parent {i}")
        keyword = db.keywords.add("Shared Bird", parent_id=parent, is_species=True)
        db.commit()
        taxon = db.conn.execute(
            "INSERT INTO taxa (name, rank) VALUES (?, 'species')",
            (f"Distinctus species{i}",),
        ).lastrowid
        db.conn.execute("UPDATE keywords SET taxon_id = ? WHERE id = ?", (taxon, keyword))
        keyword_tagging.tag_photo(db, photo, keyword)
        keyword_tagging.tag_photo(db, photo, db.keywords.add(f"Place {i}", kw_type="location"))
        db.commit()
    db.species_curation.set_global_representative("Shared Bird", ids["p1"])
    db.commit()

    entries = [entry for entry in _get_life_list(app)["species"]
               if entry["species"] == "Shared Bird"]
    assert len(entries) == 2
    assert len({entry["taxon_id"] for entry in entries}) == 2
    by_photo = {entry["photos"][0]["id"]: entry for entry in entries}
    assert "Place 0" in by_photo[ids["p1"]]["locations"]
    assert "Place 1" not in by_photo[ids["p1"]]["locations"]
    assert "Place 1" in by_photo[ids["p2"]]["locations"]
    assert "Place 0" not in by_photo[ids["p2"]]["locations"]
    assert by_photo[ids["p2"]]["best"]["is_species_representative"] is False


def test_life_list_does_not_guess_identity_from_similar_unlinked_names(life_app):
    app, db, ids = life_app
    for photo, name in zip((ids["p1"], ids["p2"]), ("Unlinked bird", "Unlinked-bird"), strict=True):
        keyword_tagging.tag_photo(db, photo, db.keywords.add(name, is_species=True))
        db.commit()
    entries = [entry for entry in _get_life_list(app)["species"]
               if entry["species"].startswith("Unlinked")]
    assert len(entries) == 2
    assert all(entry["taxon_id"] is None for entry in entries)


def test_life_list_pages_same_named_taxa_by_identity(life_app):
    app, db, ids = life_app
    taxa = []
    for i, photo in enumerate((ids["p1"], ids["p2"])):
        keyword = db.keywords.add(
            "Shared Bird", parent_id=db.keywords.add(f"Taxon parent {i}"), is_species=True,
        )
        db.commit()
        taxon = db.conn.execute(
            "INSERT INTO taxa (name, rank) VALUES (?, 'species')",
            (f"Differentus species{i}",),
        ).lastrowid
        taxa.append(taxon)
        db.conn.execute("UPDATE keywords SET taxon_id = ? WHERE id = ?", (taxon, keyword))
        keyword_tagging.tag_photo(db, photo, keyword)
        db.commit()
    for taxon, photo in zip(taxa, (ids["p1"], ids["p2"]), strict=True):
        response = app.test_client().get("/api/life-list/species", query_string={
            "species": "Shared Bird", "taxon_id": taxon, "limit": 1,
        })
        assert response.status_code == 200
        page = response.get_json()
        assert page["photo_count"] == 1
        assert [item["id"] for item in page["photos"]] == [photo]



def test_life_list_pages_unlinked_homonym_without_appending_linked_photos(life_app):
    """The linked bucket sorts first, but offset 100 stays in the unlinked one."""
    app, db, ids = life_app
    linked = db.keywords.add("Shared Bird", parent_id=db.keywords.add("Linked parent"), is_species=True)
    unlinked = db.keywords.add("Shared Bird", parent_id=db.keywords.add("Unlinked parent"), is_species=True)
    db.commit()
    taxon = db.conn.execute(
        "INSERT INTO taxa (name, rank) VALUES ('Linkedus bird', 'species')",
    ).lastrowid
    db.conn.execute("UPDATE keywords SET taxon_id = ? WHERE id = ?", (taxon, linked))
    db.conn.execute("UPDATE keywords SET taxon_id = NULL WHERE id = ?", (unlinked,))
    expected = {}
    for keyword, count, year in ((linked, 103, 2024), (unlinked, 102, 2025)):
        expected[keyword] = set()
        for i in range(count):
            photo = photo_ingest.add_photo(
                db, folder_id=ids["folder"], filename=f"identity-{keyword}-{i}.jpg", extension=".jpg",
                file_size=1000, file_mtime=1000.0 + keyword * 200 + i,
                timestamp=f"{year}-01-01T08:{i // 60:02d}:{i % 60:02d}",
            )
            keyword_tagging.tag_photo(db, photo, keyword)
            db.commit()
            expected[keyword].add(photo)
    entries = [entry for entry in _get_life_list(app)["species"] if entry["species"] == "Shared Bird"]
    assert [entry["taxon_id"] for entry in entries] == [taxon, None]
    client = app.test_client()
    for discriminator, keyword in (("none", unlinked), (str(taxon), linked)):
        response = client.get("/api/life-list/species", query_string={
            "species": "Shared Bird", "taxon_id": discriminator, "offset": 100,
        })
        assert response.status_code == 200
        page = response.get_json()
        assert page["photo_count"] == len(expected[keyword])
        assert page["loaded_count"] == len(expected[keyword])
        assert page["has_more"] is False
        first_page = next(entry for entry in entries if entry["taxon_id"] == (
            None if discriminator == "none" else taxon
        ))
        loaded = {photo["id"] for photo in first_page["photos"] + page["photos"]}
        assert loaded == expected[keyword]
        assert loaded.isdisjoint(expected[linked if keyword == unlinked else unlinked])
    # Existing callers without an identity discriminator keep their name-only behavior.
    legacy = client.get("/api/life-list/species", query_string={"species": "Shared Bird"})
    assert legacy.status_code == 200
    assert legacy.get_json()["photo_count"] == 103


@pytest.mark.parametrize("taxon_id", ["", "invalid", "1.5"])
def test_life_list_species_page_rejects_invalid_taxon_discriminator(life_app, taxon_id):
    app, _, _ = life_app
    response = app.test_client().get("/api/life-list/species", query_string={
        "species": "Northern Cardinal", "taxon_id": taxon_id,
    })
    assert response.status_code == 400


@pytest.mark.parametrize("common_name, shown", [
    ("Mule Deer", "Mule deer"),
    # Without a keyword spelled like the common name, the root keyword stays the title.
    ("Black-tailed Deer", "Sitka black-tailed deer"),
])
def test_life_list_titles_a_species_by_its_own_name_over_a_subspecies(life_app, common_name, shown):
    """A subspecies keyword links to its species but does not rename it."""
    app, db, ids = life_app
    parent = db.keywords.add("Mammals")
    subspecies = db.keywords.add("Sitka black-tailed deer", is_species=True)
    species = db.keywords.add("Mule deer", parent_id=parent, is_species=True)
    taxon_id = db.conn.execute(
        "INSERT INTO taxa (name, common_name, rank) VALUES ('Odocoileus hemionus', ?, 'species')", (common_name,),
    ).lastrowid
    db.conn.executemany("UPDATE keywords SET taxon_id = ? WHERE id = ?", [(taxon_id, subspecies), (taxon_id, species)])
    photo = photo_ingest.add_photo(
        db, folder_id=ids["folder"], filename="deer.jpg", extension=".jpg",
        file_size=1000, file_mtime=500.0, timestamp="2026-05-01T09:00:00",
    )
    keyword_tagging.tag_photo(db, photo, species)
    db.commit()

    entry, = (e for e in _get_life_list(app)["species"] if e["taxon_id"] == taxon_id)
    assert entry["species"].lower() == shown.lower()


def test_video_alias_joins_photo_taxon_without_replacing_best(life_app, tmp_path, monkeypatch):
    from repositories.videos import list_clips
    from video_import import import_videos

    app, db, ids = life_app
    folder = tmp_path / "videos"
    folder.mkdir()
    (folder / "sparrow.mov").write_bytes(b"clip")
    monkeypatch.setattr("video_import.probe_video", lambda _: {
        "duration": 10, "captured": "2019-03-10T01:02:03Z",
    })
    import_videos(db, [folder])
    item, = list_clips(db)
    client = app.test_client()
    response = client.post(f"/api/videos/{item['id']}/sightings?v={item['version']}",
                           json={"species": "Passer domesticus", "seconds": 5})
    assert response.status_code == 200, response.data
    payload = _get_life_list(app)
    assert payload["meta"]["species_count"] == 2
    entry = _entry(payload, "House Sparrow")
    assert entry["photo_count"] == entry["video_count"] == 1
    assert entry["best"]["id"] == ids["p3"]
    assert entry["first_seen"] == "2019-03-10T01:02:08"
