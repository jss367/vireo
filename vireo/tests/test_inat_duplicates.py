"""Which existing observations the iNaturalist dialog calls possible duplicates."""

from unittest.mock import MagicMock, patch

import inat
import pytest
import requests
from services import keyword_tagging, photo_ingest, workspace_folders
from services.inat_duplicates import DuplicateCheck, coverage

CARDINAL, CARDINALS, BIRDS, WREN = 9083, 9082, 3, 7562
HERE = (32.7000, -117.1000)


@pytest.fixture
def catalog(tmp_path):
    from db import Database

    db = Database(str(tmp_path / "test.db"))
    for inat_id, name, common, rank, parent in (
        (BIRDS, "Aves", "Birds", "class", None),
        (CARDINALS, "Cardinalis", None, "genus", BIRDS),
        (CARDINAL, "Cardinalis cardinalis", "Northern Cardinal", "species", CARDINALS),
        (WREN, "Troglodytes aedon", "House Wren", "species", BIRDS),
    ):
        db.conn.execute(
            "INSERT INTO taxa (inat_id, name, common_name, rank, parent_id) "
            "VALUES (?, ?, ?, ?, (SELECT id FROM taxa WHERE inat_id = ?))", (inat_id, name, common, rank, parent))
    db.commit()
    return db


def _photo(db, name="bird.jpg", timestamp="2024-06-01T10:00:00"):
    folder = workspace_folders.add_folder(db, "/photos", name="photos")
    pid = photo_ingest.add_photo(db, folder_id=folder, filename=name, extension=".jpg",
                                 file_size=1000, file_mtime=1.0, timestamp=timestamp)
    db.commit()
    return pid


def _row(obs_id=1, time="2024-06-01T10:03:00-07:00", taxon=CARDINAL, **changes):
    taxa = {
        CARDINAL: {"id": CARDINAL, "name": "Cardinalis cardinalis", "preferred_common_name": "Northern Cardinal",
                   "rank_level": 10, "ancestor_ids": [BIRDS, CARDINALS, CARDINAL]},
        BIRDS: {"id": BIRDS, "name": "Aves", "preferred_common_name": "Birds", "rank_level": 50, "ancestor_ids": [BIRDS]},
        WREN: {"id": WREN, "name": "Troglodytes aedon", "preferred_common_name": "House Wren",
               "rank_level": 10, "ancestor_ids": [BIRDS, WREN]},
        None: None,
    }
    return {"id": obs_id, "observed_on": "2024-06-01", "time_observed_at": time, "taxon": taxa[taxon],
            "location": f"{HERE[0]},{HERE[1]}", "obscured": False, "positional_accuracy": None, "photos": [], **changes}


def _item(pid, **changes):
    return {"photo_id": pid, "taxon_name": "Cardinalis cardinalis", "observed_on": "2024-06-01",
            "latitude": HERE[0], "longitude": HERE[1], **changes}


def _find(db, item, *rows):
    return DuplicateCheck(db, lambda start, end: (list(rows), len(rows))).find(item)["matches"]


@pytest.mark.parametrize(("row", "reasons"), [
    (_row(), ["3 minutes apart", "0 m away"]),
    (_row(time="2024-06-01T10:00:01-07:00"), ["same capture time", "0 m away"]),
    # A finer identification of the same species, such as a subspecies.
    (_row(taxon=CARDINAL) | {"taxon": {"id": 5, "name": "C. c. superbus", "rank_level": 5,
                                       "ancestor_ids": [CARDINAL, 5]}}, ["3 minutes apart", "0 m away"]),
    # Vireo and some uploads send only a date.
    (_row(time=None), ["same day, with no time on iNaturalist to compare", "0 m away"]),
    (_row(time="2024-06-01T10:01:30-07:00", taxon=BIRDS),
     ["2 minutes apart", "0 m away", "less specific identification"]),
    (_row(time="2024-06-01T10:00:40-07:00", taxon=None), ["40 seconds apart", "0 m away"]),
    # The same instant means one press of the shutter, whatever the name or GPS says.
    (_row(time="2024-06-01T10:00:00-07:00", taxon=WREN, location="33.9,-117.1"),
     ["same capture time", "133.4 km away", "different species"]),
    (_row(location="32.9,-117.3", obscured=True), ["3 minutes apart", "exact location hidden"]),
    (_row(location="32.9,-117.3", obscured=True, private_location="32.7,-117.1"), ["3 minutes apart", "0 m away"]),
    (_row(location="32.72,-117.1", positional_accuracy=2000), ["3 minutes apart", "2.2 km away"]),
])
def test_reports_observations_that_may_show_the_same_animal(catalog, row, reasons):
    match, = _find(catalog, _item(_photo(catalog)), row)
    assert match["reasons"] == reasons
    assert match["url"] == "https://www.inaturalist.org/observations/1"


@pytest.mark.parametrize("row", [
    _row(time="2024-06-01T10:11:00-07:00"),
    _row(taxon=WREN),
    _row(time=None, taxon=WREN),
    _row(time=None, taxon=None),
    _row(time="2024-06-01T10:03:00-07:00", taxon=BIRDS),
    _row(location="32.72,-117.1"),
    _row(time=None, observed_on="2024-06-02"),
    # Not above this species, so not a vaguer name for it.
    _row(time="2024-06-01T10:01:00-07:00") | {"taxon": {"id": 47126, "name": "Plantae", "rank_level": 70,
                                                        "ancestor_ids": [47126]}},
])
def test_leaves_out_other_sightings(catalog, row):
    assert _find(catalog, _item(_photo(catalog)), row) == []


def test_a_name_the_catalog_cannot_resolve_is_said_to_be_uncompared(catalog):
    row = _row(time="2024-06-01T10:01:00-07:00")
    for name in ("", "Red thing"):
        match, = _find(catalog, _item(_photo(catalog, name + ".jpg"), taxon_name=name), row)
        assert match["reasons"] == ["1 minute apart", "0 m away", "species not compared"]


def test_any_view_of_the_observation_can_match(catalog):
    lead, side = _photo(catalog), _photo(catalog, "side.jpg", "2024-06-01T10:20:00")
    row = _row(time="2024-06-01T10:20:00-07:00")
    assert not _find(catalog, _item(lead), row)
    assert _find(catalog, _item(lead, additional_photo_ids=[side]), row)


def test_a_corrected_date_replaces_the_camera_time(catalog):
    """The capture time belongs to the date the user just called wrong."""
    match, = _find(catalog, _item(_photo(catalog, timestamp="2023-01-01T00:00:00")), _row())
    assert match["reasons"][0] == "same day, with no capture time to compare"


def test_vireos_own_uploads_are_compared_by_the_capture_time_the_account_lacks(catalog):
    """Vireo sends iNaturalist only a date, so the account alone cannot tell these two apart."""
    pid = _photo(catalog)
    burst = _photo(catalog, "burst.jpg", "2024-06-01T10:00:08")
    evening = _photo(catalog, "evening.jpg", "2024-06-01T18:00:00")
    catalog.inat.record_submission(burst, 1, "https://www.inaturalist.org/observations/1")
    catalog.inat.record_submission(evening, 2, "https://www.inaturalist.org/observations/2")
    catalog.commit()
    match, = _find(catalog, _item(pid), _row(1, time=None), _row(2, time=None))
    assert match["observation_id"] == 1 and match["photo_id"] == burst
    assert match["reasons"] == ["8 seconds apart", "0 m away", "sent from Vireo as burst.jpg"]


def test_uploads_are_compared_without_an_account(catalog):
    pid = _photo(catalog)
    for name, second, species in (("same.jpg", "05", "Northern Cardinal"), ("other.jpg", "06", "House Wren")):
        sent = _photo(catalog, name, f"2024-06-01T10:00:{second}")
        keyword_tagging.tag_photo(catalog, sent, catalog.keywords.add(species, is_species=True))
        catalog.inat.record_submission(sent, sent, f"https://www.inaturalist.org/observations/{sent}")
    catalog.commit()
    match, = DuplicateCheck(catalog, None).find(_item(pid))["matches"]
    assert match["species"] == "Northern Cardinal"
    assert match["reasons"] == ["5 seconds apart", "sent from Vireo as same.jpg"]
    # The account search covered that day and does not have it.
    match, = _find(catalog, _item(pid))
    assert match["reasons"][-1] == "not found in the iNaturalist search"


def test_the_photos_own_observation_is_left_to_its_own_warning(catalog):
    pid = _photo(catalog)
    catalog.inat.record_submission(pid, 1, "https://www.inaturalist.org/observations/1")
    catalog.commit()
    assert _find(catalog, _item(pid), _row(1)) == []


def test_a_photo_near_midnight_searches_both_days(catalog):
    read = MagicMock(return_value=([], 0))
    check = DuplicateCheck(catalog, read)
    found = check.find(_item(_photo(catalog, timestamp="2024-06-01T23:55:00")))
    read.assert_called_once_with("2024-06-01", "2024-06-02")
    assert coverage(found, "birder", public_only=False) == (
        "birder has no iNaturalist observations from 2024-06-01 to 2024-06-02.")


def test_coverage_says_what_the_search_could_not_read():
    found = {"start": "2024-06-01", "end": "2024-06-01", "read": 1000, "total": 1300}
    text = coverage(found, "birder", public_only=True)
    assert text.startswith("Checked the latest 1,000 of 1,300 observations by birder from 2024-06-01.")
    assert "could be missed" in text
    assert "no date" in coverage({**found, "start": ""}, "birder", public_only=False)


def _page(total, ids, status=200):
    page = MagicMock(status_code=status)
    page.json.return_value = {"total_results": total, "results": [{"id": i} for i in ids]}
    return page


def test_the_account_search_reads_every_page_with_the_token_in_a_header():
    pages = [_page(201, range(200)), _page(201, [200])]
    with patch("inat.requests.get", side_effect=pages) as get:
        rows, total = inat.observations_between("birder", "2024-06-01", "2024-06-02", "secret")
    assert (len(rows), total) == (201, 201)
    params = get.call_args_list[0].kwargs["params"]
    assert (params["user_id"], params["d1"], params["d2"]) == ("birder", "2024-06-01", "2024-06-02")
    assert "secret" not in str(params)
    assert get.call_args.kwargs["headers"] == {"Authorization": "Bearer secret"}


def test_the_account_search_stops_at_its_page_limit_and_says_so():
    with patch("inat.requests.get", side_effect=lambda *a, **k: _page(9000, range(200))) as get:
        rows, total = inat.observations_between("birder", "2024-06-01", "2024-06-01")
    assert get.call_count == inat.OBSERVATION_PAGES
    assert len(rows) < total == 9000


@pytest.fixture
def client(tmp_path):
    import config
    from app import create_app
    from db import Database

    config.CONFIG_PATH = str(tmp_path / "config.json")
    (tmp_path / "thumbs").mkdir()
    db = Database(str(tmp_path / "test.db"))
    pid = _photo(db)
    app = create_app(db_path=str(tmp_path / "test.db"), thumb_cache_dir=str(tmp_path / "thumbs"))
    return app.test_client(), pid


def _post(client, *items):
    return client.post("/api/inat/possible-duplicates", json={"observations": list(items)})


def test_the_route_searches_the_token_owners_account(client):
    import config

    client, pid = client
    config.save({"inat_token": "secret"})
    with (patch("inat.validate_token", return_value={"login": "birder"}),
          patch("inat.observations_between", return_value=([_row()], 1)) as read):
        data = _post(client, _item(pid), _item(pid)).get_json()
    # Two observations from one day read the account once.
    read.assert_called_once_with("birder", "2024-06-01", "2024-06-01", "secret")
    assert [len(result["matches"]) for result in data["results"]] == [1, 1]
    assert data["results"][0]["checked"] and not data["retry"]
    assert data["results"][0]["coverage"] == "Checked 1 iNaturalist observation by birder from 2024-06-01."


def test_an_expired_token_falls_back_to_the_saved_usernames_public_observations(client):
    import config

    client, pid = client
    config.save({"inat_token": "old", "inat_login": "birder"})
    with (patch("inat.validate_token", return_value=None),
          patch("inat.observations_between", return_value=([], 0)) as read):
        result, = _post(client, _item(pid)).get_json()["results"]
    read.assert_called_once_with("birder", "2024-06-01", "2024-06-01", None)
    assert "public details" in result["coverage"]


def test_without_an_account_nothing_is_requested_and_the_result_says_so(client):
    client, pid = client
    with patch("inat.requests.get", side_effect=AssertionError("no network")):
        data = _post(client, _item(pid)).get_json()
    assert data["results"][0]["checked"] is False and data["retry"] is False
    assert "No iNaturalist account" in data["results"][0]["coverage"]


def test_a_failed_search_is_never_reported_as_no_duplicates(client):
    import config

    client, pid = client
    config.save({"inat_login": "birder"})
    with patch("inat.requests.get", side_effect=requests.Timeout("slow")):
        data = _post(client, _item(pid)).get_json()
    assert data["retry"] is True and data["results"][0]["checked"] is False
    assert "could not search iNaturalist" in data["results"][0]["coverage"]


@pytest.mark.parametrize("items", [
    [], ["bird"], [{}], [{"photo_id": True}], [{"photo_id": 1, "additional_photo_ids": "2"}],
    [{"photo_id": 1, "observed_on": 20240601}], [{"photo_id": 1, "taxon_id": "9083"}],
    [{"photo_id": 1, "additional_photo_ids": list(range(2, 23))}],
])
def test_the_route_refuses_malformed_observations(client, items):
    assert _post(client[0], *items).status_code == 400


def test_the_route_refuses_photos_outside_the_library(client):
    assert _post(client[0], {"photo_id": 999}).status_code == 404
