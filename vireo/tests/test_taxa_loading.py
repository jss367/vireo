"""A taxonomy file on disk gets loaded into a catalog that has no taxa.

Keyword creation reads the ``taxa`` tables, and only the Settings download
filled them. A catalog whose file arrived another way (a Process run's
download, or a replaced catalog) kept an empty table, new species keywords
got no taxon link, and Settings still read "iNaturalist Taxonomy".
"""

import json
import os

import models
import pytest
import taxonomy
from db import Database
from job_summaries import describe_result
from services import taxa_loading
from test_taxonomy import _create_mock_taxonomy
from wait import wait_for_job

CURRENT = '{"common_name_identity_version": 1, "ambiguous_common_names": [], "last_updated": "2026-12-01"'
OLD_DWCA = '{"last_updated": "2026-05-01", "source": "iNaturalist DWCA", "taxa_by_common": {'


@pytest.fixture
def taxonomy_file(tmp_path, monkeypatch):
    """Point the app at a small readable taxonomy file and return its path."""
    path = _create_mock_taxonomy(str(tmp_path))
    monkeypatch.setattr(taxonomy, "TAXONOMY_JSON_PATH", path)
    monkeypatch.setattr(taxonomy, "LEGACY_TAXONOMY_JSON_PATH", str(tmp_path / "absent.json"))
    monkeypatch.setattr(models, "_TAXONOMY_MIN_USABLE_BYTES", 0)
    taxonomy.clear_taxonomy_cache()
    yield path
    taxonomy.clear_taxonomy_cache()


def _rewrite(path, **changes):
    with open(path) as f:
        data = json.load(f)
    # The changed keys go first: the status check reads only the file's opening bytes.
    with open(path, "w") as f:
        json.dump({**changes, **{key: value for key, value in data.items() if key not in changes}}, f)


@pytest.mark.parametrize("header,outdated", [
    (CURRENT, False),
    (CURRENT.replace(": 1,", ": 0,"), True),
    (OLD_DWCA, True),
    ('{"last_updated": "2026-03-17", "source": "test", "taxa_by_common": {', False),
])
def test_file_header_says_whether_the_common_name_index_is_outdated(header, outdated):
    assert models._common_names_outdated(header) is outdated


def test_taxonomy_info_reports_an_outdated_file(taxonomy_file):
    assert models.get_taxonomy_info()["common_names_outdated"] is False

    _rewrite(taxonomy_file, source="iNaturalist DWCA", last_updated="2026-05-01")

    assert models.get_taxonomy_info()["common_names_outdated"] is True


def test_file_to_load_is_named_only_for_an_empty_catalog_with_a_current_file(tmp_path, taxonomy_file):
    db = Database(str(tmp_path / "x.db"))
    assert taxa_loading.taxonomy_file_to_load(db) == taxonomy_file

    _rewrite(taxonomy_file, source="iNaturalist DWCA")
    assert taxa_loading.taxonomy_file_to_load(db) is None

    _rewrite(taxonomy_file, common_name_identity_version=1)
    assert taxa_loading.taxonomy_file_to_load(db) == taxonomy_file

    taxa_loading.load_taxa_from_file(db, taxonomy_file, lambda _message: None)
    assert taxa_loading.taxonomy_file_to_load(db) is None

    os.remove(taxonomy_file)
    db.conn.execute("DELETE FROM taxa")
    db.commit()
    assert taxa_loading.taxonomy_file_to_load(db) is None
    db.close()


def test_load_fills_taxa_and_links_a_species_keyword_made_before_it(tmp_path, taxonomy_file):
    db = Database(str(tmp_path / "x.db"))
    keyword_id = db.keywords.add("Song Sparrow", is_species=True)
    db.commit()
    assert db.conn.execute("SELECT taxon_id FROM keywords WHERE id = ?", (keyword_id,)).fetchone()[0] is None
    messages = []

    result = taxa_loading.load_taxa_from_file(db, taxonomy_file, messages.append)

    assert result["taxa_loaded"] == db.taxa.count() > 0
    assert result["keywords_retyped"] == 1
    linked = db.conn.execute(
        "SELECT t.name FROM keywords k JOIN taxa t ON t.id = k.taxon_id WHERE k.id = ?", (keyword_id,),
    ).fetchone()
    assert linked["name"] == "Melospiza melodia"
    assert "Retyping existing keywords..." in messages
    db.close()


def test_load_releases_the_cached_taxonomy_before_parsing_the_file(tmp_path, taxonomy_file, monkeypatch):
    db = Database(str(tmp_path / "x.db"))
    assert taxonomy.load_local_taxonomy() is not None
    assert taxonomy._taxonomy_cache is not None
    real_populate = taxonomy.populate_taxa_db_from_json
    cache_at_populate = []

    def populate(*args, **kwargs):
        cache_at_populate.append(taxonomy._taxonomy_cache)
        return real_populate(*args, **kwargs)

    monkeypatch.setattr(taxonomy, "populate_taxa_db_from_json", populate)

    result = taxa_loading.load_taxa_from_file(db, taxonomy_file, lambda _message: None)

    assert cache_at_populate == [None]
    assert result["taxa_loaded"] == db.taxa.count() > 0
    assert taxonomy._taxonomy_cache is not None
    db.close()


def test_a_failed_load_leaves_no_partial_table(tmp_path, taxonomy_file, monkeypatch):
    db = Database(str(tmp_path / "x.db"))

    def fail(*_args):
        raise RuntimeError("parents failed")

    # Raised after the taxa rows are inserted and before the load commits.
    monkeypatch.setattr(taxonomy, "_resolve_taxa_parents", fail)

    with pytest.raises(RuntimeError, match="parents failed"):
        taxa_loading.load_taxa_from_file(db, taxonomy_file, lambda _message: None)

    # A later commit on the connection must find nothing left to write.
    db.commit()
    assert db.taxa.count() == 0
    db.close()


def _load_jobs(app):
    return [job for job in app._job_runner.list_jobs() if job["type"] == "load-taxonomy"]


def test_startup_loads_the_file_into_a_catalog_with_no_taxa(app_and_db, taxonomy_file):
    app, db = app_and_db
    assert db.taxa.count() == 0

    app._kickoff_taxa_load()
    job = wait_for_job(lambda: (_load_jobs(app) or [None])[0])

    assert job["status"] == "completed", job
    assert job["origin"] == "system"
    assert job["result"]["taxa_loaded"] > 0
    assert db.taxa.count() == job["result"]["taxa_loaded"]

    # The catalog has taxa now, so no second job starts.
    app._kickoff_taxa_load()
    assert len(_load_jobs(app)) == 1


def test_startup_does_not_load_an_outdated_file(app_and_db, taxonomy_file):
    app, db = app_and_db
    _rewrite(taxonomy_file, source="iNaturalist DWCA")

    app._kickoff_taxa_load()

    assert _load_jobs(app) == []
    assert db.taxa.count() == 0


def test_taxonomy_info_says_how_many_taxa_the_catalog_holds(app_and_db, taxonomy_file):
    app, db = app_and_db
    client = app.test_client()
    assert client.get("/api/taxonomy/info").get_json()["catalog_taxa"] == 0

    taxa_loading.load_taxa_from_file(db, taxonomy_file, lambda _message: None)

    info = client.get("/api/taxonomy/info").get_json()
    assert info["catalog_taxa"] == db.taxa.count() > 0
    assert info["common_names_outdated"] is False


def test_load_job_summary():
    summary = describe_result("load-taxonomy", {"taxa_loaded": 1260628, "keywords_retyped": 1})["summary"]
    assert summary == "1,260,628 taxa loaded into the catalog; 1 keyword linked or retyped"
