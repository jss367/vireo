"""Process model selection, migration and workspace vocabulary."""
import sqlite3

import labels
import models
import pytest
import schema
from classifier import Classifier
from services import pipeline_launch, saved_processes, workspace_config

INAT = "timm-inat21-eva02-l"
BIO = "bioclip-2.5-vith14"


def test_full_uses_installed_pair_and_snapshots_for_import(app_and_db, monkeypatch):
    app, db = app_and_db
    specs = [{"id": mid, "model_type": kind, "name": mid, "downloaded": True,
              "weights_path": "/models", "model_str": mid} for mid, kind in
             [(INAT, "timm"), ("bioclip", "bioclip"), (BIO, "bioclip")]]
    monkeypatch.setattr(models, "get_models", lambda: specs)
    monkeypatch.setattr(models, "tree_of_life_ready", lambda *args: True)
    workspace_config.set_workspace_active_labels(db, [])
    db.commit()
    processes = app.test_client().get("/api/processes").get_json()
    full = next(p for p in processes if p["name"] == "Full")
    assert full["auto_models"] and full["model_ids"] == [BIO, INAT]
    assert "BioCLIP-2.5" in full["model_names"]
    assert db.processes.get(full["id"])["model_ids"] == []
    snapshot = saved_processes.resolve_process(db, full["id"])
    params = pipeline_launch._process_pipeline_params(1, snapshot)
    assert params.model_ids == [BIO, INAT]
    assert pipeline_launch._chained_classification_blocker(db, params, full["id"]) is None
    specs.pop()
    assert BIO in pipeline_launch._chained_classification_blocker(db, params, full["id"])
    specs.pop()
    assert saved_processes.resolve_process(db, full["id"])["model_ids"] == [INAT]
    specs[:] = [{"id": BIO, "model_type": "bioclip", "name": BIO, "downloaded": True,
                 "weights_path": "/models", "model_str": BIO}]
    assert saved_processes.resolve_process(db, full["id"])["model_ids"] == [BIO]
    specs.clear()
    assert "model_ids" not in saved_processes.resolve_process(db, full["id"])


def test_pins_survive_edits_and_allow_explicit_reset(app_and_db):
    app, db = app_and_db
    client = app.test_client()
    proc = client.post("/api/processes", json={"name": "Pair", "model_ids": [BIO, INAT]}).get_json()
    pid = proc["id"]
    assert proc["model_ids"] == [BIO, INAT]
    url = f"/api/processes/{pid}"
    assert client.put(url, json={"name": "New name"}).get_json()["model_ids"] == [BIO, INAT]
    for ids in ([BIO, BIO], "invalid", [1], ["  "], [{}]):
        assert client.put(url, json={"model_ids": ids}).status_code == 400
    assert saved_processes.resolve_process(db, pid)["model_ids"] == [BIO, INAT]
    client.put(url, json={"skip_classify": True})
    assert "model_ids" not in saved_processes.resolve_process(db, pid)
    assert client.put(url, json={"model_ids": None}).get_json()["model_ids"] is None


def test_migration_preserves_custom_processes_and_later_pins():
    conn = sqlite3.connect(":memory:")
    conn.executescript("""
        CREATE TABLE saved_processes(name TEXT, is_seed INTEGER, sort_order INTEGER, skip_classify INTEGER);
        INSERT INTO saved_processes VALUES ('Full',1,1,0),('Custom',0,2,0),('Renamed',1,1,0),('Full',0,1,0);
    """)
    schema._save_process_models(conn)
    assert list(conn.execute("SELECT model_ids FROM saved_processes")) == [("[]",), (None,), (None,), (None,)]
    conn.execute("UPDATE saved_processes SET model_ids=NULL")
    schema._save_process_models(conn)
    assert not conn.execute("SELECT COUNT(model_ids) FROM saved_processes").fetchone()[0]
    conn.close()


def test_unset_workspace_cannot_silently_inherit_a_foreign_list(app_and_db, tmp_path, monkeypatch):
    _, db = app_and_db
    ws = db.require_workspace_id()
    db.workspaces.update(ws, name="Brazil 2026", config_overrides={})
    path = tmp_path / "species.txt"
    path.write_text("Bird\n")
    ca = {"place_name": "California, US", "labels_file": str(path)}
    saved = [ca]
    monkeypatch.setattr(labels, "get_saved_labels", lambda: saved)
    monkeypatch.setattr(labels, "get_active_labels", lambda: [ca])
    assert workspace_config.classification_labels(db) == []
    saved.append({"place_name": "Brazil", "labels_file": str(path)})
    assert workspace_config.classification_labels(db) == [str(path)]
    saved.append({"place_name": "Brazil, Indiana", "labels_file": str(path)})
    assert workspace_config.classification_labels(db) == []
    workspace_config.set_workspace_active_labels(db, ["/explicit"])
    assert workspace_config.classification_labels(db) == ["/explicit"]
    workspace_config.set_workspace_active_labels(db, [])
    assert workspace_config.classification_labels(db) == []


def test_unset_workspace_keeps_global_nonregional_lists(app_and_db, tmp_path, monkeypatch):
    _, db = app_and_db
    db.workspaces.update(db.require_workspace_id(), name="Brazil 2026", config_overrides={})
    ca = {"place_name": "California, US", "labels_file": str(tmp_path / "ca.txt")}
    custom = {"labels_file": str(tmp_path / "custom.txt")}
    active = [ca, custom]
    monkeypatch.setattr(labels, "get_saved_labels", lambda: [ca])
    monkeypatch.setattr(labels, "get_active_labels", lambda: active)
    assert workspace_config.classification_labels(db) == [custom["labels_file"]]
    active.remove(custom)
    assert workspace_config.classification_labels(db) == []


@pytest.mark.parametrize("species", ["migratorius", "Turdus migratorius"])
def test_tree_of_life_preserves_binomial(species):
    classifier = object.__new__(Classifier)
    classifier._tol_classes = [{"genus": "Turdus", "species": species}]
    result = classifier._tol_result(0, .9, .2)
    assert result["species"] == result["taxonomy"]["scientific_name"] == "Turdus migratorius"
