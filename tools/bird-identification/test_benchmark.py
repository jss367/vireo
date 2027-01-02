"""Local, synthetic checks for the public benchmark. No models or personal data."""

import json
import sqlite3

import bird_benchmark as bench
import pytest
from PIL import Image


def test_selection_uses_one_species_tag_and_one_confident_animal(tmp_path):
    catalog = tmp_path / "sample.db"
    db = sqlite3.connect(catalog)
    db.executescript("""
        CREATE TABLE taxa(id, parent_id, name, rank);
        CREATE TABLE photos(id, folder_id);
        CREATE TABLE keywords(id, taxon_id, is_species, type);
        CREATE TABLE photo_keywords(photo_id, keyword_id);
        CREATE TABLE library_folders(folder_id);
        CREATE TABLE library_photos(photo_id);
        CREATE TABLE preview_cache(photo_id, size);
        CREATE TABLE detections(id INTEGER PRIMARY KEY,photo_id,detector_model,category,frame_id,
            subject_verdict,detector_confidence,box_x,box_y,box_w,box_h);
        INSERT INTO taxa VALUES (1,NULL,'Aves','class'), (2,1,'Test bird','species'), (3,1,'Other bird','species');
        INSERT INTO keywords VALUES (20,2,1,'taxonomy'), (30,3,1,'taxonomy');
        INSERT INTO library_folders VALUES (1);
        INSERT INTO photos VALUES (1,1),(2,1),(3,1),(4,1),(5,1),(6,2),(7,1);
        INSERT INTO photo_keywords VALUES (1,20),(2,20),(3,30),(4,30),(5,30),(5,20),(6,30),(7,30);
        INSERT INTO preview_cache SELECT id,1920 FROM photos;
        INSERT INTO detections SELECT id,id,'megadetector-v6','animal',NULL,NULL,0.5,.2,.2,.3,.3 FROM photos;
        UPDATE detections SET subject_verdict='not_animal' WHERE id=3;
        UPDATE detections SET detector_confidence=.49 WHERE id=4;
        INSERT INTO detections VALUES (8,7,'megadetector-v6','animal',NULL,NULL,.2,.1,.1,.2,.2);
    """)
    db.close()
    for n in range(1, 8):
        (tmp_path / f"{n}_1920.jpg").touch()
    before = catalog.read_bytes()
    rows = bench.select(catalog, tmp_path)
    assert len(rows) == 1 and rows[0][0] in (1, 2)
    assert rows == bench.select(catalog, tmp_path)
    assert before == catalog.read_bytes()


def test_crop_padding_and_digest(tmp_path):
    path = tmp_path / "1_1920.jpg"
    Image.new("RGB", (100, 50)).save(path)
    rows = [(1, "Private species", 0.0, 0.2, 0.5, 0.5)]
    images, digest = bench.load_sample(tmp_path, rows)
    assert images[0].size == (60, 35)
    Image.new("RGB", (100, 50), "red").save(path)
    assert bench.load_sample(tmp_path, rows)[1] != digest
    with pytest.raises(ValueError):
        bench.load_sample(tmp_path, [("../1", *rows[0][1:])])


def test_warmups_rotation_and_measurements(monkeypatch):
    calls = []

    def fake_classifier(model, folder):
        def predict(image):
            calls.append((model, image))
            return ["first"]

        return predict, ["first"]

    monkeypatch.setattr(bench, "classifier", fake_classifier)
    clock = iter(range(200))
    monkeypatch.setattr(bench.time, "perf_counter", lambda: next(clock))
    models = bench.MODELS
    results, vocabulary, times = bench.measure(dict.fromkeys(models), range(4))
    assert vocabulary == {"first"}
    assert [name for name, _ in calls[16:20]] == [*models[1:], models[0]]
    for model in models:
        assert [image for name, image in calls if name == model] == [0, 1, 2, 0, 1, 2, 3]
        assert len(results[model]) == 4
        assert times[model] == {"loadMs": 1000, "totalMs": 4000, "medianMs": 1000, "p95Ms": 1000}


def test_report_only_includes_aggregates_and_accounts_for_lost_matches():
    truth = ["private A", "private B", "private C", "private D"]
    eva, bio, tie, alt = bench.MODELS
    guesses = {
        eva: [["x"], [truth[1]], [truth[2]], ["x"]],
        bio: [[truth[0]], ["x"], [truth[2]], ["y", truth[3]]],
        tie: [[truth[0]], ["x"], ["x"], ["z"]],
        alt: [["x"]] * 4,
    }
    result = bench.report(truth, guesses, set(truth[:3]), {m: {} for m in bench.MODELS})
    assert "private" not in json.dumps(result)
    assert result["outsideSize"] == 1
    assert result["splitSize"] == 0 and result["missingSize"] == 1
    assert result["models"][eva]["listed"] == {"first": 2, "five": 2}
    assert result["models"][bio]["outside"] == {"first": 0, "five": 1}
    assert result["vote"] == {"disagreements": 3, "switched": 2, "gained": 1, "lost": 1}


def test_credit_requires_a_reviewed_pre_split_prediction_from_inat21():
    truth = ["setophaga aestiva", "numenius hudsonicus", "fringilla spodiogenys", "other bird"]
    older = ["setophaga petechia", "numenius phaeopus", "fringilla coelebs"]
    guesses = {model: [[name] for name in older] + [["wrong"]] for model in bench.MODELS}
    result = bench.report(truth, guesses, set(older), {m: {} for m in bench.MODELS})
    assert (result["listedSize"], result["splitSize"], result["missingSize"]) == (0, 3, 1)
    for model, scores in result["models"].items():
        assert scores["first"] == scores["five"] == 0
        assert scores["missing"] == {"first": 0, "five": 0}
        hits = 3 if model == bench.MODELS[0] else 0
        assert scores["adjusted"] == scores["splits"] == {"first": hits, "five": hits}
    assert all(name not in json.dumps(result) for name in truth + older)


def test_coverage_depends_on_both_labels_and_credit_respects_rank():
    truth = ["setophaga aestiva", "numenius hudsonicus", "fringilla spodiogenys", "numenius hudsonicus"]
    vocab = {"setophaga aestiva", "setophaga petechia", "numenius phaeopus", "wrong"}
    rows = [["setophaga petechia"], ["wrong", "numenius phaeopus"], ["wrong"], ["wrong"]]
    result = bench.report(truth, dict.fromkeys(bench.MODELS, rows), vocab, {m: {} for m in bench.MODELS})
    assert (result["listedSize"], result["splitSize"], result["missingSize"]) == (1, 2, 1)
    scores = result["models"][bench.MODELS[0]]
    assert scores["splits"] == scores["adjusted"] == {"first": 0, "five": 1}
    assert scores["five"] == 0


def test_vote_scores_each_changed_answer_at_its_own_taxonomic_resolution():
    truth = ["numenius hudsonicus"] * 3
    guesses = {m: [["numenius hudsonicus"], ["wrong"], ["numenius hudsonicus"]] for m in bench.MODELS}
    guesses[bench.MODELS[0]] = [["numenius phaeopus"], ["numenius phaeopus"], ["wrong"]]
    result = bench.report(truth, guesses, {"numenius phaeopus", "wrong"}, {m: {} for m in bench.MODELS})
    assert result["vote"] == {"disagreements": 3, "switched": 3, "gained": 1, "lost": 1}
