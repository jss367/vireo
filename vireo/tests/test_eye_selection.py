"""Suggest a soft eye brush from the exact animal that owns the editor mask."""

from pathlib import Path

import image_edits
import local_masks
import pytest
from catalog_stamps import EYE_KP_FINGERPRINT_VERSION
from edit_recipe import RecipeError, normalize_recipe
from PIL import Image
from PIL.PngImagePlugin import PngInfo


@pytest.fixture
def eye_photo(client_with_photo, tmp_path):
    app, db, pid = client_with_photo
    box = {"x": .1, "y": .1, "w": .5, "h": .8}
    db.detections.save(pid, [{"box": box, "confidence": .9, "category": "animal"}], detector_model="test")
    path = tmp_path / "bird.png"
    mask = Image.new("L", (800, 600))
    mask.paste(255, (120, 60, 480, 540))
    metadata = PngInfo()
    metadata.add_text("vireo_subject_frame_id", "camera")
    mask.save(path, pnginfo=metadata)
    db.masks_features.upsert_mask(pid, "sam2-small", str(path), "test", tuple(box.values()))
    db.conn.execute(
        """UPDATE photos SET mask_path=?, active_mask_variant='sam2-small',
           eye_x=.25, eye_y=.2, eye_conf=.92, eye_kp_fingerprint=? WHERE id=?""",
        (str(path), EYE_KP_FINGERPRINT_VERSION, pid),
    )
    db.commit()
    return app.test_client(), db, pid, Path(app.config["THUMB_CACHE_DIR"]).parent


def _recipe(data):
    return normalize_recipe({"local": {"mask": data["mask"], "ranges": [{
        "name": "Eye", "region": "subject", "brush": data["brush"], "adjustments": {"exposure": 1},
    }]}})


def test_eye_is_a_soft_subject_range_with_the_same_preview_and_render(eye_photo):
    client, db, pid, root = eye_photo
    response = client.post(f"/api/photos/{pid}/local-mask/eye", json={})
    assert response.status_code == 200, response.json
    data = response.json
    assert db.get_photo_edit_recipe(pid) is None
    assert data["mask"] == client.post(f"/api/photos/{pid}/local-mask/snapshot").json["mask"]
    assert data["brush"]["ref"] == data["brush"]["eye"]["ref"] != data["mask"]["ref"]
    recipe = _recipe(data)
    snapshot = local_masks.load_snapshot(root, pid, recipe)
    brush = snapshot.info["range_brushes"][data["brush"]["ref"]]
    assert brush.info["vireo_subject_frame_id"] == "camera"
    assert brush.getpixel((200, 120)) == 255
    assert 0 < brush.getpixel((212, 120)) < 255
    assert brush.getpixel((220, 120)) == 0
    assert snapshot.getpixel((220, 120)) == 255

    source = Image.new("RGB", (800, 600), (100, 100, 100))
    recipe.update(rotation=90, crop={"x": .5, "y": 0, "w": .5, "h": .5})
    weight = image_edits.range_overlay_weight(source, recipe, snapshot, 0, 1, None)
    edited = image_edits.apply_recipe_to_loaded_image(source, recipe, local_mask=snapshot)
    assert weight.shape == (400, 300)
    assert weight[200, 180] == 1 and weight[200, 230] == 0
    assert edited.getpixel((180, 200))[0] > 120
    assert edited.getpixel((230, 200))[0] == 100


@pytest.mark.parametrize("invalid", [
    "eye_x=NULL", "eye_y=1", "eye_x=.12", "eye_x=.8", "eye_conf=.01", "eye_conf=NULL",
    "eye_kp_fingerprint='old'", "mask_path=NULL",
])
def test_unsupported_eye_does_not_create_edits(eye_photo, invalid):
    client, db, pid, _ = eye_photo
    db.conn.execute(f"UPDATE photos SET {invalid} WHERE id=?", (pid,))
    db.commit()
    result = client.post(f"/api/photos/{pid}/local-mask/eye", json={})
    assert result.status_code == 400
    assert "Paint In" in result.json["error"]
    assert db.get_photo_edit_recipe(pid) is None


def test_eye_respects_painted_subject_and_rejects_stale_or_invalid_inputs(eye_photo):
    client, _, pid, _ = eye_photo
    url = f"/api/photos/{pid}/local-mask"
    active = client.post(url + "/snapshot").json["mask"]

    def erase(x):
        return client.post(url + "/correct", json={
            "mask": active, "mode": "subtract", "radius": .05, "points": [[x, .2]],
        }).json["mask"]

    corrected = erase(.4)
    result = client.post(url + "/eye", json={"mask": corrected})
    assert result.json["mask"] == corrected
    for body in ({"mask": erase(.25)}, {"mask": {**active, "source_digest": "old"}},
                 {"mask": {**corrected, "ref": "../bad"}}, {"eye_x": .25}, []):
        assert client.post(url + "/eye", json=body).status_code == 400
    assert client.post("/api/photos/9999999/local-mask/eye", json={}).status_code == 404


def test_original_eye_required_to_save_a_refined_range(eye_photo):
    client, _, pid, root = eye_photo
    data = client.post(f"/api/photos/{pid}/local-mask/eye", json={}).json
    data["brush"]["eye"]["ref"] = "123456789abc"
    recipe = _recipe(data)
    assert local_masks.range_brush_refs(recipe["local"]) == {data["brush"]["ref"], "123456789abc"}
    snapshot = local_masks.load_snapshot(root, pid, recipe)
    assert list(snapshot.info["range_brushes"]) == [data["brush"]["ref"]]
    assert client.put(f"/api/photos/{pid}/edit-recipe", json={"recipe": recipe}).status_code == 400
    for invalid in (None, {"ref": "../bad"}, {"ref": data["brush"]["ref"], "extra": True}):
        data["brush"]["eye"] = invalid
        with pytest.raises(RecipeError):
            _recipe(data)


def test_current_subject_measurement_takes_priority_over_photo_point(eye_photo):
    import config
    import subject_ranking as ranking
    from subject_readiness import REQUIRED_QUALITY_FIELDS

    client, db, pid, root = eye_photo
    photo = dict(db.photos.get(pid))
    owner = db.masks_features.active_prompt_detection(pid, include_mask_path=True)
    comparison = ranking.SubjectComparison(subject_overrides={pid: owner["id"]})
    detection, _ = ranking.resolve_subject(db, pid, comparison)
    key = ranking.analysis_key(ranking.source_path(db, photo), detection, db.get_effective_config(config.load()))
    features = dict.fromkeys(REQUIRED_QUALITY_FIELDS, .5)
    features.update(eye_status="measured", eye_conf=1.1, eye_x=.4, eye_y=.3,
                    analysis={"frame_id": "camera", "width": 800, "height": 600,
                              "source": "original", "measurement_basis": "subject_mask"})
    db.subjects.save_ranking_analysis(owner["id"], key, features, Path(owner["active_mask_path"]).read_bytes())
    db.commit()
    result = client.post(f"/api/photos/{pid}/local-mask/eye", json={})
    assert result.status_code == 200, result.json
    with Image.open(local_masks.snapshot_path(root, pid, result.json["brush"]["ref"])) as brush:
        assert brush.getpixel((320, 180)) == 255
        assert brush.getpixel((200, 120)) == 0


def test_wrong_subject_and_concurrent_subject_change_are_rejected(eye_photo, monkeypatch):
    client, db, pid, _ = eye_photo
    owner = db.masks_features.active_prompt_detection(pid)
    url = f"/api/photos/{pid}/local-mask/eye"
    db.subjects.set_choice(pid, owner["id"] + 1)
    db.commit()
    assert client.post(url, json={}).status_code == 400
    db.subjects.set_choice(pid, owner["id"])
    db.commit()
    create = local_masks.correct_snapshot

    def reject_while_publishing(**kwargs):
        result = create(**kwargs)
        db.detections.set_subject_verdict(owner["id"], "not_animal")
        db.commit()
        return result

    monkeypatch.setattr(local_masks, "correct_snapshot", reject_while_publishing)
    assert client.post(url, json={}).status_code == 400
    assert db.get_photo_edit_recipe(pid) is None
