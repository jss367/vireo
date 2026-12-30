"""Automatic edits are compared on the subject and remain private to publication."""

import io
import json
from dataclasses import replace
from pathlib import Path

import local_masks
import numpy as np
import pytest
from catalog_stamps import EYE_KP_FINGERPRINT_VERSION
from edit_quality import measure_edit, score_edit
from export import load_export_image
from float_image import FloatImage
from image_edits import apply_recipe
from PIL import Image
from publication import Publication, resolve_preview
from publication_edits import highlight_recovery, tone_options, trusted_eye
from publication_quality import Appearance, measure
from publication_species import WebsiteSubjects
from services import edit_suggestions, keyword_tagging
from services.edit_suggestions import PublicationPlan
from site_selections import SiteSelections

BOX = {"x": 0.2, "y": 0.2, "w": 0.6, "h": 0.6}


def _scene():
    """Patterned dark fur with a white sky and foliage, at the camera aspect."""
    y, x = np.indices((600, 800))
    mask = ((x - 400) / 240) ** 2 + ((y - 300) / 180) ** 2 < 1
    fur = 115 + 28 * np.sin(x / 3) + 12 * np.cos(y / 7)
    sky = np.where(x < 210, 255, 155)
    pixels = np.where(mask, fur, sky).astype("uint8")
    return pixels, mask


def test_softer_sky_can_win_but_gray_whites_and_lost_fur_cannot():
    pixels, mask = _scene()

    def metrics(data):
        with Image.fromarray(data) as img:
            return measure_edit(img, BOX, mask)

    source = metrics(pixels)
    gentler = metrics(np.minimum(pixels, 246))
    washed = metrics(np.minimum(pixels, 183))
    smoothed = metrics(np.where(mask, 115, np.minimum(pixels, 246)).astype("uint8"))
    base = score_edit(source, source).total
    assert score_edit(source, gentler).total > base
    assert score_edit(source, washed).total < base
    assert score_edit(source, smoothed).total < base
    # Sharpening the silhouette, adding grain or pushing a color cast
    # cannot earn points for a rendering of the same exposure.
    assert score_edit(source, replace(source, texture=source.texture * 1.1)).total == base
    for degraded in (
        replace(source, texture=source.texture * 2),
        replace(source, noise=source.noise + 4),
        replace(source, color=(1.5, 0.7, 0.8)),
        replace(source, highlights=0.2),
    ):
        assert score_edit(source, degraded).total < base


def _bird_on_grass(bird, ground, contrast):
    y, x = np.indices((512, 768))
    mask = ((x - 384) / 120) ** 2 + ((y - 256) / 160) ** 2 < 1
    feathers = bird + 22 * np.sin(x / 3) + 8 * np.cos(y / 7)
    grass = ground + contrast * np.sin((x + y) / 3)
    pixels = np.where(mask, feathers, grass).clip(0, 255).astype("uint8")
    with Image.fromarray(pixels) as image:
        return measure_edit(image, BOX, mask)


def test_recover_textured_highlights_without_graying_blank_sky():
    bright = _bird_on_grass(68, 239, 13)
    recovered = _bird_on_grass(68, 195, 24)
    sky = _bird_on_grass(68, 255, 0)
    gray = _bird_on_grass(68, 190, 0)
    assert score_edit(bright, recovered).endpoints == 1
    assert score_edit(sky, recovered).endpoints == 1
    assert score_edit(sky, gray).endpoints < 0.1
    assert score_edit(bright, recovered).total > score_edit(bright, bright).total


def test_bright_grass_is_distinct_from_snow_and_pale_sky_at_similar_brightness():
    def patches(color):
        with Image.new("RGB", (512, 384), color) as image:
            return measure_edit(image, BOX).patches

    grass = patches((232, 255, 183))
    snow = patches((240, 240, 240))
    sky = patches((230, 241, 253))
    assert np.allclose(grass.level, snow.level, atol=1)
    assert not grass.grayed_whites(patches((190, 213, 150)))
    for white in (sky, snow):
        assert white.grayed_whites(patches((200, 200, 200))) > .9


def test_near_white_sky_has_a_gradual_penalty_and_cannot_hide_behind_new_whites():
    sky = _bird_on_grass(68, 245, 0)
    soft = _bird_on_grass(68, 229, 0)
    gray = _bird_on_grass(68, 219, 0)
    assert 0 < sky.patches.grayed_whites(soft.patches) < 0.05
    assert sky.patches.grayed_whites(gray.patches) > 0.2
    # The same amount of white in another part of the frame cannot
    # compensate for graying the original sky.
    pixels = np.full((256, 512), 180, dtype=np.uint8)
    pixels[:, :256] = 255
    with Image.fromarray(pixels) as left, Image.fromarray(np.fliplr(pixels)) as right:
        assert measure_edit(left, BOX).patches.grayed_whites(measure_edit(right, BOX).patches) > 0.45


def test_washout_veto_requires_both_brightening_and_lost_background_detail(monkeypatch):
    source = _bird_on_grass(43, 203, 20)
    washed = _bird_on_grass(85, 239, 5)
    assert source.patches.washed_out(washed.patches)
    assert not source.patches.washed_out(_bird_on_grass(85, 239, 20).patches)
    assert not source.patches.washed_out(_bird_on_grass(85, 205, 5).patches)
    assert not _bird_on_grass(43, 200, 0).patches.washed_out(washed.patches)

    # The candidate can win on subject brightness without clipping a
    # single pixel. The comparison must still refuse the loss of detail.
    assert score_edit(source, washed).total > score_edit(source, source).total
    run = Publication(None, "", {})
    appearance = Appearance(.6, 500, 0, 1)
    monkeypatch.setattr(run, "_measure", lambda *args: (appearance, washed))
    tone = {"adjustments": {"exposure": 0.7}}
    assert run._compare_edits({}, {}, BOX, appearance, source, [tone], None, None, None) is None


def test_dark_feathers_allow_a_modest_lift_but_crushed_shadows_need_more():
    dark = _bird_on_grass(60, 215, 25)
    lifted = replace(dark, middle=72)
    brighter = replace(dark, middle=95)
    assert score_edit(dark, lifted).exposure > score_edit(dark, brighter).exposure
    blocked = replace(dark, shadows=0.15)
    assert score_edit(blocked, lifted).exposure < score_edit(blocked, brighter).exposure


@pytest.mark.parametrize("local_first", [True, False])
def test_backlit_local_preference_only_breaks_close_ties(monkeypatch, local_first):
    run = Publication(None, "", {})
    source = _bird_on_grass(68, 239, 13)
    appearance = Appearance(.6, 500, 0, 1)
    global_edit = {"adjustments": {"exposure": 0.3}}
    local_edit = {"local": {"regions": []}}
    options = [local_edit, global_edit] if local_first else [global_edit, local_edit]
    winner = replace(source, middle=80, glare=0.)

    def compare(local, whole):
        monkeypatch.setattr(run, "_measure", lambda p, f, b, r, *args: (appearance, local if "local" in r else whole))
        return run._compare_edits({}, {}, BOX, appearance, source, options, None, None, None)

    assert compare(replace(winner, glare=0.01), winner) == local_edit
    assert compare(replace(winner, glare=0.1), winner) == global_edit
    assert compare(replace(source, glare=source.glare - 0.001), source) is None


def test_reliable_eye_controls_clarity_only_on_the_active_animal():
    pixels, mask = _scene()
    owner = dict(
        eye_kp_fingerprint=EYE_KP_FINGERPRINT_VERSION,
        eye_conf=0.9,
        eye_x=0.5,
        eye_y=0.5,
        **{"box_" + k: v for k, v in BOX.items()},
    )
    pipeline = {"eye_detect_enabled": True}
    with Image.fromarray(mask.astype("uint8") * 255) as bitmap:
        eye = trusted_eye(owner, bitmap, pipeline)
        assert eye == (0.5, 0.5)
        for change in (
            {"eye_conf": 0.1},
            {"eye_x": 0.99},
            {"eye_kp_fingerprint": "old"},
            {"eye_x": 0.21, "eye_y": 0.21},
            {"eye_conf": float("nan")},
        ):
            assert trusted_eye({**owner, **change}, bitmap, pipeline) is None
        assert trusted_eye(owner, bitmap, {}) is None
    with Image.fromarray(pixels) as image:
        original = measure_edit(image, BOX, mask, eye)
    pixels[248:352, 348:452] = 115
    with Image.fromarray(pixels) as image:
        edited = measure_edit(image, BOX, mask, eye)
        body = measure_edit(image, BOX, mask)
    assert score_edit(original, edited).clarity < 0.5
    assert score_edit(original, body).clarity > 0.95


@pytest.fixture
def backlit(client_with_photo, tmp_path):
    app, db, pid = client_with_photo
    directory = Path(app.config["THUMB_CACHE_DIR"]).parent
    pixels, mask = _scene()
    with Image.fromarray(pixels).convert("RGB") as image:
        image.save(tmp_path / "photos" / "test.jpg", quality=96)
    path = tmp_path / "subject.png"
    with Image.fromarray(mask.astype("uint8") * 255) as image:
        image.save(path)
    db.detections.save(pid, [{"box": BOX, "confidence": 0.95, "category": "animal"}], detector_model="test")
    db.masks_features.upsert_mask(pid, "sam2-small", str(path), "test", tuple(BOX.values()))
    db.conn.execute(
        """UPDATE photos SET mask_path=?, active_mask_variant='sam2-small',
                       quality_score=.8, flag='flagged' WHERE id=?""",
        (str(path), pid),
    )
    db.commit()
    return app.test_client(), db, pid, directory, path


def test_five_distinct_tones_and_no_local_mask_for_ambiguous_frame(backlit):
    _, db, pid, directory, _ = backlit
    photo = db.photos.get(pid)
    owner = dict(db.masks_features.active_prompt_detection(pid, include_eye_source=True))
    pixels, mask = _scene()
    with Image.fromarray(pixels) as image:
        source = measure_edit(image, BOX, mask)
    tone = {"exposure": -0.4, "highlights": -70, "noise_reduction": 30, "denoise_mode": "camera"}
    plan = PublicationPlan({"adjustments": tone}, {"exposure": -0.2}, True)
    choices = tone_options(plan, source, photo, directory, owner)
    assert len(choices) == 5
    assert choices[0]["adjustments"] == tone
    assert choices[1]["adjustments"]["highlights"] == -35
    assert "highlights" not in choices[2]["adjustments"]
    assert choices[3]["adjustments"]["texture"] > 0
    local = choices[4]["local"]
    assert local["mask"]["feather"] > 0
    regions = {r["region"]: r["adjustments"] for r in local["regions"]}
    assert regions["background"]["noise_reduction"] > 0 > regions["subject"]["noise_reduction"]
    assert regions["background"]["highlights"] < regions["subject"]["highlights"]
    ambiguous = replace(plan, use_mask=False, subject=None)
    assert len(tone_options(ambiguous, source, photo, directory, owner)) == 2
    assert len(tone_options(plan, source, photo, directory, None)) == 4


def test_local_edit_round_trip_and_stale_mask_refusal(backlit):
    client, db, pid, directory, path = backlit
    run = Publication(db, str(directory), db.effective_config())
    version = run.explicit(pid)
    assert version.automatic and "local" in version.recipe
    assert not db.get_photo_edit_recipe(pid) and not db.edit_suggestions.get(pid)
    token = run.preview(pid)
    proof = {"X-Vireo-Publication": token}
    url = f"/api/inat/prepare/{pid}"
    assert client.get(url, headers=proof).get_json()["publication_recipe"] == version.recipe
    ref = version.recipe["local"]["mask"]["ref"]
    snapshot = Path(local_masks.snapshot_path(directory, pid, ref))
    assert snapshot.read_bytes() == path.read_bytes()
    with Image.new("L", (800, 600), 255) as wrong:
        wrong.save(snapshot)
    assert client.get(url, headers=proof).status_code == 409
    snapshot.unlink()
    assert resolve_preview(db, pid, token, str(directory)) == version.recipe
    assert snapshot.read_bytes() == path.read_bytes()

    photo = db.photos.get(pid)
    folders = {photo["folder_id"]: db.folders.get(photo["folder_id"])["path"]}
    with (
        load_export_image(photo, directory, folders) as original,
        load_export_image(photo, directory, folders, recipe=version.recipe) as edited,
    ):
        assert edited.getpixel((40, 100))[0] < original.getpixel((40, 100))[0]
        assert abs(edited.getpixel((400, 300))[0] - original.getpixel((400, 300))[0]) < 12
        # Comparing the edits must not replace the evidence used to rank photos.
        assert version.appearance == measure(original, BOX, foreground=_scene()[1])
    with Image.new("L", (800, 600), 0) as changed:
        changed.save(path)
    assert client.get(url, headers=proof).status_code == 409
    with pytest.raises(ValueError, match="Prepare it again"):
        run.validate([pid])


def test_automatic_inat_preview_uses_the_chosen_mask(backlit):
    client, db, pid, _, _ = backlit
    url = f"/api/inat/prepare/{pid}"
    prepared = client.get(url, headers={"X-Vireo-Publication": "auto"}).get_json()
    recipe = prepared["publication_recipe"]
    assert "local" in recipe
    response = client.get(
        f"/photos/{pid}/edit-preview", query_string={"size": 720, "apply_crop": 1, "recipe": json.dumps(recipe)}
    )
    assert response.status_code == 200
    with Image.open(io.BytesIO(response.data)) as preview:
        assert preview.getpixel((36, 90))[0] < 250
    assert not db.get_photo_edit_recipe(pid)


def test_recommendation_and_website_reuse_the_local_edit(backlit):
    _, db, pid, directory, _ = backlit
    entry = {"species": "Blue Jay", "photos": [{"id": pid, "filename": "test.jpg", "is_highlighted": True}]}

    def prepare(**kwargs):
        return Publication(db, str(directory), db.effective_config(), cache_dir=directory, **kwargs)

    batch = prepare()
    assert batch.prepare_recommendation(entry, life=True) == {pid}
    recipe = batch.overrides([pid])[pid]
    assert "local" in recipe
    Path(local_masks.snapshot_path(directory, pid, recipe["local"]["mask"]["ref"])).unlink()
    review = prepare().prepare_for_review(entry, life=True)
    assert review["preparation"]["measurements_reused"] == 1
    assert resolve_preview(db, pid, review["publication_token"], directory) == recipe

    for reuse in (0, 1):
        cache = SiteSelections(directory, db._db_path, db.catalog_key)
        run = prepare(selections=cache)
        assert run.choose(entry, life=True, subjects=WebsiteSubjects(db, run.checkpoint)) == entry["photos"]
        run.validate([pid])
        run.save_preparation()
        assert run.reused == reuse
        assert run.overrides([pid])[pid] == recipe


def test_virtual_copy_is_scored_previewed_and_invalidated_without_editing_the_original(backlit, monkeypatch):
    from publication import Version
    from publication_quality import Appearance

    _, db, pid, directory, _ = backlit
    entry = {"species": "Blue Jay", "photos": [{"id": pid, "filename": "test.jpg", "quality_score": .8}]}
    with db.transaction():
        db.photo_versions.create(pid, {"crop": dict(x=0., y=0., w=.2, h=.2)}, kind="snapshot")
        db.photo_versions.create(pid, None)
        copy = db.photo_versions.create(pid, {"crop": dict(x=.1, y=.1, w=.8, h=.8)})
    assert db.photo_versions.publication_copies([pid]) == {pid: (copy["recipe"],)}

    def prepare():
        return Publication(db, str(directory), db.effective_config(), cache_dir=directory)

    def original(*args):
        return Version(Appearance(.33, 500, 0, 1), None, False)

    monkeypatch.setattr(Publication, "_best_render", original)
    run = prepare()
    first = run.prepare_for_review(entry, life=True)
    token = first["publication_token"]
    assert resolve_preview(db, pid, token, directory) == copy["recipe"]
    cached = prepare()
    cached.prepare_recommendation(entry, life=True)
    assert cached.prepared.hits == {pid}
    assert cached.overrides([pid]) == {pid: copy["recipe"]}
    assert not db.get_photo_edit_recipe(pid)
    assert cached.choose(entry, cover=pid)
    assert not cached.overrides([pid])
    # An automatic placement of the same source must consider copies again.
    assert cached.choose(entry)
    assert cached.overrides([pid]) == {pid: copy["recipe"]}
    # A pinned cover cannot inherit the automatic comparison's copy.
    pinned = prepare()
    assert pinned.choose(entry, cover=pid, subjects=WebsiteSubjects(db, pinned.checkpoint))
    assert not pinned.overrides([pid])
    with db.transaction():
        db.photo_versions.delete(pid, copy["id"])
    assert prepare().prepared.status(entry, entry["photos"])["state"] == "changed"
    with pytest.raises(ValueError, match="changed"):
        resolve_preview(db, pid, token, directory)


@pytest.mark.parametrize("pinned_first", [True, False])
def test_shared_site_source_keeps_the_pinned_render_after_both_comparisons(backlit, monkeypatch, pinned_first):
    from publication import Version, prepare_site

    _, db, pid, directory, _ = backlit
    with db.transaction():
        copy = db.photo_versions.create(pid, {"crop": dict(x=.1, y=.1, w=.8, h=.8)})
    monkeypatch.setattr(Publication, "_best_render", lambda *args: Version(Appearance(.33, 500, 0, 1), None, False))

    def group(pinned):
        photo = {"id": pid, "filename": "test.jpg", "quality_score": .8, "is_highlighted": pinned}
        return {"species": "Blue Jay", "photos": [photo]}

    for reuse in (0, 2):
        cache = SiteSelections(directory, db._db_path, db.catalog_key)
        run = Publication(db, str(directory), db.effective_config(), selections=cache)
        life = {"species": [group(pinned_first)], "meta": {}}
        gallery = {"buckets": [group(not pinned_first)], "unidentified": {"photos": []}, "meta": {}}
        prepare_site(run, life, gallery, {"photos_per_species": 1, "limit_per_bucket": 1})
        assert run.reused == reuse
        # Both groups made independent comparisons. The site writes one file per source.
        renders = [record["choices"][0][2] for record in cache.pending.values()]
        assert len(renders) == 2 and None in renders and copy["recipe"] in renders
        assert not run.overrides([pid])
        run.validate([pid])
        run.save_preparation()


@pytest.mark.parametrize("corrected", [False, True])
def test_copy_uses_its_saved_mask_and_brush_across_preview_and_site_reuse(backlit, monkeypatch, corrected):
    from publication import Version

    _, db, pid, directory, path = backlit
    entry = {"species": "Blue Jay", "photos": [{"id": pid, "filename": "test.jpg", "quality_score": .8}]}
    owner = dict(db.masks_features.active_prompt_detection(pid, include_eye_source=True))
    mask = local_masks.create_snapshot(photo_id=pid, mask_row=owner, vireo_dir=directory)
    if corrected:
        mask = local_masks.correct_snapshot(vireo_dir=directory, photo_id=pid, mask=mask,
                                            mode="subtract", radius=.05, points=[[.5, .5]])
    with Image.new("L", (800, 600), 255) as brush, io.BytesIO() as buffer:
        brush.save(buffer, format="PNG")
        ref = local_masks._publish_snapshot(directory, pid, buffer.getvalue())
    local = {"mask": mask, "ranges": [{"name": "Feathers", "region": "subject", "brush": {"ref": ref},
                                       "adjustments": {"exposure": -.1}}]}
    with db.transaction():
        recipe = db.photo_versions.create(pid, {"local": local})["recipe"]
    if not corrected:
        # Process regenerates the active mask. The saved version still owns the original pixels.
        with Image.open(path) as current:
            current.putpixel((0, 0), 255)
            current.save(path)

    def prepare(**kwargs):
        return Publication(db, str(directory), db.effective_config(), cache_dir=directory, **kwargs)

    monkeypatch.setattr(Publication, "_best_render", lambda *args: Version(Appearance(.33, 500, 0, 1), None, False))
    result = prepare().prepare_for_review(entry, life=True)
    token = result["publication_token"]
    assert resolve_preview(db, pid, token, directory) == recipe

    def no_render(*args):
        pytest.fail("The saved copy should be reusable with its own snapshots")

    monkeypatch.setattr(Publication, "_best_render", no_render)
    for reuse in (0, 1):
        run = prepare(selections=SiteSelections(directory, db._db_path, db.catalog_key))
        assert run.choose(entry, life=True, subjects=WebsiteSubjects(db, run.checkpoint)) == entry["photos"]
        assert run.reused == reuse
        assert run.overrides([pid]) == {pid: recipe}
        run.validate([pid])
        run.save_preparation()

    for key in (ref, mask["ref"]):
        saved = Path(local_masks.snapshot_path(directory, pid, key))
        content = saved.read_bytes()
        saved.unlink()
        with pytest.raises(ValueError, match="Prepare it again"):
            resolve_preview(db, pid, token, directory)
        saved.write_bytes(b"corrupt")
        with pytest.raises(ValueError, match="Prepare it again"):
            run.validate([pid])
        saved.write_bytes(content)


def test_multiple_confirmed_species_prevent_selective_adjustments(backlit):
    _, db, pid, directory, _ = backlit
    for name in ("Blue Jay", "Northern Cardinal"):
        keyword_tagging.tag_photo(db, pid, db.keywords.add(name, is_species=True))
    db.commit()
    photo = db.photos.get(pid)
    plan = edit_suggestions.publication_plan(db, photo, db.folders.get(photo["folder_id"]), str(directory))
    if plan:
        assert not plan.use_mask and plan.subject is None
        assert "crop" not in plan.balanced
    version = Publication(db, str(directory), db.effective_config()).explicit(pid)
    assert "local" not in (version.recipe or {})


def test_well_exposed_subject_and_darker_fur_are_preserved():
    pixels, mask = _scene()
    with Image.fromarray(pixels) as image:
        original = measure_edit(image, BOX, mask)
    dim = replace(original, middle=42.0, shadows=0.15)
    assert score_edit(dim, original).total > score_edit(dim, dim).total
    assert score_edit(original, dim).total < score_edit(original, original).total
    assert score_edit(original, replace(original, middle=107.0)).exposure == 1.0


def test_empty_balanced_fit_still_allows_a_local_edit(backlit):
    _, db, pid, directory, _ = backlit
    db.edit_suggestions.publish(
        pid,
        status="none",
        revision="old",
        fingerprint=edit_suggestions.fingerprints(db, [pid])[pid],
        adjustments="{}",
        crop=None,
        crop_aspect=None,
        notes="[]",
    )
    db.commit()
    run = Publication(db, str(directory), db.effective_config())
    assert "local" in run.explicit(pid).recipe
    assert db.edit_suggestions.get(pid)["status"] == "none"


def test_small_gain_keeps_original_and_cancellation_propagates(backlit, monkeypatch):
    _, db, pid, directory, _ = backlit
    run = Publication(db, str(directory), db.effective_config())
    pixels, mask = _scene()
    with Image.fromarray(pixels) as image:
        source = measure_edit(image, BOX, mask)
        appearance = measure(image, BOX, foreground=mask)
    tiny_change = replace(source, glare=source.glare - 0.001)
    assert score_edit(source, tiny_change).total > score_edit(source, source).total

    def near_tie(photo, folder, box, recipe, mask, eye):
        return appearance, tiny_change if recipe else source

    monkeypatch.setattr(run, "_measure", near_tie)
    version = run.explicit(pid)
    assert not version.automatic and version.recipe is None

    def cancelled(photo, folder, box, recipe, mask, eye):
        if recipe:
            raise InterruptedError("stop")
        return appearance, source

    run = Publication(db, str(directory), db.effective_config())
    monkeypatch.setattr(run, "_measure", cancelled)
    with pytest.raises(InterruptedError):
        run.choose({"species": "Blue Jay", "photos": [{"id": pid, "filename": "test.jpg"}]})
    assert not run.versions


def test_small_silhouettes_get_an_unmasked_shadow_option(backlit):
    _, db, pid, directory, _ = backlit
    photo = db.photos.get(pid)
    owner = dict(db.masks_features.active_prompt_detection(pid, include_eye_source=True))
    pixels, mask = _scene()
    with Image.fromarray(pixels) as image:
        dark = replace(measure_edit(image, BOX, mask), middle=22, span=27, area=.03)
    plan = PublicationPlan({"adjustments": {"shadows": 90}}, {"exposure": 1}, True)
    choices = tone_options(plan, dark, photo, directory, owner)
    assert not any("local" in c for c in choices)
    assert any(c["adjustments"].get("shadows") == 45 for c in choices)


def test_bright_subject_patch_gets_a_recovery_trial_on_the_final_crop(monkeypatch):
    run = Publication(None, "/cache", {})
    pixels, mask = _scene()
    pixels[mask & (np.indices(mask.shape)[0] < 185)] = 242
    with Image.fromarray(pixels) as image:
        before = measure_edit(image, BOX, mask)
        appearance = measure(image, BOX, foreground=mask)
    assert before.highlights == 0 and before.bright_subject > 0.08
    plan = PublicationPlan({"adjustments": {"exposure": 1.2, "whites": 40}}, {}, True)
    recovery = highlight_recovery(plan, before)
    assert recovery["adjustments"]["highlights"] < 0 and recovery["adjustments"]["exposure"] < 0
    assert "whites" not in recovery["adjustments"]
    assert not highlight_recovery(plan, replace(before, middle=210))
    assert not highlight_recovery(plan, replace(before, bright_subject=0))
    assert not highlight_recovery(replace(plan, subject=None), before)
    crop = dict(x=0.1, y=0.1, w=0.8, h=0.8)

    def render(photo, folder, box, recipe, mask, eye):
        # The full-frame recovery loses detail. On the crop, compare
        # against the cropped texture, not the original detail scale.
        rendered = replace(before, texture=before.texture * 0.5)
        if recipe.get("adjustments"):
            rendered = replace(rendered, bright_subject=0.01)
        return appearance, rendered

    monkeypatch.setattr(run, "_measure", render)
    winner = run._compare_edits({}, {}, BOX, appearance, before, [], crop, mask, None, recovery=recovery)
    assert winner == {**recovery, "crop": crop}


@pytest.mark.parametrize("linear", [False, True])
def test_local_lift_preserves_background_between_open_mandibles(backlit, linear):
    """A coarse subject mask covers a narrow gap as well as the dark bill."""
    _, db, pid, directory, _ = backlit
    photo = db.photos.get(pid)
    owner = dict(db.masks_features.active_prompt_detection(pid, include_eye_source=True))
    pixels, mask = _scene()
    pixels[mask] //= 3
    rgb = np.repeat(pixels[:, :, None], 3, axis=2)
    gap = np.s_[294:306, 220:300]
    rgb[gap] = (176, 186, 164)
    plan = PublicationPlan({"adjustments": {"blacks": -15}}, {}, True)
    image = FloatImage((rgb / 255.0) ** 2.2) if linear else Image.fromarray(rgb)
    with image, Image.fromarray(mask.astype("uint8") * 255) as bitmap:
        source = measure_edit(image, BOX, mask)
        options = tone_options(plan, source, photo, directory, owner)
        local = next(option for option in options if "local" in option)
        baseline = apply_recipe(image, {"adjustments": local["adjustments"]})
        result = apply_recipe(image, local, local_mask=bitmap)
        with result.convert("RGB") as edited, baseline.convert("RGB") as original:
            change = np.asarray(edited, dtype=float) - np.asarray(original, dtype=float)
    assert np.abs(change[gap]).max() <= 2
    assert change[250:275, 220:300].mean() > 3


def test_local_lift_is_gentler_on_dark_feathers_that_still_have_shadow_detail(backlit):
    _, db, pid, directory, _ = backlit
    photo = db.photos.get(pid)
    owner = dict(db.masks_features.active_prompt_detection(pid, include_eye_source=True))
    pixels, mask = _scene()
    with Image.fromarray(pixels) as image:
        source = measure_edit(image, BOX, mask)
    plan = PublicationPlan({"adjustments": {"highlights": -50}}, {}, True)

    def lift(shadows):
        original = replace(source, middle=67, shadows=shadows)
        options = tone_options(plan, original, photo, directory, owner)
        local = next(option["local"] for option in options if "local" in option)
        regions = {r["region"]: r["adjustments"] for r in local["regions"]}
        assert regions["background"]["highlights"] == -50
        return local["ranges"][0]["adjustments"]["exposure"]

    assert 0 < lift(0.0) < lift(0.1)


def test_white_plumage_retains_its_tone_unless_clipped():
    pixels, mask = _scene()
    with Image.fromarray(pixels) as image:
        white = replace(measure_edit(image, BOX, mask), middle=224, span=40, highlights=0.01)
    gray = replace(white, middle=172)
    assert score_edit(white, white).exposure > score_edit(white, gray).exposure
    blown = replace(white, highlights=0.3)
    assert score_edit(blown, gray).total > score_edit(blown, blown).total


def test_deeper_exposure_bracket_requires_a_bright_subject_and_linear_raw():
    pixels, mask = _scene()
    with Image.fromarray(pixels) as image:
        source = replace(measure_edit(image, BOX, mask), middle=199, glare=0.78)
    plan = PublicationPlan({"adjustments": {"exposure": -0.2}}, {"exposure": -0.2}, False, linear=True)

    def exposures(plan, source):
        return {option["adjustments"].get("exposure") for option in tone_options(plan, source, {}, "", None)}

    assert {-0.6, -1.2} <= exposures(plan, source)
    for other, scene in (
        (replace(plan, linear=False), source),
        (plan, replace(source, middle=90)),
        (plan, replace(source, glare=0.01)),
    ):
        assert -0.6 not in exposures(other, scene)
        assert -1.2 not in exposures(other, scene)


def test_backlit_trials_are_limited_to_textured_single_subjects_against_glare():
    source = _bird_on_grass(94, 247, 0)
    fit = {"contrast": 30, "noise_reduction": 30, "denoise_mode": "camera"}
    plan = PublicationPlan({"adjustments": fit.copy()}, {}, True, linear=True)

    def trials(evidence=source, proposal=plan):
        return [r["adjustments"] for r in tone_options(proposal, evidence, {}, "", None)
                if r["adjustments"].get("dehaze")]

    choices = trials(replace(source, noise=2, blue_fringe=25))
    assert [a["dehaze"] for a in choices] == [10, 19, 19]
    assert choices[1]["denoise_mode"] == "camera"
    assert choices[2]["noise_reduction"] > choices[1]["noise_reduction"]
    assert "denoise_mode" not in choices[2]
    assert all(a["defringe_purple"] and a["hsl"]["blue"]["saturation"] < 0 for a in choices)
    clean = trials(replace(source, noise=.3))
    assert len(clean) == 2
    assert all("hsl" not in a and "defringe_purple" not in a for a in clean)
    assert plan.balanced["adjustments"] == fit
    for change in ({"linear": False}, {"subject": None}, {"use_mask": False}):
        assert not trials(proposal=replace(plan, **change))
    for change in ({"middle": 28}, {"middle": 215}, {"span": 15}, {"texture": .3},
                   {"glare": 0}, {"area": .002}, {"highlights": .05}, {"has_mask": False}):
        assert not trials(replace(source, **change))


def test_blue_outline_is_distinct_from_blue_plumage_and_sky():
    pixels = np.full((120, 180, 3), 220, dtype=np.uint8)
    bird = np.zeros(pixels.shape[:2], dtype=bool)
    bird[30:90, 45:135] = True
    pixels[bird] = (90, 80, 75)
    pixels[28:30, 45:135] = (90, 105, 215)

    def measure_pixels():
        with Image.fromarray(pixels) as img:
            return measure_edit(img, BOX, bird)

    assert measure_pixels().blue_fringe > 14
    pixels[bird] = (50, 70, 155)
    assert measure_pixels().blue_fringe == 0
    pixels[bird] = (90, 80, 75)
    pixels[~bird] = (105, 132, 215)
    assert measure_pixels().blue_fringe == 0
    pixels[~bird] = 220
    assert measure_pixels().sky_rim == 0
    pixels[28:30, 45:135] = 250
    assert measure_pixels().sky_rim == 30


def test_dehaze_must_win_and_preserve_feather_detail_and_edges(monkeypatch):
    run = Publication(None, "", {})
    source = _bird_on_grass(80, 250, 0)
    appearance = Appearance(.6, 500, 0, 1)
    option = {"adjustments": {"dehaze": 10}}

    def choose(render):
        monkeypatch.setattr(run, "_measure", lambda *args: (appearance, render))
        return run._compare_edits({}, {}, BOX, appearance, source, [option], None, None, None)

    better = replace(source, glare=.03)
    assert choose(better) == option
    assert choose(source) is None
    for change in ({"noise": source.noise + 1}, {"texture": source.texture * .75},
                   {"sky_rim": 8}, {"blue_fringe": 10}):
        assert choose(replace(better, **change)) is None


def test_backlit_noise_comparison_rechecks_small_subject_at_final_crop(monkeypatch):
    source = _bird_on_grass(80, 250, 0)
    appearance = Appearance(.6, 500, 0, 1)
    run = Publication(None, "", {})
    crop = dict(x=.25, y=.25, w=.5, h=.5)
    camera = {"adjustments": {"dehaze": 10, "denoise_mode": "camera", "noise_reduction": 30}}
    standard = {"adjustments": {"dehaze": 19, "noise_reduction": 60}}

    def render(photo, folder, box, recipe, mask, eye):
        if "adjustments" not in recipe:
            return appearance, source
        if "crop" in recipe:
            noise = 1 if recipe["adjustments"].get("denoise_mode") else 0
            return appearance, replace(source, noise=source.noise + noise, glare=.01)
        return appearance, replace(source, glare=.2 if recipe == camera else .3)

    monkeypatch.setattr(run, "_measure", render)
    result = run._compare_edits({}, {}, BOX, appearance, source, [camera, standard], crop, None, None)
    assert result == {**standard, "crop": crop}


def test_publication_can_try_subject_lift_without_stacking_other_local_edits(backlit):
    _, db, pid, directory, _ = backlit
    owner = dict(db.masks_features.active_prompt_detection(pid, include_eye_source=True))
    pixels, mask = _scene()
    with Image.fromarray(pixels) as image:
        original = replace(measure_edit(image, BOX, mask), middle=60)
    ranges = [dict(name='Shadows', region='subject', mode='intersect', low=0, high=40, softness=18,
                   adjustments={'exposure': .55})]
    plan = PublicationPlan({'adjustments': {'sharpen': 10}}, {'exposure': .2}, True, subject_ranges=ranges)
    options = tone_options(plan, original, db.photos.get(pid), directory, owner)
    subject = next(o for o in options if o.get('local', {}).get('ranges') == ranges)
    assert subject['adjustments'] == {'exposure': .2, 'sharpen': 10}
    assert not subject['local'].get('regions')
    assert any(o.get('adjustments') == subject['adjustments'] and 'local' not in o for o in options)
