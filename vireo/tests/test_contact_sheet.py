"""Contact sheets: the composer in ``services.contact_sheet`` and the route."""

import io
import json

import pytest
from library_setup import unlink_library_folders
from PIL import Image
from services import contact_sheet
from services.contact_sheet import SheetCell, compose_contact_sheet, fit_for_sheet, subject_views

RED, GREEN, BLUE = (220, 30, 30), (30, 200, 30), (30, 30, 220)


def _decoded(jpeg):
    with Image.open(io.BytesIO(jpeg)) as image:
        return image.convert("RGB")


def _near(pixel, color, tolerance=40):
    return all(abs(a - b) <= tolerance for a, b in zip(pixel, color, strict=True))


def _cell_center(sheet, index):
    """The middle of cell ``index``'s image area on a sheet without labels."""
    cell_width = (sheet.width - 16 - 8 * (sheet.columns - 1)) // sheet.columns
    cell_height = (sheet.height - 16 - 8 * (sheet.rows - 1)) // sheet.rows
    column, row = index % sheet.columns, index // sheet.columns
    return (8 + column * (cell_width + 8) + cell_width // 2, 8 + row * (cell_height + 8) + cell_height // 2)


# -- composer -----------------------------------------------------------------


def test_cells_are_drawn_in_caller_order():
    colors = [RED, GREEN, BLUE, RED, BLUE]
    cells = [SheetCell((f"{i + 1}. id {i}",), Image.new("RGB", (600, 400), color)) for i, color in enumerate(colors)]
    sheet = compose_contact_sheet(cells, labels=False)
    assert (sheet.columns, sheet.rows) == (3, 2)
    image = _decoded(sheet.jpeg)
    assert image.size == (sheet.width, sheet.height)
    for index, color in enumerate(colors):
        assert _near(image.getpixel(_cell_center(sheet, index)), color), index
    # The sixth slot of the grid holds no cell, so it stays background.
    assert not any(_near(image.getpixel(_cell_center(sheet, 5)), color) for color in (RED, GREEN, BLUE))


def test_a_cell_without_an_image_is_drawn_with_its_words():
    ok = SheetCell(("1. id 1",), Image.new("RGB", (600, 400), GREEN))
    failed = SheetCell(("2. id 2",), failure="Photo 2: image unavailable. The original is offline.")
    blank = SheetCell(("2. id 2",), failure=" ")
    sheet = compose_contact_sheet([ok, failed], labels=False)
    image = _decoded(sheet.jpeg)
    x, y = _cell_center(sheet, 1)
    assert not _near(image.getpixel((x, y - 100)), GREEN)
    # The failure text is light on dark: the cell differs from one with no words.
    assert sheet.jpeg != compose_contact_sheet([ok, blank], labels=False).jpeg
    region = image.crop((x - 300, y - 60, x + 300, y + 60))
    assert region.getextrema()[0][1] > 200


@pytest.mark.parametrize("count", [1, 2, 6, 7, 12])
@pytest.mark.parametrize("columns", [None, 1, 6])
def test_a_sheet_is_never_wider_than_the_bound(count, columns):
    cells = [SheetCell((f"{i + 1}", "second line"), Image.new("RGB", (1920, 1280), BLUE)) for i in range(count)]
    sheet = compose_contact_sheet(cells, columns=columns)
    assert sheet.width <= contact_sheet.MAX_SHEET_WIDTH
    assert sheet.columns <= count and sheet.columns * sheet.rows >= count
    assert _decoded(sheet.jpeg).size == (sheet.width, sheet.height)


def test_a_subject_smaller_than_an_inset_pixel_still_draws():
    # A distant subject's crop can round to nothing in the small inset; the
    # outline is kept to at least a pixel instead of failing the whole sheet.
    tiny = {"x": 0.5, "y": 0.5, "w": 0.001, "h": 0.001}
    cells = [
        SheetCell((f"{i + 1}",), Image.new("RGB", (600, 400), GREEN), Image.new("RGB", (600, 400), BLUE), tiny)
        for i in range(6)
    ]
    sheet = compose_contact_sheet(cells, columns=6, labels=False)
    assert _decoded(sheet.jpeg).size == (sheet.width, sheet.height)


def test_labels_add_room_under_each_cell():
    cells = [SheetCell(("1. id 1  a.jpg", "flagged"), Image.new("RGB", (600, 400), GREEN))]
    assert compose_contact_sheet(cells).height > compose_contact_sheet(cells, labels=False).height


def test_a_sheet_refuses_no_cells_and_too_many():
    with pytest.raises(ValueError, match="at least one"):
        compose_contact_sheet([])
    cells = [SheetCell(failure="x")] * (contact_sheet.MAX_SHEET_PHOTOS + 1)
    with pytest.raises(ValueError, match="at most"):
        compose_contact_sheet(cells)


def test_subject_views_cut_the_crop_and_keep_the_whole_frame():
    frame = Image.new("RGB", (1200, 800), BLUE)
    frame.paste(Image.new("RGB", (300, 200), RED), (600, 400))
    subject, inset = subject_views(frame, {"x": 0.5, "y": 0.5, "w": 0.25, "h": 0.25})
    assert subject.size == (300, 200) and _near(subject.getpixel((150, 100)), RED)
    assert max(inset.size) == contact_sheet.INSET_SOURCE_EDGE and _near(inset.getpixel((10, 10)), BLUE)
    assert max(fit_for_sheet(Image.new("RGB", (4000, 3000))).size) == contact_sheet.MAX_CELL_WIDTH

    cell = SheetCell(("1",), subject, inset, {"x": 0.5, "y": 0.5, "w": 0.25, "h": 0.25})
    sheet = compose_contact_sheet([cell], labels=False)
    image = _decoded(sheet.jpeg)
    # The crop fills the cell; the inset in its corner shows the frame around it.
    assert _near(image.getpixel((sheet.width // 2, sheet.height // 2)), RED)
    assert _near(image.getpixel((sheet.width - 8 - 6 - 20, sheet.height - 8 - 6 - 150)), BLUE)


# -- route --------------------------------------------------------------------


def _with_originals(db, tmp_path, size=(1200, 800)):
    """Give every photo of the first folder a real original; returns their ids."""
    folder_id = db.photos.list_page()[0]["folder_id"]
    folder = tmp_path / "originals"
    folder.mkdir(exist_ok=True)
    rows = db.conn.execute("SELECT id, filename FROM photos WHERE folder_id = ? ORDER BY id", (folder_id,)).fetchall()
    for row in rows:
        image = Image.new("RGB", size, BLUE)
        image.paste(Image.new("RGB", (size[0] // 4, size[1] // 4), RED), (size[0] // 2, size[1] // 2))
        image.save(folder / row["filename"], "JPEG", quality=95)
        db.conn.execute("UPDATE photos SET width = ?, height = ? WHERE id = ?", (*size, row["id"]))
    db.conn.execute("UPDATE folders SET path = ? WHERE id = ?", (str(folder), folder_id))
    db.commit()
    return [row["id"] for row in rows]


def _animal(db, pid, box=(0.5, 0.5, 0.25, 0.25)):
    db.detections.save(pid, [
        {"box": dict(zip("xywh", box, strict=True)), "confidence": 0.9, "category": "animal"},
    ], detector_model="MDV6")
    db.commit()


def _sheet(client, query):
    response = client.get(f"/api/photos/contact-sheet?{query}")
    assert response.status_code == 200, response.get_data(as_text=True)
    assert response.mimetype == "image/jpeg"
    facts = json.loads(response.headers["X-Vireo-Contact-Sheet"])
    image = _decoded(response.get_data())
    assert list(image.size) == facts["size"] and image.width <= contact_sheet.MAX_SHEET_WIDTH
    return facts, image


def test_route_reports_what_each_cell_shows(app_and_db, tmp_path):
    app, db = app_and_db
    with_animal, without_animal = _with_originals(db, tmp_path)[:2]
    _animal(db, with_animal)
    offline = next(p["id"] for p in db.photos.list_page() if p["id"] not in (with_animal, without_animal))
    facts, image = _sheet(app.test_client(), f"photo_ids={without_animal},{offline},{with_animal}&labels=0")

    assert facts["view"] == "subject" and facts["columns"] == 3 and facts["unavailable"] == 1
    first, second, third = facts["cells"]
    assert [cell["position"] for cell in facts["cells"]] == [1, 2, 3]
    assert [cell["photo_id"] for cell in facts["cells"]] == [without_animal, offline, with_animal]
    assert (first["status"], first["shown"], first["pixels"]) == ("ok", "frame", "preview")
    assert "no animal detected" in first["note"] and first["detection_id"] is None
    assert (second["status"], second["shown"], second["pixels"]) == ("unavailable", None, None)
    assert "offline" in second["note"]
    assert (third["status"], third["shown"], third["pixels"]) == ("ok", "subject", "preview")
    assert third["detection_id"] == db.detections.get(with_animal, min_conf=0)[0]["id"]

    cell_width = (image.width - 16 - 16) // 3
    middle_y = 8 + (image.height - 16) // 2
    # Whole frame: blue around the red patch. Subject crop: the patch fills the middle.
    assert _near(image.getpixel((8 + cell_width // 4, middle_y)), BLUE)
    assert _near(image.getpixel((8 + 2 * (cell_width + 8) + cell_width // 2, middle_y)), RED)
    # The offline photo's cell is neither photo: it is the failure panel.
    offline_pixel = image.getpixel((8 + cell_width + 8 + 20, 8 + 60))
    assert not _near(offline_pixel, BLUE) and not _near(offline_pixel, RED)


def test_route_frame_view_and_columns(app_and_db, tmp_path):
    app, db = app_and_db
    pids = _with_originals(db, tmp_path)[:2]
    _animal(db, pids[0])
    facts, _ = _sheet(app.test_client(), f"photo_ids={pids[0]},{pids[1]},{pids[0]}&view=frame&columns=1")
    # A repeated id is one cell.
    assert [cell["photo_id"] for cell in facts["cells"]] == pids
    assert (facts["columns"], facts["rows"]) == (1, 2)
    assert all(cell["shown"] == "frame" and cell["detection_id"] is None for cell in facts["cells"])


def test_source_sheet_keeps_wingtips_and_neighboring_pose_despite_saved_crops(app_and_db, tmp_path):
    app, db = app_and_db
    first, second = _with_originals(db, tmp_path)[:2]
    # A detector and a saved crop can both miss the outstretched wings.
    # The next frame has no detection and a different head position.
    for pid in (first, second):
        filename = db.photos.get(pid)["filename"]
        frame = Image.new("RGB", (1200, 800), BLUE)
        frame.paste(RED, (120, 370, 1080, 430))
        if pid == second:
            frame.paste(GREEN, (780, 240, 900, 370))
        frame.save(tmp_path / "originals" / filename, "JPEG", quality=95)
        db.set_photo_edit_recipe(pid, {"crop": {"x": .4, "y": .4, "w": .2, "h": .2}})
    _animal(db, first, (.46, .45, .08, .1))
    facts, image = _sheet(app.test_client(), f"photo_ids={first},{second}&view=source&columns=2&labels=0")
    assert facts["view"] == "source" and facts["unavailable"] == 0
    assert [c["photo_id"] for c in facts["cells"]] == [first, second]
    width, height = (image.width - 24) // 2, image.height - 16
    for index, cell in enumerate(facts["cells"]):
        assert (cell["shown"], cell["pixels"], cell["detection_id"]) == ("frame", "unedited_frame", None)
        left = 8 + index * (width + 8)
        for fraction in (.15, .85):
            assert _near(image.getpixel((left + int(fraction * width), 8 + height // 2)), RED)
        assert _near(image.getpixel((left + int(.7 * width), 8 + int(.38 * height))), GREEN if index else BLUE)


def test_source_sheet_never_substitutes_an_edited_preview(app_and_db, tmp_path, monkeypatch):
    from web.media_previews import _PreviewServer

    app, db = app_and_db
    pid = _with_originals(db, tmp_path)[0]
    db.set_photo_edit_recipe(pid, {"crop": {"x": 0, "y": 0, "w": .4, "h": .4}})
    db.commit()
    client = app.test_client()
    edited, _ = _sheet(client, f"photo_ids={pid}&view=frame")
    assert edited["cells"][0]["pixels"] == "preview"
    monkeypatch.setattr(_PreviewServer, "source_frame_jpeg", lambda *_: None)
    facts, _ = _sheet(client, f"photo_ids={pid}&view=source")
    cell = facts["cells"][0]
    assert (cell["status"], cell["shown"], cell["pixels"]) == ("unavailable", None, None)
    assert "unedited frame unavailable" in cell["note"]


def test_route_cuts_an_edited_photos_subject_from_the_unedited_frame(app_and_db, tmp_path):
    app, db = app_and_db
    pid = _with_originals(db, tmp_path)[0]
    _animal(db, pid)
    db.set_photo_edit_recipe(pid, {"crop": {"x": 0, "y": 0, "w": 0.4, "h": 0.4}})
    db.commit()
    facts, image = _sheet(app.test_client(), f"photo_ids={pid}&labels=0")
    cell = facts["cells"][0]
    assert (cell["status"], cell["shown"], cell["pixels"]) == ("ok", "subject", "unedited_frame")
    # The saved crop holds no red; the animal's box in the unedited frame does.
    assert _near(image.getpixel((image.width // 2, image.height // 2)), RED)


@pytest.mark.parametrize("query, message", [
    ("", "photo_ids required"),
    ("photo_ids=", "photo_ids required"),
    ("photo_ids=1,two", "positive integers"),
    ("photo_ids=1,-2", "positive integers"),
    ("photo_ids=0", "positive integers"),
    ("photo_ids=1.5", "positive integers"),
    ("photo_ids=" + ",".join(str(n) for n in range(1, 14)), "at most 12"),
    ("photo_ids=1&view=mask", "view must be"),
    ("photo_ids=1&columns=0", "columns must be"),
    ("photo_ids=1&columns=7", "columns must be"),
    ("photo_ids=1&columns=x", "columns must be"),
    ("photo_ids=1&labels=maybe", "labels must be"),
])
def test_route_refuses_bad_requests(app_and_db, query, message):
    response = app_and_db[0].test_client().get(f"/api/photos/contact-sheet?{query}")
    assert response.status_code == 400
    assert message in response.get_json()["error"]


def test_route_serves_only_photos_of_the_active_workspace(app_and_db):
    app, db = app_and_db
    client = app.test_client()
    pid = db.photos.list_page()[0]["id"]
    assert client.get(f"/api/photos/contact-sheet?photo_ids={pid}").status_code == 200
    missing = client.get(f"/api/photos/contact-sheet?photo_ids={pid},999999")
    assert missing.status_code == 403 and "999999" in missing.get_json()["error"]

    unlink_library_folders(db)
    hidden = client.get(f"/api/photos/contact-sheet?photo_ids={pid}")
    assert hidden.status_code == 403 and "the library" in hidden.get_json()["error"]


def test_route_is_aliased_under_v1_and_saves_nothing(app_and_db):
    app, db = app_and_db
    views = app.view_functions
    assert views["v1_serve_contact_sheet"] is views["media.serve_contact_sheet"]
    pid = db.photos.list_page()[0]["id"]
    before = db.conn.execute("SELECT flag, rating FROM photos WHERE id = ?", (pid,)).fetchone()
    client = app.test_client()
    assert client.get(f"/api/v1/photos/contact-sheet?photo_ids={pid}").status_code == 401
    response = client.get(f"/api/v1/photos/contact-sheet?photo_ids={pid}", headers={"X-Vireo-Token": "test-token-123"})
    assert response.status_code == 200 and response.headers["Cache-Control"] == "no-store"
    assert tuple(db.conn.execute("SELECT flag, rating FROM photos WHERE id = ?", (pid,)).fetchone()) == tuple(before)


def test_no_detection_shows_camera_detail_beside_its_unedited_frame(app_and_db, tmp_path):
    from test_one_primary_subject import _af_metadata

    app, db = app_and_db
    pid = _with_originals(db, tmp_path)[0]
    db.conn.execute("UPDATE photos SET exif_data=? WHERE id=?", (_af_metadata(625, 625), pid))
    db.set_photo_edit_recipe(pid, {"crop": {"x": 0, "y": 0, "w": 0.4, "h": 0.4}})
    db.commit()
    client = app.test_client()
    facts, image = _sheet(client, f"photo_ids={pid}&labels=0")
    cell = facts["cells"][0]
    assert cell["shown"] == "frame" and cell["pixels"] == "unedited_frame"
    assert cell["detection_id"] is None and cell["autofocus"] == [.625, .625]
    assert "camera focus" in cell["note"]
    assert _near(image.getpixel((image.width // 8, image.height // 2)), BLUE)
    assert _near(image.getpixel((3 * image.width // 4, image.height // 2)), RED)
    facts, _ = _sheet(client, f"photo_ids={pid}&view=frame")
    assert "autofocus" not in facts["cells"][0]
    _animal(db, pid)
    facts, _ = _sheet(client, f"photo_ids={pid}")
    assert "autofocus" not in facts["cells"][0] and facts["cells"][0]["shown"] == "subject"
