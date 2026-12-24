"""Five thousand on-disk entries with bounded storage. Run only in a disposable catalog."""

import hashlib
import shutil
import subprocess
import time
from pathlib import Path

import config
import pytest
from playwright.sync_api import expect
from services import photo_ingest, workspace_folders


@pytest.mark.parametrize("live_server", ["empty"], indirect=True)
def test_mixed_trip(live_server, page, tmp_path):
    config.save({**config.load(), "setup_complete": True})
    card = tmp_path / "trip"
    card.mkdir()
    thumbs = Path(live_server["app"].config["THUMB_CACHE_DIR"])
    examples = sorted(Path("/fixtures").glob("frame-*.jpg"))
    assert len(examples) == 100
    raw = sorted(Path("/raw").glob("*.NEF"))
    assert len(raw) == 5
    for item in raw:
        shutil.copyfile(item, card / item.name)
    subprocess.run(["ffmpeg", "-v", "error", "-f", "lavfi", "-i", "testsrc2=s=320x180:r=24:d=2",
                    "-c:v", "libx264", "-threads", "2", str(card / "clip.mp4")], check=True)
    db = live_server["db"]
    folder = workspace_folders.add_folder(db, str(card))
    started = time.monotonic()
    with db.transaction():
        for index in range(4999):
            if index < len(raw):
                target = card / raw[index].name
            else:
                target = card / f"bird-{index:04}.jpg"
                shutil.copyfile(examples[index % 100], target)
            info = target.stat()
            pid = photo_ingest.add_photo(
                db, folder, target.name, target.suffix.lower(), info.st_size, info.st_mtime,
                timestamp=f"2025-06-{index // 200 + 1:02}T11:{index % 200 // 10:02}:{index % 10:02}",
            )
            if index >= len(raw):
                shutil.copyfile(target, thumbs / f"{pid}.jpg")
    print("Trip setup seconds", time.monotonic() - started)
    assert len(list(card.iterdir())) == 5000
    first = card / "bird-4998.jpg"
    original = hashlib.sha256(first.read_bytes()).digest()
    page.goto(live_server["url"] + "/")
    cards = page.locator(".lv-card")
    expect(cards).to_have_count(80)
    page.keyboard.press("ControlOrMeta+a")
    expect(page.locator("#actionMenu")).to_contain_text("4999 selected", timeout=15000)
    page.keyboard.press("Escape")
    search = page.get_by_role("searchbox", name="Search photos")
    search.fill("bird-4998")
    expect(cards).to_have_count(1)
    cards.first.locator("button").click()
    expect(page.locator("#dialogBody h2")).to_have_text(first.name)
    page.keyboard.press("5")
    expect(page.locator(".lv-marks")).to_contain_text("★ 5")
    page.reload()
    expect(cards.first).to_be_visible()
    assert [row[0] for row in db.conn.execute("SELECT filename FROM photos WHERE rating=5")] == [first.name]
    assert hashlib.sha256(first.read_bytes()).digest() == original
    assert db.conn.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
