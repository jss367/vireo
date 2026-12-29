"""Bound retained memory while navigating through full-resolution Library photos."""

import io
import json
from contextlib import suppress
from datetime import datetime, timedelta
from statistics import median

import psutil
from PIL import Image
from playwright.sync_api import expect
from services import photo_ingest

COUNT = 240
SIZE = (3200, 2400)
MIB = 1024**2
HEAP_GROWTH_MIB = 12
RSS_GROWTH_MIB = 128


def _photos(live_server, tmp_path):
    db = live_server["db"]
    thumbs = tmp_path / "thumbs"
    thumb = (thumbs / "1.jpg").read_bytes()
    ids = []
    with db.transaction():
        for index in range(COUNT):
            pid = photo_ingest.add_photo(
                db, folder_id=live_server["data"]["folders"][0], filename=f"burst-{index}.jpg",
                extension=".jpg", file_size=12345, file_mtime=1.0,
                timestamp=(datetime(2026, 1, 1) - timedelta(seconds=index)).isoformat(),
            )
            (thumbs / f"{pid}.jpg").write_bytes(thumb)
            ids.append(pid)
    return ids


def _jpeg(size, color):
    data = io.BytesIO()
    with Image.new("RGB", size, color) as image:
        image.save(data, "JPEG")
    return data.getvalue()


def _chromium_memory(session, processes):
    heap = session.send("Runtime.getHeapUsage")
    used = heap["usedSize"] + heap["backingStorageSize"] + heap["embedderHeapUsedSize"]
    # Include native image allocations in the renderer. A spare renderer
    # can exit between Chrome's process listing and the OS memory read.
    rss = 0
    for process in processes.send("SystemInfo.getProcessInfo")["processInfo"]:
        if process["type"] == "renderer":
            with suppress(psutil.NoSuchProcess):
                rss += psutil.Process(process["id"]).memory_info().rss
    assert rss > 0
    return {"heap_mib": round(used / MIB, 2), "rss_mib": round(rss / MIB, 2)}


def _check_images(page, refs, expected):
    # DOM wrappers can survive a collection even after losing their pixels.
    # Check the actual sources separately from the number of live wrappers.
    for _ in range(3):
        page.request_gc()
    snapshot = refs.evaluate("""refs => {
        const alive = [], loaded = [];
        refs.forEach((ref, i) => {
            const img = ref.deref();
            if (!img) return;
            alive.push(i + 1);
            if (img.hasAttribute('src')) loaded.push(i + 1);
        });
        return {alive, loaded};
    }""")
    assert snapshot["loaded"] == expected, snapshot
    assert len(snapshot["alive"]) <= len(expected) + 4, snapshot
    return snapshot


def _check_growth(samples):
    # Compare early and late medians so a single cache eviction or allocation
    # cannot mask a sustained rise. Allow for the extra two batches of grid cards.
    def growth(key):
        return median(s[key] for s in samples[-3:]) - median(s[key] for s in samples[:3])

    assert growth("heap_mib") <= HEAP_GROWTH_MIB, samples
    assert growth("rss_mib") <= RSS_GROWTH_MIB, samples


def test_bounded_original_memory(live_server, page, browser, browser_name, tmp_path):
    ids = _photos(live_server, tmp_path)
    images = [_jpeg(SIZE, color) for color in ("teal", "orange", "green")]
    preview = _jpeg((800, 600), "teal")

    def original(route):
        pid = int(route.request.url.split("/")[-2])
        route.fulfill(body=images[pid % len(images)], content_type="image/jpeg")

    page.route("**/api/library/media/*/*/preview?*", lambda r: r.fulfill(body=preview, content_type="image/jpeg"))
    page.route("**/api/library/media/*/*/original?*", original)
    page.goto(live_server["url"] + "/library")
    session = processes = None
    if browser_name == "chromium":
        session = page.context.new_cdp_session(page)
        processes = browser.new_browser_cdp_session()
    samples = []
    refs = page.evaluate_handle("[]")
    page.locator(".lv-card img").first.dblclick()
    page.get_by_label("Keep zoom").check()
    for index, pid in enumerate(ids, 1):
        page.keyboard.press("z" if index == 1 else "ArrowRight")
        page.wait_for_function("""([id, width, refs]) => {
            const img = document.querySelector('#dialogBody .lv-stage img');
            if (!img?.complete || img.naturalWidth !== width || !img.src.includes('/' + id + '/original?')) return false;
            const fit = Math.min(img.clientWidth / img.naturalWidth, img.clientHeight / img.naturalHeight);
            const scale = new DOMMatrix(getComputedStyle(img).transform).a;
            if (Math.abs(fit * scale * devicePixelRatio - 1) > 0.001) return false;
            refs.push(new WeakRef(img));
            return true;
        }""", arg=[pid, SIZE[0], refs], timeout=8000)
        if index % 40 == 0:
            snapshot = _check_images(page, refs, [index - 1, index])
            if session:
                snapshot.update(_chromium_memory(session, processes))
            samples.append(snapshot)
            print(browser_name, index, json.dumps(snapshot), flush=True)
    page.keyboard.press("Escape")
    expect(page.locator("#viewDialog")).to_be_hidden()
    expect(page.locator("#dialogBody .lv-stage img")).to_have_count(0)
    _check_images(page, refs, [])
    if session:
        _check_growth(samples)
