"""Review while the first write is pending and the viewer crosses a page boundary."""

import os
import random

import config
import pytest
from playwright.sync_api import expect

from e2e.test_library_scroll import large_library as large_library

SEED = int(os.environ.get("VIREO_QA_SEED", "42"))


@pytest.mark.parametrize("seed", range(SEED, SEED + int(os.environ.get("VIREO_QA_CASES", "1"))))
def test_review_survives_navigation_and_close(live_server, large_library, page, seed):
    rng = random.Random(seed)
    config.save({**config.load(), "setup_complete": True})
    width = rng.choice([680, 1100, 1440, 1640])
    page.set_viewport_size({"width": width, "height": rng.randint(700, 920)})
    page.goto(live_server["url"] + "/")
    page.wait_for_url("**/library")
    cards = page.locator(".lv-card")
    expect(cards).to_have_count(80)
    page.keyboard.press("ControlOrMeta+a")
    expect(page.locator("#actionMenu")).to_have_text("Actions · 167 selected")
    cards.nth(79).locator("button").click()
    title = page.locator("#dialogBody h2")
    expect(title).to_have_text("bird082.jpg")
    held = []
    page.route("**/api/library/preview", lambda route: held.append(route), times=1)
    rating = rng.randint(1, 5)
    with page.expect_request("**/api/library/preview"):
        page.keyboard.press(str(rating))

    # Keep the entire grid checked. Only the photo visible at each keystroke
    # should be edited, even if the write finishes after leaving the viewer.
    position = 82
    expected_flags = {}
    steps = rng.randint(2, 8)
    saved = []

    def last_write(response):
        if response.url.endswith("/api/batch/flag") and response.request.method == "POST":
            saved.append(response.status)
        return len(saved) == steps

    for step in range(steps):
        delta = -1 if not step else rng.choice([-1, 1])
        page.keyboard.press("ArrowRight" if delta < 0 else "ArrowLeft")
        position += delta
        expect(title).to_have_text(f"bird{position:03}.jpg")
        key, flag = rng.choice([("p", "flagged"), ("x", "rejected")])
        expected_flags[large_library[position]] = flag
        page.keyboard.press(key)
    page.keyboard.press(rng.choice(["Escape", "g"]))
    expect(page.locator("#viewDialog")).to_be_hidden()
    with page.expect_response(last_write):
        held[0].continue_()
    assert saved == [200] * steps

    db = live_server["db"].conn
    expected_ratings = {live_server["data"]["photos"][0]: 4, large_library[82]: rating}
    expect(page.locator(f'.lv-card[data-photo="{large_library[82]}"] small')).to_contain_text(f"★ {rating}")
    for pid, flag in expected_flags.items():
        expect(page.locator(f'.lv-card[data-photo="{pid}"] small')).to_contain_text(
            "Pick" if flag == "flagged" else "Rejected"
        )
    page.reload()
    expect(cards.first).to_be_visible()
    assert dict(db.execute("SELECT id, rating FROM photos WHERE rating>0")) == expected_ratings
    assert dict(db.execute("SELECT id, flag FROM photos WHERE flag IN ('flagged','rejected')")) == expected_flags
