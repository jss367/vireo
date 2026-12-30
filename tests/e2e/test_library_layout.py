"""Keeping the active frame in view through grid and panel reflow."""

import pytest
from playwright.sync_api import expect

from e2e.library_requests import card_id, idle, settle, targets
from e2e.stack_seed import seed_browse_stack
from e2e.test_library_recovery import _home
from e2e.test_library_scroll import large_library as large_library


def _resize(page, width):
    page.set_viewport_size({"width": width, "height": 720})
    settle(page)


def _click(card, button="left"):
    card.evaluate("node => node.scrollIntoView({block:'center'})")
    card.locator("img").first.click(button=button)


@pytest.mark.parametrize("kind", ["ordinary", "context", "stack"])
def test_reflow_tracks_last_engaged_card(live_server, page, large_library, kind):
    _resize(page, 1500)
    if kind == "stack":
        seed_browse_stack(live_server["db"], large_library[120:123])
        page.add_init_script("localStorage.setItem('vireo.library.viewStacks','true')")
    cards = _home(live_server, page, 80)
    first = cards.nth(19)
    _click(first)
    settle(page)
    _resize(page, 1100)
    expect(first).to_be_in_viewport()
    later = cards.filter(has=page.locator("summary")) if kind == "stack" else cards.nth(45)
    _click(later, "right" if kind == "context" else "left")
    if kind == "context":
        page.keyboard.press("Escape")
    settle(page)
    _resize(page, 1450)
    expect(later).to_be_in_viewport()
    expect(first).not_to_be_in_viewport()
    # The slider is above the scrolled grid. Send its input without
    # Playwright scrolling the page to the control before the resize.
    page.locator("#viewSize").evaluate("s => {s.value = 240; s.dispatchEvent(new Event('input'))}")
    settle(page)
    _resize(page, 1100)
    expect(later).to_be_in_viewport()
    if kind == "stack":
        expect(later.locator("details")).to_have_js_property("open", False)


@pytest.mark.parametrize("removed", [False, True])
def test_resize_does_not_jump_back_to_a_departed_card(live_server, page, large_library, removed):
    cards = _home(live_server, page, 80)
    _click(cards.nth(6))
    pid = card_id(cards.nth(6))
    if removed:
        page.locator("#findPhotos").fill("bird0")
        expect(page.locator("#coverage")).to_contain_text("100 photos")
        page.locator("#findPhotos").press("Escape")
        expect(page.locator(f'.lv-card[data-photo="{pid}"]')).to_have_count(0)
    idle(page)
    settle(page)
    cards.nth(65).evaluate("n => n.scrollIntoView({block:'center'})")
    settle(page)
    _resize(page, 1360)
    expect(cards.nth(6)).not_to_be_in_viewport()
    assert page.locator("#library main").evaluate("n => n.scrollTop") > 500


def _drag(page, divider, distance):
    box = divider.bounding_box()
    x, y = box["x"] + 1, box["y"] + 50
    page.mouse.move(x, y)
    page.mouse.down()
    page.mouse.move(x + distance, y, steps=5)
    page.mouse.up()
    settle(page)
    expect(divider).to_be_focused()
    assert page.evaluate("window.getSelection().isCollapsed")


def test_dividers_keep_grid_usable_and_remember_inspector_width(live_server, page):
    _resize(page, 1250)
    cards = _home(live_server, page)
    # Checking the last photo can scroll the first offscreen, and reload
    # restores that scroll position. Track the same photo throughout.
    cards.first.locator("input").check()
    pid = card_id(cards.first)
    right = page.locator("#inspectorDivider")
    inspector = page.locator("#libraryInspector")
    start = inspector.bounding_box()["width"]
    right.press("ArrowLeft")
    assert inspector.bounding_box()["width"] > start
    assert targets(page) == [pid]
    _drag(page, right, -95)
    width = inspector.bounding_box()["width"]
    assert width >= start + 90
    page.reload()
    expect(cards).to_have_count(5)
    assert inspector.bounding_box()["width"] == width
    _drag(page, right, -650)
    _drag(page, page.locator("#libraryDivider"), 650)
    _resize(page, 1080)
    assert inspector.bounding_box()["width"] >= 270
    assert page.locator("#library main").bounding_box()["width"] >= 350
    assert targets(page) == [pid]
    expect(cards.first).to_be_in_viewport()
    expect(right).to_be_in_viewport()
    assert page.evaluate("window.getSelection().isCollapsed")


@pytest.mark.parametrize("grouped", [False, True])
def test_down_starts_on_first_then_follows_rendered_rows(live_server, page, grouped):
    _resize(page, 1250)
    if grouped:
        page.add_init_script("localStorage.setItem('vireo.library.viewGroup','folder')")
    cards = _home(live_server, page)
    idle(page)
    page.keyboard.press("ArrowDown")
    expect(cards.first.locator("button")).to_be_focused()
    points = cards.evaluate_all("nodes => nodes.map(n => [n.offsetLeft,n.offsetTop])")
    last_row = [i for i, (_, y) in enumerate(points) if y == points[-1][1]]
    previous = last_row[0] - 1
    assert previous >= 0
    cards.nth(previous).locator("button").press("ArrowDown")
    nearest = min(last_row, key=lambda i: abs(points[i][0] - points[previous][0]))
    expect(cards.nth(nearest).locator("button")).to_be_focused()
