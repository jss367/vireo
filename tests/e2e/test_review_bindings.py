"""Review's template controls and rendered buttons reach their handlers.

The toolbar and the Group Review footer name their handlers in
``data-review-on`` (bound from the table in review/boot.js), and a card's
alternative Accept button carries data attributes read by the grid's
delegated listener (review/events.js). These click the ones no other browser
test does.
"""
import re

import pytest
from playwright.sync_api import expect

from e2e.module_pages import install_page_module_exposure
from e2e.test_burst_group_context_menu import _open_burst_modal, _seed_burst_group


@pytest.fixture
def page(browser, page):
    """The Review page's modules as ``pageModules.<file>`` and its state as
    ``reviewState`` after every navigation (see module_pages.py). Asks for
    ``browser`` first, as conftest's ``page`` does, so the browser launches
    before ``live_server`` moves HOME."""
    return install_page_module_exposure(page, "review", "reviewState")


def _record_prediction_posts(page):
    """Every POST the page sends under /api/predictions/, as URL paths."""
    posts = []

    def record(request):
        path = request.url.split("?")[0]
        if request.method == "POST" and "/api/predictions/" in path:
            posts.append(path[path.index("/api/predictions/"):])

    page.on("request", record)
    return posts


def test_boxes_toggle_and_accept_all_act_on_the_visible_cards(live_server, page):
    page.goto(f"{live_server['url']}/review")
    expect(page.locator("#grid .card[data-pred-id]")).to_have_count(5)

    boxes = page.locator("#toggleDetectionBoxesBtn")
    expect(boxes).to_have_text("Show Boxes")
    boxes.click()
    expect(boxes).to_have_text("Hide Boxes")
    boxes.click()
    expect(boxes).to_have_text("Show Boxes")

    posts = _record_prediction_posts(page)
    accept_all = page.locator("#acceptAllBtn")
    expect(accept_all).to_have_text("Accept All (5)")
    accept_all.click()
    expect(accept_all).to_be_hidden()
    assert len(posts) == 5 and len(set(posts)) == 5
    assert all(re.fullmatch(r"/api/predictions/\d+/accept", path) for path in posts)

    # The catalog agrees after a fresh load: nothing is left pending.
    page.reload()
    expect(page.locator('#tabs .tab[data-tab="accepted"] .count')).to_have_text("5")
    expect(page.locator('#tabs .tab[data-tab="pending"] .count')).to_have_text("0")
    expect(accept_all).to_be_hidden()


def test_alternative_accept_button_sends_its_own_prediction(live_server, page):
    """The Accept beside an alternative accepts that alternative, not the card."""
    alternative_id = 987654

    def with_alternative(route):
        response = route.fetch()
        body = response.json()
        rows = body.get("predictions") or []
        if rows:
            first = min(rows, key=lambda row: row["id"])
            first["alternatives"] = [
                {"id": alternative_id, "species": "Osprey", "confidence": 0.2},
            ]
        route.fulfill(response=response, json=body)

    page.route("**/api/predictions?*", with_alternative)
    page.route(
        f"**/api/predictions/{alternative_id}/accept",
        lambda route: route.fulfill(json={"ok": True, "prediction_ids": [alternative_id]}),
    )
    page.goto(f"{live_server['url']}/review")
    button = page.locator(f'#grid button[data-review-alternative="{alternative_id}"]')
    expect(button).to_have_count(1)
    button.locator("xpath=ancestor::details").locator("summary").click()

    posts = _record_prediction_posts(page)
    # The accept is followed by a reload of the queue.
    with page.expect_response("**/api/predictions?*"):
        button.click()
    assert posts == [f"/api/predictions/{alternative_id}/accept"]


def test_group_review_footer_and_loupe_controls(live_server, page):
    assert _seed_burst_group(live_server["db"]) > 0
    page.goto(f"{live_server['url']}/review")
    _open_burst_modal(page)
    overlay = page.locator("#grmOverlay")
    apply = page.locator("#grmApplyBtn")
    is_open = re.compile(r"\bopen\b")

    # The species field relabels the Apply button as it is typed in.
    page.locator("#grmSpecies").fill("Osprey")
    expect(apply).to_contain_text("as Osprey")

    # A click on the loupe locks it; a second click unlocks it.
    loupe = page.locator("#grmLoupeImg")
    loupe.click()
    assert page.evaluate("pageModules.groupResolution.grmView.loupeLocked") is True
    loupe.click()
    assert page.evaluate("pageModules.groupResolution.grmView.loupeLocked") is False

    selected = page.evaluate("pageModules.groupSession.grmState.selected")
    assert selected is not None
    page.get_by_role("button", name="Remove from group").click()
    assert page.evaluate("pageModules.groupSession.grmState.removed.size") == 1
    expect(page.locator(f'#grmOverlay .grm-card[data-photo-id="{selected}"]')).to_have_count(0)

    page.locator("#grmOverlay .grm-close").click()
    expect(overlay).not_to_have_class(is_open)

    # Apply & Close posts the split the modal shows and closes it. Reopening
    # starts a fresh session: the best frame picked, the weakest rejected, and
    # the earlier removal forgotten.
    _open_burst_modal(page)
    expect(overlay).to_have_class(is_open)
    page.wait_for_function("pageModules.groupSession.grmState.picks.size === 1")
    split = page.evaluate("""() => {
      const session = pageModules.groupSession.grmState;
      return {picks: Array.from(session.picks), rejects: Array.from(session.rejects)};
    }""")
    assert len(split["rejects"]) == 1 and split["rejects"] != split["picks"]
    with page.expect_request("**/api/predictions/group/apply") as applied:
        apply.click()
    body = applied.value.post_data_json
    assert body["picks"] == split["picks"]
    assert body["rejects"] == split["rejects"]
    assert body["removed"] == []
    expect(overlay).not_to_have_class(is_open)


def test_identify_burst_keeps_frame_order_and_can_save_only_flags(live_server, page):
    db = live_server["db"]
    assert _seed_burst_group(db) == 3
    db.conn.execute("UPDATE photos SET eye_x = .4, eye_y = .5")
    db.conn.commit()
    page.goto(f"{live_server['url']}/review")
    _open_burst_modal(page)
    cards = page.locator("#grmCandidates .grm-card")
    expect(cards).to_have_count(3)
    expect(page.locator("#grmEyeAlignBtn")).to_have_attribute("aria-pressed", "true")
    ids = cards.evaluate_all("cards => cards.map(c => Number(c.dataset.photoId))")
    cards.nth(1).locator('[data-vote="keep"]').focus()
    page.keyboard.press("Space")
    expect(cards.first).to_have_attribute("data-flag", "keep")
    expect(cards.nth(1)).to_have_attribute("data-flag", "keep")
    page.locator("#grmShortlist").click()
    expect(page.locator("#grmCandidates .grm-card:visible")).to_have_count(2)
    page.keyboard.press("c")
    expect(page.locator("#grmOverlay")).to_have_attribute("data-layout", "pair")
    cards.first.locator('[data-vote="reject"]').click()
    expect(cards.first).to_have_attribute("data-flag", "reject")
    page.locator("#grmShortlist").click()
    assert cards.evaluate_all("cards => cards.map(c => Number(c.dataset.photoId))") == ids
    page.locator("#grmPredictions").uncheck()
    expect(page.locator("#grmSpecies")).to_be_disabled()
    with page.expect_response("**/api/predictions/group/apply") as applied:
        page.locator("#grmApplyBtn").click()
    assert applied.value.ok
    body = applied.value.request.post_data_json
    assert body["flags_only"] and not body["species"]
    assert body["picks"] == [ids[1]]
    assert sorted(body["rejects"]) == sorted([ids[0], ids[2]])
    expect(page.locator("#grmOverlay")).not_to_be_visible()
    assert all(row["status"] == "pending" for row in db.predictions.get_group("grp-test-1"))
