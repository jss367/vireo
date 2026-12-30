import base64
import re

import pytest
from playwright.sync_api import expect

from e2e.module_pages import import_page_modules, install_page_module_exposure

_PNG_1X1 = (
    "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8"
    "/x8AAwMCAO+/p9sAAAAASUVORK5CYII="
)


@pytest.fixture
def page(browser, page):
    """Pipeline Review's modules as ``pageModules.<file>`` and its state as
    ``pipelineReviewState`` after every navigation to it (see
    module_pages.py). Asks for ``browser`` first, as conftest's ``page``
    does, so the browser launches before ``live_server`` moves HOME."""
    return install_page_module_exposure(page, "pipeline-review", "pipelineReviewState")


def _mock_pipeline_rapid_review(
    page,
    *,
    results=None,
    state_ok=True,
    apply_photos=None,
    save_payloads=None,
    preview_body=None,
    preview_content_type="image/png",
    original_body=None,
    original_content_type="image/png",
    shortcut_config=None,
    state_photos=None,
    species_payloads=None,
    species_response=None,
):
    image_body = base64.b64decode(_PNG_1X1)
    if shortcut_config is None:
        shortcut_config = {
            "keyboard_shortcuts": {
                # Keep the old collision in this fixture so Rapid Review proves
                # legacy bare navigation shortcuts are ignored and leave P for
                # the page-local Pick action.
                "navigation": {"pipeline": "p"},
            }
        }
    if results is None:
        results = {
            "photos": [
                {"id": 1, "filename": "a.jpg", "label": "REVIEW", "quality_composite": 0.3, "subject_tenengrad": 10},
                {"id": 2, "filename": "b.jpg", "label": "REVIEW", "quality_composite": 0.6, "subject_tenengrad": 20},
                {"id": 3, "filename": "c.jpg", "label": "REVIEW", "quality_composite": 0.9, "subject_tenengrad": 30},
            ],
            "encounters": [
                {
                    "photo_ids": [1, 2, 3],
                    "photo_count": 3,
                    "burst_count": 1,
                    "species": ["Test bird"],
                    "bursts": [{"photo_ids": [1, 2, 3]}],
                }
            ],
            "summary": {"keep_count": 0, "review_count": 3, "reject_count": 0},
        }

    page.route("**/api/config", lambda route: route.fulfill(json=shortcut_config))
    page.route("**/api/pipeline/results", lambda route: route.fulfill(json=results))
    if state_ok:
        if state_photos is None:
            state_photos = {
                "1": {"flag": "none", "has_species_keyword": False},
                "2": {"flag": "none", "has_species_keyword": False},
                "3": {"flag": "none", "has_species_keyword": False},
            }
        page.route(
            "**/api/pipeline/group/state",
            lambda route: route.fulfill(
                json={
                    "photos": state_photos,
                    "species_kid": None,
                }
            ),
        )
    else:
        page.route("**/api/pipeline/group/state", lambda route: route.fulfill(status=500, json={"error": "boom"}))
    page.route(
        "**/api/pipeline/group/apply",
        lambda route: route.fulfill(
            json={
                "ok": True,
                "photos": apply_photos
                or {
                    "1": {"flag": "rejected", "has_species_keyword": False},
                    "2": {"flag": "rejected", "has_species_keyword": False},
                    "3": {"flag": "none", "has_species_keyword": False},
                },
            }
        ),
    )
    def save_cache(route):
        if save_payloads is not None:
            save_payloads.append(route.request.post_data_json)
        route.fulfill(json={"ok": True})

    page.route("**/api/pipeline/save-cache", save_cache)

    # /group/apply is flags-only now; species confirmation routes through the
    # unified /api/encounters/species endpoint. By default echo back the current
    # structure (no-op adopt). Tests can capture request bodies via
    # species_payloads and override the adopted structure via species_response
    # (e.g. to simulate the server's auto-detach restructure).
    def encounters_species(route):
        if species_payloads is not None:
            species_payloads.append(route.request.post_data_json)
        body = species_response if species_response is not None else {
            "ok": True,
            "encounters": results["encounters"],
            "summary": results["summary"],
        }
        route.fulfill(json=body)

    page.route("**/api/encounters/species", encounters_species)
    page.route(
        "**/thumbnails/*.jpg",
        lambda route: route.fulfill(body=image_body, content_type="image/png"),
    )
    page.route(
        "**/photos/*/preview?*",
        lambda route: route.fulfill(body=preview_body or image_body, content_type=preview_content_type),
    )
    page.route(
        "**/photos/*/original*",
        lambda route: route.fulfill(body=original_body or image_body, content_type=original_content_type),
    )


def _goto_rapid_review(page, live_server, query=""):
    # Startup begins loading preview/thumbnail images; the page behavior under
    # test is ready at DOMContentLoaded and the assertions wait for app state.
    page.goto(f"{live_server['url']}/pipeline/rapid-review{query}", wait_until="domcontentloaded")
    # The page is ES modules: publish the ones the tests read or call as
    # ``pageModules.<name>`` (see module_pages.py).
    import_page_modules(page, "pipeline-rapid-review", ["state", "apply", "loading"])


def _two_rapid_bursts(page, **kwargs):
    photos = [
        {
            "id": i,
            "filename": f"bird{i}.jpg",
            "label": "REVIEW",
            "eye_x": None if i == 5 else 0.3 + i * 0.05,
            "eye_y": 0.4,
        }
        for i in range(1, 9)
    ]
    results = {
        "photos": photos,
        "encounters": [
            {
                "photo_ids": list(range(1, 9)),
                "species": ["Kingfisher"],
                "bursts": [{"photo_ids": list(range(1, 7))}, {"photo_ids": [7, 8]}],
            }
        ],
        "summary": {"keep_count": 0, "review_count": 8, "reject_count": 0},
    }
    _mock_pipeline_rapid_review(
        page,
        results=results,
        preview_body=b'<svg xmlns="http://www.w3.org/2000/svg" width="1440" height="810"/>',
        preview_content_type="image/svg+xml",
        **kwargs,
    )


def test_rapid_review_updates_count_after_refresh(live_server, page):
    _two_rapid_bursts(page)
    _goto_rapid_review(page, live_server)
    expect(page.locator("#applyBtn")).to_be_enabled()
    source = page.locator("#queueSource")
    expect(source).to_have_text("Saved analysis · 8 photos")
    page.route("**/api/pipeline/results", lambda route: route.fulfill(json=_two_species_results()))
    page.evaluate("() => pageModules.loading.refreshRapidReviewFromServer()")
    expect(source).to_have_text("Saved analysis · 3 photos")


def test_rapid_review_compares_eyes_and_votes_in_place(live_server, page):
    _two_rapid_bursts(page)
    page.set_viewport_size({"width": 1440, "height": 910})
    _goto_rapid_review(page, live_server)
    expect(page.locator("#applyBtn")).to_be_enabled()
    cards = page.locator("#grmCandidates .grm-card")
    expect(cards).to_have_count(6)
    expect(cards.last).to_be_in_viewport(ratio=1)
    expect(page.locator("#grmEyeAlignBtn")).to_have_attribute("aria-pressed", "true")
    expect(cards.nth(4).locator(".grm-fallback")).to_be_visible()
    expect(page.locator("#grmCropRegion")).to_be_visible()
    # Both eyes land in the center even though their source positions differ.
    for index in [0, 2]:
        img = cards.nth(index).locator("img")
        expect(img).to_have_attribute("style", re.compile("translate"))
        offset = img.evaluate("""(img, eye) => {
            const box = img.parentElement.getBoundingClientRect();
            const image = img.getBoundingClientRect();
            return image.left + eye * image.width - (box.left + box.width / 2);
        }""", 0.3 + (index + 1) * 0.05)
        assert abs(offset) < 1

    cards.nth(2).get_by_role("button", name="Keep frame 3").click()
    cards.first.get_by_role("button", name="Reject frame 1").click()
    expect(cards.nth(2)).to_have_attribute("data-flag", "keep")
    expect(cards.first).to_have_attribute("data-flag", "reject")
    expect(page.locator("#filename")).to_have_text("bird1.jpg")
    expect(page.locator("#frameProgress")).to_have_js_property("value", 2)
    page.locator("#undoBtn").click()
    expect(cards.first).to_have_attribute("data-flag", "")
    page.locator("#nextUnmarked").click()
    expect(page.locator("#filename")).to_have_text("bird4.jpg")
    page.set_viewport_size({"width": 1280, "height": 800})
    page.keyboard.press("c")
    shown = page.locator("#grmCandidates .grm-card:visible")
    expect(shown).to_have_count(2)
    expect(cards.nth(2)).to_contain_text("Reference")
    page.keyboard.press("ArrowRight")
    expect(cards.nth(2)).to_be_visible()
    expect(cards.nth(4)).to_be_visible()
    assert shown.first.bounding_box()["y"] == shown.last.bounding_box()["y"]
    page.keyboard.press("v")
    expect(shown).to_have_count(1)
    page.keyboard.press("g")
    page.keyboard.press("e")
    expect(shown).to_have_count(6)
    expect(page.locator("#grmEyeAlignBtn")).to_have_attribute("aria-pressed", "false")

    page.set_viewport_size({"width": 390, "height": 820})
    expect(page.locator("#grmLoupe")).to_be_hidden()
    expect(cards.last).to_be_in_viewport(ratio=1)
    page.locator("#queueToggle").click()
    expect(page.locator("#rapidSidebar")).to_be_visible()
    page.get_by_role("button", name="Close", exact=True).click()
    expect(page.locator("#rapidSidebar")).to_be_hidden()


def test_rapid_review_continuous_navigation_and_flags_only_finish(live_server, page):
    species_posts = []
    _two_rapid_bursts(page, species_payloads=species_posts)
    _goto_rapid_review(page, live_server)
    expect(page.locator("#applyBtn")).to_be_enabled()
    page.keyboard.press("p")
    page.keyboard.press("ArrowDown")
    expect(page.locator('[data-queue-choice="stay"]')).to_be_focused()
    page.keyboard.press("Escape")
    expect(page.locator("#queuePrompt")).to_be_hidden()
    expect(page.locator("#pickCount")).to_have_text("1")
    page.locator(".burst-row").last.click()
    page.locator('[data-queue-choice="discard"]').click()
    expect(page.locator("#filename")).to_have_text("bird7.jpg")
    expect(page.locator("#applyBtn")).to_be_enabled()
    page.keyboard.press("ArrowUp")
    expect(page.locator("#filename")).to_have_text("bird1.jpg")
    expect(page.locator("#pickCount")).to_have_text("0")
    page.locator("#applySpecies").uncheck()
    page.locator("#applySpecies").blur()
    page.keyboard.press("c")
    page.keyboard.press("x")
    expect(page.locator("#applyBtn")).to_be_enabled()
    with page.expect_request("**/api/pipeline/group/apply") as request:
        page.keyboard.press("Control+Shift+Enter")
    assert request.value.post_data_json == {"picks": [], "rejects": [1], "candidates": []}
    expect(page.locator("#filename")).to_have_text("bird7.jpg")
    expect(page.locator("#queueProgress")).to_have_js_property("value", 2)
    expect(page.locator("#grmOverlay")).to_have_attribute("data-layout", "pair")
    expect(page.locator("#applyNextBtn")).to_have_text("Finish queue")
    page.locator("#applyNextBtn").click()
    expect(page.locator("#burstTitle")).to_have_text("End of queue")
    expect(page.locator("#grmCandidates .grm-card")).to_have_count(0)
    expect(page.locator("#applyNextBtn")).to_be_disabled()
    assert species_posts == []


def test_open_help_menu_keeps_its_keys_from_the_burst(live_server, page):
    """The navbar's ? menu owns the keyboard while it is open.

    ArrowDown and ArrowUp are this page's next and previous burst, and ``p``
    stages a pick. Walking the menu with them must leave the burst alone."""
    _two_rapid_bursts(page)
    _goto_rapid_review(page, live_server)
    expect(page.locator("#applyBtn")).to_be_enabled()
    expect(page.locator("#filename")).to_have_text("bird1.jpg")

    page.locator("#helpToggle").click()
    menu = page.get_by_role("menu", name="Help and options", exact=True)
    expect(menu.get_by_role("menuitem", name="Help F1", exact=True)).to_be_focused()
    page.keyboard.press("ArrowDown")
    expect(menu.get_by_role("menuitem", name="Keyboard shortcuts ?", exact=True)).to_be_focused()
    page.keyboard.press("p")
    page.keyboard.press("ArrowUp")
    expect(menu.get_by_role("menuitem", name="Help F1", exact=True)).to_be_focused()
    expect(page.locator("#burstTitle")).to_have_text("Encounter 1, Burst 1")
    expect(page.locator("#filename")).to_have_text("bird1.jpg")
    expect(page.locator("#pickCount")).to_have_text("0")

    # Closed, the menu gives the keys back to the page.
    page.keyboard.press("Escape")
    expect(menu).to_be_hidden()
    page.evaluate("document.activeElement.blur()")
    page.keyboard.press("ArrowDown")
    expect(page.locator("#filename")).to_have_text("bird7.jpg")


def test_rapid_review_compare_picks_keeps_hidden_decisions_when_saving(live_server, page):
    _two_rapid_bursts(page)
    _goto_rapid_review(page, live_server)
    page.get_by_role("button", name="Keep frame 2").click()
    page.get_by_role("button", name="Reject frame 3").click()
    page.get_by_role("button", name="Keep frame 5").click()
    page.locator("#grmShortlist").click()
    shown = page.locator("#grmCandidates .grm-card:visible")
    expect(shown).to_have_count(2)
    page.get_by_role("button", name="Reject frame 2").click()
    expect(shown).to_have_count(2)
    expect(page.locator("#nextUnmarked")).to_be_disabled()
    expect(page.locator("#grmShortlistInfo")).to_be_visible()
    with page.expect_request("**/api/pipeline/group/apply") as request:
        page.locator("#applyNextBtn").click()
    body = request.value.post_data_json
    assert body["picks"] == [5]
    assert sorted(body["rejects"]) == [2, 3]
    expect(page.locator("#filename")).to_have_text("bird7.jpg")
    expect(page.locator("#grmShortlistInfo")).to_be_hidden()
    expect(page.locator("#frameProgress")).to_have_js_property("value", 0)


def test_rapid_review_failed_save_keeps_burst_and_staged_flags(live_server, page):
    _two_rapid_bursts(page)
    page.route("**/api/pipeline/group/apply", lambda route: route.fulfill(status=500, json={"error": "failed"}))
    _goto_rapid_review(page, live_server)
    expect(page.locator("#applyBtn")).to_be_enabled()
    page.keyboard.press("p")
    page.locator("#nextBurst").click()
    with page.expect_response("**/api/pipeline/group/apply"):
        page.locator('[data-queue-choice="apply"]').click()
    expect(page.locator("#applyBtn")).to_be_enabled()
    expect(page.locator("#filename")).to_have_text("bird2.jpg")
    expect(page.locator("#pickCount")).to_have_text("1")
    expect(page.locator("#undoBtn")).to_be_enabled()


def test_rapid_review_decision_keys_advance_through_queue(live_server, page):
    _mock_pipeline_rapid_review(page)

    _goto_rapid_review(page, live_server)

    expect(page.locator("#filename")).to_have_text("a.jpg")
    expect(page.locator("#applyBtn")).to_be_enabled()

    page.keyboard.press("x")
    expect(page.locator("#filename")).to_have_text("b.jpg")
    expect(page.locator("#rejectCount")).to_have_text("1")

    page.keyboard.press("ArrowRight")
    expect(page.locator("#filename")).to_have_text("c.jpg")
    expect(page.locator("#metricReviewed")).to_have_text("1/3")

    page.keyboard.press("Control+z")
    expect(page.locator("#filename")).to_have_text("a.jpg")
    expect(page.locator("#rejectCount")).to_have_text("0")
    page.keyboard.press("s")
    expect(page.locator("#filename")).to_have_text("b.jpg")
    page.keyboard.press("ArrowRight")
    page.keyboard.press("ArrowLeft")
    expect(page.locator("#filename")).to_have_text("b.jpg")
    expect(page.locator("#metricReviewed")).to_have_text("1/3")


def test_rapid_review_pick_key_ignores_legacy_pipeline_nav_shortcut(live_server, page):
    _mock_pipeline_rapid_review(page)

    _goto_rapid_review(page, live_server)
    page.wait_for_function(
        """() => window.Keymap
          && window.Keymap.getScope() === 'pipeline_rapid_review'
          && !window.Keymap.shortcutsForScope('global').some(s => s.name === 'pipeline' && s.key === 'p')"""
    )

    page.keyboard.press("p")

    expect(page.locator("#filename")).to_have_text("b.jpg")
    expect(page.locator("#pickCount")).to_have_text("1")
    assert page.url.endswith("/pipeline/rapid-review")


def test_rapid_review_honors_remapped_decision_shortcuts(live_server, page):
    _mock_pipeline_rapid_review(
        page,
        shortcut_config={
            "keyboard_shortcuts": {
                "navigation": {"pipeline": "p"},
                "browse": {"reject": "j"},
                "pipeline_rapid_review": {
                    "pick": "k",
                    "leave": "n",
                    "undo": "h",
                    "clear": "u",
                    "apply": "enter",
                    "exit": "escape",
                    "zoom": "z",
                },
            }
        },
    )

    _goto_rapid_review(page, live_server)
    page.wait_for_function(
        """() => window._vireoShortcuts
          && window._vireoShortcuts.pipeline_rapid_review
          && window.Keymap.shortcutsForScope('pipeline_rapid_review').some(s => s.name === 'reject' && s.key === 'j')"""
    )

    expect(page.locator('kbd[data-rapid-key="reject"]')).to_have_text('J')
    page.keyboard.press("ArrowDown")
    expect(page.locator("#filename")).to_have_text("a.jpg")
    expect(page.locator("#rejectCount")).to_have_text("0")

    page.keyboard.press("j")
    expect(page.locator("#filename")).to_have_text("b.jpg")
    expect(page.locator("#rejectCount")).to_have_text("1")

    page.keyboard.press("n")
    expect(page.locator("#filename")).to_have_text("c.jpg")
    expect(page.locator("#metricReviewed")).to_have_text("2/3")

    page.keyboard.press("h")
    expect(page.locator("#filename")).to_have_text("b.jpg")
    expect(page.locator("#metricReviewed")).to_have_text("1/3")


def test_rapid_review_keeps_apply_disabled_when_state_load_fails(live_server, page):
    _mock_pipeline_rapid_review(page, state_ok=False)

    _goto_rapid_review(page, live_server)

    expect(page.locator("#filename")).to_have_text("a.jpg")
    expect(page.locator("#applyBtn")).to_be_disabled()
    expect(page.locator("#burstSubtitle")).to_contain_text("Failed to load burst state")

    page.keyboard.press("x")
    expect(page.locator("#filename")).to_have_text("a.jpg")
    expect(page.locator("#rejectCount")).to_have_text("0")


def test_rapid_review_apply_button_summarizes_pending_writes(live_server, page):
    _mock_pipeline_rapid_review(page)

    _goto_rapid_review(page, live_server)

    # Species tagging now covers EVERY frame in the burst (not just picks), so
    # with a pre-filled species and no frames yet carrying the keyword, Apply
    # would tag all 3 — the label must say so before any pick.
    expect(page.locator("#applyBtn")).to_have_text("Apply: Tag 3")

    page.keyboard.press("p")
    expect(page.locator("#applyBtn")).to_have_text("Apply: Flag 1 · Tag 3")

    page.keyboard.press("x")
    expect(page.locator("#applyBtn")).to_have_text("Apply: Flag 1 · Reject 1 · Tag 3")
    expect(page.locator("#applyBtn")).to_have_attribute(
        "title",
        'Apply will flag 1 photo as a pick, reject 1 photo, add species keyword "Test bird" to 3 burst frames.',
    )


@pytest.mark.parametrize("shortcut", ["Meta+Enter", "Control+Enter", "Control+NumpadEnter"])
def test_apply_shortcut_requires_modifier(live_server, page, shortcut):
    saves = []
    _mock_pipeline_rapid_review(page, save_payloads=saves)
    _goto_rapid_review(page, live_server)
    expect(page.locator('#applyBtn')).to_be_enabled()
    page.keyboard.press('p')
    page.keyboard.press('Enter')
    expect(page.locator('#pickCount')).to_have_text('1')
    assert saves == []
    with page.expect_request('**/api/pipeline/save-cache'):
        page.keyboard.press(shortcut)


def test_rapid_review_species_edit_refreshes_existing_keyword_state(live_server, page):
    results = {
        "photos": [
            {"id": 1, "filename": "a.jpg", "label": "KEEP", "flag": "flagged"},
        ],
        "encounters": [
            {
                "photo_ids": [1],
                "photo_count": 1,
                "burst_count": 1,
                "species": ["Test bird"],
                "bursts": [{"photo_ids": [1]}],
            }
        ],
        "summary": {"keep_count": 1, "review_count": 0, "reject_count": 0},
    }
    _mock_pipeline_rapid_review(
        page,
        results=results,
        state_photos={"1": {"flag": "flagged", "has_species_keyword": True}},
    )

    _goto_rapid_review(page, live_server)
    expect(page.locator("#applyBtn")).to_have_text("No changes to save")

    page.locator("#speciesInput").fill("New bird")

    expect(page.locator("#applyBtn")).to_have_text("Apply: Set species")
    expect(page.locator("#applyBtn")).to_have_attribute(
        "title",
        'Apply will set confirmed species to "New bird".',
    )


def test_rapid_review_rewrites_all_burst_labels_before_saving_cache(live_server, page):
    save_payloads = []
    results = {
        "photos": [
            {"id": 1, "filename": "a.jpg", "label": "REVIEW", "quality_composite": 0.3, "subject_tenengrad": 10},
            {"id": 2, "filename": "b.jpg", "label": "REJECT", "quality_composite": 0.6, "subject_tenengrad": 20},
            {"id": 3, "filename": "c.jpg", "label": "KEEP", "quality_composite": 0.9, "subject_tenengrad": 30},
        ],
        "encounters": [
            {
                "photo_ids": [1, 2, 3],
                "photo_count": 3,
                "burst_count": 1,
                "species": ["Test bird"],
                "bursts": [{"photo_ids": [1, 2, 3]}],
            }
        ],
        "summary": {"keep_count": 1, "review_count": 1, "reject_count": 1},
    }
    _mock_pipeline_rapid_review(
        page,
        results=results,
        apply_photos={
            "1": {"flag": "none", "has_species_keyword": False},
            "2": {"flag": "none", "has_species_keyword": False},
            "3": {"flag": "none", "has_species_keyword": False},
        },
        save_payloads=save_payloads,
    )

    _goto_rapid_review(page, live_server)
    expect(page.locator("#applyBtn")).to_be_enabled()

    with page.expect_response("**/api/pipeline/save-cache"):
        page.locator("#applyBtn").click()

    assert save_payloads
    saved_photos = {p["id"]: p for p in save_payloads[-1]["photos"]}
    assert saved_photos[1]["label"] == "REVIEW"
    assert saved_photos[2]["label"] == "REVIEW"
    assert saved_photos[3]["label"] == "REVIEW"
    assert saved_photos[2]["flag"] == "none"
    assert saved_photos[3]["flag"] == "none"


def test_rapid_review_preserves_burst_override_species_on_apply_next(live_server, page):
    results = {
        "photos": [
            {"id": 1, "filename": "a.jpg", "label": "REVIEW", "quality_composite": 0.3, "subject_tenengrad": 10},
            {"id": 4, "filename": "d.jpg", "label": "REVIEW", "quality_composite": 0.8, "subject_tenengrad": 40},
        ],
        "encounters": [
            {
                "photo_ids": [1, 4],
                "photo_count": 2,
                "burst_count": 2,
                "species": ["Encounter bird"],
                "bursts": [
                    {"photo_ids": [1]},
                    {"photo_ids": [4], "species_override": {"species": "Override bird", "confirmed": True}},
                ],
            }
        ],
        "summary": {"keep_count": 0, "review_count": 2, "reject_count": 0},
    }
    _mock_pipeline_rapid_review(
        page,
        results=results,
        apply_photos={
            "1": {"flag": "none", "has_species_keyword": False},
            "4": {"flag": "none", "has_species_keyword": False},
        },
    )

    _goto_rapid_review(page, live_server)
    expect(page.locator("#speciesInput")).to_have_value("Encounter bird")
    page.locator("#speciesInput").fill("New encounter bird")

    with page.expect_response("**/api/pipeline/save-cache"):
        page.locator("#applyNextBtn").click()

    expect(page.locator("#filename")).to_have_text("d.jpg")
    expect(page.locator("#speciesInput")).to_have_value("Override bird")


def test_rapid_review_default_queue_excludes_fully_confirmed_bursts(live_server, page):
    results = {
        "photos": [
            {"id": 1, "filename": "confirmed.jpg", "label": "KEEP", "flag": "flagged", "confirmed_species": "Test bird"},
            {"id": 2, "filename": "needs.jpg", "label": "REVIEW", "flag": "none"},
        ],
        "encounters": [
            {
                "photo_ids": [1, 2],
                "photo_count": 2,
                "burst_count": 2,
                "species": ["Test bird"],
                "bursts": [{"photo_ids": [1]}, {"photo_ids": [2]}],
            }
        ],
        "summary": {"keep_count": 1, "review_count": 1, "reject_count": 0},
    }
    _mock_pipeline_rapid_review(page, results=results)

    _goto_rapid_review(page, live_server)

    expect(page.locator("#queueFilter")).to_have_value("needs-species")
    expect(page.locator("#queueCount")).to_contain_text("Needs species: 1 of 2 bursts")
    expect(page.locator("#filename")).to_have_text("needs.jpg")
    expect(page.locator(".burst-row")).to_have_count(1)

    page.locator("#queueFilter").select_option("all")
    expect(page.locator("#queueCount")).to_contain_text("All: 2 of 2 bursts")
    expect(page.locator(".burst-row")).to_have_count(2)


def test_rapid_review_rendered_rows_thumbnails_and_buttons_respond_to_clicks(live_server, page):
    """Grid, filmstrip, sidebar, and toolbar share one burst selection."""
    results = {
        "photos": [
            {"id": 1, "filename": "a.jpg", "label": "REVIEW", "flag": "none"},
            {"id": 2, "filename": "b.jpg", "label": "REVIEW", "flag": "none"},
            {"id": 3, "filename": "c.jpg", "label": "REVIEW", "flag": "none"},
        ],
        "encounters": [
            {
                "photo_ids": [1, 2, 3],
                "photo_count": 3,
                "burst_count": 2,
                "species": ["Test bird"],
                "bursts": [{"photo_ids": [1, 2]}, {"photo_ids": [3]}],
            }
        ],
        "summary": {"keep_count": 0, "review_count": 3, "reject_count": 0},
    }
    _mock_pipeline_rapid_review(page, results=results)

    _goto_rapid_review(page, live_server)
    expect(page.locator("#filename")).to_have_text("a.jpg")
    expect(page.locator(".decision-btn.reject")).to_be_enabled()

    page.locator('[data-layout="single"]').click()
    page.locator('#grmFilmstrip button[title="b.jpg"]').click()
    expect(page.locator("#filename")).to_have_text("b.jpg")

    page.locator(".decision-btn.reject").click()
    expect(page.locator("#rejectCount")).to_have_text("1")
    expect(page.locator("#filename")).to_have_text("a.jpg")

    page.locator('button[data-layout="grid"]').click()
    page.locator('.grm-card[data-flag="reject"] .grm-card-img-box').click()
    expect(page.locator("#filename")).to_have_text("b.jpg")

    page.locator("#undoBtn").click()
    expect(page.locator("#rejectCount")).to_have_text("0")
    expect(page.locator("#undoBtn")).to_be_disabled()

    page.locator("#multiOnlyToggle").check()
    expect(page.locator(".burst-row")).to_have_count(1)
    page.locator("#multiOnlyToggle").uncheck()
    expect(page.locator(".burst-row")).to_have_count(2)

    page.locator(".burst-row").nth(1).click()
    expect(page.locator("#burstTitle")).to_have_text("Encounter 1, Burst 2")
    expect(page.locator("#filename")).to_have_text("c.jpg")

    page.get_by_role("button", name="See in encounter", exact=True).click()
    page.wait_for_url("**/pipeline/review?enc=0&burst=1")


def test_rapid_review_deep_link_opens_filtered_out_burst_via_all(live_server, page):
    results = {
        "photos": [
            {"id": 1, "filename": "confirmed.jpg", "label": "KEEP", "flag": "flagged", "confirmed_species": "Test bird"},
            {"id": 2, "filename": "needs.jpg", "label": "REVIEW", "flag": "none"},
        ],
        "encounters": [
            {
                "photo_ids": [1, 2],
                "photo_count": 2,
                "burst_count": 2,
                "species": ["Test bird"],
                "bursts": [{"photo_ids": [1]}, {"photo_ids": [2]}],
            }
        ],
        "summary": {"keep_count": 1, "review_count": 1, "reject_count": 0},
    }
    writes = []
    page.on("request", lambda request: writes.append(request.url) if request.method == "POST"
            and request.url.endswith(("/group/apply", "/encounters/species", "/save-cache")) else None)
    _mock_pipeline_rapid_review(page, results=results, state_photos={
        "1": {"flag": "flagged", "has_species_keyword": True, "has_species_keywords": {"Test bird": True}},
        "2": {"flag": "none", "has_species_keyword": False},
    })

    _goto_rapid_review(page, live_server, "?enc=0&burst=0")

    expect(page.locator("#queueFilter")).to_have_value("all")
    expect(page.locator("#burstTitle")).to_have_text("Encounter 1, Burst 1")
    expect(page.locator("#filename")).to_have_text("confirmed.jpg")
    expect(page.locator("#applyBtn")).to_be_disabled()
    expect(page.locator("#applyNextBtn")).to_have_text("Next burst")
    page.locator("#applyNextBtn").click()
    expect(page.locator("#filename")).to_have_text("needs.jpg")
    assert writes == []


def test_rapid_review_needs_species_includes_mixed_burst(live_server, page):
    results = {
        "photos": [
            {"id": 1, "filename": "tagged.jpg", "label": "KEEP", "flag": "flagged", "confirmed_species": "Test bird"},
            {"id": 2, "filename": "untagged.jpg", "label": "REVIEW", "flag": "none"},
        ],
        "encounters": [
            {
                "photo_ids": [1, 2],
                "photo_count": 2,
                "burst_count": 1,
                "species": ["Test bird"],
                "bursts": [{"photo_ids": [1, 2]}],
            }
        ],
        "summary": {"keep_count": 1, "review_count": 1, "reject_count": 0},
    }
    _mock_pipeline_rapid_review(page, results=results)

    _goto_rapid_review(page, live_server)

    expect(page.locator("#queueCount")).to_contain_text(re.compile(r"Needs species: 1 of 1 burst\b"))
    expect(page.locator(".reason-chip", has_text="No species")).to_be_visible()
    expect(page.locator(".reason-chip", has_text="Already tagged")).to_be_visible()


def test_rapid_review_needs_species_ignores_rejected_untagged_photos(live_server, page):
    results = {
        "photos": [
            {"id": 1, "filename": "tagged.jpg", "label": "KEEP", "flag": "flagged", "confirmed_species": "Test bird"},
            {"id": 2, "filename": "rejected.jpg", "label": "REJECT", "flag": "rejected"},
        ],
        "encounters": [
            {
                "photo_ids": [1, 2],
                "photo_count": 2,
                "burst_count": 1,
                "species": ["Test bird"],
                "bursts": [{"photo_ids": [1, 2]}],
            }
        ],
        "summary": {"keep_count": 1, "review_count": 0, "reject_count": 1},
    }
    _mock_pipeline_rapid_review(page, results=results)

    _goto_rapid_review(page, live_server)

    expect(page.locator("#queueCount")).to_contain_text(re.compile(r"Needs species: 0 of 1 burst\b"))
    expect(page.locator("#burstSubtitle")).to_have_text("0 matching bursts")

    page.locator("#includeRejectedToggle").check()
    expect(page.locator("#queueCount")).to_contain_text(re.compile(r"Needs species: 1 of 1 burst\b"))
    expect(page.locator("#filename")).to_have_text("tagged.jpg")


def test_rapid_review_apply_next_skips_bursts_outside_active_queue(live_server, page):
    results = {
        "photos": [
            {"id": 1, "filename": "first.jpg", "label": "REVIEW", "flag": "none"},
            {"id": 2, "filename": "done.jpg", "label": "KEEP", "flag": "flagged", "confirmed_species": "Test bird"},
            {"id": 3, "filename": "third.jpg", "label": "REVIEW", "flag": "none"},
        ],
        "encounters": [
            {
                "photo_ids": [1, 2, 3],
                "photo_count": 3,
                "burst_count": 3,
                "species": ["Test bird"],
                "bursts": [{"photo_ids": [1]}, {"photo_ids": [2]}, {"photo_ids": [3]}],
            }
        ],
        "summary": {"keep_count": 1, "review_count": 2, "reject_count": 0},
    }
    _mock_pipeline_rapid_review(page, results=results)

    _goto_rapid_review(page, live_server)
    expect(page.locator("#filename")).to_have_text("first.jpg")
    page.locator("#speciesInput").fill("Test bird")
    page.keyboard.press("p")

    with page.expect_response("**/api/pipeline/save-cache"):
        page.locator("#applyNextBtn").click()

    expect(page.locator("#filename")).to_have_text("third.jpg")
    expect(page.locator("#queueCount")).to_contain_text("Needs species: 1 of 3 bursts")


def test_rapid_review_rebases_active_session_after_apply_rebuild(live_server, page):
    results = {
        "photos": [
            {"id": 1, "filename": "first.jpg", "label": "REVIEW", "flag": "none"},
            {"id": 2, "filename": "done.jpg", "label": "KEEP", "flag": "flagged", "confirmed_species": "Test bird"},
            {"id": 3, "filename": "third.jpg", "label": "REVIEW", "flag": "none"},
        ],
        "encounters": [
            {
                "photo_ids": [1, 2, 3],
                "photo_count": 3,
                "burst_count": 3,
                "species": ["Test bird"],
                "bursts": [{"photo_ids": [1]}, {"photo_ids": [2]}, {"photo_ids": [3]}],
            }
        ],
        "summary": {"keep_count": 1, "review_count": 2, "reject_count": 0},
    }
    _mock_pipeline_rapid_review(
        page,
        results=results,
        apply_photos={"1": {"flag": "flagged", "has_species_keyword": True}},
    )

    _goto_rapid_review(page, live_server)
    expect(page.locator("#applyBtn")).to_be_enabled()
    expect(page.locator("#filename")).to_have_text("first.jpg")
    page.locator("#speciesInput").fill("Test bird")
    page.keyboard.press("p")

    page.evaluate(
        """async () => {
            const done = pageModules.apply.applyCurrent(false);
            pageModules.loading.openSession(1);
            await done;
        }"""
    )

    expect(page.locator("#burstTitle")).to_have_text("Encounter 1, Burst 3")
    expect(page.locator("#filename")).to_have_text("third.jpg")
    expect(page.locator("#queueCount")).to_contain_text("Needs species: 1 of 3 bursts - 1 of 1")


def test_rapid_review_filter_change_prompts_with_staged_decisions(live_server, page):
    save_payloads = []
    results = {
        "photos": [
            {"id": 1, "filename": "needs.jpg", "label": "REVIEW", "flag": "none"},
            {"id": 2, "filename": "done.jpg", "label": "KEEP", "flag": "flagged", "confirmed_species": "Test bird"},
        ],
        "encounters": [
            {
                "photo_ids": [1, 2],
                "photo_count": 2,
                "burst_count": 2,
                "species": ["Test bird"],
                "bursts": [{"photo_ids": [1]}, {"photo_ids": [2]}],
            }
        ],
        "summary": {"keep_count": 1, "review_count": 1, "reject_count": 0},
    }
    _mock_pipeline_rapid_review(page, results=results, save_payloads=save_payloads,
        shortcut_config={"keyboard_shortcuts": {"navigation": {"browse": "Alt+b"}}},)

    _goto_rapid_review(page, live_server)
    expect(page.locator("#applyBtn")).to_be_enabled()
    page.keyboard.press("x")
    page.locator("#queueFilter").select_option("all")

    expect(page.locator("#queuePrompt")).to_be_visible()
    page.keyboard.press("Alt+b")
    expect(page).to_have_url(re.compile(r"/pipeline/rapid-review$"))
    expect(page.locator("#queuePrompt")).to_be_visible()
    page.keyboard.press("Control+Enter")
    expect(page.locator("#queuePrompt")).to_be_visible()
    page.keyboard.press("Escape")
    expect(page.locator("#queuePrompt")).to_be_hidden()
    expect(page).to_have_url(re.compile(r"/pipeline/rapid-review$"))
    assert save_payloads == []
    expect(page.locator("#queueFilter")).to_have_value("needs-species")

    page.locator("#queueFilter").select_option("all")
    expect(page.locator("#queuePrompt")).to_be_visible()
    page.locator('[data-queue-choice="discard"]').click()
    expect(page.locator("#queueFilter")).to_have_value("all")
    expect(page.locator("#queueCount")).to_contain_text("All: 2 of 2 bursts")


def test_rapid_review_click_main_image_opens_original_at_one_to_one(live_server, page):
    original_svg = (
        '<svg xmlns="http://www.w3.org/2000/svg" width="3000" height="2000">'
        '<rect width="3000" height="2000" fill="#101820"/>'
        '<circle cx="2600" cy="1700" r="180" fill="#f2aa4c"/>'
        "</svg>"
    )
    _mock_pipeline_rapid_review(
        page,
        preview_body=original_svg,
        preview_content_type="image/svg+xml",
        original_body=original_svg,
        original_content_type="image/svg+xml",
    )

    _goto_rapid_review(page, live_server)
    img = page.locator("#currentPhoto")
    stage = page.locator("#photoStage")

    # currentPhoto() returns null until mocked results and state hydrate the
    # session, so an immediate click can fall through without toggling zoom.
    expect(img).to_have_attribute("src", re.compile(r"/photos/1/preview\?size=2560$"))

    stage.click(position={"x": 12, "y": 12})

    expect(stage).to_have_class(re.compile(r"\bzoomed\b"))
    expect(img).to_have_attribute("src", re.compile(r"/photos/1/original$"))
    page.wait_for_function(
        """() => {
          const img = document.getElementById('currentPhoto');
          return img && img.naturalWidth === 3000 && img.style.width === '3000px';
        }"""
    )
    assert stage.evaluate("el => el.scrollWidth") >= 3000

    stage.click(position={"x": 12, "y": 12})

    expect(stage).not_to_have_class(re.compile(r"\bzoomed\b"))
    expect(img).to_have_attribute("src", re.compile(r"/photos/1/preview\?size=2560$"))

    page.keyboard.press("z")

    expect(stage).to_have_class(re.compile(r"\bzoomed\b"))
    expect(img).to_have_attribute("src", re.compile(r"/photos/1/original$"))

    page.keyboard.press("z")

    expect(stage).not_to_have_class(re.compile(r"\bzoomed\b"))
    expect(img).to_have_attribute("src", re.compile(r"/photos/1/preview\?size=2560$"))


def test_classic_pipeline_review_opens_requested_burst_from_url(live_server, page):
    image_body = base64.b64decode(_PNG_1X1)
    results = {
        "photos": [
            {"id": 1, "filename": "a.jpg", "label": "REVIEW", "quality_composite": 0.3, "subject_tenengrad": 10},
            {"id": 2, "filename": "b.jpg", "label": "REVIEW", "quality_composite": 0.6, "subject_tenengrad": 20},
            {"id": 3, "filename": "c.jpg", "label": "REVIEW", "quality_composite": 0.9, "subject_tenengrad": 30},
        ],
        "encounters": [
            {
                "photo_ids": [1, 2, 3],
                "photo_count": 3,
                "burst_count": 1,
                "species": ["Test bird"],
                "bursts": [{"photo_ids": [1, 2, 3]}],
            }
        ],
        "summary": {
            "total_photos": 3,
            "encounter_count": 1,
            "burst_count": 1,
            "keep_count": 0,
            "review_count": 3,
            "reject_count": 0,
        },
    }
    page.route(
        "**/api/pipeline/page-init*",
        lambda route: route.fulfill(
            json={
                "results": results,
                "workspace_overrides": {},
                "review_readiness": {"state": "ready", "total_photos": 3},
            }
        ),
    )
    page.route(
        "**/api/pipeline/group/state",
        lambda route: route.fulfill(
            json={
                "photos": {
                    "1": {"flag": "none", "has_species_keyword": False},
                    "2": {"flag": "none", "has_species_keyword": False},
                    "3": {"flag": "none", "has_species_keyword": False},
                },
                "species_kid": None,
            }
        ),
    )
    page.route("**/photos/*/preview?*", lambda route: route.fulfill(body=image_body, content_type="image/png"))
    page.route("**/photos/*/original*", lambda route: route.fulfill(body=image_body, content_type="image/png"))

    page.goto(f"{live_server['url']}/pipeline/review?enc=0&burst=0")

    expect(page.locator("#grmOverlay")).to_have_class(re.compile(r"\bopen\b"))
    expect(page.locator("#grmOverlay .grm-card[data-photo-id]")).to_have_count(3)
    expect(page.locator('.grm-card[data-flag="keep"]')).to_have_count(0)
    expect(page.locator('.grm-card[data-flag="reject"]')).to_have_count(0)
    expect(page.locator("#grmCandidates .grm-card[data-photo-id]")).to_have_count(3)
    expect(page.locator("#grmCount")).to_have_text("0 picks, 0 rejects, 3 unsorted")

    page.keyboard.press("x")
    expect(page.locator("#grmCount")).to_have_text("0 picks, 1 rejects, 2 unsorted")

    page.keyboard.press("p")
    expect(page.locator("#grmCount")).to_have_text("1 picks, 0 rejects, 2 unsorted")
    # The burst's species ("Test bird") is an unconfirmed prediction, so picking
    # a frame pre-checks "Confirm species" (smart default keys off confirmed
    # species, not the prediction fallback). The species is therefore set and
    # all 3 post-apply burst members are tagged.
    expect(page.locator("#grmConfirmSpeciesChk")).to_be_checked()
    expect(page.locator("#grmApplyFlagsChk")).to_be_checked()
    expect(page.locator("#grmApplyBtn")).to_have_text("Flag 1 · Set species · Tag 3 as Test bird & Close")
    expect(page.locator("#grmApplyBtn")).to_have_attribute(
        "title",
        'Apply will flag 1 photo as a pick, set confirmed species to "Test bird", '
        'add species keyword "Test bird" to 3 burst frames, then close this burst.',
    )


def test_classic_pipeline_review_single_photo_opens_review_modal(live_server, page):
    image_body = base64.b64decode(_PNG_1X1)
    results = {
        "photos": [
            {"id": 1, "filename": "solo.jpg", "label": "REVIEW", "quality_composite": 0.5, "subject_tenengrad": 10},
        ],
        "encounters": [
            {
                "photo_ids": [1],
                "photo_count": 1,
                "burst_count": 1,
                "species": ["Test bird"],
                "bursts": [{"photo_ids": [1]}],
            }
        ],
        "summary": {
            "total_photos": 1,
            "encounter_count": 1,
            "burst_count": 1,
            "keep_count": 0,
            "review_count": 1,
            "reject_count": 0,
        },
    }
    page.route(
        "**/api/pipeline/page-init*",
        lambda route: route.fulfill(
            json={
                "results": results,
                "workspace_overrides": {},
                "review_readiness": {"state": "ready", "total_photos": 1},
            }
        ),
    )
    page.route(
        "**/api/pipeline/group/state",
        lambda route: route.fulfill(
            json={
                "photos": {"1": {"flag": "none", "has_species_keyword": False}},
                "species_kid": None,
            }
        ),
    )
    page.route("**/thumbnails/*.jpg", lambda route: route.fulfill(body=image_body, content_type="image/png"))
    page.route("**/photos/*/preview?*", lambda route: route.fulfill(body=image_body, content_type="image/png"))
    page.route("**/photos/*/original*", lambda route: route.fulfill(body=image_body, content_type="image/png"))

    page.goto(f"{live_server['url']}/pipeline/review")
    page.locator(".photo-card img").click()
    expect(page.locator("#inspectOverlay")).not_to_have_class(re.compile(r"\bopen\b"))
    expect(page.locator("#grmOverlay")).to_have_class(re.compile(r"\bopen\b"))
    expect(page.locator("#grmTitle")).to_have_text("Review Photo")
    expect(page.locator("#grmOverlay .grm-card[data-photo-id]")).to_have_count(1)
    expect(page.locator("#grmResSlider")).to_be_visible()
    expect(page.locator("#grmLoupeZoomSlider")).to_be_visible()
    expect(page.locator("#grmRemoveBtn")).to_be_hidden()

    page.keyboard.press("Backspace")
    expect(page.locator("#grmOverlay .grm-card[data-photo-id]")).to_have_count(1)
    expect(page.locator("#grmCount")).to_have_text("0 picks, 0 rejects, 1 unsorted")

    page.keyboard.press("x")
    expect(page.locator("#grmCount")).to_have_text("0 picks, 1 rejects, 0 unsorted")
    # "Test bird" is an unconfirmed prediction here, so "Confirm species" is
    # pre-checked regardless of the cull state — the species gets set and the
    # frame tagged.
    expect(page.locator("#grmConfirmSpeciesChk")).to_be_checked()
    expect(page.locator("#grmApplyBtn")).to_have_text("Reject 1 · Set species · Tag 1 as Test bird & Close")

    page.keyboard.press("p")
    expect(page.locator("#grmCount")).to_have_text("1 picks, 0 rejects, 0 unsorted")
    # Picking the photo pre-checks both "Confirm species" (unconfirmed
    # prediction) and "Apply flags" (a pending pick), so the species is
    # confirmed/tagged on apply — the regression this guards against.
    expect(page.locator("#grmConfirmSpeciesChk")).to_be_checked()
    expect(page.locator("#grmApplyFlagsChk")).to_be_checked()
    expect(page.locator("#grmApplyBtn")).to_have_text("Flag 1 · Set species · Tag 1 as Test bird & Close")


def test_classic_pipeline_review_group_shortcuts_do_not_flag_prior_single_photo(live_server, page):
    image_body = base64.b64decode(_PNG_1X1)
    results = {
        "photos": [
            {"id": 1, "filename": "solo.jpg", "label": "REVIEW", "quality_composite": 0.5, "subject_tenengrad": 10},
            {"id": 2, "filename": "burst-a.jpg", "label": "REVIEW", "quality_composite": 0.3, "subject_tenengrad": 10},
            {"id": 3, "filename": "burst-b.jpg", "label": "REVIEW", "quality_composite": 0.6, "subject_tenengrad": 20},
        ],
        "encounters": [
            {
                "photo_ids": [1, 2, 3],
                "photo_count": 3,
                "burst_count": 2,
                "species": ["Test bird"],
                "bursts": [{"photo_ids": [1]}, {"photo_ids": [2, 3]}],
            }
        ],
        "summary": {
            "total_photos": 3,
            "encounter_count": 1,
            "burst_count": 2,
            "keep_count": 0,
            "review_count": 3,
            "reject_count": 0,
        },
    }
    stale_flag_payloads = []

    def stale_flag_route(route):
        stale_flag_payloads.append(route.request.post_data_json)
        route.fulfill(json={"ok": True})

    page.route(
        "**/api/pipeline/page-init*",
        lambda route: route.fulfill(
            json={
                "results": results,
                "workspace_overrides": {},
                "review_readiness": {"state": "ready", "total_photos": 3},
            }
        ),
    )
    page.route(
        "**/api/pipeline/group/state",
        lambda route: route.fulfill(
            json={
                "photos": {
                    "1": {"flag": "none", "has_species_keyword": False},
                    "2": {"flag": "none", "has_species_keyword": False},
                    "3": {"flag": "none", "has_species_keyword": False},
                },
                "species_kid": None,
            }
        ),
    )
    page.route("**/api/photos/1/flag", stale_flag_route)
    page.route("**/thumbnails/*.jpg", lambda route: route.fulfill(body=image_body, content_type="image/png"))
    page.route("**/photos/*/preview?*", lambda route: route.fulfill(body=image_body, content_type="image/png"))
    page.route("**/photos/*/original*", lambda route: route.fulfill(body=image_body, content_type="image/png"))

    page.goto(f"{live_server['url']}/pipeline/review")
    page.locator(".photo-card[data-photo-id='1'] img").click()
    expect(page.locator("#inspectOverlay")).not_to_have_class(re.compile(r"\bopen\b"))
    expect(page.locator("#grmOverlay")).to_have_class(re.compile(r"\bopen\b"))
    expect(page.locator("#grmTitle")).to_have_text("Review Photo")
    expect(page.locator("#grmOverlay .grm-card[data-photo-id]")).to_have_count(1)

    page.locator("#grmOverlay .grm-close").click()
    expect(page.locator("#grmOverlay")).not_to_have_class(re.compile(r"\bopen\b"))
    page.locator(".photo-card[data-photo-id='2'] img").click()
    expect(page.locator("#grmOverlay")).to_have_class(re.compile(r"\bopen\b"))
    expect(page.locator("#grmTitle")).to_have_text("Review Burst Group")
    expect(page.locator("#grmOverlay .grm-card[data-photo-id]")).to_have_count(2)

    page.keyboard.press("x")
    expect(page.locator("#grmCount")).to_have_text("0 picks, 1 rejects, 1 unsorted")
    page.wait_for_timeout(200)
    assert stale_flag_payloads == []


def test_classic_pipeline_review_group_reject_shortcut_applies_to_multiselection(live_server, page):
    image_body = base64.b64decode(_PNG_1X1)
    results = {
        "photos": [
            {"id": 1, "filename": "burst-a.jpg", "label": "REVIEW", "quality_composite": 0.3, "subject_tenengrad": 10},
            {"id": 2, "filename": "burst-b.jpg", "label": "REVIEW", "quality_composite": 0.6, "subject_tenengrad": 20},
            {"id": 3, "filename": "burst-c.jpg", "label": "REVIEW", "quality_composite": 0.9, "subject_tenengrad": 30},
        ],
        "encounters": [
            {
                "photo_ids": [1, 2, 3],
                "photo_count": 3,
                "burst_count": 1,
                "species": ["Test bird"],
                "bursts": [{"photo_ids": [1, 2, 3]}],
            }
        ],
        "summary": {
            "total_photos": 3,
            "encounter_count": 1,
            "burst_count": 1,
            "keep_count": 0,
            "review_count": 3,
            "reject_count": 0,
        },
    }

    page.route(
        "**/api/pipeline/page-init*",
        lambda route: route.fulfill(
            json={
                "results": results,
                "workspace_overrides": {},
                "review_readiness": {"state": "ready", "total_photos": 3},
            }
        ),
    )
    page.route(
        "**/api/pipeline/group/state",
        lambda route: route.fulfill(
            json={
                "photos": {
                    "1": {"flag": "none", "has_species_keyword": False},
                    "2": {"flag": "none", "has_species_keyword": False},
                    "3": {"flag": "none", "has_species_keyword": False},
                },
                "species_kid": None,
            }
        ),
    )
    page.route("**/thumbnails/*.jpg", lambda route: route.fulfill(body=image_body, content_type="image/png"))
    page.route("**/photos/*/preview?*", lambda route: route.fulfill(body=image_body, content_type="image/png"))
    page.route("**/photos/*/original*", lambda route: route.fulfill(body=image_body, content_type="image/png"))

    page.goto(f"{live_server['url']}/pipeline/review")
    page.locator(".photo-card[data-photo-id='1'] img").click()
    expect(page.locator("#grmOverlay")).to_have_class(re.compile(r"\bopen\b"))
    expect(page.locator("#grmTitle")).to_have_text("Review Burst Group")
    expect(page.locator("#grmApplyBtn")).to_be_enabled()

    page.evaluate(
        """() => {
          pageModules.groupSession.grmState.picks.clear();
          pageModules.groupSession.grmState.rejects.clear();
          pageModules.groupSession.grmState.selected = null;
          pageModules.groupSession.grmState.selectedIds.clear();
          pageModules.groupSession.grmState.selectionAnchor = null;
          pageModules.groupRender.renderGroupModal();
        }"""
    )

    page.locator('#grmOverlay .grm-card[data-photo-id="1"]').click()
    page.locator('#grmOverlay .grm-card[data-photo-id="2"]').click(modifiers=["Meta"])
    page.keyboard.press("x")

    expect(page.locator("#grmCount")).to_have_text("0 picks, 2 rejects, 1 unsorted")
    state = page.evaluate(
        """() => ({
          rejects: Array.from(pageModules.groupSession.grmState.rejects).sort(),
          picks: Array.from(pageModules.groupSession.grmState.picks).sort(),
          selected: Array.from(pageModules.groupSession.grmState.selectedIds).sort(),
          touched: Array.from(pageModules.groupSession.grmState.touched || []).sort(),
        })"""
    )
    assert state["rejects"] == [1, 2]
    assert not set(state["picks"]).intersection({1, 2})
    assert state["selected"] == [1, 2]
    assert state["touched"] == [1, 2]


def test_rapid_review_apply_tags_all_burst_frames_via_encounters_species(live_server, page):
    # A multi-frame burst where only ONE frame is a pick. Species tagging must
    # cover EVERY frame (matching the pipeline decision / the grid), so the
    # /api/encounters/species request body must carry all burst photo_ids — not
    # just the pick — plus the burst's index.
    species_payloads = []
    results = {
        "photos": [
            {"id": 1, "filename": "a.jpg", "label": "REVIEW", "flag": "none"},
            {"id": 2, "filename": "b.jpg", "label": "REVIEW", "flag": "none"},
            {"id": 3, "filename": "c.jpg", "label": "REVIEW", "flag": "none"},
        ],
        "encounters": [
            {
                "photo_ids": [1, 2, 3],
                "photo_count": 3,
                "burst_count": 1,
                "species": ["Test bird"],
                "bursts": [{"photo_ids": [1, 2, 3]}],
            }
        ],
        "summary": {"keep_count": 0, "review_count": 3, "reject_count": 0},
    }
    _mock_pipeline_rapid_review(
        page,
        results=results,
        apply_photos={
            "1": {"flag": "flagged", "has_species_keyword": False},
            "2": {"flag": "none", "has_species_keyword": False},
            "3": {"flag": "none", "has_species_keyword": False},
        },
        species_payloads=species_payloads,
    )

    _goto_rapid_review(page, live_server)
    expect(page.locator("#applyBtn")).to_be_enabled()
    # Pick only the first frame; the other two stay unsorted.
    page.keyboard.press("p")

    with page.expect_response("**/api/encounters/species"):
        page.locator("#applyBtn").click()

    assert species_payloads, "expected /api/encounters/species to fire"
    body = species_payloads[-1]
    assert body["species"] == "Test bird"
    assert body["burst_index"] == 0
    # ALL burst frames, not just the single pick.
    assert sorted(body["photo_ids"]) == [1, 2, 3]


def test_rapid_review_cull_only_on_confirmed_burst_skips_species_post(live_server, page):
    # A burst ALREADY confirmed as "Test bird" (encounter species_confirmed +
    # burst override confirmed, photos carrying the keyword). Applying ONLY a
    # cull change (reject a frame) with the species field still = "Test bird"
    # must NOT post to /api/encounters/species: re-posting an unchanged species
    # would record a no-op keyword_add edit per frame whose undo strips the
    # existing species keywords. Flags must still apply + save.
    species_payloads = []
    save_payloads = []
    results = {
        "photos": [
            {"id": 1, "filename": "a.jpg", "label": "KEEP", "flag": "flagged", "confirmed_species": "Test bird"},
            {"id": 2, "filename": "b.jpg", "label": "REVIEW", "flag": "none", "confirmed_species": "Test bird"},
            {"id": 3, "filename": "c.jpg", "label": "REVIEW", "flag": "none", "confirmed_species": "Test bird"},
        ],
        "encounters": [
            {
                "photo_ids": [1, 2, 3],
                "photo_count": 3,
                "burst_count": 1,
                "species": ["Test bird"],
                "species_confirmed": True,
                "confirmed_species": "Test bird",
                "bursts": [
                    {
                        "photo_ids": [1, 2, 3],
                        "species_override": {"species": "Test bird", "confirmed": True},
                    }
                ],
            }
        ],
        "summary": {"keep_count": 1, "review_count": 2, "reject_count": 0},
    }
    _mock_pipeline_rapid_review(
        page,
        results=results,
        apply_photos={
            "1": {"flag": "rejected", "has_species_keyword": True},
            "2": {"flag": "none", "has_species_keyword": True},
            "3": {"flag": "none", "has_species_keyword": True},
        },
        state_photos={
            "1": {"flag": "flagged", "has_species_keyword": True},
            "2": {"flag": "none", "has_species_keyword": True},
            "3": {"flag": "none", "has_species_keyword": True},
        },
        species_payloads=species_payloads,
        save_payloads=save_payloads,
    )

    # Deep-link forces the "all" queue so a fully-confirmed burst is reviewable.
    _goto_rapid_review(page, live_server, "?enc=0&burst=0")
    expect(page.locator("#applyBtn")).to_have_text("No changes to save")
    expect(page.locator("#filename")).to_have_text("a.jpg")
    # Species field already reflects the confirmed species; do NOT change it.
    expect(page.locator("#speciesInput")).to_have_value("Test bird")
    # Reject the current frame — a cull-only change.
    page.keyboard.press("x")
    expect(page.locator("#rejectCount")).to_have_text("1")

    with (
        page.expect_request("**/api/pipeline/group/apply") as apply_req,
        page.expect_response("**/api/pipeline/save-cache"),
    ):
        page.locator("#applyBtn").click()

    # No species post: re-confirming the unchanged species would be a destructive
    # no-op keyword_add.
    assert species_payloads == [], "cull-only on a confirmed burst must not re-post species"
    # Flags still applied via /group/apply (a reject was submitted) and persisted.
    apply_body = apply_req.value.post_data_json
    assert apply_body["rejects"], "expected a reject to be submitted to /group/apply"
    assert save_payloads, "expected save-cache to fire"


def test_rapid_review_confirmed_burst_with_untagged_frame_posts_species(live_server, page):
    # A burst confirmed as "Test bird" but where /group/state reports one frame
    # STILL MISSING the species keyword (e.g. legacy data that only tagged
    # picks). The species field is unchanged ("Test bird"), so the confirmed
    # species does NOT change — but rapidComputeApplyDiff advertises "Tag N", and
    # /api/pipeline/group/apply is flags-only, so the missing keyword would never
    # be written unless we still POST /api/encounters/species. The gate must fire
    # on outstanding tag work, not only on a confirmed-species change. (Regression
    # for the no-tag-on-already-confirmed-but-untagged-frame gap.)
    species_payloads = []
    save_payloads = []
    results = {
        "photos": [
            {"id": 1, "filename": "a.jpg", "label": "KEEP", "flag": "flagged", "confirmed_species": "Test bird"},
            {"id": 2, "filename": "b.jpg", "label": "REVIEW", "flag": "none", "confirmed_species": "Test bird"},
            {"id": 3, "filename": "c.jpg", "label": "REVIEW", "flag": "none", "confirmed_species": "Test bird"},
        ],
        "encounters": [
            {
                "photo_ids": [1, 2, 3],
                "photo_count": 3,
                "burst_count": 1,
                "species": ["Test bird"],
                "species_confirmed": True,
                "confirmed_species": "Test bird",
                "bursts": [
                    {
                        "photo_ids": [1, 2, 3],
                        "species_override": {"species": "Test bird", "confirmed": True},
                    }
                ],
            }
        ],
        "summary": {"keep_count": 1, "review_count": 2, "reject_count": 0},
    }
    _mock_pipeline_rapid_review(
        page,
        results=results,
        apply_photos={
            "1": {"flag": "flagged", "has_species_keyword": True},
            "2": {"flag": "none", "has_species_keyword": True},
            "3": {"flag": "none", "has_species_keyword": True},
        },
        # Frame 3 lacks the species keyword despite the burst being confirmed.
        state_photos={
            "1": {"flag": "flagged", "has_species_keyword": True},
            "2": {"flag": "none", "has_species_keyword": True},
            "3": {"flag": "none", "has_species_keyword": False},
        },
        species_payloads=species_payloads,
        save_payloads=save_payloads,
    )

    # Deep-link the "all" queue so a confirmed burst is reviewable.
    _goto_rapid_review(page, live_server, "?enc=0&burst=0")
    expect(page.locator("#applyBtn")).to_be_enabled()
    # Species field already reflects the confirmed species; leave it unchanged.
    expect(page.locator("#speciesInput")).to_have_value("Test bird")
    # The Apply button must advertise the outstanding tag work (truthfulness).
    expect(page.locator("#applyBtn")).to_contain_text("Tag 1")

    # Apply with NO flag or species change — only the missing keyword to write.
    with page.expect_response("**/api/encounters/species"):
        page.locator("#applyBtn").click()

    # The species post fired despite the species being unchanged, so the missing
    # keyword is written to all burst frames.
    assert species_payloads, "expected /api/encounters/species to fire for outstanding tag work"
    body = species_payloads[-1]
    assert body["species"] == "Test bird"
    assert sorted(body["photo_ids"]) == [1, 2, 3]
    assert body["burst_index"] == 0


def test_rapid_review_first_confirmation_and_replacement_post_species(live_server, page):
    # Converse sanity: an UNCONFIRMED burst (no species_confirmed / no override)
    # with the species field set posts on first confirmation; changing to a
    # DIFFERENT species from the confirmed one also posts (replacement).
    species_payloads = []
    results = {
        "photos": [
            {"id": 1, "filename": "a.jpg", "label": "REVIEW", "flag": "none"},
            {"id": 2, "filename": "b.jpg", "label": "REVIEW", "flag": "none"},
        ],
        "encounters": [
            {
                "photo_ids": [1, 2],
                "photo_count": 2,
                "burst_count": 1,
                "species": ["Test bird"],
                "bursts": [{"photo_ids": [1, 2]}],
            }
        ],
        "summary": {"keep_count": 0, "review_count": 2, "reject_count": 0},
    }
    _mock_pipeline_rapid_review(page, results=results, species_payloads=species_payloads)

    _goto_rapid_review(page, live_server)
    expect(page.locator("#applyBtn")).to_be_enabled()
    # "Test bird" is an unconfirmed prediction (no species_confirmed), so the
    # field pre-fills with it and applying is a first-time confirmation → posts.
    expect(page.locator("#speciesInput")).to_have_value("Test bird")

    with page.expect_response("**/api/encounters/species"):
        page.locator("#applyBtn").click()

    assert species_payloads, "first confirmation of an unconfirmed burst must post"
    assert species_payloads[-1]["species"] == "Test bird"


def test_rapid_review_species_replacement_on_confirmed_burst_posts(live_server, page):
    # A burst confirmed as "Test bird"; changing the field to a DIFFERENT species
    # must post (replacement), unlike the unchanged-species cull-only case.
    species_payloads = []
    results = {
        "photos": [
            {"id": 1, "filename": "a.jpg", "label": "KEEP", "flag": "flagged", "confirmed_species": "Test bird"},
            {"id": 2, "filename": "b.jpg", "label": "REVIEW", "flag": "none", "confirmed_species": "Test bird"},
        ],
        "encounters": [
            {
                "photo_ids": [1, 2],
                "photo_count": 2,
                "burst_count": 1,
                "species": ["Test bird"],
                "species_confirmed": True,
                "confirmed_species": "Test bird",
                "bursts": [
                    {"photo_ids": [1, 2], "species_override": {"species": "Test bird", "confirmed": True}}
                ],
            }
        ],
        "summary": {"keep_count": 1, "review_count": 1, "reject_count": 0},
    }
    _mock_pipeline_rapid_review(
        page,
        results=results,
        state_photos={
            "1": {"flag": "flagged", "has_species_keyword": True},
            "2": {"flag": "none", "has_species_keyword": True},
        },
        species_payloads=species_payloads,
    )

    _goto_rapid_review(page, live_server, "?enc=0&burst=0")
    expect(page.locator("#applyBtn")).to_have_text("No changes to save")
    expect(page.locator("#speciesInput")).to_have_value("Test bird")
    page.locator("#speciesInput").fill("Different bird")

    with page.expect_response("**/api/encounters/species"):
        page.locator("#applyBtn").click()

    assert species_payloads, "species replacement must post"
    assert species_payloads[-1]["species"] == "Different bird"


@pytest.mark.parametrize("apply_button", ["#applyBtn", "#applyNextBtn"])
def test_rapid_review_adopts_detach_restructure_without_clobbering_cache(live_server, page, apply_button):
    # Simulate the server auto-detaching the burst on a species mismatch: the
    # /api/encounters/species response returns a RESTRUCTURED encounters payload
    # (one extra encounter, indices shifted). The client must adopt that exact
    # structure and the subsequent save-cache must persist it — proving there is
    # no stale-index local write that corrupts the encounter the user confirmed.
    save_payloads = []
    results = {
        "photos": [
            {"id": 1, "filename": "a.jpg", "label": "REVIEW", "flag": "none"},
            {"id": 2, "filename": "b.jpg", "label": "REVIEW", "flag": "none"},
        ],
        "encounters": [
            {
                "photo_ids": [1, 2],
                "photo_count": 2,
                "burst_count": 2,
                "species": ["Original bird"],
                "bursts": [{"photo_ids": [1]}, {"photo_ids": [2]}],
            }
        ],
        "summary": {"keep_count": 0, "review_count": 2, "reject_count": 0},
    }
    # The detached burst (photo 1, the confirmed-divergent species) becomes its
    # own new encounter; the original encounter keeps the remaining sibling.
    restructured = {
        "ok": True,
        "encounters": [
            {
                "photo_ids": [2],
                "photo_count": 1,
                "burst_count": 1,
                "species": ["Original bird"],
                "bursts": [{"photo_ids": [2]}],
            },
            {
                "photo_ids": [1],
                "photo_count": 1,
                "burst_count": 1,
                "species": ["Divergent bird"],
                "species_confirmed": True,
                "confirmed_species": "Divergent bird",
                "bursts": [{"photo_ids": [1], "species_override": {"species": "Divergent bird", "confirmed": True}}],
            },
        ],
        "summary": {"keep_count": 0, "review_count": 2, "reject_count": 0},
    }
    _mock_pipeline_rapid_review(
        page,
        results=results,
        apply_photos={"1": {"flag": "none", "has_species_keyword": False}},
        save_payloads=save_payloads,
        species_response=restructured,
    )

    _goto_rapid_review(page, live_server, "?enc=0&burst=0")
    expect(page.locator("#applyBtn")).to_be_enabled()
    expect(page.locator("#filename")).to_have_text("a.jpg")
    # Confirm a species that diverges from the encounter's, triggering detach.
    page.locator("#speciesInput").fill("Divergent bird")

    with page.expect_response("**/api/pipeline/save-cache"):
        page.locator(apply_button).click()

    # The only remaining burst now occupies the original raw index.
    expect(page.locator("#filename")).to_have_text("b.jpg")
    expect(page.locator("#queueCount")).to_contain_text("Needs species: 1 of 2 bursts")

    assert save_payloads, "expected save-cache to fire"
    saved = save_payloads[-1]
    # The client adopted the server's restructured encounters verbatim — the
    # save-cache body must match it exactly (no clobber, no stale-index write).
    assert saved["encounters"] == restructured["encounters"]
    # The detached encounter still carries its server-set confirmation; nothing
    # locally overwrote the (now index-shifted) encounter the user confirmed.
    detached = next(e for e in saved["encounters"] if e["photo_ids"] == [1])
    assert detached["species_confirmed"] is True
    assert detached["confirmed_species"] == "Divergent bird"
    # The sibling that kept the original species was NOT given the divergent one.
    sibling = next(e for e in saved["encounters"] if e["photo_ids"] == [2])
    assert sibling["species"] == ["Original bird"]


# -- Multi-species bursts (issue #1298) --------------------------------------


def _two_species_results():
    return {
        "photos": [
            {"id": 1, "filename": "a.jpg", "label": "REVIEW", "quality_composite": 0.3, "subject_tenengrad": 10,
             "confirmed_species": "American Wigeon",
             "confirmed_species_list": ["American Wigeon", "Green-winged Teal"]},
            {"id": 2, "filename": "b.jpg", "label": "REVIEW", "quality_composite": 0.6, "subject_tenengrad": 20,
             "confirmed_species": "American Wigeon",
             "confirmed_species_list": ["American Wigeon", "Green-winged Teal"]},
            {"id": 3, "filename": "c.jpg", "label": "REVIEW", "quality_composite": 0.9, "subject_tenengrad": 30,
             "confirmed_species": "American Wigeon",
             "confirmed_species_list": ["American Wigeon", "Green-winged Teal"]},
        ],
        "encounters": [
            {
                "photo_ids": [1, 2, 3],
                "photo_count": 3,
                "burst_count": 1,
                "species": ["American Wigeon"],
                "species_confirmed": True,
                "confirmed_species": "American Wigeon",
                "confirmed_species_list": ["American Wigeon", "Green-winged Teal"],
                "bursts": [{
                    "photo_ids": [1, 2, 3],
                    "species_override": {
                        "species": "American Wigeon",
                        "confirmed": True,
                        "species_list": ["American Wigeon", "Green-winged Teal"],
                    },
                }],
            }
        ],
        "summary": {"keep_count": 0, "review_count": 3, "reject_count": 0},
    }


def _two_species_state():
    both = {"American Wigeon": True, "Green-winged Teal": True}
    return {
        "1": {"flag": "none", "has_species_keyword": True, "has_species_keywords": both},
        "2": {"flag": "none", "has_species_keyword": True, "has_species_keywords": both},
        "3": {"flag": "none", "has_species_keyword": True, "has_species_keywords": both},
    }


def test_rapid_review_recovers_applied_decision_without_replaying_writes(live_server, page):
    results = _two_species_results()
    state = _two_species_state()
    species_writes = []
    _mock_pipeline_rapid_review(page, results=results, state_photos=state,
                                apply_photos=state, species_payloads=species_writes)
    writes = []
    reads = []

    def load_results(route):
        reads.append(route.request.url)
        if len(reads) == 2:
            route.fulfill(status=503, json={"error": "temporarily offline"})
        else:
            route.fulfill(json=results)

    def record_write(request):
        if request.url.endswith(("/group/apply", "/save-cache")):
            writes.append(request.url.rsplit("/", 1)[-1])

    page.on("request", record_write)
    page.route("**/api/pipeline/results", load_results)
    page.route("**/api/pipeline/save-cache", lambda route: route.fulfill(
        status=409, json={"error": "The photo groups changed. Reload before saving."}))
    _goto_rapid_review(page, live_server, "?enc=0&burst=0")
    apply = page.locator("#applyBtn")
    expect(apply).to_have_text("No changes to save")
    page.locator(".decision-btn.review").click()
    apply.click()
    retry = page.locator("#burstSubtitle").get_by_role("button", name="Retry")
    expect(retry).to_be_visible()
    expect(apply).to_be_disabled()
    retry.click()
    expect(apply).to_have_text("No changes to save")
    assert len(reads) == 3
    assert writes == ["apply", "save-cache"]
    assert species_writes == []


def test_rapid_review_two_species_burst_prefills_both_and_is_not_queued(live_server, page):
    _mock_pipeline_rapid_review(
        page, results=_two_species_results(), state_photos=_two_species_state(),
    )
    _goto_rapid_review(page, live_server, "?enc=0&burst=0")
    expect(page.locator("#speciesInput")).to_have_value("American Wigeon, Green-winged Teal")
    # Fully confirmed on both subjects: nothing left to tag, no species change.
    expect(page.locator("#applyBtn")).to_have_text("No changes to save")
    expect(page.locator(".reason-chip", has_text="No species")).to_have_count(0)
    expect(page.locator(".reason-chip", has_text="Mixed species")).to_have_count(0)


def _fill_species_and_settle(page, value):
    """Type a species list and wait for the debounced keyword-state refresh,
    so Apply plans against the server's per-species keyword state rather than
    the conservative "everything missing" placeholder."""
    with page.expect_response("**/api/pipeline/group/state"):
        page.locator("#speciesInput").fill(value)
    # The response event fires before the page's .then() handler runs; wait
    # for the snapshot to be adopted so a click can't plan against the
    # pre-refresh placeholder state.
    page.wait_for_function(
        "(v) => pageModules.state.rapid.keywordStateSpecies === v", arg=value,
    )


def test_rapid_review_swapping_one_species_replaces_only_that_species(live_server, page):
    species_payloads = []
    _mock_pipeline_rapid_review(
        page, results=_two_species_results(), state_photos=_two_species_state(),
        species_payloads=species_payloads,
    )
    _goto_rapid_review(page, live_server, "?enc=0&burst=0")
    expect(page.locator("#speciesInput")).to_have_value("American Wigeon, Green-winged Teal")

    _fill_species_and_settle(page, "American Wigeon, Gadwall")
    expect(page.locator("#applyBtn")).to_have_text("Apply: Set species · Tag 3")
    expect(page.locator("#applyBtn")).to_have_attribute(
        "title",
        'Apply will set confirmed species to "American Wigeon, Gadwall", '
        'add species keywords "American Wigeon, Gadwall" to 3 burst frames.',
    )
    with page.expect_response("**/api/pipeline/save-cache"):
        page.locator("#applyBtn").click()

    # One replace, scoped to the dropped species: the wigeon is untouched.
    assert len(species_payloads) == 1, species_payloads
    body = species_payloads[0]
    assert body["species"] == "Gadwall"
    assert body["previous_species"] == "Green-winged Teal"
    assert body["burst_index"] == 0
    assert sorted(body["photo_ids"]) == [1, 2, 3]
    assert "add" not in body and "remove" not in body


def test_rapid_review_adding_a_species_posts_add_mode(live_server, page):
    species_payloads = []
    _mock_pipeline_rapid_review(
        page, results=_two_species_results(), state_photos=_two_species_state(),
        species_payloads=species_payloads,
    )
    _goto_rapid_review(page, live_server, "?enc=0&burst=0")
    expect(page.locator("#speciesInput")).to_have_value("American Wigeon, Green-winged Teal")

    _fill_species_and_settle(page, "American Wigeon, Green-winged Teal, Gadwall")
    expect(page.locator("#applyBtn")).to_have_text("Apply: Set species · Tag 3")
    with page.expect_response("**/api/pipeline/save-cache"):
        page.locator("#applyBtn").click()

    assert len(species_payloads) == 1, species_payloads
    assert species_payloads[0]["species"] == "Gadwall"
    assert species_payloads[0]["add"] is True
    assert "previous_species" not in species_payloads[0]


def test_rapid_review_dropping_a_species_posts_remove_mode(live_server, page):
    species_payloads = []
    _mock_pipeline_rapid_review(
        page, results=_two_species_results(), state_photos=_two_species_state(),
        species_payloads=species_payloads,
    )
    _goto_rapid_review(page, live_server, "?enc=0&burst=0")
    expect(page.locator("#speciesInput")).to_have_value("American Wigeon, Green-winged Teal")

    _fill_species_and_settle(page, "American Wigeon")
    expect(page.locator("#applyBtn")).to_have_text("Apply: Set species")
    expect(page.locator("#applyBtn")).to_have_attribute(
        "title",
        'Apply will set confirmed species to "American Wigeon", '
        'remove species keyword "Green-winged Teal" from every burst frame.',
    )
    with page.expect_response("**/api/pipeline/save-cache"):
        page.locator("#applyBtn").click()

    assert len(species_payloads) == 1, species_payloads
    assert species_payloads[0]["species"] == "Green-winged Teal"
    assert species_payloads[0]["remove"] is True
    assert species_payloads[0]["burst_index"] == 0


def test_rapid_review_clearing_species_field_removes_nothing(live_server, page):
    species_payloads = []
    _mock_pipeline_rapid_review(
        page, results=_two_species_results(), state_photos=_two_species_state(),
        species_payloads=species_payloads,
    )
    _goto_rapid_review(page, live_server, "?enc=0&burst=0")
    expect(page.locator("#speciesInput")).to_have_value("American Wigeon, Green-winged Teal")

    _fill_species_and_settle(page, "")
    expect(page.locator("#applyBtn")).to_have_text("No changes to save")
    expect(page.locator("#applyBtn")).to_be_disabled()
    assert species_payloads == []


def test_rapid_review_species_name_with_comma_round_trips(live_server, page):
    """A stored keyword containing a delimiter is shown quoted and parsed back
    as one name, so an unrelated flag change never rewrites it as two tags."""
    species_payloads = []
    results = _two_species_results()
    name = "Mallard, domestic"
    for p in results["photos"]:
        p["confirmed_species"] = name
        p["confirmed_species_list"] = [name]
    enc = results["encounters"][0]
    enc["confirmed_species"] = name
    enc["confirmed_species_list"] = [name]
    enc["bursts"][0]["species_override"] = {"species": name, "confirmed": True, "species_list": [name]}
    state = {
        str(pid): {"flag": "none", "has_species_keyword": True, "has_species_keywords": {name: True}}
        for pid in (1, 2, 3)
    }
    _mock_pipeline_rapid_review(page, results=results, state_photos=state, species_payloads=species_payloads)
    _goto_rapid_review(page, live_server, "?enc=0&burst=0")
    expect(page.locator("#speciesInput")).to_have_value('"Mallard, domestic"')
    expect(page.locator("#applyBtn")).to_have_text("No changes to save")

    page.keyboard.press("p")
    expect(page.locator("#applyBtn")).to_have_text("Apply: Flag 1")
    with page.expect_response("**/api/pipeline/save-cache"):
        page.locator("#applyBtn").click()
    assert species_payloads == []

    # Typing a second, quoted name alongside pairs cleanly with the first.
    _fill_species_and_settle(page, '"Mallard, domestic", Gadwall')
    expect(page.locator("#applyBtn")).to_have_text("Apply: Set species · Tag 3")
    with page.expect_response("**/api/pipeline/save-cache"):
        page.locator("#applyBtn").click()
    assert [p["species"] for p in species_payloads] == ["Gadwall"]
    assert species_payloads[0]["add"] is True


def test_rapid_review_shrinking_and_swapping_removes_before_replacing(live_server, page):
    """[A, B] → [C] must send the bare remove first so the replace is judged
    against a burst that shares nothing with its encounter and detaches."""
    species_payloads = []
    _mock_pipeline_rapid_review(
        page, results=_two_species_results(), state_photos=_two_species_state(),
        species_payloads=species_payloads,
    )
    _goto_rapid_review(page, live_server, "?enc=0&burst=0")
    expect(page.locator("#speciesInput")).to_have_value("American Wigeon, Green-winged Teal")

    _fill_species_and_settle(page, "Gadwall")
    expect(page.locator("#applyBtn")).to_have_text("Apply: Set species · Tag 3")
    with page.expect_response("**/api/pipeline/save-cache"):
        page.locator("#applyBtn").click()

    assert [(p["species"], p.get("remove"), p.get("previous_species")) for p in species_payloads] == [
        ("Green-winged Teal", True, None),
        ("Gadwall", None, "American Wigeon"),
    ]


def test_rapid_review_non_ascii_case_pair_is_treated_as_distinct(live_server, page):
    """A burst holding two keywords that differ only by non-ASCII case
    (``Éclair`` vs ``éclair``) must diff them as distinct species, matching
    the backend's ASCII-only ``keyword_match_key``. JS ``toLowerCase()`` would
    fold both to one key, so dropping the lowercase one from the field would
    silently omit the ``remove`` from the plan and leave the DB tag attached."""
    species_payloads = []
    results = _two_species_results()
    both = ["Éclair", "éclair"]
    for p in results["photos"]:
        p["confirmed_species"] = both[0]
        p["confirmed_species_list"] = list(both)
    enc = results["encounters"][0]
    enc["confirmed_species"] = both[0]
    enc["confirmed_species_list"] = list(both)
    enc["bursts"][0]["species_override"] = {
        "species": both[0], "confirmed": True, "species_list": list(both),
    }
    keyword_map = {both[0]: True, both[1]: True}
    state = {
        str(pid): {
            "flag": "none", "has_species_keyword": True, "has_species_keywords": dict(keyword_map),
        }
        for pid in (1, 2, 3)
    }
    _mock_pipeline_rapid_review(page, results=results, state_photos=state, species_payloads=species_payloads)
    _goto_rapid_review(page, live_server, "?enc=0&burst=0")
    expect(page.locator("#speciesInput")).to_have_value("Éclair, éclair")

    # Drop the lowercase entry only. The ASCII-only key fold keeps the two
    # names distinct, so the diff produces exactly one remove scoped to the
    # lowercase name — not a silent no-op.
    _fill_species_and_settle(page, "Éclair")
    expect(page.locator("#applyBtn")).to_have_text("Apply: Set species")
    with page.expect_response("**/api/pipeline/save-cache"):
        page.locator("#applyBtn").click()
    assert len(species_payloads) == 1, species_payloads
    body = species_payloads[0]
    assert body["species"] == "éclair"
    assert body.get("remove") is True
    assert "add" not in body
    assert "previous_species" not in body


def test_rapid_review_mirrors_server_normalized_species_onto_cache(live_server, page):
    """The photo cache takes the server's normalized species_list, not the raw
    field text, so a typographic apostrophe never lands in the saved cache."""
    save_payloads = []
    species_payloads = []
    results = _two_species_results()
    _mock_pipeline_rapid_review(
        page, results=results, state_photos=_two_species_state(),
        species_payloads=species_payloads, save_payloads=save_payloads,
        species_response={
            "ok": True,
            "species_list": ["American Wigeon", "Say's Phoebe"],
            "encounters": results["encounters"],
            "summary": results["summary"],
        },
    )
    _goto_rapid_review(page, live_server, "?enc=0&burst=0")
    expect(page.locator("#speciesInput")).to_have_value("American Wigeon, Green-winged Teal")

    _fill_species_and_settle(page, "American Wigeon, Say’s Phoebe")
    with page.expect_response("**/api/pipeline/save-cache"):
        page.locator("#applyBtn").click()

    assert species_payloads[-1]["species"] == "Say’s Phoebe"
    saved = {p["id"]: p for p in save_payloads[-1]["photos"]}
    for pid in (1, 2, 3):
        assert saved[pid]["confirmed_species_list"] == ["American Wigeon", "Say's Phoebe"]
        assert saved[pid]["confirmed_species"] == "American Wigeon"


def test_rapid_review_prefill_ignores_candidate_override_under_confirmed_encounter(live_server, page):
    """A detach-time candidate override (confirmed: false) on a burst whose
    encounter is confirmed must not prefill the field: the burst's species
    is the encounter's, so a flag-only apply sends no species request."""
    species_payloads = []
    results = _two_species_results()
    for p in results["photos"]:
        p["confirmed_species"] = "American Wigeon"
        p["confirmed_species_list"] = ["American Wigeon"]
    enc = results["encounters"][0]
    enc["confirmed_species"] = "American Wigeon"
    enc["confirmed_species_list"] = ["American Wigeon"]
    enc["bursts"][0]["species_override"] = {"species": "Gadwall", "confirmed": False}
    state = {
        str(pid): {"flag": "none", "has_species_keyword": True,
                   "has_species_keywords": {"American Wigeon": True}}
        for pid in (1, 2, 3)
    }
    _mock_pipeline_rapid_review(page, results=results, state_photos=state, species_payloads=species_payloads)
    _goto_rapid_review(page, live_server, "?enc=0&burst=0")
    expect(page.locator("#speciesInput")).to_have_value("American Wigeon")
    expect(page.locator("#applyBtn")).to_have_text("No changes to save")

    page.keyboard.press("p")
    expect(page.locator("#applyBtn")).to_have_text("Apply: Flag 1")
    with page.expect_response("**/api/pipeline/save-cache"):
        page.locator("#applyBtn").click()
    assert species_payloads == []


def test_rapid_review_flag_only_apply_keeps_mixed_frames_second_species(live_server, page):
    """A mixed encounter (one frame [A, B], another [A]) is not uniformly
    confirmed but still records [A] as its list. A flag-only apply must
    treat [A] as the baseline: no species request, and the cached frame
    that also carries B keeps it."""
    species_payloads = []
    save_payloads = []
    results = _two_species_results()
    results["photos"][0]["confirmed_species_list"] = ["American Wigeon", "Green-winged Teal"]
    for p in results["photos"][1:]:
        p["confirmed_species_list"] = ["American Wigeon"]
    enc = results["encounters"][0]
    enc["species_confirmed"] = False
    enc["confirmed_species"] = "American Wigeon"
    enc["confirmed_species_list"] = ["American Wigeon"]
    enc["bursts"][0]["species_override"] = None
    state = {
        str(pid): {"flag": "none", "has_species_keyword": True,
                   "has_species_keywords": {"American Wigeon": True}}
        for pid in (1, 2, 3)
    }
    # /group/apply reports the keyword on every frame so the local mirror
    # branch runs; it must merge, not overwrite, the mixed frame's list.
    apply_photos = {
        "1": {"flag": "flagged", "has_species_keyword": True},
        "2": {"flag": "none", "has_species_keyword": True},
        "3": {"flag": "none", "has_species_keyword": True},
    }
    _mock_pipeline_rapid_review(
        page, results=results, state_photos=state, apply_photos=apply_photos,
        species_payloads=species_payloads, save_payloads=save_payloads,
    )
    _goto_rapid_review(page, live_server, "?enc=0&burst=0")
    expect(page.locator("#speciesInput")).to_have_value("American Wigeon")
    expect(page.locator(".reason-chip", has_text="Mixed species")).to_be_visible()

    page.keyboard.press("p")
    expect(page.locator("#applyBtn")).to_have_text("Apply: Flag 1")
    with page.expect_response("**/api/pipeline/save-cache"):
        page.locator("#applyBtn").click()

    assert species_payloads == []
    saved = {p["id"]: p for p in save_payloads[-1]["photos"]}
    assert saved[1]["confirmed_species_list"] == ["American Wigeon", "Green-winged Teal"]
    assert saved[2]["confirmed_species_list"] == ["American Wigeon"]


def test_rapid_review_partial_species_failure_keeps_applied_changes_and_reports(live_server, page):
    """[A, B] → [C, D] is two replace requests. If the second fails, the first
    stays applied (it was its own server transaction), the cache mirrors the
    server's list from the successful response, and the user is told which
    change did not land instead of the apply silently returning false."""
    species_payloads = []
    save_payloads = []
    results = _two_species_results()
    _mock_pipeline_rapid_review(
        page, results=results, state_photos=_two_species_state(),
        species_payloads=species_payloads, save_payloads=save_payloads,
    )
    calls = {"n": 0}

    def flaky_species(route):
        calls["n"] += 1
        species_payloads.append(route.request.post_data_json)
        if calls["n"] == 1:
            route.fulfill(json={
                "ok": True,
                "species_list": ["Gadwall", "Green-winged Teal"],
                "encounters": results["encounters"],
                "summary": results["summary"],
            })
        else:
            route.fulfill(status=500, json={"error": "boom"})

    page.route("**/api/encounters/species", flaky_species)
    _goto_rapid_review(page, live_server, "?enc=0&burst=0")
    expect(page.locator("#speciesInput")).to_have_value("American Wigeon, Green-winged Teal")

    _fill_species_and_settle(page, "Gadwall, Mallard")
    with page.expect_response("**/api/pipeline/save-cache"):
        page.locator("#applyBtn").click()

    assert [(p["species"], p.get("previous_species")) for p in species_payloads] == [
        ("Gadwall", "American Wigeon"),
        ("Mallard", "Green-winged Teal"),
    ]
    expect(page.locator("#toastContainer [role=\"alert\"]").last).to_contain_text(
        'replacing "Green-winged Teal" with "Mallard"'
    )
    saved = {p["id"]: p for p in save_payloads[-1]["photos"]}
    for pid in (1, 2, 3):
        assert saved[pid]["confirmed_species_list"] == ["Gadwall", "Green-winged Teal"]
    # The server state has been restored and there is nothing left to save.
    expect(page.locator("#applyBtn")).to_have_text("No changes to save")


def test_rapid_review_mixed_burst_edited_baseline_beats_encounter_list(live_server, page):
    """A mixed burst that had B removed carries {confirmed: false,
    species_list: [A]} under an encounter still listing [A, B]. The field
    prefills A only, and a flag-only apply sends no species request."""
    species_payloads = []
    results = _two_species_results()
    results["photos"][0]["confirmed_species_list"] = ["American Wigeon", "Gadwall"]
    for p in results["photos"][1:]:
        p["confirmed_species_list"] = ["American Wigeon"]
    enc = results["encounters"][0]
    enc["species_confirmed"] = False
    enc["confirmed_species_list"] = ["American Wigeon", "Green-winged Teal"]
    enc["bursts"][0]["species_override"] = {
        "species": "American Wigeon", "confirmed": False, "species_list": ["American Wigeon"],
    }
    state = {
        str(pid): {"flag": "none", "has_species_keyword": True,
                   "has_species_keywords": {"American Wigeon": True}}
        for pid in (1, 2, 3)
    }
    _mock_pipeline_rapid_review(page, results=results, state_photos=state, species_payloads=species_payloads)
    _goto_rapid_review(page, live_server, "?enc=0&burst=0")
    expect(page.locator("#speciesInput")).to_have_value("American Wigeon")
    expect(page.locator("#applyBtn")).to_have_text("No changes to save")

    page.keyboard.press("p")
    with page.expect_response("**/api/pipeline/save-cache"):
        page.locator("#applyBtn").click()
    assert species_payloads == []


def test_compare_shows_ranks_without_changing_votes_or_scope(live_server, page):
    _two_rapid_bursts(page)
    requests = []

    def rank(route):
        requests.append(route.request.post_data_json["photo_ids"])
        route.fulfill(json={
            "cards": [
                {"id": 5, "rank": 1, "filename": "bird5.jpg", "focus_basis": "eye", "focus": 0.82,
                 "focus_evidence": {"measurement": 251.34, "cohort_size": 2}, "reasons": ["Strong detail"]},
                {"id": 2, "rank": 2, "filename": "bird2.jpg", "focus": 0.5},
            ],
            "keep_review_message": "Provisional rankings",
        })

    page.route("**/api/photos/best-batch", rank)
    _goto_rapid_review(page, live_server)
    page.get_by_role("button", name="Keep frame 2").click()
    page.get_by_role("button", name="Keep frame 5").click()
    page.locator("#grmShortlist").click()
    assert not requests
    page.locator("#grmRank").click()
    rows = page.locator("#grmRankRows button")
    expect(rows).to_have_count(2)
    assert requests == [[2, 5]]
    expect(page.locator("#grmRankStatus")).to_have_text("2 of 2 frames")
    expect(rows.first).to_contain_text("Relative eye focus 82/100")
    expect(rows.first).to_contain_text("251.34")
    expect(rows.first).to_contain_text("Strong detail")
    expect(page.locator("#grmRankSubjects")).to_have_attribute("href", "/best-batch?photo_id=2#photos=2,5")
    rows.last.click()
    expect(page.locator("#filename")).to_have_text("bird2.jpg")
    expect(page.locator("#pickCount")).to_have_text("2")
    page.locator("#grmShortlist").click()
    expect(page.locator("#grmRanking")).to_be_hidden()
    expect(rows).to_have_count(0)
    expect(page.locator("#grmCandidates .grm-card:visible")).to_have_count(6)


def test_review_navigation_prompts_before_leaving_a_staged_burst(live_server, page):
    _two_rapid_bursts(page)
    _goto_rapid_review(page, live_server)
    expect(page.locator("#applyBtn")).to_be_enabled()
    page.keyboard.press("p")
    page.locator(".review-navigation a[href='/cull']").click()
    page.locator('[data-queue-choice="stay"]').click()
    expect(page.locator("#pickCount")).to_have_text("1")
    page.locator(".misses-queue").click()
    page.locator('[data-queue-choice="discard"]').click()
    expect(page).to_have_url(live_server["url"] + "/misses")


def test_rank_detail_uses_the_current_batch_and_protects_desktop_edits(live_server, page):
    _two_rapid_bursts(page)
    posted = []

    def batch(route):
        ids = route.request.post_data_json["photo_ids"]
        posted.append(ids)
        cards = [{"id": pid, "filename": f"frame{pid}.jpg", "rank": i, "role": "review"}
                 for i, pid in enumerate(ids, 1)]
        route.fulfill(json={"photo_ids": ids, "cards": cards, "count": len(ids), "ranked_candidate_id": ids[0]})

    page.route("**/api/photos/best-batch", batch)
    _goto_rapid_review(page, live_server)
    expect(page.locator("#grmRank")).to_be_enabled()
    page.locator("#grmRank").click()
    expect(page.locator("#grmRankRows button")).to_have_count(6)
    page.evaluate("""() => {
        sessionStorage.setItem('vireo.bestBatchIds', '[1,99]');
        window.isVireoDesktop = () => true;
    }""")
    page.get_by_role("button", name="Keep frame 2").click()
    page.locator("#grmRankSubjects").click()
    expect(page.get_by_text("Apply or discard your decisions before leaving Review queues")).to_be_visible()
    expect(page.locator("#pickCount")).to_have_text("1")
    page.locator(".notification-toast").get_by_role("button", name="Dismiss").click()
    page.locator("#undoBtn").click()
    page.locator("#grmRankSubjects").click()
    expect(page.locator("#bestContent")).to_be_visible()
    assert posted == [list(range(1, 7))] * 2
