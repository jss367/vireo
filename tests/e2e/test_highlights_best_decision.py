"""Highlights says why each species' first photo leads.

A species row carries one line under its title: the photo is the top
highlight there (chosen by whom, why), several highlights were never compared,
or nothing is highlighted and Vireo ordered the row. Making a photo the top
highlight from the page settles a tie, and with one folder selected it claims
only that folder.
"""
import re

import pytest
from playwright.sync_api import expect
from services import keyword_tagging
from services.species_choices import choose_best

from e2e.module_pages import expose_page_modules

NAVIGATION_TIMEOUT_MS = 10_000


def _seed_hawks(db, data):
    """Score the three park hawks; returns their ids, best score first."""
    hawk_kid = db.conn.execute(
        "SELECT id FROM keywords WHERE name = ?", ("Red-tailed Hawk",)
    ).fetchone()["id"]
    hawks = data["photos"][:3]
    for i, pid in enumerate(hawks):
        db.conn.execute(
            "UPDATE photos SET quality_score = ? WHERE id = ?", (0.9 - i * 0.1, pid),
        )
        db.conn.execute(
            "INSERT OR IGNORE INTO photo_keywords (photo_id, keyword_id) VALUES (?, ?)",
            (pid, hawk_kid),
        )
    db.conn.commit()
    return hawks


def _goto_highlights(page, base_url):
    page.goto(f"{base_url}/highlights?classic=1", timeout=NAVIGATION_TIMEOUT_MS)
    expose_page_modules(page, "highlights", "highlightsState")


def _hawk_row(page):
    return page.locator("section.bucket").filter(has_text="Red-tailed Hawk")


def test_row_says_vireo_ordered_it_until_someone_chooses(live_server, page):
    db = live_server["db"]
    hawks = _seed_hawks(db, live_server["data"])

    _goto_highlights(page, live_server["url"])

    line = _hawk_row(page).locator(".bucket-decision")
    expect(line).to_have_text(
        "First photo: ranked by Vireo's score; nothing is highlighted here",
        timeout=5000,
    )

    with db.transaction():
        choose_best(db, "Red-tailed Hawk", hawks[2], over=[], source="claude",
                    reason="wings fully spread")
    page.reload()
    expose_page_modules(page, "highlights", "highlightsState")

    expect(_hawk_row(page).locator(".bucket-decision")).to_have_text(
        "Best of all time, chosen by claude (wings fully spread)",
        timeout=5000,
    )
    first = _hawk_row(page).locator(".highlights-card").first
    assert int(first.get_attribute("data-photo-id")) == hawks[2]


def test_reason_opens_a_photo_beyond_the_loaded_page_and_the_winner(live_server, page):
    db = live_server["db"]
    first, _, other = _seed_hawks(db, live_server["data"])
    with db.transaction():
        choose_best(db, "Red-tailed Hawk", first, over=[], source="A & B",
                    reason=f"Sharper <eye> than [photo:{other}].")
    page.route("**/api/highlights?*", lambda route: route.continue_(
        url=re.sub(r"limit_per_bucket=\d+", "limit_per_bucket=1", route.request.url),
    ))
    _goto_highlights(page, live_server["url"])
    row = _hawk_row(page)
    expect(row.locator(".highlights-card")).to_have_count(1)
    line = row.locator(".bucket-decision")
    expect(line).to_contain_text("chosen by A & B (Sharper <eye> than hawk3.jpg.)")
    line.get_by_role("button", name="hawk3.jpg").click()
    expect(page.locator("#lightboxFilename")).to_contain_text("hawk3.jpg")
    page.keyboard.press("ArrowLeft")
    expect(page.locator("#lightboxFilename")).to_contain_text("hawk1.jpg")
    page.keyboard.press("ArrowRight")
    expect(page.locator("#lightboxFilename")).to_contain_text("hawk3.jpg")
    page.keyboard.press("x")
    expect(line).to_contain_text("than another photo.")
    expect(page.locator("#lightboxFilename")).to_contain_text("hawk1.jpg")
    page.locator('[data-lb-action="undo-reject"]').click()
    page.keyboard.press("Escape")
    expect(line.get_by_role("button", name="hawk3.jpg")).to_be_visible()
    expect(row.locator(".highlights-card")).to_have_count(1)


def test_making_a_top_highlight_settles_a_tie_within_the_folder(live_server, page):
    db = live_server["db"]
    hawks = _seed_hawks(db, live_server["data"])
    # Two hawks highlighted on their own, never against each other.
    with db.transaction():
        choose_best(db, "Red-tailed Hawk", hawks[0], over=[])
        choose_best(db, "Red-tailed Hawk", hawks[1], over=[])
    park_id = db.conn.execute(
        "SELECT folder_id FROM photos WHERE id = ?", (hawks[0],)
    ).fetchone()["folder_id"]

    _goto_highlights(page, live_server["url"])
    line = _hawk_row(page).locator(".bucket-decision")
    expect(line).to_contain_text(
        "the newest of 2 highlights here that were never compared", timeout=5000,
    )
    expect(line).to_have_class(re.compile(r"\btie\b"))
    # Several highlights that were never compared is an ordinary state, so the
    # line reads like every other reason and not like a warning.
    assert page.evaluate(
        """() => {
          const row = document.querySelector('.bucket-decision.tie').closest('.bucket');
          const color = (selector) => getComputedStyle(row.querySelector(selector)).color;
          return color('.bucket-decision') === color('.bucket-meta');
        }"""
    )
    first = _hawk_row(page).locator(".highlights-card").first
    assert int(first.get_attribute("data-photo-id")) == hawks[1]

    # The row reads the same before and after the folder loads, and a click on
    # the old rows is refused, so wait for the folder's own rows.
    page.select_option("#folderSelect", str(park_id))
    page.wait_for_function(
        """folder => {
          const {state} = window.pageModules.state;
          return state.loadedHighlightsScope.includes('folder_id=' + folder);
        }""",
        arg=park_id, timeout=5000,
    )
    expect(_hawk_row(page).locator(".bucket-decision")).to_contain_text(
        "never compared", timeout=5000,
    )
    _hawk_row(page).locator(f'.highlights-card[data-photo-id="{hawks[0]}"]').click()
    page.wait_for_function(
        "pid => vireoLightboxSession.requestedPhotoId() === pid", arg=hawks[0], timeout=3000,
    )
    button = page.locator('[data-lb-action="make-top-highlight"]')
    expect(button).to_have_text("Make best in this folder")
    button.click()

    expect(page.locator("#toastContainer")).to_contain_text(
        "Best in this folder set, ahead of 1 other highlight",
        timeout=5000,
    )
    expect(page.locator('[data-lb-action="make-top-highlight"]')).to_have_text(
        "Best in this folder", timeout=5000,
    )
    page.keyboard.press("Escape")
    expect(_hawk_row(page).locator(".bucket-decision")).to_have_text(
        "Best in this folder", timeout=5000,
    )
    first = _hawk_row(page).locator(".highlights-card").first
    assert int(first.get_attribute("data-photo-id")) == hawks[0]
    comparisons = [(c.better, c.worse) for c in db.species_choices.comparisons("Red-tailed Hawk")]
    assert comparisons == [(hawks[0], hawks[1])]

    page.locator("#historyUndoBtn").click()
    expect(line).to_contain_text("never compared")
    expect(first).to_have_attribute("data-photo-id", str(hawks[1]))
    expect(page.locator("#folderSelect")).to_have_value(str(park_id))
    page.locator("#historyRedoBtn").click()
    expect(line).not_to_have_class(re.compile(r"\btie\b"))
    expect(first).to_have_attribute("data-photo-id", str(hawks[0]))
    expect(page.locator("#folderSelect")).to_have_value(str(park_id))


def test_decision_is_below_title_and_metadata(live_server, page):
    _seed_hawks(live_server["db"], live_server["data"])
    page.set_viewport_size({"width": 1440, "height": 900})
    _goto_highlights(page, live_server["url"])
    row = _hawk_row(page)
    expect(row.locator(".bucket-decision")).to_be_visible()
    for width in (1440, 768):
        page.set_viewport_size({"width": width, "height": 900})
        # Measure the same render even if suggestions redraw the row.
        top, title_bottom, meta_bottom = row.evaluate("""row => [
            row.querySelector('.bucket-decision').getBoundingClientRect().top,
            row.querySelector('.bucket-title').getBoundingClientRect().bottom,
            row.querySelector('.bucket-meta').getBoundingClientRect().bottom,
        ]""")
        assert top >= max(title_bottom, meta_bottom)


def test_shared_unscoped_top_highlight_button_is_hidden(live_server, page):
    hawks = _seed_hawks(live_server["db"], live_server["data"])
    _goto_highlights(page, live_server["url"])
    _hawk_row(page).locator(f'.highlights-card[data-photo-id="{hawks[0]}"]').click()
    expect(page.locator('[data-lb-action="make-top-highlight"]')).to_be_visible()
    # Wait for the async photo detail, which creates the shared panel later.
    page.wait_for_function(
        "document.querySelector('#lifeListLightboxPanel .lifelist-lb-row') !== null",
    )
    expect(page.locator("#lifeListLightboxPanel")).to_be_hidden()


def test_rejecting_nonleading_tied_highlight_refreshes_decision(live_server, page):
    db = live_server["db"]
    hawks = _seed_hawks(db, live_server["data"])
    with db.transaction():
        choose_best(db, "Red-tailed Hawk", hawks[0], over=[])
        choose_best(db, "Red-tailed Hawk", hawks[1], over=[])
    _goto_highlights(page, live_server["url"])
    page.select_option("#highlightSelectionFilter", "all")
    row = _hawk_row(page)
    expect(row.locator(".bucket-decision")).to_contain_text("newest of 2")
    row.locator(f'.highlights-card[data-photo-id="{hawks[0]}"]').click()
    page.wait_for_function(
        "pid => vireoLightboxSession.requestedPhotoId() === pid", arg=hawks[0],
    )
    page.keyboard.press("x")
    page.keyboard.press("Escape")
    expect(row.locator(f'.highlights-card[data-photo-id="{hawks[0]}"]')).to_have_count(0)
    expect(row.locator(".bucket-decision.tie")).to_have_count(0)
    assert int(row.locator(".highlights-card").first.get_attribute("data-photo-id")) == hawks[1]


@pytest.mark.parametrize("opening", ["right-click", "keyboard"])
def test_folder_highlights_menu_omits_unscoped_top_highlight(live_server, page, opening):
    db = live_server["db"]
    hawks = _seed_hawks(db, live_server["data"])
    park_id = db.conn.execute(
        "SELECT folder_id FROM photos WHERE id = ?", (hawks[0],)
    ).fetchone()["folder_id"]
    page.route(
        "**/photos/*/full**",
        lambda route: route.fulfill(
            body='<svg xmlns="http://www.w3.org/2000/svg" width="200" height="200"/>',
            content_type="image/svg+xml",
        ),
    )
    _goto_highlights(page, live_server["url"])
    page.select_option("#folderSelect", str(park_id))
    _hawk_row(page).locator(f'.highlights-card[data-photo-id="{hawks[0]}"]').click()
    page.wait_for_function(
        """pid => {
            const photo = window._lbPhotoDataByPhoto?.[String(pid)];
            return photo?.life_list?.length > 0;
        }""", arg=hawks[0],
    )
    image = page.locator("#lightboxImg")
    expect(image).to_be_visible()
    if opening == "right-click":
        image.click(button="right")
    else:
        image.focus()
        page.keyboard.press("Shift+F10")
    menu = page.locator(".vireo-ctx-menu")
    expect(menu).to_be_visible()
    expect(menu.locator(".vireo-ctx-item", has_text="Make best of")).to_have_count(0)
    expect(menu.locator(".vireo-ctx-item", has_text="Add to Highlights")).to_have_count(0)
    expect(menu.locator(".vireo-ctx-item", has_text="Close lightbox")).to_be_visible()
    page.keyboard.press("Escape")
    expect(page.locator('[data-lb-action="make-top-highlight"]')).to_be_visible()


def test_capture_year_and_comparison_queue(live_server, page):
    db = live_server["db"]
    hawks = _seed_hawks(db, live_server["data"])
    with db.transaction():
        db.conn.execute("UPDATE photos SET timestamp = '2025-01-01T00:00:00' WHERE id = ?", (hawks[2],))
        for pid in hawks:
            choose_best(db, "Red-tailed Hawk", pid, over=[])
    page.route("**/photos/*/full**", lambda route: route.fulfill(
        body='<svg xmlns="http://www.w3.org/2000/svg" width="200" height="200"/>',
        content_type="image/svg+xml",
    ))
    _goto_highlights(page, live_server["url"])
    row = _hawk_row(page)
    start = page.locator("#compareFavorites")
    expect(start).to_be_enabled()
    page.select_option("#yearSelect", "2024")
    expect(row.locator(".highlights-card")).to_have_count(2)
    page.reload()
    expect(page.locator("#yearSelect")).to_have_value("2024")
    expect(row.locator(".highlights-card")).to_have_count(2)
    start.click()
    overlay = page.locator("#browseCompareOverlay")
    expect(overlay).to_be_visible()
    expect(overlay.locator(".browse-compare-title")).to_have_text("Red-tailed Hawk")
    expect(page.locator("#chooseB")).to_be_enabled()
    page.locator("#skipSpecies").click()
    expect(overlay).to_be_hidden()
    expect(start).to_be_enabled()
    start.click()
    expect(page.locator("#chooseB")).to_be_enabled()
    winner = page.locator("#browseCompareImgB").get_attribute("data-photo-id")
    page.locator("#chooseB").click()
    expect(overlay).to_be_hidden()
    expect(start).to_be_disabled()
    expect(row.locator(".highlights-card").first).to_have_attribute("data-photo-id", winner)
    page.select_option("#yearSelect", "")
    expect(row.locator(".bucket-decision")).to_contain_text("newest of 2")
    start.click()
    expect(page.locator("#chooseA")).to_be_enabled()
    page.locator("#chooseA").click()
    expect(overlay).to_be_hidden()
    expect(start).to_be_disabled()
    expect(row.locator(".bucket-decision")).to_contain_text("Best of all time")


def test_browse_favorite_only_beats_its_year(live_server, page):
    db = live_server["db"]
    first, second, later = _seed_hawks(db, live_server["data"])
    with db.transaction():
        db.conn.execute("UPDATE photos SET timestamp = '2025-01-01T00:00:00' WHERE id = ?", (later,))
        choose_best(db, "Red-tailed Hawk", second, over=[])
        choose_best(db, "Red-tailed Hawk", later, over=[])
    page.goto(live_server["url"] + "/library")
    page.locator("#inspectOnOpen").evaluate("el => el.click()")
    page.locator(f'.lv-card[data-photo="{first}"]').dblclick()
    page.wait_for_function("id => window._lbPhotoDataByPhoto?.[id]?.life_list?.length", arg=first)
    from e2e.test_lightbox_context_menu import _fire_contextmenu_on_lightbox

    _fire_contextmenu_on_lightbox(page)
    action = page.locator(".vireo-ctx-item", has_text="Make best of 2024 — Red-tailed Hawk")
    with page.expect_response(lambda r: "/api/photo-preferences" in r.url) as saved:
        action.click()
    assert saved.value.json()["over"] == [second]
    _goto_highlights(page, live_server["url"])
    expect(_hawk_row(page).locator(".bucket-decision")).to_contain_text("newest of 2")
    page.select_option("#yearSelect", "2024")
    expect(_hawk_row(page).locator(".bucket-decision")).to_contain_text("Best of 2024")
    expect(_hawk_row(page).locator(".highlights-card").first).to_have_attribute("data-photo-id", str(first))


def test_comparing_three_tied_highlights_advances_one_pair_at_a_time(live_server, page):
    db = live_server["db"]
    hawks = _seed_hawks(db, live_server["data"])
    with db.transaction():
        for pid in hawks:
            choose_best(db, "Red-tailed Hawk", pid, over=[])
    page.route("**/photos/*/full**", lambda route: route.fulfill(
        body='<svg xmlns="http://www.w3.org/2000/svg" width="200" height="200"/>',
        content_type="image/svg+xml",
    ))
    _goto_highlights(page, live_server["url"])
    page.locator("#compareFavorites").click()
    status = page.locator("#browseCompareCount")
    expect(status).to_contain_text("3 tied photos")
    left = page.locator("#browseCompareImgA")
    right = page.locator("#browseCompareImgB")
    first_pair = {int(image.get_attribute("data-photo-id")) for image in [left, right]}
    page.locator("#chooseB").click()
    expect(status).to_contain_text("2 tied photos")
    next_pair = {int(image.get_attribute("data-photo-id")) for image in [left, right]}
    assert first_pair | next_pair == set(hawks)
    assert len(db.species_choices.comparisons("Red-tailed Hawk")) == 1
    page.locator("#chooseA").click()
    expect(page.locator("#browseCompareOverlay")).to_be_hidden()
    expect(page.locator("#compareFavorites")).to_be_disabled()


def test_compare_favorites_shows_the_same_pair_for_each_species(live_server, page):
    db = live_server["db"]
    pair = _seed_hawks(db, live_server["data"])[:2]
    names = {"Great Blue Heron", "Snowy Egret"}
    with db.transaction():
        for name in names:
            keyword = db.keywords.add(name, is_species=True)
            for pid in pair:
                keyword_tagging.tag_photo(db, pid, keyword)
                choose_best(db, name, pid, over=[])
    page.route("**/photos/*/full**", lambda route: route.fulfill(
        body='<svg xmlns="http://www.w3.org/2000/svg" width="200" height="200"/>',
        content_type="image/svg+xml",
    ))
    _goto_highlights(page, live_server["url"])
    page.locator("#compareFavorites").click()
    title = page.locator(".browse-compare-title")
    expect(page.locator("#browseCompareCount")).to_contain_text("2 species left")
    first = title.inner_text()
    assert first in names
    second, = names - {first}
    page.locator("#chooseA").click()
    expect(title).to_have_text(second)
    expect(page.locator("#browseCompareCount")).to_contain_text("1 species left")
    page.locator("#chooseB").click()
    expect(page.locator("#browseCompareOverlay")).to_be_hidden()
    expect(page.locator("#compareFavorites")).to_be_disabled()
    assert db.get_species_representatives(eligible_only=True) == {first: pair[1], second: pair[0]}


def test_review_prepared_alternatives_and_promote_only_on_request(live_server, page):
    hawks = _seed_hawks(live_server["db"], live_server["data"])

    def add_recommendation(route):
        data = route.fetch().json()
        row = next(b for b in data["buckets"] if b["species"] == "Red-tailed Hawk")
        row["preparation"] = {
            "state": "ready", "primary": hawks[1], "inat": hawks[2],
            "photos": [{"id": pid, "filename": f"choice-{pid}.jpg"} for pid in hawks[1:]],
        }
        route.fulfill(json=data)

    page.route("**/api/highlights?*", add_recommendation)
    _goto_highlights(page, live_server["url"])
    row = _hawk_row(page)
    row.get_by_role("button", name="Review photos").click()
    expect(row.locator(".prepared-preview")).to_have_count(2)
    # A redraw while reviewing must keep the alternatives available.
    page.locator("#sortSelect").dispatch_event("change")
    expect(row.locator(".prepared-preview")).to_have_count(2)
    expect(row.locator(".bucket-decision")).to_contain_text("nothing is highlighted")
    promote = row.locator(".prepared-photos").get_by_role("button", name="Make best of all time").last
    pending = []
    page.route("**/api/photo-preferences", lambda route: pending.append(route))
    with page.expect_request("**/api/photo-preferences"):
        promote.click()
    try:
        expect(promote).to_be_disabled()
        page.locator("#sortSelect").dispatch_event("change")
        expect(promote).to_be_disabled()
    finally:
        pending[0].continue_()
    expect(row.locator(".highlights-card").first).to_have_attribute("data-photo-id", str(hawks[2]))
    expect(row.locator(".bucket-decision")).to_contain_text("Best of all time")


def test_review_that_waits_for_a_choice_explains_itself_without_rerunning(live_server, page):
    hawks = _seed_hawks(live_server["db"], live_server["data"])
    problem = "Your pick hawk.jpg did not pass Vireo's photo check: the animal shows too little fine detail."

    def add_review(route):
        data = route.fetch().json()
        row = next(b for b in data["buckets"] if b["species"] == "Red-tailed Hawk")
        row["preparation"] = {"state": "review", "retry": False, "primary": hawks[1], "inat": hawks[1],
                              "problem": problem, "photos": [{"id": hawks[1], "filename": "hawk.jpg"}]}
        route.fulfill(json=data)

    jobs = []
    page.route("**/api/highlights?*", add_review)
    page.route("**/api/jobs/prepare-highlights?*", lambda route: jobs.append(route))
    _goto_highlights(page, live_server["url"])
    row = _hawk_row(page)
    button = row.get_by_role("button", name="Needs review", exact=True)
    expect(button).to_have_attribute("title", problem)
    button.click()
    expect(page.locator("#toastContainer")).to_contain_text(problem)
    expect(row.locator(".prepared-photos")).to_contain_text(problem)
    expect(row.locator(".prepared-preview")).to_have_count(1)
    assert not jobs
