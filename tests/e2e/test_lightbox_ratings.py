"""The lightbox's stars, shortcuts and menu share one displayed photo and write path."""

import pytest
from playwright.sync_api import expect

from e2e.library_requests import inspect_on_open


def _open(page, ids):
    # Review and other grids can supply a list with no rating. The detail
    # response for the first seeded photo supplies its four stars.
    page.evaluate(
        """ids => openLightbox(ids[0], 'hawk1.jpg', ids.map(id => ({id})))""",
        ids,
    )
    return page.get_by_role("group", name="Star rating")


def _expect_rating(group, value):
    expect(group).to_have_attribute("aria-busy", "false")
    expect(group.locator("button.lit")).to_have_count(value)
    selected = group.locator('button[aria-pressed="true"]')
    if value:
        expect(selected).to_have_count(1)
        expect(selected).to_have_accessible_name("1 star" if value == 1 else f"{value} stars")
        expect(selected).to_have_attribute("title", "Clear rating")
    else:
        expect(selected).to_have_count(0)


def test_browse_stars_shortcuts_and_context_menu_share_one_rating(live_server, page):
    inspect_on_open(page)
    page.goto(live_server["url"] + "/library")
    first = page.locator(".lv-card").first
    first.dblclick()
    photo_id = int(first.get_attribute("data-photo"))
    stars = page.get_by_role("group", name="Star rating")
    expect(stars.locator("button")).to_have_count(5)
    _expect_rating(stars, 4)
    writes = []

    def track_write(request):
        if request.method == "POST" and request.url.endswith("/rating"):
            writes.append(request.post_data_json)

    page.on("request", track_write)

    page.keyboard.press("3")
    _expect_rating(stars, 3)
    page.keyboard.press("0")  # zoom to fit
    stars.get_by_role("button", name="3 stars").click()
    _expect_rating(stars, 0)
    page.locator("#lightboxImg").dispatch_event("contextmenu", {"clientX": 200, "clientY": 100})
    page.locator(".vireo-ctx-chip", has_text="5").click()
    _expect_rating(stars, 5)
    assert live_server["db"].photos.get(photo_id)["rating"] == 5
    assert writes == [{"photo_ids": [photo_id], "rating": n, "require_editable": True} for n in (3, 0, 5)]

    assert page.evaluate("doUndo()")
    _expect_rating(stars, 0)
    assert page.evaluate("doRedo()")
    _expect_rating(stars, 5)

    page.evaluate("Object.assign(window._vireoShortcuts.browse, {rate_0: 'q', rate_2: 'j'})")
    page.keyboard.press("2")
    _expect_rating(stars, 5)
    page.keyboard.press("j")
    _expect_rating(stars, 2)
    page.keyboard.press("q")
    _expect_rating(stars, 0)
    assert [write["rating"] for write in writes] == [3, 0, 5, 2, 0]


@pytest.mark.parametrize("path", ["/review", "/misses"])
def test_rating_uses_page_hook_or_shared_writer_and_respects_read_only(live_server, page, path):
    page.goto(live_server["url"] + path)
    photo_id = live_server["data"]["photos"][0]
    stars = _open(page, [photo_id])
    _expect_rating(stars, 4)
    page.evaluate("""() => {
        window.ratings = [];
        const hook = Vireo.pageHook('setReviewRating');
        if (hook) Vireo.registerPageHooks({setReviewRating: (id, value) => {
            ratings.push(['hook', id, value]);
            return hook(id, value);
        }});
        document.addEventListener('photo:metadatachanged', ({detail}) => {
            if (detail.field === 'rating') ratings.push(['shared', detail.photoIds[0], detail.value]);
        });
    }""")
    stars.get_by_role("button", name="1 star", exact=True).click()
    _expect_rating(stars, 1)
    page.evaluate("setLightboxReadOnlyMode(true, 'Outside this folder')")
    expect(stars.locator("button:disabled")).to_have_count(5)
    expect(stars.locator("button").first).to_have_attribute("title", "Outside this folder")
    page.keyboard.press("3")
    page.evaluate("nativeMenuSetRating(2)")
    page.evaluate("setLightboxReadOnlyMode(false)")
    _expect_rating(stars, 1)
    expect(stars.locator("button:enabled")).to_have_count(5)
    page.evaluate("nativeMenuSetRating(5)")
    _expect_rating(stars, 5)
    source = "hook" if path == "/review" else "shared"
    assert page.evaluate("ratings") == [[source, photo_id, 1], [source, photo_id, 5]]
    assert live_server["db"].photos.get(photo_id)["rating"] == 5


def test_slow_initial_detail_cannot_replace_a_confirmed_rating(live_server, page):
    page.goto(live_server["url"] + "/review")
    photo_id = live_server["data"]["photos"][0]
    url = f"{live_server['url']}/api/photos/{photo_id}"
    response = page.request.get(url)
    assert response.json()["rating"] == 4
    held = []
    page.route(url, lambda route: held.append(route), times=1)
    with page.expect_request(url):
        stars = _open(page, [photo_id])
    stars.get_by_role("button", name="2 stars").click()
    _expect_rating(stars, 2)
    held.pop().fulfill(response=response)
    page.wait_for_function("id => !!_lbPhotoDataByPhoto[id]", arg=photo_id)
    _expect_rating(stars, 2)
    assert page.evaluate("id => _lbPhotoDataByPhoto[id].rating", photo_id) == 2


def test_rapid_ratings_restore_the_last_success_when_a_later_save_fails(live_server, page):
    inspect_on_open(page)
    page.goto(live_server["url"] + "/library")
    page.locator(".lv-card").first.dblclick()
    stars = page.get_by_role("group", name="Star rating")
    _expect_rating(stars, 4)
    writes = []

    def rate(route):
        writes.append(route)
        if len(writes) > 1:
            route.fulfill(json={"ok": True, "updated": 0})

    page.route("**/api/batch/rating", rate)
    with page.expect_request("**/api/batch/rating"):
        stars.get_by_role("button", name="2 stars").click()
    page.keyboard.press("5")
    expect(stars.locator("button.lit")).to_have_count(5)
    expect(stars).to_have_attribute("aria-busy", "true")
    assert len(writes) == 1
    writes[0].continue_()
    _expect_rating(stars, 2)
    assert [route.request.post_data_json["rating"] for route in writes] == [2, 5]
    assert live_server["db"].photos.get(live_server["data"]["photos"][0])["rating"] == 2


def test_rating_save_follows_its_photo_across_navigation(live_server, page):
    page.goto(live_server["url"] + "/review")
    first, second = live_server["data"]["photos"][:2]
    stars = _open(page, [first, second])
    _expect_rating(stars, 4)
    held = []
    page.route("**/api/batch/rating", lambda route: held.append(route), times=1)
    with page.expect_request("**/api/batch/rating"):
        stars.get_by_role("button", name="2 stars").click()

    # A programmatic click during the identity handoff must also be blocked.
    page.evaluate("""() => {
        lightboxNav(1);
        document.querySelector('#lightboxRating button').click();
    }""")
    page.wait_for_function("id => vireoLightboxSession.displayedPhotoId() === id", arg=second)
    _expect_rating(stars, 0)
    stars.get_by_role("button", name="5 stars").click()
    _expect_rating(stars, 5)
    held.pop().continue_()
    page.wait_for_function("id => _lightboxPhotoList.find(p => p.id === id).rating === 2", arg=first)
    _expect_rating(stars, 5)
    page.keyboard.press("ArrowLeft")
    _expect_rating(stars, 2)
    assert live_server["db"].photos.get(first)["rating"] == 2
    assert live_server["db"].photos.get(second)["rating"] == 5


def test_undo_supersedes_a_save_still_refreshing_browse(live_server, page):
    inspect_on_open(page)
    page.goto(live_server["url"] + "/library")
    page.locator(".lv-card").first.dblclick()
    stars = page.get_by_role("group", name="Star rating")
    _expect_rating(stars, 4)
    page.wait_for_function("vireoLightboxSession.displayedPhotoId() !== null && !lbState.visualTransitionPending")
    # The history guard ends with the POST. A grid hook can still be
    # refreshing a stack cover while the user undoes the saved rating.
    page.evaluate("""() => {
        const save = (id, rating) => window.safeFetch('/api/batch/rating', {
            method:'POST', headers:{'Content-Type':'application/json'}, body:JSON.stringify({photo_ids:[id],rating})
        });
        Vireo.registerPageHooks({setRatingFor: async (id, rating) => {
            const ok = await save(id, rating);
            await new Promise(resolve => { window.finishRefresh = resolve; });
            return ok;
        }});
        window.savingRating = applyLightboxRating(2);
    }""")
    page.wait_for_function("!!window.finishRefresh")
    assert page.evaluate("doUndo()")
    page.evaluate("() => { finishRefresh(); return savingRating; }")
    _expect_rating(stars, 4)
