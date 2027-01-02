import re

from playwright.sync_api import expect

from e2e.module_pages import import_page_modules


def test_navbar_links_navigate_to_pipeline(live_server, page):
    """Clicking Pipeline in navbar navigates to the pipeline page."""
    url = live_server["url"]
    page.goto(f"{url}/library")
    page.click("[data-testid='nav-pipeline']")
    expect(page).to_have_url(f"{url}/library?tool=process")


def test_navbar_links_navigate_to_import(live_server, page):
    """Clicking Import in navbar navigates to the import page."""
    url = live_server["url"]
    page.goto(f"{url}/library")
    page.click("[data-testid='nav-import']")
    expect(page).to_have_url(f"{url}/import")


def test_navbar_links_navigate_to_jobs(live_server, page):
    """Clicking Jobs in navbar navigates to the jobs page."""
    url = live_server["url"]
    page.goto(f"{url}/library")
    page.click("[data-testid='nav-jobs']")
    expect(page).to_have_url(f"{url}/jobs")


def test_navbar_links_navigate_to_browse(live_server, page):
    """Browse opens the Library, even in a tab that has not opened it yet."""
    url = live_server["url"]
    page.goto(f"{url}/pipeline")
    assert page.evaluate("sessionStorage.getItem('vireo.library.active')") is None
    page.click("[data-testid='nav-browse']")
    expect(page).to_have_url(re.compile(r"/library(\?|$)"))
    expect(page.locator(".lv-card")).to_have_count(5)


def test_editor_browse_nav_focuses_current_photo(live_server, page):
    """Browse navigation from Edit carries the photo being edited."""
    url = live_server["url"]
    photo_id = live_server["data"]["photos"][0]
    next_photo_id = live_server["data"]["photos"][1]

    page.goto(f"{url}/edit/{photo_id}")
    expect(page.locator("#editorFilename")).to_have_text("hawk1.jpg")

    # The editor changes photos in place, so verify the Browse target follows
    # the current photo instead of retaining the route used on first render.
    import_page_modules(page, "photo-editor", ["loading"])
    page.evaluate("photoId => pageModules.loading.loadPhoto(photoId)", next_photo_id)
    expect(page).to_have_url(f"{url}/edit/{next_photo_id}")

    browse_link = page.locator("[data-testid='nav-browse']")
    expect(browse_link).to_have_attribute(
        "href", f"/library?tool=browse&focus={next_photo_id}"
    )
    browse_link.click()

    expect(page).to_have_url(f"{url}/library")
    expect(page.locator(f'.lv-card[data-photo="{next_photo_id}"] > button').first).to_be_focused()


def test_editor_numbered_browse_shortcut_focuses_current_photo(live_server, page):
    """The numbered pinned-tab shortcut preserves the editor photo context."""
    url = live_server["url"]
    photo_id = live_server["data"]["photos"][0]

    page.goto(f"{url}/edit/{photo_id}")
    page.wait_for_selector(".nav-tab[data-nav-id='browse']", timeout=3000)
    browse_number = page.evaluate(
        "() => window._navTabs.getTabs().indexOf('browse') + 1"
    )
    assert 1 <= browse_number <= 9

    page.keyboard.press(f"ControlOrMeta+{browse_number}")

    expect(page).to_have_url(f"{url}/library")
    expect(page.locator(f'.lv-card[data-photo="{photo_id}"] > button').first).to_be_focused()


def test_closing_ephemeral_editor_into_browse_focuses_current_photo(
    live_server, page
):
    """Closing an ephemeral Edit tab preserves context when Browse is adjacent."""
    url = live_server["url"]
    photo_id = live_server["data"]["photos"][0]

    page.goto(f"{url}/edit/{photo_id}")
    page.wait_for_selector(".nav-tab[data-nav-id='edit'].is-ephemeral", timeout=3000)
    page.wait_for_selector(".nav-tab[data-nav-id='browse']", timeout=3000)
    page.evaluate(
        """async () => {
            const tabs = window._navTabs.getTabs();
            const reordered = tabs.filter(id => id !== 'browse');
            reordered.push('browse');
            await window._navTabs.setTabs(reordered);
        }"""
    )
    page.wait_for_function(
        "() => window._navTabs.getTabs().at(-1) === 'browse'"
    )

    page.locator(".nav-tab[data-nav-id='edit'] .nav-tab-close").click()

    expect(page).to_have_url(f"{url}/library")
    expect(page.locator(f'.lv-card[data-photo="{photo_id}"] > button').first).to_be_focused()


def test_numbered_navigation_mode_can_switch_in_settings(live_server, page):
    """Settings persists both modes; tab reordering only affects tab-order mode."""
    url = live_server["url"]
    page.goto(f"{url}/settings")
    page.wait_for_selector('body[data-settings-ready="true"]')
    page.evaluate("""async () => {
        const tabs = window._navTabs.getTabs();
        await window._navTabs.setTabs(['keywords', ...tabs.filter(id => id !== 'keywords')]);
    }""")
    selector = page.locator("#cfgNumberedNavigationMode")
    expect(selector).to_have_value("tab_order")
    selector.select_option("fixed_pages")
    page.wait_for_function("window.vireoNumberedNavigationMode === 'fixed_pages'")
    assert page.request.get(f"{url}/api/config").json()["numbered_navigation_mode"] == "fixed_pages"
    page.keyboard.press("ControlOrMeta+1")
    expect(page).to_have_url(f"{url}/import")
    page.wait_for_function("window.vireoNumberedNavigationMode === 'fixed_pages'")
    page.keyboard.press("ControlOrMeta+7")
    expect(page).to_have_url(f"{url}/jobs")

    page.goto(f"{url}/settings")
    page.wait_for_selector('body[data-settings-ready="true"]')
    expect(selector).to_have_value("fixed_pages")
    selector.select_option("tab_order")
    page.wait_for_function("window.vireoNumberedNavigationMode === 'tab_order'")
    page.keyboard.press("ControlOrMeta+1")
    expect(page).to_have_url(f"{url}/keywords")
    assert page.request.get(f"{url}/api/config").json()["numbered_navigation_mode"] == "tab_order"


def test_navbar_renders_default_tabs_dynamically(live_server, page):
    """The default tabs render as <a class='nav-tab'> dynamically — no
    static linger-page anchors, no '+ Tools' button."""
    url = live_server["url"]
    page.goto(f"{url}/library")
    page.wait_for_selector(".nav-tab[data-nav-id='browse']")
    nav_ids = page.eval_on_selector_all(
        ".navbar .nav-tab",
        "els => els.map(e => e.dataset.navId)"
    )
    assert "browse" in nav_ids
    assert "pipeline" in nav_ids
    assert "review" in nav_ids
    assert nav_ids == [
        "import", "browse", "pipeline", "pipeline_review", "review",
        "jobs", "highlights", "website", "storage", "settings",
    ]
    # No standalone Logs icon (it's now a tab if pinned)
    logs_icons = page.query_selector_all(".nav-icon[href='/logs']")
    assert len(logs_icons) == 0


def test_pinning_a_tab_via_api_makes_it_appear_in_strip(live_server, page):
    url = live_server["url"]
    page.goto(f"{url}/library")
    # Initially no `logs` tab
    assert page.query_selector(".nav-tab[data-nav-id='logs']") is None
    page.evaluate("""async () => {
        await fetch('/api/catalog/tabs/pin',
                    {method:'POST', headers:{'Content-Type':'application/json'},
                     body: JSON.stringify({nav_id:'logs'})});
    }""")
    page.reload()
    page.wait_for_selector(".nav-tab[data-nav-id='logs']", timeout=3000)


def test_unpinning_active_tab_navigates_to_adjacent(live_server, page):
    url = live_server["url"]
    page.goto(f"{url}/cull")
    page.locator(".review-navigation button").click()
    expect(page.locator(".nav-tab[data-nav-id='cull'].active")).to_contain_text("Cull")
    page.click(".nav-tab[data-nav-id='cull'] .nav-tab-close")
    page.wait_for_load_state("networkidle")
    # Navigated to a sibling — anything that isn't /cull
    assert "/cull" not in page.url


def test_bare_navigation_hotkey_underlines_are_not_rendered(live_server, page):
    """Pinned tabs do not advertise bare-key navigation hints by default."""
    url = live_server["url"]
    page.goto(f"{url}/library")
    page.wait_for_selector(".nav-tab[data-nav-id='browse']")
    page.wait_for_load_state("networkidle")
    assert page.query_selector(".nav-tab[data-nav-id='browse'] .hk") is None


def test_tab_close_button_does_not_change_tab_width_on_hover(live_server, page):
    """Hovering a tab in the navbar must not change the tab's bounding box.

    The bounce bug was: hover → close button shows via display change → tab
    grows wider → flex re-layout. With absolute positioning the tab width
    is fixed regardless of hover.
    """
    url = live_server["url"]
    page.set_viewport_size({"width": 1366, "height": 800})
    page.goto(f"{url}/library")
    # Pin a known tab so it's in the strip
    page.evaluate("""async () => {
        await fetch('/api/catalog/tabs/pin',
                    {method:'POST', headers:{'Content-Type':'application/json'},
                     body: JSON.stringify({nav_id:'logs'})});
    }""")
    page.reload()
    page.wait_for_selector(".nav-tab[data-nav-id='logs']")
    tab = page.query_selector(".nav-tab[data-nav-id='logs']")
    box_before = tab.bounding_box()
    # Hover the tab
    page.mouse.move(box_before["x"] + box_before["width"] / 2,
                    box_before["y"] + box_before["height"] / 2)
    page.wait_for_timeout(150)
    box_after = tab.bounding_box()
    assert abs(box_before["width"] - box_after["width"]) < 1.0, \
        f"Tab width changed on hover ({box_before['width']} → {box_after['width']})"
    assert abs(box_before["height"] - box_after["height"]) < 1.0, \
        f"Tab height changed on hover ({box_before['height']} → {box_after['height']})"


def test_cmdk_opens_palette(live_server, page):
    url = live_server["url"]
    page.goto(f"{url}/library")
    # Modal initially hidden
    palette = page.query_selector("#commandPalette")
    assert palette is not None
    assert palette.is_hidden()
    # Cmd+K (mac) or Ctrl+K elsewhere. ControlOrMeta resolves to Meta on
    # macOS and Control on Linux/Windows, matching the app's own
    # `isMac ? e.metaKey : e.ctrlKey` handler — so this passes on the Linux
    # CI runner where a hardcoded "Meta+K" silently does nothing.
    page.keyboard.press("ControlOrMeta+K")
    page.wait_for_selector("#commandPalette:not([hidden])", timeout=2000)
    # Esc closes
    page.keyboard.press("Escape")
    page.wait_for_function(
        "() => document.getElementById('commandPalette').hasAttribute('hidden')",
        timeout=2000,
    )


def test_palette_filters_by_query(live_server, page):
    url = live_server["url"]
    page.goto(f"{url}/library")
    page.keyboard.press("ControlOrMeta+K")
    page.wait_for_selector("#commandPalette:not([hidden])")
    page.fill("#cmdPaletteInput", "dup")
    # Wait for Duplicates row to be the (only/top) result
    page.wait_for_selector(".cmd-palette-result[data-nav-id='duplicates']", timeout=2000)


def test_palette_finds_pages_by_hidden_descriptions(live_server, page):
    page.goto(live_server["url"] + "/library")
    page.keyboard.press("ControlOrMeta+K")
    process = page.locator('.cmd-palette-result[data-nav-id="pipeline"]')
    expect(process).to_contain_text("Process")
    expect(page.locator("#cmdPaletteResults .cmd-palette-detail")).to_have_count(0)
    expect(process.locator(".cmd-palette-result-pinned")).to_be_visible()
    expect(process.locator(".nav-command-keys")).to_be_visible()

    search = page.locator("#cmdPaletteInput")
    search.fill("analyze photos")
    expect(page.locator(".cmd-palette-result.selected")).to_have_attribute("data-nav-id", "pipeline")
    expect(process).not_to_contain_text("Analyze photos")
    page.locator("#cmdPaletteWholeWordBtn").click()
    expect(process).to_be_visible()
    page.locator("#cmdPaletteMatchCaseBtn").click()
    expect(process).to_have_count(0)
    search.fill("Analyze photos")
    expect(process).to_be_visible()


def test_palette_enter_navigates(live_server, page):
    url = live_server["url"]
    page.goto(f"{url}/library")
    page.keyboard.press("ControlOrMeta+K")
    page.fill("#cmdPaletteInput", "dup")
    page.wait_for_selector(".cmd-palette-result[data-nav-id='duplicates'].selected")
    page.keyboard.press("Enter")
    page.wait_for_url(f"{url}/duplicates", timeout=3000)


def test_palette_arrow_keys_change_selection(live_server, page):
    url = live_server["url"]
    page.goto(f"{url}/library")
    page.keyboard.press("ControlOrMeta+K")
    # openCommandPalette refreshes tab state asynchronously before rendering,
    # so wait for the first selected row instead of querying immediately.
    page.wait_for_selector(".cmd-palette-result.selected", timeout=3000)
    first = page.eval_on_selector(".cmd-palette-result.selected", "el => el.dataset.navId")
    page.keyboard.press("ArrowDown")
    page.wait_for_function(
        "prev => {"
        "  const el = document.querySelector('.cmd-palette-result.selected');"
        "  return el && el.dataset.navId !== prev;"
        "}",
        arg=first,
        timeout=3000,
    )
    second = page.eval_on_selector(".cmd-palette-result.selected", "el => el.dataset.navId")
    assert first != second


def test_cmd1_jumps_to_first_pinned_tab(live_server, page):
    url = live_server["url"]
    page.goto(f"{url}/jobs")  # start somewhere not first
    # Wait for the dynamic tab strip to render so window._navTabs is populated.
    page.wait_for_selector(".nav-tab[data-nav-id='import']", timeout=3000)
    page.keyboard.press("ControlOrMeta+1")
    page.wait_for_url(f"{url}/import", timeout=3000)


def test_cmdw_leaves_ephemeral_tab_to_the_host(live_server, page):
    """Vireo leaves window commands alone without changing the tab strip."""
    url = live_server["url"]
    # /keywords is not in default pinned tabs — visiting makes it ephemeral.
    page.goto(f"{url}/keywords")
    page.wait_for_selector(".nav-tab[data-nav-id='keywords'].is-ephemeral", timeout=3000)
    assert page.evaluate("""() => document.dispatchEvent(new KeyboardEvent('keydown',
        {key:'w', ctrlKey:true, bubbles:true, cancelable:true}))""")
    expect(page.locator(".nav-tab[data-nav-id='keywords'].is-ephemeral")).to_be_visible()


def test_ephemeral_tab_pin_button_persists_tab(live_server, page):
    """Clicking the 📌 button on an ephemeral tab pins it (no longer italic,
    survives reload)."""
    url = live_server["url"]
    # /keywords is unpinned by default → renders ephemeral on visit.
    page.goto(f"{url}/keywords")
    page.wait_for_selector(".nav-tab[data-nav-id='keywords'].is-ephemeral", timeout=3000)
    page.locator(".nav-tab.is-ephemeral").scroll_into_view_if_needed()
    page.click("[data-testid='nav-tab-pin-keywords']")
    # After pin, the same tab loses .is-ephemeral and the API persisted it.
    page.wait_for_selector(
        ".nav-tab[data-nav-id='keywords']:not(.is-ephemeral)", timeout=3000
    )
    page.reload()
    page.wait_for_selector(
        ".nav-tab[data-nav-id='keywords']:not(.is-ephemeral)", timeout=3000
    )


def test_map_tab_can_be_pinned_before_leaflet_cdn_finishes(live_server, page):
    """The navbar must initialize without waiting for /map's CDN scripts."""
    url = live_server["url"]

    held_routes = []

    def hold_unpkg(route):
        if route.request.url.endswith(".css"):
            route.fulfill(status=200, content_type="text/css", body="")
            return
        held_routes.append(route)

    page.route("https://unpkg.com/**", hold_unpkg)
    page.goto(f"{url}/map", wait_until="commit")
    page.wait_for_selector(".nav-tab[data-nav-id='map'].is-ephemeral", timeout=3000)
    page.locator(".nav-tab.is-ephemeral").scroll_into_view_if_needed()
    page.click("[data-testid='nav-tab-pin-map']")
    page.wait_for_selector(
        ".nav-tab[data-nav-id='map']:not(.is-ephemeral)", timeout=3000
    )
    assert held_routes, "Expected Leaflet JS to be requested from unpkg.com"

    for route in held_routes:
        route.abort()


def test_review_views_share_tabs_and_can_be_pinned_separately(live_server, page):
    url = live_server["url"]
    # The queue sidebar only exists when a process result is available.
    page.route("**/api/pipeline/results", lambda route: route.fulfill(json={"photos": [], "encounters": []}))
    page.goto(f"{url}/pipeline/review")
    nav = page.locator(".review-navigation")
    review = page.locator(".nav-tab[data-nav-id='pipeline_review'].active")
    expect(review).to_contain_text("Review")
    expect(nav.locator("[aria-current=page]")).to_have_text("By encounter")
    nav.get_by_text("Cull").click()
    expect(nav.locator("[aria-current=page]")).to_have_text("Cull")
    expect(review).to_be_visible()
    nav.get_by_text("Review queues").click()
    expect(nav.locator("[aria-current=page]")).to_have_text("Review queues")
    expect(review).to_be_visible()
    expect(page.locator(".nav-tab.is-ephemeral")).to_have_count(0)
    nav.get_by_text("Pin tab").click()
    pinned = page.locator(".nav-tab[data-nav-id='pipeline_rapid_review'].active")
    expect(pinned).to_be_visible()
    page.reload()
    expect(pinned).to_be_visible()
    expect(nav.get_by_text("Pin tab")).to_be_hidden()
    if page.locator("#queueToggle").is_visible():
        page.locator("#queueToggle").click()
    page.locator(".misses-queue").click()
    expect(nav.locator("[aria-current=location]")).to_have_text("Review queues")
    expect(review).to_be_visible()
    page.locator(".nav-tab[data-nav-id='review']").click()
    expect(nav.locator("[aria-current=page]")).to_have_text("Predictions")
    nav.get_by_text("ID conflicts").click()
    expect(nav.locator("[aria-current=page]")).to_have_text("ID conflicts")
    expect(page.locator(".nav-tab.active")).to_contain_text("Identify")


def test_pinned_navigation_stays_in_order_across_pages(live_server, page):
    url = live_server["url"]
    page.set_viewport_size({"width": 900, "height": 800})
    expected = None
    for path in ["/review", "/cull", "/pipeline/rapid-review", "/dashboard"]:
        page.goto(f"{url}{path}")
        if path == "/review":
            expect(page.locator(".nav-tab.active")).to_have_attribute("data-nav-id", "review")
            expect(page.locator('a[href="/classify"]')).to_have_count(0)
        strip = page.locator("#navTabStrip")
        tabs = strip.locator(".nav-tab:not(.is-ephemeral):visible")
        expect(tabs.filter(has_text="Identify")).to_have_count(1)
        expect(tabs.and_(page.locator('[data-nav-id="highlights"]'))).to_have_count(1)
        order = tabs.evaluate_all("tabs => tabs.map(tab => tab.dataset.navId)")
        if expected is None:
            expected = order
        assert order == expected
        assert strip.evaluate("el => el.scrollWidth > el.clientWidth")
        if path == "/review":
            strip.evaluate("el => { el.scrollLeft = 120; }")
        elif path == "/dashboard":
            # Its unpinned tab follows the pinned ones, so the strip moves just far enough to show it.
            expect(strip.locator(".nav-tab.is-ephemeral.active")).not_to_have_class(re.compile(r"\bis-clipped\b"))
            assert strip.evaluate("el => el.scrollLeft") > 120
        else:
            assert strip.evaluate("el => el.scrollLeft") == 120

    page.locator(".nav-tab.is-ephemeral").scroll_into_view_if_needed()
    page.locator(".nav-tab.is-ephemeral .nav-tab-close").click()
    expect(page.locator(".nav-tab.active")).to_have_attribute("data-nav-id", expected[-1])


def test_a_page_opens_with_its_own_tab_in_view(live_server, page):
    """A narrow window shows the current page's tab when the page opens, in a
    new window and after the strip was left scrolled somewhere else."""
    url = live_server["url"]
    page.set_viewport_size({"width": 900, "height": 800})
    strip = page.locator("#navTabStrip")
    active = strip.locator(".nav-tab.active")
    clipped = re.compile(r"\bis-clipped\b")

    def opens_in_view(path, nav_id):
        page.goto(f"{url}{path}")
        expect(active).to_have_attribute("data-nav-id", nav_id)
        assert strip.evaluate("el => el.scrollWidth > el.clientWidth")
        expect(active).not_to_have_class(clipped)
        assert active.evaluate("""tab => {
          const bounds = tab.parentElement.getBoundingClientRect(), rect = tab.getBoundingClientRect();
          return rect.left >= bounds.left - 1 && rect.right <= bounds.right + 1;
        }"""), path

    # A new window starts with the strip at its first tab, and Settings is the last.
    opens_in_view("/settings", "settings")
    strip.evaluate("el => { el.scrollLeft = 0; }")
    expect(active).to_have_class(clipped)
    opens_in_view("/storage", "storage")
    # The strip now rests at its far end, where the first tab is out of view.
    opens_in_view("/import", "import")

    # The user scrolled this page's tab away, so a later resize leaves it there.
    strip.evaluate("el => { el.scrollLeft = el.scrollWidth; }")
    expect(active).to_have_class(clipped)
    page.set_viewport_size({"width": 880, "height": 800})
    # Resize observers report before the next paint, so two frames cover the strip's refit.
    page.evaluate("() => new Promise(done => requestAnimationFrame(() => requestAnimationFrame(done)))")
    expect(active).to_have_class(clipped)
    assert strip.evaluate("el => el.scrollLeft") > 0


def test_the_active_tab_stays_in_view_after_the_window_widens_and_narrows(live_server, page):
    """Widening the window pulls a strip resting at its end back with it. That
    is not the user scrolling away, so narrowing again still shows the tab."""
    page.set_viewport_size({"width": 900, "height": 800})
    page.goto(f"{live_server['url']}/settings")
    strip = page.locator("#navTabStrip")
    active = strip.locator(".nav-tab.active")
    clipped = re.compile(r"\bis-clipped\b")
    expect(active).to_have_attribute("data-nav-id", "settings")
    expect(active).not_to_have_class(clipped)
    assert strip.evaluate("el => el.scrollLeft >= el.scrollWidth - el.clientWidth - 1")

    two_frames = "() => new Promise(done => requestAnimationFrame(() => requestAnimationFrame(done)))"
    page.set_viewport_size({"width": 1000, "height": 800})
    page.evaluate(two_frames)
    assert strip.evaluate("el => el.scrollWidth > el.clientWidth")
    page.set_viewport_size({"width": 900, "height": 800})
    page.evaluate(two_frames)
    expect(active).not_to_have_class(clipped)
    assert active.evaluate("""tab => {
      const bounds = tab.parentElement.getBoundingClientRect(), rect = tab.getBoundingClientRect();
      return rect.left >= bounds.left - 1 && rect.right <= bounds.right + 1;
    }""")


def test_a_scroll_past_the_active_tab_holds_when_a_tab_grows_in_the_same_frame(live_server, page):
    """The Jobs count can widen its tab in the frame the user scrolls in. The
    strip stays where the user put it and does not snap back to the active tab."""
    page.set_viewport_size({"width": 900, "height": 800})
    page.goto(f"{live_server['url']}/library")
    expect(page.locator("#navPhotoView option:checked")).to_have_count(1)
    strip = page.locator("#navTabStrip")
    active = strip.locator(".nav-tab.active")
    expect(active).to_have_attribute("data-nav-id", "browse")
    expect(active).not_to_have_class(re.compile(r"\bis-clipped\b"))
    assert strip.evaluate("el => el.scrollWidth - el.clientWidth") > 200
    left = page.evaluate("""() => new Promise(resolve => {
      const strip = document.getElementById('navTabStrip');
      strip.scrollLeft = 200;
      strip.lastElementChild.style.paddingRight = '40px';
      requestAnimationFrame(() => requestAnimationFrame(() => resolve(strip.scrollLeft)));
    })""")
    assert left == 200
    expect(active).to_have_class(re.compile(r"\bis-clipped\b"))


def test_only_the_tab_strip_gives_way_in_a_narrow_window(live_server, page):
    """The wordmark stays on one line beside its icon, and a side of the strip
    with tabs scrolled out of view shows whole labels; a mouse wheel
    over the strip scrolls the tabs, not the page."""
    page.set_viewport_size({"width": 900, "height": 800})
    page.goto(f"{live_server['url']}/library")
    strip = page.locator("#navTabStrip")
    strip.locator(".nav-tab").first.wait_for(state="visible", timeout=3000)

    brand = page.locator(".navbar .brand")
    icon = brand.locator("img").bounding_box()
    word = brand.evaluate(
        """el => {
          const range = document.createRange();
          range.selectNodeContents(el.lastChild);
          const box = range.getBoundingClientRect();
          return {top: box.top, bottom: box.bottom, lines: range.getClientRects().length};
        }"""
    )
    assert word["lines"] == 1, word
    assert word["top"] < icon["y"] + icon["height"], (word, icon)
    assert page.locator(".navbar").evaluate("el => el.scrollWidth <= el.clientWidth")
    pages = page.get_by_role("button", name="Pages").bounding_box()
    box = strip.bounding_box()
    assert box["x"] + box["width"] <= pages["x"], (box, pages)

    assert strip.evaluate("el => el.scrollWidth > el.clientWidth")
    expect(strip.locator(".nav-tab").last).to_have_css("opacity", "0")
    page.mouse.move(box["x"] + box["width"] / 2, box["y"] + box["height"] / 2)
    page.mouse.wheel(0, 90)
    page.wait_for_function("document.getElementById('navTabStrip').scrollLeft >= 90")
    assert page.evaluate("window.scrollY") == 0
    expect(strip.locator(".nav-tab").first).to_have_css("opacity", "0")
    strip.evaluate("el => { el.scrollLeft = el.scrollWidth; }")
    expect(strip.locator(".nav-tab").last).to_have_css("opacity", "1")

    # At the right boundary a downward wheel cannot move the strip, so it
    # must fall through to the page instead of being swallowed in place.
    # The opposite holds at the left boundary for an upward wheel.
    def wheel_prevented(delta_y: int) -> bool:
        return strip.evaluate(
            """(el, dy) => {
              const ev = new WheelEvent('wheel', {deltaY: dy, deltaX: 0, bubbles: true, cancelable: true});
              el.dispatchEvent(ev);
              return ev.defaultPrevented;
            }""",
            delta_y,
        )

    assert wheel_prevented(90) is False
    assert wheel_prevented(-90) is True
    strip.evaluate("el => { el.scrollLeft = 0; }")
    assert wheel_prevented(-90) is False
    assert wheel_prevented(90) is True

    # Firefox and some mice report wheel movement in lines or pages, not
    # pixels. A raw delta of 3 then has to produce a meaningful scroll —
    # otherwise the tabs appear stuck and the page cannot scroll either
    # because preventDefault still fires.
    def scroll_from_line_wheel(delta_y: int) -> int:
        return strip.evaluate(
            """(el, dy) => {
              el.scrollLeft = 0;
              const ev = new WheelEvent('wheel', {
                deltaY: dy, deltaX: 0, deltaMode: 1,
                bubbles: true, cancelable: true,
              });
              el.dispatchEvent(ev);
              return el.scrollLeft;
            }""",
            delta_y,
        )

    assert scroll_from_line_wheel(3) == 48
    assert scroll_from_line_wheel(1) == 16

    # Page-mode gestures should scroll by roughly a strip width per notch,
    # not by one pixel per page. The browser clamps the scroll at the end of
    # the strip, which can come before a full strip width.
    client_width, max_scroll = strip.evaluate("el => [el.clientWidth, el.scrollWidth - el.clientWidth]")
    scrolled = strip.evaluate(
        """el => {
          el.scrollLeft = 0;
          const ev = new WheelEvent('wheel', {
            deltaY: 1, deltaX: 0, deltaMode: 2,
            bubbles: true, cancelable: true,
          });
          el.dispatchEvent(ev);
          return el.scrollLeft;
        }"""
    )
    assert scrolled == min(client_width, max_scroll)
    assert scrolled > 16 * 3

    # Wide enough for every tab, both ends appear.
    page.set_viewport_size({"width": 2400, "height": 800})
    expect(strip.locator(".nav-tab.is-clipped")).to_have_count(0)


def test_settings_label_at_the_pages_boundary(live_server, page):
    page.set_viewport_size({"width": 1440, "height": 800})
    page.goto(f"{live_server['url']}/library")
    settings = page.get_by_test_id("nav-settings")
    settings.wait_for()
    # Workspace names and font metrics vary. Place the strip edge halfway
    # through Settings to reproduce the reported layout on every platform.
    settings.evaluate("""tab => {
      const strip = tab.parentElement;
      tab.scrollIntoView({inline: 'end', block: 'nearest'});
      const width = strip.getBoundingClientRect().width - tab.offsetWidth / 2;
      const offset = strip.scrollLeft;
      strip.style.maxWidth = width + 'px';
      strip.scrollLeft = offset;
    }""")
    expect(settings).to_have_css("opacity", "0")
    page.get_by_role("button", name="Pages").click()
    expect(page.locator("#navOverflowMenu").get_by_role("button", name="Settings")).to_be_visible()
    page.keyboard.press("Escape")
    settings.focus()
    expect(settings).to_be_focused()
    expect(settings).to_have_css("opacity", "1")


def test_pages_menu_exposes_destinations(live_server, page):
    url = live_server["url"]
    page.goto(f"{url}/review")
    toggle = page.get_by_role("button", name="Pages")
    toggle.click()
    menu = page.locator("#navOverflowMenu")
    for name in ["Map", "Dashboard", "Folders and history", "Audit", "Duplicates"]:
        expect(menu.get_by_role("button", name=name, exact=True)).to_be_visible()
    page.keyboard.press("Escape")
    expect(toggle).to_be_focused()
    expect(menu).to_be_hidden()
    toggle.click()
    menu.get_by_role("button", name="Duplicates", exact=True).click()
    expect(page).to_have_url(f"{url}/duplicates")


def test_pages_menu_order_and_indicators(live_server, page):
    page.goto(f"{live_server['url']}/review")
    page.get_by_test_id("nav-review").wait_for()
    page.locator("#navOverflowBtn").click()
    menu = page.locator("#navOverflowMenu")
    rows = menu.get_by_role("button")
    labels = rows.evaluate_all("rows => rows.map(row => row.firstChild.textContent)")
    assert labels == sorted(labels, key=str.casefold)
    current = menu.locator('[aria-current="page"]')
    expect(current).to_have_accessible_name("Identify")
    expect(current.locator(".nav-page-pin")).to_be_visible()
    expect(menu.get_by_role("button", name="Audit").locator(".nav-page-pin")).to_have_count(0)
    longest = menu.get_by_role("button", name="Review Photo Locations")
    assert longest.evaluate("""row => {
        const range = document.createRange();
        range.selectNodeContents(row.firstChild);
        return range.getClientRects().length === 1 && row.scrollWidth <= row.clientWidth;
    }""")


def test_pages_menu_search_and_keyboard(live_server, page):
    url = live_server["url"]
    page.goto(f"{url}/library")
    toggle = page.locator("#navOverflowBtn")
    toggle.click()
    search = page.get_by_role("searchbox", name="Search pages")
    expect(search).to_be_focused()
    menu = page.locator("#navOverflowMenu")
    search.fill("zzzzzzzz")
    expect(menu.get_by_role("status")).to_have_text("No pages found")
    search.press("Enter")
    expect(search).to_be_focused()
    search.fill("gps")
    expect(menu.get_by_role("button").first).to_have_accessible_name("Review Photo Locations")
    search.fill("By species")
    expect(menu.get_by_role("button").first).to_have_accessible_name("Cull")
    search.press("Escape")
    expect(toggle).to_be_focused()
    toggle.click()
    expect(search).to_have_value("")
    search.press("ArrowDown")
    expect(menu.get_by_role("button", name="Audit")).to_be_focused()
    page.keyboard.press("ArrowDown")
    expect(menu.get_by_role("button", name="Browse")).to_be_focused()
    page.keyboard.press("ArrowUp")
    page.keyboard.press("Enter")
    expect(page).to_have_url(f"{url}/audit?library_scope=all")


def test_pages_menu_enter_opens_first_search_result(live_server, page):
    url = live_server["url"]
    page.goto(f"{url}/library")
    page.locator("#navOverflowBtn").click()
    search = page.get_by_role("searchbox", name="Search pages")
    search.fill("dup")
    search.press("Enter")
    expect(page).to_have_url(f"{url}/duplicates")


def test_palette_seeded_from_fallback_when_tabs_api_fails(live_server, page):
    """If /api/catalog/tabs fails on initial load, the command palette must
    still open with navigable rows seeded from NAV_ALL_PAGES/NAV_DEFAULT_TABS."""
    url = live_server["url"]
    # Block the tabs endpoint before navigation so the palette IIFE's seed-time
    # fetch is rejected.
    page.route("**/api/catalog/tabs", lambda route: route.abort())
    page.goto(f"{url}/library")
    page.keyboard.press("ControlOrMeta+K")
    page.wait_for_selector("#commandPalette:not([hidden])", timeout=2000)
    # Empty query should render the fallback page list, not an empty palette.
    rows = page.eval_on_selector_all(
        ".cmd-palette-result", "els => els.map(e => e.dataset.navId)"
    )
    assert len(rows) > 0, "palette should fall back to NAV_ALL_PAGES on API failure"
    assert "duplicates" in rows, "expected fallback list to include known pages"


def test_drag_reorder_persists_via_reorder_endpoint(live_server, page):
    url = live_server["url"]
    page.goto(f"{url}/library")
    page.wait_for_selector(".nav-tab[data-nav-id='browse']")
    # Move 'browse' to after 'review' via the public reorder endpoint shape.
    # (We test the JS hook, not raw mouse drag — drag in headless is flaky.)
    page.evaluate("""async () => {
        const tabs = window._navTabs.getTabs();
        const a = tabs.indexOf('browse');
        const b = tabs.indexOf('review');
        if (a < 0 || b < 0) throw new Error('expected default tabs');
        const next = tabs.slice();
        next.splice(a, 1);
        next.splice(b, 0, 'browse');
        await window._navTabs.setTabs(next);
    }""")
    page.wait_for_function("""() => {
        const t = window._navTabs.getTabs();
        return t.indexOf('browse') > t.indexOf('review');
    }""", timeout=3000)


def test_mouse_drag_reorder_commits_when_released_in_tab_strip(live_server, page):
    url = live_server["url"]
    page.set_viewport_size({"width": 1366, "height": 800})
    page.goto(f"{url}/library")
    page.wait_for_selector(".nav-tab[data-nav-id='browse']")
    page.wait_for_selector(".nav-tab[data-nav-id='review']")

    browse = page.locator(".nav-tab[data-nav-id='browse']").bounding_box()
    review = page.locator(".nav-tab[data-nav-id='review']").bounding_box()
    assert browse is not None
    assert review is not None

    page.mouse.move(browse["x"] + browse["width"] / 2, browse["y"] + browse["height"] / 2)
    page.mouse.down()
    page.mouse.move(review["x"] + review["width"] + 12, review["y"] + review["height"] / 2, steps=12)
    page.mouse.up()

    page.wait_for_function("""() => {
        const t = window._navTabs.getTabs();
        return t.indexOf('browse') > t.indexOf('review');
    }""", timeout=3000)


def test_command_palette_prioritizes_tasks_and_exact_page_names(live_server, page):
    page.goto(live_server["url"] + "/library")
    page.keyboard.press("ControlOrMeta+K")
    selected = page.locator(".cmd-palette-result.selected")
    for query, result in {
        "compare": "compare", "compare species predictions": "id_conflicts",
        "export": "export", "video": "videos", "backup": "backups", "sync": "sync",
        "geotag": "location_review", "folders": "library_tools", "classify": "pipeline",
        "Identify": "review", "Review": "pipeline_review", "Review queues": "pipeline_rapid_review",
        "Review by encounter": "pipeline_review", "Life List": "confirmed_life",
        "Cull": "cull", "By species": "cull", "Review by species": "cull",
        "Best Batch": "rank", "Website": "website", "ID Conflicts": "id_conflicts",
        "Jobs": "jobs", "Logs": "logs",
        "history": "show_history", "edits": "show_history", "undo": "show_history",
        "recent actions": "show_history", "Show Edit History": "show_history",
    }.items():
        page.fill("#cmdPaletteInput", query)
        expect(selected).to_have_attribute("data-nav-id", result)
        if query == "compare":
            expect(selected).to_contain_text("Select at least two photos in Browse")
            conflicts = page.locator('[data-nav-id="id_conflicts"].cmd-palette-result')
            expect(conflicts).to_contain_text("ID Conflicts")
            expect(conflicts.locator(".cmd-palette-detail")).to_have_count(0)
        if query == "Show Edit History":
            expect(selected).to_contain_text("Open in the bottom panel")


def _choose_task(page, query):
    page.keyboard.press("ControlOrMeta+K")
    page.fill("#cmdPaletteInput", query)
    page.keyboard.press("Enter")


def test_palette_shows_bottom_panels_in_place(live_server, page):
    url = live_server["url"] + "/library"
    page.goto(url)
    page.locator(".lv-card").first.click()
    selection = page.evaluate("Vireo.pageHook('getActiveSelection')()")
    expect(page.locator("#bpArrow")).to_have_attribute("aria-expanded", "false")
    with page.expect_response("**/api/edit-history?*"):
        _choose_task(page, "history")
    expect(page.locator("#bpHistory")).to_be_visible()

    for query, pane in [("Show Jobs", "bpJobs"), ("Show Logs", "bpLogs"), ("logs panel", "bpLogs")]:
        _choose_task(page, query)
        expect(page.locator("#commandPalette")).to_be_hidden()
        expect(page.locator("#bpArrow")).to_have_attribute("aria-expanded", "true")
        expect(page.locator("#bottomPanel .bp-pane.active")).to_have_id(pane)
    expect(page).to_have_url(url)
    assert page.evaluate("Vireo.pageHook('getActiveSelection')()") == selection


def test_palette_reveals_history_from_the_lightbox(live_server, page):
    url = live_server["url"] + "/library"
    page.add_init_script("localStorage.setItem('vireo.library.inspectOnOpen','true')")
    page.goto(url)
    page.locator(".lv-card").first.dblclick()
    expect(page.locator("#lightboxOverlay")).to_be_visible()
    page.keyboard.press("ControlOrMeta+K")
    page.fill("#cmdPaletteInput", "export")
    expect(page.locator(".cmd-palette-result.selected .cmd-palette-detail")).to_have_text("Export the current photo")
    page.keyboard.press("Escape")
    _choose_task(page, "recent actions")
    expect(page.locator("#lightboxOverlay")).to_be_hidden()
    expect(page.locator("#bottomPanel.open #bpHistory")).to_be_visible()
    expect(page).to_have_url(url)


def test_palette_uses_current_photo_selection(live_server, page):
    page.goto(live_server["url"] + "/library")
    cards = page.locator(".lv-card")
    cards.first.locator("button").first.focus()
    page.keyboard.press("ControlOrMeta+K")
    page.fill("#cmdPaletteInput", "export")
    detail = page.locator(".cmd-palette-result.selected .cmd-palette-detail")
    expect(detail).to_have_text("Preview selected photos or the current view")
    page.keyboard.press("Escape")
    cards.nth(0).click()
    cards.nth(1).click(modifiers=["Shift"])
    _choose_task(page, "compare")
    expect(page.locator("#browseCompareCount")).to_have_text("1-2 of 2")
    page.keyboard.press("Escape")
    page.keyboard.press("ControlOrMeta+K")
    page.fill("#cmdPaletteInput", "export")
    expect(detail).to_have_text("2 selected")
    page.keyboard.press("Enter")
    expect(page.locator("#dialogBody")).to_contain_text("2 photos")
    expect(page.locator("#exportSubmitBtn")).to_have_text("Check export")


def test_palette_opens_specific_tools_without_starting_a_job(live_server, page):
    url = live_server["url"]
    jobs = []
    page.on("request", lambda r: jobs.append(r.url) if r.method == "POST" and "/api/jobs/" in r.url else None)
    page.goto(url + "/dashboard")
    _choose_task(page, "backup")
    expect(page.locator("#catalogBackupsSection")).to_be_in_viewport()
    _choose_task(page, "video")
    expect(page.locator("#videoLibrary")).to_be_visible()
    page.goto(url + "/dashboard")
    _choose_task(page, "sync")
    expect(page.locator("#syncPreviewOverlay")).to_be_visible()
    assert jobs == []


def test_best_batch_direct_visit_explains_how_to_start(live_server, page):
    page.goto(live_server["url"] + "/best-batch")
    expect(page.locator("#bestStatus")).to_contain_text("Rank this burst")
    expect(page.locator("#bestStatus")).to_contain_text("Rank these photos")
    expect(page.locator("#bestSubtitle")).to_contain_text("Rank similar frames")


def test_ranking_and_burst_tasks_keep_the_selected_frames(live_server, page):
    for query in ("Best Batch", "review burst"):
        page.goto(live_server["url"] + "/library")
        cards = page.locator(".lv-card")
        cards.nth(1).click()
        cards.nth(2).click(modifiers=["Shift"])
        ids = page.evaluate("Vireo.pageHook('getActiveSelection')()")
        assert len(ids) == 2
        if query == "Best Batch":
            with page.expect_request("**/api/photos/best-batch") as ranking:
                _choose_task(page, query)
            assert ranking.value.post_data_json["photo_ids"] == ids
        else:
            _choose_task(page, query)
            page.wait_for_url("**/pipeline/review?browse_burst=1")
            expect(page.locator("#analysisSource")).to_have_text("Browse selection")
            expect(page.locator("#grmTitle")).to_have_text("Review Selected Photos")
            expect(page.locator("#grmCount")).to_contain_text("2")


def test_ranking_task_describes_one_seed_and_larger_selections(live_server, page):
    page.goto(live_server["url"] + "/library")
    cards = page.locator(".lv-card")
    cards.first.click()
    for count, action in [(1, "Rank this burst"), (3, "Rank these photos")]:
        if count > 1:
            cards.nth(count - 1).click(modifiers=["Shift"])
            expect(page.locator("#selectionStrip").get_by_role("button", name="Compare")).to_be_enabled()
        page.keyboard.press("ControlOrMeta+K")
        page.fill("#cmdPaletteInput", "Best Batch")
        expect(page.locator('[data-nav-id="rank"].cmd-palette-result')).to_contain_text(action)
        page.keyboard.press("Escape")
