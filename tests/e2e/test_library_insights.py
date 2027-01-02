"""The Dashboard and Life List operate inside the current Library view."""

from playwright.sync_api import expect

from .test_life_list_explorer import _seed_hummingbird_tree


def test_bird_name_setting_initializes_both_life_lists(live_server, page):
    url = live_server["url"]
    assert page.request.post(url + "/api/config", data={"bird_names": "ebird"}).ok
    page.goto(url + "/library?tool=life-list")
    expect(page.locator("#toolSummary").get_by_label("Species names")).to_have_value("ebird")
    page.goto(url + "/life-list?classic=1")
    names = page.get_by_label("Bird names")
    expect(names).to_have_value("ebird")
    names.select_option("catalog")
    page.reload()
    expect(names).to_have_value("catalog")


def test_library_checklist_download_and_explorer(live_server, page):
    _seed_hummingbird_tree(live_server["db"])
    page.set_default_timeout(5000)
    page.goto(live_server["url"] + "/library?tool=life-list")
    tools = page.locator("#toolSummary")
    expect(tools.get_by_role("button", name="Checklist")).to_have_attribute("aria-pressed", "true")
    tools.get_by_label("Species order").select_option("first")
    expect(page.locator(".lv-checklist")).to_contain_text("Ruby-throated Hummingbird")
    expect(page.locator(".lv-checklist td").first).to_have_text("1")
    tools.get_by_label("Species names").select_option("scientific")
    expect(page.locator(".lv-checklist button")).to_have_text("Archilochus colubris")
    tools.get_by_role("button", name="Export Life List").click()
    modal = page.locator("#dialogBody")
    modal.get_by_label("Rows").select_option("photos")
    modal.get_by_label("Photos to include").select_option("all")
    with page.expect_download() as download:
        modal.get_by_role("button", name="Download").click()
    csv = download.value.path().read_text()
    assert "hawk1.jpg" in csv and "locations" not in csv
    tools.get_by_role("button", name="Explorer").click()
    expect(page.locator("#explorerSunburstCenter")).to_have_attribute("data-name", "Birds")
    page.locator(".ll-sumchip[data-rank='species']").click()
    expect(page.locator("#rankGrid .ll-sp")).to_have_count(2)
    page.locator("#rankBackBtn").click()
    for label in ("Swifts and Hummingbirds", "Hummingbirds", "Archilochus"):
        page.locator(".ll-card", has_text=label).click()
    page.locator("#explorerBody").get_by_role("button", name="View photos").click()
    expect(page.locator(".lv-card")).to_have_count(1)
    expect(page.locator(".lv-card")).to_contain_text("hawk1.jpg")


def test_dashboard_coverage_and_folder_drill_down(live_server, page):
    page.set_default_timeout(5000)
    page.goto(live_server["url"] + "/library?tool=dashboard")
    results = page.locator("#viewResults")
    expect(results.get_by_role("heading", name="Analysis coverage")).to_be_visible()
    results.get_by_label("Photo breakdown").select_option("flags")
    expect(results.locator(".lv-breakdown")).to_contain_text("Unflagged")
    results.get_by_label("Coverage by folder").select_option("rating")
    folder = results.get_by_role("button", name="Browse park")
    expect(folder.locator("strong")).to_have_text("1")
    folder.click()
    expect(page.locator(".lv-card")).to_have_count(3)
    expect(results).not_to_contain_text("robin1.jpg")


def test_dashboard_attention_counts_offline_gaps_without_a_done_check(live_server, page):
    db = live_server["db"]
    robin = live_server["data"]["photos"][3]
    with db.transaction():
        db.conn.execute("UPDATE folders SET status='missing' WHERE id=?", (live_server["data"]["folders"][1],))
        db.conn.execute("DELETE FROM predictions WHERE detection_id IN (SELECT id FROM detections WHERE photo_id=?)",
                        (robin,))
    page.set_default_timeout(5000)
    page.goto(live_server["url"] + "/library?tool=dashboard")
    cards = page.locator(".lv-attention > div > *")
    # The three reachable photos are classified and the unclassified one is offline.
    classified = cards.filter(has_text="Classification")
    expect(classified).to_have_class("lv-offline-gap")
    expect(classified.locator("strong")).to_have_text("1")
    expect(classified.locator("small")).to_have_text("offline · reconnect the storage")
    expect(page.locator(".lv-attention button", has_text="Classification")).to_have_count(0)
    previews = page.locator(".lv-attention button", has_text="Missing previews")
    expect(previews.locator("strong")).to_have_text("3")
    expect(previews.locator("small")).to_have_text("1920 px · Open Process · plus 2 offline")

    with db.transaction():
        db.conn.execute("UPDATE folders SET status='ok'")
    page.reload()
    expect(page.locator(".lv-attention button", has_text="Classification").locator("strong")).to_have_text("1")
    expect(page.locator(".lv-attention button", has_text="Missing previews").locator("small")).to_have_text(
        "1920 px · Open Process"
    )


def test_dashboard_drills_into_tag_gaps_within_search(live_server, page):
    db = live_server["db"]
    with db.transaction():
        db.conn.execute("UPDATE photos SET thumb_path=id || '.jpg'")
    page.goto(live_server["url"] + "/library?tool=dashboard")
    results = page.locator("#viewResults")
    expect(results.locator(".lv-filmstrip img")).to_have_count(5)
    search = page.locator("#findPhotos")
    search.fill("hawk")
    search.press("Enter")
    expect(results.locator(".lv-filmstrip img")).to_have_count(3)
    expect(page.locator(".vf-search-chip")).to_be_hidden()
    expect(results.get_by_role("button", name="With species ID").locator("strong")).to_have_text("1")
    expect(results.locator(".lv-breakdown")).to_contain_text("Mar 2024")
    results.get_by_role("button", name="hawk1.jpg").click()
    expect(page.locator("#dialogBody")).to_contain_text("hawk1.jpg")
    page.keyboard.press("Escape")
    results.get_by_role("button", name="2 photos missing species identification").click()
    expect(results.locator(".lv-card")).to_have_count(2)
    expect(results).to_contain_text("hawk2.jpg")
    expect(results).to_contain_text("hawk3.jpg")
    expect(search).to_have_value("hawk")
    expect(page.locator(".vf-search-chip")).to_be_visible()
    page.go_back()
    results.get_by_role("button", name="3 photos missing a place tag").click()
    expect(results.locator(".lv-card")).to_have_count(3)
    expect(results).not_to_contain_text("robin")


def test_dashboard_keeps_controls_separate_on_narrow_screens_and_opens_month(live_server, page):
    page.set_viewport_size({"width": 390, "height": 840})
    page.goto(live_server["url"] + "/library?tool=dashboard")
    results = page.locator("#viewResults")
    month = results.locator(".lv-breakdown").get_by_role("button", name="Mar 2024")
    expect(month).to_be_visible()
    expect(month).to_have_css("border-top-width", "0px")
    assert page.locator("main").evaluate("main => main.scrollWidth <= main.clientWidth")
    actions = page.locator("#actionMenu").bounding_box()
    status = page.locator("#coverage").bounding_box()
    assert status["y"] >= actions["y"] + actions["height"]
    month.click()
    expect(results.locator(".lv-card")).to_have_count(3)
    expect(results).not_to_contain_text("robin")
