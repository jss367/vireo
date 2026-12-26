"""The Dashboard and Life List operate inside the current Library view."""

from playwright.sync_api import expect

from .test_life_list_explorer import _seed_hummingbird_tree


def test_library_checklist_download_and_explorer(live_server, page):
    _seed_hummingbird_tree(live_server["db"])
    page.set_default_timeout(5000)
    page.goto(live_server["url"] + "/library?tool=life-list")
    tools = page.locator("#toolSummary")
    expect(page.locator(".lv-card")).to_have_count(1)
    tools.get_by_label("Species order").select_option("first")
    expect(page.locator(".lv-card strong")).to_have_text("#1 · Ruby-throated Hummingbird")
    tools.get_by_role("button", name="Checklist").click()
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
