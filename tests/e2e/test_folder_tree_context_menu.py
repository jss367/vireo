"""Library folder actions target the chosen folder without changing the photo set."""

from playwright.sync_api import expect
from services import workspace_folders

from e2e.in_page_dialogs import answer_dialogs
from e2e.test_library_navigation import _library_section


def _menu(live_server, page, name="park"):
    page.goto(live_server["url"] + "/library")
    expect(page.locator(".lv-card")).to_have_count(5)
    section = _library_section(page, "Folders")
    section.get_by_role("button", name="Manage folder " + name, exact=True).click()
    menu = page.locator(".vireo-ctx-menu")
    expect(menu).to_be_visible()
    expect(page.locator(".lv-card")).to_have_count(5)
    return menu


def test_folder_tree_filter_by_folder(live_server, page):
    menu = _menu(live_server, page)
    for label in ["Reveal in", "Copy path", "Move folder on disk…", "Rescan this folder", "Remove from Library…"]:
        expect(menu.get_by_role("menuitem", name=label)).to_be_visible()
    menu.get_by_text("Filter by this folder").click()
    expect(page.locator(".lv-card")).to_have_count(3)
    expect(page.locator("#filterChips")).to_contain_text("park")


def test_folder_tree_move_opens_move_page_with_source_selected(live_server, page):
    fid = live_server["data"]["folders"][1]
    menu = _menu(live_server, page, "yard")
    menu.get_by_text("Move folder on disk…").click()
    page.wait_for_url(f"**/move?folder_id={fid}")


def test_folder_tree_reveal_and_copy_use_the_folder(live_server, page):
    fid = live_server["data"]["folders"][0]
    page.route("**/api/files/reveal", lambda route: route.fulfill(json={"ok": True}))
    menu = _menu(live_server, page)
    with page.expect_request("**/api/files/reveal") as sent:
        menu.get_by_role("menuitem", name="Reveal in").click()
    assert sent.value.post_data_json == {"folder_id": fid}
    page.evaluate("Object.defineProperty(navigator,'clipboard',{value:{writeText:async path=>window.copied=path}})")
    page.get_by_role("button", name="Manage folder park").click()
    menu.get_by_text("Copy path").click()
    assert page.evaluate("window.copied") == "/photos/park"
    expect(page.locator(".lv-card")).to_have_count(5)


def test_folder_tree_removes_library_root_without_deleting_folder(live_server, page):
    db = live_server["db"]
    fid = live_server["data"]["folders"][0]
    menu = _menu(live_server, page)
    answer_dialogs(page, times=1)
    with page.expect_response(lambda r: r.request.method == "DELETE" and r.url.endswith(f"/api/catalog/folders/{fid}")) as sent:
        menu.get_by_text("Remove from Library…").click()
    assert sent.value.ok
    expect(page.locator(".lv-card")).to_have_count(2)
    assert db.folders.get(fid) is not None
    assert fid not in {row["id"] for row in workspace_folders.get_workspace_folders(db, db.catalog_key)}
