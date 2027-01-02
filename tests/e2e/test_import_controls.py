"""The Import page's template controls name their handlers in data-import-on,
bound by boot.js. These tests drive the controls the other Import tests reach
only through function calls, with real key presses, changes and clicks."""
import json

import pytest
from playwright.sync_api import expect

from e2e.module_pages import install_page_module_exposure


@pytest.fixture(autouse=True)
def _import_modules(page):
    """Import is a module page: publish its state to these tests as
    ``importState`` (see tests/e2e/module_pages.py)."""
    install_page_module_exposure(page, "import", "importState")


def _sse(*frames):
    return "".join("data: " + json.dumps(frame) + "\n\n" for frame in frames)


def _route_previews(page, files=()):
    """Answer every preview request with ``files`` and record its body."""
    bodies = []
    files = list(files)

    def preview(route):
        bodies.append(json.loads(route.request.post_data))
        route.fulfill(
            status=200, content_type="text/event-stream",
            body=_sse({
                "type": "done", "total_count": len(files), "total_size": 0,
                "type_breakdown": {}, "duplicate_count": 0, "files": files,
            }))

    def duplicates(route):
        route.fulfill(
            status=200, content_type="text/event-stream",
            body=_sse({"done": True, "duplicate_count": 0,
                       "checked": len(files), "total": len(files)}))

    page.route("**/api/import/folder-preview-stream", preview)
    page.route("**/api/import/check-duplicates", duplicates)
    return bodies


def _wait_for_previews(page, bodies, count):
    """Wait for the ``count``-th preview request, then long enough for one
    more debounced request (350ms) to have arrived if anything asked twice."""
    for _ in range(100):
        if len(bodies) >= count:
            break
        page.wait_for_timeout(50)
    page.wait_for_timeout(600)
    assert len(bodies) == count


def test_enter_in_the_source_field_adds_the_folder(live_server, page):
    bodies = _route_previews(page)
    page.goto(f"{live_server['url']}/import")
    # Once its saved settings arrive, the page refreshes the form, which asks
    # for another preview when a folder is already listed.
    page.wait_for_load_state("networkidle")
    field = page.locator("#sourceInput")
    rows = page.locator("#sourceList .source-item")

    field.fill("/tmp/card-a")
    field.press("ArrowLeft")
    expect(rows).to_have_count(0)
    expect(field).to_have_value("/tmp/card-a")

    field.press("Enter")
    expect(rows).to_have_count(1)
    expect(rows.first).to_contain_text("/tmp/card-a")
    expect(field).to_have_value("")
    assert page.evaluate("importState.sources") == ["/tmp/card-a"]
    # One folder added by one key press previews once.
    _wait_for_previews(page, bodies, 1)
    assert bodies[0]["folders"] == ["/tmp/card-a"]

    # The row's own button, a listener the page adds when it renders the row.
    rows.first.get_by_role("button").click()
    expect(rows).to_have_count(0)
    assert page.evaluate("importState.sources") == []


def test_tag_field_keys_and_buttons_edit_the_tag_list(live_server, page):
    page.goto(f"{live_server['url']}/import")
    field = page.locator("#importTagInput")
    chips = page.locator("#importTagList .import-tag-chip")

    field.fill("owl")
    field.press("Enter")
    expect(chips).to_have_count(1)
    expect(field).to_have_value("")

    # A comma ends a tag and is not typed into the field.
    field.press_sequentially("grey heron")
    field.press(",")
    expect(chips).to_have_count(2)
    expect(field).to_have_value("")

    field.fill("wren")
    field.press("ArrowLeft")
    expect(chips).to_have_count(2)
    page.locator("#btnAddImportTag").click()
    expect(chips).to_have_count(3)
    assert page.evaluate("importState.importTags") == ["owl", "grey heron", "wren"]

    chips.nth(1).get_by_role("button", name="Remove tag grey heron").click()
    expect(chips).to_have_count(2)
    assert page.evaluate("importState.importTags") == ["owl", "wren"]


def test_file_type_and_subfolder_controls_preview_again(live_server, page):
    bodies = _route_previews(page)
    page.goto(f"{live_server['url']}/import")
    page.locator("#modeCopy").check()
    page.locator("#sourceInput").fill("/tmp/card-a")
    page.locator("#sourceInput").press("Enter")
    _wait_for_previews(page, bodies, 1)
    assert bodies[0]["file_types"] == "both"
    assert bodies[0]["recursive"] is True

    # The preset's handler shows the extension list, then asks for a preview.
    expect(page.locator("#customFileTypes")).to_be_hidden()
    page.locator("#fileTypePreset").select_option("custom")
    expect(page.locator("#customFileTypes")).to_be_visible()
    _wait_for_previews(page, bodies, 2)
    assert ".png" in bodies[1]["file_types"] and len(bodies[1]["file_types"]) == 15

    page.locator(".file-ext[value='.png']").uncheck()
    _wait_for_previews(page, bodies, 3)
    assert ".png" not in bodies[2]["file_types"] and len(bodies[2]["file_types"]) == 14

    page.locator("#chkRecursive").uncheck()
    _wait_for_previews(page, bodies, 4)
    assert bodies[3]["recursive"] is False


def test_one_click_previews_once_and_starts_one_import(live_server, page):
    """Preview and Start each run once per click, and Start sends the options
    on screen: the folder, the subfolder choice and the tags, including the
    one still in the tag field."""
    bodies = _route_previews(page, [{
        "path": "/tmp/card-a/DSC_0001.jpg", "filename": "DSC_0001.jpg",
        "subfolder": "card-a", "size": 100, "extension": ".jpg", "mtime": 0,
        "thumb_url": "",
    }])
    posts = []

    def start(route):
        posts.append(json.loads(route.request.post_data))
        route.fulfill(json={"job_id": "controls-job"})

    page.route("**/api/jobs/import-in-place", start)
    page.goto(f"{live_server['url']}/import")
    # Keep the job in flight: a real stream for the made-up job would end it.
    page.evaluate("() => { window.EventSource = class { addEventListener() {} close() {} }; }")

    page.locator("#sourceInput").fill("/tmp/card-a")
    page.locator("#btnAddSource").click()
    _wait_for_previews(page, bodies, 1)
    page.locator("#chkRecursive").uncheck()
    _wait_for_previews(page, bodies, 2)
    page.locator("#importTagInput").fill("owl")
    page.locator("#importTagInput").press("Enter")
    page.locator("#importTagInput").fill("wren")

    page.locator("#btnPreview").click()
    _wait_for_previews(page, bodies, 3)
    assert bodies[2] == {
        "folders": ["/tmp/card-a"], "file_types": "both", "recursive": False,
        "include_capture_dates": False,
    }

    start_button = page.locator("#btnStart")
    expect(start_button).to_be_enabled()
    start_button.click()
    expect(page.locator("#progressCard")).to_be_visible()
    expect(start_button).to_be_disabled()
    page.wait_for_timeout(300)
    assert len(posts) == 1
    assert posts[0]["sources"] == ["/tmp/card-a"]
    assert posts[0]["recursive"] is False
    assert posts[0]["tags"] == ["owl", "wren"]
    assert "location_choices" not in posts[0]
    assert page.evaluate("importState.activeJobId") == "controls-job"


def test_free_up_card_space_hands_the_card_folders_to_card_cleanup(live_server, page):
    page.goto(f"{live_server['url']}/import")
    page.evaluate(
        """() => {
          importState.cardCleanupImportSources = ['/Volumes/CARD/DCIM', '/Volumes/CARD2'];
          document.getElementById('resultCard').style.display = '';
          document.getElementById('btnFreeUpCardSpace').style.display = '';
        }"""
    )
    page.locator("#btnFreeUpCardSpace").click()
    page.wait_for_url("**/card-cleanup?source=%2FVolumes%2FCARD%2FDCIM&others=%2FVolumes%2FCARD2")
