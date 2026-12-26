"""Settings binds its controls from data attributes.

The template names each control's handlers in ``data-settings-on`` (bound from
the table in ``boot.js``) and rendered markup names its action in a data
attribute that a delegated listener in ``events.js`` reads. Each test drives a
control with the events a user causes and checks that the named handler ran.
"""
import re

from playwright.sync_api import expect

from e2e.in_page_dialogs import accept_dialog

# What each readout handler writes for a slider value, as the page shows it.
_READOUTS = {
    "showPercent": lambda value: f"{value}%",
    "showHundredths": lambda value: f"{float(value) / 100:.2f}",
    "showThousandths": lambda value: f"{float(value) / 1000:.3f}",
    "showPixels": lambda value: f"{value}px",
    "showSeconds": lambda value: f"{value}s",
    "showValue": lambda value: value,
}


def _open_settings(live_server, page, category=""):
    page.goto(live_server["url"] + "/settings" + (f"?category={category}" if category else ""))
    expect(page.locator("body")).to_have_attribute("data-settings-ready", "true", timeout=10_000)
    expect(page.locator("#settingsSaveStatus")).not_to_have_attribute("data-state", "saving", timeout=10_000)


def _is_config_post(request):
    return request.url.endswith("/api/config") and request.method == "POST"


def test_every_slider_readout_shows_the_moved_value(live_server, page):
    """Each readout control writes its formatted value to the label it names,
    and the save listed after the readout still runs."""
    page.route("**/api/config", lambda route: route.fulfill(json={"ok": True})
               if route.request.method == "POST" else route.continue_())
    page.route("**/api/catalog/config", lambda route: route.fulfill(json={"ok": True})
               if route.request.method == "POST" else route.continue_())
    _open_settings(live_server, page)
    with page.expect_request(_is_config_post) as saved:
        moved = page.evaluate("""() => {
          const rows = [];
          for (const control of document.querySelectorAll('[data-settings-on*=":show"]')) {
            const spec = control.dataset.settingsOn.split(/\\s+/).find(part => part.includes(':show'));
            const [type, handler] = spec.split(':');
            const next = control.value === control.min ? control.max : control.min;
            control.value = next || '7';
            control.dispatchEvent(new Event(type, {bubbles: true}));
            rows.push({id: control.id, handler, value: control.value,
                       label: document.getElementById(control.dataset.settingsArg).textContent});
          }
          return rows;
        }""")
    assert {row["handler"] for row in moved} == set(_READOUTS)
    wrong = [row for row in moved if row["label"] != _READOUTS[row["handler"]](row["value"])]
    assert wrong == []
    assert "browse_thumb_default" in saved.value.post_data_json


def test_arrow_key_on_a_slider_updates_its_readout_and_saves(live_server, page):
    _open_settings(live_server, page)
    slider = page.locator("#cfgBrowseThumbDefault")
    before = int(slider.input_value())
    slider.focus()
    with page.expect_response(lambda r: _is_config_post(r.request)) as saved:
        page.keyboard.press("ArrowRight")
        expect(page.locator("#cfgBrowseThumbVal")).to_have_text(f"{before + 10}px")
    assert saved.value.ok
    assert page.request.get(live_server["url"] + "/api/config").json()["browse_thumb_default"] == before + 10


def test_theme_button_switches_the_theme(live_server, page):
    _open_settings(live_server, page)
    current = page.evaluate("document.documentElement.getAttribute('data-theme') || 'vireo-dark'")
    other = page.locator(f'#themePicker button:not([data-theme-id="{current}"])').first
    theme = other.get_attribute("data-theme-id")
    other.click()
    expect(page.locator("html")).to_have_attribute("data-theme", theme)
    # The picker is drawn again with the chosen theme marked.
    expect(page.locator(f'#themePicker button[data-theme-id="{theme}"]')).to_have_attribute(
        "style", re.compile(r"border:\s*2px solid var\(--accent\)"))


def test_section_header_opens_and_card_field_checkbox_saves(live_server, page):
    _open_settings(live_server, page)
    header = page.locator(".collapsible-header").filter(has_text="Browse Grid")
    expect(header).to_have_attribute("aria-expanded", "false")
    header.click()
    expect(header).to_have_attribute("aria-expanded", "true")
    place = page.get_by_role("checkbox", name=re.compile("^Place tag"))
    expect(place).to_be_checked()
    with page.expect_response(lambda r: _is_config_post(r.request)) as saved:
        place.uncheck()
    assert saved.value.ok
    coordinates = page.get_by_role("checkbox", name=re.compile("^Coordinate source"))
    expect(coordinates).not_to_be_checked()
    with page.expect_response(lambda r: _is_config_post(r.request)) as saved:
        coordinates.check()
    assert saved.value.ok
    fields = page.request.get(live_server["url"] + "/api/config").json()["browse_card_fields"]
    assert "location_status" in fields
    assert "location_name" not in fields
    header.click()
    expect(header).to_have_attribute("aria-expanded", "false")


def test_advanced_scope_tabs_and_import_button(live_server, page):
    _open_settings(live_server, page, "advanced")
    workspace = page.locator('.scope-tab[data-scope="workspace"]')
    globe = page.locator('.scope-tab[data-scope="global"]')
    workspace.click()
    expect(workspace).to_have_class(re.compile("active"))
    expect(globe).not_to_have_class(re.compile("active"))
    globe.click()
    expect(globe).to_have_class(re.compile("active"))
    # The button opens the hidden file input its argument names.
    with page.expect_file_chooser() as chooser:
        page.get_by_role("button", name="Import…", exact=True).click()
    assert chooser.value.element.get_attribute("id") == "settingsImportInput"


def test_credential_show_buttons_reveal_their_own_field(live_server, page):
    _open_settings(live_server, page, "integrations")
    for field_id in ("cfgInatToken", "cfgGoogleMapsApiKey"):
        field = page.locator("#" + field_id)
        show = page.locator(".setting-row").filter(has=field).get_by_role("button", name="Show", exact=True)
        expect(field).to_have_attribute("type", "password")
        show.click()
        expect(field).to_have_attribute("type", "text")
        show.click()
        expect(field).to_have_attribute("type", "password")


def test_place_rows_highlight_under_the_pointer_and_select_on_click(live_server, page):
    name = 'Point "Reyes" & O\'Neill Forest'
    page.route("**/api/labels/search-places*", lambda route: route.fulfill(json=[
        {"id": 4242, "name": "Point Reyes", "display_name": name},
        {"id": 7, "name": "Elsewhere", "display_name": "Elsewhere"},
    ]))
    _open_settings(live_server, page, "identification")
    search = page.locator("#placeSearch")
    search.press_sequentially("point")
    row = page.locator('#placeDropdown [data-place-id="4242"]')
    expect(row).to_have_text(name)
    row.hover()
    assert row.evaluate("row => row.style.background") == "var(--bg-tertiary)"
    page.locator('#placeDropdown [data-place-id="7"]').hover()
    assert row.evaluate("row => row.style.background") == ""
    row.click()
    expect(search).to_have_value(name)
    expect(page.locator("#placeDropdown > *")).to_have_count(0)
    expect(page.locator("#fetchLabelsBtn")).to_be_enabled()
    # Typing again drops the selection.
    search.press_sequentially("x")
    expect(page.locator("#fetchLabelsBtn")).to_be_disabled()


def test_pipeline_model_delete_asks_about_the_named_model(live_server, page):
    """The rendered Delete button carries the model's id and name as data."""
    name = 'Eye "Finder" o\'Clock'
    page.route("**/api/models/pipeline", lambda route: route.fulfill(json={"models": [{
        "id": "eye-finder", "name": name, "description": "Finds eyes", "role": "Eyes",
        "status": "downloaded", "disk_bytes": 12 * 1024 * 1024,
    }]}))
    deleted = []

    def answer_delete(route):
        deleted.append(route.request.post_data_json)
        route.fulfill(json={"ok": True})

    page.route("**/api/models/pipeline/delete", answer_delete)
    _open_settings(live_server, page, "identification")
    page.locator("#manage-models > summary").click()
    page.locator("#pipelineModelsContainer").get_by_role("button", name="Delete", exact=True).click()
    assert f"Delete {name} weights?" in accept_dialog(page)
    expect(page.locator("#pipelineModelsContainer")).to_contain_text("Finds eyes")
    assert deleted == [{"model_id": "eye-finder"}]


def test_saved_scan_folder_remove_button_removes_that_folder(live_server, page):
    url = live_server["url"]
    assert page.request.post(url + "/api/config", data={"scan_roots": ["/photos/first", "/photos/second"]}).ok
    _open_settings(live_server, page, "files")
    rows = page.locator("#scanRootsContent > div")
    expect(rows).to_have_count(2)
    rows.filter(has_text="/photos/second").get_by_title("Remove").click()
    expect(rows).to_have_count(1)
    expect(rows).to_have_text(re.compile("/photos/first"))
    assert page.request.get(url + "/api/config").json()["scan_roots"] == ["/photos/first"]
