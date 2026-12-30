from playwright.sync_api import expect


def test_right_click_color_adds_workspace_description(live_server, page):
    """A color dot opens the description editor and the saved text becomes its tooltip."""
    page.goto(f"{live_server['url']}/library")
    first = page.locator(".lv-card").first
    first.wait_for(state="visible")
    first.click()

    page.click(".vf-filters-btn")
    red = page.locator('.vf-quick-colors [data-color="red"]')
    expect(red).to_be_visible()
    red.click(button="right")

    modal = page.locator("#colorLabelDescriptionModal")
    expect(modal).to_have_class("modal-overlay open")
    expect(page.locator("#colorLabelDescriptionHeading")).to_have_text(
        "Red label description"
    )
    field = page.locator("#colorLabelDescriptionInput")
    field.fill("Reptiles")
    page.locator("#colorLabelDescriptionSave").click()

    expect(modal).not_to_have_class("modal-overlay open")
    # The same workspace meaning follows the color into other color-label UI.
    quick_red = page.locator('.vf-quick-colors [data-color="red"]')
    expect(quick_red).to_have_attribute(
        "title", "Red label — Reptiles · Right-click to edit"
    )

    response = page.request.get(f"{live_server['url']}/api/color-label-descriptions")
    assert response.ok
    assert response.json() == {"red": "Reptiles"}


def test_lazily_rendered_color_badges_include_workspace_description(live_server, page):
    """Cards appended after the description loaded still get the described aria-label.

    Regression: `refreshControls()` fires only when descriptions load or are
    saved, so cards that go through `appendGridPhotos` afterwards used to keep
    the hardcoded "Red label" aria-label instead of "Red label: Reptiles".
    """
    url = live_server["url"]
    photos = live_server["data"]["photos"]

    put = page.request.put(
        f"{url}/api/color-label-descriptions/red",
        data={"description": "Reptiles"},
    )
    assert put.ok
    color_response = page.request.post(
        f"{url}/api/photos/{photos[0]}/color_label",
        data={"color": "red"},
    )
    assert color_response.ok

    page.goto(f"{url}/library")
    page.locator(".lv-card").first.wait_for(state="visible")
    # Ensure descriptions have finished loading before we simulate a lazy append.
    page.wait_for_function(
        "window.VireoColorLabels"
        " && window.VireoColorLabels.description('red') === 'Reptiles'",
        timeout=3000,
    )

    page.locator("#findPhotos").fill("hawk")
    expect(page.locator(".lv-card")).to_have_count(3)
    appended = page.locator(f'.lv-card[data-photo="{photos[0]}"]')
    expect(appended).to_have_attribute("data-color-label", "red")
    expect(page.locator('.vf-quick-colors [data-color="red"]')).to_have_attribute(
        "title", "Red label — Reptiles · Right-click to edit"
    )


def test_color_description_can_be_removed_and_right_click_does_not_filter(
    live_server, page
):
    """Opening or clearing the editor never toggles the clicked color filter."""
    page.request.put(
        f"{live_server['url']}/api/color-label-descriptions/blue",
        data={"description": "Waterbirds"},
    )
    page.goto(f"{live_server['url']}/library")
    page.locator(".lv-card").first.wait_for(state="visible")
    blue = page.locator('.vf-quick-colors [data-color="blue"]')
    expect(blue).to_have_attribute(
        "title", "Blue label — Waterbirds · Right-click to edit"
    )

    page.click(".vf-filters-btn")
    blue.click(button="right")
    assert "active" not in (blue.get_attribute("class") or "").split()
    field = page.locator("#colorLabelDescriptionInput")
    expect(field).to_have_value("Waterbirds")
    field.fill("")
    page.locator("#colorLabelDescriptionSave").click()

    expect(blue).to_have_attribute(
        "title", "Blue label · Right-click to add a description"
    )
    assert page.request.get(
        f"{live_server['url']}/api/color-label-descriptions"
    ).json() == {}
