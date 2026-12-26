"""Include or exclude one or more photos from the Library Inspector."""

from playwright.sync_api import expect


def test_inspector_wildlife_selection_state_and_changes(live_server, page):
    db = live_server["db"]
    first, *_, last = live_server["data"]["photos"]
    page.set_default_timeout(5000)
    page.goto(live_server["url"] + "/library")
    cards = page.locator(".lv-card")
    expect(cards).to_have_count(5)
    cards.last.locator("input").check()
    inspector = page.locator("#libraryInspector")
    skip = inspector.get_by_role("checkbox", name="No wildlife")
    expect(skip).not_to_be_checked()
    skip.click()
    expect(inspector).to_contain_text("Excluded from wildlife detection")
    expect(skip).to_be_checked()
    cards.first.locator("input").check()
    expect(inspector).to_contain_text("Mixed · 1 of 2 excluded")
    expect(skip).to_have_js_property("indeterminate", True)
    inspector.get_by_role("button", name="Include all").click()
    expect(inspector).to_contain_text("Included in wildlife detection")
    expect(skip).not_to_be_checked()
    expect(cards.locator("input:checked")).to_have_count(2)
    assert db.photo_review.wildlife_excluded_states([first, last]) == {first: 0, last: 0}
    skip.click()
    expect(inspector).to_contain_text("Excluded from wildlife detection")
    assert db.photo_review.wildlife_excluded_states([first, last]) == {first: 1, last: 1}
