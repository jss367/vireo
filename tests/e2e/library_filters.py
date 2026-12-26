"""Add Library filters through the Filters panel, the way a user does."""


def _panel(page):
    panel = page.locator("#vireoFilterPopover")
    if not panel.is_visible():
        page.locator(".vf-filters-btn").click()
    return panel


def add_filter(page, name):
    """Turn on the panel's quick filter called ``name`` and close the panel."""
    panel = _panel(page)
    panel.locator(".vf-quick").get_by_role("button", name=name, exact=True).click()
    panel.locator(".vf-done").click()


def add_rating_filter(page, stars):
    """Keep photos rated at least ``stars`` and close the panel."""
    panel = _panel(page)
    panel.locator(f'.vf-quick-rating .vf-star[data-rating="{stars}"]').click()
    panel.locator(".vf-done").click()
