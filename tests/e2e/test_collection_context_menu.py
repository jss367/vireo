"""Manage both smart and fixed collections without leaving Browse."""

import json

import pytest
from playwright.sync_api import expect


def _open(live_server, page):
    db = live_server["db"]
    with db.transaction():
        cid = db.collections.add("Picks", json.dumps([{"field": "rating", "op": ">=", "value": 4}]))
    page.goto(live_server["url"] + "/browse?panel=collections")
    group = page.get_by_role("region", name="Picks", exact=True)
    expect(group).to_be_visible()
    return cid, group


@pytest.mark.parametrize("action,method", [("Rename…", "PUT"), ("Duplicate", "POST"), ("Delete…", "DELETE")])
def test_collection_actions(live_server, page, action, method):
    cid, group = _open(live_server, page)
    api = f"**/api/collections/{cid}" + ("/duplicate" if method == "POST" else "")
    with page.expect_response(api) as response:
        group.get_by_role("button", name=action).click()
        if method == "PUT":
            page.get_by_role("textbox", name="Collection name", exact=True).fill("Keepers")
            page.get_by_role("button", name="Rename", exact=True).click()
        elif method == "DELETE":
            page.get_by_role("button", name="Delete collection").click()
    assert response.value.ok and response.value.request.method == method
    if method == "POST":
        expect(group).to_be_visible()
        expect(page.get_by_role("region", name="Picks (copy)", exact=True)).to_be_visible()
    else:
        expect(group).to_have_count(0)
    if method == "PUT":
        expect(page.get_by_role("region", name="Keepers")).to_be_visible()
    expect(page.locator(".lv-card")).to_have_count(5)


def test_collection_browse_uses_saved_filter(live_server, page):
    _, group = _open(live_server, page)
    group.get_by_role("button", name="Browse photos").click()
    expect(page.locator(".lv-card")).to_have_count(1)
    expect(page.locator(".lv-card")).to_contain_text("hawk1.jpg")
