"""Review an import in Browse before and during its transfer to the NAS."""

import json
import threading

import pytest
from playwright.sync_api import expect
from testing.waits import synchronization_timeout

from vireo.tests.wait import wait_for_job_via_runner


@pytest.fixture
def pending_import(live_server):
    """Two of the catalog's photos form an import waiting for Send to NAS."""
    db = live_server["db"]
    ids = live_server["data"]["photos"][-2:]
    folder = db.folders.get(db.photos.get(ids[0])["folder_id"])
    with db.transaction():
        collection = db.collections.add(
            "Coast import", json.dumps([{"field": "photo_ids", "op": "in", "value": ids}]))
        db.pending_archives.register("move", "/Volumes/Photography/Coast", folder["path"], {})
        db.pending_archives.attach_collection(collection, "move")
    return ids


@pytest.fixture
def sending(live_server, pending_import):
    db, runner = live_server["db"], live_server["app"]._job_runner
    with db.transaction():
        db.pending_archives.set_state("move", "sending")
    release = threading.Event()
    job, _, _ = runner.start_singleton(
        "send-to-nas", lambda job: release.wait(synchronization_timeout(60)),
        singleton_key="move", workspace_id=db.catalog_key, exclusive_workspace=True,
        config={"pending_archive_id": "move"},
    )
    yield pending_import
    release.set()
    assert wait_for_job_via_runner(runner, job)["status"] == "completed"


def test_review_photos_opens_the_import_in_browse_ready_to_edit(live_server, page, pending_import):
    db = live_server["db"]
    page.goto(live_server["url"] + "/import")
    panel = page.locator("#pendingArchives")
    panel.get_by_role("button", name="Show details").click()
    panel.get_by_role("link", name="Review photos").click()
    page.wait_for_url("**/library**")
    cards = page.locator(".lv-card")
    expect(cards).to_have_count(2)
    pid = int(cards.first.get_attribute("data-photo"))
    assert pid in pending_import

    # The grid, the viewer and the Inspector each save on a photo that is
    # still waiting for its transfer.
    cards.first.locator("button").focus()
    page.keyboard.press("4")
    expect(cards.first.locator("small", has_text="★ 4")).to_have_count(1)
    cards.first.locator("img").dblclick()
    row = page.locator("#dialogBody .lv-review")
    pick = row.get_by_role("button", name="Pick", exact=True)
    expect(row).not_to_contain_text("Read only")
    pick.click()
    expect(pick).to_have_attribute("aria-pressed", "true")
    page.keyboard.press("Escape")
    cards.first.get_by_role("checkbox").check()
    inspector = page.locator("#libraryInspector")
    expect(inspector.locator("fieldset").first).to_be_enabled()
    expect(inspector).not_to_contain_text("Read only")
    photo = db.photos.get(pid)
    assert (photo["rating"], photo["flag"]) == (4, "flagged")


def test_rate_and_flag_from_browse_while_the_import_is_sending(live_server, page, sending):
    db = live_server["db"]
    page.goto(live_server["url"] + "/library")
    cards = page.locator(".lv-card")
    expect(cards).to_have_count(5)
    pid = sending[0]
    card = page.locator(f'.lv-card[data-photo="{pid}"]')
    card.locator("button").focus()
    page.keyboard.press("3")
    expect(card.locator("small", has_text="★ 3")).to_have_count(1)
    card.locator("button").focus()
    page.keyboard.press("x")
    expect(card.locator("small", has_text="Reject")).to_have_count(1)
    photo = db.photos.get(pid)
    assert (photo["rating"], photo["flag"]) == (3, "rejected")

    # Another edit could race the file copy. It names the transfer and saves nothing.
    card.locator("button").focus()
    page.keyboard.press("6")
    expect(page.get_by_text("Only ratings, flags and highlights can be changed during a NAS transfer", exact=False).first).to_be_visible()
    assert not db.photo_labels.get(pid)
