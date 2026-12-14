"""E2E: Browse says which sidebar folders are still only kept locally.

An import that deferred its NAS transfer registers Vireo's staging tree as
ordinary catalog folders, so the sidebar row can be a bare date leaf ("12")
that looks exactly like a folder already sitting on the destination storage.
The row has to say otherwise.
"""

import re

from playwright.sync_api import expect
from services import workspace_folders


def _pending_archive(db, workspace_id, staging, destination):
    db.conn.execute(
        "INSERT INTO pending_archives "
        "(id, workspace_id, destination, staging_destination, target_json) "
        "VALUES (?, ?, ?, ?, '{}')",
        ("import-kept-locally", workspace_id, destination, str(staging)),
    )
    db.conn.commit()


def test_browse_badges_folders_waiting_for_transfer(live_server, page, tmp_path):
    db = live_server["db"]
    staging = tmp_path / "staging" / "import-kept-locally" / "2026"
    day = staging / "09" / "12"
    day.mkdir(parents=True)
    elsewhere = tmp_path / "already-transferred"
    elsewhere.mkdir()

    workspace_id = db.create_workspace("Kept Locally")
    db.commit()
    day_id = workspace_folders.add_folder(db, str(day), name="12", link_to_workspace=False)
    elsewhere_id = workspace_folders.add_folder(
        db, str(elsewhere), name="already-transferred", link_to_workspace=False
    )
    workspace_folders.add_workspace_folder(db, workspace_id, day_id, is_root=True)
    workspace_folders.add_workspace_folder(db, workspace_id, elsewhere_id, is_root=True)
    _pending_archive(db, workspace_id, staging, "/Volumes/Photography/USA/2026")

    assert page.request.post(
        f"{live_server['url']}/api/workspaces/{workspace_id}/activate"
    ).ok
    page.goto(f"{live_server['url']}/browse")

    row = page.locator(f'.tree-item[data-folder-id="{day_id}"]')
    row.wait_for(state="visible")
    badge = row.locator(".folder-archive-status-slot .folder-local-status")
    # The menu's decorative arrow is hidden from assistive technology.
    expect(badge).to_have_text(re.compile(r"^KEPT LOCALLY\s*▾$"), timeout=10000)
    expect(badge.locator('span[aria-hidden="true"]')).to_have_text("▾")
    # The badge has to name where the files still have to go, or it is just
    # another opaque label.
    expect(badge).to_have_attribute(
        "aria-label", re.compile(re.escape("/Volumes/Photography/USA/2026"))
    )
    expect(badge).to_have_accessible_name(
        re.compile(r"^NAS transfer options: Kept locally .*" + re.escape("/Volumes/Photography/USA/2026"))
    )
    # Hovering the name resolves "12" to the directory it actually is.
    expect(row.locator(".folder-name")).to_have_attribute("title", str(day))

    other = page.locator(f'.tree-item[data-folder-id="{elsewhere_id}"]')
    expect(
        other.locator(".folder-archive-status-slot .folder-local-status")
    ).to_have_count(0)

    # Once the transfer is gone the badge has to go with it — a folder that
    # still reads KEPT LOCALLY after its photos reached the NAS is the same
    # lie in the other direction. The open page picks this up from its own
    # poll, with no reload.
    transferred = elsewhere / day.name
    day.rename(transferred)
    db.folders.relocate_unclaimed(day_id, str(transferred))
    db.conn.execute("DELETE FROM pending_archives WHERE id = 'import-kept-locally'")
    db.conn.commit()
    expect(badge).to_have_count(0, timeout=15000)
    expect(row.locator(".folder-name")).to_have_attribute("title", str(transferred))


def test_browse_distinguishes_staging_during_processing(live_server, page, tmp_path):
    db = live_server["db"]
    staging = tmp_path / "staging" / "import-current" / "Brazil" / "2026"
    archive = tmp_path / "staging-backup" / "Brazil" / "2026"

    def add_day(parent, name):
        day = parent / name
        day.mkdir(parents=True)
        folder_id = workspace_folders.add_folder(db, str(day), name=name)
        return page.locator(f'#folderTree .tree-item[data-folder-id="{folder_id}"]')

    staged = add_day(staging, "2026-12-13")
    next_day = add_day(staging, "2026-12-14")
    archived = add_day(archive, "2026-12-13")
    page.goto(f"{live_server['url']}/browse")

    for row in (staged, next_day):
        expect(row.locator(".folder-local-status")).to_have_text("STAGED")
        expect(row.locator("button")).to_have_count(0)
    expect(archived.locator(".folder-name")).to_have_text("2026-12-13")
    expect(archived.locator(".folder-local-status")).to_have_count(0)
    expect(page.locator("#folderTree .folder-parent")).to_have_count(0)
    expect(staged.locator(".folder-name")).to_have_attribute("title", str(staging / "2026-12-13"))

    # A tree refresh and a pending transfer poll must preserve the staging badge.
    page.evaluate("() => pageModules.sidebarFolders.loadFolders()")
    page.evaluate("() => window.dispatchEvent(new CustomEvent('vireo:pending-archives-changed'))")
    expect(staged.locator(".staged")).to_have_text("STAGED")
    staged.locator(".staged").click()
    expect(staged).to_have_class(re.compile(r"\bactive\b"))
    archived.click()
    expect(archived).to_have_class(re.compile(r"\bactive\b"))
    expect(staged).not_to_have_class(re.compile(r"\bactive\b"))


def test_automatic_archive_follows_selected_day_into_existing_folder(live_server, page, tmp_path):
    """Exercise a real catalog merge without ever creating a pending transfer."""
    from move import move_folder
    from services import photo_ingest

    db = live_server["db"]
    stage = tmp_path / "staging" / "import-live" / "Brazil"
    archive = tmp_path / "NAS" / "Brazil"
    day = "2026-12-13"

    def seed(root, filename):
        folder = root / day
        folder.mkdir(parents=True)
        parent = workspace_folders.add_folder(db, str(root), name=root.name)
        leaf = workspace_folders.add_folder(db, str(folder), name=day, parent_id=parent)
        image = folder / filename
        image.write_bytes(b"bird")
        photo = photo_ingest.add_photo(db, leaf, filename, ".jpg", 4, image.stat().st_mtime)
        return parent, leaf, photo

    archive_id, existing, old_photo = seed(archive, "morning.jpg")
    stage_id, staged, new_photo = seed(stage, "evening.jpg")
    page.goto(f"{live_server['url']}/browse?folder_id={staged}&sort=date#grid")
    card = page.locator("#grid .grid-card")
    expect(card).to_have_count(1)
    card.click()
    expect(page.locator("#addKeywordInput")).to_be_visible()
    expect(page.locator("#folderTree .staged").first).to_be_visible()

    result = move_folder(db, stage_id, str(archive.parent), merge=True, allow_tracked_merge=True)
    assert not result["errors"]
    assert result["merge"]["merged_folders"] == 2
    expect(page.locator("#folderTree .staged")).to_have_count(0, timeout=15000)
    expect(page.locator(f'#folderTree [data-folder-id="{staged}"]')).to_have_count(0)
    active = page.locator(f'#folderTree .tree-item.active[data-folder-id="{existing}"]')
    expect(active).to_be_visible()
    expect(active.locator(".count")).to_have_text("2")
    expect(page.locator(f'#folderTree [data-folder-id="{archive_id}"] .count')).to_have_text("2")
    expect(card).to_have_count(2)
    page.wait_for_function(
        "id => pageModules.selectionState.selection.focusedPhotoId === id", arg=new_photo)
    assert set(page.evaluate("browseState.photos.map(p => p.id)")) == {old_photo, new_photo}
    assert page.url.endswith(f"?folder_id={existing}&sort=date#grid")


def test_archive_refresh_retries_and_respects_a_newer_folder_click(live_server, page, tmp_path):
    from move import move_folder

    db = live_server["db"]
    source = tmp_path / "staging" / "import-plain" / "new-day"
    source.mkdir(parents=True)
    (source / "evening.jpg").write_bytes(b"bird")
    staged = workspace_folders.add_folder(db, str(source), name=source.name)
    destination = tmp_path / "NAS"
    destination.mkdir()
    park = live_server["data"]["folders"][0]
    child = workspace_folders.add_folder(db, "/photos/park/north", name="north", parent_id=park)
    page.goto(f"{live_server['url']}/browse?folder_id={staged}")
    row = page.locator(f'#folderTree .tree-item[data-folder-id="{staged}"]')
    expect(row.locator(".staged")).to_be_visible()
    other = page.locator(f'#folderTree .tree-item[data-folder-id="{park}"]')
    other.locator(".tree-toggle").click()
    expanded = page.locator(f'#folderTree .tree-item[data-folder-id="{child}"]')
    expect(expanded).to_be_visible()

    attempts = []

    def hold_retry(route):
        attempts.append(route)
        if len(attempts) == 1:
            route.fulfill(status=503, json={"error": "Try again"})

    page.route("**/api/folders?*", hold_retry)
    result = move_folder(db, staged, str(destination), merge=True, allow_tracked_merge=True)
    assert not result["errors"]
    # An unchanged, empty pending list must still trigger another attempt.
    with page.expect_request("**/api/folders?*", timeout=15000):
        page.evaluate("window.dispatchEvent(new Event('focus'))")
    with page.expect_request("**/api/folders?*", timeout=15000):
        page.wait_for_function(
            "() => Object.values(browseState.folderLoadStates).some(s => s.status === 'failure')"
        )
        expect(row.locator(".staged")).to_be_visible()
        page.evaluate("window.dispatchEvent(new Event('focus'))")
    other.click()
    expect(other).to_have_class(re.compile(r"\bactive\b"))
    attempts[-1].continue_()
    expect(row.locator(".folder-name")).to_have_attribute("title", str(destination / source.name))
    expect(row.locator(".staged")).to_have_count(0)
    expect(other).to_have_class(re.compile(r"\bactive\b"))
    expect(expanded).to_be_visible()
