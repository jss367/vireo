import json
import re

from playwright.sync_api import expect
from services import photo_ingest, workspace_folders


def test_move_folder_button_shows_preflight_progress(live_server, page):
    live_server["db"].folders.update_counts()
    url = live_server["url"]
    page.goto(f"{url}/move")

    held_routes = []

    def hold_preflight(route):
        held_routes.append(route)

    page.route("**/api/move-folder/preflight", hold_preflight)
    page.locator("#quickFolderSelect").select_option(index=1)
    page.locator("#quickDestInput").fill("/tmp/vireo-archive")

    btn = page.locator("#quickMoveBtn")
    expect(btn).to_be_enabled()
    btn.click()

    for _ in range(50):
        if held_routes:
            break
        page.wait_for_timeout(100)
    assert held_routes

    expect(btn).to_be_disabled()
    expect(btn).to_have_text("Checking destination…")

    held_routes[0].fulfill(
        status=200,
        content_type="application/json",
        body=json.dumps({
            "resolved_dest": "/tmp/vireo-archive/park",
            "exists": False,
            "file_count": 0,
            "file_count_truncated": False,
        }),
    )
    expect(page.locator("#confirmModal")).to_have_class(re.compile(r"\bopen\b"))
    message = page.locator("#confirmMessage")
    expect(message.locator(".confirm-lead")).to_have_text("Confirm moving 3 photos:")
    expect(message).to_contain_text("Subfolders and companion files move too")
    expect(message).to_contain_text("Other workspaces that share these folders will use the new paths")
    labels = message.locator(".confirm-route-label")
    paths = message.locator(".confirm-route-path")
    expect(labels).to_have_text(["From", "To"])
    expect(paths).to_have_text(["/photos/park", "/tmp/vireo-archive/park"])
    # The two paths start at the same x so they can be compared by eye.
    from_box = paths.nth(0).bounding_box()
    to_box = paths.nth(1).bounding_box()
    assert from_box and to_box and from_box["x"] == to_box["x"]
    assert to_box["y"] > from_box["y"]
    expect(message).to_contain_text(
        "Files will be copied and verified before originals are removed."
    )
    expect(btn).to_contain_text("Review move")
    expect(btn).to_be_enabled()


def test_existing_destination_confirmation_is_scannable(live_server, page):
    live_server["db"].folders.update_counts()
    page.goto(f"{live_server['url']}/move")

    page.route(
        "**/api/move-folder/preflight",
        lambda route: route.fulfill(
            status=200,
            content_type="application/json",
            body=json.dumps({
                "resolved_dest": "/archive/park",
                "exists": True,
                "file_count": 8,
                "file_count_truncated": False,
                "preview": {
                    "will_copy": 5,
                    "will_skip": 3,
                    "will_block": 0,
                },
            }),
        ),
    )
    page.locator("#quickFolderSelect").select_option(index=1)
    page.locator("#quickDestInput").fill("/archive")
    page.locator("#quickMoveBtn").click()

    modal = page.locator("#confirmModal")
    expect(modal).to_have_class(re.compile(r"\bopen\b"))
    expect(modal.locator("#confirmEyebrow")).to_have_text(
        "Destination already exists"
    )
    expect(modal.locator("#confirmTitle")).to_have_text(
        "Merge with the existing folder?"
    )
    expect(modal.locator(".confirm-route-path").nth(0)).to_have_text(
        "/photos/park"
    )
    expect(modal.locator(".confirm-route-path").nth(1)).to_have_text(
        "/archive/park"
    )
    stats = modal.locator(".confirm-stat")
    expect(stats.nth(0).locator(".confirm-stat-value")).to_have_text("3")
    expect(stats.nth(0).locator(".confirm-stat-label")).to_have_text(
        "photos in source"
    )
    expect(stats.nth(1).locator(".confirm-stat-value")).to_have_text("5")
    expect(stats.nth(1).locator(".confirm-stat-label")).to_have_text(
        "files to copy"
    )
    expect(stats.nth(2).locator(".confirm-stat-value")).to_have_text("3")
    expect(stats.nth(2).locator(".confirm-stat-label")).to_have_text(
        "already present and kept"
    )
    expect(modal.locator(".confirm-note").last).to_contain_text(
        "Originals are removed only after every source file is verified"
    )
    expect(modal.locator("#confirmOkBtn")).to_have_text("Merge & Resume")


def test_existing_destination_confirmation_scrolls_on_short_viewport(
    live_server, page
):
    live_server["db"].folders.update_counts()
    page.set_viewport_size({"width": 800, "height": 420})
    page.goto(f"{live_server['url']}/move")

    page.route(
        "**/api/move-folder/preflight",
        lambda route: route.fulfill(
            status=200,
            content_type="application/json",
            body=json.dumps({
                "resolved_dest": (
                    "/archive/long-destination-name/another-long-segment/park"
                ),
                "exists": True,
                "file_count": 8,
                "file_count_truncated": False,
                "preview": {
                    "will_copy": 5,
                    "will_skip": 3,
                    "will_block": 1,
                },
            }),
        ),
    )
    page.locator("#quickFolderSelect").select_option(index=1)
    page.locator("#quickDestInput").fill("/archive")
    page.locator("#quickMoveBtn").click()

    modal = page.locator("#confirmModal .move-confirm-modal")
    content = modal.locator(".confirm-content")
    actions = modal.locator(".confirm-actions")
    expect(actions).to_be_in_viewport()
    expect(modal.locator("#confirmOkBtn")).to_be_visible()
    assert content.evaluate("el => el.scrollHeight > el.clientHeight")


def test_move_folder_shows_source_while_choosing_destination(live_server, page):
    live_server["db"].folders.update_counts()
    url = live_server["url"]
    page.goto(f"{url}/move")

    page.locator("#quickFolderSelect").select_option(index=1)
    page.get_by_role("button", name="Browse", exact=True).first.click()

    expect(page.locator("#moveBrowserSource")).to_be_visible()
    expect(page.locator("#moveBrowserSourcePath")).to_have_text("/photos/park")
    expect(page.locator("#moveBrowserSourceCount")).to_have_text("(3 photos)")


def test_move_folder_browser_navigates_to_recent_destinations(
    live_server, page, tmp_path
):
    import config as cfg

    first = tmp_path / "primary" / "Archive"
    second = tmp_path / "secondary" / "Archive"
    first.mkdir(parents=True)
    second.mkdir(parents=True)
    config = cfg.load()
    config["ingest"]["recent_destinations"] = [str(first), str(second)]
    cfg.save(config)

    page.goto(f"{live_server['url']}/move")
    page.get_by_role("button", name="Browse", exact=True).first.click()

    recents = page.locator("[data-testid='move-browser-recents']")
    expect(recents).to_be_visible()
    expect(recents).to_contain_text("primary / Archive")
    expect(recents).to_contain_text("secondary / Archive")

    page.get_by_role("button", name=f"Go to {second}").click()
    expect(page.locator("#moveBrowserBreadcrumb")).to_have_text(str(second))
    expect(page.locator("#moveBrowserModal")).to_have_class(re.compile(r"\bopen\b"))

    page.get_by_role("button", name="Select This Folder").click()
    expect(page.locator("#quickDestInput")).to_have_value(str(second))

    page.get_by_role("button", name="Browse", exact=True).first.click()
    expect(
        page.locator("#moveBrowserRecentList button").first
    ).to_have_attribute("aria-label", f"Go to {second}")


def test_move_folder_prints_full_move_before_submission(live_server, page):
    live_server["db"].folders.update_counts()
    url = live_server["url"]
    page.goto(f"{url}/move")

    page.locator("#quickFolderSelect").select_option(index=1)
    page.locator("#quickDestInput").fill("/archive/2024-03-10")

    summary = page.locator("#quickMoveSummary")
    expect(summary).to_be_visible()
    route_paths = summary.locator(".move-route-path")
    expect(route_paths.nth(0)).to_have_text("/photos/park")
    expect(route_paths.nth(1)).to_have_text("/archive/2024-03-10/park")
    expect(summary.locator(".move-preview-meta")).to_contain_text("3 photos")


def test_move_folder_can_be_renamed_in_final_location_preview(live_server, page):
    live_server["db"].folders.update_counts()
    url = live_server["url"]
    page.goto(f"{url}/move")

    page.locator("#quickFolderSelect").select_option(index=1)
    expect(page.locator("#quickFolderName")).to_have_value("park")

    page.locator("#quickDestInput").fill("/archive/2026")
    page.locator("#quickFolderName").fill("2026-07-12")

    summary = page.locator("#quickMoveSummary")
    expect(summary).to_be_visible()
    expect(summary.locator(".move-route-path").nth(1)).to_have_text(
        "/archive/2026/2026-07-12"
    )
    expect(summary.locator(".move-preview-meta")).to_contain_text(
        "Folder will be renamed"
    )
    expect(page.locator("#quickMoveBtn")).to_be_enabled()


def test_move_folder_preserves_untouched_name_with_surrounding_spaces(
    live_server, page
):
    """An unchanged folder name keeps its original whitespace.

    A .trim() on submit would silently rename e.g. ' Shoot ' to 'Shoot' on
    a no-op move — merging with a different existing folder. Leaving the
    pre-populated name untouched must round-trip verbatim.
    """
    db = live_server["db"]
    fid = workspace_folders.add_folder(db, "/photos/ shoot ", name=" shoot ")
    photo_ingest.add_photo(
        db, folder_id=fid, filename="a.jpg", extension=".jpg",
        file_size=1000, file_mtime=1.0, timestamp="2024-04-01T10:00:00",
    )
    db.folders.update_counts()
    url = live_server["url"]
    page.goto(f"{url}/move")

    page.locator("#quickFolderSelect").select_option(value=str(fid))
    expect(page.locator("#quickFolderName")).to_have_value(" shoot ")

    page.locator("#quickDestInput").fill("/archive/2026")

    summary = page.locator("#quickMoveSummary")
    expect(summary).to_be_visible()
    # The trailing whitespace is preserved on the destination leaf.
    expect(summary.locator(".move-route-path").nth(1)).to_have_text(
        "/archive/2026/ shoot "
    )
    # No rename notice — the user hasn't actually renamed anything.
    expect(summary.locator(".move-preview-meta")).not_to_contain_text(
        "Folder will be renamed"
    )
    expect(page.locator("#quickMoveBtn")).to_be_enabled()


def test_archive_reviews_changes_compares_and_reverses(live_server, page, tmp_path):
    db = live_server["db"]
    src = tmp_path / "camera"
    src.mkdir()
    dest = tmp_path / "originals"
    folder = workspace_folders.add_folder(db, str(src), name=src.name)
    (src / "bird.jpg").write_bytes(b"photo")
    (src / "bird.xmp").write_bytes(b"sidecar")
    photo_ingest.add_photo(db, folder_id=folder, filename="bird.jpg", extension=".jpg",
                           file_size=5, file_mtime=1, timestamp="2026-05-12T10:00:00")
    db.commit()
    page.goto(live_server["url"] + "/move")
    page.get_by_role("button", name="Archive", exact=True).click()
    page.locator("#archiveFolders label").filter(has_text=str(src)).click()
    page.locator("#archiveDest").fill(str(dest))
    page.locator("#archiveAnalyze").click()
    expect(page.locator("#archiveRows")).to_contain_text("bird.xmp", timeout=15000)
    assert not dest.exists()
    page.locator("#archiveLayout").select_option("%Y-%m-%d")
    expect(page.locator("#archiveReview")).to_be_hidden()
    page.locator("#archiveAnalyze").click()
    page.locator("#archiveComparison select").select_option(index=1)
    expect(page.locator("#archiveComparison")).to_contain_text("Ready to move")
    expect(page.locator(".archive-alternative")).to_contain_text(str(dest / "2026/2026-05-12/bird.jpg"))
    page.locator("#archiveRows input[data-skip]").check()
    expect(page.locator("#archiveActions .btn-primary")).to_have_count(0)
    page.get_by_role("button", name="Clear exclusions").click()
    page.locator("#archiveActions .btn-primary").click()
    expect(page.locator("#confirmMessage")).to_contain_text("1 ready")
    page.locator("#confirmOkBtn").click()
    expect(page.locator("#archiveActions")).to_contain_text("Preview reverse", timeout=15000)
    assert (dest / "2026-05-12/bird.xmp").read_bytes() == b"sidecar"
    page.get_by_role("button", name="Preview reverse move").click()
    expect(page.locator("#archiveSummary")).to_contain_text("original paths", timeout=15000)
    page.locator("#archiveActions .btn-primary").click()
    page.locator("#confirmOkBtn").click()
    expect(page.locator("#archiveStatus")).to_contain_text("photo moved.", timeout=15000)
    assert (src / "bird.jpg").read_bytes() == b"photo"
