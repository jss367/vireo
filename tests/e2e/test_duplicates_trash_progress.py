"""E2E coverage for visible, batched duplicate-file trash progress."""

import json

from playwright.sync_api import expect
from services import photo_ingest, workspace_folders

from e2e.in_page_dialogs import (
    DESKTOP_NATIVE_DIALOGS,
    DIALOG,
    accept_dialog,
    answer_dialogs,
    dismiss_dialog,
)
from e2e.operation_jobs import finish_cleanup


def _seed_resolved_scan(db, loser_count):
    """Seed resolved groups over real catalog rows; returns the loser ids.

    last-scan drops groups whose ids no longer name the same catalog file,
    so every restored entry must point at a photo that exists.
    """
    fid = workspace_folders.add_folder(db, "/photos")
    proposals = []
    loser_ids = []
    for i in range(loser_count):
        kept_id = photo_ingest.add_photo(
            db, folder_id=fid, filename=f"kept-{i}.jpg", extension=".jpg",
            file_size=1000, file_mtime=100.0, file_hash=f"RESOLVED{i}",
        )
        extra_id = photo_ingest.add_photo(
            db, folder_id=fid, filename=f"extra-{i}.jpg", extension=".jpg",
            file_size=1000, file_mtime=100.0, file_hash=f"RESOLVED{i}",
        )
        loser_ids.append(extra_id)
        proposals.append({
            "file_hash": f"RESOLVED{i}",
            "status": "resolved",
            "winner": {
                "id": kept_id,
                "filename": f"kept-{i}.jpg",
                "path": f"/photos/kept-{i}.jpg",
                "file_size": 1000,
            },
            "losers": [{
                "id": extra_id,
                "filename": f"extra-{i}.jpg",
                "path": f"/photos/extra-{i}.jpg",
                "file_size": 1000,
                "reason": "exact duplicate",
            }],
        })

    result = {
        "group_count": 0,
        "loser_count": 0,
        "resolved_group_count": loser_count,
        "resolved_loser_count": loser_count,
        "proposals": proposals,
    }
    db.conn.execute(
        """INSERT INTO job_history
              (id, type, status, started_at, finished_at, duration, result)
           VALUES (?, 'duplicate-scan', 'completed', ?, ?, 1.0, ?)""",
        (
            "duplicate-trash-progress-test",
            "2026-07-13T10:00:00",
            "2026-07-13T10:00:01",
            json.dumps(result),
        ),
    )
    db.conn.commit()
    return loser_ids


def test_trash_all_reports_progress_and_uses_small_batches(live_server, page, monkeypatch):
    """The worker processes one selection in bounded Trash batches."""
    loser_ids = _seed_resolved_scan(live_server["db"], loser_count=55)
    from repositories.duplicates import DuplicatesRepository
    from services.trash import TrashService

    # Exercise the real job and its batch boundaries with synthetic files.
    requested_batches = []
    lookup = DuplicatesRepository.loser_candidate_rows

    def candidates(repo, ids):
        requested_batches.append(list(ids))
        return {pid: dict(row, flag="rejected") for pid, row in lookup(repo, ids).items()}

    monkeypatch.setattr(DuplicatesRepository, "loser_candidate_rows", candidates)
    monkeypatch.setattr("audit.confirmed_orphan_ids", lambda db, ids: [])
    monkeypatch.setattr("file_identity.verified_duplicate_file", lambda *args, **kwargs: True)
    monkeypatch.setattr(TrashService, "trash_paths",
                        lambda self, paths, **kwargs: (len(paths), set(paths), []))
    answer_dialogs(page)
    page.goto(f"{live_server['url']}/duplicates")

    expect(page.locator("#trashAllBtn")).to_contain_text("Move 55 extra copies")
    page.locator("#trashAllBtn").click()

    progress = page.locator("#trashAllProgress")
    expect(progress).to_be_visible()
    expect(progress).to_contain_text("Cleanup complete")
    expect(progress).to_contain_text("55 processed")
    expect(progress).to_contain_text("55 moved")
    expect(progress.locator("[role='progressbar']")).to_have_attribute(
        "aria-valuenow", "55",
    )
    expect(page.locator(".dup-card.trashed")).to_have_count(55)
    expect(page.locator("#trashAllBtn")).to_have_count(0)

    assert [len(batch) for batch in requested_batches] == [25, 25, 5]
    assert [pid for batch in requested_batches for pid in batch] == loser_ids


def test_trash_progress_excludes_file_already_missing_from_skipped_count(
    live_server, page
):
    """A ``file already missing`` skip is a terminal DB-only completion —
    the card renders "Cleaned up", not "Skipped". The progress counter
    must agree: it must not fold those entries into the visible
    ``skipped`` count. Otherwise a cleanup of a single already-gone file
    renders ``0 moved · 1 skipped`` above cards that all say
    ``Cleaned up``.
    """
    _seed_resolved_scan(live_server["db"], loser_count=1)

    def handle_trash(route):
        ids = route.request.post_data_json["photo_ids"]
        finish_cleanup(route, missing=[{"id": ids[0], "reason": "file already missing"}])

    page.route("**/api/jobs/duplicate-cleanup", handle_trash)
    answer_dialogs(page)
    page.goto(f"{live_server['url']}/duplicates")

    page.locator("#trashAllBtn").click()

    progress = page.locator("#trashAllProgress")
    expect(progress).to_be_visible()
    expect(progress).to_contain_text("Cleanup complete")
    expect(progress).to_contain_text("0 skipped")
    expect(progress).not_to_contain_text("1 skipped")
    # And the card matches — terminal completion, not skipped.
    expect(page.locator(".dup-card.trashed")).to_have_count(1)


def test_trash_all_asks_before_moving_files_in_the_desktop_app(live_server, page):
    """In the desktop app a native confirm() answers yes without showing
    anything, so "Move N extra copies to Trash" would run on one click."""
    loser_ids = _seed_resolved_scan(live_server["db"], loser_count=2)
    requested = []

    def handle_trash(route):
        ids = route.request.post_data_json["photo_ids"]
        requested.append(ids)
        finish_cleanup(route, trashed=len(ids))

    page.route("**/api/jobs/duplicate-cleanup", handle_trash)
    page.add_init_script(DESKTOP_NATIVE_DIALOGS)
    page.goto(f"{live_server['url']}/duplicates")

    page.locator("#trashAllBtn").click()
    expect(page.locator(f"{DIALOG} h3")).to_have_text(
        "Move 2 files to Trash and remove their entries from Vireo?"
    )
    # Nothing is sent while the question is open, or after it is declined.
    assert requested == []
    assert "recoverable" in dismiss_dialog(page)
    expect(page.locator("#trashAllBtn")).to_be_enabled()
    expect(page.locator(".dup-card.trashed")).to_have_count(0)
    assert requested == []

    page.locator("#trashAllBtn").click()
    accept_dialog(page)
    expect(page.locator(".dup-card.trashed")).to_have_count(2)
    assert requested == [loser_ids]
