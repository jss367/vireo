"""Drive the packaged recovery page without an HTTP server or real user data."""

import subprocess
import sys
from pathlib import Path

import pytest
from playwright.sync_api import expect

ROOT = Path(__file__).resolve().parents[2]


@pytest.fixture
def recovery(browser, tmp_path):
    subprocess.run(
        [sys.executable, str(ROOT / "scripts/build_static.py"), "--outdir", str(tmp_path)],
        check=True, capture_output=True,
    )
    page = browser.new_page(viewport={"width": 770, "height": 740})
    page.add_init_script("""
        window.calls = [];
        const failure = {newer: false, detail: '/private/<img src=x> secret',
          guidance: 'Check your drives.', summary: 'Vireo · Startup failed'};
        window.__TAURI_INTERNALS__ = {invoke: async (command, request) => {
          if (command !== 'startup_recovery') throw new Error('Wrong command');
          window.calls.push(request);
          if (request.action === 'status') return failure;
          if (request.action === 'retry') return window.retryFailure ||
            {...failure, newer: true, guidance: 'Update Vireo.'};
          if (request.action === 'defaults') return {...failure, detail: 'second attempt'};
          if (request.action === 'restore') return {staged: window.confirmed};
          if (request.action === 'backups') {
            if (window.unavailable) throw new Error('Offline tool unavailable');
            return {backups: [
              {name: 'daily-one', kind: 'daily', created_at: '2026-01-01T10:30:00Z', photos: 22, workspaces: 2, restorable: true},
              {name: 'incompatible', restorable: false, not_restorable_reason: 'Too old to restore.'}
            ]};
          }
        }};
    """)
    page.goto((tmp_path / "recovery" / "index.html").as_uri())
    expect(page.locator("#guidance")).to_have_text("Check your drives.")
    try:
        yield page
    finally:
        page.close()


def test_startup_recovery_support_and_retry(recovery):
    page = recovery
    expect(page.locator("#summary")).not_to_contain_text("secret")
    page.locator("summary").click()
    expect(page.locator("#detail")).to_contain_text("secret")
    expect(page.locator("#detail img")).to_have_count(0)
    page.locator("summary").click()
    for action in ["copy", "logs", "report", "defaults"]:
        page.locator(f'[data-action="{action}"]').click()
    expect(page.locator("#detail")).to_have_text("second attempt")
    page.get_by_text("Retry startup").click()
    expect(page.locator("#guidance")).to_have_text("Update Vireo.")
    expect(page.get_by_text("Start with temporary settings")).to_be_hidden()
    expect(page.get_by_text("Download latest Vireo")).to_be_visible()
    page.get_by_text("Review backups").click()
    expect(page.locator("#blocked")).to_contain_text("Update Vireo")
    expect(page.locator('[data-action="restore"]')).to_have_count(0)
    assert page.evaluate("calls.map(c => c.action)") == [
        "status", "copy", "logs", "report", "defaults", "retry", "backups",
    ]


def test_server_mismatch_shows_versions_and_only_relevant_options(recovery):
    page = recovery
    page.evaluate("""window.retryFailure = {
        serverMismatch: true, newer: false, category: 'Vireo needs a matching server',
        detail: 'This app is Vireo 1.2.3. The running server reports version 1.2.2.',
        guidance: 'Quit the other copy of Vireo.', summary: 'Vireo · Server mismatch'
    }""")
    page.get_by_text("Retry startup").click()
    expect(page.locator("h1")).to_have_text("Vireo needs a matching server")
    expect(page.locator("#versions")).to_be_visible()
    expect(page.locator("#versions")).to_contain_text("1.2.3")
    expect(page.locator("#versions")).to_contain_text("1.2.2")
    expect(page.get_by_text("Review backups")).to_be_hidden()
    expect(page.get_by_text("Start with temporary settings")).to_be_hidden()
    expect(page.get_by_text("Download latest Vireo")).to_be_hidden()
    expect(page.get_by_text("Quit Vireo")).to_be_enabled()
    page.evaluate("window.retryFailure = null")
    page.get_by_text("Retry startup").click()
    expect(page.locator("#versions")).to_be_hidden()
    expect(page.get_by_text("Review backups")).to_be_visible()
    expect(page.get_by_text("Download latest Vireo")).to_be_visible()


def test_backup_review_cancel_then_stage(recovery):
    page = recovery
    page.get_by_text("Review backups").click()
    expect(page.locator("#backups")).to_contain_text("22 photos")
    expect(page.locator("#backups")).to_contain_text("Too old to restore")
    restore = page.locator('[data-action="restore"]')
    expect(restore).to_have_count(1)
    assert page.evaluate("calls.length") == 2
    restore.click()
    expect(page.locator("#inventory")).to_be_visible()
    expect(page.locator("#status")).to_be_empty()
    page.evaluate("window.confirmed = true")
    restore.click()
    expect(page.locator("#status")).to_contain_text("Backup verified")
    expect(page.locator("#inventory")).to_be_hidden()
    assert page.evaluate("calls.at(-1)") == {"action": "restore", "name": "daily-one"}


def test_broken_helper_leaves_native_options_usable(recovery):
    recovery.evaluate("window.unavailable = true")
    recovery.get_by_text("Review backups").click()
    expect(recovery.locator("#status")).to_contain_text("Offline tool unavailable")
    expect(recovery.get_by_text("Open backup folder")).to_be_enabled()
    expect(recovery.get_by_text("Retry startup")).to_be_enabled()
