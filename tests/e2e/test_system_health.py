"""System Health entry points, check isolation, privacy and repair flows."""

from datetime import UTC, datetime

from playwright.sync_api import expect


def _checks(page):
    answers = {
        "system/catalog-health": {"status": "ok"},
        "system/disk-health": {
            location: {"free": 50 * 1024**3, "capacity": 100 * 1024**3}
            for location in ("catalog", "media", "thumbnails", "models")
        },
        "catalog-backups": {
            "last_backup_at": datetime.now(UTC).isoformat(), "daily_enabled": True,
            "directory": "/private/secret-backup",
        },
        "folders/missing": [],
        "sync/status": {"pending_count": 0, "pending_photo_count": 0},
        "models/status": {
            "classification": {"ready": True, "model_name": "secret-model"},
            "available_models": [{"state": "ok"}],
        },
        "exiftool/status": {"available": True, "version": "13.0", "path": "/private/secret-tool"},
    }
    for key in answers:
        page.route("**/api/" + key, lambda route: route.fulfill(json=answers[route.request.url.split("/api/")[1]]))
    return answers


def test_help_opens_health_and_shares_only_previewed_summary(page, live_server):
    page.goto(live_server["url"] + "/logs")
    page.keyboard.press("F1")
    answers = _checks(page)
    page.get_by_role("link", name="Check System Health").click()
    expect(page.locator("#healthOverview")).to_contain_text("No issues detected")
    expect(page.locator('.health-list [data-status="ok"]')).to_have_count(7)
    answers["folders/missing"] = [{"id": 1, "path": "/private/secret-folder", "photo_count": 42}]
    answers["system/disk-health"]["catalog"]["free"] = 2 * 1024**3
    answers["catalog-backups"]["last_backup_at"] = None
    answers["models/status"]["available_models"][0]["state"] = "incomplete"
    answers["sync/status"] = {"pending_count": 3, "pending_photo_count": 2}
    page.locator("#checkAgain").click()
    expect(page.locator("#healthOverview")).to_contain_text("5 items to review")
    expect(page.locator("#check-disk")).to_contain_text("Low space")
    expect(page.locator("#check-folders")).to_contain_text("1 folder was offline")
    expect(page.locator("#check-models")).to_contain_text("Repair")
    page.locator("#summaryDetails summary").click()
    page.evaluate("""Object.defineProperty(navigator, 'clipboard', {
        value: {writeText: async text => { window.copied = text; }}
    })""")
    page.locator("#copySummary").click()
    expect(page.locator("#copyStatus")).to_have_text("Summary copied.")
    copied = page.evaluate("window.copied")
    assert copied == page.locator("#healthSummary").text_content()
    assert "3 pending" in copied and "1 offline" in copied
    assert "secret" not in copied and "/private" not in copied
    page.get_by_role("button", name="Report issue").click()
    expect(page.locator("#reportModal")).to_be_visible()
    expect(page.locator("#reportDiagnostics")).not_to_be_checked()
    expect(page.locator("#reportDescription")).to_be_empty()


def test_partial_failure_retry_and_recovery_link(page, live_server):
    answers = _checks(page)
    answers["system/catalog-health"]["status"] = "busy"
    page.route("**/api/exiftool/status", lambda route: route.fulfill(status=503, body="secret-error"))
    page.goto(live_server["url"] + "/system-health")
    expect(page.locator("#healthOverview")).to_contain_text("2 checks incomplete")
    expect(page.locator("#check-catalog")).to_contain_text("busy")
    expect(page.locator("#check-exiftool")).to_contain_text("Unknown")
    expect(page.locator("#check-disk")).to_have_attribute("data-status", "ok")
    expect(page.locator("#healthSummary")).not_to_contain_text("secret-error")
    answers["system/catalog-health"]["status"] = "failed"
    page.route("**/api/exiftool/status", lambda route: route.fulfill(json={"available": False}))
    page.locator("#checkAgain").click()
    expect(page.locator("#healthOverview")).to_contain_text("2 items to review")
    expect(page.locator("#check-catalog")).to_contain_text("detected damage")
    expect(page.locator("#check-exiftool")).to_contain_text("Install ExifTool")
    page.locator("#check-catalog a").click()
    expect(page.locator("#catalogBackupsSection")).to_be_visible()


def test_workspace_checks_open_existing_review_dialogs(page, live_server):
    page.goto(live_server["url"] + "/system-health")
    expect(page.locator("#checkAgain")).to_be_enabled(timeout=25000)
    expect(page.locator("#check-catalog")).to_have_attribute("data-status", "ok")
    expect(page.locator('.health-list [data-status="unknown"]')).to_have_count(0)
    page.locator("#check-folders button").click()
    expect(page.locator("#missingFoldersModal")).to_be_visible()
    page.locator("#missingFoldersModal").get_by_role("button", name="Close").click()
    page.route("**/api/sync/status", lambda route: route.fulfill(json={"pending_count": 1, "pending_photo_count": 1}))
    page.locator("#checkAgain").click()
    page.locator("#reviewSync").click()
    expect(page.locator("#syncPreviewOverlay")).to_be_visible()


def test_optional_models_stale_backups_and_manual_copy(page, live_server):
    answers = _checks(page)
    answers["models/status"]["classification"] = {"ready": False, "model_ready": False}
    answers["catalog-backups"]["last_backup_at"] = "2020-01-01T00:00:00Z"
    page.goto(live_server["url"] + "/system-health")
    expect(page.locator("#healthOverview")).to_contain_text("1 item to review")
    expect(page.locator("#check-models")).to_contain_text("Info")
    expect(page.locator("#check-backups")).to_contain_text("More than two days")
    page.locator("#summaryDetails summary").click()
    page.evaluate("Object.defineProperty(navigator, 'clipboard', {value: undefined})")
    page.locator("#copySummary").click()
    expect(page.locator("#copyStatus")).to_contain_text("Copy command")
    assert page.evaluate("getSelection().toString()") == page.locator("#healthSummary").text_content()
    answers["models/status"]["classification"]["model_ready"] = True
    page.locator("#checkAgain").click()
    page.get_by_role("link", name="Choose labels").click()
    expect(page.locator("#labelsContent")).to_be_visible()


def test_timeout_and_unverified_model_cannot_look_healthy(page, live_server):
    answers = _checks(page)
    answers["system/catalog-health"]["status"] = "timeout"
    answers["models/status"]["available_models"][0]["state"] = "unverified"
    page.goto(live_server["url"] + "/system-health")
    expect(page.locator("#healthOverview")).to_contain_text("1 item to review · 1 check incomplete")
    expect(page.locator("#check-catalog")).to_have_attribute("data-status", "unknown")
    expect(page.locator("#check-models")).to_contain_text("Verify all models")
    expect(page.locator("#checkAgain")).to_be_enabled()
