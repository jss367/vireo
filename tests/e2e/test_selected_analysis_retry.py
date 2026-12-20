"""Selected analysis stays observable and separate from decisions."""

import re

import pytest
from playwright.sync_api import expect

from e2e.module_pages import install_page_module_exposure
from e2e.test_pipeline_review_species import _write_predictionless_pipeline_cache


@pytest.fixture
def page(browser, page):
    """Pipeline Review's modules as ``pageModules.<file>`` and its state as
    ``pipelineReviewState`` after every navigation to it (see
    module_pages.py). Asks for ``browser`` first, as conftest's ``page``
    does, so the browser launches before ``live_server`` moves HOME."""
    return install_page_module_exposure(page, "pipeline-review", "pipelineReviewState")


def _open_review(live_server, page):
    ids = live_server["data"]["photos"][:3]
    _write_predictionless_pipeline_cache(live_server, ids)
    page.goto(f"{live_server['url']}/pipeline/review")
    page.wait_for_function("pipelineReviewState.pipelineResults && pipelineReviewState.pipelineResults.photos.length === 3")
    page.evaluate("pid => pageModules.groupSession.openGroupReview(0, 0, pid)", ids[0])
    page.wait_for_function("pageModules.groupSession.grmState && pageModules.groupSession.grmState.seeded")
    return ids


def _install_retry(live_server, page, ids, *, failed=False, held=False, workspace_mismatch=False,
                   delay_refresh=False, preview_workspace_mismatch=False, deferred_refresh=False, failed_refresh=False):
    state = {"submitted": [], "previews": [], "polls": 0, "terminal": False, "cancelled": False, "refresh_held": [],
             "refreshes": 0, "refresh_failed": failed_refresh}
    workspace_id = live_server["db"].active_workspace_id

    def readiness(route):
        selected = route.request.post_data_json["photo_ids"]
        state["previews"].append(selected)
        photos = [{"photo_id": pid, "filename": f"selected-{pid}.jpg",
                   "status": "complete" if state["terminal"] and not failed else "incomplete",
                   "reasons": ["missing_subject_mask"], "eligible": state["terminal"] and not failed,
                   "explanation": "Subject analysis complete." if state["terminal"] and not failed else
                   "Subject analysis incomplete — segmentation missing; historical cause unknown.",
                   "required_stages": [] if state["terminal"] and not failed else ["segmentation"],
                   "last_attempt": {"photo_id": pid, "status": "failed", "stage": "segmentation",
                                    "error": "Mask could not be produced"} if failed and state["terminal"] else None,
                   "provenance": {}} for pid in selected]
        route.fulfill(json={"workspace_id": workspace_id + 100 if preview_workspace_mismatch else workspace_id, "count": len(photos),
                            "max_selected_photos": 200, "photos": photos})

    def submit(route):
        state["submitted"].append(route.request.post_data_json)
        route.fulfill(json={"job_id": "selected-analysis-test", "photo_ids": ids[:1]})

    def progress(route):
        state["polls"] += 1
        state["terminal"] = state["cancelled"] or (not held and state["polls"] > 1)
        status = "cancelled" if state["cancelled"] else "completed" if state["terminal"] else "running"
        route.fulfill(json={"status": status, "progress": {"total": 1, "current": int(state["terminal"]),
                                                          "current_file": f"selected-{ids[0]}.jpg", "phase": "Segmentation"},
                            "result": {"photos": [{"photo_id": ids[0], "status": "failed" if failed else "complete"}],
                                       "review_refresh": {"status": "failed" if state["refresh_failed"] else
                                                          "deferred" if deferred_refresh else "complete",
                                                          "error": "Disk full" if state["refresh_failed"] else None}}})

    def cancel(route):
        state["cancelled"] = True
        route.fulfill(json={"cancelled": True})

    def refresh(route):
        state["refreshes"] += 1
        response = route.fetch()
        data = response.json()
        data["workspace_id"] = workspace_id + 100 if workspace_mismatch else workspace_id
        if not failed:
            data["results"]["photos"][0]["subject_tenengrad"] = 777
            data["results"]["photos"][0]["analysis_status"] = "complete"
        if delay_refresh:
            state["refresh_held"].append((route, data))
            page.evaluate("document.getElementById('analysisRetryPhotos').dataset.refreshHeld = '1'")
        else:
            route.fulfill(json=data)

    page.route("**/api/photos/analysis-readiness", readiness)
    page.route("**/api/photos/analysis-retry", submit)
    page.route("**/api/jobs/selected-analysis-test", progress)
    page.route("**/api/jobs/selected-analysis-test/cancel", cancel)
    # The retry refreshes the saved review; the readiness request a page
    # load also makes carries no results and goes to the server untouched.
    page.route(re.compile(r"/api/pipeline/page-init\?include=results$"), refresh)
    return state


def test_large_selection_batches_preview_and_refresh_around_one_retry(live_server, page):
    ids = _open_review(live_server, page)
    state = _install_retry(live_server, page, ids)
    selection = list(range(1, 402))
    batches = [selection[:200], selection[200:400], selection[400:]]
    page.evaluate("ids => pageModules.analysisRetry.openAnalysisRetry(ids)", selection)
    expect(page.locator("#analysisRetryPhotos li")).to_have_count(len(selection))
    assert state["previews"] == batches
    page.locator("#analysisRetryStart").click()
    expect(page.locator("#analysisRetryStart")).to_have_text("Refresh saved suggestions")
    assert [body["photo_ids"] for body in state["submitted"]] == [selection]
    assert state["previews"] == batches * 2
    expect(page.locator("#analysisRetryPhotos li")).to_have_count(len(selection))


def test_retry_previews_exact_selection_and_refreshes_without_losing_staged_flags(live_server, page):
    ids = _open_review(live_server, page)
    state = _install_retry(live_server, page, ids)
    page.evaluate("ids => pageModules.groupChanges.grmMovePick([ids[1]])", ids)
    page.locator("#grmAnalysisRetryAction").click()
    expect(page.locator("#analysisRetryPhotos li")).to_have_count(1)
    expect(page.locator("#analysisRetryPhotos")).to_contain_text("segmentation missing; historical cause unknown")
    expect(page.locator("#analysisRetryPhotos")).not_to_contain_text(f"selected-{ids[1]}.jpg")
    page.locator("#analysisRetryStart").click()
    expect(page.locator("#analysisRetryStatus")).to_contain_text("1 ready for comparison")
    expect(page.locator("#analysisRetryStatus")).to_contain_text("0 without current subject measurements")
    assert state["submitted"] == [{"photo_ids": [ids[0]], "expected_workspace_id": live_server["db"].active_workspace_id}]
    assert page.evaluate("pid => pageModules.inspection.findPhotoInResults(pid).subject_tenengrad", ids[0]) == 777
    assert page.evaluate("pid => pageModules.groupSession.grmState.picks.has(pid)", ids[1])
    assert live_server["db"].photos.get(ids[1])["flag"] == "none"
    expect(page.locator("#analysisRetryStart")).to_have_text("Refresh saved suggestions")
    expect(page.locator("#analysisRetryStart")).to_be_enabled()


def test_failed_analysis_displays_recorded_error_and_allows_retry(live_server, page):
    ids = _open_review(live_server, page)
    _install_retry(live_server, page, ids, failed=True)
    page.locator("#grmAnalysisRetryAction").click()
    page.locator("#analysisRetryStart").click()
    expect(page.locator("#analysisRetryStatus")).to_contain_text("1 failed")
    expect(page.locator("#analysisRetryPhotos")).to_contain_text("Mask could not be produced")
    expect(page.locator("#analysisRetryStart")).to_be_enabled()
    assert page.evaluate("pid => pageModules.inspection.findPhotoInResults(pid).label", ids[0]) == "REVIEW"


def test_cancelled_analysis_keeps_the_selection_and_allows_another_attempt(live_server, page):
    ids = _open_review(live_server, page)
    state = _install_retry(live_server, page, ids, held=True, failed=True)
    page.locator("#grmAnalysisRetryAction").click()
    page.locator("#analysisRetryStart").click()
    expect(page.locator("#analysisRetryStatus")).to_contain_text("Segmentation")
    page.locator("#analysisRetryCancel").click()
    expect(page.locator("#analysisRetryStatus")).to_contain_text("Analysis cancelled")
    expect(page.locator("#analysisRetryStart")).to_be_enabled()
    assert state["submitted"][0]["photo_ids"] == [ids[0]]


def test_retry_refuses_to_refresh_from_another_workspace(live_server, page):
    ids = _open_review(live_server, page)
    _install_retry(live_server, page, ids, workspace_mismatch=True)
    before = page.evaluate("pid => pageModules.inspection.findPhotoInResults(pid).subject_tenengrad ?? null", ids[0])
    page.locator("#grmAnalysisRetryAction").click()
    page.locator("#analysisRetryStart").click()
    expect(page.locator("#analysisRetryStatus")).to_contain_text("active workspace changed")
    assert page.evaluate("pid => pageModules.inspection.findPhotoInResults(pid).subject_tenengrad ?? null", ids[0]) == before


def test_scope_change_after_preview_cannot_retry_hidden_photos(live_server, page):
    ids = _open_review(live_server, page)
    state = _install_retry(live_server, page, ids)
    page.locator("#grmAnalysisRetryAction").click()
    expect(page.locator("#analysisRetryStart")).to_be_enabled()
    page.evaluate("ids => { pageModules.groupSession.closeGroupReview(true); pipelineReviewState.reviewScopeMode = 'folder'; pipelineReviewState.reviewScopePhotoIds = new Set([ids[1]]); }", ids)
    page.locator("#analysisRetryStart").click()
    expect(page.locator("#analysisRetryStatus")).to_contain_text("selection or view changed")
    assert state["submitted"] == []


def test_closing_while_submit_is_pending_does_not_change_job_targets(live_server, page):
    ids = _open_review(live_server, page)
    state = _install_retry(live_server, page, ids)
    pending = []
    page.route("**/api/photos/analysis-retry", lambda route: pending.append(route))
    page.locator("#grmAnalysisRetryAction").click()
    with page.expect_request("**/api/photos/analysis-retry"):
        page.locator("#analysisRetryStart").click()
    page.locator("#analysisRetryClose").click()
    page.evaluate("pid => pageModules.groupRender.grmSelect(pid, 'replace')", ids[1])
    page.locator("#grmAnalysisRetryAction").click()
    expect(page.locator("#analysisRetryPhotos")).to_contain_text(f"selected-{ids[0]}.jpg")
    assert len(pending) == 1
    assert pending[0].request.post_data_json["photo_ids"] == [ids[0]]
    pending[0].fulfill(json={"job_id": "selected-analysis-test", "photo_ids": [ids[0]]})
    expect(page.locator("#analysisRetryStatus")).to_contain_text("1 ready for comparison")
    assert state["polls"] >= 2


@pytest.mark.parametrize(("flag", "confirmation", "label"), [
    ("rejected", "confirmed", "REJECT"), ("flagged", "unverified", "REVIEW"),
])
def test_decision_changed_during_view_refresh_wins_over_the_old_response(live_server, page, flag, confirmation, label):
    ids = _open_review(live_server, page)
    state = _install_retry(live_server, page, ids, delay_refresh=True)
    page.locator("#grmAnalysisRetryAction").click()
    page.locator("#analysisRetryStart").click()
    expect(page.locator("#analysisRetryStatus")).to_contain_text("Reloading current analysis")
    expect(page.locator("#analysisRetryPhotos")).to_have_attribute("data-refresh-held", "1")
    # A later user action in this page must win even if the response was read earlier.
    page.evaluate("""([id, flag, confirmation]) => {
        const photo = pageModules.inspection.findPhotoInResults(id);
        pageModules.flags.updatePipelineReviewPhotoFlag(photo, flag, confirmation);
        photo.rating = 2;
    }""", [ids[0], flag, confirmation])
    assert len(state["refresh_held"]) == 1
    route, payload = state["refresh_held"][0]
    route.fulfill(json=payload)
    expect(page.locator("#analysisRetryStatus")).not_to_contain_text("Reloading current analysis")
    assert page.evaluate("pid => pageModules.inspection.findPhotoInResults(pid).flag", ids[0]) == flag
    assert page.evaluate("pid => pageModules.inspection.findPhotoInResults(pid).rating", ids[0]) == 2
    assert page.evaluate("pid => pageModules.inspection.findPhotoInResults(pid).label", ids[0]) == label
    assert page.evaluate("pid => pageModules.inspection.findPhotoInResults(pid).subject_tenengrad", ids[0]) == 777


def test_read_only_regrouped_view_can_explain_but_cannot_start_retry(live_server, page):
    ids = _open_review(live_server, page)
    state = _install_retry(live_server, page, ids)
    page.evaluate("pipelineReviewState.reviewScopeRegrouped = true")
    page.locator("#grmAnalysisRetryAction").click()
    expect(page.locator("#analysisRetryPhotos li")).to_have_count(1)
    expect(page.locator("#analysisRetryStatus")).to_contain_text("regrouped view is read-only")
    expect(page.locator("#analysisRetryStart")).to_be_disabled()
    assert state["submitted"] == []


def test_preview_cannot_adopt_another_workspace_for_shared_photos(live_server, page):
    ids = _open_review(live_server, page)
    state = _install_retry(live_server, page, ids, preview_workspace_mismatch=True)
    page.locator("#grmAnalysisRetryAction").click()
    expect(page.locator("#analysisRetryStatus")).to_contain_text("active workspace changed")
    expect(page.locator("#analysisRetryStart")).to_be_disabled()
    assert page.evaluate("pageModules.analysisRetry.reviewAnalysisRetry.workspaceId") == live_server["db"].active_workspace_id
    assert state["submitted"] == []


def test_scope_change_while_submission_pending_does_not_overlay_regrouped_scores(live_server, page):
    ids = _open_review(live_server, page)
    state = _install_retry(live_server, page, ids)
    pending = []
    page.route("**/api/photos/analysis-retry", lambda route: pending.append(route))
    page.locator("#grmAnalysisRetryAction").click()
    with page.expect_request("**/api/photos/analysis-retry"):
        page.locator("#analysisRetryStart").click()
    page.locator("#analysisRetryClose").click()
    page.evaluate("""pid => {
        pageModules.groupSession.closeGroupReview(true);
        pipelineReviewState.pipelineResults = structuredClone(pipelineReviewState.pipelineResults);
        pipelineReviewState.reviewScopeRegrouped = true;
        pipelineReviewState.reviewScopeRequestSeq++;
        const photo = pageModules.inspection.findPhotoInResults(pid);
        photo.subject_tenengrad = 999;
        photo.quality_composite = .123;
        photo.label = 'REJECT';
    }""", ids[0])
    pending[0].fulfill(json={"job_id": "selected-analysis-test", "photo_ids": [ids[0]]})
    expect(page.locator("#analysisRetryBanner")).to_contain_text("view changed during analysis")
    assert page.evaluate("pid => pageModules.inspection.findPhotoInResults(pid).subject_tenengrad", ids[0]) == 999
    assert page.evaluate("pid => pageModules.inspection.findPhotoInResults(pid).quality_composite", ids[0]) == .123
    assert page.evaluate("pid => pageModules.inspection.findPhotoInResults(pid).label", ids[0]) == "REJECT"
    assert state["refreshes"] == 0


def test_partial_cancel_explains_deferred_refresh_then_shows_published_analysis(live_server, page):
    ids = _open_review(live_server, page)
    state = _install_retry(live_server, page, ids, held=True, delay_refresh=True, deferred_refresh=True)
    page.locator("#grmAnalysisRetryAction").click()
    page.locator("#analysisRetryStart").click()
    expect(page.locator("#analysisRetryStatus")).to_contain_text("Segmentation")
    page.locator("#analysisRetryCancel").click()
    expect(page.locator("#analysisRetryStatus")).to_contain_text("Analysis cancelled")
    expect(page.locator("#analysisRetryStatus")).to_contain_text("Waiting for the current regroup")
    expect(page.locator("#analysisRetryPhotos")).to_have_attribute("data-refresh-held", "1")
    assert len(state["refresh_held"]) == 1
    route, payload = state["refresh_held"][0]
    route.fulfill(json=payload)
    expect(page.locator("#analysisRetryStatus")).not_to_contain_text("Waiting for the current regroup")
    assert page.evaluate("pid => pageModules.inspection.findPhotoInResults(pid).subject_tenengrad", ids[0]) == 777
    assert page.evaluate("pid => pageModules.inspection.findPhotoInResults(pid).analysis_status", ids[0]) == "complete"
    expect(page.locator("#analysisRetryStart")).to_have_text("Refresh saved suggestions")
    expect(page.locator("#analysisRetryStart")).to_be_enabled()


def test_failed_saved_refresh_is_explicit_and_can_retry_without_model_work(live_server, page):
    ids = _open_review(live_server, page)
    state = _install_retry(live_server, page, ids, failed_refresh=True)
    page.locator("#grmAnalysisRetryAction").click()
    page.locator("#analysisRetryStart").click()
    expect(page.locator("#analysisRetryStatus")).to_contain_text("Saved suggestions could not refresh: Disk full")
    expect(page.locator("#analysisRetryStart")).to_be_enabled()
    assert page.evaluate("pageModules.analysisRetry.reviewAnalysisRetry.readiness.photos[0].required_stages") == []
    expect(page.locator("#analysisRetryStart")).to_have_text("Refresh saved suggestions")
    state["refresh_failed"] = False
    page.locator("#analysisRetryStart").click()
    page.wait_for_function("pageModules.analysisRetry.reviewAnalysisRetry.jobId === null && !pageModules.analysisRetry.reviewAnalysisRetry.submitting")
    expect(page.locator("#analysisRetryStart")).to_be_enabled()
    expect(page.locator("#analysisRetryStatus")).to_contain_text("1 ready for comparison")
    expect(page.locator("#analysisRetryStatus")).not_to_contain_text("could not refresh")
    assert len(state["submitted"]) == 2


def test_refresh_only_recovery_survives_another_selection_and_page_reload(live_server, page):
    ids = _open_review(live_server, page)
    state = _install_retry(live_server, page, ids, failed_refresh=True)
    page.locator("#grmAnalysisRetryAction").click()
    page.locator("#analysisRetryStart").click()
    expect(page.locator("#analysisRetryStatus")).to_contain_text("Saved suggestions could not refresh")
    expect(page.locator("#analysisRetryStart")).to_be_enabled()
    page.locator("#analysisRetryClose").click()
    page.evaluate("pid => pageModules.groupRender.grmSelect(pid, 'replace')", ids[1])
    page.locator("#grmAnalysisRetryAction").click()
    expect(page.locator("#analysisRetryStart")).to_have_text("Refresh saved suggestions")
    page.locator("#analysisRetryClose").click()
    page.reload()
    page.wait_for_function("pipelineReviewState.pipelineResults && pipelineReviewState.pipelineResults.photos.length === 3")
    page.evaluate("pid => pageModules.groupSession.openGroupReview(0, 0, pid)", ids[0])
    page.wait_for_function("pageModules.groupSession.grmState && pageModules.groupSession.grmState.seeded")
    page.locator("#grmAnalysisRetryAction").click()
    expect(page.locator("#analysisRetryStatus")).to_contain_text("without running analysis again")
    expect(page.locator("#analysisRetryStart")).to_be_enabled()
    assert page.evaluate("pageModules.analysisRetry.reviewAnalysisRetry.readiness.photos[0].required_stages") == []
    state["refresh_failed"] = False
    page.locator("#analysisRetryStart").click()
    page.wait_for_function("pageModules.analysisRetry.reviewAnalysisRetry.jobId === null && !pageModules.analysisRetry.reviewAnalysisRetry.submitting")
    expect(page.locator("#analysisRetryStatus")).not_to_contain_text("could not refresh")
    assert state["submitted"][-1]["photo_ids"] == [ids[0]]
    assert len(state["submitted"]) == 2
