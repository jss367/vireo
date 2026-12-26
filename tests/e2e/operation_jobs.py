"""Playwright responses for operations whose result is fetched after launch."""

from uuid import uuid4


def complete_job(route, report, *, progress=None):
    job_id = uuid4().hex
    page = route.request.frame.page
    path = f"**/api/jobs/{job_id}"
    page.route(path, lambda poll: poll.fulfill(json={
        "id": job_id, "status": "completed", "result": {"response_status": 200},
    }), times=1)
    if progress:
        # Playwright tries the most recently registered handler first.
        page.route(path, lambda poll: poll.fulfill(json={
            "id": job_id, "status": "running", "progress": progress,
        }), times=1)
    page.route(path + "/reports/response", lambda result: result.fulfill(json=report), times=1)
    route.fulfill(status=202, json={"job_id": job_id, "joined": False})


def finish_cleanup(route, *, resolved=(), skipped=(), trashed=0, failed=(), missing=(), error="", progress=None):
    body = route.request.post_data_json
    targets = body.get("photo_ids", [pid for group in resolved for pid in group["loser_ids"]])
    completed = trashed + len(failed) + len(missing)
    complete_job(route, {
        "resolved": resolved, "skipped": skipped, "error": error,
        "trash": {"completed": completed, "total": len(targets), "trashed": trashed,
                  "failed": failed, "skipped": missing},
    }, progress=progress)
