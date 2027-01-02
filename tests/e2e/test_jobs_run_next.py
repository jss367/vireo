"""Waiting jobs on the Jobs page: what they wait for, and Run next."""

import re
import threading

from job_runner.turns import StepAside
from playwright.sync_api import expect
from testing.waits import synchronization_timeout

WAIT = synchronization_timeout(20)


def _comparison(live_server, release, started=None):
    """A real job in the comparison lane that works until ``release`` is set."""
    runner = live_server["app"]._job_runner

    def work(job):
        with runner.turn(job["id"], "comparison") as turn:
            if started:
                started.set()
            while not release.wait(0.01):
                try:
                    turn.checkpoint()
                except StepAside:
                    turn.step_aside()

    return runner.start("representatives", work, workspace_id=live_server["db"].catalog_key)


def test_run_next_puts_a_waiting_job_ahead_of_the_running_one(live_server, page):
    releases = [threading.Event() for _ in range(3)]
    try:
        started = threading.Event()
        first = _comparison(live_server, releases[0], started)
        assert started.wait(WAIT)
        second, third = (_comparison(live_server, release) for release in releases[1:])
        page.goto(f"{live_server['url']}/jobs?job={third}")
        queue = page.locator("#queueList")
        expect(page.locator("#queueHeader")).to_have_text("Queue (2)")
        expect(queue.locator("[data-job-id]").first).to_have_attribute("data-job-id", second)
        expect(queue.locator(".selected")).to_have_attribute("data-job-id", third)
        expect(page.locator(f'#activeList [data-job-id="{first}"]')).to_be_visible()
        expect(page.locator(f'#activeList [data-job-id="{third}"]')).to_have_count(0)
        expect(page.locator("#jobsExcluded")).to_be_hidden()
        detail = page.locator("#jobDetailPane")
        status = detail.locator(".job-detail-status").first
        expect(status).to_have_text("Waiting")
        expect(detail.locator(".job-turn-note")).to_contain_text("Waiting for another")
        run_next = detail.get_by_role("button", name="Run next")
        run_next.click()
        expect(status).to_have_text("Running")
        expect(page.locator("#activeList .job-list-item.selected")).to_have_attribute("data-job-id", third)
        expect(queue.locator(f'[data-job-id="{first}"]')).to_be_visible()
        expect(run_next).to_have_count(0)
        row = page.locator(f'.job-list-item[data-job-id="{first}"]')
        expect(row).to_contain_text("Goes ahead on its own when that finishes.")
        expect(row.locator(".job-list-item-dot")).to_have_class(re.compile(r"\bwaiting\b"))

        releases[2].set()
        expect(row.locator(".job-list-item-dot")).to_have_class(re.compile(r"\brunning\b"))
        expect(page.locator(f'.job-list-item[data-job-id="{second}"]')).to_contain_text("Waiting for")
    finally:
        for release in releases:
            release.set()


def test_hold_new_jobs_in_this_tab_and_release_after_a_different_type(live_server, page, tmp_path):
    release = threading.Event()
    parent = _comparison(live_server, release)
    root = tmp_path / "scan"
    root.mkdir()
    try:
        page.goto(live_server["url"] + "/jobs?view=queue")
        page.locator("#holdNewJobs").check()
        page.goto(live_server["url"] + "/library")
        expect(page.locator("#queueModeLink")).to_be_visible()
        job = page.evaluate("""async root => (await fetch('/api/jobs/scan', {
            method:'POST', headers:{'Content-Type':'application/json'}, body:JSON.stringify({root})
        })).json()""", str(root))
        child = job["job_id"]
        page.locator("#queueModeLink").click()
        expect(page.locator("#queueList")).to_contain_text("On hold")
        page.locator("#holdNewJobs").uncheck()
        expect(page.locator("#queueModeLink")).to_be_hidden()
        page.locator(f'[data-job-timing="{child}"]').click()
        page.locator("#jobTimingChoice").select_option(parent)
        page.locator("#jobTiming").get_by_role("button", name="Save").click()
        expect(page.locator("#queueList")).to_contain_text("finish successfully")
        release.set()
        expect(page.locator("#queueList")).to_contain_text("Nothing queued.", timeout=15000)
        expect(page.locator(f'#historyList [data-job-id="{child}"]')).to_be_visible(timeout=15000)
    finally:
        release.set()
