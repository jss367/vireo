"""Regression: the bottom-panel log stream must not do O(n) work per line.

Root cause of the "UI frozen while a long job runs" report: every live SSE
log line ran the full ``lpApplyFilter()`` re-scan (querySelectorAll over all
~200 line nodes + a style write on each) plus a forced auto-scroll reflow.
At the pipeline's log rate, sustained for hours, this saturates the renderer
main thread even though the Flask backend stays fast.

The live (non-bulk) path must coalesce rendering so a burst of N lines does
NOT trigger N full re-filters. ``addLpLine`` is exercised directly because
the SSE handler calls it verbatim: ``addLpLine(JSON.parse(e.data))``.
"""


from playwright.sync_api import expect


def _drive_log_burst(page, live_server, n):
    """Load /browse, wrap lpApplyFilter to count, fire N live log lines."""
    page.goto(f"{live_server['url']}/library")
    # Navbar IIFE defines window.addLpLine / window.lpApplyFilter at load.
    page.wait_for_function("typeof window.addLpLine === 'function'")
    page.wait_for_function("typeof window.lpApplyFilter === 'function'")

    page.evaluate(
        """(n) => {
            // Count full re-filter passes. addLpLine calls the bare
            // identifier `lpApplyFilter`, which resolves to this global,
            // so wrapping here intercepts the hot-path invocation.
            window.__filterCalls = 0;
            const orig = window.lpApplyFilter;
            window.lpApplyFilter = function () {
                window.__filterCalls++;
                return orig.apply(this, arguments);
            };
            const now = Date.now() / 1000;
            for (let i = 0; i < n; i++) {
                // Exactly what the SSE 'log' handler passes: single arg,
                // non-bulk -> the live render path under test.
                window.addLpLine({
                    time: now + i * 0.001,
                    level: 'INFO',
                    message: 'burst line ' + i,
                });
            }
        }""",
        n,
    )


def test_live_log_burst_does_not_refilter_per_line(live_server, page):
    """300 streamed lines must not cause 300 full lpApplyFilter re-scans."""
    n = 300
    _drive_log_burst(page, live_server, n)

    # Wait for the coalesced render to settle. Checking the cap alone is
    # racy: the navbar backfills startup logs via the bulk path on load,
    # so lpCount can already read '200' before the injected burst's rAF
    # flush runs. Also require the newest injected line to be present,
    # which can only be true after the burst flushed. The server's own
    # request log streams into the same panel, so a real line can follow the
    # burst at any moment: the burst's newest line is looked for among the
    # lines shown, and everything is read in the call that finds it.
    result = page.wait_for_function(
        """() => {
            const els = Array.from(
                document.querySelectorAll('#lpContent .lp-line'));
            const countText = document.getElementById('lpCount').textContent;
            if (countText !== els.filter(el => el.style.display !== 'none').length + ' of 200') return null;
            if (!els.some(el => el.textContent.includes('burst line 299'))) {
                return null;
            }
            return {filterCalls: window.__filterCalls, lineCount: els.length};
        }"""
    ).json_value()
    filter_calls = result["filterCalls"]

    # Bound preserved by the fix.
    assert result["lineCount"] == 200, (
        f"DOM not capped at 200: {result['lineCount']}"
    )

    # The actual regression assertion: the expensive O(n) re-filter must be
    # coalesced, not run once per streamed line. A few rAF-batched flushes
    # are fine; one-per-line (== n) is the bug.
    assert filter_calls <= 5, (
        f"lpApplyFilter ran {filter_calls} times for {n} streamed lines "
        f"— per-line O(n) re-render (renderer-freeze bug) is present"
    )


def test_backgrounded_tab_burst_stays_bounded(live_server, page):
    """A long job logging into a hidden tab must not blow up.

    requestAnimationFrame is paused while a tab is hidden/minimized, but
    the EventSource keeps delivering, so addLpLine keeps enqueuing. The
    pending queue must stay bounded (capped on enqueue) and must schedule
    exactly one flush no matter how many lines arrive while paused — then
    resume correctly (DOM capped, newest kept, oldest dropped) when the
    tab becomes visible again.
    """
    page.goto(f"{live_server['url']}/library")
    page.wait_for_function("typeof window.addLpLine === 'function'")

    result = page.evaluate(
        """() => {
            // Simulate a hidden tab: rAF never auto-fires; capture the
            // single scheduled callback and count how many were scheduled.
            const cbs = [];
            window.__rafScheduled = 0;
            window.requestAnimationFrame = function (cb) {
                window.__rafScheduled++;
                cbs.push(cb);
                return cbs.length;
            };
            const now = Date.now() / 1000;
            // Far more than the 200 retention cap.
            for (let i = 0; i < 1000; i++) {
                window.addLpLine({
                    time: now + i * 0.001,
                    level: 'INFO',
                    message: 'bg line ' + i,
                });
            }
            const scheduledWhilePaused = window.__rafScheduled;
            // Tab visible again: drain the one captured flush.
            cbs.forEach((cb) => cb());
            const els = document.querySelectorAll('#lpContent .lp-line');
            return {
                scheduledWhilePaused,
                lineCount: els.length,
                countText: document.getElementById('lpCount').textContent,
                newest: els.length ? els[els.length - 1].textContent : '',
                oldest: els.length ? els[0].textContent : '',
            };
        }"""
    )

    # One flush scheduled for the whole 1000-line paused burst — not a
    # per-line rAF storm waiting to stampede on resume.
    assert result["scheduledWhilePaused"] == 1, (
        f"expected 1 scheduled flush for the paused burst, got "
        f"{result['scheduledWhilePaused']}"
    )
    # Resume is bounded and correct.
    assert result["lineCount"] == 200, (
        f"DOM not capped after resume: {result['lineCount']}"
    )
    assert result["countText"] == "200 of 200", f"lpCount wrong: {result['countText']!r}"
    assert "bg line 999" in result["newest"], (
        f"newest line missing after resume: {result['newest']!r}"
    )
    assert "bg line 0" not in result["oldest"], (
        f"oldest line should have been dropped: {result['oldest']!r}"
    )


def test_log_filters_live_lines_clear_view_and_reload(live_server, page):
    page.route("**/api/logs/recent?count=500&include_issues=1", lambda route: route.fulfill(json=[
        {"level": "DEBUG", "message": "hidden", "time": 1},
        {"level": "INFO", "message": "photo", "time": 2},
        {"level": "ERROR", "message": "photo", "time": 3},
    ]))
    page.add_init_script("""
        window.streams = [];
        window.EventSource = class extends EventTarget {
            constructor(url) {
                super();
                if (url === '/api/logs/stream') window.streams.push(this);
            }
            close() {}
        };
    """)
    page.goto(live_server["url"] + "/logs")
    count = page.locator("#logCount")
    expect(count).to_have_text("2 of 3 lines")
    page.locator("#levelFilter").select_option("ERROR")
    expect(count).to_have_text("1 of 3 lines")
    page.locator("#searchFilter").fill("transfer")
    expect(count).to_have_text("0 of 3 lines")
    page.evaluate("""() => {
        for (const stream of window.streams) {
            for (const level of ['INFO', 'ERROR']) {
                stream.dispatchEvent(new MessageEvent('log', {
                    data: JSON.stringify({level, message: 'transfer', time: 4})
                }));
            }
        }
    }""")
    expect(count).to_have_text("1 of 5 lines")
    expect(page.locator("#logContainer .log-line:visible")).to_have_count(1)
    page.get_by_role("button", name="Clear view", exact=True).click()
    expect(count).to_have_text("0 of 0 lines")
    expect(page.locator("#logContainer .log-line")).to_have_count(0)
    page.reload()
    expect(count).to_have_text("2 of 3 lines")
    page.locator("#levelFilter").select_option("DEBUG")
    expect(count).to_have_text("3 lines")
