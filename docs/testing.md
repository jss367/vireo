# Running and writing tests

`CLAUDE.md` gives the commands to run. This page explains how the impact
selection and CI work, how tests wait for background work, and how to run the
browser suite.

## Impact-selected runs

The full unit suite is ~16k tests. `scripts/select_tests.py` maps `git diff` onto a per-test coverage map recorded on `main` and runs only the tests that executed the changed functions (whole file for changed test files; templates/static/data resolved through the Python lines that reference them), plus `ALWAYS_RUN_TESTS` (the comment-hygiene ratchet, which reads comments that coverage cannot see). Module-level, structurally ambiguous, and harness changes fall back to the full suite because import-time dependencies cannot be represented safely by line coverage. Only the change's own files are classified: the diff runs from the map's commit so hunk lines match the map, but a file only `main` changed since that map (CI passes the PR base sha as `--own-base`; locally it is the merge-base with `origin/main`) is set aside and left to `main`'s post-merge full run, so a `pyproject.toml` change on `main` does not force the full suite on every open PR before the next map lands. A file both changed is still diffed from the map commit.

```bash
python scripts/select_tests.py fetch-map            # newest map from the "Full tests" workflow (needs gh)
python scripts/select_tests.py --run -- -n 4 -q      # run the selection
python scripts/select_tests.py --explain             # just print what would run and why
```

CI does the same: PRs (`test.yml`) run the selected subset on both Linux and Windows, each split across four parallel jobs with `--shard K/4` (also usable locally). The map is recorded on Linux, so Windows-only tests and branches are absent from it: a change only a Windows-only test exercises is caught by the post-merge full suite, not on the PR. Every push to `main` (`test-main.yml`) runs the complete suite on Linux/macOS/Windows, enforces the coverage threshold, and publishes a fresh map to the Actions cache and as the `test-impact-map` artifact. The `ci-full-suite` PR label forces the full suite on a PR. PR runs are queue-bound, not test-bound: a dozen PRs opened together share GitHub's 20 concurrent runners, so keep per-PR runner-minutes low rather than adding legs.

The Windows legs of both workflows run with `--reruns 1`: a test that fails once and passes on retry keeps the job green and is listed as a "Passed only on rerun" warning annotation on the run, so a flake is visible without opening a `main-red` incident. A test that fails twice still fails the job. The rerun is a backstop, not a fix: a test that shows up in those annotations has a timing or path-identity assumption to remove (sync on an observable event or `synchronization_timeout`, never a fixed `time.sleep`; read a file that another process may replace inside a `FileNotFoundError` guard).

### Template changes

For templates registered in `vireo/web/pages.py`, the selector looks up tests that ran the shared page renderer. Creating the app alone no longer selects a test. The selector also keeps tests that reference the template directly or scan the template directory. If the registry changed since the map, the route structure is unfamiliar, or the renderer has no coverage, the selector keeps the broader module coverage.

### Windows test timing

A passing Windows full run on `main` records setup, test and teardown time for each pytest node ID. Each PR chooses one snapshot before the matrix starts. The Windows shards verify its key and digest, then assign the longest selected tests first to the shard with the least estimated work. New test IDs get a stable shard. Timing data only assigns tests to jobs.

Without a snapshot, all jobs use positional sharding. If a chosen snapshot becomes unavailable or corrupt, the affected job fails so two different splits cannot leave gaps. To reproduce the split, pass the same `--shard-times windows-test-times.json` to every `--shard K/N` invocation.

## Waits and timeouts

Use `testing.waits.synchronization_timeout(seconds)` for bounded event waits,
thread joins and job polling in tests. Windows CI gets at least 30 seconds
(or three times the requested budget); local and other-platform budgets stay
unchanged. Subsecond probes, cancellation latency assertions and deliberate
timeout assertions retain their original deadlines. The shared
`vireo/tests/wait.py` polling helpers
apply this policy automatically.

## Browser tests

The hosted Linux Chromium and WebKit jobs and the Windows Chromium job run
browser journeys with two pytest workers per runner. Linux runs photo
comparisons serially first. To reproduce a parallel run locally, use
`PYTEST_ADDOPTS='-n 2' bash scripts/browser_smoke.sh chromium` or substitute `webkit`.

`tests/e2e` is excluded from the default `addopts`, so the browser suite only runs
when asked for by name. It is timing-sensitive: under machine load a page load can
stall past a locator's 30s timeout and fail a test that has nothing wrong with it.
The release gate (`e2e-full.yml`) absorbs that with reruns — match it locally rather
than chasing a one-off red line.

`pip install -e ".[dev]"` installs the Playwright Python package but not the browser
binary, so a clean checkout needs the one-time download first (add `--with-deps` on
Linux to pull the system libraries too, as `e2e-full.yml` does):

```bash
python -m playwright install chromium
python -m pytest -o addopts='' -q tests/e2e/ --reruns 2 --reruns-delay 1
```

Reruns retry only the failed test, with fresh fixtures. A genuinely broken test still
fails all three attempts; only one that passes on retry is tolerated.
