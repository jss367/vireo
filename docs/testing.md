# Running and writing tests

`CLAUDE.md` gives the commands to run. This page explains how the impact
selection and CI work, how tests wait for background work, and how to run the
browser suite.

## Impact-selected runs

The full unit suite contains over 20,000 tests. `scripts/select_tests.py` compares the change with a per-test coverage map from `main`. It selects tests that exercised the changed functions, tests that inspect the source, and whole files for changed unit tests. It follows template and static asset references through Python. The comment check runs on every subset because coverage cannot see comments.

The selector first checks for changes that require the full suite. Imports, constants, class definitions, test infrastructure and ambiguous edits can affect tests at collection time. When a change requires a full run, the selector stops before looking up individual tests.

Extracting a private helper still requires the full suite. A different module may cache a function's result while pytest collects tests, before per-test coverage starts. The selector can skip an ambiguous comment or blank line insertion when the Python syntax tree stays identical.

Standalone JavaScript tests listed in the required frontend command run there. The selector still includes Python tests that reference those files. Unrecognized fixtures and scripts keep the full fallback.

The diff starts at the map commit so line numbers match coverage. A second diff from the PR base identifies files the change touched. Files changed only by `main` since the map are covered by the post-merge run. For a file both branches changed, the selector keeps the entire diff from the map commit.

```bash
python scripts/select_tests.py fetch-map            # newest map from the "Full tests" workflow (needs gh)
python scripts/select_tests.py --run -- -n 4 -q      # run the selection
python scripts/select_tests.py --explain             # just print what would run and why
```

For a pull request, the `changes` job selects tests once and uploads `test-selection` before allocating the Linux and Windows jobs. Every subset job checks the file's SHA-256 digest before using it. A missing map, failed selection or failed upload sends the full suite to both platforms. A download failure or digest mismatch fails the affected job, since mixing full-suite and subset shards can leave gaps.

Each platform uses one shard for up to 250 estimated tests, two for 251 through 1,000, and four for larger selections and full runs. The estimate counts individual tests plus the last known number of tests in each whole file, allowing 100 for a new file. This changes only how pytest splits the work with `--shard K/N`. Every selected whole file still runs in full, including cases specific to Windows.

The hosted unit and browser jobs install the versions in `uv.lock` with `scripts/install_locked.sh`, as release builds do. They fail if `uv.lock` does not match `pyproject.toml`; run `uv lock` and commit the result. The type checking, native filter and performance jobs use `uv pip install`, which takes the newest allowed versions. All of them use the Python selected by `actions/setup-python`. The full suite on pushes to `main` saves a dependency cache per platform, Python version and `uv.lock`. PRs restore that cache and fetch any missing dependencies. The initial test tools installed before the model download bypass the cache and project configuration.

The map comes from Linux, so Windows-only branches can escape selection. Every push to `main` runs the full suite on Linux, macOS and Windows. Linux splits it across two runners and Windows across three with `--shard K/N`, and macOS uses one. When both Linux halves pass, the `coverage` job combines their data, enforces the coverage threshold and publishes a fresh map. Use the `ci-full-suite` label to force the hosted full suite on a pull request.

The Windows legs of both workflows run with `--reruns 1`: a test that fails once and passes on retry keeps the job green and is listed as a "Passed only on rerun" warning annotation on the run, so a flake is visible without opening a `main-red` incident. A test that fails twice still fails the job. The rerun is a backstop, not a fix: a test that shows up in those annotations has a timing or path-identity assumption to remove (sync on an observable event or `synchronization_timeout`, never a fixed `time.sleep`; read a file that another process may replace inside a `FileNotFoundError` guard).

### Scheduling pull request tests

On December 31, 2026, we removed the shared queues for Linux and Windows unit tests. Once test selection finishes, GitHub schedules all shards subject to its own concurrency limits and runner availability. A new push still cancels the previous run for the same pull request.

**Why we tried queues.** A large run submits eight unit jobs. Several together can crowd out small changes, lint, browser tests and final verification. [PR #3074](https://github.com/jss367/vireo/pull/3074) gave each shard one queue per platform. Long waits led us to [double that](https://github.com/jss367/vireo/pull/3106) and then [add a third Windows queue](https://github.com/jss367/vireo/pull/3161). The peak we observed was 20 simultaneous jobs. We could not confirm the account limit. If it was 20, the eight Linux and twelve Windows unit jobs we allowed could still occupy every runner.

**Why we removed them.** The workflow run number assigned each shard to a fixed queue. A retry could sit behind several other pull requests even when another queue was empty. On December 30, eight pull request runs started within 27 seconds of each other and requested 48 Windows jobs. The [Windows retry on #3244](https://github.com/jss367/vireo/actions/runs/52781745920/job/163424460403) waited 65 minutes and started 29 seconds after the [preceding job in its group](https://github.com/jss367/vireo/actions/runs/52792745456/job/163418568255) finished. That wait includes any time spent waiting for a runner. Removing the queues eliminates one source of delay without changing which tests run.

**When to reconsider.** Compare several similarly busy periods before and after this change. Separate one- and two-shard runs from four-shard runs and retries from first attempts. Exclude canceled runs and jobs carried over from earlier attempts. Compare the 90th percentile of job wait time (`started_at - created_at`) for unit, lint, browser and final checks. Also compare time from push to the last required result.

Revisit limits if large runs repeatedly delay smaller changes or final checks enough to outweigh the improvement for large runs. Before restoring fixed queues, verify the account limit and record the measurements here, including how much capacity the proposed limit would leave for other checks.

### Template changes

For templates registered in `vireo/web/pages.py`, the selector looks up tests that ran the shared page renderer. Creating the app alone no longer selects a test. The selector also keeps tests that reference the template directly or scan the template directory. If the registry changed since the map, the route structure is unfamiliar, or the renderer has no coverage, the selector keeps the broader module coverage.

### Windows test timing

A passing Windows full run on `main` records setup, test and teardown time for each pytest node ID. The `windows-test-times` job merges the shards into one snapshot. Each PR chooses one snapshot before the matrix starts. The Windows shards verify its key and digest, then assign the longest selected tests first to the shard with the least estimated work. New test IDs get a stable shard. Timing data only assigns tests to jobs.

Without a snapshot, all jobs use positional sharding. If a chosen snapshot becomes unavailable or corrupt, the affected job fails so two different splits cannot leave gaps. To reproduce the split, pass the same `--shard-times windows-test-times.json` to every `--shard K/N` invocation.

## Temporary files

`tmp_path_retention_policy = "failed"` in `pyproject.toml` deletes a test's `tmp_path` as soon as it passes and keeps it when it fails. To inspect the files of a passing test, add `-o tmp_path_retention_policy=all`.

## Waits and timeouts

Use `testing.waits.synchronization_timeout(seconds)` for bounded event waits,
thread joins and job polling in tests. Windows CI gets at least 30 seconds
(or three times the requested budget); local and other-platform budgets stay
unchanged. Subsecond probes, cancellation latency assertions and deliberate
timeout assertions retain their original deadlines. The shared
`vireo/tests/wait.py` polling helpers
apply this policy automatically.

## Browser tests

The hosted Linux Chromium and WebKit jobs and the two Windows Chromium jobs run
browser journeys with two pytest workers per runner. Each Windows job runs half
of the journeys. The combined Windows Chromium check verifies that both
jobs and their browser tests passed in the current workflow attempt.
Vireo verification requires this combined result.
Linux WebKit still runs every journey, so its job has a 35-minute limit.
Linux runs photo comparisons serially first. Each hosted Windows browser job
expands the dynamic IPv4 TCP range to ports 16384–65535 on its temporary runner.
This gives Chromium more ports for short-lived connections to local test servers.
The test server in `tests/e2e/threaded_server.py` keeps connections open between
page requests, so a page's modules share a few ports. If a run still reports
`net::ERR_ADDRESS_INVALID`, the machine is out of ports. Check for another
browser run with `netstat -an -p tcp | grep -c TIME_WAIT`.
To reproduce a parallel run locally, use
`PYTEST_ADDOPTS='-n 2' bash scripts/browser_smoke.sh chromium` or substitute `webkit`.

Both browsers run the Library round trips and desktop commands on pull
requests. These checks cover leaving during a refresh, keeping the exact
selection for batch actions, stepping past the first page in Edit, and
canceling a navigation with unsaved edits. The [macOS package check](BUILDING.md)
also exercises the native menu bar and verifies the file sent to a test editor.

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
