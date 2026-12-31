# Vireo Developer Notes

## Architecture Overview

Vireo is a desktop app with two layers:

- **Python backend** — Flask server handling all routes, SQLite database, ML inference (BioCLIP, DINOv2, MegaDetector, SAM2), background job runner
- **Tauri shell** — Rust-based native window that wraps the Flask app, providing OS-native chrome, file dialogs, system tray, menu bar, and auto-updates

In development, these run as separate processes. In production, Tauri spawns the Python backend as a sidecar process automatically.

## Development Workflow

### Running locally

```bash
# Terminal 1: Flask backend
python vireo/app.py --db ~/.vireo/vireo.db --port 8080

# Terminal 2: Tauri desktop shell (optional — browser works fine too)
cargo tauri dev
```

You can also just use the Flask server with a regular browser at `http://localhost:8080`.

### Linux pull request checks

On owner-authored pull requests from this repository, GitHub can reuse passing
checks from the isolated Linux worker. Each result must identify the exact
head, test merge, workflow run, attempt, and task. The trusted publisher is
the repository owner's GitHub account. A status identifies the account,
so other credentials for that account carry the same authority.

- A unit pass covers **all** tests selected in `tests/` and `vireo/tests/`,
  without `--shard`. Each hosted Linux shard checks the SHA-256 digest of
  its selection file independently. Omni skips artifact files larger than
  256 KiB uncompressed, so shards with larger selections start hosted tests
  without waiting for the worker. Full suites always run on GitHub.
- A Chromium or WebKit pass requires both `tests/e2e/test_photo_quality.py`
  and `scripts/browser_smoke.sh` for that engine. The worker publishes only
  after both commands exit successfully without timing out.

After test selection, the `changes` job requests Linux checks for the exact
merge commit. This lets the worker start while lint waits for a runner. The
lint step can also request work if the worker missed the first signal or
only failed jobs were rerun.

The worker handles one pull request at a time. Its `routing` status tells
each job whether to wait for a result or run on GitHub immediately. A unit
assignment includes the selection digest. A lint pass alone never claims
another check. Jobs allow 30 seconds for discovery and count the worker's
time budget from the routing decision, even when the runner starts late.
Only the actual test result can replace a hosted check.

When a job cannot verify a pass, it runs on GitHub. The final `test` job
checks that each accepted status is still the latest success for its context.
A replacement or missing status blocks the gate. A change after the gate
finishes cannot reopen it. If a result is withdrawn, add `ci-full-suite` and
rerun **all** jobs before merging to get fresh hosted checks.

## Releasing

### One-command release

```bash
./scripts/release.sh patch              # 1.1.1 → 1.1.2, build locally
./scripts/release.sh minor              # 1.1.1 → 1.2.0, build locally
./scripts/release.sh major              # 1.1.1 → 2.0.0, build locally
./scripts/release.sh 1.2.3              # explicit version, build locally
./scripts/release.sh patch --publish    # bump, build, tag, upload to GitHub <--- This is the one I recommend
```

Before changing any versions, `--publish` creates or reuses
`.cache/release-venv`, installs Vireo and its development dependencies at the
versions in `uv.lock`, and installs the matching Chromium for Playwright. Local builds without
`--publish` use your active Python environment and its custom RAW decoder.

This script:

1. Reads the current version from `pyproject.toml`
2. Bumps it (patch/minor/major or explicit)
3. Syncs the version across all manifests (`sync_version.py`)
4. Runs E2E tests, four at a time, then runs any that failed again one at a time
5. **Without `--publish`**: builds the Python sidecar via PyInstaller, builds the Tauri app (`.dmg` on Mac)
6. Commits the version bump
7. With `--publish`, the script pushes the commit and tag. GitHub Actions runs
   the full test suite on Linux, macOS and Windows alongside the browser tests
   and platform builds. All must pass on the release commit before photo review.
   Approval publishes a GitHub prerelease to Alpha.

### Manual steps (if you prefer)

```bash
python scripts/sync_version.py 0.3.0    # Update version in all manifests
python scripts/build_sidecar.py          # Bundle Python → sidecar binary
cargo tauri build                        # Build .app and .dmg
```

### CI/CD

Pushing a version tag triggers GitHub Actions to build for all platforms:

```bash
git tag v0.3.0
git push origin v0.3.0
```

This produces `.dmg` (macOS ARM), signed `.exe` and `.msi` installers
(Windows x64), and `.AppImage` and `.deb` packages (Linux x64) as a
public GitHub Release. Windows signing configuration is documented
in `.signpath/README.md`.

## Updating Python dependencies

Release builds and the unit and browser suites install the versions in
`uv.lock` with `scripts/install_locked.sh`. A new version of a library reaches
a release only through a commit that updates the lock file:

```bash
uv lock --upgrade                    # everything, within pyproject.toml's limits
uv lock --upgrade-package onnxruntime
```

After you edit the dependencies in `pyproject.toml`, run `uv lock` and commit
`uv.lock` with it. The installs fail while the two disagree.

## Version Management

The version lives in 5 files, kept in sync by `scripts/sync_version.py`:

| File                        | Field                |
| --------------------------- | -------------------- |
| `pyproject.toml`            | `version = "X.Y.Z"`  |
| `src-tauri/tauri.conf.json` | `"version": "X.Y.Z"` |
| `src-tauri/Cargo.toml`      | `version = "X.Y.Z"`  |
| `package.json`              | `"version": "X.Y.Z"` |
| `uv.lock`                   | the `vireo` package  |

Users see the version on the Settings page (About section) via `GET /api/version`.

## Key Data Paths

| Path                   | Purpose                            |
| ---------------------- | ---------------------------------- |
| `~/.vireo/vireo.db`    | SQLite database (WAL mode)         |
| `~/.vireo/vireo.log`   | App logs (5MB rotating, 3 backups) |
| `~/.vireo/config.json` | Global settings                    |
| `~/.vireo/thumbnails/` | Thumbnail cache                    |
| `~/.vireo/labels/`     | Species label files                |
| `~/.vireo/working/`    | Working copies (JPEGs from RAW)    |
| `~/.vireo/previews/`   | Photo preview cache                |

## Tauri Sidecar Lifecycle

In production (packaged app):

1. Tauri starts, shows loading screen (`build/index.html`)
2. Finds a free port, spawns `vireo-server` sidecar with `--port N --no-browser`
3. Polls `GET /api/health` every 200ms until the sidecar responds (30s timeout)
4. Navigates the webview to `http://127.0.0.1:N`
5. On window close: hides the window (minimizes to system tray)
6. On app exit: sends `POST /api/shutdown` (with `X-Vireo-Shutdown` header), waits 500ms, force-kills if needed

In development (`cargo tauri dev`):

- No sidecar is spawned — the webview connects to `http://localhost:8080` (your manually-started Flask server)
- Closing the Tauri window does NOT kill your Flask server

## Code Signing (macOS)

Requires an Apple Developer account. Set these env vars:

```bash
export APPLE_SIGNING_IDENTITY="Developer ID Application: Name (TEAMID)"
export APPLE_ID="your@email.com"
export APPLE_PASSWORD="app-specific-password"
export APPLE_TEAM_ID="XXXXXXXXXX"
```

Then: `bash scripts/build_signed.sh`

Without signing, macOS Gatekeeper blocks the app. Users can bypass by right-clicking and selecting "Open".

## Auto-Updates

### Choosing a channel

In the desktop app, open **Settings → Browsing & Appearance → Update channel**.
Stable is the default. The choice applies across catalogs on this computer.
If you use Vireo in your browser, turn off **Open in default browser on launch**
and restart the desktop app to change channels.

Switching cancels any pending restart and checks the new channel. If you switch
from Alpha to Stable while ahead of Stable, you keep your installed version
until Stable offers a newer one. This protects catalogs that have already
been migrated. The desktop app checks on launch and every 24 hours. Use
**Help → Check for Updates** to check sooner.

### Publishing and stopping a release

Keep using `./scripts/release.sh patch --publish`. Use a numeric tag like
`v0.84.0` for all channels. After the existing build, test and photo approval
steps, the workflow publishes the signed installers once. The first channel
run seeds all feeds with GitHub’s existing Latest release.

| Channel | When a version enters |
| --- | --- |
| Alpha | As soon as the reviewed prerelease is published and the website deploys |
| Beta | At least 24 hours after the workflow first sees that version on the live Alpha feed |
| Stable | At least 72 hours after it first sees that version on the live Beta feed |

The hourly check selects the newest eligible version for each channel. It can
skip intermediate versions. A build that never appeared on a live feed cannot
advance automatically. Set the repository Actions variables `ALPHA_HOURS` and
`BETA_HOURS` to positive whole hours to change the delays, including for
pending builds.

To freeze Stable alone, set the repository Actions variable `STABLE_FROZEN`
to `true`. Alpha publishing, Beta promotions and emergency withdrawals continue.
Both automatic and manual Stable promotions stop, even after a global `resume`.
Before deleting the variable or setting it to `false`, review pending builds and
any temporary `BETA_HOURS` override. Time spent in Beta still counts, so the
next check can immediately promote an eligible build. Individual holds remain.

Open [Actions → Release channels](https://github.com/jss367/vireo/actions/workflows/release-channels.yml),
choose **Run workflow** on `main`, select an action and enter the tag with
the leading `v`. Check the run summary for the version on each channel and
any active holds. For example, if Beta finds a problem in `v0.84.0`, run
`block` for that tag and publish `v0.84.1` normally. Stable can skip directly
to the fix.

| Action | Effect |
| --- | --- |
| `block`, `unblock` | Prevent or allow further promotion of this version. Existing offers remain. |
| `withdraw` | Permanently remove this version from every feed. Each falls back to its newest remaining release. Keep at least one Stable release. |
| `require-approval`, `approve` | Hold this build at Beta or clear the hold. Normal delays still apply. Use for risky changes such as catalog migrations. |
| `promote-beta`, `promote-stable` | Skip the delay for an urgent fix. Clear any applicable hold first. Promoting directly to Stable also offers the fix to Beta. |
| `pause`, `resume` | Stop or resume automatic promotions globally. Omit the tag. New Alpha builds and manual actions remain available. Elapsed time still counts. |
| `tick` | Run the hourly check immediately. Omit the tag. |

Decisions apply to one version. If later builds contain the same problem,
block them too or pause promotions. Withdrawal takes effect as feeds deploy
and caches refresh. It cannot undo an installation. Older clients can also
install a previously downloaded update. Publish a higher version with a fix.

### How the feeds stay in sync

The `release-channels` branch stores decisions, timestamps and the original
manifests. The website deploys all three feeds from one commit under
`https://vireo.photo/updates/` and uses Stable for the download buttons and
footer. Only Stable becomes GitHub Latest, which preserves the update path
for older clients. The [live channel list](https://vireo.photo/updates/channels.json)
shows what the site is serving. The next hourly run retries interrupted
publication. If initial registration fails, rerun the failed Alpha job in
**Build & Release**. Never replace a published installer under the same tag.

### Signing the desktop updater

1. Generate signing keys: `cargo tauri signer generate -w ~/.tauri/vireo.key`
2. Put the public key in `src-tauri/tauri.conf.json` → `plugins.updater.pubkey`
3. Set `TAURI_SIGNING_PRIVATE_KEY` when building releases
4. Publish through **Build & Release** to register the signed manifest.
