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

## Releasing

### One-command release

```bash
./scripts/release.sh patch              # 1.1.1 → 1.1.2, build locally
./scripts/release.sh minor              # 1.1.1 → 1.2.0, build locally
./scripts/release.sh major              # 1.1.1 → 2.0.0, build locally
./scripts/release.sh 1.2.3              # explicit version, build locally
./scripts/release.sh patch --publish    # bump, build, tag, upload to GitHub <--- This is the one I recommend
```

This script:

1. Reads the current version from `pyproject.toml`
2. Bumps it (patch/minor/major or explicit)
3. Syncs the version across all manifests (`sync_version.py`)
4. Runs E2E tests, four at a time, then runs any that failed again one at a time
5. **Without `--publish`**: builds the Python sidecar via PyInstaller, builds the Tauri app (`.dmg` on Mac)
6. Commits the version bump
7. **With `--publish`**: tags, pushes — CI then runs the browser suite and builds all platforms at the same time, and creates a public GitHub Release once both pass and the photo review is approved (no local build)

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

## Version Management

The version lives in 4 files, kept in sync by `scripts/sync_version.py`:

| File                        | Field                |
| --------------------------- | -------------------- |
| `pyproject.toml`            | `version = "X.Y.Z"`  |
| `src-tauri/tauri.conf.json` | `"version": "X.Y.Z"` |
| `src-tauri/Cargo.toml`      | `version = "X.Y.Z"`  |
| `package.json`              | `"version": "X.Y.Z"` |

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

The updater checks GitHub Releases for new versions. To enable:

1. Generate signing keys: `cargo tauri signer generate -w ~/.tauri/vireo.key`
2. Put the public key in `src-tauri/tauri.conf.json` → `plugins.updater.pubkey`
3. Set `TAURI_SIGNING_PRIVATE_KEY` when building releases
4. Publish releases to GitHub — the updater checks automatically (24h cooldown)
