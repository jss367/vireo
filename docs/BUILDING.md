# Building Vireo

## Prerequisites

- Python 3.14+ with project dependencies installed
- Rust toolchain (`rustup`)
- Node.js 20+
- Tauri CLI: `cargo install tauri-cli@2`
- PyInstaller: `pip install -e ".[build]"`, or `bash scripts/install_locked.sh dev build` for the exact versions a release uses

## Development

Run Flask and Tauri separately:

```bash
# Terminal 1: Flask backend
python vireo/app.py --db ~/.vireo/vireo.db --port 8080

# Terminal 2: Tauri desktop shell
cargo tauri dev
```

The Tauri webview connects to the Flask server at `localhost:8080`. Changes to Python code require restarting Flask. Changes to templates/JS are picked up on page reload.

## Building a Release

### Local Mac build (.dmg)

```bash
python scripts/build_sidecar.py    # Bundle Python into sidecar binary
cargo tauri build                   # Build Vireo.app and .dmg
```

The sidecar build downloads the pinned ExifTool portable distribution,
verifies its SHA-256 checksum, and bundles the runtime and upstream license
README. Release CI runs the finished sidecar's `--check-exiftool` smoke check
before packaging the app. On macOS, PyInstaller stages the server as a
console executable with its libraries and data under
`dist/macos-sidecar/vireo-server.app/Contents/`. Tauri copies that layout into
Vireo.app so each launch can load libraries directly. To test the server before
bundling, run `dist/macos-sidecar/vireo-server.app/Contents/MacOS/vireo-server --help`.

Output:
- `src-tauri/target/release/bundle/macos/Vireo.app`
- `src-tauri/target/release/bundle/dmg/Vireo_X.Y.Z_aarch64.dmg`

### Test the packaged macOS app

Use an unlocked Apple silicon Mac with an English keyboard layout. Allow the
terminal or runner to use **System Settings → Privacy & Security → Accessibility**.
Restart that process after granting access. Reserve the desktop for the run.
Vireo comes to the foreground, so typing or dictation can enter its window.
Run one test at a time and keep the Mac unlocked until the driver exits.

```bash
python3.14 -m venv build/macos-test-env
build/macos-test-env/bin/python -m pip install -r scripts/macos_package_requirements.txt
build/macos-test-env/bin/python -u scripts/macos_package_smoke.py \
  src-tauri/target/release/bundle/dmg/*.dmg --diagnostics build/macos-test
```

You can also pass a trusted `Vireo.app` directly. The driver mounts the DMG
read-only, copies the app to a temporary directory, checks its code signature,
and launches its executable with a fresh home and WebKit profile. It verifies
that the bundled server belongs to that launch and uses the temporary catalog.
It uses macOS Accessibility to operate the app by process ID. The temporary
profiles, app copy and generated photos are removed when the test finishes.

The release check verifies changes in the app and the resulting files.

- Import a generated JPEG in place, mark it as a pick and relaunch. Use
  **Photo → Open in External Editor** to send the checked photo to a test
  program in the temporary profile. Check that it received exactly that path.
- Rate the photo with the keyboard and check undo and redo. Rotate it, choose
  **Back** and cancel the discard prompt. Confirm the rotation is still there.
  Save an export preset, reopen the editor and verify the JPEG dimensions,
  color and four-star XMP rating. Confirm the original is unchanged.
- Copy a simulated memory card into an archive and check both files byte for
  byte. Filter to picks, then show both photos again.
- Exercise the 16 native file and folder pickers across the editor, Library
  folders, Import, Settings, Card Cleanup, Lightroom, Website, Work Locally,
  Library export, iNaturalist and offline recovery. A web fallback cannot pass
  the native panel check. Canceling **Export → Browse** must preserve the path.
  The driver never publishes a site or submits an observation.
- Disconnect the generated archive and save an identical copy from the offline
  cache. Back up the catalog, change a rating, restore the backup and verify
  both photos and the original rating after another relaunch.

Changes to the driver check hosted macOS Accessibility on pull requests.
The release workflow tests the uploaded DMG on a separate Mac before photo
review or publication. To test a published version, run **Test packaged Vireo
on macOS** in Actions with its release tag. The default runner is
`macos-latest`. If the runner lacks Accessibility permission, the check fails.
Set the repository variable `MACOS_PACKAGE_RUNNER` to the label of a dedicated
Mac with an authorized, logged-in desktop to use that runner instead.

The nightly run downloads the newest published DMG, including prereleases.
It adds `--audit`, also available locally or through the manual workflow.
The audit checks native menu destinations, search options, culling settings,
notification history and import modes. To add a control, check its specific
visible effect and restore its starting state. Keep the list explicit so a
new upload or destructive action cannot get pressed accidentally.

Only the audit on a GitHub-hosted Mac exercises the system clipboard, Finder,
local iNaturalist JPEG creation and Trash. It imports a single generated photo
into a separate profile from a fresh disk image. The driver verifies the file
in that volume's Trash and moves it back, then detaches the image. It never
accepts a permanent deletion prompt. These system checks are skipped on
personal Macs and self-hosted runners.

On failure, check the last printed step and any uncaught webview errors.
`--diagnostics` saves the exposed control IDs for UI failures. With Screen
Recording access it can also capture the test window when the folder chooser
is closed. CI retains these diagnostics for seven days. Keep the temporary
catalog, runtime credentials and full desktop logs out of artifacts.

### With a version bump

```bash
python scripts/sync_version.py 0.2.0   # Patches tauri.conf.json, package.json, Cargo.toml, pyproject.toml, uv.lock
python scripts/build_sidecar.py
cargo tauri build
```

### CI/CD (all platforms)

Tag a release to trigger GitHub Actions:

```bash
git tag v0.2.0
git push origin v0.2.0
```

This builds for macOS ARM64, Windows x64, and Linux x64, then creates a
public GitHub Release with all installers attached. The release job
runs only when every platform build succeeds.

To trigger manually without a tag, use the "Run workflow" button on the Actions tab.
Manual runs without a tag produce unsigned internal Windows artifacts by
default. With all signing values configured, run from `main` and enable
`sign_windows_candidate` to sign, verify, smoke-test, and retain a candidate
for 30 days without creating a public release. Tagged releases and requested
signed candidates fall back to unsigned Windows artifacts if any SignPath
repository value is missing; those installers can show an "unknown publisher"
warning. When signing is configured, missing or invalid Authenticode signatures,
an unexpected publisher, or a missing timestamp block the build. See the
[SignPath configuration guide](../.signpath/README.md) for the required values.

### Signed Mac build (notarized)

Requires an Apple Developer account. Set these environment variables:

```bash
export APPLE_SIGNING_IDENTITY="Developer ID Application: Your Name (TEAMID)"
export APPLE_ID="your@email.com"
export APPLE_PASSWORD="app-specific-password"
export APPLE_TEAM_ID="XXXXXXXXXX"
```

Then run:

```bash
bash scripts/build_signed.sh
```

This builds the sidecar, signs it, builds the Tauri app, signs the .app bundle, notarizes the .dmg with Apple, and staples the notarization ticket.

## Build outputs

| Platform | Installer | Location |
|----------|-----------|----------|
| macOS | `.dmg` | `src-tauri/target/release/bundle/dmg/` |
| macOS | `.app` | `src-tauri/target/release/bundle/macos/` |
| Windows | `.exe` | `src-tauri/target/release/bundle/nsis/` |
| Windows | `.msi` | `src-tauri/target/release/bundle/msi/` |
| Linux | `.AppImage` | `src-tauri/target/release/bundle/appimage/` |
| Linux | `.deb` | `src-tauri/target/release/bundle/deb/` |

## Troubleshooting

**Sidecar binary not found:** Make sure you ran `python scripts/build_sidecar.py` before `cargo tauri build`. The sidecar must exist at `src-tauri/binaries/vireo-server-{target-triple}`.

**Template not found errors in production:** The PyInstaller build script bundles `vireo/templates/` and `vireo/static/` via `--add-data`. If you add new template directories, update `scripts/build_sidecar.py`.

**First `cargo tauri build` is slow:** The initial Rust release compilation takes 2-5 minutes. Subsequent builds are incremental and much faster.

**macOS Gatekeeper blocks unsigned app:** Either sign the build (see above) or right-click the app and select "Open" to bypass Gatekeeper for local testing.
