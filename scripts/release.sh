#!/bin/bash
# Release Vireo: bump version, tag, and let CI build all platforms.
#
# Usage:
#   ./scripts/release.sh patch                # bump + local build (for testing)
#   ./scripts/release.sh minor --publish      # bump + tag + push (CI builds all platforms)
#   ./scripts/release.sh 0.5.0 --publish      # explicit version
#
# With --publish, the script bumps the version, commits, tags, and pushes.
# CI (build-release.yml) then builds the supported platforms and publishes a
# GitHub Release with all artifacts after the release gates pass.
#
# Without --publish, a local build is done for testing on the current machine.
#
# Optional environment variables (for local signed builds):
#   APPLE_SIGNING_IDENTITY  - e.g. "Developer ID Application: Name (TEAM_ID)"
#   APPLE_ID                - Your Apple ID email
#   APPLE_PASSWORD          - App-specific password for notarization
#   APPLE_TEAM_ID           - 10-character Team ID

set -euo pipefail
# Resolve $0 to an absolute path before the cd changes the working directory.
# The re-exec below runs after the cd, so $0's spelling relative to the caller
# would resolve against the wrong directory when the script is invoked by a
# relative path from outside the repo (e.g. `vireo/scripts/release.sh ...`).
SCRIPT_ABS_PATH="$(cd "$(dirname "$0")" && pwd)/$(basename "$0")"
cd "$(dirname "$0")/.."

# Keep the Mac from idle-sleeping until this script exits. The E2E suite takes
# 15-20 minutes, and a sleep mid-run fails a page load with
# net::ERR_NETWORK_IO_SUSPENDED, which aborts the release.
if command -v caffeinate >/dev/null 2>&1; then
    caffeinate -i -w $$ >/dev/null 2>&1 &
fi

# Browser tests can exhaust macOS's default 256-descriptor soft limit. Raise
# only this process's soft limit; child tests/builds inherit it, and the hard
# limit and caller's shell remain unchanged. Check before modifying manifests.
RELEASE_MIN_OPEN_FILES=4096
RELEASE_OPEN_FILES=$(ulimit -S -n)
if [[ "$RELEASE_OPEN_FILES" != "unlimited" && "$RELEASE_OPEN_FILES" -lt "$RELEASE_MIN_OPEN_FILES" ]]; then
    if ! ulimit -S -n "$RELEASE_MIN_OPEN_FILES"; then
        echo "ERROR: Release requires at least $RELEASE_MIN_OPEN_FILES open files; current soft limit is $RELEASE_OPEN_FILES, hard limit is $(ulimit -H -n)." >&2
        echo "Raise the system or parent shell limit, then rerun the release command." >&2
        exit 1
    fi
    echo "==> Raised open-file limit from $RELEASE_OPEN_FILES to $RELEASE_MIN_OPEN_FILES."
fi

# --- Parse args ---
BUMP="${1:-patch}"
PUBLISH=false
if [[ "${2:-}" == "--publish" ]]; then
    PUBLISH=true
fi

# Publishing targets main explicitly. Synchronize before changing manifests or
# running the long test gate; never merge untested remote changes after it.
if $PUBLISH; then
    if [[ "$(git branch --show-current)" != "main" ]]; then
        echo "ERROR: Publish releases from main." >&2
        exit 1
    fi
    if [[ -n "$(git status --porcelain)" ]]; then
        echo "ERROR: Commit or stash changes before publishing a release." >&2
        exit 1
    fi
    # Trust the re-exec marker only when it names the HEAD this invocation
    # is sitting on. The pre-exec process sets it to the post-sync SHA; a
    # value inherited from the operator's shell (`VIREO_RELEASE_REEXECED=1`,
    # or any SHA that is not the current HEAD) would otherwise skip the
    # fetch, the local-ahead rejection, and the fast-forward — a clean
    # local main carrying unreviewed commits could then pass the gates and
    # be atomic-pushed to origin.
    INHERITED_REEXEC="${VIREO_RELEASE_REEXECED:-}"
    if [[ -n "$INHERITED_REEXEC" && "$INHERITED_REEXEC" == "$(git rev-parse HEAD)" ]]; then
        # The pre-exec process already fetched and fast-forwarded to this
        # HEAD. Fetching again here would update release.sh and
        # sync_version.py on disk if origin/main advanced a second time,
        # but the one-shot re-exec guard would then leave Bash on the
        # previous version while the atomic push read the newer one. A
        # second remote advance before the push is caught by its
        # non-fast-forward rejection, not by syncing again.
        echo "==> Already synced before re-exec; skipping second sync."
    else
        if [[ -n "$INHERITED_REEXEC" ]]; then
            echo "==> Ignoring inherited VIREO_RELEASE_REEXECED marker (does not match current HEAD); running full sync."
            unset VIREO_RELEASE_REEXECED
        fi
        echo "==> Syncing main before release checks..."
        git fetch origin main
        # Reject local commits that are not on origin/main. `git merge
        # --ff-only origin/main` reports "Already up to date" when HEAD is
        # strictly ahead, so the atomic push below would publish every
        # unreviewed local commit along with the release bump. Require
        # origin/main to be the one adding commits.
        if [[ -n "$(git rev-list origin/main..HEAD)" ]]; then
            echo "ERROR: Local main has commits that are not on origin/main. Push them through a PR before releasing." >&2
            exit 1
        fi
        PRE_SYNC_HEAD=$(git rev-parse HEAD)
        git merge --ff-only origin/main
        # Bash loaded this script and sync_version.py before the merge
        # updated them on disk. Re-exec once when the sync advanced HEAD so
        # the staging list, gates, and publish logic that run below are the
        # fetched versions, not the pre-sync ones the shell started with.
        POST_SYNC_HEAD=$(git rev-parse HEAD)
        if [[ "$PRE_SYNC_HEAD" != "$POST_SYNC_HEAD" ]]; then
            echo "==> Release scripts advanced during sync; re-executing..."
            export VIREO_RELEASE_REEXECED="$POST_SYNC_HEAD"
            exec bash "$SCRIPT_ABS_PATH" "$@"
        fi
    fi
fi

# --- Read current version from pyproject.toml ---
CURRENT=$(grep -m1 '^version' pyproject.toml | sed 's/version = "\(.*\)"/\1/')
echo "Current version: $CURRENT"

# --- Calculate new version ---
IFS='.' read -r MAJOR MINOR PATCH_NUM <<< "$CURRENT"
case "$BUMP" in
    patch) NEW_VERSION="$MAJOR.$MINOR.$((PATCH_NUM + 1))" ;;
    minor) NEW_VERSION="$MAJOR.$((MINOR + 1)).0" ;;
    major) NEW_VERSION="$((MAJOR + 1)).0.0" ;;
    *)     NEW_VERSION="$BUMP" ;;
esac
echo "New version:     $NEW_VERSION"
echo ""

if $PUBLISH; then
    if git show-ref --verify --quiet "refs/tags/v$NEW_VERSION"; then
        echo "ERROR: Local tag v$NEW_VERSION already exists; recover the existing release instead of rerunning the version bump." >&2
        exit 1
    fi
    REMOTE_TAG=$(git ls-remote origin "refs/tags/v$NEW_VERSION")
    if [[ -n "$REMOTE_TAG" ]]; then
        echo "ERROR: Remote tag v$NEW_VERSION already exists." >&2
        exit 1
    fi
fi

# --- Verify the pinned ExifTool can still be fetched (publish path only) ---
# The macOS and Windows builds download the ExifTool pinned in
# scripts/fetch_exiftool.py, but only in CI, after the tag is public. Upstream
# removes older archives, so a pin that worked for the last release can answer
# 404 for this one. Download, checksum and unpack both archives now, before any
# manifest changes and before the long E2E suite, so a dead pin stops the
# release with nothing to roll back. The non-publish path fetches its own copy
# in build_sidecar.py and can build offline from a copy it already holds.
if $PUBLISH; then
    echo "==> Checking the pinned ExifTool downloads..."
    python scripts/fetch_exiftool.py --check
    echo ""
fi

# Optional, local-only photographic checks. Never put a private manifest,
# rendering or report in the checkout or the public build artifacts.
RAW_CHECKS="${VIREO_RAW_REGRESSION_DIR:-$HOME/.config/vireo/raw-regression}"
if $PUBLISH && [[ -d "$RAW_CHECKS" ]]; then
    echo "==> Checking private RAW photographs..."
    RAW_OUTPUT=$(mktemp -d "$RAW_CHECKS/run-XXXXXXXX")
    echo "    Local report: $RAW_OUTPUT/results"
    "$RAW_CHECKS/venv/bin/python" -IB scripts/benchmark_raw_development.py \
        "$RAW_CHECKS/corpus/cases.json" "$RAW_OUTPUT/results" > "$RAW_OUTPUT/measurements.log"
fi

# Use the same dependencies as the CI browser suite. The caller's Python
# may have competing OpenCV wheels or be missing a newly required package.
# Local builds keep their own environment with the custom RAW decoder.
if $PUBLISH; then
    echo "==> Preparing Python and Chromium for release tests..."
    unset PYTHONPATH
    python -m venv .cache/release-venv
    source .cache/release-venv/bin/activate
    bash scripts/install_locked.sh dev
    PLAYWRIGHT_SKIP_BROWSER_GC=1 python -m playwright install chromium
    echo ""
fi

# Save the release inputs, including any local edits in a non-publish build.
# sync_version.py validates semver, but paths used for rollback must already
# be confined to the fixture directory before that script runs.
if [[ "$NEW_VERSION" == */* ]]; then
    echo "ERROR: Invalid release version: $NEW_VERSION" >&2
    exit 1
fi
release_files=(
    pyproject.toml uv.lock package.json package-lock.json
    src-tauri/tauri.conf.json src-tauri/Cargo.toml src-tauri/Cargo.lock
    "vireo/tests/fixtures/release_catalogs/v$NEW_VERSION.db.gz"
    "vireo/tests/fixtures/release_catalogs/v$NEW_VERSION.json"
)
backup=$(mktemp -d)
trap 'rm -rf "$backup"' EXIT
snapshot_release_files() {
    local destination=$1 path
    for path in "${release_files[@]}"; do
        if [[ -e "$path" ]]; then
            mkdir -p "$destination/$(dirname "$path")"
            cp -p "$path" "$destination/$path"
        fi
    done
}
snapshot_release_files "$backup/original"

rollback_release() {
    local status=$?
    echo "==> Restoring files after failed release..." >&2
    for path in "${release_files[@]}"; do
        if [[ -f "$backup/generated/$path" ]] && ! cmp -s "$backup/generated/$path" "$path"; then
            echo "Keeping $path because it changed during the build." >&2
            continue
        fi
        if [[ -e "$backup/original/$path" ]]; then
            cp -p "$backup/original/$path" "$path"
        else
            rm -f "$path"
        fi
    done
    if [[ -f "$backup/index" ]]; then
        git update-index --force-remove -- "${release_files[@]}"
        git update-index -z --index-info < "$backup/index"
    fi
    rm -rf "$backup"
    exit "$status"
}
trap rollback_release EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

# --- Sync version across all manifests ---
echo "==> Syncing version..."
python scripts/sync_version.py "$NEW_VERSION"
# `--workspace` rewrites only the `vireo` entry in Cargo.lock so it matches the
# version sync_version.py just wrote to Cargo.toml. Do NOT use
# `cargo generate-lockfile` here: it re-resolves every third-party crate to the
# newest compatible version, so a release silently ships dependency bumps that
# no CI run has ever compiled. That is how v0.32.3 picked up zune-core 0.5.2 —
# published three hours earlier, broken, yanked shortly after — and failed the
# macOS build. Dependency updates belong in reviewed Dependabot PRs; see
# .github/dependabot.yml.
echo "==> Updating Cargo.lock (workspace version only)..."
(cd src-tauri && cargo update --workspace)
echo ""

# --- Save this release's catalog for the upgrade test ---
# vireo/tests/test_release_catalog_upgrades.py opens a small catalog made by
# every release with current code, and requires one for the version in
# pyproject.toml. Write it now, with the code being released, so it lands in
# the release commit.
echo "==> Saving the v$NEW_VERSION release catalog..."
python scripts/release_catalogs.py make --current
snapshot_release_files "$backup/generated"
echo ""

# --- Verify the Rust dependency graph compiles (publish path only) ---
# The publish path never builds locally — CI does that, but only *after* the tag
# is pushed, so a dependency that does not compile is discovered 20 minutes into
# a tagged build with the tag already public. `cargo check --locked` compiles
# every dependency for this host in a couple of minutes and also asserts that
# Cargo.lock is complete and in sync with Cargo.toml. The non-publish path skips
# this because the full local build below already covers it.
if $PUBLISH; then
    echo "==> Checking Rust dependency graph..."
    (cd src-tauri && cargo check --locked)
    echo ""
fi

# --- Verify custom Nikon RAW decoder (local sidecar build only) ---
# Publishing hands the sidecar build to CI (build-release.yml runs the
# build-raw-decoder action before build_sidecar.py), so this check only
# gates the non-publish path. Fail fast instead of discovering it after
# the long E2E suite, since build_sidecar.py's check_raw_decoder() will
# otherwise refuse to freeze a stock rawpy wheel.
if ! $PUBLISH; then
    echo "==> Verifying custom Nikon RAW decoder..."
    if ! python scripts/build_rawpy_snapshot.py --check; then
        echo "" >&2
        echo "ERROR: The custom rawpy build is required to build the sidecar." >&2
        echo "Install it with: python scripts/build_rawpy_snapshot.py" >&2
        echo "See docs/nikon-high-efficiency.md for prerequisites." >&2
        exit 1
    fi
    # The Rust filters are optional for source installs, so pip skips them
    # without an error when Rust is missing or the build fails, and a stale
    # editable install never had them. build_sidecar.py refuses to bundle
    # without them; check here so that refusal comes before the E2E suite.
    echo "==> Verifying native detail filters..."
    if ! python -c "from vireo._native_detail import Filters; Filters(1)"; then
        echo "" >&2
        echo "ERROR: The native detail filters (vireo._native_detail) are required to build the sidecar." >&2
        echo "Build them with the Rust toolchain installed: python -m pip install --no-deps -e ." >&2
        exit 1
    fi
    echo ""
fi

# --- Run E2E tests ---
echo "==> Running E2E tests..."
# Like the release gate in e2e-full.yml, retry a failed test up to twice so a
# one-off timing flake doesn't block the release.
#
# Four workers finish in about a quarter of the time, but they compete for the
# machine, which can fail a timing-sensitive test that has nothing wrong with
# it. Run whatever failed again with nothing beside it and let that decide: a
# broken test fails there too. Only exit status 1 (tests ran, some failed) gets
# that second run; a crash, an interrupt or a collection error stops the
# release. The cache directory records the failures for --last-failed and is
# separate so another pytest run in this checkout cannot change the list.
E2E_CACHE=.pytest_cache/release-e2e
rm -rf "$E2E_CACHE"
E2E_STATUS=0
python -m pytest tests/e2e/ -v -n 4 --reruns 2 --reruns-delay 1 -o cache_dir="$E2E_CACHE" || E2E_STATUS=$?
if [[ "$E2E_STATUS" -eq 1 ]]; then
    echo ""
    echo "==> Running the failed E2E tests again, one at a time..."
    python -m pytest --last-failed --last-failed-no-failures none tests/e2e/ -v --reruns 2 --reruns-delay 1 -o cache_dir="$E2E_CACHE"
elif [[ "$E2E_STATUS" -ne 0 ]]; then
    echo "ERROR: The E2E run stopped before finishing (pytest exit status $E2E_STATUS)." >&2
    exit "$E2E_STATUS"
fi
echo ""

# --- Local build (only when NOT publishing — CI handles publish builds) ---
if ! $PUBLISH; then
    # Check if full signing credentials are available
    FULL_SIGNING=true
    for var in APPLE_SIGNING_IDENTITY APPLE_ID APPLE_PASSWORD APPLE_TEAM_ID; do
        if [ -z "${!var:-}" ]; then
            FULL_SIGNING=false
            break
        fi
    done

    if $FULL_SIGNING; then
        echo "==> Building with full signing and notarization..."
        ./scripts/build_signed.sh
    else
        echo "==> Building (ad-hoc signing — no Apple Developer credentials)..."
        python scripts/build_sidecar.py

        BUILD_LOG=$(mktemp)
        if ! cargo tauri build 2>&1 | tee "$BUILD_LOG"; then
            if grep -q "TAURI_SIGNING_PRIVATE_KEY" "$BUILD_LOG"; then
                echo ""
                echo "WARNING: Updater artifact signing skipped (TAURI_SIGNING_PRIVATE_KEY not set)."
            else
                echo "ERROR: cargo tauri build failed (see output above)"
                rm -f "$BUILD_LOG"
                exit 1
            fi
        fi
        rm -f "$BUILD_LOG"

        APP_PATH="src-tauri/target/release/bundle/macos/Vireo.app"
        if [ ! -d "$APP_PATH" ]; then
            echo "ERROR: $APP_PATH not found"
            exit 1
        fi
        echo "==> Ad-hoc signing app bundle..."
        codesign --sign - --force --deep "$APP_PATH"
        codesign --verify --deep --verbose=2 "$APP_PATH"
    fi
    echo ""

    # Find the DMG
    DMG=$(find src-tauri/target/release/bundle/dmg -name "*.dmg" 2>/dev/null | head -1)
    if [[ -z "$DMG" ]]; then
        echo "ERROR: No .dmg found"
        exit 1
    fi

    # Rebuild DMG after ad-hoc signing
    if ! $FULL_SIGNING; then
        echo "==> Rebuilding DMG with signed app..."
        hdiutil create -volname "Vireo" -srcfolder "$APP_PATH" -ov -format UDZO "$DMG"
    fi
    echo "==> Built: $DMG"
    echo ""
fi

# --- Commit version bump ---
echo "==> Committing version bump..."
# Save just these index entries in case staging or the commit fails.
git ls-files --stage -z -- "${release_files[@]}" > "$backup/index.tmp"
mv "$backup/index.tmp" "$backup/index"
git add -- "${release_files[@]}"
git commit -m "release: v$NEW_VERSION"
trap - EXIT INT TERM
rm -rf "$backup"
echo ""

# --- Tag and publish ---
if $PUBLISH; then
    echo "==> Tagging v$NEW_VERSION..."
    git tag "v$NEW_VERSION"
    # Publish both refs or neither. Main can advance during the test gate; a
    # rejection must not publish a tag or change the source that passed tests.
    if ! git push --atomic origin HEAD:refs/heads/main "refs/tags/v$NEW_VERSION"; then
        echo "ERROR: Release push failed. The local release commit and tag v$NEW_VERSION are retained." >&2
        echo "Do not rerun the version bump or force-push. Inspect origin/main and the remote tag first." >&2
        echo "If main advanced, merge origin/main into main without rebasing or moving the tag to preserve the tested release source." >&2
        echo "Then retry: git push --atomic origin HEAD:refs/heads/main refs/tags/v$NEW_VERSION" >&2
        exit 1
    fi
    echo ""
    echo "Tag pushed. CI will test and build. Codex will review the gallery automatically before publication."
    echo "Monitor: https://github.com/jss367/vireo/actions"
    echo "Release: https://github.com/jss367/vireo/releases/tag/v$NEW_VERSION"
else
    echo "Build complete. To publish:"
    echo "  git push"
    echo "  git tag v$NEW_VERSION && git push origin v$NEW_VERSION"
    echo ""
    echo "CI will test and build. Codex will review the gallery automatically before publication."
fi
