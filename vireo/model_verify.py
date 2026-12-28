"""SHA256 verification of ONNX model files against HuggingFace LFS oids.

HuggingFace stores LFS file hashes as SHA256 in the `lfs.oid` field of
the tree API. This module fetches those expected hashes and compares
them to locally-computed SHA256s, replacing the 10 MB size-floor
heuristic in models.py that only caught the narrowest truncation case.
"""

import contextlib
import hashlib
import json
import logging
import os
import ssl
import threading
import time
import urllib.request
from dataclasses import dataclass, field

import certifi

log = logging.getLogger(__name__)

ONNX_REPO = "jss367/vireo-onnx-models"
_TREE_API = "https://huggingface.co/api/models/{repo}/tree/{revision}/{subdir}"
_MODEL_INFO_API = "https://huggingface.co/api/models/{repo}"
_FETCH_TIMEOUT = 30  # seconds

# Use certifi's CA bundle so HTTPS works on macOS without Install Certificates.command
_ssl_ctx = ssl.create_default_context(cafile=certifi.where())

# Filename (inside each model directory) that pins the HF commit SHA the
# model was downloaded from. Read by verify_if_needed so that upstream
# updates to main don't flip previously-good local files to "incomplete".
REVISION_FILE = ".hf_revision"


VERIFY_FAILED_SENTINEL = ".verify_failed"

# Written into a model directory when SHA256 verification could not be run
# (HuggingFace metadata API unreachable, e.g. TLS / proxy / transient
# outage). The file contents are the underlying reason string, surfaced in
# the Settings → Models UI so the skipped-verification state is not silent.
#
# Distinct from VERIFY_FAILED_SENTINEL: that one means a file's hash did
# not match (unambiguous corruption). VERIFY_SKIPPED means the hashes
# could not be fetched at all — files on disk are probably fine, but
# could not be cryptographically confirmed.
VERIFY_SKIPPED_SENTINEL = ".verify_skipped"


def write_verify_skipped(model_dir: str, reason: str) -> None:
    """Write VERIFY_SKIPPED_SENTINEL with the given reason.

    Silently ignores OSError so the outer flow (download/verify) is never
    blocked by a filesystem hiccup — the worst case is that the Settings
    UI doesn't show the skipped-verification banner.
    """
    try:
        with open(os.path.join(model_dir, VERIFY_SKIPPED_SENTINEL), "w") as f:
            f.write(reason)
    except OSError:
        pass


def clear_verify_skipped(model_dir: str) -> None:
    """Delete VERIFY_SKIPPED_SENTINEL if present."""
    path = os.path.join(model_dir, VERIFY_SKIPPED_SENTINEL)
    if os.path.isfile(path):
        with contextlib.suppress(OSError):
            os.unlink(path)


def read_verify_skipped_reason(model_dir: str) -> str | None:
    """Return the reason string from VERIFY_SKIPPED_SENTINEL, or None."""
    path = os.path.join(model_dir, VERIFY_SKIPPED_SENTINEL)
    try:
        with open(path) as f:
            return f.read().strip() or None
    except OSError:
        return None


class VerifyError(Exception):
    """Raised when verification can't be performed (network / HTTP error)
    or when a file's SHA256 does not match the expected hash."""


class ModelCorruptError(Exception):
    """Raised by verify_if_needed when an installed model fails its
    integrity check. pipeline_job.model_loader_stage translates this
    into the existing 'open Settings → Models and click Repair' message."""

    def __init__(self, model_id: str, result: VerifyResult):
        self.model_id = model_id
        self.result = result
        parts = []
        if result.missing:
            parts.append(f"missing={result.missing}")
        if result.mismatches:
            parts.append(f"mismatches={result.mismatches}")
        super().__init__(
            f"model {model_id} failed integrity check: {', '.join(parts)}"
        )


@dataclass
class VerifyResult:
    ok: bool
    mismatches: list[str] = field(default_factory=list)
    missing: list[str] = field(default_factory=list)


# Per-process cache of model ids that have already passed verification.
# Cleared by clear_verified_cache after a successful re-download.
_verified_this_process: set[str] = set()

# Per-process cache of recent hash-fetch failures: model_id → timestamp.
# When verify_if_needed catches a VerifyError (transient network issue) it
# records the time here so that subsequent pipeline starts within the same
# process skip the 30-second network timeout rather than stalling every run.
# The entry expires after _VERIFY_ERROR_TTL seconds; after that the next
# call retries the network check.
_verify_error_cache: dict[str, float] = {}
_VERIFY_ERROR_TTL = 300  # 5 minutes

# Guards reads/writes of the two caches above so concurrent jobs (e.g. two
# pipelines both verifying their model list at startup) don't observe
# torn / inconsistent state across compound check-then-modify sequences.
_cache_lock = threading.Lock()


def _is_verified(model_id: str) -> bool:
    with _cache_lock:
        return model_id in _verified_this_process


def _recent_error_age(model_id: str) -> float | None:
    with _cache_lock:
        ts = _verify_error_cache.get(model_id)
    return None if ts is None else (time.monotonic() - ts)


def _mark_verified(model_id: str) -> None:
    with _cache_lock:
        _verified_this_process.add(model_id)
        _verify_error_cache.pop(model_id, None)


def _mark_unverified(model_id: str) -> None:
    with _cache_lock:
        _verified_this_process.discard(model_id)


def _record_error(model_id: str) -> None:
    with _cache_lock:
        _verify_error_cache[model_id] = time.monotonic()


def sha256_file(path: str) -> str:
    """Return the hex SHA256 of a file, read in 1 MB chunks.

    On modern hardware (SHA-NI / ARMv8 crypto), hashlib runs at ~2 GB/s,
    so even the largest model files in the repo verify in ~1 second.
    """
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def fetch_latest_revision(repo_id: str) -> str:
    """Return the current commit SHA on main for the given HF repo.

    Used by download_model to pin new downloads to an immutable revision
    so that upstream updates to main won't cause previously-downloaded
    files to fail verification.
    """
    url = _MODEL_INFO_API.format(repo=repo_id)
    try:
        with urllib.request.urlopen(
            url, timeout=_FETCH_TIMEOUT, context=_ssl_ctx
        ) as resp:
            payload = json.loads(resp.read())
    except Exception as e:
        raise VerifyError(
            f"failed to fetch latest revision for {repo_id}: {e}"
        ) from e
    sha = payload.get("sha")
    if not sha:
        raise VerifyError(
            f"HuggingFace model-info for {repo_id} did not include a sha"
        )
    return sha


def fetch_expected_hashes(
    hf_subdir: str, revision: str = "main"
) -> dict[str, str]:
    """Fetch expected SHA256 hashes from the HuggingFace tree API.

    Returns a dict mapping basename -> hex SHA256 for every LFS file under
    the given subdirectory of ONNX_REPO at the given revision. Non-LFS
    files (config.json, tokenizer.json) are omitted — their integrity is
    covered by _classify_model_state's file-presence check plus the clear
    parse errors they produce at load time.

    `revision` defaults to "main" for backwards compatibility with models
    that predate the revision-pinning scheme, but download_model always
    passes the commit SHA captured at download time.

    Raises VerifyError on any network or HTTP failure.
    """
    url = _TREE_API.format(
        repo=ONNX_REPO, revision=revision, subdir=hf_subdir
    )
    try:
        with urllib.request.urlopen(
            url, timeout=_FETCH_TIMEOUT, context=_ssl_ctx
        ) as resp:
            payload = json.loads(resp.read())
    except Exception as e:
        raise VerifyError(
            f"failed to fetch expected hashes for {hf_subdir}@{revision}: {e}"
        ) from e

    result: dict[str, str] = {}
    for entry in payload:
        lfs = entry.get("lfs")
        if not lfs or "oid" not in lfs:
            continue
        basename = os.path.basename(entry["path"])
        result[basename] = lfs["oid"]
    return result


def _read_pinned_revision(model_dir: str) -> str:
    """Return the pinned HF commit SHA for a model, or 'main' if none.

    Models downloaded before revision-pinning was added have no
    .hf_revision file; for those we fall back to 'main' so verification
    still runs against the current upstream bytes (same behavior as the
    initial implementation).
    """
    path = os.path.join(model_dir, REVISION_FILE)
    if not os.path.isfile(path):
        return "main"
    try:
        with open(path) as f:
            sha = f.read().strip()
        return sha or "main"
    except OSError:
        return "main"


def write_pinned_revision(model_dir: str, revision: str) -> None:
    """Persist the HF commit SHA this model was downloaded from so that
    future verifications use the immutable revision instead of main.
    Called by download_model after a successful download+verify."""
    with contextlib.suppress(OSError), open(os.path.join(model_dir, REVISION_FILE), "w") as f:
        f.write(revision)


def verify_model(
    model_dir: str, hf_subdir: str, revision: str | None = None,
    optional_files=None,
) -> VerifyResult:
    """Verify that LFS files in model_dir match the hashes HF reports.

    Uses the commit SHA pinned in .hf_revision (written at download time)
    so that upstream updates to main don't reclassify previously-good
    local files as corrupt. Falls back to 'main' for models downloaded
    before revision pinning existed.

    If ``revision`` is provided it overrides the on-disk pin — used by
    verify_if_needed when it resolves the current main SHA for unpinned
    legacy installs.

    ``optional_files`` — filenames declared as `optional_files` in the
    model's KNOWN_MODELS entry (best-effort downloads that don't gate
    install completeness). An expected LFS entry that's in this set AND
    absent locally is NOT reported as missing — otherwise a 2.5 install
    that skipped its optional ToL files (e.g. list_repo_files was down
    at download time) would be flagged as corrupt as soon as HF has the
    files but disk doesn't. An optional file that IS present is still
    hash-verified: a corrupt-but-present optional still needs to surface.

    Non-LFS files (config.json, tokenizer.json) are not checked here —
    that's _classify_model_state's job (file presence) and the model
    loader's job (parse-time validation).
    """
    if revision is None:
        revision = _read_pinned_revision(model_dir)
    expected = fetch_expected_hashes(hf_subdir, revision=revision)
    optional = set(optional_files or ())
    mismatches: list[str] = []
    missing: list[str] = []
    for basename, expected_sha in expected.items():
        path = os.path.join(model_dir, basename)
        if not os.path.isfile(path):
            if basename in optional:
                # Optional file absent locally — treated as "not
                # installed", never as corruption. Callers keep the
                # install usable for label-list mode; the label-free
                # gate in tree_of_life_ready() surfaces the real state.
                continue
            missing.append(basename)
            continue
        if sha256_file(path) != expected_sha:
            mismatches.append(basename)
    return VerifyResult(
        ok=not mismatches and not missing,
        mismatches=mismatches,
        missing=missing,
    )


def _has_pinned_revision(model_dir: str) -> bool:
    """Return True if the model directory has a .hf_revision file."""
    return os.path.isfile(os.path.join(model_dir, REVISION_FILE))


def verify_if_needed(
    model_id: str, model_dir: str, hf_subdir: str,
    optional_files=None,
) -> None:
    """Verify the model unless already verified in this process.

    **Pinned installs** (have .hf_revision): hard-fail on mismatch — the
    pinned revision is the exact commit that was downloaded, so a mismatch
    is unambiguous corruption.  Writes .verify_failed and raises
    ModelCorruptError.

    **Unpinned legacy installs** (no .hf_revision): soft-fail on mismatch.
    These predate revision pinning and must be compared against current
    main, but a mismatch could be upstream version drift rather than
    corruption.  On success the install is auto-pinned for future checks;
    on mismatch a warning is logged but the pipeline is not blocked.

    On hash-fetch failure (VerifyError — network outage, transient HF API
    error), records the failure time in _verify_error_cache and returns
    without writing .verify_failed so the pipeline continues fail-open.

    ``optional_files`` — passed through to verify_model so declared
    optional files that never made it to disk aren't flagged as
    corruption on the next verification pass. See verify_model for the
    full rationale.
    """
    if _is_verified(model_id):
        return

    # Fail-open for recent hash-fetch failures so repeated pipeline starts
    # don't each stall for the full _FETCH_TIMEOUT on every model.
    age = _recent_error_age(model_id)
    if age is not None and age < _VERIFY_ERROR_TTL:
        return

    pinned = _has_pinned_revision(model_dir)

    if not pinned:
        _verify_unpinned(
            model_id, model_dir, hf_subdir, optional_files=optional_files,
        )
        return

    # --- Pinned install: hard-fail on mismatch ---
    try:
        result = verify_model(
            model_dir, hf_subdir, optional_files=optional_files,
        )
    except VerifyError as e:
        _record_error(model_id)
        write_verify_skipped(model_dir, str(e))
        return

    if not result.ok:
        try:
            with open(os.path.join(model_dir, VERIFY_FAILED_SENTINEL), "w") as f:
                f.write(f"{result.missing}|{result.mismatches}\n")
        except OSError:
            pass
        raise ModelCorruptError(model_id, result)
    _mark_verified(model_id)
    sentinel = os.path.join(model_dir, VERIFY_FAILED_SENTINEL)
    if os.path.isfile(sentinel):
        with contextlib.suppress(OSError):
            os.unlink(sentinel)
    clear_verify_skipped(model_dir)


def _verify_unpinned(
    model_id: str, model_dir: str, hf_subdir: str,
    optional_files=None,
) -> None:
    """Verify a legacy install that has no .hf_revision pin.

    Fetches the current main SHA, verifies against it, and auto-pins on
    success.  On mismatch, logs a warning but does NOT write .verify_failed
    or raise — the mismatch is ambiguous (version drift vs corruption) and
    blocking the pipeline would be a migration regression.
    """
    try:
        latest_rev = fetch_latest_revision(ONNX_REPO)
    except VerifyError as e:
        _record_error(model_id)
        write_verify_skipped(model_dir, str(e))
        return

    try:
        result = verify_model(
            model_dir, hf_subdir, revision=latest_rev,
            optional_files=optional_files,
        )
    except VerifyError as e:
        _record_error(model_id)
        write_verify_skipped(model_dir, str(e))
        return

    if result.ok:
        write_pinned_revision(model_dir, latest_rev)
        _mark_verified(model_id)
        sentinel = os.path.join(model_dir, VERIFY_FAILED_SENTINEL)
        if os.path.isfile(sentinel):
            with contextlib.suppress(OSError):
                os.unlink(sentinel)
        clear_verify_skipped(model_dir)
    else:
        log.warning(
            "Model %s (no revision pin) does not match current main: "
            "mismatches=%s, missing=%s. Use 'Verify all models' in "
            "Settings or click Repair to re-download.",
            model_id, result.mismatches, result.missing,
        )
        # Cache as checked so we don't re-warn on every pipeline start.
        _mark_verified(model_id)
        # Clear any stale .verify_skipped: the hash fetch succeeded this
        # time, so the old "couldn't reach HF" reason no longer reflects
        # reality. Without this, a previously-unverified model keeps
        # showing the outdated network-error badge via get_models() even
        # though lazy verification actually ran.
        clear_verify_skipped(model_dir)


def clear_verified_cache(model_id: str) -> None:
    """Drop a model from the per-process verification cache so that the
    next call to verify_if_needed will re-hash. Called by download_model
    after a successful re-download."""
    with _cache_lock:
        _verified_this_process.discard(model_id)
        _verify_error_cache.pop(model_id, None)


def _hash_fetch_failed(weights_path: str, e: VerifyError) -> VerifyResult:
    """Record a failed hash fetch and return the result reported for it."""
    write_verify_skipped(weights_path, str(e))
    return VerifyResult(ok=False, missing=[f"<hash fetch failed: {e}>"])


def _verify_legacy_install(m: dict, weights_path: str, opt_files) -> VerifyResult:
    """Verify an unpinned install against current main; pin it on success."""
    model_id = m["id"]
    # Legacy install — resolve current main SHA so we verify
    # against an explicit revision, not the moving "main" ref.
    try:
        latest_rev = fetch_latest_revision(ONNX_REPO)
    except VerifyError as e:
        return _hash_fetch_failed(weights_path, e)
    try:
        result = verify_model(
            weights_path, m["hf_subdir"], revision=latest_rev,
            optional_files=opt_files,
        )
    except VerifyError as e:
        return _hash_fetch_failed(weights_path, e)
    if result.ok:
        write_pinned_revision(weights_path, latest_rev)
        _mark_verified(model_id)
        clear_verify_skipped(weights_path)
    else:
        # Mismatch is ambiguous for unpinned installs — don't
        # write .verify_failed, just report to the caller. But
        # do clear any stale .verify_skipped: the hash fetch
        # succeeded this round, so the old "couldn't reach HF"
        # reason no longer reflects reality. Without this, a
        # previously-unverified model stays stuck with an
        # outdated network-error badge and makes Retry look
        # ineffective even though verification actually ran.
        _mark_unverified(model_id)
        clear_verify_skipped(weights_path)
    return result


def _verify_pinned_install(m: dict, weights_path: str, opt_files) -> VerifyResult:
    """Verify a pinned install; a mismatch writes the .verify_failed sentinel."""
    model_id = m["id"]
    # --- Pinned install: hard-fail on mismatch ---
    try:
        result = verify_model(
            weights_path, m["hf_subdir"], optional_files=opt_files,
        )
    except VerifyError as e:
        return _hash_fetch_failed(weights_path, e)
    if not result.ok:
        sentinel = os.path.join(weights_path, VERIFY_FAILED_SENTINEL)
        try:
            with open(sentinel, "w") as f:
                f.write(
                    f"{result.missing}|{result.mismatches}\n"
                )
        except OSError:
            pass
        _mark_unverified(model_id)
    else:
        _mark_verified(model_id)
        clear_verify_skipped(weights_path)
    return result


def verify_all_models(
    models: list[dict], progress_callback=None, pause_callback=None, *, report=None,
) -> dict[str, VerifyResult]:
    """Verify every installed known-model that's in the 'ok' state.

    ``models`` is ``models.get_models()``; the caller passes it in because
    ``models`` imports this module.

    Used by the "Verify all models" button in Settings. Skips:
      - Models without an hf_subdir (custom models have no HF source of truth).
      - Models in 'incomplete' or 'missing' state (nothing to verify if files
        aren't all present yet — the Settings UI already shows Repair).

    **Pinned installs**: on mismatch writes .verify_failed so the Settings
    UI surfaces the Repair button (unambiguous corruption).

    **Unpinned legacy installs**: resolves the current main SHA, verifies
    against it, auto-pins on success.  On mismatch the result is reported
    to the caller but no sentinel is written — the mismatch is ambiguous
    (version drift vs corruption) and writing the sentinel would block
    pipelines until a forced re-download.

    Returns a dict mapping model_id -> VerifyResult for every model that
    was actually verified.
    """
    results: dict[str, VerifyResult] = {}
    installed = [m for m in models
                 if m.get("source") != "custom" and m.get("hf_subdir") and m.get("weights_path")
                 and m.get("state") in ("ok", "unverified")]
    for index, m in enumerate(installed):
        if pause_callback:
            pause_callback()
        model_id = m["id"]
        weights_path = m["weights_path"]
        if report:
            report(index, len(installed), f"Verifying {model_id}...")
        if progress_callback:
            progress_callback(f"Verifying {model_id}...")

        # Files declared optional_files must be excluded from the
        # missing-check when absent locally — otherwise a model whose
        # optional artifacts weren't downloaded (bioclip-2.5 pre-upload)
        # would fail verify_all_models even though every required file
        # is intact.
        opt_files = m.get("optional_files") or ()

        if _has_pinned_revision(weights_path):
            results[model_id] = _verify_pinned_install(m, weights_path, opt_files)
        else:
            results[model_id] = _verify_legacy_install(m, weights_path, opt_files)
    if report:
        report(len(installed), len(installed), "")
    return results
