"""One bounded Vireo QA run. Called from the user's systemd timers."""

import argparse
import fcntl
import json
import os
import random
import re
import shutil
import subprocess
import tempfile
import time
import traceback
from datetime import datetime
from pathlib import Path

from agent import GOALS, explore
from report import digest
from sandbox import BIN, STORE, command, git, materialize, update

MODES = ("smoke", "stress", "journeys", "storage", "performance", "quality", "explore", "digest")
PYTEST = ["-m", "pytest", "-o", "addopts=", "-q", "-ra", "--tb=short",
          "--timeout=120", "--timeout-method=thread", "--maxfail=5"]
BROWSER = [*PYTEST, "--browser-channel", "chrome", "--tracing=retain-on-failure",
           "--screenshot=only-on-failure", "--output=/results/playwright"]


def jobs(mode, seed):
    if mode == "smoke":
        yield "library", [*BROWSER, "@/qa/smoke.txt"], {}
    elif mode == "stress":
        yield "navigation", [*BROWSER, "tests/e2e/test_library_inflight.py"], {
            "VIREO_QA_SEED": seed, "VIREO_QA_CASES": 12,
        }
    elif mode == "journeys":
        yield "workflows", [*BROWSER, "@/qa/journeys.txt"], {}
        yield "mixed-trip", [*BROWSER, "tests/e2e/test_qa_trip.py"], {}
    elif mode == "storage":
        yield "upgrades", [*PYTEST, "vireo/tests/test_release_catalog_upgrades.py",
                           "vireo/tests/test_migration_data_safety.py", "vireo/tests/test_storage_migration.py",
                           "vireo/tests/test_import_resume_takeover.py", "vireo/tests/test_jobs_in_place_restart.py",
                           "vireo/tests/test_export_metadata.py", "vireo/tests/test_export.py"], {}
        yield "outages", [*PYTEST, "vireo/tests/test_scan_volume_outage.py"], {}
        yield "interruptions", [*PYTEST, "@/qa/storage.txt"], {}
        yield "originals", [*PYTEST, "--timeout=2100", "vireo/tests/test_photo_safety_invariants.py",
                            f"--hypothesis-seed={seed}", "--hypothesis-show-statistics"], {
            "VIREO_INVARIANTS_PROFILE": "nightly",
        }
    elif mode == "performance":
        yield "viewer", [*PYTEST, "-s", "--browser-channel", "chrome", "tests/e2e/test_library_viewer_performance.py"], {}
        for size in (100_000, 1_000_000):
            yield f"library-{size}", ["scripts/benchmark_library.py", "--photos", str(size), "--enforce"], {}
        yield "views", ["scripts/benchmark_library_views.py", "--photos", "1000000"], {}
    elif mode == "quality":
        yield "decoder", ["scripts/build_rawpy_snapshot.py", "--check"], {}
        yield "camera", ["scripts/check_nikon_raw.py", "--samples", "/raw", "--report", "/results/camera.json"], {}
        yield "ranking", [*PYTEST, "vireo/tests/test_subject_checks.py", "vireo/tests/test_import_keepers.py",
                          "vireo/tests/test_subject_ranking.py", "vireo/tests/test_highlight_rankings.py"], {}
        yield "predictions", ["/qa/quality.py"], {}


def check(src, folder, name, args, env):
    artifacts = folder / "artifacts"
    artifacts.mkdir(parents=True)
    private = name in ("predictions", "mixed-trip")
    with (folder / "run.log").open("w") as log:
        try:
            status = subprocess.run(command(src, artifacts, args, private=private, env=env),
                                    stdout=log, stderr=subprocess.STDOUT, timeout=2400).returncode
        except subprocess.TimeoutExpired:
            return ["timeout"]
    content = (folder / "run.log").read_text(errors="replace")
    if status:
        failures = re.findall(r"^(?:FAILED|ERROR) (\S+)", content, flags=re.MULTILINE)
        return failures or [f"exit {status}"]
    skips = re.findall(r"^SKIPPED .+$", content, flags=re.MULTILINE)
    if any(not line.endswith(": test volume preserves case and Unicode normalization") for line in skips):
        return ["skipped checks"]
    if name.startswith("library-") or name in ("viewer", "views", "predictions"):
        # The server may log configuration details before the measurement.
        start = content.rfind("\n{") + 1
        metrics = json.JSONDecoder().raw_decode(content[start:])[0]
        (folder / "metrics.json").write_text(json.dumps(metrics))
    return []


def run_job(sha, folder, name, args, env):
    started = time.monotonic()
    attempts = []
    for label in (name, name + "-retry"):
        with tempfile.TemporaryDirectory(dir=STORE) as tmp:
            src = Path(tmp) / "source"
            materialize(sha, src)
            if name == "workflows":
                (src / "build").mkdir(exist_ok=True)
                (src / "build/nikon-raw-samples").symlink_to("/raw")
            if name == "mixed-trip":
                shutil.copyfile(BIN / "trip.py", src / "tests/e2e/test_qa_trip.py")
            failures = check(src, folder / label, name, args, env)
            gallery = src / "build/photo-review"
            if failures and name == "workflows" and gallery.resolve().is_relative_to(src) and gallery.is_dir():
                shutil.copytree(gallery, folder / label / "photo-review", symlinks=True)
        attempts.append(failures)
        if not failures:
            break
    state = "passed"
    if len(attempts) == 2:
        if not failures:
            state = "flaky"
        elif set(failures).intersection(attempts[0]):
            state = "failed"
        else:
            state = "inconsistent"
    return dict(name=name, state=state, attempts=attempts, seconds=round(time.monotonic() - started, 1))


def save(path, obj):
    tmp = path.with_suffix(".new")
    tmp.write_text(json.dumps(obj, indent=2) + "\n")
    tmp.replace(path)


def execute(mode, revision=None, seed=None):
    if mode == "digest":
        digest()
        return 0
    now = datetime.now()
    if seed is None:
        seed = now.toordinal() * 3 + now.hour // 8 if mode == "explore" else random.randrange(2**31)
    folder = STORE / "runs" / (now.strftime("%Y%m%d-%H%M%S-%f-") + mode)
    latest = STORE / (mode + ".json")
    result = dict(mode=mode, run=folder.name, seed=seed, started=time.time(), replay=bool(revision), checks=[])
    try:
        with (STORE / "git.lock").open("a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            sha = git("rev-parse", "--verify", revision + "^{commit}") if revision else update()
        result["commit"] = sha
        if not revision and mode == "smoke" and latest.exists():
            previous = json.loads(latest.read_text())
            if previous.get("commit") == sha and previous["state"] != "error":
                return 0
        if shutil.disk_usage(STORE).free < 15 * 1024**3:
            raise RuntimeError("Less than 15 GiB available")
        folder.mkdir()
        if mode == "explore":
            index = seed % len(GOALS)
            with tempfile.TemporaryDirectory(dir=STORE) as tmp:
                src = Path(tmp) / "source"
                materialize(sha, src)
                state = explore(src, folder, index)
            result["checks"].append(dict(name="explorer", state=state, goal=GOALS[index]))
            if state == "review":
                verification = folder / "verification"
                verification.mkdir()
                with tempfile.TemporaryDirectory(dir=STORE) as tmp:
                    src = Path(tmp) / "source"
                    materialize(sha, src)
                    result["checks"][0]["independent_run"] = explore(src, verification, index)
        for name, args, env in jobs(mode, seed):
            result["checks"].append(run_job(sha, folder, name, args, env))
        states = {c["state"] for c in result["checks"]}
        result["state"] = next(s for s in ("failed", "inconsistent", "review", "flaky", "passed") if s in states)
    except Exception as exc:
        folder.mkdir(exist_ok=True)
        (folder / "error.log").write_text(traceback.format_exc())
        result.update(state="error", error=type(exc).__name__)
    result["seconds"] = round(time.time() - result["started"], 1)
    save(folder / "result.json", result)
    if not revision:
        save(latest, result)
    print(json.dumps(result), flush=True)
    return int(result["state"] in ("error", "failed", "inconsistent"))


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("mode", choices=MODES)
    parser.add_argument("--seed", type=int)
    parser.add_argument("--revision", type=lambda s: s if re.fullmatch("[0-9a-f]{7,40}", s) else parser.error("Use a commit ID"))
    opts = parser.parse_args()
    os.umask(0o077)
    (STORE / "runs").mkdir(exist_ok=True, parents=True)
    with (STORE / (opts.mode + ".lock")).open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        return execute(opts.mode, opts.revision, opts.seed)


if __name__ == "__main__":
    raise SystemExit(main())
