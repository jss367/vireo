"""Local history and a single deduplicated daily event for Omni."""

import json
import re
import shlex
import shutil
import subprocess
import time
from collections import Counter
from datetime import date
from pathlib import Path
from urllib.request import Request, urlopen

from agent import propose
from sandbox import STORE


def results():
    for path in sorted((STORE / "runs").glob("*/result.json")):
        if path.is_file():
            result = json.loads(path.read_text())
            if not result.get("replay"):
                yield result


def problems(row):
    if row["state"] == "error":
        yield row["mode"] + " " + row["error"]
    for check in row["checks"]:
        if check["state"] == "review":
            yield check["goal"]
        for attempt in check.get("attempts", []):
            for label in attempt:
                if check["name"] in ("mixed-trip", "predictions"):
                    yield check["name"] + " offline check"
                    continue
                yield check["name"] + " " + re.sub(r"\[chromium-\d+\]$", "", label)


def summarize(rows, now):
    recent = [row for row in rows if row["started"] >= now - 86400]
    states = Counter(r["state"] for r in recent)
    counts = ", ".join(f"{n} {s}" for s, n in states.items())
    noun = "run" if len(recent) == 1 else "runs"
    lines = [f"{len(recent)} test {noun} in the past 24 hours. {counts}".rstrip()]
    prior = {label for r in rows if r["started"] < now - 86400 for label in problems(r)}
    issues = {}
    for row in recent:
        for label in set(problems(row)):
            issues[label] = row
    if not recent:
        lines.append("No completed checks. Check the Linux timers.")
    for label, row in issues.items():
        prefix = "Seen before" if label in prior else "New"
        lines.append(f'{prefix} ({row["state"]}) {label} · {row["run"]}')
        folder = STORE / "runs" / row["run"]
        if row["mode"] == "explore" and (folder / "review.txt").exists():
            lines.append((folder / "review.txt").read_text()[:500])
            followup = row["checks"][0].get("independent_run")
            if followup:
                lines.append("Independent attempt · " + followup)
        if (folder / "proposal.md").exists():
            lines.append("Investigation in " + row["run"] + "/proposal.md")
    for mode in ("smoke", "stress", "journeys", "performance", "quality", "storage", "explore"):
        group = [r for r in recent if r["mode"] == mode]
        if group:
            last = group[-1]
            noun = "run" if len(group) == 1 else "runs"
            lines.append(f'{mode} · {len(group)} {noun} · latest {last["state"]} on {last.get("commit", "unknown")[:9]}')
        elif mode != "smoke":
            lines.append(f"{mode} · no completed runs")
    return lines


def trends(rows):
    lines = []
    for check in ("predictions", "library-100000", "library-1000000", "views", "viewer"):
        samples = []
        for row in reversed(rows):
            file = STORE / "runs" / row["run"] / check / "metrics.json"
            if file.is_file() and not file.is_symlink():
                samples.append(json.loads(file.read_text()))
                if len(samples) == 2:
                    break
        if not samples:
            continue
        latest = samples[0]
        if check == "views":
            lines.append("Million-photo queries in ms · " + ", ".join(
                f"{name.replace('_', ' ')} {max(data['milliseconds']):g} max" for name, data in latest.items()))
            continue

        def score(key, latest=latest, previous=samples[-1]):
            value = latest[key]
            delta = value - previous.get(key, value)
            return f"{value:g}" + (f" ({delta:+.3g})" if delta else "")

        if check == "viewer":
            lines.append(f"Warm 1:1 photo switches · median {score('median_ms')} ms, "
                         f"95th percentile {score('p95_ms')} ms.")
        elif check == "predictions":
            lines.extend([
                f"Species tags · first match {score('species_first')} of {latest['species_examples']}, "
                f"top five {score('species_top_five')}.",
                f"Groups with a previous pick · first {score('pick_first')} of {latest['groups_with_picks']}, "
                f"top three {score('pick_top_three')}.",
                f"Simulated first subject suggestion · {score('subject_suggestion_matches')} of "
                f"{latest['chosen_subjects']} match the saved choice. No changes applied.",
            ])
        else:
            lines.append(f"{latest['photos']:,} photos · startup {score('startup_seconds')} s, "
                         f"Browse {score('browse_init_seconds')} s, folders {score('folder_tree_seconds')} s.")
    return lines


def post(title, body, key, urgency="digest"):
    env = Path.home() / ".omni/env"
    value = next(line.split("=", 1)[1] for line in env.read_text().splitlines() if line.startswith("HUB_TOKEN="))
    token = shlex.split(value)[0]
    payload = dict(source="vireo-qa", title=title, body=body[:3950], urgency=urgency, dedupe_key=key)
    request = Request("http://127.0.0.1:4747/events", data=json.dumps(payload).encode(),
                      headers={"Authorization": "Bearer " + token, "Content-Type": "application/json"})
    with urlopen(request, timeout=10) as response:
        response.read()


def triage(rows, now):
    # Never pass private images, predictions, browser archives or fixture output to Codex.
    seen = {key for r in rows if r["started"] < now - 86400 for key in problems(r)}
    remaining = 2
    for row in reversed(rows):
        if not remaining or row["started"] < now - 86400:
            break
        if row["state"] not in ("failed", "review") or not set(problems(row)) - seen:
            continue
        seen.update(problems(row))
        folder = STORE / "runs" / row["run"]
        if (folder / "proposal.md").exists():
            continue
        evidence = []
        if row["mode"] == "explore":
            for attempt in (folder, folder / "verification"):
                if (attempt / "review.txt").exists():
                    evidence.append((attempt / "review.txt").read_text())
                    evidence.append((attempt / "browser/steps.jsonl").read_text())
        for check in row["checks"]:
            if check["state"] != "failed" or check["name"] not in ("navigation", "library", "workflows"):
                continue
            for suffix in ("", "-retry"):
                path = folder / (check["name"] + suffix) / "run.log"
                if path.is_file() and not path.is_symlink():
                    evidence.append(path.read_text(errors="replace")[-7000:])
        if evidence:
            remaining -= 1
            try:
                context = {key: row.get(key) for key in ("commit", "mode", "seed")}
                propose(folder, json.dumps(context) + "\n" + "\n".join(evidence))
            except (OSError, subprocess.SubprocessError) as error:
                print("Could not draft a proposal", type(error).__name__)


def digest():
    today = date.today().isoformat()
    now = time.time()
    rows = list(results())
    triage(rows, now)
    lines = summarize(rows, now) + trends(rows)
    body = "\n".join(lines)
    (STORE / "daily.txt").write_text(body + "\n")
    print(body)
    for folder in (STORE / "runs").iterdir():
        if folder.is_dir() and not folder.is_symlink() and folder.stat().st_mtime < now - 14 * 86400:
            shutil.rmtree(folder)
    post(f"Vireo testing for {today}", body, "daily-" + today)
