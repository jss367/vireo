"""Accept only a completed Linux check for this merge, attempt and selection.

All other outcomes leave the job's normal hosted steps enabled. Run with -I
so the API client cannot import modules from the checkout.
"""

import hashlib
import http.client
import json
import os
import sys
import time
import urllib.request
from datetime import datetime
from pathlib import Path

# Stable GitHub account ID for jss367. Workflows using GITHUB_TOKEN act as a bot.
OWNER_ID = 3067731
WAIT_SECONDS = {"lint": 45, "typecheck": 120, "chromium": 300, "webkit": 300, "unit": 120}
# Omni's services/github/evidence.ts skips individual uncompressed files above this limit.
MAX_SELECTION_BYTES = 256 * 1024


def result(statuses, prefix, merge, task, selection):
    decision = "unavailable"
    seen = set()
    for status in statuses:
        # GitHub returns newest first and treats context names as case-insensitive.
        # Even a rejected update supersedes every older pass for that context.
        context = status["context"].lower()
        if context in seen:
            continue
        seen.add(context)
        if status["creator"]["id"] != OWNER_ID or status["state"] != "success":
            continue
        if context == prefix + task and status["description"] == (
            f"{merge} {selection}" if task == "unit" else merge
        ):
            # Only the exact status record we accepted may satisfy the final gate.
            status_id = status["id"]
            if type(status_id) is int and status_id > 0:
                return status_id
        if context == prefix + "routing":
            # A routing decision can only authorize waiting. Keep looking
            # for the actual receipt, including on a runner that started late.
            requested = f"unit={selection}" if task == "unit" else task
            planned_merge, *tasks = (status["description"] or "").split(" ")
            if planned_merge == merge:
                decision = "hosted"
                if requested in tasks:
                    created = datetime.fromisoformat(status["created_at"]).timestamp()
                    if 0 <= time.time() - created < WAIT_SECONDS[task]:
                        decision = "waiting"
    return decision


def wait_for_pass(task):
    env = os.environ
    prefix = f"vireo-linux/{env['GITHUB_RUN_ID']}/{env['GITHUB_RUN_ATTEMPT']}/"
    selection = None
    if task == "unit":
        with Path(".test-impact/selected.txt").open("rb") as file:
            contents = file.read(MAX_SELECTION_BYTES + 1)
        if len(contents) > MAX_SELECTION_BYTES:
            print(f"Unit selection exceeds the Linux worker's {MAX_SELECTION_BYTES // 1024} KiB limit.")
            return None
        selection = hashlib.sha256(contents).hexdigest()
    request = urllib.request.Request(
        f"https://api.github.com/repos/jss367/vireo/commits/{env['HEAD_SHA']}/statuses?per_page=100",
        headers={"Authorization": f"Bearer {env['GH_TOKEN']}"},
    )
    start = time.monotonic()
    while time.monotonic() - start < WAIT_SECONDS[task]:
        with urllib.request.urlopen(request, timeout=5) as response:
            state = result(json.load(response), prefix, env["GITHUB_SHA"], task, selection)
        if isinstance(state, int):
            return state
        if state == "hosted":
            break
        if state == "unavailable" and time.monotonic() - start >= 30:
            break
        # Browser tests take several minutes. Limit requests against the
        # repository's shared Actions API allowance once lint has passed.
        time.sleep(20 if state == "waiting" and task in {"chromium", "webkit"} else 6)
    return None


if __name__ == "__main__":
    try:
        accepted = wait_for_pass(sys.argv[1])
        if accepted:
            with open(os.environ["GITHUB_OUTPUT"], "a") as output:
                print(f"status_id={accepted}", file=output)
            # Omni can recheck this exact ID through the job's Check Run API.
            print(f"::notice::vireo-receipt-v1 {accepted}")
        else:
            print("No matching pass. Running on GitHub.")
    except (OSError, ValueError, KeyError, TypeError, http.client.HTTPException):
        print("Linux result unavailable. Running on GitHub.")
