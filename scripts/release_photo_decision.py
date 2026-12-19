"""Fetch verified images for Codex and submit only its explicit visual verdict.

Run from the reviewer's trusted checkout. A webhook is a wake-up signal, never
authority to approve a deployment or a source of URLs, code or file paths.
"""
import argparse
import hashlib
import io
import json
import re
import subprocess
import time
import zipfile
from pathlib import Path

REPO = "jss367/vireo"
ENVIRONMENT = 31399985647
BUILDS = {"Build (linux-x86_64)", "Build (macos-arm64)", "Build (windows-x86_64)"}


def api(path, body=None, *, binary=False):
    cmd = ["gh", "api", "--hostname", "github.com", f"repos/{REPO}/{path}"]
    if body is not None:
        cmd += ["--method", "POST", "--input", "-"]
    data = subprocess.check_output(cmd, input=json.dumps(body).encode() if body else None, timeout=90)
    return data if binary else json.loads(data)


def require(condition, message):
    if not condition:
        raise ValueError(message)


def candidate(run_id, attempt, sha, *, wait=False):
    require(run_id > 0 and attempt > 0 and re.fullmatch("[0-9a-f]{40}", sha), "Invalid run identifiers")
    path = f"actions/runs/{run_id}"
    run = api(path)
    require(
        run["workflow_id"] == 252441215 and run["path"] == ".github/workflows/build-release.yml"
        and run["head_repository"]["full_name"] == REPO and run["actor"]["login"] == "jss367"
        and run["event"] in {"push", "workflow_dispatch"} and run["run_attempt"] == attempt
        and run["head_sha"] == sha and run["status"] != "completed",
        "Not a current Vireo release",
    )
    ref = run["head_branch"]
    if run["event"] == "push" or ref != "main":
        require(re.fullmatch(r"v\d+\.\d+\.\d+", ref), "Unexpected release ref")
        require(api(f"commits/refs/tags/{ref}")["sha"] == sha, "Release tag moved")
    require(api(f"compare/{sha}...main?per_page=1")["merge_base_commit"]["sha"] == sha,
            "Release commit is outside main")
    jobs = api(f"{path}/jobs?per_page=100")["jobs"]
    passed = {j["name"]: j for j in jobs if j["conclusion"] == "success"}
    require(passed.keys() >= BUILDS, "Platform builds have not all passed")
    linux = passed["Build (linux-x86_64)"]
    # A partial retry can reuse a previous Linux build. GitHub relabels its
    # run_attempt, so bind the artifact to the actual build time as well.
    artifacts = api(f"{path}/artifacts?per_page=100")["artifacts"]
    matches = [a for a in artifacts
               if re.fullmatch(rf"photo-review-{sha}-[1-9][0-9]*", a["name"])
               and not a["expired"] and a["workflow_run"]["head_sha"] == sha
               and linux["started_at"] <= a["created_at"] <= linux["completed_at"]]
    require(len(matches) == 1, "Expected one gallery from the successful Linux build")
    # The request job finishes just before GitHub creates the deployment.
    deadline = time.monotonic() + (150 if wait else 0)
    while True:
        pending = api(f"{path}/pending_deployments")
        if any(d["environment"]["id"] == ENVIRONMENT and d["environment"]["name"] == "photo-review"
               and d["current_user_can_approve"] for d in pending):
            break
        require(time.monotonic() < deadline, "No reviewable photo deployment")
        time.sleep(5)
    require(api(path)["run_attempt"] == attempt, "Run changed during verification")
    return matches[0]


def fetch(artifact, directory):
    require(0 < artifact["size_in_bytes"] <= 128 * 1024 * 1024, "Unexpected gallery size")
    data = api(f"actions/artifacts/{artifact['id']}/zip", binary=True)
    require("sha256:" + hashlib.sha256(data).hexdigest() == artifact["digest"], "Gallery digest mismatch")
    directory.mkdir(mode=0o700)
    # Never unpack arbitrary paths, HTML, scripts or symbolic links.
    with zipfile.ZipFile(io.BytesIO(data)) as archive:
        require(sum(item.file_size for item in archive.infolist()) <= 256 * 1024 * 1024, "Oversized gallery")
        for item in archive.infolist():
            if re.fullmatch(r"(camera|import|pair|process|portrait|crop|wildlife)/[a-z-]+\.(jpg|png)", item.filename):
                target = directory / item.filename
                target.parent.mkdir(exist_ok=True)
                with target.open("xb") as output:
                    output.write(archive.read(item))
    required = {"wildlife/browse.png", "process/offline.jpg", "process/restored.jpg"}
    for name in ("robin", "eagle", "shadow"):
        required.update({f"wildlife/{name}.png", f"wildlife/{name}-reference.png"})
    for folder in ("import", "pair", "portrait", "crop"):
        required.update(f"{folder}/{view}.jpg" for view in ("reference", "thumbnail", "preview", "full", "original"))
    for folder in ("process", "pair"):
        for view in ("browse", "highlights", "lightbox"):
            required.update({f"{folder}/{view}.png", f"{folder}/{view}-photo.png"})
    for name in sorted(required):
        require((directory / name).is_file() and (directory / name).stat().st_size, f"Missing {name}")
    print(f"Gallery {artifact['id']} saved to {directory}")


def decide(run_id, attempt, sha, artifact_id, verdict, findings):
    require(verdict in {"approved", "rejected"} and findings.strip(), "A visual decision and findings are required")
    artifact = candidate(run_id, attempt, sha)
    require(artifact["id"] == artifact_id, "Gallery changed after inspection")
    api(f"actions/runs/{run_id}/pending_deployments", {
        "environment_ids": [ENVIRONMENT],
        "state": verdict,
        "comment": f"Codex automated visual review of {sha}, gallery {artifact_id}. {findings}",
    })


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("run_id", type=int)
    parser.add_argument("attempt", type=int)
    parser.add_argument("sha")
    actions = parser.add_subparsers(dest="action", required=True)
    download = actions.add_parser("fetch")
    download.add_argument("directory", type=Path)
    decision = actions.add_parser("decide")
    decision.add_argument("artifact_id", type=int)
    decision.add_argument("verdict", choices=["approved", "rejected"])
    decision.add_argument("findings")
    args = parser.parse_args()
    if args.action == "fetch":
        fetch(candidate(args.run_id, args.attempt, args.sha, wait=True), args.directory)
    else:
        decide(args.run_id, args.attempt, args.sha, args.artifact_id, args.verdict, args.findings)


if __name__ == "__main__":
    main()
