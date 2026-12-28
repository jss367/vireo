"""Promote reviewed Vireo builds without rebuilding or changing their signatures."""

import json
import os
import re
import subprocess
import time
from pathlib import Path
from urllib.request import urlopen

REPO = "jss367/vireo"
CHANNELS = ("alpha", "beta", "stable")


def version(tag):
    if not re.fullmatch(r"v(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)", tag):
        raise ValueError(f"Expected a release tag like v1.2.3, got {tag!r}")
    return tuple(map(int, tag[1:].split(".")))


def heads(state):
    """Withdrawal alone can move a feed backward. Clients only install upgrades."""
    return {
        channel: max(
            (tag for tag, record in state["releases"].items()
             if channel in record and not record.get("withdrawn")),
            key=version,
        )
        for channel in CHANNELS
    }


def observe(state, live, now):
    # Start each clock only once the feed has actually been published. A
    # failed deploy or out-of-order build must never count as testing time.
    for channel in ("alpha", "beta"):
        record = state["releases"].get(live.get(channel))
        if record and channel in record and record[channel] is None:
            record[channel] = now


def advance(state, action, tag, now, alpha_hours, beta_hours, *, stable_frozen=False):
    releases = state["releases"]
    if action in ("pause", "resume"):
        state["paused"] = action == "pause"
    elif action == "tick":
        if state["paused"]:
            return
        if min(alpha_hours, beta_hours) <= 0:
            raise ValueError("Promotion delays must be positive")
        for source, target, hours in (("alpha", "beta", alpha_hours), ("beta", "stable", beta_hours)):
            if target == "stable" and stable_frozen:
                continue
            current = heads(state)[target]
            eligible = [
                t for t, r in releases.items()
                if r.get(source) is not None and now - r[source] >= hours * 3600
                and version(t) > version(current)
                and not r.get("blocked") and not r.get("withdrawn")
                and not (target == "stable" and r.get("approval_required"))
            ]
            if eligible:
                releases[max(eligible, key=version)][target] = now if target == "stable" else None
    else:
        if tag not in releases:
            raise ValueError("Select a registered release tag, including the v prefix")
        record = releases[tag]
        if record.get("withdrawn"):
            raise ValueError("Withdrawals are permanent. Publish a fixed version instead.")
        if action == "withdraw":
            if tag == heads(state)["stable"] and not any(
                t != tag and "stable" in r and not r.get("withdrawn") for t, r in releases.items()
            ):
                raise ValueError("Cannot withdraw the only Stable release. Promote a fix first.")
            record["withdrawn"] = True
        elif "stable" in record:
            raise ValueError("Already promoted to Stable")
        elif action in ("block", "unblock"):
            record["blocked"] = action == "block"
        elif action in ("require-approval", "approve"):
            record["approval_required"] = action == "require-approval"
        elif action in ("promote-beta", "promote-stable"):
            if action == "promote-stable" and stable_frozen:
                raise ValueError("Stable is frozen. Clear STABLE_FROZEN before promoting.")
            target = action.removeprefix("promote-")
            if record.get("blocked") or (target == "stable" and record.get("approval_required")):
                raise ValueError("Clear the block or approval requirement first")
            if version(tag) <= version(heads(state)[target]):
                raise ValueError(f"{target} already has this or a newer version")
            # An urgent fix can go directly to Stable. Faster channels also get it.
            record.setdefault("beta", None)
            if target == "stable":
                record["stable"] = now
        else:
            raise ValueError(f"Unknown action {action}")


def api(path, **fields):
    command = ["gh", "api", f"repos/{REPO}/{path}"]
    if fields:
        command += ["--method", "PATCH", "--input", "-"]
    return json.loads(subprocess.check_output(
        command, input=json.dumps(fields).encode() if fields else None, timeout=60,
    ))


def manifest_for(release):
    tag = release["tag_name"]
    version(tag)
    assets = {asset["name"]: asset for asset in release["assets"]}
    v = tag[1:]
    required = {"latest.json", f"Vireo_{v}_aarch64.dmg", f"Vireo_{v}_amd64.deb", f"Vireo_{v}_x64-setup.exe"}
    if release["draft"] or required - assets.keys():
        raise ValueError(f"Missing published installers for {tag}")
    with urlopen(assets["latest.json"]["browser_download_url"], timeout=30) as response:
        manifest = json.load(response)
    if manifest["version"] != v:
        raise ValueError("Manifest does not match the tag")
    for platform, name in {
        "darwin-aarch64": "Vireo_aarch64.app.tar.gz",
        "windows-x86_64": f"Vireo_{v}_x64-setup.exe",
        "linux-x86_64": f"Vireo_{v}_amd64.AppImage",
    }.items():
        entry = manifest["platforms"][platform]
        if not entry["signature"].strip() or entry["url"] != assets[name]["browser_download_url"]:
            raise ValueError(f"Invalid {platform} updater for {tag}")
    return manifest


def register(state, release, now, *, baseline=False, approval=False):
    tag = release["tag_name"]
    version(tag)
    if tag in state["releases"]:
        return  # A retry must never clear a veto or restart a timer.
    if baseline == release["prerelease"]:
        raise ValueError("Unexpected release status")
    record = {"alpha": None, "manifest": manifest_for(release)}
    if baseline:
        record.update(alpha=now, beta=now, stable=now)
    elif approval:
        record["approval_required"] = True
    state["releases"][tag] = record


def write_json(path, data):
    path.write_text(json.dumps(data, indent=2, sort_keys=True) + "\n")


def verify_release(state, tag):
    release = api(f"releases/tags/{tag}")
    if manifest_for(release) != state["releases"][tag]["manifest"]:
        raise ValueError(f"{tag} assets changed since registration")
    return release


def save(directory, state):
    selected = heads(state)
    write_json(directory / "state.json", state)
    write_json(directory / "channels.json", selected)
    for channel, tag in selected.items():
        write_json(directory / f"{channel}.json", state["releases"][tag]["manifest"])


def reconcile(state, latest):
    """Recover from interruption after the state commit or either GitHub edit."""
    selected = heads(state)
    stable = selected["stable"]
    if latest["tag_name"] != stable:
        release = verify_release(state, stable)
        api(f"releases/{release['id']}", prerelease=False, make_latest="true")
    for tag, record in state["releases"].items():
        if record.get("withdrawn") and "stable" in record:
            release = api(f"releases/tags/{tag}")
            if not release["prerelease"]:
                api(f"releases/{release['id']}", prerelease=True, make_latest="false")


def deployed_channels():
    try:
        with urlopen("https://vireo.photo/updates/channels.json", timeout=20) as response:
            return json.load(response)
    except (OSError, ValueError) as error:
        # A Pages outage must not prevent a block or withdrawal.
        print(f"Cannot confirm deployed feeds: {error}")
        return {}


def main():
    directory = Path(os.environ["CHANNEL_DIR"])
    action = os.environ.get("ACTION") or "tick"
    tag = os.environ.get("TAG", "")
    now = int(time.time())
    latest = api("releases/latest")
    path = directory / "state.json"
    if path.exists():
        state = json.loads(path.read_text())
    else:
        state = {"paused": False, "releases": {}}
        register(state, latest, now, baseline=True)

    if latest["tag_name"] not in state["releases"]:
        raise ValueError("GitHub Latest changed outside the release workflow")
    live = deployed_channels()
    previous = heads(state)
    observe(state, live, now)
    stable_frozen = os.environ.get("STABLE_FROZEN", "").strip().lower() not in ("", "false")
    if action == "publish":
        version(tag)
        register(state, api(f"releases/tags/{tag}"), now, approval=os.environ.get("REQUIRE_APPROVAL") == "true")
    else:
        advance(
            state, action, tag, now, int(os.environ["ALPHA_HOURS"]), int(os.environ["BETA_HOURS"]),
            stable_frozen=stable_frozen,
        )
        # A separate website deployment can pick up the branch immediately.
        # Validate changed feeds before pushing any new channel decisions.
        for channel, selected in heads(state).items():
            if previous[channel] != selected:
                verify_release(state, selected)
    save(directory, state)
    git = ["git", "-C", str(directory)]
    subprocess.run([*git, "add", "*.json"], check=True)
    if subprocess.check_output([*git, "diff", "--cached", "--name-only"]):
        decision = f"{action} {tag}".strip()
        message = f"Update channels ({decision}) by {os.environ['GITHUB_ACTOR']}"
        subprocess.run([*git, "commit", "-m", message], check=True)
        subprocess.run([*git, "push", "origin", "HEAD:refs/heads/release-channels"], check=True)
    with open(os.environ["GITHUB_STEP_SUMMARY"], "a") as summary:
        print("Automatic promotion", "paused" if state["paused"] else "enabled", file=summary)
        if stable_frozen:
            print("\nStable promotions are frozen (STABLE_FROZEN).", file=summary)
        for channel, selected in heads(state).items():
            print(f"\n- {channel.capitalize()} {selected}", file=summary)
        for t, r in state["releases"].items():
            flags = [flag for flag in ("blocked", "withdrawn", "approval_required") if r.get(flag)]
            if flags:
                print(f"- {t} {', '.join(flags)}", file=summary)
    reconcile(state, latest)
    # Retry a canceled or failed Pages deployment on the next hourly run.
    if live != heads(state):
        subprocess.run(["gh", "workflow", "run", "deploy-website.yml", "--ref", "main"], check=True)


if __name__ == "__main__":
    main()
