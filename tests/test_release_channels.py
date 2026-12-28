"""Test the release policy with a fake clock and no live publishing."""

import io
import json
from pathlib import Path

import pytest
import yaml

from scripts import release_channels as channels

BASE = "v0.83.1"
NEXT = "v0.84.0"
FIX = "v0.84.1"
HOUR = 3600


@pytest.fixture
def state(monkeypatch):
    result = {"paused": False, "releases": {}}
    monkeypatch.setattr(channels, "manifest_for", lambda r: {"version": r["tag_name"][1:]})
    channels.register(result, {"tag_name": BASE, "prerelease": False}, 0, baseline=True)
    publish(result, NEXT, 0)
    return result


def publish(state, tag, hour):
    channels.register(state, {"tag_name": tag, "prerelease": True}, hour * HOUR)
    channels.observe(state, channels.heads(state), hour * HOUR)


def run(state, hour, action="tick", tag=NEXT):
    channels.advance(state, action, tag, hour * HOUR, 24, 72)
    selected = channels.heads(state)
    channels.observe(state, selected, hour * HOUR)
    return tuple(selected.values())


def test_boundaries_and_catch_up_without_another_release(state):
    assert run(state, 23) == (NEXT, BASE, BASE)
    assert run(state, 24) == (NEXT, NEXT, BASE)
    assert run(state, 95) == (NEXT, NEXT, BASE)
    assert run(state, 96) == (NEXT, NEXT, NEXT)


def test_stable_freeze_keeps_beta_moving_and_rejects_manual_promotion(state):
    run(state, 24)
    publish(state, FIX, 25)
    channels.advance(state, "tick", "", 100 * HOUR, 24, 72, stable_frozen=True)
    assert channels.heads(state) == {"alpha": FIX, "beta": FIX, "stable": BASE}
    with pytest.raises(ValueError, match="Stable is frozen"):
        channels.advance(state, "promote-stable", FIX, 101 * HOUR, 24, 72, stable_frozen=True)
    assert run(state, 102) == (FIX, FIX, NEXT)


def test_missing_deployment_does_not_start_clock(state):
    channels.register(state, {"tag_name": FIX, "prerelease": True}, 0)
    run(state, 0, "block")
    # Simulate an interrupted deployment of the Beta feed.
    channels.advance(state, "tick", "", 24 * HOUR, 24, 72)
    assert state["releases"][FIX]["beta"] is None
    assert run(state, 200) == (FIX, FIX, BASE)
    assert run(state, 272) == (FIX, FIX, FIX)


def test_alpha_veto_survives_retry_and_manual_promotion(state):
    run(state, 1, "block")
    publish(state, NEXT, 2)
    assert run(state, 200) == (NEXT, BASE, BASE)
    with pytest.raises(ValueError, match="block"):
        run(state, 200, "promote-beta")
    run(state, 201, "unblock")
    assert run(state, 202) == (NEXT, NEXT, BASE)


def test_beta_veto_and_fix_skip_bad_build(state):
    run(state, 24)
    run(state, 25, "block")
    publish(state, FIX, 26)
    assert run(state, 50) == (FIX, FIX, BASE)
    assert run(state, 96) == (FIX, FIX, BASE)
    assert run(state, 122) == (FIX, FIX, FIX)


def test_pause_then_choose_newest_eligible_by_numeric_version(state):
    run(state, 1, "pause")
    publish(state, "v0.84.9", 2)
    publish(state, "v0.84.10", 3)
    assert run(state, 100) == ("v0.84.10", BASE, BASE)
    run(state, 101, "resume")
    assert run(state, 102) == ("v0.84.10", "v0.84.10", BASE)
    assert run(state, 174) == ("v0.84.10",) * 3


def test_explicit_approval_and_urgent_fix(state):
    run(state, 1, "require-approval")
    assert run(state, 2, "promote-beta") == (NEXT, NEXT, BASE)
    assert run(state, 100) == (NEXT, NEXT, BASE)
    with pytest.raises(ValueError, match="approval"):
        run(state, 101, "promote-stable")
    run(state, 102, "approve")
    assert run(state, 103) == (NEXT,) * 3
    publish(state, FIX, 104)
    assert run(state, 104, "promote-stable", FIX) == (FIX,) * 3


def test_withdraw_reverts_feeds_permanently_and_keeps_a_baseline(state, tmp_path):
    with pytest.raises(ValueError, match="only Stable"):
        run(state, 0, "withdraw", BASE)
    run(state, 1, "promote-stable")
    assert run(state, 2, "withdraw") == (BASE,) * 3
    assert run(state, 200) == (BASE,) * 3
    with pytest.raises(ValueError, match="permanent"):
        run(state, 201, "unblock")
    channels.save(tmp_path, state)
    for channel in channels.CHANNELS:
        assert json.loads((tmp_path / f"{channel}.json").read_text()) == {"version": BASE[1:]}


def test_legacy_latest_changes_only_for_stable_and_withdrawal(state, monkeypatch):
    releases = {
        BASE: {"tag_name": BASE, "prerelease": False, "id": 1},
        NEXT: {"tag_name": NEXT, "prerelease": True, "id": 2},
    }
    edits = []

    def api(path, **fields):
        if fields:
            edits.append((path, fields))
            return
        return releases[path.split("/")[-1]]

    monkeypatch.setattr(channels, "api", api)
    run(state, 24)
    channels.reconcile(state, releases[BASE])
    assert not edits
    run(state, 96)
    channels.reconcile(state, releases[BASE])
    assert edits == [("releases/2", {"prerelease": False, "make_latest": "true"})]
    releases[NEXT]["prerelease"] = False
    run(state, 97, "withdraw")
    channels.reconcile(state, releases[NEXT])
    assert edits[1:] == [
        ("releases/1", {"prerelease": False, "make_latest": "true"}),
        ("releases/2", {"prerelease": True, "make_latest": "false"}),
    ]


def test_replaced_manifest_stops_promotion(state, monkeypatch):
    monkeypatch.setattr(channels, "api", lambda path: {"tag_name": NEXT})
    state["releases"][NEXT]["manifest"]["version"] = "unexpected"
    with pytest.raises(ValueError, match="changed since registration"):
        channels.verify_release(state, NEXT)


def test_registration_requires_matching_signed_artifacts(monkeypatch):
    names = {"darwin-aarch64": "Vireo_aarch64.app.tar.gz",
             "windows-x86_64": "Vireo_0.84.0_x64-setup.exe", "linux-x86_64": "Vireo_0.84.0_amd64.AppImage"}
    files = [*names.values(), "Vireo_0.84.0_aarch64.dmg", "Vireo_0.84.0_amd64.deb", "latest.json"]
    release = {"tag_name": NEXT, "draft": False,
               "assets": [{"name": f, "browser_download_url": f} for f in files]}
    manifest = {"version": NEXT[1:], "platforms": {k: {"signature": "sig", "url": v} for k, v in names.items()}}
    monkeypatch.setattr(channels, "urlopen", lambda *a, **kw: io.BytesIO(json.dumps(manifest).encode()))
    assert channels.manifest_for(release) == manifest
    manifest["platforms"]["darwin-aarch64"]["signature"] = ""
    with pytest.raises(ValueError, match="darwin"):
        channels.manifest_for(release)


def test_only_reviewed_prereleases_enter_channels():
    workflows = Path(__file__).resolve().parents[1] / ".github/workflows"
    jobs = yaml.safe_load((workflows / "build-release.yml").read_text())["jobs"]
    assert jobs["publish-alpha"]["needs"] == "release"
    assert jobs["release"]["environment"] == "photo-review"
    assert "--prerelease --latest=false" in jobs["release"]["steps"][-1]["run"]
    assert "update-website" not in jobs
    controls = yaml.safe_load((workflows / "release-channels.yml").read_text())
    assert controls["concurrency"] == {"group": "release-channels", "queue": "max"}
    env = controls["jobs"]["update"]["steps"][-1]["env"]
    assert "vars.STABLE_FROZEN" in env["STABLE_FROZEN"]
    assert "24" in env["ALPHA_HOURS"] and "72" in env["BETA_HOURS"]
    deploy = (workflows / "deploy-website.yml").read_text()
    assert "website/public/updates/stable.json" in deploy
