"""Every job type the app can start has an on-screen name in one table."""

import ast
import re
from pathlib import Path

import pytest
from job_runner.outcome import build_summary
from job_runner.pause_policy import PAUSABLE_JOBS, UNPAUSABLE_JOBS
from job_runner.reservations import describe_job
from job_type_names import JOB_TYPE_NAMES, MODEL_DOWNLOAD_PREFIX, job_type_name

VIREO = Path(__file__).parents[1]
LAUNCHERS = ("start", "start_job", "start_singleton")


def _literal_launcher_types():
    """Job types passed as a string literal to a runner's start call."""
    found = {}
    for path in VIREO.rglob("*.py"):
        parts = path.relative_to(VIREO).parts
        if "tests" in parts or "testing" in parts:
            continue
        for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
            if not isinstance(node, ast.Call) or not isinstance(node.func, ast.Attribute):
                continue
            if node.func.attr not in LAUNCHERS or not node.args:
                continue
            for value in ast.walk(node.args[0]):
                # ``"download-" + model_id`` is named by job_type_name's prefix rule.
                if (isinstance(value, ast.Constant) and isinstance(value.value, str)
                        and value.value != MODEL_DOWNLOAD_PREFIX):
                    found[value.value] = f"{path.relative_to(VIREO)}:{node.lineno}"
    return found


def test_every_job_type_the_app_can_start_has_a_name():
    # The runner refuses a type with no pause policy, so the two policy lists
    # hold every type started through a variable; the launcher scan holds
    # every type started with an explicit ``pausable=``.
    known = {job_type: "job_runner/pause_policy.py" for job_type in (*PAUSABLE_JOBS, *UNPAUSABLE_JOBS)}
    known.update(_literal_launcher_types())
    missing = sorted(f"{where}: {job_type}" for job_type, where in known.items() if job_type not in JOB_TYPE_NAMES)
    assert not missing, "Add an on-screen name to vireo/job_type_names.py for:\n" + "\n".join(missing)


def test_names_are_plain_sentence_case_text():
    for job_type, name in JOB_TYPE_NAMES.items():
        assert name == name.strip() and name, job_type
        assert name[0].isupper(), (job_type, name)
        assert not re.search(r"[_]|\w-\w*_|\.$", name), (job_type, name)
        # Sentence case: after the first word, a capital only starts a proper
        # noun or an abbreviation.
        for word in name.split()[1:]:
            if word[0].isupper():
                assert word.strip("()") in {"NAS", "HDR", "MegaDetector", "Google", "Photos", "Highlights", "iNaturalist", "IDs"}, (job_type, name)
    assert len(set(JOB_TYPE_NAMES.values())) == len(JOB_TYPE_NAMES)


@pytest.mark.parametrize(
    ("job_type", "name"),
    [
        ("new_images_walk", "Check folders for new photos"),
        ("duplicate-scan", "Find duplicate photos"),
        # The types other tests look up through job_type_name, pinned here by literal name
        # so a swapped pair of names in the table fails.
        ("import", "Import photos"),
        ("import-in-place", "Import photos in place"),
        ("export", "Export photos"),
        ("pipeline", "Process photos"),
        ("scan", "Scan folders for photos"),
        ("metadata-repair", "Reread missing photo metadata"),
        ("video-frame", "Save a video frame as a photo"),
        ("classify", "Identify species"),
        ("batch-delete", "Delete photos"),
        ("missing_originals_scan", "Check for missing originals"),
        ("work-locally-stage", "Copy photos for local work"),
        ("download-bioclip-2", "Download a model (bioclip-2)"),
        ("retired_nas_job", "Retired NAS job"),
        ("download-", "Download"),
        ("", ""),
        (None, ""),
    ],
)
def test_job_type_name(job_type, name):
    assert job_type_name(job_type) == name


def test_server_messages_use_the_name():
    assert describe_job({"type": "new_images_walk", "status": "queued"}) == (
        'the "Check folders for new photos" job (queued)')
    assert build_summary({"type": "new_images_walk", "status": "completed"}) == (
        "Check folders for new photos: completed")


def test_the_browser_reads_the_same_table():
    """formatJobType has no names of its own; pages.py publishes this table."""
    helpers = (VIREO / "static" / "navbar-shared-helpers.js").read_text(encoding="utf-8")
    body = helpers[helpers.index("export function formatJobType"):]
    body = body[:body.index("\n}\n")]
    assert "window.VIREO_JOB_TYPE_NAMES" in body
    assert not re.search(r"return '[A-Z][a-z]+ [a-z]", body.replace("'Download a model ('", ""))
    pages = (VIREO / "web" / "pages.py").read_text(encoding="utf-8")
    assert "window.VIREO_JOB_TYPE_NAMES = " in pages
