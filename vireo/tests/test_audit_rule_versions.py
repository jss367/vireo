"""Ask for a rules review when the implementation of a photo check changes.

These fingerprints are a development reminder, never a user's coverage key.
A refactor can update a fingerprint at the same version with an explanation.
Helpers not named here still need a rule review when their behavior changes.
"""

import ast
import hashlib
import inspect
import textwrap

import audit
import camera_clock
import pytest
from repositories.audit import AuditRepository
from repositories.audit_coverage import EVIDENCE, RULES
from services import audit_jobs, camera_clocks, gps_excursions, gps_jumps, gps_stuck, missing_originals, subject_audit

SOURCES = {
    "drift": (audit.check_drift, audit._photo_drift, audit._unreadable_sidecar_drift),
    "orphans": (audit.check_orphans, missing_originals._scan_missing_photos,
                missing_originals._present_names_via_scandir, missing_originals.get_missing_photos),
    "subjects": (subject_audit, AuditRepository.subject_findings),
    "clocks": (camera_clocks, camera_clock, AuditRepository.camera_clock_rows),
    "gps": (gps_jumps, gps_excursions, gps_stuck, camera_clock.estimate_clock_error, camera_clock.find_jumps, camera_clocks.frame_from_row, camera_clocks.camera_name,
            camera_clock.shot_sequences, AuditRepository.camera_clock_rows),
}

# Last reviewed (version, implementation fingerprint).
REVIEWED = {
    # Still version 1: with import_keyword_parents off, a parent keyword that only
    # the sidecar has is no difference. An earlier audit reported at least as much.
    "drift": (1, "ca50f907e77d84c7"),
    "orphans": (1, "2fa7d1fd98c5baf2"),
    "subjects": (2, "dabb091a7bdcf274"),
    "clocks": (1, "b972c670c2b7b5ba"),
    "gps": (3, "48a283009923f605"),
}


def _fingerprint(parts):
    digest = hashlib.sha256()
    for part in parts:
        tree = ast.parse(textwrap.dedent(inspect.getsource(part)))
        for node in ast.walk(tree):
            if isinstance(node, (ast.Module, ast.ClassDef, ast.FunctionDef)) and ast.get_docstring(node) is not None:
                node.body.pop(0)
        digest.update(ast.dump(tree).encode())
    return digest.hexdigest()[:16]


def test_all_photo_checks_have_versions_and_evidence():
    assert set(audit_jobs.plan("photos", "review")) == RULES.keys() == EVIDENCE.keys() == SOURCES.keys() == REVIEWED.keys()
    assert all(history and all(note.strip() for note in history) for history in RULES.values())


@pytest.mark.parametrize("check", SOURCES)
def test_review_rule_changes(check):
    measured = len(RULES[check]), _fingerprint(SOURCES[check])
    assert REVIEWED[check] == measured, (
        f"Review {check}. If the meaning changed, append an explanation to RULES in repositories/audit_coverage.py. "
        f"For a refactor, note why old audits still apply. Update REVIEWED with the version and {measured[1]}."
    )
