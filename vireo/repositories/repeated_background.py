"""Check a possible second animal against detections in nearby frames.

The neighborhood is independent of the displayed filters, even when inspecting
a single photo. Read only stored, comparable classifier runs. Never write a
verdict: the observer can still identify the animal or choose the region.
"""

from __future__ import annotations

import json
import sqlite3
from bisect import bisect_left, bisect_right
from collections import defaultdict
from operator import itemgetter
from statistics import median
from typing import Any

from clipped_subjects import coverage, iou
from repositories.photo_visibility import photo_visible_in_workspace_sql
from repositories.prediction_review import prediction_review_join, prediction_review_status
from repositories.retained_regions import retained_region_sql
from species_memberships import SECONDARY_SUBJECT_FLOOR, bucket_opening_subjects, primary_subject
from species_presence import cut_off_by_frame

# Weak scenery matches can fall just outside the single-frame background
# margin. Require independent evidence across photos before setting one aside.
MAX_LABEL_LEAD = 0.18
WINDOW_SECONDS = 30
MIN_RELATIVE_SCORE = .5
CLOSE_REPEAT_IOU = .75


def neighbor_sql(anchor: str) -> str:
    """Indexed range on (folder_id, camera_model, timestamp), rounded outwards."""
    return f"""n.folder_id = {anchor}.folder_id AND n.camera_model = {anchor}.camera_model
        AND n.camera_model != ''
        AND n.timestamp >= strftime('%Y-%m-%dT%H:%M:%S', {anchor}.timestamp, '-{WINDOW_SECONDS} seconds')
        AND n.timestamp < strftime('%Y-%m-%dT%H:%M:%S', {anchor}.timestamp, '+{WINDOW_SECONDS + 1} seconds')"""


def _valid_box(row: dict | sqlite3.Row) -> bool:
    for pos, size in (('box_x', 'box_w'), ('box_y', 'box_h')):
        if row[pos] is None or row[size] is None or not (0 <= row[pos] < row[pos] + row[size] <= 1.000001):
            return False
    return True


def weak_match(subject: dict) -> bool:
    """Could this run be confusing an animal with its surroundings?"""
    return (subject.get('score_kind') == 'cosine' and subject.get('background_score') is not None
            and subject.get('max_match_score') is not None
            and subject['max_match_score'] - subject['background_score'] <= MAX_LABEL_LEAD)


def _box(row: dict | sqlite3.Row) -> dict[str, float]:
    return {k: row['box_' + k] for k in 'xywh'}


def _candidates(subjects: list[dict]) -> list[dict]:
    if len(subjects) < 2:
        return []
    opening = bucket_opening_subjects(subjects)
    main = primary_subject(opening)
    if not main or not _valid_box(main):
        return []
    return [
        s for s in opening
        if s is not main and not s['subject_chosen'] and s['species'] != main['species']
        and (s['confidence'] or 0) >= MIN_RELATIVE_SCORE
        and weak_match(s) and _valid_box(s) and iou(_box(s), _box(main)) == 0
    ]


def _matches(conn: sqlite3.Connection, workspace: int, floor: float, ids: list[int]) -> sqlite3.Cursor:
    """Read a photo's neighborhood once even if several regions need checking.

    A run's best label must still be current and unreviewed. A runner-up
    exposed by a rejection is not an independent vote for a new species.
    A dismissed box supplies its position and the observer's verdict only.
    """
    return conn.execute(f"""
        WITH nearby AS MATERIALIZED (
            SELECT DISTINCT n.id FROM photos p
            CROSS JOIN photos n ON {neighbor_sql('p')}
            WHERE p.id IN (SELECT value FROM json_each(?))
        )
        SELECT n.id AS photo_id, n.folder_id, n.camera_model, julianday(n.timestamp) AS day,
               d.box_x, d.box_y, d.box_w, d.box_h, d.detector_model,
               pr.id, pr.classifier_model, pr.labels_fingerprint,
               CASE WHEN d.subject_verdict IS NULL THEN pr.species END AS species,
               CASE WHEN d.subject_verdict IS NULL THEN pr.taxonomy_order END AS taxonomy_order
        FROM nearby
        JOIN photos n ON n.id = nearby.id
        JOIN detections d ON d.photo_id = n.id
        JOIN classifier_match_scores m ON m.detection_id = d.id
        CROSS JOIN predictions pr ON pr.detection_id = d.id AND pr.classifier_model = m.classifier_model
             AND pr.labels_fingerprint = m.labels_fingerprint AND pr.species = m.top_species
        {prediction_review_join('pr')}
        WHERE {retained_region_sql('d', include_rejected=True)} AND d.category = 'animal'
          AND d.kept_subject = 0 AND d.detector_model NOT IN ('full-image','reviewer-selected')
          AND m.score_kind = 'cosine' AND m.max_match_score - m.background_score <= ?
          AND pr.confidence >= {MIN_RELATIVE_SCORE} AND pr.labels_fingerprint != 'legacy'
          AND pr.labels_fingerprint = (
              SELECT latest.labels_fingerprint FROM predictions latest
              WHERE latest.detection_id = d.id AND latest.classifier_model = pr.classifier_model
              ORDER BY latest.created_at DESC, latest.id DESC LIMIT 1)
          AND (d.subject_verdict = 'not_animal'
               OR (d.subject_verdict IS NULL AND {prediction_review_status()} = 'pending'))
          AND NOT EXISTS (SELECT 1 FROM photo_subject_choices c WHERE c.detection_id = d.id AND c.photo_id = n.id)
          AND NOT EXISTS (SELECT 1 FROM detection_evidence_reviews er
                          WHERE er.detection_id = d.id AND er.workspace_id = ? AND er.decision = 'subject_valid')
          AND {photo_visible_in_workspace_sql('n.id')}
        """, (json.dumps(ids), workspace, max(floor, SECONDARY_SUBJECT_FLOOR), MAX_LABEL_LEAD, workspace, workspace, workspace))


def _shared_area(a: dict[str, float], b: dict[str, float]) -> float:
    """The share of the larger box covered by the intersection."""
    return min(coverage(a, b), coverage(b, a))


def _votes(target: sqlite3.Row, nearby: list[sqlite3.Row]) -> dict[int, tuple[float, sqlite3.Row]]:
    """One vote per photo, always measured against the target itself.

    The detector clips boxes at the frame edge. A small shift can shrink
    the visible part enough to lose the other guesses. For a borderline
    overlap, also check the typical extent of close repeats of the box.
    Only direct matches can establish that extent, never the extra votes.
    """
    box = _box(target)
    clipped = cut_off_by_frame(dict(target))
    votes = {target['photo_id']: (1., target)}
    borderline = []

    def consider(row: sqlite3.Row, candidate: dict[str, float]) -> None:
        pid = row['photo_id']
        overlap = iou(box, candidate)
        if pid not in votes or overlap > votes[pid][0]:
            votes[pid] = overlap, row

    for other in nearby:
        if other['photo_id'] == target['photo_id']:
            continue
        candidate = _box(other)
        shared = _shared_area(box, candidate)
        if shared >= .5:
            consider(other, candidate)
        elif clipped and shared >= .4:
            borderline.append((other, candidate))
    if not borderline:
        return votes

    # The target plus at least two other frames must locate the same area.
    repeats = [_box(r) for score, r in votes.values() if score >= CLOSE_REPEAT_IOU]
    if len(repeats) >= 3:
        typical = {k: median(b[k] for b in repeats) for k in box}
        for other, candidate in borderline:
            if _shared_area(typical, candidate) >= .5:
                consider(other, candidate)
    return votes


def _conflict(target: sqlite3.Row, nearby: list[sqlite3.Row]) -> tuple[list[str], int] | None:
    votes = _votes(target, nearby)
    # Require the pending guesses alone to show a close repeat and
    # disagreement across unrelated animals. A dismissal never adds a name.
    pending = [(score, r) for score, r in votes.values() if r['species']]
    if sum(score >= CLOSE_REPEAT_IOU for score, _ in pending) < 2:
        return None
    labels = {r['species'] for _, r in pending}
    orders = {r['taxonomy_order'] for _, r in pending if r['taxonomy_order']}
    if len(labels) < 3 or len(orders) < 2:
        return None
    # A stable majority outweighs stray guesses. Repeated "Not an animal"
    # decisions count against a majority, so dismissing other guesses
    # does not inflate the remaining species' share of matching frames.
    dismissed = len(votes) - len(pending)
    if dismissed < 2:
        dismissed = 0
    if sum(r['species'] == target['species'] for _, r in pending) > (len(pending) + dismissed) / 2:
        return None
    return sorted(labels), dismissed


def mark_conflicts(conn: sqlite3.Connection, workspace: int, floor: float,
                   by_photo: dict[int, list[dict[str, Any]]]) -> None:
    """Annotate only secondary, unchosen regions with weak species evidence."""
    targets = {}
    for pid, subjects in by_photo.items():
        for subject in _candidates(subjects):
            targets[subject['prediction_id']] = (pid, subject)
    if not targets:
        return
    groups = defaultdict(list)
    for row in _matches(conn, workspace, floor, list({pid for pid, _ in targets.values()})):
        if row['day'] is None or not _valid_box(row):
            continue
        key = (row['folder_id'], row['camera_model'], row['detector_model'],
               row['classifier_model'], row['labels_fingerprint'])
        groups[key].append(row)
    # Limit comparisons to the capture window, even for a whole-library read.
    # Allow for Julian-day float rounding, less than one timestamp tick.
    span = (WINDOW_SECONDS + .0001) / 86400
    for group in groups.values():
        group.sort(key=itemgetter('day', 'id'))
        times = [r['day'] for r in group]
        for row in group:
            if row['id'] not in targets:
                continue
            first = bisect_left(times, row['day'] - span)
            last = bisect_right(times, row['day'] + span)
            if conflict := _conflict(row, group[first:last]):
                subject = targets[row['id']][1]
                subject['conflicting_labels'], subject['nearby_dismissals'] = conflict
