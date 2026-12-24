# Checking subject suggestions offline

Run `python vireo/subject_replay.py encounters.json references.json` on private, frozen review data. The command reads two files and prints a report. It does not open a catalog or apply changes.

The first file is a list of encounters. Within each encounter keep the full ordered sequence, including singletons and frames with no detections. Do not concatenate unrelated encounters or omit missing frames. Use upright normalized coordinates from the review queue, filtered to eligible animal boxes, and the actual mask owner. Keep an explicit null owner when it cannot be verified. A minimal input looks like this.

```json
[[{"id":1,"timestamp":"2026-01-01T10:00:00.000","evidence_owner":{"detection_id":2},"regions":[{"id":2,"x":0.1,"y":0.2,"w":0.3,"h":0.4,"confidence":0.8}]}]]
```

The second file lists independently reviewed acceptable detections. One photo may have several valid subjects.

```json
[{"photo_id":1,"acceptable_ids":[2]}]
```

A candidate needs overlap on both sides, with at most 0.8 seconds between exposures. Overlap alone cannot prove identity, particularly during a pan. The report simulates taking the first alternative when offered, keeping the existing subject otherwise. Labels never enter the suggestion logic. Inspect both recoveries and regressions. Unlabeled frames count only toward coverage. Missing animals without a usable detection require a separate review.

Keep known failures separate from representative validation. Freeze references before viewing predictions, include correctly selected birds, reflections, flocks and fast action, and hold out entire outings before considering any automatic policy. A good result on a diagnostic set does not establish general accuracy. Use the separate keeper replay to evaluate top-three picks.

## Testing on other outings

Freeze the selection and detector settings before inspecting predictions. For each held-out outing, draw a random sample within the single and multiple detection groups. Separately include any remaining frames with proposed switches as extra cases. Shuffle the boxes and hide their scores, current ownership and suggestions during visual review. Check small subjects at a larger scale. Count ambiguous frames and missing usable boxes separately. Never pool these enriched samples into a population accuracy estimate.

Run `python vireo/subject_holdout.py outings.json references.json` locally. Each entry in the outings array has an `outing` name and an `encounters` array in the format above. Each reference includes that name, the cohort and the photo ID. For example

```json
[
  {"outing":"lake","photo_id":1,"cohort":"sample","acceptable_ids":[2]},
  {"outing":"lake","photo_id":3,"cohort":"extra","excluded":"uncertain"}
]
```

Use `no_usable_box` when none of the detections identifies the animal. Multiple boxes can be acceptable. Inspect regressions before modifying thresholds. Once used for tuning, an outing is no longer a fresh test. Keep private files outside version control.
