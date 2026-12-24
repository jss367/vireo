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
