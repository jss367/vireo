---
name: vireo-audit-subjects
description: Use for /vireo-audit-subjects or to check species assignments, subject crops, masks and quality measurements in Vireo after processing.
---

# Audit subject evidence

Check `vireo_status()` and confirm the target catalog. For a requested
library audit use `run_subject_audit()`. This records the check time and
finding count in Audit. If the photographer wants only a visual inspection
of selected photos, skip the library check and inspect those IDs directly.

Use the totals for the full report, not the number of rows on the first
page. Report distinct affected photos and separate counts for unnamed
subjects with whole-frame predictions, stale masks, stale scores and
unverified boxes. Categories can overlap. Use `next_offset` to continue
when needed. Each page reruns the check. Reconcile changed counts before
claiming full coverage, especially during Process.

Inspect the reference photos if present and sample Highlights from the
review rows. Include singletons, two-photo species, weak detections in
larger groups and whole-frame guesses. Check the source and metadata with
`get_photo(photo_id=...)` and `get_species_evidence(photo_ids=[...])`.
Pair `view_photo(photo_id=..., view="source")` with
`view_photo(photo_id=..., view="subject", detection_id=...)` for the
exact detection behind each candidate. Whole-frame guesses have no region
crop. Inspect adjacent frames when diagnostic features are unclear.

Compare what is visible with the candidate species, accepted labels and
Highlights membership. A rare sighting or a weak box alone proves no error.
Distinguish an identification error from a misplaced region or outdated
measurement. Leave uncertain identifications open.

Report how many photos you inspected out of each group, show the paired
views and identify confirmed issues by photo and detection ID. Explain
what would resolve each one. Leave labels and processing unchanged unless
the photographer requests repairs. Never regenerate a mask for an absent
subject. Verify boxes against the original. After a repair, inspect current
regions and Highlights again and check for skips.
