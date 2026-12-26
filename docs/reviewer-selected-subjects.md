# Reviewer-selected subject regions

When a visible animal has no retained detector region, open the photo's
**Subjects** panel and choose **Draw subject box**. Drag around the animal on
the upright, unedited source image, save the box, then choose
**Retry subject mask and quality**. The retry measures only that region.

The panel stays visible when no region exists. It explicitly distinguishes
full-image classification from localized evidence; a missing region does not
establish animal absence. Drawing a region does not assign or confirm a species.

Reviewer boxes are stored under `reviewer-selected`, separate from detector
output. Draw a box for each animal, including overlapping animals. Adding a
region makes it primary. Click a subject thumbnail to select a different
primary. Choose **Edit box** on a reviewer region to redraw or remove it.
Both Process and standalone Classify include the reviewer regions alongside
automatic animal boxes, even when detection returns no animals. Reclassification
refreshes matching species scores while retaining their accepted/rejected decisions.
If the reviewer redraws during classification, results from the old coordinates
are discarded before publication. Publication briefly locks the photo against
redraws; inference itself does not hold that lock.
The internal confidence value of 1 preserves the explicit region through
confidence filtering; it is not a model probability. The lightbox labels the
region as reviewer-selected instead of displaying a detector percentage.

Redrawing a region on different coordinates or a different source frame retires
its incompatible analysis. Other regions keep their cached measurements.
Box measurements use the existing subject-analysis path at up to 1024
pixels on the long edge: sharpness, area, clipping, median brightness, quality,
and an exposure suggestion. They include background inside the rectangle.
They do not constitute segmentation or eye analysis, and do not mark the Full
pipeline complete. Applying crop or exposure suggestions remains a separate
explicit action.

The catalog stores the region and its measurements; saved image edits and
species decisions are unchanged. Adding, editing, removing and choosing a primary each support Undo and Redo.
A restored region may need reanalysis. Read-only views disable these controls.
API routes verify library membership, validate normalized
coordinates, and reject a scoped retry if its region was replaced during work.

## Find small or overlooked animals

Open **Subjects** in the lightbox. Both searches run only when requested.
They require access to the originals. Imports and idle time never trigger a search.
Leaving the photo during a search requests cancellation at the next checkpoint.

* **Find in burst** looks for the primary animal in up to 12 frames on
  either side. It stops at the limits of library membership and gaps over half a second.
  It matches each frame directly to the selected region, checks that the
  reverse match leads back to it, and skips ambiguous matches. A change in
  pose or a large camera movement can break the match.
* **Find overlooked animals** searches the current photo even when it
  already has a primary animal. It checks nearby frames for a matching
  subject and uses the installed SAM 2 model to look around the center and
  camera focus point. BioCLIP checks up to eight distinct crops against
  background descriptions, using the selected species list when its text
  embeddings are cached and broad animal categories otherwise. The app
  reuses recent completed searches for the same frame, prompts, and models.
  Animals away from both search areas can be missed.

Check each suggested box on the named original. Drag to redraw it,
choose **Skip** to move on, or **Cancel** to stop reviewing. **Save as
primary** adds a reviewer box and makes that animal primary. Each save
can be undone separately. To add another animal on the same frame, search
again or draw its box. Saving leaves species decisions unchanged.
Use **Retry subject mask and quality** to measure the saved subject.

The search endpoint `POST /api/photos/<id>/subjects/search` takes
`workspace_id` and a `mode` of `photo` or `burst`. Burst requests also
identify the primary with `detection_id` and, for reviewer boxes, `revision`.
Poll the returned job at `GET /api/jobs/<job_id>`. Before saving, compare
the proposed `frame_id` with the subject preview's `X-Vireo-Subject-Frame-Id`.
Send the preview's signed `frame_token` and the proposal's `subject_state`
as `expected_subject_state` with the reviewer box. A changed original or
subject choice requires a fresh review.

## Verification on the reported kinglet frames

All three local working-copy images were visually inspected, copied into
scratch test catalogs, and exercised through the browser: draw, save, then
retry. The live catalog and source photos were unchanged. The tests seeded
unrelated legacy quality and eye values and verified that saving the box cleared
them before computing the region's own measurements.

| Photo | Catalog ID | Selected source box (x, y, width, height) | Result |
| --- | --- | --- | --- |
| DSC_3245 | 229027 | 0.536, 0.392, 0.067, 0.106 | Own box measurements; no inherited eye value |
| DSC_3256 | 229032 | 0.448, 0.410, 0.047, 0.108 | Own box measurements; no inherited eye value |
| DSC_3264 | 229037 | 0.448, 0.410, 0.047, 0.108 | Own box measurements; no inherited eye value |

The local `.context/DSC_*-verification.json` files record measured features and
box identities; matching screenshots show the selection and resulting panel.
Private photos and generated local evidence are not committed. These checks
verify measurement ownership, not species identity, keeper quality, or final
analysis readiness. The wider 125-frame visibility audit supplied with the
report was not rerun.

Regression coverage includes full-image evidence separation, stale-measurement
clearing, invalid boxes, library membership, replacement during analysis,
model reruns, and drawing coordinates despite saved crop/rotation edits.
