---
name: vireo-import
description: Use for /vireo-import or requests to bring photos into Vireo, verify a transfer, process a recorded import or review the imported batch.
---

# Import and review photographs

## Establish the scope

Check `vireo_status()` and the requested source, destination and catalog.
Distinguish inventory, copying, Process, species review, location labeling
and culling. Only run the stages the photographer requested or configured.
A request to review an existing import never authorizes copying it again.

Identify the source volume and selected dates, including unknown dates. Check
the count, size, free space, companions and previous imports. Filenames can
repeat. Use capture time, camera, file size and verification evidence to
distinguish duplicates. Confirm any ambiguous archive destination. Respect
the photographer's storage policy, including any deferred transfers.

## Transfer and verify

Use Vireo's Import screen or an authorized import integration. The review
tools below cannot initiate a copy. If you only have the review tools,
guide the photographer through Import and continue with the resulting job
or collection. Copy from removable media to durable storage. For files already
in their permanent folder, follow the chosen in-place workflow. Review
duplicate handling and any chained actions before starting. Preserve original
files, companions and embedded metadata.

Track the import with `get_job(job_id=..., wait_seconds=50)`. Keep its
collection and follow-up job IDs. Check nested errors and reconcile selected,
copied, verified, recovered, skipped, failed and cataloged items. Check final
archive availability separately from temporary staging. After interruption,
check the existing job and use its recovery options. Never infer that it is
safe to erase a card from a success status, copy count or duplicate match.
Leave ejection, formatting and deletion outside an import.

## Process and track a review

Use `list_collections()` and `search_photos(collection_id=..., page=...)` to
check the precise batch across import parts and recovery collections. Keep
the baseline on resume. Avoid processing the entire catalog or duplicating
a chained job. For requested processing, check `list_processes()`, verify
the selected models and labels and call
`preview_process(process_id=..., collection_id=...)`. Describe coverage,
replacements, automatic flags and file moves. Start the approved plan with
`start_process(token="...")` and follow the job. Check each requested stage
and per-photo failures. Preliminary scores cannot establish focus.

For a tracked review, call
`start_import_review(expected_catalog_id=..., run_key="...", collection_ids=[...], tasks=[...])`
with all relevant collections and the requested quality or species tasks.
This records review activity. Preserve the run key and revision on resume.
Use `get_import_review_queue` to page open groups for each task. Inspect a
whole group's evidence before judging its pending frames. Completed frames
provide context. Record actual activity through `report_import_review`,
reusing a request ID only for the same retry. Refresh the queue after
changes. Report blocked groups separately and continue independent work.

## Label only when requested

Use `get_species_evidence(photo_ids=[...])` and inspect both the whole frame
and exact subjects. Preview supported assignments with
`preview_species_assignment` and use `apply_species_assignment` with the
same selection, provenance and token. Recheck group membership after
regrouping or a conflict.

- Use model predictions as identification candidates. Inspect the actual animal
  and visible diagnostic features, with sufficient detail and reliable reference
  material when needed. Resolve conflicting predictions and distinguish multiple
  animals before accepting a species. A high model score or completed Process
  stage is not a reviewed identification.
- Save supported identifications as Vireo species assignments using its species
  confirmation/review workflow. Use canonical taxonomy or existing species
  keywords. Preserve existing user-reviewed identifications and record conflicts
  instead of silently replacing them. Generic keyword text or a pending prediction
  is not proof that the species assignment was saved correctly.
- Label adjacent blurred, obscured, or rejected frames when continuity reliably
  establishes the same animal. Record supporting photo IDs and adjacent-frame
  inference separately from direct visual identification. Check subject changes,
  mixed-species flocks and burst boundaries. Never propagate the primary bird's
  label to every frame merely because they share an encounter.
- Add each confidently identified species actually represented in a multi-species
  photo. Keep uncertain identities unresolved, or use a broader taxon only when
  supported and representable in Vireo. Do not invent a precise species or tag a
  non-animal subject as an animal to fill a coverage gap.
- Attribute decisions to the actual agent/model and their evidence. Do not claim
  human verification or convert model confidence into reviewer certainty. Re-read
  saved species assignments and provenance after each batch.

For named locations, compare saved places, GPS reliability, times and trip
context. Nearby frames can support an inferred place when continuity is
clear. Never manufacture coordinates. Use Review Photo Locations for edits
if your tools cannot save them. Recheck saved labels, keep unresolved places
visible and distinguish pending metadata sync from a saved catalog decision.

## Review photographic quality when requested

For advice alone, report recommendations without setting flags. Only write
picks and rejects when the photographer requested or configured that step.

Walk the batch's encounters, bursts, and singleton photos systematically. Track
unique photo IDs reviewed and every outstanding group. Use the scorer to
prioritize comparisons. Inspect previews for composition, pose, behavior, subject
identity, and obstructions. Inspect native focus crops for focus. Review the
strong candidates as well as ambiguous cases. Inspecting only uncertain bursts
does not find all the best photos.

Compare unedited upright frames in capture order before narrowing the field.
Use `contact_sheet(photo_ids=[...], view="source")` in groups of up to 12 when
available. Check cell status and pixel source. On older builds use individual
`view_photo(photo_id=..., view="source")` calls or unedited source previews. Follow the pose
through neighboring frames, including unflagged or missed detections and
neighbors across page boundaries. Inspect the full wingspan, tail, feet
and action around the bird even when the detector and mask agree.

- For **picks**, write `flagged` for strong keepers with an identifiable reason.
  Prefer a sharp eye/head, useful subject detail, good framing and a distinctive
  pose or action. Retain worthwhile variations unless the user sets a quota.
- For **rejects**, write `rejected` for clear technical or composition failures and
  confidently inferior near-duplicates with no distinct value. An unselected
  runner-up is not automatically bad. Do not reject an entire group merely
  because its scores are low or its species is common.
- For **uncertain or acceptable alternatives**, leave flags unchanged and explain
  the unresolved issue. Do not force a binary verdict or change star ratings
  unless the user requested ratings.

Use `focus_crop(photo_id=...)` for 1:1 evidence. For full burst comparisons
follow `get_workflow_guide(name="vireo-adjudicate-bursts")` within the
imported selection. Defer comparisons with missing evidence. Respect
existing flags. Attribute approved writes with a source and reason and
verify them. Keep ratings and library-wide highlights separate from picks.

Reconcile each requested pass against the original selection. For tracked
runs, compare `get_import_review` with actual catalog changes. Report
coverage, outstanding jobs, failures and unresolved photos separately.
