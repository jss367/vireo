---
name: vireo-export
description: Use for /vireo-export or requests to select, edit, export or revise wildlife photographs in Vireo. Compare alternatives, protect existing edits and verify the finished files.
---

# Choose and export photographs

Start with `vireo_status()`. Confirm the open library, scope, desired result
and destination. A request for critique or comparison is read-only. For an
exact selection or existing edits requested as-is, skip curation and editing.
Exporting does not authorize uploading, changing sharing or altering labels.
Use any review notes about missed detections and inspect the source again.

## Choose a photograph

1. Page the requested scope. Use picks, highlights and scores as starting
   points. For best of species, compare distinct encounters, including
   unflagged photos. Use `best_of_each_species` with `distinct_bursts=true`
   and several results per species. Expand promising bursts in capture order.
   If the leader is weak, obscured or backlit, review the remaining encounters
   and adjacent frames, including missed detections. For a disappointing
   selection, revisit the whole in-scope sequence before settling on a frame.
2. Compare whole upright frames with `contact_sheet(photo_ids=[...], view="source")`
   in groups of up to 12. Check cell status and pixel source. On older builds
   use `view_photo(photo_id=..., view="source")` for each photo.
   A display preview can already be cropped. Follow a head turn, wing stroke
   or interaction through the frames on both sides, even across a sheet break.
3. Compare the best portrait and the best action or behavior when both exist.
   Prefer a visible eye, clear bill and expressive head angle over a sharper
   crown with a hidden face when the face is the point. For an album, a
   takeoff with a complete wingspan and a trail of splashes can win even
   facing away. For identification, prioritize visible field marks. Explain
   any tradeoff. Weigh light, background, gesture, room to move or look,
   and what each animal contributes. Inspect comparable original-source
   `focus_crop` views at 1:1 for critical detail. Read the source and scale.
   Recenter on the actual eye if needed. A hand-centered crop only fixes
   that inspection. It leaves the detection and mask unchanged.
4. Keep the strongest alternative in contention through editing. A highlight
   can lose. Include several distinct pictures or skip a weak species unless
   the user sets a quota. Do not change ratings, flags, highlights, subject
   choices or labels just to deliver exports.

## Frame and edit each picture

- Inspect the whole unedited source of **each finalist and alternative**
  before trusting or rejecting a crop. Trace the visible outline, including
  both wingtips, tail and feet. Include the surroundings that explain the
  action, such as prey, a perch or a wake. Compare `suggest_crop` with it.
  Read `subject_box`, `review_reasons`, `subject_cut`, `margin_reduced` and
  `output_pixels` when available. Resolve every warning visually. A cut
  subject needs a different crop unless the composition deliberately shows
  a detail. Check breathing room around bills, wings, tails and feet even
  when all warnings are clear. A box and mask can both cover only the torso.
  `subject_cut=false` only confirms the box fits. If either misses the pose,
  try a wider, hand-checked framing before dropping that candidate. Preserve
  the interaction in group shots.
- For `nested_focus_box`, compare `focus_candidate.box` against the actual
  outline. A faint detection may cover just part of the animal. For a
  mistaken or missing box use a verified `detection_id`, or pass
  `subject_box` to `suggest_crop` in upright source fractions, for example
  `{"x": 0.3, "y": 0.2, "w": 0.4, "h": 0.5}`.
  A group box can span several animals. On older builds set the recipe
  crop by eye. Check the returned rectangle. A crop correction does not
  fix the saved mask or subject metering. Avoid both when unreliable.
  If asked to repair the catalog detection, use Vireo's reviewer box with
  the verified subject frame in the app. Recheck the selected subject and mask before trusting them.
- Compare neutral rendering with the proposed tone. Check what
  `suggest_tone` metered. Protect bright backgrounds and plumage. Lift
  shadows selectively with a verified mask when appropriate. Inspect the
  face and feather edges at native scale for noise, halos and smearing.
  Choose adjustments per frame. Leave controls neutral when they add
  nothing. Never apply a fixed detail recipe across the set.
- For backlit birds, test a shadow or tone-curve adjustment against a
  selective lift when the mask fits. Check white balance in shade. Compare
  the face, fine feathers, bright sky and both sides of wing edges at 1:1.
  Reject halos, color noise and smeared detail. If light or focus limits
  the RAW, revisit other poses before accepting a silhouette or record shot.
- If a backlit bird looks washed out but still has feather detail, compare
  no dehaze with moderate dehaze (try +10 and +19). Refine the midtones
  and black point while preserving the sky. Correct blue or purple fringing
  only where it follows an edge, and check that real plumage colors survive.
  Compare camera and standard noise reduction at the final crop at 1:1.
  Keep the gentler edit if the stronger one adds grain, halos or lost detail.
- When brightening a masked subject, compare the same crop with the local
  lift on and off at 1:1. Check background visible through open bills,
  separated feathers and legs. A mask can fill these gaps. If they brighten,
  intersect the subject with a soft brightness range. Try 0–40 with softness
  18 as a starting point, then adjust for the frame. Verify the face retains
  its lift and the gaps match the surrounding background in the final JPEG.
- Start from the original RAW when available and verify the preview's
  pixel source. On noisy frames compare a native-size RAW crop with noise
  reduction off and with `"denoise_mode": "camera"` and a positive
  `noise_reduction` amount. Judge color speckles in smooth areas alongside
  fine feather detail. Compare the camera JPEG when available. If it wins,
  investigate exposure, sharpening, noise and mask alignment before switching
  sources. Report any such switch. Check both sides of the subject boundary
  on the actual RAW render before trusting a mask made on the camera JPEG.

## Review the edit

1. Check `get_edit(photo_id=...)`. Keep existing edits. For each proposed
   edit, compare the original, proposed edit and strongest alternative with
   `view_edit(photo_id=..., recipe=..., compare_with=..., alternate_recipe=...)`.
   Give the alternative a fair crop and exposure. If there is one candidate,
   compare two framings with the original. Revisit weak results before saving.
2. For requested edits, use `save_edit` with your model as source and a
   photographic reason. Use `save_edit_copy` for a variation on an existing
   edit. Never replace someone else's recipe. Check a saved revision against
   the recipe returned by your earlier save.

## Preview and verify delivery

1. Use `list_export_presets()` and honor the photographer's chosen preset,
   destination and file naming. Resolve ambiguous choices before writing.
   An empty preset destination writes beside the original. Never assume a
   particular preset name or invent an output folder.
2. Preview the exact file list with `preview_export(photo_ids=[...])` and the
   chosen options. Preview a virtual copy separately using its `version_id`.
   Keep the preset's metadata selections. Without a preset, omit GPS.
   Pass `include_location` only for an explicit preference or request.
   Check `metadata.requested_fields` for the actual location setting before
   starting, including on older Vireo versions. If it differs, preview again
   with an explicit override. Never use a mismatched token.
3. Report the destination, file count, skips, renames and whether GPS will
   be written. Distinguish missing coordinates and approximate place points
   from measured locations. For sensitive wildlife, call attention to
   coordinates before sharing. Exports cannot be undone from the catalog.
4. Start only the reviewed plan with `start_export(token="...")`. Follow
   `get_job(job_id=..., wait_seconds=50)` to completion. Reconcile actual
   files, counts and errors against the preview. Check location writes only
   when selected. When possible verify GPS presence or omission in the files.
5. Inspect every finished file for framing, tone, detail and artifacts.
   Check dimensions and report any inspection you could not perform.
   Link the results, identify replacements, and explain unresolved omissions.
