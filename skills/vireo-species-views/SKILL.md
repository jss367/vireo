---
name: vireo-species-views
description: Find, edit, and export the best recent photos of a named bird or other animal from Vireo. Use when the user says they just photographed a species and want the best shots, wants a set of views to check an ID, or invokes /vireo-species-views. Chooses distinct views, brings out identifying details, and exports them with available location metadata.
---

# Export the best views of a species from Vireo

The user names an animal they just photographed. Find those photos in Vireo,
choose a set that shows the animal from as many useful angles as the session
offers, edit each one so the detail is easy to see, export them, and show the
user the files.

The set supports an identification, so covering different views matters more
than a row of similar pretty frames. A soft frame of a spread wing is worth more
than a fifth sharp profile.

This writes one edit per chosen photo, or a virtual copy when the photo already
carries an edit, and the exported files. Do not change flags, ratings, species
labels or highlights unless the user asks. Do not import photos. If they are not
in Vireo yet, say so.

## 1. Find the session

1. Call `vireo_status()` to check the open catalog. If Vireo is not running, say
   so and stop. Never start another instance against the same catalog.
2. Resolve the name with `search_keywords(query="...")`, because the catalog may
   use a different common name.
3. List the newest photos with
   `search_photos(keyword="...", sort="date_desc")`. "Just took" means the
   newest capture date that has this animal. Take that day's whole outing in
   that folder.
4. New photos are often unlabeled or mislabeled, most of all when the animal is
   hard to identify. If the labeled photos look too old or too few, also try:
   - `best_of_each_species(species="...", include_unconfirmed=true, date_from="...")`
     for photos held only by a prediction
   - `search_photos(sort="date_desc")` for the newest folder, then
     `search_photos(folder_id=..., sort="date")`
   - `find_photos_by_text(query="...")` with a plain description

   Frames shot seconds before or after a labeled frame usually show the same
   animal. Confirm by looking, not by the label.
5. Searches cover the library in the open catalog. If the user names a saved
   view, find it with `list_photo_views()` and check its photos with
   `browse_photo_view(catalog=..., view_id=..., revision=...)`. Use the returned
   catalog, ID and revision. If the outing is missing, report the dates and
   folders you checked.
6. Say in one line which date, folder and number of candidate photos you are
   working from, then continue, so the user can correct you.

If most photos have `quality_analyzed` false, Process has not finished. Choosing
by eye still works. Say that animal boxes and burst rankings may be missing.

## 2. Choose one photo per view

Sort the candidates by what they show before comparing sharpness. Call
`contact_sheet(photo_ids=[...])` with up to 12 candidates at a time: one image
shows each animal cropped, with the whole frame inset, numbered in the order
you gave. Read its `cells` first, because a cell whose `status` is
`unavailable` holds words instead of a photo. For one photo use
`view_photo(photo_id=..., view="thumbnail")`, or
`view_photo(photo_id=..., view="subject")` when the animal is small. None of
these is enough to judge focus. For a long session start from
`list_bursts(folder_id=...)`: the frames of a burst usually share a pose, so
each burst contributes one or two candidates.

Views worth covering for a bird, when the session has them:

- side profile of the whole bird (flank, wing pattern, proportions)
- head close enough to read the bill shape, eye and face pattern
- front (throat, breast, belly)
- back and upperparts (mantle, wing bars, rump)
- tail, from above and below, spread if possible
- underside, undertail and legs or feet
- flight from above and from below (upperwing and underwing)
- the bird in its setting, or beside another bird, for size
- behavior (feeding, calling, displaying)
- each distinct individual when there are several (male, female, juvenile)

For other animals use the equivalent set: both sides, face, markings, and
anything a field guide would ask for.

Look past both ends of the sequence. Frames shot as the animal leaves a perch or
just before it lands often have no box, no label and heavy blur, so no search
returns them. They are also the likeliest to show the underwing, the spread tail
or the rump. Page through `search_photos(folder_id=..., sort="date", page=...)`
and look at every frame for about two minutes before the first candidate and
after the last. A dark or backlit frame can hide the view, so render
`view_edit(photo_id=..., recipe={...})` with `exposure` near 1.5 and `shadows` at
80 before deciding it shows nothing. Include such a frame as a record shot when
it shows a view the others lack.

Within each view, compare the highlight, other picks and unflagged alternatives.
Inspect the whole original for gesture, head angle, background, light and
interactions. Check detail with `focus_crop(photo_id=...)` and read
its `notes` first. When the crop misses the head, find the eye on
`view_photo(photo_id=..., view="source")` and call
`focus_crop(photo_id=..., center_x=..., center_y=...)`.

There is no target count. Add a second
photo of a view only when it shows something the first does not. Skip photos the
user rejected unless one holds a view nothing else covers, and say so.

## 3. Edit each chosen photo

Choose what the photograph should show before cropping. Keep context that
helps explain the behavior and leave room for the animal to look or move.
Preserve feather or fur detail and the colors as shot. A misleading color or an invented edge can cause
a wrong identification, so leave white balance, saturation and vibrance alone.

Call `get_edit(photo_id=...)` first. If `recipe` is not null, the user edited the
photo: export it as it is. If it needs a different look because the user asked
or their crop hides the view, save yours with
`save_edit_copy(photo_id=..., name="...", recipe={...})` and export that copy on
its own.

For an unedited photo, start with the original and make only changes that
help the view. Recheck the subject if a previous reviewer had to center a
focus crop by hand. A better focus crop leaves the detection unchanged.

1. **Framing.** Inspect `suggest_crop(photo_id=...)` against the upright
   source. Resolve every `review_reasons` entry. Check `subject_cut` and
   `margin_reduced` even on older versions. Make sure the bill, tail, wings
   and feet have room unless the purpose is a detail view. Check every
   animal in a group. A smaller `focus_candidate` can miss part of the body.
   Use another retained `detection_id` or supply `subject_box` with the
   verified bounds. On older versions set the recipe crop by eye. Coordinates
   `x`, `y`, `w` and `h` are fractions of the unedited upright source.
   Note any record shot under about 1000 pixels on the long edge.
2. **Tone.** Compare the neutral render with `suggest_tone` for this crop.
   Check what it metered. A corrected crop leaves the subject mask unchanged.
   If the mask is wrong, avoid subject metering and masked adjustments.
   Preserve highlights in the surroundings as well as the plumage.
3. **Detail.** Inspect a native-size patch of the face for noise, halos and
   lost texture. Adjust sharpening and noise reduction individually, leaving
   them neutral when possible.

Before saving, compare the original, proposed edit and strongest available
alternative together. Call `view_edit` with the proposed `recipe`, the other
photo's ID as `compare_with` and its own `alternate_recipe`. On older versions
render each separately at the same size, passing `{}` for the original.
With a single candidate try two framings. Reconsider the winner if another
frame communicates the view better. Inspect the final render at 1:1 for
processing artifacts.

Save a useful edit with `save_edit`, your model ID as `source` and a specific
photographic `reason`. To revise an edit you saved, pass the recipe that save
returned as `replaces`. Never pass the user's own recipe there.

For a noisy RAW, compare a native-size detail with and without
`"denoise_mode": "camera"` and a positive `noise_reduction` amount.
Check smooth colors, eye detail and feather edges together. Compare the
camera JPEG when available. Inspect both sides of every mask edge on the
rendered RAW, especially after lifting shadows.

## 4. Export

1. Call `list_export_presets()`. Use the preset the user names, otherwise one
   named `Main`, otherwise the only one.
2. Choose the folder: the one the user named, otherwise the preset's. When the
   preset's `destination` is empty it means beside each original, so use
   `~/Pictures/Vireo exports` unless the user wants that. Name the subfolder
   after the species and date.
3. Call
   `preview_export(photo_ids=[...], preset="...", destination="...", subfolder="...")`.
   Location is included by default; turn it off only when the user asks. Check
   `destination_folders`, `file_count`, `skipped`, `renamed` and
   `without_coordinates`, and tell the user the destination. Preview a virtual
   copy separately with its `version_id`.
4. Call `start_export(token="...")`, then
   `get_job(job_id="...", wait_seconds=50)` until it is completed, failed or
   cancelled.
5. Check the result: `exported` equals the number of photos, `errors` is empty,
   and `written` under `metadata.categories.location` matches the photos that
   have coordinates. Use `result.files` as the list of what was written. When
   you can run exiftool, confirm the GPS tags on the files. Never add
   coordinates yourself.
6. Open every finished file. Check the framing, the intended subject,
   exposure and fine detail against the approved version. Resolve any
   discrepancy before delivery.

## 5. Show the set and report

Show the exported images when the session can display local files, and always
give the folder path. Then report, in prose:

- each photo with the view it covers and a short reason it was chosen
- the views the session did not offer (for example "no flight frames, so the
  underwing is not shown")
- any photo included as a record shot despite softness or small size
- photos exported with the user's own edit, unchanged
- photos without location data

If the photos show marks that do not fit the species the user named, say what
you see and which photo shows it. Do not relabel anything. End by saying that
the edits can be undone in Vireo's Undo panel, and that Undo does not remove the
exported files.

For an outing with more than about 150 candidate frames, sort views burst by
burst and tell the user the shortlist before editing.
