# Species review evidence for agents

Agents can request identification evidence for an exact photo selection without
constructing a separate contact-sheet and metadata workflow. The result keeps
each detected region, model prediction, species-list source and saved assignment
distinct. It never establishes same-animal continuity from capture times or model
agreement, and reading it never runs models or writes labels.

## Classifiers used by Full

Full runs the newest installed BioCLIP that can use the chosen vocabulary,
then iNat21 when installed. This order lets iNat21 inspect animals recovered
from person or vehicle regions. If only one classifier is usable, Full can
run it alone. With neither available it follows the active classifier.
The import picker shows the selected models. Save a different selection on
Process to pin specific models. A chained import pauses processing if a
pinned model disappears. Importing files still succeeds.

An explicit list for the run takes priority. Otherwise Vireo uses the library’s
selected lists, falling back to the app selection when the library has no
override. An explicitly empty selection requests Tree of Life for BioCLIP
when the required files are installed.

## How to read the combined suggestion

`evidence.consensus` compares the current top candidates for the same
animal region. It includes a species to inspect first or an uncertain
result, the reasoning, and each model's historical match counts when
available. Either result requires review. Vireo preserves the source
predictions, ordering, existing location picks, acceptance rules and tags.

A completed multi-model pass refreshes local match rates by model and
vocabulary. Fitting requires one explicitly assigned species tag and one
localized animal. A species outside a classifier's list counts as a miss.
Frames up to 30 seconds apart from the same folder and camera are thinned
to one sample per sequence. A model and vocabulary need 30 samples, and
each score range needs six. Where enough raw scores exist, each relative
score range is split at the model and vocabulary's median cosine or logit.
Counts use one added match and one added miss for smoothing. These rates
describe catalog history. They cannot establish the identity of an animal.

Agreement, configured match thresholds, background evidence, and the
installed iNat21 class list inform the recommendation. With location checks
and picks enabled, stored nearby observations can also contribute. Both
immediate neighboring frames must independently agree, have overlapping
subject boxes and be within two seconds to supply additional support.
A missing calibration on one side of a disagreement prevents a model from
winning on its historical rate alone. A small margin or weak evidence leaves
the choice open. Review never copies a tag from a neighboring frame.

## Reproduce the comparison

Run `python scripts/benchmark_species_consensus.py --db ~/.vireo/vireo.db`
against a catalog with saved encounters and predictions from both iNat21
and BioCLIP 2.5. Supply `--cache` and `--models` for nonstandard directories.
The script uses SQLite in read-only mode and reads saved predictions and
checklists. It makes no network requests and writes no calibration.

The benchmark holds out paired, explicitly tagged encounters and excludes
their capture days from fitting. It reports agreement with saved tags, the
fraction answered, and the same comparisons restricted to answered photos.
The equal-weight comparison gives each answered encounter one vote.
Neighbor support in this replay requires both neighbors in the same held-out
sample and encounter. Timing comes from completed uncached two-model jobs
and covers the extra classifier pass only. Tags can reflect previous model
suggestions, and a different mix of species or label lists can change results.

## Read a bounded selection

Use the MCP tool `get_species_evidence(photo_ids=[101, 102])`, or:

```http
POST /api/v1/photos/species-evidence
X-Vireo-Token: <runtime token>
Content-Type: application/json

{"photo_ids": [101, 102]}
```

The unversioned `/api/photos/species-evidence` route is also available. Requests
accept 1–100 unique positive integer IDs, preserve their order, and fail the whole
selection if any photo is missing or hidden from the library. There is
no implicit encounter expansion or truncation. Page a larger selection explicitly.

The response contains:

- `photos`: each photo's full-frame preview URL, saved species assignments and
  provenance, every stored detection and its predictions, and review reasons.
- Per-subject `crop_url`: bound to the exact retained animal detection. Full-image
  fallback, non-animal, invalid-box and nonretained regions receive no crop URL.
  MCP clients can display the same region with
  `view_photo(photo_id=101, view="subject", detection_id=501)`. An unavailable or
  mismatched detection fails instead of falling back to another animal.
- Per-prediction model, label fingerprint, review status and historical state.
  Current Review rows reuse Review's score explanations, raw match assessment,
  subject assessment and disagreement between models on the **same detection**.
  Separate animals are not evidence of disagreement between classifiers.
  A `full-image` prediction scores the whole picture, with no located animal
  behind it, and can score as high on scenery as on an animal. Its reasons
  start with "Whole-frame guess", and Review, the Library's prediction panel
  and the suggestions for several selected photos say the same beside the score.
- `evidence.model_candidates`: each model's top candidate for the detection,
  in a fixed order that no evidence changes. Each has its own `geography`
  (`state`; `observation_count` and `matched_by` when recorded; `reason` when
  unknown; `summary`, the few words Review shows beside the species). When
  the candidates name different species and the stored lists hold at least
  one and not at least one other, `evidence.location_comparison` gives a
  `sentence` saying so, with `recorded`, `not_recorded` and `unknown` listing
  the species and the models naming each. The comparison reorders no
  candidate and changes no status. If a location pick is in effect or the
  score floor withheld one, a final sentence explains the outcome.
- `evidence.location_pick`: present on the two predictions of a region
  where nearby observations decided between models (below). `role` is
  `chosen` or `displaced`, `explanation` is the sentence Vireo shows, and
  `chosen` / `displaced` give each guess's `species`, `model` and
  `relative_score`. It is absent when no pick is stored or the settings are off.
- `evidence.background`: how the region scored against the classifier's
  background prompts (bark, twigs, water, sky, ...) beside its best species
  label. `state` is `background` when the best prompt came within
  `background_match.BACKGROUND_MARGIN` of the best label: the region is
  scenery, and its top species is the label nearest to scenery, not an
  identification. Such a region adds a review reason, opens no Highlights
  bucket and names no `candidate_selections` entry. A box the detector scored
  at or above `background_match.CONFIDENT_DETECTION` is never `background`:
  a small bird in foliage scores like the foliage, so the detector's
  confidence is trusted over the prompt gap, and the explanation says so.
  `subject` means the species outscored every prompt or the detector was
  trusted; `unavailable` means the run never scored them (a run from before
  the prompts existed, or a model without them).
- `evidence.conflicting_labels` lists the species guessed for a similar box in
  nearby frames when a possible second animal looks like scenery. This check
  is independent of the single-frame background score above. Review still
  shows the region and predictions, with a reason to inspect the crop.
  The region contributes no consensus suggestion or `candidate_selections`
  entry. Marking **Animal visible** clears this warning for the region.
  `evidence.nearby_dismissals` counts other matching frames marked **Not an
  animal** when at least two contribute to the check, and is zero otherwise.
  Their predictions never contribute species names.
- `evidence.geography`: whether iNaturalist has recorded the predicted species
  near where the photo was taken. `state` is `recorded_nearby` (with
  `observation_count`), `not_recorded_nearby` or `unknown`, and `explanation`
  is the sentence Review shows. What was checked: research-grade iNaturalist
  observations within 50 km of the photo's position rounded to a half-degree
  grid cell (`checked` gives the cell center, radius, taxon group and quality
  grade; `checked_at` the time of the answer; `checked_url` opens the same
  query on iNaturalist; `species_listed` is the size of the list the
  prediction was read against). The photo's own coordinates are never sent.
  `not_recorded_nearby` is context, never an exclusion: nearby observations
  are not a complete range, vagrants occur, and iNaturalist may list the
  species under another name. Nothing in Vireo hides, relabels or
  accepts a prediction by this state, and an agent must not treat it as a
  reason to reject one without looking. It can decide which of two models'
  guesses some pages show ("Nearby observations deciding between models",
  below). It has one effect on Review: a pending
  prediction that is `not_recorded_nearby` gets the review reason "Not on
  iNaturalist's list of species recorded near this photo's location" (in
  `evidence.reasons` and the subject's `review_reasons`), so Review lists its
  card under Questionable detections. Accepted, rejected and alternative
  predictions get no such reason, and neither does `unknown`.
  A `not_recorded_nearby` result also carries `nearby_relatives`: the species
  of the prediction's genus that are on the same list, most observed first,
  at most five, each with `taxon_id`, `scientific_name`, `common_name` and
  `observation_count` (`nearby_relatives_total` gives the full number when
  there are more). The genus is the first word of the prediction's current
  scientific name, compared through the same synonym map as the match
  itself. The explanation states what the list holds ("The only Fulica
  species on that list is ...", "No Fulica species is on that list."). That
  is a fact about the list, not a suggested identification: Vireo offers no
  action for a relative, and an agent must not assign one without looking at
  the photo. `unknown` carries a `reason`:
  `no_location` (no GPS and no location keyword with coordinates),
  `checks_off` (the "Check species against nearby observations" setting is
  off for this library), `not_checked` and `group_not_checked` (no Process
  run has asked for this location, or for this kind of animal there),
  `fetch_failed` (the last request failed and no earlier answer is stored;
  `attempted_at` says when),
  `group_unknown` and `group_unsupported` (the prediction is not in one of
  the checked groups: birds, mammals, reptiles, amphibians, insects, plants,
  fungi), `species_unresolved`, and `rank_not_listed` (a hybrid or a rank
  above species, which a species list cannot hold). A prediction's group is
  the class and kingdom stored on it; a prediction stored without them, or a
  custom label whose stored ranks are a guess, is placed by the class and
  kingdom of its taxon in the catalog's taxonomy (found by iNaturalist taxon
  id, then scientific name, then known synonyms; a subspecies by its species
  and a hybrid by its first parent). `group_unknown` is what remains: no such
  taxon, or a name two kinds of organism share. The Process run decides the
  lists to fetch with the same rule, so a group named here is one the run
  fetches. A prediction is matched
  by iNaturalist taxon id, then scientific name, then known synonyms
  (`matched_by`, `matched_taxon`); a subspecies is read against its species.
  The lists are fetched only by a Process run's "Check species near photo
  locations" stage, for lists that are missing or older than 90 days. Reading
  evidence never makes a request and never refreshes a stored answer, so read
  `checked_at` for its age. `latitude`, `longitude` and `source` are the
  photo's own position in the catalog, and `observations_url` is a link built
  from them that Vireo itself never requests.

### Nearby observations deciding between models

A region's classifier models can name different species. Vireo shows one
species for the region in Highlights, the lightbox caption, the Process
inspector and the iNaturalist prefill: the highest-scored one, unless a
location pick is stored for the region. A pick names a lower-scored model's
species instead. It is decided by `nearby_species.decide_pick` only when all
of these hold:

- at least two models' top guesses for the region name at least two species
  (each model's highest-scored guess the reviewer has not rejected, from
  its newest label set);
- the highest-scored guess is `not_recorded_nearby`;
- exactly one species among the guesses is `recorded_nearby` and every other
  guess is `not_recorded_nearby` (one `unknown` guess decides nothing);
- the recorded guess is the same kind of animal (taxon group) as the
  highest-scored one, so both were read against the same list;
- the recorded guess's own score is at least "Lowest score nearby
  observations can promote" (`species_location_pick_min_score`, default
  0.3). A 99% guess is never replaced by a 1% one at that default;
- the reviewer has accepted no prediction of the region and the photo
  carries no species keyword. The user's identification is never changed.

Picks are stored in `location_picks`, decided by the Process
stage "Check species near photo locations" and by a standalone classify job,
from stored lists only. A pick is deleted by catalog triggers the moment a
prediction of its region, a review of one, the photo's position or its
species keywords change, and a run that refreshes a list removes the picks it
no longer supports. A pick is in force only while "Check species against
nearby observations" and "Let nearby observations decide between models" are
both on; with either off every reader is back to score order at once, and
the stored picks are kept for when the setting returns. A changed score
floor applies at the next run.

Every place that names the chosen species says so with the same sentence,
which names both guesses, their models and scores, and the setting that
turns it off: the "By location" chip on a Highlights card, the lightbox
Subjects panel, the Process inspector's Highlights cell, the iNaturalist
dialog (for the species its picker has chosen, so a second subject's pick
is shown when that species is selected) and `evidence.location_pick` here. A pick
is a choice between two models' guesses, not an identification: it changes
no prediction's status, score or order in `model_candidates`, accepts
nothing, and Review's queue, Cull grouping, triage, encounter labels and ID
Conflicts keep reading the highest-scored guess. So does an iNaturalist
submission that names no species: a pick's species is sent only when the
request names it, which the dialog does after showing the sentence.
- `current_label_selection`: the library or app default lists, source,
  availability, usable count and content fingerprint. These describe current
  defaults, not an individual job's possibly different request settings.
- `stored_label_sets` and `stored_classifier_models`: the sources recorded for
  stored fingerprints, and prediction-row counts per model. Unknown historical
  source metadata is not invented.
- `matches_current_label_selection`: false when a comparable stored custom-list
  fingerprint differs from the currently selected merged lists. A latest stored
  prediction is not automatically from the currently selected lists. Intrinsic
  class heads, Tree of Life, legacy fingerprints and unavailable selection
  fingerprints are not asserted to match a custom list.
- `candidate_selections`: an index of top current, unrejected model candidates by
  taxon identity, with exact photo/detection/prediction IDs. Historical,
  differently configured, nonlocalized and deferred-subject evidence is not
  promoted into these sets. Larger localized boxes are offered as up to three
  `inspection_candidates`; they are not certified diagnostic views. Scores are
  not compared across models to select a biological winner.

Every result declares `automatic_assignment_eligible: false` and
`continuity.verified: false`. Every candidate selection also declares
`propagation_verified: false`. Matching predictions, high relative scores and
membership in a capture-time group are not proof of identification or continuity.
A photo with no retained region needs visual inspection; the response does not
claim the photo contains no animal.

Changing the selected lists from California + Washington to California alone does not
rewrite stored predictions. The packet exposes the stored combined-list source
and its mismatch with the new current selection. Requesting fresh classification
is a separate action, and reclassification does not repair confirmed keywords.

## Reject a region that holds no animal

The detector proposes boxes and the classifier ranks species inside every one
of them, so a stump, a pine branch or a rock can carry a strong "Mule Deer"
with no animal in it. A high score cannot tell that case from a real
identification; only looking can. Once you have viewed the region
(`view_photo(view="subject", detection_id=...)`) and the frame and found no
animal, record a subject verdict:

- MCP: `reject_region(detection_id, reason, source?)`; `restore_region` reverses it.
- HTTP: `POST /api/detections/<detection_id>/subject-verdict` with
  `{"verdict": "not_animal", "reason": "...", "source": "..."}`, or
  `{"verdict": null}` to retain the region again. The response carries the
  photo's subject panel (`subjects`, `rejected`, `primary_detection_id`).
- Vireo: the Review card's "Not an animal: reject region" button, or the
  lightbox Subjects panel's "Not an animal" next to each region, where rejected
  regions stay listed with a Restore button.

The opposite verdict, `{"verdict": "animal"}`, keeps a region the detector
labeled person or vehicle as an animal subject (`docs/candidate-subjects.md`).
The subject panel lists those regions as `person_vehicle_regions`. It is
refused (400) for a region that is already an animal, is not the detector's,
or is below the library's detector confidence. `{"verdict": null}` takes it
back. There is no MCP tool for it: no MCP read lists these regions yet.

The verdict is a fact about the pixels, so it is catalog-wide rather than
for the library, and it is one Undo step with your `source` and `reason` in the
Undo panel. From then on the region is not retained anywhere: its predictions
leave Review, `get_species_evidence` (the subject reports `retained: false`
with the reason "The reviewer rejected this region as not an animal"), the
pipeline's encounter species label and burst candidates, and primary-subject
selection, so the photo's next box becomes its primary and burst ranking
stops scoring the stump. Nothing is deleted: the predictions, masks and
review rows wait, so a restore brings them back without reclassifying.
Process Review's saved results are refreshed for that photo only; the
encounter label is recomputed from the remaining regions and no species is
applied to any other frame. A detector rerun that finds the same box keeps the
verdict (detection ids are content-addressed); a rerun that no longer proposes
the box retires it together with the verdict.

This does not draw a missing box. A frame whose real subject the detector
never localized (a bird behind foliage with the box on the branches below)
still needs a region before it can be identified; rejecting the wrong box
only stops it from standing in as evidence.

## Which region is the photo's subject

A photo with several retained regions has one primary subject, chosen by
`repositories.subject_order.primary_order_sql`. The lightbox and Subjects
panel, the mask, eye and quality stages, the pipeline stage counts and the
Highlights bucket rule all read that one order, so they never disagree about
which region a photo is "of":

1. A manual choice takes priority.
2. A region the species models cannot name yields to one they agree on. The
   region must have been read by at least two models that name different
   species. If it covers a quarter of the frame it must also be at least eight
   times the other's size, and if it is smaller its best score must be below
   50%. The other must come from the same detector and clear the detection
   threshold. At least two models must have read it, all must give it the same
   name, and at least one must score 90% or more. Only each model's latest
   results count. A compact region at the AF point keeps its place. With one
   species model this step never applies.
3. Prefer an animal containing the camera's AF center, then one intersecting the recorded AF area. Skip this step for MegaDetector regions covering at least 95% of both dimensions. Inspect explains when only such a region contains the focus point.
4. Prefer regions that fit within the frame and pass the background check.
5. With AF metadata, use the original focus match to break ties. This can keep the whole frame ahead of an edge strip the camera did not focus on. Without it, prefer the sharpest measured region when its mean squared gradient exceeds twice the runner-up's.
6. Prefer a region overlapping the previous burst subject, then use species-label match and detector confidence.

The Subjects panel and the Processing steps panel show the rule that separated the first two candidates.
They also flag an uncovered AF center and a possible switch when the primary has little spatial
overlap with the previous frame. Nikon files with AF coordinates get a targeted crop retry if
the full-frame pass lacks a confident animal at the point. Reprocessing an older detector run
can recover additional boxes. Analysis on cached detections can update selection without re-running
the detector. A change of primary invalidates measurements tied to its previous box.

Highlights opens the primary's species unless it is background-like. Another
region suggests a second species only at or above
`species_memberships.SECONDARY_SUBJECT_FLOOR` and only if it does not span
the frame. Vireo also sets aside an unreviewed second species when the
box is separate from the subject, weakly distinguished from background,
and given at least three different names across two or more taxonomic
orders in nearby frames. A species with a majority of the matching frames
keeps its place. Repeated **Not an animal** decisions count against a
majority, but the remaining guesses must still disagree on their own.
The check uses box positions within 30 seconds of the photo. A region at
the frame edge can shrink as the camera moves. When two other photos
closely repeat that box, Vireo also checks the typical position and size
across those frames. A more distant box still needs to overlap the original.
Position alone cannot establish that two boxes contain the same object.
Vireo preserves the predictions, saved identifications, and subject choices.

The Processing steps panel (**Show processing steps**) draws every retained
region numbered, marks the subject, labels each prediction with its region,
and says what Highlights did with each region and why.

## Confirm only reviewed photo IDs

1. Read the evidence and inspect the full frame and specific subject. Review
   mixed subjects, score ambiguity, list mismatches and subject deferrals before
   making an identification. These fields are triage evidence, not an acceptance
   rule or a calibrated probability of correctness.
2. Call `preview_species_assignment` with exact `photo_ids`, `species` and
   `provenance`. The connector requires the actual `reviewer`, a visual method
   (`direct_visual` or `adjacent_frames`), and a `reason` or `evidence_source`.
   Record supporting photo IDs for sequence inference. Unreviewed model proposals
   remain predictions; they are not accepted by this connector confirmation path.
3. Inspect the returned per-photo additions, existing assignments and provenance.
   The existing species confirmation API requires the selection to fit within one
   cached encounter. Partition an intended selection explicitly when necessary;
   never add unreviewed sibling photos to satisfy that restriction.
4. Call `apply_species_assignment` with the same IDs, species and provenance plus
   the returned `preview_token`. The token binds requested provenance and live
   saved assignment provenance as well as the existing photo/species evidence.
   Changes require a fresh preview. Application is additive, preserves unrelated
   species and flags, and returns a compact response with an Undo reference.
   The connector sets `preserve_existing_provenance: true`: a photo already
   carrying the species keeps its saved evidence and reviewer attribution.
   It also sets `preserve_keyword_metadata: true`, reusing existing species rows
   without promoting or rebinding shared keywords. An incompatible general or
   higher-rank keyword returns 409 before writes and needs explicit review in
   keyword management. A compatible unlinked species row retains its null taxon
   link; adding a reviewed label does not silently repair shared catalog metadata.
5. Read `get_photo(...).species_assignments` to verify the saved identification,
   reviewer, method and supporting frames. Preserve user-reviewed assignments.

This first integration provides evidence and guarded edits through the connector.
It does not add a new classifier, validate species ranges from GPS (the
nearby-observation state above reports what iNaturalist lists near a photo,
adds a review reason to a pending prediction that is not on the list, and
excludes nothing), prove animal tracking, require agreement between all models,
or repair earlier labels. Those claims require separate evidence and evaluation.
