# Person and vehicle regions that hold an animal

MegaDetector sorts every region into animal, person or vehicle. It gets some
animals wrong with high confidence: a Wood Duck drake, a Mandarin Duck, a
resting Canada Goose and a swimming grebe have all been labeled "person" or
"vehicle" at 0.4 to 0.9, with no animal region above the workspace's detector
confidence. Running the detector again on a tight crop of the region repeats
the label, so the detector cannot correct itself.

Before this check existed, Vireo left every photo whose only retained region
was a person or vehicle out of species classification, to reduce the risk of
naming a hiker as a bird. That also left the mislabeled animals with no
subject: no species, no mask, no quality analysis, and a burst of one bird
split across many encounters.

## What Vireo does

When classification runs, each photo with no retained animal region has its
strongest retained person or vehicle region shown to the classifier once. If
the classifier clearly recognizes a listed species there, the region is kept
as an animal subject and is classified, masked and scored like any other. If
not, the photo stays out of species classification as before.

"Clearly recognizes" means both of these, on the classifier's raw cosine
scores:

- the best species label scores at least 0.46, and
- it beats the best background prompt by at least 0.28.

This is stricter than the background gate used for ordinary animal regions,
because a wrong answer here makes a subject out of a car or a tree, while a
miss leaves the photo as it was. The thresholds were set on 280 hand-labeled
regions and checked on 245 more; `background_match.is_recognized_animal`
records the numbers. In those samples every person and car scored 0.33 to
0.44 against every species, below the first threshold, and none was kept. The
rule is a measurement, not a guarantee: a region it keeps by mistake can be
rejected with **Not an animal**.

The check needs cosine scores and background prompts, so it runs with BioCLIP
models and not with a timm classifier.

## What it misses

- Animals that match a plant prompt closely: flamingos (against "tamarisk")
  and small birds on a flowering branch.
- Animals not on the active species list. A frog is not kept under a list of
  birds, mammals and reptiles.
- A photo where a second, weaker person or vehicle region holds the animal.
  Only the strongest is examined.

For a region the check did not keep, or never examined, say so yourself (next
section). When the detector drew no region around the animal at all, draw the
subject box in the Subjects panel (`docs/reviewer-selected-subjects.md`).

## Say a region is an animal yourself

The lightbox Subjects panel lists every person or vehicle region the detector
retained and nothing kept, with its crop, the detector's label and confidence,
and whether a classifier examined it ("BioCLIP-2.5 recognized no animal" or
"not checked for an animal"). **This is an animal** keeps the region as an
animal subject:

- It becomes a subject everywhere a classifier-kept region does, and the panel
  and the pipeline inspector say "kept because you marked it as an animal"
  beside the detector's label.
- It has no species, mask or quality yet. The panel says so, and the next
  Process run on the photo classifies, masks and scores it; the Process plan
  counts it as pending work.
- It is one Undo step. **Not an animal** on the kept subject rejects it, and
  restoring that returns the region to the detector's label.
- A re-detect that finds the same region does not undo it.

Only a region at or above the workspace's detector confidence can be kept,
because a weaker one would not be retained as a subject; draw a box for those.

Over HTTP this is the subject verdict route with `"verdict": "animal"`
(`docs/species-review-evidence.md`).

## Photos left without a subject

A photo whose retained regions are all people or vehicles, none of them kept,
has no subject. A finished run counts those photos in its scope and says which
of two things happened:

- **Not checked for an animal.** No classifier examined the region. This is
  the case whenever the run's only classifier is a timm model. A Process run
  ends with a note that names the classifier, stays on the Process page, and
  links to the photos in Browse.
- **Checked, no animal recognized.** A classifier examined the region and kept
  nothing. The sentence is a detail line of the run in the Jobs panel; the run
  goes on to Review as usual.

The standalone classify job reports the same sentence as a detail line. Both
results carry `person_vehicle_only: {"not_checked": n, "not_recognized": m}`.
A photo with a weak animal box rescued by its burst is left out of the count.

Browse can show these photos at any time, not only after a run: the filter
**Only a person or vehicle region** has the same two values. Keeping or
rejecting a region takes its photo out of the filter.

## Where it shows

- The classify step's summary counts the regions kept in that run
  ("3 person/vehicle regions kept as subjects").
- The lightbox Subjects panel and the pipeline inspector say when a subject is
  a region the detector labeled person or vehicle, and whether the classifier
  or you kept it. Its detector percentage is the detector's confidence in that
  label, not in "animal".
- The Process plan counts regions not yet examined under the selected model
  and species list as classify work, so "Already classified" means none are
  waiting.

A kept region can be rejected like any other with **Not an animal**.

## More than one model

Each embedding model examines a region itself, once per species list, and a
region is kept as soon as one of them recognizes an animal in it. A model that
runs later in the same job classifies the kept region like any other animal
region; a model that already ran in that job classifies it on the next run, and the
run finishes with a note naming the models it still needs.
The Process plan reflects this: a region no embedding model has settled yet
counts as pending for every selected model, and a kept region that an earlier
model has not classified shows as an ordinary pending target.

## Storage

`subject_candidates` holds one row per check, keyed by region, classifier
model and label set: the detector's own category, the best species and its
score, the best background prompt and its score, and whether that check kept
the region. A reviewer's **This is an animal** is one more row, under the
name `reviewer` in place of a classifier model and label set, with no scores.
A region is kept when any of its checks kept it, and its
`detections.category` is then `animal`. Changing the species list or the model
examines the remaining regions again without discarding earlier answers; a
region already kept stays kept.

Detection ids are content-addressed on the detector's category. When the
detector writes the same region again the row keeps its `animal` category, and
when a new detector runtime reproduces a region exactly its checks are
restored, so a kept region stays a subject and a rejected one is not read
again. A region the new runtime moves is examined again.

The portable computation cache exports the detector's own category for a kept
region, so the box still maps to the same detection, and a kept region's
classification carries the check that kept it; importing that classification
makes the region a subject in the receiving catalog. RAW+JPEG pairing carries
a region's checks to the primary photo.
