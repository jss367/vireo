# How Vireo checks candidate animal regions

MegaDetector sorts every region into animal, person or vehicle. It gets some
animals wrong with high confidence: a Wood Duck drake, a Mandarin Duck, a
resting Canada Goose and a swimming grebe have all been labeled "person" or
"vehicle" at 0.4 to 0.9, with no animal region above the library's detector
confidence. Running the detector again on a tight crop of the region repeats
the label, so the detector cannot correct itself.

Before this check existed, Vireo left every photo whose only retained region
was a person or vehicle out of species classification, to reduce the risk of
naming a hiker as a bird. That also left the mislabeled animals with no
subject: no species, no mask, no quality analysis, and a burst of one bird
split across many encounters.

## What Vireo does

For photos without a located animal, Vireo checks the retained person or
vehicle region with the best autofocus match, breaking ties by detector
confidence. If the classifier recognizes an animal there, its box joins the
other candidates. Your choice of primary subject still takes priority.

A MegaDetector animal box covering at least 95% of both frame dimensions
can identify the species without locating the animal. Vireo keeps that box
and looks for a smaller region in both checks. Another full-frame box
cannot take the smaller region’s place. If neither check succeeds, the
original box and its predictions remain available. Only photos with no
retained animal count as missing a subject.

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

The check needs cosine scores and something to compare the best species with,
which BioCLIP models produce and a timm classifier such as iNat21 (EVA-02
Large) does not. A run whose selected classifiers are all timm models borrows
a BioCLIP model for the check (below).

## With no species list (Tree of Life)

When no species list is active, BioCLIP compares a region with every label of
the Tree of Life, about 870,000 of them. There are no background prompts in
that mode, because plants and fungi are labels in their own right, and every
label counts as a "listed species". The check therefore asks a different
question there. A region is kept when all of these hold:

- its best label is a land vertebrate: a bird, mammal, amphibian or reptile,
- that label is not a human,
- it scores at least 0.58, and
- it beats the best label of any other kind (a plant, a fungus, an insect, a
  fish, a human) by at least 0.13.

The numbers are higher than under a species list because the best of 870,000
labels scores higher on the same crop than the best of a regional list, and a
flower or a tree trunk has labels of its own to match. They were set on 387
person and vehicle regions from 29 folders, classified with BioCLIP-2.5
(`background_match.is_recognized_in_tree_of_life` records the numbers). The
rule keeps 169 of them, and every one of those that the species-list rule
would not also keep was viewed and holds an animal. None of the floodlights,
cars, roofs, people or the nest platform in the sample passes. It keeps fewer
animals than the species-list rule does when the animal is on the list (75 of
100), and it keeps animals no regional list names. Frames of a person holding
a cat are refused: "Cat" scores below 0.58 on them.

Insects, fish and other animals that are not land vertebrates are not kept by
this check in either mode. The detector is trained on land vertebrates, and
the rule was measured for them only.

Vireo retries a check on the next run if either score is missing or nonfinite.
This includes earlier Tree of Life checks that had no score for a competing
label. Regions already kept by a classifier or a reviewer stay kept.

## Faint animal regions

A photo can have a detector box around an animal and still have no subject.
When the strongest unrejected animal box scores at least 0.10 and under
0.20, and no smaller animal region clears the library threshold, iNat21 checks that box.
It keeps the box if the top prediction is a bird, mammal, reptile or
amphibian with probability at least 0.50. The probability is computed over
all model labels. A strong raw score alone cannot qualify a box.

**Check faint animal regions with iNat21** is on by default in Pipeline
settings and can be overridden for the library. Turning it off stops
new checks. It leaves earlier decisions and the separate burst rescue
setting alone. Process leaves photos already rescued by their burst to
that path. BioCLIP can still check person and vehicle boxes. A BioCLIP-only
Process run reports when it skips the faint animal check.

Process previews how many photos have a box to check and reports how
many it kept. The Subjects panel and **Show processing steps** show the original
detector confidence, the classifier's identification and its probability.
**Not an animal** rejects the region. Undo restores it.

The catalog records each decision in `subject_candidates` with the model,
label set, top name, probability (`faint_score`) and class (`faint_class`).
An ordinary rerun skips checks that already have an answer, including
refusals. A failed read can be retried. A kept box uses the same
`detections.kept_subject` flag as other candidate subjects, so mask,
quality and Highlights readers can use it at its original confidence.

## Choosing and scoring a recovered subject

A person or vehicle region can also qualify for a check when it has stronger
autofocus evidence than every retained animal outside the whole-frame fallback. For example, a boat can
contain the focus point while a bird sits on its canopy. The classifier can
recognize the bird in the larger crop even though masking that box would
outline the boat.

Vireo prefers a tighter animal detection in this situation when all of
these conditions hold.

- The classifier kept a person or vehicle box that contains the focus point
  and covers at least a quarter of the frame.
- MegaDetector found an animal with confidence at least 0.50. Its box covers
  at most a third of the larger box's area, and at least half of the animal
  box overlaps the larger one.
- The animal box is near the autofocus area or has a species prediction
  with confidence at least 0.50.

Your explicit choice of primary subject still takes precedence. If no box
isolates the animal, draw one in the Subjects panel.

During classification, Vireo measures each newly kept region on the original
photo as soon as it records the decision. This includes faint animal regions.
If the original goes offline, the decision is preserved and a later detection
pass can fill in the missing score.

## A run with only timm classifiers

A run that selects only timm classifiers loads one installed BioCLIP model for
this check, hands it back, and then classifies the regions it kept with the
selected classifier. You do not have to select a BioCLIP model.

Vireo chooses the model this way (`classify_job/candidate_checker.py`):

1. If a selected classifier is a BioCLIP or other embedding model, that model
   runs the check and nothing is borrowed.
2. Otherwise the candidates are the built-in BioCLIP models whose files are
   installed, newest first: BioCLIP-2.5, then BioCLIP-2, then BioCLIP. A custom
   model is never borrowed, because the thresholds were measured on BioCLIP
   scores. Nothing is downloaded.
3. The first candidate that can use the run's species list is borrowed: the
   lists you chose, or Tree of Life when no list is chosen and the model has
   its Tree of Life files. In Tree of Life mode it applies the rule of the
   section above.

The borrowed model is loaded only when a region is waiting for its answer.
Each answer is stored under that model and species list, so a later run with
nothing new to ask does not load it. A run that only reuses stored results
loads no model at all. The run gives the selected classifier back to the
shared model cache before it loads the borrowed one, and takes it again
afterwards.

The limits of the check are the same as with a selected BioCLIP model: under
a species list only a species on the list is recognized, and only the
strongest person or vehicle region of each photo is examined.

When no BioCLIP model is installed, or none can use the chosen species list,
the regions are not checked and the finished run says so, with where to
install one (Settings › Models). A borrowed model loads from its installed
files only: if they are damaged, Vireo does not download them again for this
check, and it does not compare them with the published hashes. The check's
step fails with the loader's error, the run goes on to the selected
classifier, and the finished run says the model failed to load and to use
Verify all models in Settings › Models. The failed load does not mark the
model as incomplete, because nothing confirmed its files are bad; the
verification does, and then offers Repair.

## What it misses

- Animals that match a plant prompt closely: flamingos (against "tamarisk")
  and small birds on a flowering branch.
- Animals not on the active species list. A frog is not kept under a list of
  birds, mammals and reptiles.
- With no species list, animals whose best label scores below 0.58 or has a
  plant label close behind it: small or blurred birds, and birds in foliage.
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
  and the Processing steps panel say "kept because you marked it as an animal"
  beside the detector's label.
- It has no species, mask or quality yet. The panel says so, and the next
  Process run on the photo classifies, masks and scores it; the Process plan
  counts it as pending work.
- It is one Undo step. **Not an animal** on the kept subject rejects it, and
  restoring that returns the region to the detector's label.
- Taking the keep back, by Undo or by **Not an animal**, removes the species
  predictions a Process run made for the region that nobody has reviewed. A
  person or vehicle region is not a subject, so they would otherwise still be
  listed as species evidence. A prediction you accepted or rejected stays; one
  the run accepted itself, because the species was already tagged on the
  photo, is not a review and goes with the rest.
  Vireo says how many it removed. Keeping the region again does not bring
  them back; the next Process run identifies it again.
- A re-detect that finds the same region does not undo it.

Only a region at or above the library's detector confidence is listed
there. Draw a box around an animal the detector scored lower.

Over HTTP this is the subject verdict route with `"verdict": "animal"`
(`docs/species-review-evidence.md`).

## Photos left without a subject

A photo whose retained regions are all people or vehicles, none of them kept,
has no subject. A finished run counts those photos in its scope and says which
of two things happened:

- **Not checked for an animal.** No classifier examined the region: the run's
  classifiers are all timm models and no BioCLIP model could be borrowed, the
  borrowed model failed to load, the region could not be read, or the run
  stopped first. The sentence gives the reason. A Process run ends with a note
  that stays on the Process page and links to the photos in Browse.
- **Checked, no animal recognized.** A classifier examined the region and kept
  nothing. The sentence is a detail line of the run in the Jobs panel; the run
  goes on to Review as usual. When a borrowed model ran the check, the
  sentence names it ("BioCLIP-2 ran that check in this run because iNat21
  (EVA-02 Large) cannot.").

The standalone classify job reports the same sentence as a detail line. Both
results carry `person_vehicle_only: {"not_checked": n, "not_recognized": m}`.
A photo with a weak animal box rescued by its burst is left out of the count.

A run that needed to borrow a model also carries `candidate_check`
(`stages.classify.candidate_check` in a Process result):
`{"model": name or null, "examined": n, "kept": k, "unread": u, "problem":
reason or null, "summary": the step's line}`. `problem` is set when nothing
was borrowed or the borrowed model failed to load.

Browse can show these photos at any time, not only after a run: the filter
**Only a person or vehicle region** has the same two values. Keeping or
rejecting a region takes its photo out of the filter.

## Where it shows

- The classify step's summary counts the regions kept in that run
  ("3 person/vehicle regions kept as subjects").
- The lightbox Subjects panel and the Processing steps panel say when a subject is
  a region the detector labeled person or vehicle, and whether the classifier
  or you kept it. Its detector percentage is the detector's confidence in that
  label, not in "animal".
- The Process plan counts regions not yet examined under the selected model
  and species list as classify work, so "Already classified" means none are
  waiting.
- A run that borrows a model has its own step, "Check person/vehicle regions
  with BioCLIP-2", between detection and the first classifier. Its summary
  counts the work ("BioCLIP-2 examined 12 person/vehicle regions, kept 3 as
  subjects"), or says "No person or vehicle regions to check". The step is
  listed only when a BioCLIP model is installed.
- The Process plan says when the run will load that model: "Will load
  BioCLIP-2 first to check 12 photos where the detector found only a person
  or vehicle". While detection still has photos to read, the plan cannot count
  them and says "Will load BioCLIP-2 if detection finds a photo with only a
  person or vehicle". It says neither when no region is waiting. The plan's
  `detail.candidate_check` is `{"model", "photos", "after_detection"}`.

A kept region can be rejected like any other with **Not an animal**.

A kept region stays a subject when the library's detector confidence is
raised above the detector's score for it. The classifier or you said it holds an animal, and that does
not depend on how sure the detector was. Its detector percentage is still
shown as the detector reported it.

## More than one model

Each embedding model examines a region itself, once per species list, and a
region is kept as soon as one of them recognizes an animal in it. A model that
runs later in the same job classifies the kept region like any other animal
region; a model that already ran in that job classifies it on the next run, and the
run finishes with a note naming the models it still needs.
The Process plan reflects this: a region no embedding model has settled yet
counts as pending for every selected model, and a kept region that an earlier
model has not classified shows as an ordinary pending target. In a run of
timm classifiers alone the borrowed model is the one examiner: a region it has
not settled counts as pending for each selected classifier.

## Storage

`subject_candidates` holds one row per check, keyed by region, classifier
model and label set: the detector's own category, the best species and its
score, what it was compared with and that score (the best background prompt,
or with no species list the best label that is not a land vertebrate), and
whether that check kept the region. A reviewer's **This is an animal** is one more row, under the
name `reviewer` in place of a classifier model and label set, with no scores.
A region is kept when any of its checks kept it. Its
`detections.category` is then `animal` and its `detections.kept_subject` is 1
(0 while the reviewer's **Not an animal** stands on the region),
which every read of retained regions accepts in place of the confidence
floor (`vireo/retained_regions.py`). Changing the species list or the model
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
