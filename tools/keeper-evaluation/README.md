# Evaluating evidence for automatic wildlife keepers

This developer tool prepares native selected-region evidence, collects independent
photographer judgments, fits an experimental two-gate candidate, and evaluates a
frozen candidate on held-out encounters. It never opens the application database
for writing or changes photo decisions, sidecars, originals, or app settings.

**There is no approved absolute keeper classifier in this package.** Feature
measurements, fitted coefficients and a favorable offline report are different
things. Reports do not enable runtime keeps. The application continues to route
unvalidated winners to review; cached or client-supplied approval fields cannot
change that. Once a real producer meets its declared validation requirements,
a separate integration must verify the reviewed artifact and current source,
region, recipe and model provenance before enabling that producer. This tool is
concrete preparation for that work, not completion of issue #2244.

## Target and judgments

Judge two narrow properties of the **selected region**: whether identifiable
animal structure is present, and whether obvious severe defocus destroys usable
subject detail. This is not an aesthetic score, a species-confidence score or a
relative ranking. An animal elsewhere in the frame does not validate a debris
crop. A photograph can have a correct animal region but unusable detail.

The default protocol is one independent photographer, blind to filenames, flags,
model scores and neighboring frames. Its identity, protocol, reason, inspection
attestations, revisions and timestamps are recorded. An optional second reviewer
can judge separately; disagreement becomes uncertain rather than being voted
away. Assistant suggestions are recorded separately and are never converted to
human ground truth. A named reviewer is provenance supplied by the operator,
not cryptographic proof of an independent person.

Use `uncertain` for ambiguous animal structure, tiny or occluded regions,
borderline detail or missing evidence. `not_applicable` is allowed for focus only
when the region has no animal. Existing flags, species tags and imported review
notes are not target labels. The review server displays full-frame context,
the selected rectangle, an unresized source-raster link, and the region at native
pixels. Inspect the crop at browser zoom 100%; scroll when necessary.

## Install and curate

Install separately from the application:

```sh
pip install -e tools/keeper-evaluation
vireo-evaluate-keepers curate --db /path/to/vireo.db \
  --selection /scratch/selection.json --output /scratch/native-region-review
vireo-evaluate-keepers status --bundle /scratch/native-region-review
```

A selection declares `label_definition`, optional `review_protocol` and
`sampling_notes`, and an explicit `samples` list. Each sample contains
`photo_id`, `detection_id`, `group_id`, `session_id`, `partition`, and optionally
a random 12-hex-digit `sample_id` and a `lineage_id` shared by derivatives.
Include `source_sha256` to require that the copied bytes match an expected
original. List boxes for a photo consecutively to share one unmarked raster.
Each box retains its own native crop and marked context.
Partitions are `development`, `holdout` and `diagnostic`. Keep the already-seen
reported failures and their controls diagnostic; do not tune on them and then
call them unseen validation data. Related scenes and near duplicates must be
grouped conservatively; the operator must audit these group declarations. Each
source hash and derivative lineage must map to one encounter group as well as
one partition; repeated copies cannot manufacture independent trials.

The curator uses SQLite `mode=ro` and `query_only`, copies each selected original
to scratch, hashes the copied bytes, and extracts an upright RGB raster. Camera
model is read from the copied original's metadata, with the catalog value kept
separately for comparison. A RAW source uses its embedded JPEG **without a
silent demosaic or working-copy fallback**. This is a native embedded-JPEG
raster, not newly demosaiced sensor detail. Raster originals use the app's
upright transform, 16-bit PNG/sample scaling and ICC-to-sRGB conversion before
RGB conversion. Unsupported ICC transforms are refused, rather than claiming
parity with the app's fallback. RAW embedded JPEGs follow the app's separate
helper: upright RGB conversion without raster-style ICC transformation.
New bundles freeze `upright-rgb-app-color-raster-or-embedded-jpeg-v2` so older
raster evidence cannot silently claim the corrected transforms. Raster dimensions, selected box,
rounded pixel rectangle, detector provenance, exact decode recipe and asset
hashes are frozen.

New bundles use `native-evidence-normalized-box-v2`. The tool applies the stored
upright normalized box to the native raster, rounding left/top down and
right/bottom up. Vireo now measures subjects on a 1024px aligned proxy.
For RAW files, it can demosaic a frame even when the embedded JPEG covers
1024px. The camera preview may differ in framing and pixels from that proxy.
Judge what the evidence crop shows. It cannot establish which pixels the
detector saw or reproduce the app's mask and measurements.

A new frozen profile also hashes the proxy implementation in `masking.py`.
Fitting and freezing still reject embedded previews shorter than 1024px on
the long edge and aspect mismatches beyond the geometry guard. The tool
does not infer a detector-to-preview transform. Older bundles with a
JPEG-first target or no explicit target retain the historical description,
source file list, pixels, hashes and judgments.
Legacy raster bundles lack proven color/depth parity and are refused for
fitting/freezing until supported originals are curated again as new evidence. The first 18 native previews cover the app's request.
Full-size source/region PNGs are not resampled; only the
context JPEG is reduced. Generated evidence carries no EXIF/GPS metadata.

Source extensions must match the application's explicit RAW/raster allowlists;
there is no generic Pillow-readable fallback. Unsupported formats such as NRW
or GIF are rejected before source copying/decoding and cannot become valid
through legacy frozen manifest claims. Format parity is checked against the
actual app constants without importing live app code. Missing originals fail explicitly. Output must be a new directory outside the
catalog and selected source directories. The bundle is private local evidence:
it contains source paths and original imagery and should not be committed.

## Review and extract candidate features

```sh
vireo-evaluate-keepers review --bundle /scratch/native-region-review \
  --reviewer 'Independent photographer' --partition development --port 8097
```

Open `http://127.0.0.1:8097`. Judgments go only to the bundle's `reviews/`
directory. Other reviewers' answers and partition names are absent from the
judging page. Reopen the same queue with the same reviewer name to resume
at the first unanswered region. Held-out review requires an already frozen candidate profile and
committed exact predictions generated before those judgments can be collected.

### Quickly check a subset of animal detections

For a fast second opinion, save the desired development sample IDs as a JSON array
in review order. Each ID must be unique and belong to this bundle. Keep this
queue and the resulting answers with the private evidence.

```sh
vireo-evaluate-keepers spot-check --bundle /scratch/native-region-review \
  --reviewer 'Photographer' --queue /scratch/queue.json
```

Open `http://127.0.0.1:8098`. Use the buttons or press **1** for Yes, **2** for No
or **3** for Unsure on the top row or numeric keypad. The **Y**, **N** and **U**
keys also work. If you see an animal, press **1** once. The same crop stays
visible so you can judge its detail. Press **1** again for sufficient detail,
**2** for severe blur or **3** if unsure. Choosing No or Unsure for animal
presence skips the detail question. A completed answer saves automatically and advances to the next
unanswered crop. Use Previous to correct a mistake, Skip to come back later,
and Space to switch between the fitted crop and native pixels. Click the
full photo to enlarge it. Reopen with the same reviewer name to resume.

The highlighted **Press 1, 2 or 3** field keeps answer keys available when
a browser extension such as Vimium uses the same shortcuts. Escape releases
the field. Click **Answer keys** above the crop to focus it again.

Quick answers and their revision history live in `spot-checks/` as JSON bound
to the frozen manifest and reviewer. A skipped detail question has a null
answer. The quick check collects no inspection confirmations or written
reasons. It stays separate from formal reviews, training data and benchmark
reports. Use the full review for independent evaluation.

### Compare animal detections before choosing a subject

For a development experiment, include multiple localized MegaDetector boxes per
photo. Keep weak alternatives and boxes labeled person or vehicle. Include
ordinary winners, blurry or distant animals, non-birds, and backgrounds beside
a real subject. Use one row per distinct pixel rectangle. If the detector gave
identical pixels multiple labels, retain the strongest animal detection for the
baseline when present. Put previously inspected failures in `diagnostic`. Keep
new validation outings separate. Reserve judgment of every box for the blind
reviewer. The saved detector label and confidence are hidden during review.

Use a local BioCLIP 2.5 ViT-H/14 export with the full 867,455-label Tree of
Life table. The experiment runs on the CPU, downloads nothing, and records
model, extractor, manifest and region hashes. The default limit is 40
development and diagnostic regions combined. Set an explicit upper bound for
larger pilots. The example allows up to 500.

```sh
vireo-evaluate-keepers animal-predict --bundle /scratch/native-region-review \
  --model-directory /path/to/bioclip-2.5-vith14 --limit 500 \
  --output /scratch/animal-predictions.json
vireo-evaluate-keepers animal-report --bundle /scratch/native-region-review \
  --predictions /scratch/animal-predictions.json
```

Run the report again as judgments arrive. It checks prediction coverage and
pixel identity, then reports development and diagnostic results separately.
Neither command scores held-out regions or changes the app. The report uses
the bundle’s human review protocol. A missing review stays `unreviewed` and
disagreement stays `uncertain`. Both count separately from known errors.

The experiment compares the center square with the entire rectangle padded
to a square. Both views contain only pixels from the selected box plus any
padding. Each applies Vireo’s existing Tree of Life rule for recovering animals
misclassified as people or vehicles. The best match must be a bird, nonhuman
mammal, amphibian or reptile with cosine similarity at least 0.58 and a lead of
at least 0.13 over the strongest competing kind. Fish and invertebrates are
outside this rule. A reviewer should still mark a visible fish or insect as an
animal so the report counts missed coverage.

Read the results at two levels.

- `region_results` shows how many animal regions were supported, how many
  non-animal regions slipped through, and how many distinct encounter groups
  had each result. The two views of a box count as one region.
- `photo_results` and `from_detector_to_proposal` compare subject choices
  within the submitted boxes. The detector baseline picks the strongest
  animal-labeled box. Old bundles missing detector metadata report an
  unavailable baseline. The `center` and `padded` policies use one view.
  The `either` policy prefers two supporting views over one. The `both`
  policy requires both. Ties and absent support leave the choice open.
  Look for both recovered animals and losses to wrong boxes or abstention.

This comparison measures animal presence among supplied boxes. It cannot say
which of two animals a photographer intended, find an animal the detector
missed entirely, establish absolute focus, or authorize a Keep or Reject.
Native evidence pixels can differ from the app’s aligned proxy. Verify that
rendition and evaluate new, held-out encounters before changing runtime behavior.

### Check whether a box fits one visible animal

A recognizable eye may be enough to identify a bird. A tight box around that
eye can still cut off most of the bird, and a box around the whole pond may
contain several birds. Measure framing separately from animal presence and
focus with a development-only comparison.

On each unmarked, upright `source.png`, draw one tight rectangle per visible
animal before inspecting proposals or scores. Include visible tails and feet.
Do not guess where hidden parts would be. Record integer pixel coordinates as
`[left, top, right, bottom]`, excluding the right and bottom edges. Use the
original dimensions even if you drew the rectangles on a scaled image. Save
the following structure outside the bundle, substituting the manifest digest
and any one development sample ID from each photo.

```json
{
  "schema": "vireo-animal-references-v1",
  "manifest_sha256": "<manifest_sha256 from manifest.json>",
  "reference_kind": "assistant",
  "photos": [
    {"sample_id": "000000000001", "boxes": [[25, 40, 175, 210], [220, 64, 380, 190]]},
    {"sample_id": "000000000002", "boxes": []},
    {"sample_id": "000000000003", "boxes": null}
  ]
}
```

Keep `assistant` and `human` references in separate files. An empty list means
no visible animal, `null` means uncertain, and an omitted photo stays unreviewed.
Every submitted box on the same photo is measured against the same references.
Diagnostic and held-out photos are excluded.

```sh
vireo-evaluate-keepers animal-coverage --bundle /scratch/native-region-review \
  --predictions /scratch/animal-predictions.json --references /scratch/visible-animals.json
```

The conditional rule starts with the strongest animal detection. It switches
only if neither BioCLIP view supports that detection and the `either` policy
finds a unique alternative. It preserves ties or missing detector choices as
unresolved. To test a stricter rule, add `--max-detector-confidence 0.4` to
protect detector choices above 0.4. The default is 1.0. Choose this limit
before evaluating new photos. The selection step never reads the rectangles
drawn by a reviewer.

- **Coverage** is the fraction of the animal's rectangle inside the proposal.
  **Tightness** is the fraction of the proposal inside that rectangle. These
  are rectangle areas, so they can include background between body parts.
- A match needs at least half of the smaller rectangle in common. A single
  match with coverage below 90% is `partial`. Tightness below 50% is `loose`.
  Both can be true. Smaller overlaps are `incidental`.
- Several matches give `multiple`. The report shows the measurements for the
  match with the largest intersection over union but leaves identity open.
  `changed_subject` compares zero-based animal indexes only when both choices
  in a switch have one match. A change can occur even when both boxes fit.
- `selection_counts` includes every development photo. `switch_transitions`
  counts only changed choices, including unreviewed ones. Inspect individual
  `regions` for the raw measurements, especially close to a threshold.

These cutoffs are exploratory. This report neither contributes formal review
labels nor establishes which animal the photographer intended. It cannot
authorize automatic decisions.

### Measure detail and extract training features

An optional bounded extraction pilot uses an **already installed** DINOv2-B
ONNX model directory. It creates one CPU session with at most two threads,
downloads nothing and reads no live configuration:

```sh
vireo-evaluate-keepers extract --bundle /scratch/native-region-review \
  --model-directory /path/to/dinov2-vit-b14 --limit 20 --threads 2 \
  --output /scratch/candidate-features.json
```

The candidate measures non-resampled native luma tiles and a separate 518-pixel
DINOv2 crop embedding. Contrast-normalized derivatives, texture, exposure and
embedding values are **features, not validated focus or animal probabilities**.
The embedding preprocessing resamples for representation extraction; that image
is never substituted for the native focus tiles. Graph, external weights, code,
region bytes, preprocessing and dependency versions are recorded. Existing
feature artifacts keep their complete original source fingerprint. Reuse checks
the unchanged numerical extractor and exact region hashes while revalidating
with the current corpus guards; validator-only changes do not trigger redundant
model inference or rewrite original feature provenance. Controlled
blur tests verify measurement behavior only; they do not establish wildlife
calibration. DINOv2 is a general representation model, so use here is a candidate
design choice requiring evaluation. [Official DINOv2 repository](https://github.com/facebookresearch/dinov2).

Generic quality benchmarks also do not supply these selected-region wildlife
labels. CLIP-IQA evaluates image quality/perception on its benchmarks;
KonIQ++ supplies whole-image quality and degradation annotations, not proof
that Vireo selected a real animal. [CLIP-IQA authors](https://github.com/IceClear/CLIP-IQA),
[KonIQ quality and degradation annotations](https://database.mmsp-kn.de/koniq-image-defects-database.html).

## Fit on development judgments, then freeze

Declare a domain JSON containing exactly `camera_models`, `source_kinds`,
`pixel_recipe` and explanatory `notes`. For example, a Z8 embedded-JPEG study
would declare `NIKON Z 8`, `original_embedded_jpeg`, and
the recipe recorded in its frozen bundle: newly curated evidence uses
`upright-rgb-app-color-raster-or-embedded-jpeg-v2`; the existing RAW-only private
tranche retains `upright-rgb-embedded-jpeg-or-raster-v1`. This is a proposed scope, not evidence
that every condition inside it has been validated. Source IDs cannot be used
as an approval allowlist. A single-shoot study may support a narrowly declared
scope; it cannot silently justify global claims.

```sh
vireo-evaluate-keepers fit --bundle /scratch/native-region-review \
  --features /scratch/candidate-features.json --domain /scratch/domain.json \
  --output /scratch/candidate-model
vireo-evaluate-keepers development-scores --bundle /scratch/native-region-review \
  --features /scratch/candidate-features.json --model-directory /scratch/candidate-model \
  --output /scratch/development-scores.json
```

The experimental animal gate uses equal-encounter DINO class prototypes. The
detail gate fits a regularized linear classifier on native detail features.
This candidate requires positive and negative independent development groups
for **each** gate. Fitting refuses absent labels, uncertain targets and
insufficient class coverage instead of borrowing diagnostic or held-out labels.
Check the actual shortfall before attempting a fit:

```sh
vireo-evaluate-keepers training-readiness --bundle /scratch/native-region-review \
  --features /scratch/candidate-features.json --domain /scratch/domain.json
```

The read-only JSON report counts samples and distinct development encounters
for each animal/detail class using the same eligible rows as fitting. It lists
missing human reviews, uncertain judgments, unavailable detail features and
the number of additional groups needed per class. Assistant judgments, repeated
frames, out-of-domain samples, diagnostics and held-out answers cannot fill a
shortfall. Missing labels mean unknown class coverage: review existing development
cases first, then curate new encounters if the actual classes remain insufficient.
`class_coverage_met` means only that fitting has enough eligible groups; it does
not establish convergence, calibrated accuracy or permission for automatic keeps.
The report writes no model, profile, labels or holdout commitment.

The first seven development cases may not meet the candidate's minimum of two
independent development groups in each class of each gate. After independent
judgments establish the actual shortfall, add new development encounters with
likely animal-invalid regions and/or true-animal severe defocus, plus usable
animal controls as needed. Prior notes may guide sampling but never become
labels. Keep existing held-out encounters and reported diagnostic cases excluded;
freeze a new expanded bundle before collecting its labels and features. Record
this targeted sampling when interpreting coverage; a deliberately enriched set
does not estimate natural deployment prevalence.
The fitted model records the exact `training_features_sha256`; development and
frozen scoring reject a different feature artifact, even if its self-checksum,
model fingerprint and manifest agree. Alternate runtime measurements or changed
embeddings/native detail require a newly fitted candidate and fresh holdout
protocol. It emits uncalibrated scores, not a claim that this approach is accurate.
Inspect development outcomes and select thresholds there; do not inspect
held-out scores or labels to choose the producer, features or thresholds.

```sh
vireo-evaluate-keepers freeze --bundle /scratch/native-region-review \
  --model /scratch/candidate-model --producer-code tools/keeper-evaluation/src/keeper_eval \
  --application-code vireo \
  --focus-min FOCUS_THRESHOLD --animal-min ANIMAL_THRESHOLD \
  --domain /scratch/domain.json \
  --maximum-false-keep-rate ERROR_BUDGET --confidence CONFIDENCE_LEVEL \
  --minimum-positive-groups POSITIVE_GROUP_REQUIREMENT --output /scratch/frozen-profile.json
vireo-evaluate-keepers score --bundle /scratch/native-region-review \
  --features /scratch/candidate-features.json --model-directory /scratch/candidate-model \
  --profile /scratch/frozen-profile.json --output /scratch/heldout-scores.json
vireo-evaluate-keepers review --bundle /scratch/native-region-review \
  --reviewer 'Independent photographer' --partition holdout \
  --profile /scratch/frozen-profile.json --port 8097
```

Threshold placeholders intentionally have no suggested numeric values. The
profile freezes the model/code directories, pixel recipe, development judgments,
thresholds, scope, error budget, confidence and positive coverage requirement before held-out judgments are recorded. It rejects later
threshold selection using that exposed holdout. Changed code, external weights,
regions or development judgments invalidate their bindings. `score` verifies
the frozen model/code, then exclusively commits the exact profile and prediction
digest before held-out review opens. The review server binds each held-out
judgment and revision to that commitment. Evaluation requires the pre-review
commitment; it cannot accept an adapted first predictions file after labels
have already been exposed. Prior exposed/imported holdout labels cannot be
retroactively certified by creating a new commitment.

## Evaluate the held-out candidate

```sh
vireo-evaluate-keepers evaluate --bundle /scratch/native-region-review \
  --profile /scratch/frozen-profile.json --predictions /scratch/heldout-scores.json \
  --output /scratch/evaluation.json
```

The error budget is the probability that an invalid region is accepted in a
known-negative encounter. Its denominator is **known-negative encounters**,
not accepted keepers; it is not a production precision estimate. The report
includes separate animal-validity and severe-defocus gate errors as well as
joint errors. Neighboring frames do not inflate the number of trials. Exact
one-sided Clopper-Pearson upper bounds use the declared confidence level.
[Scientific computing implementation](https://docs.scipy.org/doc/scipy/reference/generated/scipy.stats.binomtest.html).

Each gate needs its own known-negative coverage; no defocus negatives means
focus remains unvalidated even if the animal gate is perfect. Accepted uncertain
cases prevent meeting the requirement. Minimum positive accepted groups prevent
an always-abstain candidate from appearing useful. Out-of-domain inputs must
abstain. Missing/nonfinite predictions cannot become measured zeroes. The same
holdout is locked against subsequent producer selection and exact prediction
changes, including availability/abstention changes, **before held-out review
opens**, rather than waiting for the first evaluation.
An identical rerun is permitted; a changed prediction digest needs fresh held-out
encounters. Out-of-domain held-out abstentions are reported separately and
contribute neither joint nor per-gate validation trials, positive coverage,
judgment requirements nor in-domain strata. Statistical bounds
assume correctly declared independent groups and accurate labels; report their
sampling and domain limits, not just a pooled number.

The error budget, confidence and positive coverage requirement must be chosen
explicitly when freezing, before held-out review; evaluation has no override options.
Changing these criteria changes the profile and cannot reuse an exposed holdout. Zero observed mistakes is not zero
risk: even six independent negative encounters with no errors have a roughly
39.3% upper bound at 95% confidence. The first tranche has no labels, so there
are **no observed validation error rates yet**. A favorable offline report still
requires evidence review and a trusted, versioned runtime producer with current
source/subject binding, abstention and explicit-decision preservation. Nothing
in this developer package constitutes that runtime authorization.

Run its tests with `python -m pytest tools/keeper-evaluation/tests -q`.

Public annotation candidates and a bounded follow-on plan are assessed in
[Public labels for wildlife keeper evidence](public-evidence-options.md).

## Run a development experiment with model reviews

An assistant can record judgments with `review --reviewer-kind assistant --reviewer MODEL_NAME`.
Run the offline baseline directly on those reviews, including a single model's reviews:

```sh
vireo-evaluate-keepers model-experiment \
  --input /scratch/first-bundle /scratch/first-features.json \
  --input /scratch/second-bundle /scratch/second-features.json > experiment.json
```

For each development crop the baseline predicts animal presence from the nearest normalized
DINO embedding and detail from the nearest log-transformed native detail vector, using
Euclidean distance. Training excludes the crop's encounter. Use consistent encounter IDs
across bundles and audit related scenes before interpreting results. Predictions abstain
when either training class is missing, measurements are unavailable, or nearest neighbors
tie across classes. Each gate uses the available assistants' unanimous definite judgment
as its reference. Detail also requires agreement on animal presence. The report lists the
contributing reviewers, missing references, abstentions and per-crop predictions.
Agreement measures how closely this baseline reproduces model judgments on development
examples. The command writes its report to stdout and does not produce a runtime classifier.
