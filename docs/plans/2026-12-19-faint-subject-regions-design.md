# Keep a faint detector region when a classifier recognizes the animal in it

Date: 2026-12-19. Status: proposed, nothing built.

## Problem

Vireo measures a photo on its primary subject: the strongest region the
detector found at or above the workspace's confidence floor (0.20 by default).
Two things go wrong when the animal's own region is below that floor.

1. **The photo has no subject.** No region is retained, so the photo is named
   from the whole frame and gets no mask and no quality score. It cannot be
   ranked in a burst or compete in Highlights.
2. **The photo is measured on the wrong thing.** Another region (a leaf, a
   patch of water, a fence rail) is above the floor, becomes the primary
   subject, and the photo is ranked on that region's sharpness.

The Brazil import (workspace 28, 18,980 photos, classified with iNat21) shows
both.

| Strongest animal region | Photos |
| --- | --- |
| 0.20 or higher (retained) | 16,394 |
| 0.10 to 0.20 | 637 |
| 0.03 to 0.10 | 922 |
| under 0.03 | 555 |
| no animal region at all | 472 |

So 2,586 photos have no subject. Among the 4,685 photos that now carry a
species label, 47 are measured on the wrong thing: 28 Bananaquit frames on a
dark leaf, 10 caiman frames on water or grass, 6 thrush frames on a bud, 2
toucan frames on the bird's foot, and 1 hummingbird frame on a rail.

### What exists today and why it does not cover this

- **Weak detection rescue** (`weak_detections.py`) lowers the floor to 0.12
  for a run of weak frames between two strong frames of the same burst whose
  species agree. It does nothing for an isolated frame or a burst that is weak
  throughout. Its lowered floor lives in memory during the run, and the
  pipeline stages honor it; the roughly 80 catalog reads that apply the floor
  do not.
- **Tiled and focus-area detection** (`detector.py`) reruns the detector on
  crops when no region reaches 0.50. It already ran on these photos.
- **The person/vehicle check** (`classify_job/candidate_subjects.py`) keeps a
  region the detector called a person or vehicle when a classifier recognizes
  an animal in it. It looks only at regions above the floor.

## Evidence

All measurements are read-only passes over the live catalog on 2026-12-18 and
2026-12-19.

**A classifier can vouch for a faint region.** iNat21 was run on the strongest
faint region (0.10 to 0.20) of the 637 photos above. The rule "the top name is
a bird, mammal, reptile or amphibian with softmax 0.5 or higher" keeps 265. Of
60 kept regions viewed, 56 to 59 held an animal and none was clearly wrong.
Softmax 0.2 to 0.5 would add 108 at about 75% right, and below 0.2 half are
junk. A top name that is not a vertebrate was almost always a leaf or bark.

**A class mismatch alone proves nothing.** "The primary region's top name is a
different class than the photo's label" is true of all 47 Brazil photos, and
all 47 are wrong subjects. Outside Brazil it is true of 183 photos, and none
checked was a wrong subject a rule could fix. Of the 109 with a working copy,
108 came from BioCLIP's top guess, and iNat21 reads the same region as the
labeled class in 81. The 16 that iNat21 also reads as another class are 12
Black Phoebe photos labeled "California ground squirrel" (a mislabel) and 4
frames of a diving merganser read as a mammal. Leaving every mismatch unranked
would drop correct photos, so this design never does that.

**The label can pick the right region, when one exists.** iNat21 was run on
every animal region at 0.03 or higher on the 47 photos. The rule "the primary
region is not the label's class on this classifier, and another region is, at
0.5 or higher" picks a region on or touching the labeled animal in 30 of the
47. The same rule changes 3 photos in the rest of the catalog. Every Brazil
pick is below the floor (median detector confidence 0.06). About 18 picks are
clean boxes. The other 12 are a part of the animal: a caiman's foot, or the
flower beside the Bananaquit's head. On the 9 photos with more than one
matching region, neither "highest softmax" nor "largest box" picks the whole
animal every time.

**Lifting shadows before detection does not fix it.** The frames are dark
(median luma 54 of 255). Rerunning the detector on a brightened frame gives
the toucan and the thrush a good box (about 8 of the 47 photos), but the
Bananaquit burst still boxes the leaf and the caiman burst still boxes grass.

## Proposal

Four parts, each its own pull request, in this order.

### Part 1: One definition of a retained region

Today "retained" is the literal
`detector_confidence >= ? AND subject_verdict IS NULL`, repeated about 80
times across the repositories. Any way of keeping a region below the floor has
to reach every one of them, or pages will disagree about whether a photo has a
subject.

Part 1 moves that predicate into one builder in `vireo/repositories/` that
every site calls, and adds a ratchet test that fails on a new literal copy. It
changes no behavior. It is mechanical, and it is the part most likely to
collide with other open pull requests, so it should merge quickly.

### Part 2: Ask a classifier about the faint region of a photo with no subject

During classification, for each photo with no retained animal region, Vireo
classifies its strongest faint animal region (0.10 to 0.20) once per
classifier and label set. A region the classifier recognizes is kept:

- The check is stored in `subject_candidates`, like a person/vehicle check:
  the classifier, the name it gave, the score, and whether the region was
  kept. A region is asked about once, not on every run.
- A kept region gets `detections.kept_faint = 1`, and the one retained-region
  definition from Part 1 becomes
  `(detector_confidence >= floor OR kept_faint = 1) AND subject_verdict IS NULL`.
  Every reader then sees the region: the mask stage segments it, quality is
  measured on it, Highlights ranks the photo.
- The detector's own confidence is never changed. A reviewer can reject a kept
  region like any other (`reject_region`), and Undo restores it.

The vouch rule depends on the classifier.

- **iNat21 (softmax):** the top name is a vertebrate at 0.5 or higher. This is
  the measured rule.
- **BioCLIP (cosine):** the rule the person/vehicle check already uses
  (`background_match.is_recognized_animal`). It has not been measured on faint
  regions. Part 2 measures it on USA2026 before turning it on. Until then a
  BioCLIP-only run checks nothing and says so.

Expected effect on Brazil: about 265 of the 2,586 photos gain a subject.

### Part 3: Let the species label choose the region

For a photo that carries a species label, when the classifier that read the
primary region puts it in a different class than the label, Vireo classifies
the photo's faint animal regions (0.03 or higher, the strongest 10) with that
same classifier. A region it reads as the label's class at 0.5 or higher is
kept, with the label it matched recorded on the check. Among several, a region
whose top name is the labeled species wins, then the higher score.

The primary-subject order (`repositories/subject_order.py`) gains one term,
"Matches your species label", directly below "Your choice". The keep counts
only while the photo still carries that label.

When no region matches, nothing changes. The photo keeps its current subject,
because the mismatch may be the classifier's error and not the subject's.

Expected effect: 30 of the 47 Brazil photos move to the labeled animal, and 3
photos elsewhere. About 12 of the 30 land on a part of the animal. The
fragment-mask check already leaves a frame unranked when its mask is far
smaller than its burst neighbors', which covers some of those. Part 3 should
also try prompting the mask with the union of the matching regions and keep
that only if it measures better on these 30.

This runs in a Process run, so it takes effect the next time Process runs on
photos that were labeled after their first run.

### Part 4: List label and region disagreements in the Subject Evidence audit

The Audit page's Subject Evidence tab gains one list: labeled photos whose
measured region every classifier reads as a different class than the label. It
changes no ranking. It would have surfaced the 12 mislabeled phoebe photos and
the 17 Brazil photos Part 3 cannot fix, where a reviewer can draw the region
or correct the label.

## What the user sees

- **Process plan:** "Check faint regions: 2,586 photos have no subject region.
  The classifier will look at the strongest faint region on 637 of them." The
  count comes from the same query the stage uses.
- **Run summary:** "265 faint regions kept as subjects, 372 not recognized."
  Part 3 adds "30 labeled photos moved to the region that matches their
  label."
- **Subjects panel and Inspect Pipeline:** a kept region says why it is a
  subject: "Detector confidence 0.14, below the 0.20 floor. Kept because
  iNat21 reads it as Bananaquit (0.92)." A label-led keep says "Kept because
  it matches your label, Bananaquit."
- **Setting:** one switch, on by default, with a workspace override, in the
  same place as weak detection rescue.

## What this does not do

- It does not lower the floor. A faint region no classifier vouches for stays
  out, so the trunk and bark boxes the floor exists to exclude stay excluded.
- It does not keep faint insects or other non-vertebrates. The evidence says
  those names are mostly leaves.
- It does not replace the burst-based weak rescue, which covers frames a
  classifier cannot vouch for but a burst can.
- It does not unrank a photo because its label and region disagree.

## Cost

- **Compute:** Part 2 adds one crop per photo with no subject (637 on Brazil).
  Part 3 adds up to 10 crops for each mismatched labeled photo (667 crops for
  the 47). Both are small next to the 16,394 photos classified normally. Each
  kept region then needs a mask.
- **Schema:** one column on `detections`, a few on `subject_candidates`, both
  added by migration with no derived data deleted. `kept_faint` is an input of
  the stored Highlights ranking, so it joins `HIGHLIGHT_RANKING_INPUTS` with
  its trigger.
- **Size:** Part 1 touches about 15 repository modules with no behavior
  change. Parts 2 and 3 are each about the size of the person/vehicle check.
  Part 4 is small.

## Decisions needed

1. **Build all four parts, or stop after Part 2?** Part 2 is the larger win
   (about 265 photos per trip like Brazil). Part 3 fixes about 30.
2. **How deep should Part 2 look?** 0.10 is the measured band. Going to 0.03
   would reach 922 more Brazil photos but is unmeasured.
3. **Should Part 3 also run right after a label is saved**, as a background
   job like suggested edits, or only in the next Process run? The background
   job loads a classifier and the mask model each time it starts.

## Validation for each part

- **Part 1:** the full suite, plus a check that every page's counts are
  unchanged on a copy of the catalog.
- **Part 2:** rerun the 637-photo measurement through the real stage on a
  catalog copy and view a fresh sample of 60 kept and 60 refused regions.
  Measure the BioCLIP rule on USA2026 the same way before enabling it.
- **Part 3:** the 47 Brazil photos and the 3 others, viewed before and after,
  including their masks.
- **Part 4:** the list must contain the 12 phoebe photos and none of the 81
  photos where iNat21 agrees with the label.
