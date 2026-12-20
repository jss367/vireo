# Classifier flips inside one burst

Encounter grouping no longer cuts a burst where the classifier changes its
mind about one bird. A confident species change between two frames is ignored
when all of these hold:

- the frames are at most 0.5 seconds apart (`flip_continuity_max_gap`),
- both frames have a detected subject,
- their primary detection boxes overlap with intersection-over-union of at
  least 0.5 (`flip_continuity_min_iou`), and
- their subject and scene embeddings, where both frames have them, have
  cosine similarity of at least 0.8 (`flip_continuity_min_similarity`), and
- each frame's species comes from one classifier model. When two or more
  models agree on either frame's species, that agreement is independent
  evidence of a different animal and the cut stays, as in the isolated-flip
  repair. Agreement is counted from every model's leading species
  (`top_species_by_model`), not the top-K list, which can hide a second
  model. Every photo in the evaluation below was classified by BioCLIP-2.5
  alone, so this condition changes none of its results.

A change this fast in the same part of the picture often means the classifier
disagrees with itself. Different single-species confirmations veto this
exception. Matching confirmations and thumbnail evidence can also support
a short pause or weak detection, as described below. Every grouping pass uses
the same test: pass 1 keeps the pair whatever its score, so the species
mismatch in that score cannot add up to a soft cut, and pass 2 and the singleton bridge no
longer refuse a merge because of it. The encounter label is still the
confidence-weighted vote over all its frames. The trace records the pair as
`kept_species_flip` with both predictions in `species_flip`, and Pipeline
Review shows it as "kept · same subject, classifiers disagree on species".
Setting `flip_continuity_max_gap` to 0 restores the previous cut.

The grouping fingerprint includes the new settings, so existing results show
as outdated and the next regroup applies the rule. No model rerun is needed.

## Why

On December 8, 2026 one Palm Tanager sat on one bottlebrush perch for 20
seconds of continuous shooting. Grouping split it into 22 encounters. BioCLIP
named the wet bird Palm Tanager, Golden-chevroned Tanager or Olive-green
Tanager in alternating frames 0.05 seconds apart, each at 0.80 or higher, and
each change cut the sequence. The isolated-flip repair in
`encounter_continuity.py` covers one odd frame between two anchors at 0.95 or
higher, and these flips alternate. With the original rule, the
sequence still had 14 encounters. Most remaining cuts involved missed
detections. The thumbnail evaluation below separates those from two
further classifier disagreements.

## Evaluation (December 9, 2026)

The tool is `encounter_eval.burst_continuity` in `tools/encounter-evaluation`.
The established 71,000-photo evaluation library was not on the machine used,
so this run used the catalog that was: three labeled capture days.

| Partition | Day | Photos | Reference labels |
| --- | --- | ---: | ---: |
| Training | 2026-12-08 (Brazil) | 1,795 | 1,600 |
| Development | 2026-06-21 (Washington) | 1,711 | 401 |
| Test | 2026-12-06 (Brazil) | 5,182 | 917 |

Labels whose provenance method is `adjacent_frames` (2,777 photos) were
dropped from the reference answers: a reviewer assigned them because the frame
continued a sequence, which is the judgment being tested. The Brazil labels
were made in agent review sessions (`direct_visual` provenance, or none
recorded); the June 21 labels have no recorded source. The common-name labels
were mapped to taxa through the label lists' identities, because this catalog's
taxa table is empty.

Four candidates (gap 0.5 or 1.0 seconds, overlap 0.5 or 0.7) were compared
with the unchanged baseline on training and development. All four were
eligible under `label_scoring.eligible` and tied on the objective; the
predeclared tie rule chose the first, 0.5 seconds and 0.5 overlap. The
selection was frozen before the test day was loaded. The training day is the
one that motivated the rule, so only the test result is independent.

| Partition | Encounters | Recovered labels | Short same-label splits | Short differing-label joins |
| --- | --- | --- | --- | --- |
| Training | 99 → 92 | 1,459 → 1,459 of 1,600 | 26 → 26 of 1,498 | none present |
| Development | 104 → 95 | 316 → 316 of 401 | 9 → 8 of 386 | none present |
| Test | 167 → 162 | 10 → 10 of 917 | 10 → 10 of 864 | none present |

Scored with all labels, including the adjacent-frame ones (a diagnostic only,
since those labels are not independent of continuity), short same-label splits
fall from 52 to 45 on training and from 63 to 58 on test, and recovered labels
rise from 1,555 to 1,569 and from 2,326 to 2,327. The two differing-label
short pairs on the test day stay separate.

Only 10 of the 917 test labels are recovered because most of those photos
have no confident classifier result, so their encounters abstain. Recovery
there measures little.

## What the rule joined

The evaluation listed every pair the rule kept on training and development.
On December 8, all seven were Palm Tanager frames of the bottlebrush bird. On
June 21, nine pairs had no labels. Two were checked in the embedded full-size
previews: Mallard against Muskrat (DSC_4266 and DSC_4267, 0.05 seconds apart)
is one female Mallard, and Olive-sided Flycatcher against White-throated Swift
(DSC_3133 and DSC_3134) is one perched bird on the same branch. The other seven were
not inspected.

## Limits

No partition contains two differently labeled photos within three seconds that
the rule could have joined, so this data cannot measure a wrong join. The
evidence for safety is the physical argument and the inspected pairs. Before
treating the rule as validated, run it on the established library's training
and development days through `continuity_followup`, and look at every pair it
keeps there.

## Using thumbnails when the detector misses a frame

Identify birds can group a frame with a missed detection by comparing the
scene in adjacent photos. The scanner often cannot compute a perceptual
hash directly from a RAW file, and Identify birds skips scene embeddings.

Process now fills missing full-frame perceptual hashes from generated or
cached thumbnails, including on collection runs. It skips edited, blank and
stand-in thumbnails, preserves existing hashes, and reads no additional RAW
pixels. The next Process run supplies the missing evidence. Regroup alone
can use hashes already in the catalog. The existing visual neighbor test
prefers scene embeddings and otherwise allows up to 19 differing bits in
the 64-bit hash within two seconds by default. Different single-species
confirmations veto a visual match.

When a classifier changes its prediction, two photos with exactly one
matching confirmed species can also stay together across a pause of up to
one second (`confirmed_flip_max_gap`) or a weak detection supported by its
neighbors. Both frames must be in the same folder, at least one must have
a strong detection, and the full-frame hashes must differ in at most four
bits (`confirmed_flip_hash_distance`). The box overlap, embedding and
multiple-model checks above still apply. Disabling flip continuity also
disables this exception. Neither rule changes a photo's identification.

### Replay on December 19, 2026

Replaying the 140 photos from the minute containing the Palm Tanager burst
on a catalog copy produced 14 encounters before adding thumbnail hashes.
With 400-pixel thumbnails and the confirmations withheld from grouping,
three encounters remained. The two remaining boundaries were a 0.75-second
pause and a frame with a weak detection. Both pairs had overlapping boxes,
one matching confirmed identity and two differing hash bits. Including
the saved confirmations produced one encounter.

Three pairs with different confirmed species from the same workspace stayed
separate. All were more than two seconds apart. Synthetic tests cover faster
switches, conflicting identifications and missing evidence. This replay
checks a known case. It cannot estimate how often the rule joins different
animals in a new library.
