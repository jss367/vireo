# Burst ranking against a reviewer's picks

**Keep Vireo's subject-detail ranking and review the top six frames at 1:1.** On a second shoot, demoting frames with low BioCLIP face scores pushed one reviewer pick out of the top six and brought none in. A rear view with the face hidden still ranked first.

The December 9, 2026 investigation tested four ways to improve agreement with a reviewer's picks from the December 6 shoot. Only the BioCLIP rule described below was tested again on the December 10 shoot. Both experiments used scratch copies of the catalog and left the original photos and settings unchanged.

## December 6 test set

One processed folder of 5,182 Nikon NEF files (5408 × 3608), reviewed burst by burst by comparing frames at 1:1 through the burst evidence API (`docs/headless-api.md`), as the `vireo-adjudicate-bursts` skill does. The review recorded 47 picks and 158 rejects in 31 bursts, each with a written reason.

The picks are one reviewer's decisions on one folder. They include second picks: in several bursts the reviewer kept two frames because they show different poses.

Rankings came from `build_evidence_pack` with the workspace's settings (`detail` focus basis, eye detection off). Measures that need full resolution read the full-size JPEG embedded in each NEF (5392 × 3592).

## How the current ranking did on December 6

| Question | Result |
| --- | ---: |
| Picks in Vireo's top 3 of their burst | 22 of 47 |
| Picks in Vireo's top 6 | 37 of 47 |
| Bursts whose best-ranked pick is rank 1 | 11 of 31 |
| Bursts whose best-ranked pick is in the top 3 | 20 of 31 |
| Bursts whose best-ranked pick is in the top 6 | 29 of 31 |
| Picks ranked in the bottom half of their burst | 8 of 47 |

Six of the eight picks in the bottom half are second picks chosen for a different pose. A reviewer who checks the top six sees at least one pick in all but two bursts.

Nine bursts have a pick ranked low (685 frames, 16 picks). The experiments below that need every frame of a burst use those nine. In them, 4 of the 16 picks are in Vireo's top 3 and 7 are in its top 6. Those bursts were chosen because the current ranking does badly on them, so a measure that merely matches it there is no worse, and one that beats it there has not been shown to beat it elsewhere.

## Where the ranking goes wrong

The `detail` basis measures gradient energy over the whole subject at a fixed scale (`docs/comparable-quality.md`). Heavily textured plumage scores high whether or not the head is visible, so a frame with no face can rank first.

![Eight subject crops: reviewer picks beside the frame Vireo ranked first in the same burst, with the stored eye position circled](burst-ranking-top-frames.jpg)

Top row, left to right: a pick ranked 128 of 134 (photo 7971); the frame ranked 1 in that group, a fledgling seen from behind with no head visible (8048); the frame ranked 1 of 87 in another burst, head down behind the body with the tail raised (8134); a pick from that burst ranked 81 (8168). Bottom row: a pick ranked 36 of 77 (6320) and that burst's rank 1 (6341); a rank 1 of 26 (6221) and the pick ranked 24 (6206). The red circle is the eye position the eye stage stored.

Two different things are happening:

* In the top row Vireo's first frame shows no face. Photo 7971 and photo 8048 are also different birds (an adult and a fledgling) grouped into one encounter, so the adult's smoother plumage competes with the fledgling's.
* In the bottom row Vireo's first frame shows the face. The reviewer preferred another frame for its pose or exposure. In three more bursts Vireo's top frames are as sharp as the picks at 1:1 and differ only in pose.

A sharpness measure can address the first case at most. Nothing measured here explains the second.

## What was tried

### Turning eye detection on

With `pipeline.eye_detect_enabled` on, the scorer ranks on the eye window when an eye was located (`docs/relative-focus-evidence.md`). No reprocessing was needed: 45 of the 47 picks already had a stored `eye_tenengrad`.

| | Eye detection off | Eye detection on |
| --- | ---: | ---: |
| Picks in the top 3 | 22 of 47 | 5 of 47 |
| Picks in the bottom half | 8 | 22 |
| Median rank of a pick, as a fraction of its burst | 0.067 | 0.462 |

The stored `eye_tenengrad` on its own ranks picks at chance (median rank fraction 0.541). Two causes are visible in the data:

* The window is small. The eye stage measures on a frame resized to 1024 px, a 5.3× reduction for these files, in a window of `eye_window_k` (0.08) times the shorter side of the detection box. The median window was 16 px and 22% of frames sat at the 8 px floor.
* The keypoint is often not on the eye. On a frontal view it lands between the eyes, and on a rear view on the back of the head. On photo 8134 it is on the tail tip with a stored score of 0.71, above the 0.5 gate.

`build_best_batch_response` reads the effective config itself, so testing a setting on a scratch catalog means overriding `db.get_effective_config`; passing a different config to `build_evidence_pack` changes nothing.

### Measuring sharpness in a head-sized window at full resolution

Twenty-seven measures were computed on the embedded full-size JPEG of every frame in the nine bursts: Tenengrad in eye-centered windows of 0.08 to 0.40 of the detection box and of 96 and 192 px, with and without the subject mask, and gradient energy, two fine-to-coarse energy ratios and edge slope per unit contrast in head-sized windows of 0.25 and 0.40 of the box and of 256 px.

The best measure put 3 of the 16 picks in the top 10% of their burst. `subject_detail` alone puts 6 there. The median rank of a pick is better on several window measures (0.34 of the burst at best, against 0.53 for `subject_detail`), but that still leaves the typical pick a third of the way down, and these bursts were selected for `subject_detail` doing badly. This agrees with the earlier head-region result in `docs/comparable-quality.md`, which found a keypoint-boxed head Tenengrad no better than the whole subject.

The SuperAnimal bird model cannot say whether a head is visible. Run again on photo 8134, where the head is hidden, it reports eye 0.83, bill 0.91, chin 0.83 and lower cere 0.97. On photo 8048 the eye scores were 0.42 and 0.41, below the gate, so that frame correctly got no eye. Head landmark scores do not separate visible heads from hidden ones in general.

### Shortlisting one frame per pose

Frames were clustered within each burst by k-means on `dino_subject_embedding`, and the best-ranked frame of each cluster formed the shortlist. At every cluster count tried, the shortlist held fewer picks than Vireo's plain top N of the same size (24 against 37 of 47 at size 6). Splitting a burst into runs of adjacent frames did no better.

### Scoring face visibility with BioCLIP text prompts

BioCLIP 2.5 (`bioclip-2.5-vith14`) is already installed for classification and has a text encoder. Each frame's subject crop (the detection box squared with a 20% margin) was embedded and compared with six prompts for a visible face and seven for a hidden one. The score is the mean similarity to the first set minus the mean similarity to the second.

Visible face: "a photo of a bird facing the camera", "a photo of a bird in profile with its eye visible", "a photo of a bird looking at the camera", "a photo of a bird's face", "a photo of a bird with its head turned toward the camera", "a side view of a bird showing its eye and beak".

Hidden face: "a photo of a bird seen from behind", "a photo of a bird facing away from the camera", "a photo of a bird with its head hidden", "a photo of the back of a bird", "a photo of a bird with its head down and tail up", "a photo of a bird preening with its head tucked into its feathers", "a rear view of a bird".

In the burst below, the 12 lowest scores (top two rows) are all tail-up or rear views and the 12 highest are all profiles. The two faceless rank 1 frames score near the bottom of their bursts: photo 8048 is 131 of 134 and photo 8134 is 81 of 87.

![The 12 lowest and 12 highest face scores in one burst](burst-ranking-face-prompt-scores.jpg)

It still could not be turned into a ranking rule:

* The scale moves with the bird. A burst's median score ranges from -0.016 to +0.046. In one burst 87 of 91 frames, both of its picks included, score below the hidden-head frame 8134.
* A fixed cutoff therefore does little. The only cutoff that demotes none of the 47 picks (-0.02) removes the rear views of one burst and nothing else.
* A per-burst split into two clusters separates the hidden-head frames in the two bursts that have them (separation 5.9 and 3.1 pooled standard deviations). The other seven bursts split just as cleanly (2.9 to 4.2), including one where all 24 frames inspected show the face and the split sets aside 32 of 88, so the split cannot decide when to apply.
* Picks rank at chance on this score (median rank fraction 0.58), which is expected: most frames of most bursts show the face.

In the nine selected bursts, we moved the frames with the lowest 10% of face scores to the end of each ranking. Both frames with hidden faces lost first place. One replacement was a pick. None of the 16 picks moved down, and the number in the top three rose from four to five. We chose 10% after seeing those two failures. Using the maximum similarity across prompts instead of the mean did not reproduce the result.

## Testing the 10% rule on the December 10 shoot

We kept the same 13 prompts, crop, mean similarity calculation and 10% cutoff. The test covered all 25 bursts in a second folder of 993 photos. The prior review of this folder recorded 32 picks across 18 bursts and 138 rejects. Vireo ranked 874 frames, including every pick, using subject detail with eye detection off. Hiding the review flags produced identical rankings.

For each full burst, we moved the lowest-scoring tenth of its ranked frames to the end, rounding the count down and preserving Vireo's order within both groups. The rule selected 78 frames for demotion across 20 bursts. The other five had fewer than ten ranked frames. The 119 unranked photos stayed outside the calculation.

| Measure | Vireo | With the 10% rule |
| --- | ---: | ---: |
| Picks ranked first | 13 of 32 | 12 of 32 |
| Picks in the top three | 17 of 32 | 18 of 32 |
| Picks in the top six | 20 of 32 | 19 of 32 |
| Bursts with at least one pick in the top six | 17 of 18 | 17 of 18 |
| Rejects in the top six | 15 | 12 |

Two picks moved from fourth to third, so both were already on the shortlist. The top six lost one pick and gained none. We inspected all three changes in first place.

* **Mockingbird.** A reviewer pick fell from first to 23rd of 24. The eye and bill were clearly visible in both the pick and its replacement.
* **Raptor in flight.** The reviewer had rejected both frames.
* **Finch.** The replacement showed the face more clearly, but motion blur still obscured detail.

In a separate burst, a finch facing away from the camera stayed first. BioCLIP gave it the sixth-highest face score among 34 frames. The rule demotes frames even when every face is visible and can miss an obvious rear view.

## When to revisit burst ranking

Stop tuning the BioCLIP prompts and cutoff on these two shoots. The second test reduced the number of rejects in the top six, but it failed the goal of removing hidden faces from first place while preserving reviewer picks. The results measure agreement with one review workflow. A near-duplicate can be a good replacement even when the reviewer picked only one of the pair.

Revisit the ranking if a different signal, such as a bird head detector, can distinguish visible and hidden faces across species. Choose the rule in advance, then test it on other reviewed shoots. Inspect every change in first place, count hidden faces that remain first, and check both individual picks retained in the top six and bursts with at least one pick there.
