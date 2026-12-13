# Burst ranking against a reviewer's picks

Investigation of how well Vireo's burst ranking agrees with picks made by comparing frames at 1:1, and of four ideas for closing the gap. Measured December 9, 2026. None of the four ideas improved the ranking, so no code changed. The catalog and the original photos were read only; settings were tested on a scratch copy of the catalog.

## The test set

One processed folder of 5,182 Nikon NEF files (5408 × 3608), reviewed burst by burst by comparing frames at 1:1 through the burst evidence API (`docs/headless-api.md`), as the `vireo-adjudicate-bursts` skill does. The review recorded 47 picks and 158 rejects in 31 bursts, each with a written reason.

The picks are one reviewer's decisions on one folder. They include second picks: in several bursts the reviewer kept two frames because they show different poses.

Rankings came from `build_evidence_pack` with the workspace's settings (`detail` focus basis, eye detection off). Measures that need full resolution read the full-size JPEG embedded in each NEF (5392 × 3592).

## How the current ranking does

| Question | Result |
| --- | ---: |
| Picks in Vireo's top 3 of their burst | 22 of 47 |
| Picks in Vireo's top 6 | 37 of 47 |
| Bursts whose best-ranked pick is rank 1 | 11 of 31 |
| Bursts whose best-ranked pick is in the top 3 | 20 of 31 |
| Bursts whose best-ranked pick is in the top 6 | 29 of 31 |
| Picks ranked in the bottom half of their burst | 8 of 47 |

Six of the eight picks in the bottom half are second picks chosen for a different pose. The ranking works as a shortlist: a reviewer who looks at the top 6 sees the best pick in all but two bursts.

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

Within a burst the score orders frames sensibly. In the burst below, the 12 lowest scores (top two rows) are all tail-up or rear views and the 12 highest are all profiles. The two faceless rank 1 frames score near the bottom of their bursts: photo 8048 is 131 of 134 and photo 8134 is 81 of 87.

![The 12 lowest and 12 highest face scores in one burst](burst-ranking-face-prompt-scores.jpg)

It still could not be turned into a ranking rule:

* The scale moves with the bird. A burst's median score ranges from -0.016 to +0.046. In one burst 87 of 91 frames, both of its picks included, score below the hidden-head frame 8134.
* A fixed cutoff therefore does little. The only cutoff that demotes none of the 47 picks (-0.02) removes the rear views of one burst and nothing else.
* A per-burst split into two clusters separates the hidden-head frames in the two bursts that have them (separation 5.9 and 3.1 pooled standard deviations). The other seven bursts split just as cleanly (2.9 to 4.2), including one where all 24 frames inspected show the face and the split sets aside 32 of 88, so the split cannot decide when to apply.
* Picks rank at chance on this score (median rank fraction 0.58), which is expected: most frames of most bursts show the face.

One variant is a lead and not a result. Moving the lowest 10% of each burst's face scores to the end of the ranking demoted none of the 16 picks, replaced both faceless rank 1 frames (one with a pick), and raised picks in the top 3 from 4 to 5. It rests on two bursts, the 10% was chosen after seeing them, and it does not hold when the score takes the maximum over prompts in place of the mean. It also demotes a tenth of every burst whether or not any frame hides the face.

## What a fix would need

* A signal for "the face is visible" that is comparable across species, so one threshold works. The keypoint model does not provide it, and BioCLIP's text side, trained on species names, provides it only within a burst. A general-purpose image-text model or a bird head detector are the untested candidates; either adds a model to ship.
* A second reviewed folder before any rule is adopted. Every number here comes from one folder, and the 10% variant above was tuned on two bursts of it.
* Realistic expectations. Most low-ranked picks are second picks chosen for pose, and the top 6 already holds the best pick in 29 of 31 bursts.
