# Bird identification on wildlife photos

[Published comparisons](https://vireo.photo/benchmarks/#identification) measure how often a suggestion agrees with a catalog tag and how long an individual prediction takes. This offline runner keeps the input sample private. The website builds from reviewed aggregates and never queries a catalog.

## January 2027 sample

We used 259 cached previews from one photographer, one per tagged species. In library order by photo and detection ID, 2,107 rows met the following criteria.

- One distinct linked species tag, descended from the bird class in the catalog taxonomy.
- A 1,920-pixel preview and a MegaDetector V6 animal box scoring at least 0.50, with no second animal box scoring 0.20 or more. Only still photos qualified.
- We shuffled the rows with Python 3.14 and seed `20270101`, then took the first available preview for each scientific name. This limits the influence of long bursts. The test excludes missed detections and favors species for which the photographer already had a tag and a preview.

Each crop includes a margin of 20% of the box width on each side and 20% of its height above and below, clipped to the image. The test ranks all model labels, without a confidence cutoff or geographic and sequence information. An exact match means the suggestion equals the catalog name after case normalization and [synonym resolution](../../vireo/data/scientific_name_synonyms.json). A top-five match includes the first choice.

The initial comparison ran the installed iNat21 and BioCLIP weights through batched PyTorch operations on Apple silicon, with spot checks against ONNX Runtime on two crops each. PlumaDINO ran in PyTorch and PlumaNet ran in ONNX Runtime. The CPU runner below measures runtime separately and also computes match counts. Different implementations can change close rankings. We did not independently verify tags or rule out overlap with pretraining images. The original photos and private answer key are unavailable for independent replication.

## Scoring species splits

The iNat21 list contains 246 of the 259 catalog names. After the first comparison, we reviewed the remaining 13 and reran all four models on those frozen crops with ONNX Runtime. The exact first-choice and top-five totals on those 13 matched the original run for each model. Ten species had no corresponding label. Three were part of broader species when the iNat21 list was compiled.

| Catalog species | Accepted older iNat21 label | Split reference |
| --- | --- | --- |
| American Yellow Warbler (*Setophaga aestiva*) | Yellow Warbler (*Setophaga petechia*) | [Audubon](https://www.audubon.org/magazine/2026-bird-name-updates-species-splits) |
| Hudsonian Whimbrel (*Numenius hudsonicus*) | Whimbrel (*Numenius phaeopus*) | [Audubon](https://www.audubon.org/magazine/2026-bird-name-updates-species-splits) |
| African Chaffinch (*Fringilla spodiogenys*) | Common Chaffinch (*Fringilla coelebs*) | [IOC World Bird List](https://www.worldbirdnames.org/new/updates/species-updates/) |

The adjusted score accepts an older label only for the iNat21 checkpoint, only in the direction shown, and only when the current name is absent and the older label is available. The prediction must match that label at the rank being scored. BioCLIP and both Pluma models list both names for each pair, so we require the current name. The mapping is specific to this benchmark. Review any new splits and model versions before reusing it.

iNat21 ranked all three older labels first. That brings its first-choice count from 215 to 218 and its top-five count from 230 to 233. All 259 photos remain in both denominators. This credit measures recognition of the broader species and does not establish that iNat21 can distinguish the newer species.

The website shows adjusted scores. In the CSV, `adjusted_first` and `adjusted_top_five` match the main table. The `listed_`, `split_` and `missing_` columns break those scores into three disjoint groups. The original `first`, `top_five` and `outside_` columns retain exact scoring, with all 13 absent names in the outside group. The runner likewise keeps the original exact counts and adds `adjusted`, `listed`, `splits` and `missing` to each model’s report.

## Exploratory vote

The vote starts with iNat21 and changes its answer only when BioCLIP and PlumaDINO agree on an alternative. It compares the predictions before scoring. Retained iNat21 answers receive the same split credit as above. A replacement must match the current tag. The vote retained all three older labels and changed 13 of the 56 disagreements. Eleven changes added a match, one lost a match and one changed between two mismatches. That takes the adjusted count from 218 to 228 of 259. We tried this rule after examining the sample. A new set of outings is needed to test it independently. The reported model timings exclude the vote.

## Inputs and versions

Use a separate environment. The measured Mac had an M3 Max and 64 GB of memory, running macOS 27.2.1. The four sessions and BioCLIP label matrix must fit in memory together.

```sh
python -m pip install numpy==2.4.2 Pillow==12.1.1 onnxruntime==1.24.4
# Only the PlumaDINO conversion also needs these packages.
python -m pip install torch==2.10.0 onnx==1.21.0 safetensors==0.7.0
```

Use Vireo’s installed [ONNX models](https://huggingface.co/jss367/vireo-onnx-models) under the models directory and keep the two experimental models in a separate local directory. Consult the publishers’ model terms before downloading or using weights. No model files are bundled with this tool.

| Directory | Files and preprocessing |
| --- | --- |
| `timm-inat21-eva02-l` | Vireo’s EVA-02 Large with 10,000 names, 336-pixel square resize |
| `bioclip-2.5-vith14` | Vireo’s image encoder and its Tree of Life matrix of 867,455 labels, shorter side resized to 224 pixels followed by a center crop |
| [PlumaDINO-vits16plus](https://huggingface.co/yxsi/PlumaDINO-vits16plus/tree/58a10edb443033a5a9d41d5bc3aba6a60af4aacd) | `model.safetensors` and `labels.json`, fixed square 320-pixel export below |
| [PlumaNet-Q-micro](https://huggingface.co/yxsi/PlumaNet-Q-micro/tree/d9060833b68d9b03245c6febd6c262746779b84e) | `labels.json` and the publisher’s `onnx/model_int8.onnx` saved directly inside the model directory, 224-pixel square resize |

Both bird-specific models use RGB images, bicubic resizing and ImageNet normalization. The PlumaDINO exporter implements the fixed, fully covered 20-by-20 patch grid of the square route. It checks the input checkpoint and compares the exported graph against its PyTorch forward pass on a synthetic tensor before writing. That check does not test the publisher’s other inference routes.

## Run on your own library

From the repository root, set the five paths below for your installation. Keep the private directory outside all checkouts and web roots. Its manifest contains photo identifiers, species tags, crop coordinates and a digest of the inputs. It stores no image files. Preserve the matching previews privately if the cache might be cleared.

```sh
# CATALOG is the database file. PREVIEWS and MODELS are the local Vireo directories.
# CANDIDATES holds the two Pluma subdirectories. PRIVATE holds the sample and reports.
umask 077
mkdir -p "$PRIVATE"
python tools/bird-identification/export_plumadino.py "$CANDIDATES/PlumaDINO-vits16plus"
export OPENBLAS_NUM_THREADS=4 VECLIB_MAXIMUM_THREADS=4 OMP_NUM_THREADS=4
python tools/bird-identification/bird_benchmark.py \
  --catalog "$CATALOG" --previews "$PREVIEWS" --models "$MODELS" \
  --candidates "$CANDIDATES" --sample "$PRIVATE/sample.json" \
  > "$PRIVATE/full.json"
```

The first run opens the catalog read-only and freezes the sample. Reuse the same manifest to skip the catalog and verify the crop digest. A missing or changed preview stops the comparison. Use a separate manifest for a new sample. To repeat the timing protocol, run the same command twice in separate processes with `--limit 32`, saving distinct reports. The limit applies to match counts too. Never substitute these smaller counts for the full comparison.

## What the clock measures

Both timing runs used the first 32 crops in the same shuffled order. All 32 had reference names in iNat21. Each model ran on the CPU with four ONNX Runtime threads, one crop at a time. After three warm-ups per model we rotated the starting model each crop. The median is the middle of the two central times. The 95th percentile is the 31st fastest of 32. Total prediction time sums those 32 wall-clock intervals.

- Load time includes reading local weights and labels and creating a session once per process. System file caches were left intact.
- Prediction time starts with an in-memory crop and ends with five names. It includes resizing, normalization, inference, label scoring and ranking. File decoding, animal detection, cropping and catalog updates are separate.
- The machine was shared, especially during the first run. The site reports both runs. Per-crop times do not predict the duration of a full import, which may reuse work or contain more than one subject per photo.

## Publishing another comparison

Keep raw inputs, logs, per-photo results and model files private. Review counts, failures and changes in the sample before copying aggregate numbers into [the comparison data](../../website/src/data/bird-identification.ts) and [the timing data](../../website/src/data/bird-runtime.json). Keep the tested revisions, date, hardware, timed steps and limitations alongside the results. The page and downloadable CSV use the same numbers. Check both with `npm run build --prefix website`.

For another processing step, add the dated comparison to the [benchmarks page](../../website/src/pages/benchmarks/index.astro). Define what counts as success, the unit being counted, how the photos were selected, and whether they influenced the method. Give both quality and wall time when measured. Distinguish a targeted failure investigation from a held-out comparison, and report missing timings explicitly. Keep older runs identifiable when changing the method.

Run the synthetic checks with `python -m pytest --confcutdir=tools/bird-identification tools/bird-identification -q` in an environment with pytest installed.
