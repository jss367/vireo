"""Compare bird classifiers on the same cached Vireo previews. No app initialization."""

import argparse
import hashlib
import json
import math
import random
import sqlite3
import statistics
import sys
import time
from contextlib import closing
from pathlib import Path

import numpy as np
import onnxruntime as ort
from PIL import Image

ROOT = Path(__file__).resolve().parents[2]
SYNONYMS = json.loads((ROOT / "vireo/data/scientific_name_synonyms.json").read_text(encoding="utf-8"))
MODELS = ("timm-inat21-eva02-l", "bioclip-2.5-vith14", "PlumaDINO-vits16plus", "PlumaNet-Q-micro")
# One-way mappings to the broader taxa in this checkpoint. These are not synonyms
# in modern taxonomies. See README.md for the three reviewed splits.
INAT21_PRE_SPLIT = {
    "setophaga aestiva": "setophaga petechia",
    "numenius hudsonicus": "numenius phaeopus",
    "fringilla spodiogenys": "fringilla coelebs",
}
SEED = 20270101
ELIGIBLE = """
WITH RECURSIVE birds(id) AS (
    SELECT id FROM taxa WHERE name='Aves' AND rank='class'
    UNION ALL SELECT t.id FROM taxa t JOIN birds b ON b.id=t.parent_id
), tags AS (
    SELECT p.id, min(t.name) AS species
    FROM keywords k JOIN photo_keywords pk ON pk.keyword_id=k.id
    JOIN photos p ON pk.photo_id=p.id JOIN taxa t ON k.taxon_id=t.id
    WHERE (k.is_species=1 OR k.type='taxonomy') AND t.rank='species'
      AND (p.folder_id IN (SELECT folder_id FROM library_folders)
           OR p.id IN (SELECT photo_id FROM library_photos))
    GROUP BY p.id
    HAVING count(DISTINCT t.id)=1 AND max(t.id IN (SELECT id FROM birds))=1
)
SELECT t.id,t.species,d.box_x,d.box_y,d.box_w,d.box_h FROM tags t
JOIN preview_cache pc ON t.id=pc.photo_id AND pc.size=1920
JOIN detections d ON t.id=d.photo_id AND d.detector_model='megadetector-v6' AND d.category='animal'
WHERE d.detector_confidence>=0.5 AND d.frame_id IS NULL AND d.subject_verdict IS NULL
  AND NOT EXISTS (SELECT 1 FROM detections other WHERE other.photo_id=t.id
        AND other.category='animal' AND other.detector_confidence>=0.2
        AND other.id!=d.id AND other.frame_id IS NULL)
ORDER BY t.id,d.id
"""


def canonical(name):
    name = name.strip().lower()
    return SYNONYMS.get(name, name).lower()


def select(catalog, previews):
    uri = catalog.resolve().as_uri() + "?mode=ro"
    with closing(sqlite3.connect(uri, uri=True)) as db:
        db.execute("PRAGMA query_only=ON")
        rows = db.execute(ELIGIBLE).fetchall()
    random.Random(SEED).shuffle(rows)
    chosen = {}
    for row in rows:
        photo, species, _, _, width, height = row
        if species not in chosen and min(width, height) > 0 and (previews / f"{photo}_1920.jpg").is_file():
            chosen[species] = row
    print(f"{len(rows)} eligible rows, {len(chosen)} species", file=sys.stderr)
    return list(chosen.values())


def load_sample(previews, rows):
    """Keep only decoded, padded crops in memory. Fail on a missing or changed input."""
    if not rows:
        raise ValueError("No eligible previews")
    images = []
    digest = hashlib.sha256()
    for photo, species, x, y, w, h in rows:
        if type(photo) is not int or not species or w <= 0 or h <= 0:
            raise ValueError("Invalid sample entry")
        with Image.open(previews / f"{photo}_1920.jpg") as source:
            width, height = source.size
            bounds = (
                max(0, int((x - w * 0.2) * width)),
                max(0, int((y - h * 0.2) * height)),
                min(width, int((x + w + w * 0.2) * width)),
                min(height, int((y + h + h * 0.2) * height)),
            )
            crop = source.convert("RGB").crop(bounds)
        images.append(crop)
        digest.update(json.dumps([photo, species, bounds]).encode())
        digest.update(crop.tobytes())
    return images, digest.hexdigest()


def prepare(image, size, center, mean, std):
    if center:
        ratio = size / min(image.size)
        width, height = (int(d * ratio + 0.5) for d in image.size)
        resized = image.resize((width, height), Image.Resampling.BICUBIC)
        x, y = (width - size) // 2, (height - size) // 2
        resized = resized.crop((x, y, x + size, y + size))
    else:
        resized = image.resize((size, size), Image.Resampling.BICUBIC)
    pixels = (np.asarray(resized, dtype=np.float32) / 255 - mean) / std
    return np.ascontiguousarray(pixels.transpose(2, 0, 1)[None])


def scientific_name(entry):
    genus, species = entry.get("genus") or "", entry.get("species") or ""
    return f"{genus} {species}" if genus and species and " " not in species else species


def classifier(model, folder):
    def read(filename):
        return json.loads((folder / filename).read_bytes())

    center = model == MODELS[1]
    matrix = None
    if model in MODELS[:2]:
        config = read("config.json")
        size = config["input_size"][-1]
        mean, std = np.float32(config["mean"]), np.float32(config["std"])
        if center:
            weights = "image_encoder.onnx"
            labels = [scientific_name(t) for t in read("tol_classes.json")]
            matrix = np.load(folder / "tol_embeddings.npy")
        else:
            weights = "model.onnx"
            labels = read("class_names.json")
    else:
        size, weights = (320, "model.onnx") if model == MODELS[2] else (224, "model_int8.onnx")
        mean, std = np.float32([0.485, 0.456, 0.406]), np.float32([0.229, 0.224, 0.225])
        taxonomy = read("labels.json")
        labels = [""] * taxonomy["num_labels"]
        for entry in taxonomy["classes"]:
            if entry["active"]:
                labels[entry["class_index"]] = entry["scientific_name"]
    labels = [canonical(name) for name in labels]
    options = ort.SessionOptions()
    options.intra_op_num_threads = 4
    options.add_session_config_entry("session.intra_op.allow_spinning", "0")
    options.inter_op_num_threads = 1
    session = ort.InferenceSession(str(folder / weights), options, providers=["CPUExecutionProvider"])
    key = session.get_inputs()[0].name

    def predict(image):
        tensor = prepare(image, size, center, mean, std)
        scores = session.run(None, {key: tensor})[0].ravel()
        if matrix is not None:
            scores = (scores / np.linalg.norm(scores)) @ matrix
        if len(scores) != len(labels):
            raise ValueError("Score and label counts differ")
        top = np.argpartition(-scores, 4)[:5]
        if not np.isfinite(scores[top]).all():
            raise ValueError("Invalid top five scores")
        return [labels[i] for i in top[np.argsort(-scores[top])]]

    return predict, labels


def measure(folders, images):
    """Rotate the order of the four models to spread changes in machine load."""
    models, timing, results, durations = {}, {}, {}, {}
    for model in MODELS:
        folder = folders[model]
        start = time.perf_counter()
        models[model], labels = classifier(model, folder)
        timing[model] = {"loadMs": round((time.perf_counter() - start) * 1000, 1)}
        if model == MODELS[0]:
            vocabulary = set(labels)
        results[model], durations[model] = [], []
        print(model, timing[model], file=sys.stderr)
        del labels
    for image in images[:3]:
        for predict in models.values():
            predict(image)
    for n, image in enumerate(images):
        offset = n % len(MODELS)
        for model in MODELS[offset:] + MODELS[:offset]:
            start = time.perf_counter()
            guess = models[model](image)
            durations[model].append((time.perf_counter() - start) * 1000)
            results[model].append(guess)
        if n % 8 == 7:
            print(n + 1, [round(statistics.median(v), 1) for v in durations.values()], file=sys.stderr)
    for model, times in durations.items():
        timing[model].update(
            totalMs=round(sum(times), 1),
            medianMs=round(statistics.median(times), 1),
            p95Ms=round(sorted(times)[math.ceil(0.95 * len(times)) - 1], 1),
        )
    return results, vocabulary, timing


def counts(truth, guesses, indices=None):
    if len(truth) != len(guesses):
        raise ValueError("Expected one prediction per crop")
    if indices is None:
        indices = range(len(truth))
    return {
        "first": sum(truth[j] == guesses[j][0] for j in indices),
        "five": sum(truth[j] in guesses[j] for j in indices),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--catalog", type=Path, help="Required only to freeze a new private sample")
    parser.add_argument("--sample", required=True, type=Path, help="Private manifest outside the repository")
    parser.add_argument("--previews", required=True, type=Path)
    parser.add_argument("--models", required=True, type=Path)
    parser.add_argument("--candidates", required=True, type=Path)
    parser.add_argument("--limit", type=int, help="Measure just the first N crops in the frozen order")
    args = parser.parse_args()
    if args.limit is not None and args.limit < 3:
        parser.error("Choose at least three crops")
    if args.sample.resolve().is_relative_to(ROOT):
        parser.error("Keep the private sample outside the checkout")
    if args.sample.exists():
        sample = json.loads(args.sample.read_bytes())
        rows = sample["rows"]
        images, fingerprint = load_sample(args.previews, rows)
        if fingerprint != sample["digest"]:
            raise ValueError("Sample changed")
    else:
        if not args.catalog:
            parser.error("Provide a catalog or an existing sample")
        rows = select(args.catalog, args.previews)
        images, fingerprint = load_sample(args.previews, rows)
        with args.sample.open("x", encoding="utf-8") as handle:
            args.sample.chmod(0o600)
            json.dump({"digest": fingerprint, "rows": rows}, handle)
    truth = [canonical(row[1]) for row in rows[: args.limit]]
    folders = {model: (args.models if index < 2 else args.candidates) / model for index, model in enumerate(MODELS)}
    guesses, vocabulary, timing = measure(folders, images[: args.limit])
    print(json.dumps(report(truth, guesses, vocabulary, timing), indent=2))


def report(truth, guesses, vocabulary, timing):
    """Only fixed model identifiers and aggregate numbers leave the private run."""
    listed, splits, missing = [], [], []
    inat_targets = list(truth)
    for j, name in enumerate(truth):
        broader = INAT21_PRE_SPLIT.get(name)
        if name in vocabulary:
            listed.append(j)
        elif broader in vocabulary:
            splits.append(j)
            inat_targets[j] = broader
        else:
            missing.append(j)

    outside = splits + missing
    ranked, metrics = [], {}
    for model in MODELS:
        result = guesses[model]
        targets = inat_targets if model == MODELS[0] else truth
        ranked.append([x[0] for x in result])
        metrics[model] = {
            **counts(truth, result),
            **timing[model],
            "outside": counts(truth, result, outside),
            "adjusted": counts(targets, result),
            "listed": counts(targets, result, listed),
            "splits": counts(targets, result, splits),
            "missing": counts(targets, result, missing),
        }
    eva, bio, pluma, _ = ranked
    # Select on the original predictions. A switch to a more specific correct
    # name preserves a credited match, so it counts as neither a gain nor a loss.
    changed = [
        (e == target, b == name)
        for e, b, p, target, name in zip(eva, bio, pluma, inat_targets, truth, strict=True)
        if b == p and b != e
    ]
    return {
        "sampleSize": len(truth),
        "outsideSize": len(outside),
        "listedSize": len(listed),
        "splitSize": len(splits),
        "missingSize": len(missing),
        "models": metrics,
        "vote": {
            "disagreements": sum(e != b for e, b in zip(eva, bio, strict=True)),
            "switched": len(changed),
            "gained": sum(after and not before for before, after in changed),
            "lost": sum(before and not after for before, after in changed),
        },
    }


if __name__ == "__main__":
    main()
