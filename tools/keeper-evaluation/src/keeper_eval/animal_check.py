"""Offline BioCLIP experiment. Only development and diagnostic regions get predictions."""
import importlib.metadata
import json
from pathlib import Path

import numpy as np
from PIL import Image, ImageOps

from .manifest import digest, file_digest, read_bundle, tree_fingerprint
from .region_target import region_contract

SCHEMA = 'vireo-animal-check-v1'
# Pin this experiment independently of installed application preferences. Parity
# tests against background_match and onnx_runtime catch changes to either recipe.
LAND_CLASSES = frozenset({'Aves', 'Mammalia', 'Amphibia', 'Reptilia', 'Squamata',
                          'Testudines', 'Crocodylia', 'Sphenodontia'})
MIN_MATCH = 0.58
MIN_GAP = 0.13
SIZE = 224
DIM = 1024
LABELS = 867455
MEAN = (0.48145466, 0.4578275, 0.40821073)
STD = (0.26862954, 0.26130258, 0.27577711)
VIEWS = ('center', 'padded')


def is_target(entry):
    return entry.get('class') in LAND_CLASSES and entry.get('genus') != 'Homo'


def views(region):
    """Use only pixels inside the exact proposal, including for the padded view."""
    image = region.convert('RGB')
    scale = SIZE / min(image.size)
    resized = image.resize(tuple(int(side * scale + .5) for side in image.size), Image.Resampling.BICUBIC)
    x, y = ((side - SIZE) // 2 for side in resized.size)
    yield 'center', resized.crop((x, y, x + SIZE, y + SIZE))
    yield 'padded', ImageOps.pad(image, (SIZE, SIZE), method=Image.Resampling.BICUBIC,
                                 color=tuple(round(c * 255) for c in MEAN))


def tensor(image):
    pixels = np.asarray(image, dtype=np.float32) / 255.0
    normalized = (pixels - np.array(MEAN, dtype=np.float32)) / np.array(STD, dtype=np.float32)
    return normalized.transpose(2, 0, 1)[None]


def supported(entry, match, other):
    return is_target(entry) and match >= MIN_MATCH and match - other >= MIN_GAP


def summarize(scores, targets, classes):
    """A top label alone can be a forced guess. Compare with every competing kind."""
    if not np.isfinite(scores).all() or np.abs(scores).max() > 1.00001:
        raise ValueError('Expected finite cosine scores')
    top = int(np.argmax(scores))
    match = float(scores[top])
    other = float(scores.max(where=~targets, initial=-np.inf))
    entry = classes[top]
    return {'class': entry.get('class'), 'genus': entry.get('genus'),
            'match': match, 'other_match': other,
            'supported': supported(entry, match, other)}


class AnimalCheck:
    """Local CPU-only export. The Tree of Life matrix is already text-normalized."""

    def __init__(self, directory, threads):
        import onnxruntime as ort

        config = json.loads((directory / 'config.json').read_text())
        if (config['input_size'] != [1, 3, SIZE, SIZE] or config['embedding_dim'] != DIM
                or tuple(config['mean']) != MEAN or tuple(config['std']) != STD):
            raise ValueError('Expected the BioCLIP 2.5 ViT-H/14 image recipe')
        self.classes = json.loads((directory / 'tol_classes.json').read_text())
        self.embeddings = np.load(directory / 'tol_embeddings.npy', mmap_mode='r', allow_pickle=False)
        if (len(self.classes) != LABELS or self.embeddings.shape != (DIM, LABELS)
                or self.embeddings.dtype != np.float32):
            raise ValueError('Tree of Life embeddings must align with classes and image features')
        self.targets = np.fromiter(map(is_target, self.classes), dtype=bool, count=len(self.classes))
        if not self.targets.any() or self.targets.all():
            raise ValueError('Tree of Life needs both target and competing labels')
        options = ort.SessionOptions()
        options.intra_op_num_threads = threads
        options.inter_op_num_threads = 1
        self.session = ort.InferenceSession(str(directory / 'image_encoder.onnx'), sess_options=options,
                                            providers=['CPUExecutionProvider'])
        self.input = self.session.get_inputs()[0]
        if self.input.shape[1:] != [3, SIZE, SIZE]:
            raise ValueError('Unexpected BioCLIP input dimensions')

    def measure(self, image):
        features = self.session.run(None, {self.input.name: tensor(image)})[0]
        if features.shape != (1, DIM) or not np.isfinite(features).all():
            raise ValueError('Expected a finite BioCLIP embedding')
        norm = np.linalg.norm(features)
        if not np.isfinite(norm) or norm < 1e-8:
            raise ValueError('Expected a nonzero BioCLIP embedding')
        scores = (features / norm @ self.embeddings)[0]
        return summarize(scores, self.targets, self.classes)


def candidates(manifest):
    region_contract(manifest)
    rows = [r for r in manifest['samples'] if r['partition'] in {'development', 'diagnostic'}]
    if not rows:
        raise ValueError('No development or diagnostic proposals')
    return rows


def measure_region(check, bundle, row):
    asset = row['assets']['region']
    path = bundle / asset['path']
    with Image.open(path) as region:
        measurements = {name: check.measure(view) for name, view in views(region)}
    if file_digest(path) != asset['sha256']:
        raise ValueError('Selected-region pixels changed during measurement')
    return {'sample_id': row['sample_id'], 'region_sha256': asset['sha256'], 'views': measurements}


def predict(bundle, model_directory, output, *, limit=40, threads=2):
    bundle, directory, output = (Path(p).resolve() for p in (bundle, model_directory, output))
    if output.exists() or output.is_relative_to(bundle) or output.is_relative_to(directory):
        raise ValueError('Write new predictions outside the evidence and model directories')
    manifest = read_bundle(bundle)
    rows = candidates(manifest)
    if not 1 <= threads <= 4 or not len(rows) <= limit <= 1000:
        raise ValueError('Set a region limit covering the selection (up to 1000) and use 1–4 CPU threads')
    model = tree_fingerprint(directory)
    code = file_digest(__file__)
    check = AnimalCheck(directory, threads)
    predictions = [measure_region(check, bundle, row) for row in rows]
    if tree_fingerprint(directory) != model or file_digest(__file__) != code:
        raise ValueError('Model or extractor changed during measurement')
    result = {'schema': SCHEMA, 'manifest_sha256': manifest['manifest_sha256'],
              'model_artifacts': model, 'extractor_sha256': code, 'samples': predictions,
              'runtime': {k: importlib.metadata.version(k) for k in ('numpy', 'Pillow', 'onnxruntime')},
              'provider': 'CPUExecutionProvider', 'threads': threads, 'runtime_approved': False}
    result['predictions_sha256'] = digest(result)
    with output.open('x') as stream:
        json.dump(result, stream, indent=2, sort_keys=True, allow_nan=False)
    return result
