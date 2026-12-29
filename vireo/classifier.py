"""BioCLIP classifier wrapper for species-level classification.

Uses ONNX Runtime for inference with separate image encoder and text encoder
sessions. Model files are stored in ~/.vireo/models/{model-id}/.
"""

import json
import logging
import os
from collections.abc import Sequence

import background_match
import numpy as np
import onnx_runtime
from app_paths import default_path
from bundled_data import load_bundled_json
from match_confidence import COSINE
from model_manifest import BIOCLIP_DIRECTORIES as _MODEL_DIR_MAP

log = logging.getLogger(__name__)

#: Kind of raw, pre-softmax score this classifier reports as ``raw_score``.
#: BioCLIP scores an image against text embeddings, so the raw number is a
#: cosine similarity — bounded, and unchanged by which other labels happen to
#: be in the list. The ``score`` beside it is that value after a softmax over
#: the loaded list, which is why ``score`` cannot tell "this is a chat" from
#: "nothing here is a chat but this is closest". See ``match_confidence``.
SCORE_KIND = COSINE


class ClassificationCancelled(RuntimeError):
    """Raised when caller-local cancellation interrupts classifier setup."""


class ClassifierLoadPaused(RuntimeError):
    """Raised when a pause request interrupts classifier setup.

    Classifier construction runs under shared single-flight locks
    (``ModelCache`` entry load lock, ``EmbeddingCache`` flight), so the
    factory must not park there. Instead it checkpoints the label
    embeddings finished so far, raises this, and lets the owning job park
    at its normal pause boundary with every lock released. On Resume the
    job re-enters construction and the computation continues from the
    checkpoint. Both caches treat this like a producer-local cancel:
    healthy waiters retry rather than inherit it.
    """


# Persist partial label embeddings every this many labels so a crash or
# hard stop loses at most one interval of text-encoder work. Pause and
# Cancel always checkpoint before unwinding regardless of this cadence.
_EMBEDDING_CHECKPOINT_INTERVAL = 10


CACHE_DIR = default_path("embeddings")
_MANIFEST_PATH = os.path.join(CACHE_DIR, "manifest.json")

_MODELS_ROOT = default_path("models")

# Context length for CLIP-style tokenizers (pad/truncate to this length)
_CONTEXT_LENGTH = 77

# Full set of 80 OpenAI ImageNet templates for zero-shot classification.
# Source: openai/CLIP and open_clip. Averaging across all 80 templates
# produces robust text embeddings that match the original BioCLIP pipeline.
_PROMPTS = load_bundled_json("classifier_prompts.json")
OPENAI_IMAGENET_TEMPLATE = [template.format for template in _PROMPTS["imagenet"]]


# Scene and plant prompts scored next to the species list on every
# classification. The softmax only ranks the loaded labels, so a detector
# box on a trunk or a whole frame of twigs still gets a confident species
# winner; the cosine to the best of these prompts is the evidence that
# nothing on the list fit as well as "bark" did. They go through the same
# templates as the labels so ``background_match`` can compare the two
# cosines on one scale. Plant names are here because the catalog's
# backgrounds are trees and shrubs, and BioCLIP scores a named plant higher
# than a generic "foliage".
BACKGROUND_PROMPTS = tuple(_PROMPTS["background"])


def _prompt_template_identity():
    """Content identity for the prompts that produce cached embeddings."""
    from embedding_cache import identity_digest

    sentinel = "__VIREO_LABEL__"
    return {
        "name": "openai-imagenet-80",
        "sha256": identity_digest({
            "prompts": [template(sentinel) for template in OPENAI_IMAGENET_TEMPLATE]
        }),
    }


def _embedding_identity(labels, model_str, model_dir, *, allow_missing=False):
    from embedding_cache import build_embedding_identity

    return build_embedding_identity(
        labels,
        model_str,
        model_dir,
        prompt_template_identity=_prompt_template_identity(),
        tokenizer_context_length=_CONTEXT_LENGTH,
        allow_missing=allow_missing,
    )


def _embedding_cache_service():
    from embedding_cache import EmbeddingCache

    manifest_path = _MANIFEST_PATH
    if os.path.abspath(os.path.dirname(manifest_path)) != os.path.abspath(CACHE_DIR):
        # Tests and embedded callers sometimes redirect CACHE_DIR. Keep every
        # cache artifact together even if the legacy manifest constant was not
        # patched separately.
        manifest_path = os.path.join(CACHE_DIR, "manifest.json")
    return EmbeddingCache(CACHE_DIR, manifest_path)


def _resolve_model_dir(model_str, pretrained_str=None):
    """Resolve the model directory for a given model_str and optional pretrained_str.

    Mirrors the logic in ``Classifier.__init__`` so callers outside of
    ``Classifier`` (e.g. app.py cache-status checks) can compute a model
    directory that exactly matches the one ``Classifier`` would use, ensuring
    that ``_embedding_cache_path`` produces the same key in both places.

    Args:
        model_str: model identifier (e.g. ``"ViT-B-16"``).
        pretrained_str: optional configured ``weights_path`` from the model
            registry.  When it points to an existing directory it is used as-is,
            just like ``Classifier.__init__`` does.

    Returns:
        Resolved absolute path to the model directory, or ``None`` if
        ``model_str`` is not recognised and ``pretrained_str`` is not a valid
        directory.
    """
    if pretrained_str and os.path.isdir(pretrained_str):
        return pretrained_str
    dir_name = _MODEL_DIR_MAP.get(model_str)
    if dir_name is None:
        return None
    return os.path.join(_MODELS_ROOT, dir_name)


def _embedding_cache_path(labels, model_str, model_dir=None):
    """Return the complete-identity cache path used by ``EmbeddingCache``."""
    model_dir = model_dir or _resolve_model_dir(model_str)
    if model_dir is None:
        # Preserve a deterministic diagnostic path for unknown models while
        # keeping real cache access strict about resolving exact files.
        model_dir = os.path.join(_MODELS_ROOT, f"unknown-{model_str}")
    identity = _embedding_identity(
        labels, model_str, model_dir, allow_missing=True
    )
    return _embedding_cache_service().path_for(identity)


def _embedding_is_cached(labels, model_str, model_dir=None):
    """Return whether a complete and shape-valid embedding payload exists."""
    model_dir = model_dir or _resolve_model_dir(model_str)
    if model_dir is None:
        return False
    try:
        identity = _embedding_identity(labels, model_str, model_dir)
    except (OSError, ValueError):
        return False
    from embedding_cache import LabelEmbeddingCache

    cache = _embedding_cache_service()
    if cache.is_cached(identity, len(identity["labels"])):
        return True
    individual = LabelEmbeddingCache(cache.cache_dir, identity)
    return all(individual.read(label) is not None for label in identity["labels"])


def _load_tokenizer(tokenizer_path):
    """Load a HuggingFace tokenizer from a JSON file.

    Args:
        tokenizer_path: path to tokenizer.json

    Returns:
        tokenizers.Tokenizer instance
    """
    from tokenizers import Tokenizer

    return Tokenizer.from_file(tokenizer_path)


def _tokenize(tokenizer, texts, context_length=_CONTEXT_LENGTH):
    """Tokenize a list of text strings, padding/truncating to context_length.

    Args:
        tokenizer: tokenizers.Tokenizer instance
        texts: list of strings
        context_length: max sequence length

    Returns:
        numpy int64 array of shape (len(texts), context_length)
    """
    encodings = tokenizer.encode_batch(texts)
    result = np.zeros((len(texts), context_length), dtype=np.int64)
    for i, enc in enumerate(encodings):
        ids = enc.ids[:context_length]
        result[i, : len(ids)] = ids
    return result


def _normalize(vec):
    """L2-normalize a vector or batch of vectors along last axis."""
    norm = np.linalg.norm(vec, axis=-1, keepdims=True)
    # Avoid division by zero
    norm = np.maximum(norm, 1e-8)
    return vec / norm


def _looks_like_stale_batched_export(err):
    """Heuristic: does this exception match the BioCLIP stale-export
    Reshape failure?

    Old BioCLIP ONNX exports baked batch=1 into a Reshape node named
    ``gemm_input_reshape``. ONNXRuntime surfaces the failure as
    ``Reshape node Name:'gemm_input_reshape' ... input_shape_size == size
    was false`` whenever batch>1. The node name is the discriminator:
    matching only on "Reshape" would also flag unrelated reshape failures
    in healthy installs and write a sentinel that locks them out of
    inference until a forced re-download.
    """
    msg = str(err)
    return "gemm_input_reshape" in msg


def _run_text_batched(text_session, text_input_name, tokens, model_dir=None):
    """Run the text encoder on a (N, seq_len) token batch.

    Vireo's text encoder ONNX exports are batch-agnostic (see
    ``scripts/export_onnx.py:_TextEncoderWrapper``). If a session rejects a
    batched input with the stale-export Reshape signature, write the
    standard ``.verify_failed`` sentinel into ``model_dir`` so Settings →
    Models flips the install to "incomplete" and surfaces the existing
    Repair button — the same self-heal flow used for hash-mismatch
    corruption.

    The pinned-revision verifier can't catch this on its own: the user's
    on-disk bytes legitimately match the upstream commit they were
    downloaded from, so SHA256 verification passes even though the export
    is broken. Detection has to happen at inference, repair has to happen
    through Settings.

    Other inference failures (memory pressure, provider glitches, mmap
    races) are passed through unchanged so a transient runtime error
    can't permanently flag a healthy install for Repair.
    """
    # Coordinate inference across concurrent pipelines: when two pipelines
    # load BioCLIP with different label fingerprints, both factories run
    # concurrently under the cache's load_lock-per-key, and each one
    # computes its own label embeddings here. Without this lock, both
    # GPU text encoders can otherwise OOM. CPU-only sessions take their
    # configured CPU permits and the exclusive cpu_ml lane instead.
    from pipeline_locks import acquire_inference_resources
    try:
        with acquire_inference_resources(text_session):
            return text_session.run(None, {text_input_name: tokens})[0]
    except Exception as e:  # broad: onnxruntime raises its own error types; anything but a stale export re-raises unchanged
        if not _looks_like_stale_batched_export(e):
            raise
        if model_dir:
            import model_verify
            sentinel = os.path.join(
                model_dir, model_verify.VERIFY_FAILED_SENTINEL
            )
            try:
                with open(sentinel, "w") as f:
                    f.write(
                        "stale-export: text encoder rejected batched input "
                        f"(underlying: {type(e).__name__}: {e})\n"
                    )
            except OSError:
                pass
        raise RuntimeError(
            "Text encoder is from a stale export with a hardcoded batch "
            "dimension. Open Settings → Models and click Repair to "
            "re-download the model. "
            f"Underlying error: {type(e).__name__}: {e}"
        ) from e


def _resume_label_features(labels, checkpoint, label_cache):
    """Return ``(all_features, start, cached_features)`` before encoding.

    ``all_features`` holds the rows restored from ``checkpoint``, ``start``
    is the first label still to encode, and ``cached_features`` maps the
    indexes of later labels that ``label_cache`` already holds to their rows.
    """
    total = len(labels)
    all_features = []
    resumed = checkpoint.load() if checkpoint is not None else None
    if resumed is not None:
        all_features = [row for row in resumed]
        log.info(
            "Resuming label embeddings from checkpoint: %d/%d",
            len(all_features), total,
        )
    start = len(all_features)
    cached_features = {}
    if label_cache is not None:
        for i in range(start, total):
            value = label_cache.read(labels[i])
            if value is not None:
                cached_features[i] = value
    return all_features, start, cached_features


def _persist_label_checkpoint(checkpoint, all_features, start):
    """Save the rows finished so far, if any were added since ``start``."""
    if checkpoint is not None and len(all_features) > start:
        try:
            checkpoint.save(all_features)
        except (OSError, ValueError):
            # Checkpointing is an optimisation; the computation itself
            # is unaffected if the partial file cannot be written.
            log.warning(
                "Could not write label-embedding checkpoint", exc_info=True,
            )


def _compute_embeddings_with_progress(
    text_session,
    text_input_name,
    tokenizer,
    labels,
    progress_callback=None,
    cancel_check=None,
    model_dir=None,
    pause_check=None,
    checkpoint=None,
    label_cache=None,
):
    """Compute text embeddings for labels with progress logging.

    For each label, generates text from all templates, encodes via ONNX
    text encoder, and averages the resulting features.

    Args:
        text_session: ONNX InferenceSession for text encoder
        text_input_name: input tensor name for the text session
        tokenizer: tokenizers.Tokenizer instance
        labels: list of label strings
        progress_callback: optional callable(current, total) for UI progress
        cancel_check: optional callable() -> bool checked between labels
        pause_check: optional callable() -> bool checked between labels;
            when it reports a pause request the finished labels are
            checkpointed and :class:`ClassifierLoadPaused` is raised so the
            caller can park outside any shared lock
        checkpoint: optional ``EmbeddingCheckpoint``; when given, resumes
            from its saved rows and persists progress periodically and on
            every pause/cancel unwind
        label_cache: optional per-label cache, shared across label sets;
            reused labels count as ready before estimating uncached work

    Returns:
        numpy float32 array of shape (embedding_dim, num_labels) --
        transposed so it can be used directly for matmul with image features
    """
    total = len(labels)

    all_features, start, cached_features = _resume_label_features(
        labels, checkpoint, label_cache
    )
    ready = start + len(cached_features)
    log.info("Preparing species labels: %d/%d ready (%d reused)", ready, total, len(cached_features))
    if progress_callback:
        progress_callback(ready, total)

    for i in range(start, total):
        classname = labels[i]
        if pause_check and pause_check():
            _persist_label_checkpoint(checkpoint, all_features, start)
            raise ClassifierLoadPaused("classifier load paused")
        if cancel_check and cancel_check():
            _persist_label_checkpoint(checkpoint, all_features, start)
            raise ClassificationCancelled("classification cancelled")
        def encode_label(classname=classname):
            txts = [template(classname) for template in OPENAI_IMAGENET_TEMPLATE]
            tokens = _tokenize(tokenizer, txts)
            txt_features = _run_text_batched(
                text_session, text_input_name, tokens, model_dir=model_dir
            ).astype(np.float32)
            return _normalize(_normalize(txt_features).mean(axis=0))

        if i in cached_features:
            mean_feature = cached_features[i]
        else:
            mean_feature = (
                label_cache.resolve(classname, encode_label, cancel_check=cancel_check)
                if label_cache is not None else encode_label()
            )
            ready += 1
        all_features.append(mean_feature)

        done = i + 1
        if (
            checkpoint is not None
            and done < total
            and (done - start) % _EMBEDDING_CHECKPOINT_INTERVAL == 0
        ):
            _persist_label_checkpoint(checkpoint, all_features, start)
        if progress_callback:
            progress_callback(ready, total)
        if cancel_check and cancel_check():
            _persist_label_checkpoint(checkpoint, all_features, start)
            raise ClassificationCancelled("classification cancelled")
        if done % 50 == 0 or done == total:
            log.info("Preparing species labels: %d/%d ready", ready, total)

    # Stack into (num_labels, embedding_dim) then transpose to (embedding_dim, num_labels)
    stacked = np.stack(all_features, axis=0)  # (num_labels, embedding_dim)
    return stacked.T  # (embedding_dim, num_labels)


def _require_text_encoder_files(model_dir):
    """Return the text encoder and tokenizer paths, raising if either is missing."""
    text_encoder_path = os.path.join(model_dir, "text_encoder.onnx")
    tokenizer_path = os.path.join(model_dir, "tokenizer.json")
    for path, desc in [
        (text_encoder_path, "text encoder ONNX model"),
        (tokenizer_path, "tokenizer"),
    ]:
        if not os.path.isfile(path):
            raise FileNotFoundError(
                f"{desc} not found at {path}. "
                "Download the model from the Models page in Settings."
            )
    return text_encoder_path, tokenizer_path


def _wrap_redownload(redownload, heal_state):
    """Wrap a ``redownload`` hook so it flips ``heal_state["triggered"]``.

    Returns ``None`` when no redownload was supplied — the caller then
    cannot observe heals and the normal cache flow stays unchanged.
    """
    if redownload is None:
        return None

    def _tracked_redownload():
        heal_state["triggered"] = True
        redownload()

    return _tracked_redownload


def _load_or_compute_label_embeddings(
    labels,
    model_str,
    model_dir,
    *,
    redownload=None,
    progress_callback=None,
    cancel_check=None,
    embedding_dim=None,
    pause_check=None,
):
    """Resolve custom-label embeddings through the shared cache service.

    ``embedding_dim`` is the image encoder's feature width for this model;
    when supplied, cached payloads with a mismatched first axis are rejected
    so a malformed file cannot slip past to fail at inference time on
    ``img_features @ txt_embeddings``.

    ``pause_check`` lets the producer step down for a pause request
    without parking inside the single-flight: progress is checkpointed and
    :class:`ClassifierLoadPaused` propagates to the caller, which parks and
    retries. Cached hits never raise it.
    """
    from embedding_cache import (
        EmbeddingWaitCancelled,
        LabelEmbeddingCache,
        canonicalize_labels,
    )

    classes = canonicalize_labels(labels)
    text_encoder_path, tokenizer_path = _require_text_encoder_files(model_dir)

    initial_identity = _embedding_identity(classes, model_str, model_dir)
    cache = _embedding_cache_service()

    def _compute():
        if pause_check and pause_check():
            raise ClassifierLoadPaused("classifier load paused")
        if cancel_check and cancel_check():
            raise ClassificationCancelled("classification cancelled")
        label_cache = LabelEmbeddingCache(cache.cache_dir, initial_identity, embedding_dim)
        reused = [label_cache.read(label) for label in classes]
        if all(row is not None for row in reused):
            if progress_callback:
                progress_callback(len(classes), len(classes))
            return np.stack(reused, axis=1)
        text_session = onnx_runtime.create_session_with_self_heal(
            text_encoder_path, redownload=redownload,
        )
        try:
            # Self-healing can replace the encoder. Never mix rows or resume
            # a checkpoint produced by the old encoder with the new weights.
            actual_identity = _embedding_identity(classes, model_str, model_dir)
            active_checkpoint = cache.checkpoint_for(actual_identity)
            label_cache = LabelEmbeddingCache(cache.cache_dir, actual_identity, embedding_dim)
            text_input_name = text_session.get_inputs()[0].name
            tokenizer = _load_tokenizer(tokenizer_path)
            return _compute_embeddings_with_progress(
                text_session,
                text_input_name,
                tokenizer,
                classes,
                progress_callback=progress_callback,
                cancel_check=cancel_check,
                model_dir=model_dir,
                pause_check=pause_check,
                checkpoint=active_checkpoint,
                label_cache=label_cache,
            )
        finally:
            del text_session

    try:
        embeddings, actual_identity = cache.get_or_compute(
            initial_identity,
            _compute,
            identity_after=lambda: _embedding_identity(
                classes, model_str, model_dir
            ),
            cancel_check=cancel_check,
            embedding_dim=embedding_dim,
        )
    except EmbeddingWaitCancelled as exc:
        raise ClassificationCancelled("classification cancelled") from exc
    # Import existing whole-set caches lazily. Their verified columns then
    # survive additions, removals and reordering of the active label list.
    try:
        LabelEmbeddingCache(cache.cache_dir, actual_identity, embeddings.shape[0]).seed(classes, embeddings)
    except (OSError, ValueError):
        log.warning("Could not save reusable species labels", exc_info=True)
    return classes, embeddings, initial_identity, actual_identity


def _image_encoder_embedding_dim(image_session):
    """Extract the image encoder's feature width from its ONNX outputs.

    The image session's output is ``(batch, embedding_dim)`` — the second
    axis is what the label embeddings must match to satisfy the matmul in
    ``classify_with_embedding``.  Returns ``None`` when the dimension is
    symbolic (rare for exported CLIP heads) so the caller can skip the
    stricter check rather than reject valid caches.
    """
    try:
        shape = image_session.get_outputs()[0].shape
    except Exception:  # broad: onnxruntime session introspection raises undocumented errors; the dimension stays unknown
        log.debug("Could not read the image encoder output shape", exc_info=True)
        return None
    if not shape:
        return None
    dim = shape[-1]
    if isinstance(dim, int) and dim > 0:
        return dim
    return None


def precompute_label_embeddings(
    labels,
    model_str="ViT-B-16",
    pretrained_str=None,
    *,
    progress_callback=None,
    cancel_check=None,
    pause_check=None,
):
    """Populate custom-label embeddings without loading the image encoder.

    Raises :class:`ClassifierLoadPaused` when ``pause_check`` reports a
    pause mid-computation; progress is checkpointed, so the caller should
    park and call again once resumed.
    """
    model_dir = _resolve_model_dir(model_str, pretrained_str)
    if model_dir is None:
        raise ValueError(
            f"Unknown BioCLIP model: {model_str}. "
            f"Known models: {list(_MODEL_DIR_MAP.keys())}"
        )
    import models as _models_mod

    redownload = _models_mod.build_self_heal_redownloader(model_dir)
    classes, _embeddings, _before, _after = _load_or_compute_label_embeddings(
        labels,
        model_str,
        model_dir,
        redownload=redownload,
        progress_callback=progress_callback,
        cancel_check=cancel_check,
        pause_check=pause_check,
    )
    # The background prompts load with every classifier, so a precomputed
    # label set is only complete once they are cached too.
    _load_or_compute_label_embeddings(
        list(BACKGROUND_PROMPTS),
        model_str,
        model_dir,
        redownload=redownload,
        cancel_check=cancel_check,
        pause_check=pause_check,
    )
    return len(classes)


class ImageEncoder:
    """The image half of BioCLIP, usable without a species list or text inference."""

    def __init__(self, model_dir):
        self._rebuild_image_side(
            os.path.join(model_dir, "image_encoder.onnx"), os.path.join(model_dir, "config.json"),
        )

    def encode(self, image):
        return self._get_image_embedding(image).tobytes()

    def _rebuild_image_side(self, image_encoder_path, config_path):
        """Reload the image session and preprocessing from disk.

        A text-side self-heal replaces the whole model snapshot, so
        both the in-memory image session and the config values read
        from the pre-heal files are stale.
        """
        self._image_session = onnx_runtime.create_session(
            image_encoder_path,
        )
        self._image_input_name = self._image_session.get_inputs()[0].name
        with open(config_path) as handle:
            healed = json.load(handle)
        self._input_size = tuple(healed["input_size"][-2:])
        self._mean = healed["mean"]
        self._std = healed["std"]

    def _preprocess(self, image):
        """Preprocess a PIL Image for ONNX inference.

        Args:
            image: PIL Image (will be converted to RGB)

        Returns:
            numpy float32 array of shape (1, 3, H, W)
        """
        return onnx_runtime.preprocess_image(
            image,
            size=self._input_size,
            mean=self._mean,
            std=self._std,
            center_crop=True,
        )

    def _get_image_embedding(self, image):
        """Compute a normalized image embedding from a PIL Image or file path.

        Args:
            image: file path (str) or PIL Image

        Returns:
            numpy float32 array of shape (1, embedding_dim) -- normalized
        """
        from PIL import Image as PILImage
        from pipeline_locks import acquire_inference_resources

        if isinstance(image, str | os.PathLike):
            with PILImage.open(image) as img:
                input_arr = self._preprocess(img)
        else:
            input_arr = self._preprocess(image)

        # Provider-aware coordination is scoped tightly to the forward pass.
        # Preprocessing above and normalization below run without a lease.
        # CPU sessions take configured CPU permits plus cpu_ml; accelerator
        # sessions take the existing process-wide semaphore.
        with acquire_inference_resources(self._image_session):
            features = self._image_session.run(
                None, {self._image_input_name: input_arr}
            )[0]
        features = features.astype(np.float32)
        return _normalize(features)


class Classifier(ImageEncoder):
    """Wraps BioCLIP ONNX models for species classification.

    Args:
        labels: list of species/label strings for custom labels mode.
                If None, uses Tree of Life mode with pre-computed embeddings.
        model_str: model identifier (e.g. "ViT-B-16", "hf-hub:imageomics/bioclip-2")
        pretrained_str: optional path to the model directory. When provided and
                        pointing to an existing directory it takes precedence over
                        the default ``~/.vireo/models/<mapped-id>`` location, so
                        models registered at a custom ``weights_path`` are loaded
                        from the correct place.
        embedding_progress_callback: optional callable(current, total) for
                                     embedding computation progress
        cancel_check: optional callable() -> bool checked during slow setup
        pause_check: optional callable() -> bool checked between label
                embeddings; a pause request checkpoints progress and raises
                ClassifierLoadPaused so the caller can park outside shared
                locks and construct again after Resume
    """

    def __init__(
        self,
        labels=None,
        model_str="ViT-B-16",
        pretrained_str=None,
        embedding_progress_callback=None,
        cancel_check=None,
        pause_check=None,
    ):
        self._label_identities = getattr(labels, "identities", {}).copy()
        ambiguous = [name for name, entry in self._label_identities.items() if entry.get("ambiguous")]
        if ambiguous:
            raise ValueError(
                "These labels refer to multiple taxa; use distinct scientific names: "
                + ", ".join(sorted(ambiguous))
            )
        self._resolve_init_model_dir(model_str, pretrained_str)
        image_encoder_path = os.path.join(self._model_dir, "image_encoder.onnx")
        config_path = os.path.join(self._model_dir, "config.json")

        # Validate required files
        for path, desc in [
            (image_encoder_path, "image encoder ONNX model"),
            (config_path, "preprocessing config"),
        ]:
            if not os.path.isfile(path):
                raise FileNotFoundError(
                    f"{desc} not found at {path}. "
                    "Download the model from the Models page in Settings."
                )

        # Load image encoder ONNX session. When this model lives in the
        # known-models directory we wrap the load in a self-heal retry so
        # a corrupt / truncated file triggers a single delete+redownload
        # attempt before surfacing the error to the user. Custom models
        # fall back to the plain loader (no redownloader available).
        import models as _models_mod

        redownload = _models_mod.build_self_heal_redownloader(self._model_dir)

        log.info("Loading BioCLIP image encoder: %s", image_encoder_path)
        self._image_session = onnx_runtime.create_session_with_self_heal(
            image_encoder_path, redownload=redownload,
        )
        self._image_input_name = self._image_session.get_inputs()[0].name

        # Load preprocessing config AFTER the session loads: a self-heal
        # redownload may have replaced config.json alongside the ONNX
        # bytes, and reading it before would leave us with stale
        # input_size/mean/std causing silent mis-preprocessing.
        with open(config_path) as f:
            preproc = json.load(f)
        self._input_size = tuple(preproc["input_size"][-2:])  # (H, W)
        self._mean = preproc["mean"]
        self._std = preproc["std"]

        if labels is not None:
            self._load_custom_label_embeddings(
                labels,
                model_str,
                image_encoder_path,
                config_path,
                redownload,
                embedding_progress_callback,
                cancel_check,
                pause_check,
            )
            self._mode = "custom"
        else:
            self._load_tol_embeddings()
            self._mode = "tol"

    def _resolve_init_model_dir(self, model_str, pretrained_str):
        """Set ``self._model_dir`` for ``model_str`` / ``pretrained_str``."""
        # Resolve model directory.
        # pretrained_str may be a configured weights_path (e.g. from a custom
        # model registration).  Use it directly when it points to an existing
        # directory so that non-default install locations are respected.
        if pretrained_str and os.path.isdir(pretrained_str):
            self._model_dir = pretrained_str
        else:
            if pretrained_str:
                log.warning(
                    "pretrained_str %r is not a directory; falling back to "
                    "default model directory for model_str=%r",
                    pretrained_str,
                    model_str,
                )
            dir_name = _MODEL_DIR_MAP.get(model_str)
            if dir_name is None:
                raise ValueError(
                    f"Unknown BioCLIP model: {model_str}. "
                    f"Known models: {list(_MODEL_DIR_MAP.keys())}"
                )
            self._model_dir = os.path.join(_MODELS_ROOT, dir_name)

    def _load_custom_label_embeddings(
        self,
        labels,
        model_str,
        image_encoder_path,
        config_path,
        redownload,
        embedding_progress_callback,
        cancel_check,
        pause_check,
    ):
        """Set species classes/embeddings and background prompts/embeddings.

        Species labels and background prompts are both text-encoder outputs
        that must come from the same model snapshot — mixing pre-heal
        species embeddings with post-heal background ones would silently
        compare scores across different weights, and the background gate
        in ``background_match`` would then reject regions using a
        geometry the species scores never saw. Both are loaded under one
        heal tracker and reloaded together after any heal so they stay
        consistent with the final image-side snapshot.
        """
        text_heal_state = {"triggered": False}
        text_redownload = _wrap_redownload(redownload, text_heal_state)

        def _load_species(expected_dim):
            return _load_or_compute_label_embeddings(
                labels, model_str, self._model_dir,
                redownload=text_redownload,
                progress_callback=embedding_progress_callback,
                cancel_check=cancel_check,
                embedding_dim=expected_dim,
                pause_check=pause_check,
            )

        def _load_background(expected_dim):
            return _load_or_compute_label_embeddings(
                list(BACKGROUND_PROMPTS), model_str, self._model_dir,
                redownload=text_redownload,
                cancel_check=cancel_check,
                embedding_dim=expected_dim,
                pause_check=pause_check,
            )

        classes, species_emb, bg_prompts, bg_emb = (
            self._reconcile_label_and_background_embeddings(
                _load_species, _load_background,
                image_encoder_path, config_path, text_heal_state,
            )
        )

        self._classes = classes
        self._txt_embeddings = species_emb
        self._background_prompts = bg_prompts
        self._background_embeddings = bg_emb

    def _reconcile_label_and_background_embeddings(
        self, load_species, load_background,
        image_encoder_path, config_path, heal_state,
    ):
        """Load species + background with heal-aware retry/rebuild.

        Returns ``(classes, species_embeddings, bg_prompts, bg_embeddings)``
        after converging both label sets onto one post-heal model snapshot.
        """
        def _try_both():
            dim = _image_encoder_embedding_dim(self._image_session)
            classes, s_emb, s_before, s_after = load_species(dim)
            bg_prompts, bg_emb, b_before, b_after = load_background(dim)
            return (
                classes, s_emb, s_before, s_after,
                bg_prompts, bg_emb, b_before, b_after,
            )

        try:
            loaded = _try_both()
        except ValueError:
            # The expected width came from the image session loaded
            # *before* the text side had a chance to self-heal, and a
            # heal replaces the whole snapshot at HuggingFace's current
            # revision (download_model pins to the latest SHA, not to
            # the one already installed). The healed text encoder can
            # therefore emit a different feature width than the stale
            # session reports, and validating against the pre-heal
            # width would fail the very classification the heal just
            # repaired. Rebuild the image side from the healed files
            # and re-validate against it. Only ever one retry: a second
            # failure is a genuinely bad payload.
            if not heal_state["triggered"]:
                raise
            log.info(
                "Text-encoder self-heal replaced the model snapshot; "
                "rebuilding the image encoder and re-validating label "
                "and background embeddings against the healed feature width."
            )
            self._rebuild_image_side(image_encoder_path, config_path)
            heal_state["triggered"] = False
            loaded = _try_both()

        (
            classes, species_emb, s_before, s_after,
            bg_prompts, bg_emb, b_before, b_after,
        ) = loaded

        # A producer shared with this caller may self-heal the entire
        # model directory while we wait, or a background cache miss may
        # have triggered a heal after the species cache already returned
        # pre-heal embeddings. Either way the image side is stale, and
        # species and background embeddings may come from different
        # model snapshots. Rebuild the image side and reload BOTH label
        # sets against the healed directory — the shared label cache
        # resolves each one against its current on-disk identity, so
        # this converges species and background onto the same weights.
        if (
            heal_state["triggered"]
            or s_before != s_after
            or b_before != b_after
        ):
            log.info(
                "Text-encoder self-heal refreshed model dir; rebuilding "
                "image encoder and reloading label and background "
                "embeddings from the healed snapshot."
            )
            self._rebuild_image_side(image_encoder_path, config_path)
            heal_state["triggered"] = False
            dim = _image_encoder_embedding_dim(self._image_session)
            classes, species_emb, _s_before, _s_after = load_species(dim)
            bg_prompts, bg_emb, _b_before, _b_after = load_background(dim)

        return classes, species_emb, bg_prompts, bg_emb

    def _background_match(self, img_features):
        """``(score, prompt)``: the best background prompt for an embedding.

        ``(None, None)`` when no background prompts are loaded (Tree of Life
        mode, where plants are labels in their own right).
        """
        embeddings = getattr(self, "_background_embeddings", None)
        if embeddings is None:
            return None, None
        scores = (img_features @ embeddings).flatten()
        index = int(np.argmax(scores))
        return float(scores[index]), self._background_prompts[index]

    def _load_tol_embeddings(self):
        """Tree of Life mode: load pre-computed embeddings."""
        log.info("Loading Tree of Life classifier...")
        tol_embeddings_path = os.path.join(
            self._model_dir, "tol_embeddings.npy"
        )
        tol_classes_path = os.path.join(self._model_dir, "tol_classes.json")

        for path, desc in [
            (tol_embeddings_path, "Tree of Life embeddings"),
            (tol_classes_path, "Tree of Life classes"),
        ]:
            if not os.path.isfile(path):
                raise FileNotFoundError(
                    f"{desc} not found at {path}. "
                    "Download the model from the Models page in Settings."
                )

        self._txt_embeddings = np.load(tol_embeddings_path)
        with open(tol_classes_path) as f:
            self._tol_classes = json.load(f)
        log.info(
            "Tree of Life classifier ready: %d species",
            len(self._tol_classes),
        )

    @property
    def label_space_size(self):
        """How many classes this classifier can return, or None if unknown.

        Surfaced on the Jobs page so a classify step can say what the model is
        comparing against — a regional list of a few hundred species and the
        full Tree of Life produce very different results from the same weights.
        """
        if getattr(self, "_mode", None) == "tol":
            classes = getattr(self, "_tol_classes", None)
        else:
            classes = getattr(self, "_classes", None)
        return len(classes) if classes is not None else None

    def _build_custom_results(self, probs, threshold, raw_scores=None):
        """Build sorted prediction dicts from a probability array (custom labels mode).

        ``raw_scores`` is the pre-softmax cosine similarity per label, aligned
        with ``probs``. It rides along on each result as ``raw_score`` so
        callers can tell a genuine match from the best of a bad list; ``None``
        when the caller did not supply it.
        """
        ranked = sorted(
            enumerate(probs), key=lambda x: x[1], reverse=True
        )
        results = []
        for idx, score in ranked:
            species = self._classes[idx]
            score = float(score)
            if score < threshold:
                continue
            results.append(
                {
                    "species": species,
                    "score": score,
                    "raw_score": (
                        None if raw_scores is None else float(raw_scores[idx])
                    ),
                    "auto_tag": f"auto:{species}",
                    "confidence_tag": f"auto:confidence:{score:.2f}",
                }
            )
            source = getattr(self, "_label_identities", {}).get(species)
            if source:
                # Keep the prompt as the raw model label. Enrichment and UI
                # resolution use the source identity, never a reverse lookup
                # of this potentially ambiguous common name.
                results[-1]["taxonomy"] = (
                    {"identity_ambiguous": True} if source.get("ambiguous") else {
                        "scientific_name": source["scientific_name"],
                        "taxon_id": source["taxon_id"],
                    }
                )
        return results

    def _build_tol_results(self, probs, threshold, raw_scores=None):
        """The Tree of Life predictions at or above ``threshold``, best first.

        Returns a :class:`RankedPredictions`: the labels are ranked here and
        each prediction dict is built when a caller reads it. ``raw_scores``
        carries the pre-softmax cosine similarity per label; see
        ``_build_custom_results``.
        """
        probs = np.asarray(probs)
        # Stable, so labels with equal scores stay in label order.
        order = np.argsort(-probs, kind="stable")
        # Compared as float64, like a Python float against the threshold: a
        # float32 comparison rounds the threshold first and can admit a score
        # just below it.
        kept = int(np.count_nonzero(probs.astype(np.float64) >= threshold))

        def build(idx):
            return self._tol_result(
                idx, float(probs[idx]),
                None if raw_scores is None else float(raw_scores[idx]),
            )

        return RankedPredictions(order[:kept], build)

    def _tol_result(self, idx, score, raw_score):
        """The prediction dict of Tree of Life label ``idx``."""
        entry = self._tol_classes[idx]
        genus, epithet = entry.get("genus") or "", entry.get("species") or ""
        binomial = f"{genus} {epithet}" if genus and epithet and " " not in epithet else epithet
        species = entry.get("common_name") or binomial
        result = {
            "species": species,
            "score": score,
            "raw_score": raw_score,
            "auto_tag": f"auto:{species}",
            "confidence_tag": f"auto:confidence:{score:.2f}",
        }
        taxonomy = {}
        for rank in (
            "kingdom",
            "phylum",
            "class",
            "order",
            "family",
            "genus",
        ):
            if rank in entry and entry[rank]:
                taxonomy[rank] = entry[rank]
        if entry.get("species"):
            taxonomy["scientific_name"] = binomial
        if taxonomy:
            result["taxonomy"] = taxonomy
        return result

    @property
    def in_tree_of_life_mode(self):
        """True when no species list is loaded and every Tree of Life label is."""
        return getattr(self, "_mode", None) == "tol"

    def tree_of_life_check(self):
        """This classifier as the person/vehicle check reads it (:class:`TreeOfLifeCheck`)."""
        return TreeOfLifeCheck(self)

    def _tol_land_vertebrates(self):
        """Boolean array over the Tree of Life labels: which are land vertebrates."""
        mask = getattr(self, "_tol_land_vertebrate_mask", None)
        if mask is None:
            mask = np.fromiter(
                (
                    background_match.is_land_vertebrate(entry.get("class"), entry.get("genus"))
                    for entry in self._tol_classes
                ),
                dtype=bool, count=len(self._tol_classes),
            )
            self._tol_land_vertebrate_mask = mask
        return mask

    def _tree_of_life_summary(self, img_features):
        """The best Tree of Life label for an embedding, and its best rival of another kind.

        The label's prediction dict plus ``land_vertebrate`` (whether it is a
        bird, mammal, amphibian or reptile other than a human) and
        ``other_score`` / ``other_label``: the best cosine among the labels
        that are not land vertebrates and that label's name, None when every
        label is one.
        """
        raw_scores = (img_features @ self._txt_embeddings).flatten()
        probs = onnx_runtime.softmax(100.0 * raw_scores, axis=-1)
        top = int(np.argmax(raw_scores))
        land = self._tol_land_vertebrates()
        result = self._tol_result(top, float(probs[top]), float(raw_scores[top]))
        result["land_vertebrate"] = bool(land[top])
        result["other_score"] = result["other_label"] = None
        if not land.all():
            other = int(np.argmax(np.where(land, -np.inf, raw_scores)))
            entry = self._tol_classes[other]
            # Most Tree of Life entries give the species as its epithet
            # alone, which names nothing without the genus.
            genus, species = entry.get("genus") or "", entry.get("species") or ""
            binomial = species if not genus or species.startswith(genus) else f"{genus} {species}"
            result["other_score"] = float(raw_scores[other])
            result["other_label"] = entry.get("common_name") or binomial
        return result

    def classify(self, image, threshold=0.4):
        """Classify an image and return predictions above threshold.

        Args:
            image: file path (str) or PIL Image

        Returns:
            sequence of dicts with species, score, auto_tag, confidence_tag,
            best first: a list under a species list, a
            :class:`RankedPredictions` in Tree of Life mode
        """
        preds, _ = self.classify_with_embedding(image, threshold)
        return preds

    def classify_with_embedding(self, image, threshold=0.4):
        """Classify an image and return both predictions and the image embedding.

        Single forward pass -- computes the image embedding once, uses it for
        classification, and returns it for downstream use (e.g. similarity grouping).

        Args:
            image: file path (str) or PIL Image

        Returns:
            (predictions, embedding) where:
                predictions: sequence of dicts with species, score, auto_tag,
                    confidence_tag (see ``classify``)
                embedding: numpy float32 array (the normalized image embedding vector)
        """
        img_features = self._get_image_embedding(image)  # (1, embedding_dim)
        return self._classify_features(img_features, threshold)

    def _classify_features(self, img_features, threshold):
        """``(predictions, embedding)`` for one normalized image embedding."""
        embedding = img_features.flatten()

        # Cosine similarity: img_features @ txt_embeddings
        # img_features: (1, D), txt_embeddings: (D, num_labels)
        logits = 100.0 * (img_features @ self._txt_embeddings)  # (1, num_labels)
        probs = onnx_runtime.softmax(logits, axis=-1).flatten()
        # Undo the 100x logit scale to recover the cosine similarity itself.
        # The softmax below normalizes these away; kept here because the
        # un-normalized value is the only evidence about whether ANY label
        # fits, as opposed to which one fits least badly.
        raw_scores = logits.flatten() / 100.0

        if self._mode == "custom":
            results = self._build_custom_results(probs, threshold, raw_scores)
        else:
            results = self._build_tol_results(probs, threshold, raw_scores)
        background_score, background_prompt = self._background_match(img_features)
        if background_score is not None:
            # The same two values on every result: the match is a property
            # of the region, and ``raw_score`` already rides along per row.
            for result in results:
                result["background_score"] = background_score
                result["background_prompt"] = background_prompt
        return results, embedding

    def classify_batch_with_embedding(self, images, threshold=0.4):
        """Classify multiple PIL images.

        Processes each image individually through the ONNX image encoder.
        TODO: batch ONNX inference (stack preprocessed arrays along batch dim)
        would improve throughput for large classification jobs.

        Args:
            images: list of PIL Images
            threshold: minimum confidence to include

        Returns:
            list of (predictions, embedding) tuples
        """
        results = []
        for img in images:
            img_features = self._get_image_embedding(img)  # (1, D)
            results.append(self._classify_features(img_features, threshold))
        return results


class RankedPredictions(Sequence):
    """Predictions ranked best first, each built when it is read.

    The Tree of Life has about 870,000 labels and a classification at
    threshold 0 ranks all of them, while a caller reads the first few and
    the count. Building a dict for every label took about two seconds an
    image and several hundred megabytes, so this holds the ranked label
    indices and builds a prediction on first access. It reads like the list
    it stands for: length, truth value, indexing, slicing (a list) and
    iteration. A prediction is built once, so a value a caller sets on one
    is there when it is read again.
    """

    def __init__(self, order, build):
        self._order = order
        self._build = build
        self._built = {}

    def __len__(self):
        return len(self._order)

    def __getitem__(self, index):
        if isinstance(index, slice):
            return [self[i] for i in range(*index.indices(len(self._order)))]
        if index < 0:
            index += len(self._order)
        if not 0 <= index < len(self._order):
            raise IndexError("prediction index out of range")
        prediction = self._built.get(index)
        if prediction is None:
            prediction = self._built[index] = self._build(int(self._order[index]))
        return prediction

    def __eq__(self, other):
        if not isinstance(other, Sequence) or isinstance(other, (str, bytes)):
            return NotImplemented
        return len(self) == len(other) and all(
            mine == theirs for mine, theirs in zip(self, other, strict=True)
        )

    __hash__ = None

    def __repr__(self):
        return f"<RankedPredictions of {len(self)}>"


class TreeOfLifeCheck:
    """A Tree of Life classifier that answers with its best label alone.

    The person/vehicle check (``classify_job.candidate_subjects``) reads the
    best label and the best label of another kind, which a ranked list gives
    only by walking it past every land vertebrate. This offers the
    classifier's two calls and returns the region's summary
    (``Classifier._tree_of_life_summary``), which finds both scores directly,
    as its only prediction.
    """

    def __init__(self, classifier):
        self._classifier = classifier

    def classify_with_embedding(self, image, threshold=0):
        """``([summary], embedding)`` for one image; ``threshold`` is not applied."""
        img_features = self._classifier._get_image_embedding(image)
        return (
            [self._classifier._tree_of_life_summary(img_features)],
            img_features.flatten(),
        )

    def classify_batch_with_embedding(self, images, threshold=0):
        """One ``classify_with_embedding`` answer per image."""
        return [self.classify_with_embedding(image, threshold) for image in images]
