"""Shared model metadata for inference, installation and cache management."""

from bundled_data import load_bundled_json

_MANIFEST = load_bundled_json("model_manifest.json")
ONNX_REPO = _MANIFEST["repository"]
DEFAULT_MODEL_ID = _MANIFEST["default_classifier"]
# Download and delete both use this allowlist of pipeline model directories.
PIPELINE_MODELS = _MANIFEST["pipeline"]

# Tree of Life capability uses the source ID, which can differ from model_str.
# Readiness also requires the embedding and class files on disk.
TOL_SUPPORTED_MODEL_STRS = frozenset(
    model["source"] for model in _MANIFEST["classifiers"] if model["tree_of_life"]
)
# Keep the capability flag internal to preserve the public model list.
KNOWN_MODELS = [
    {key: value for key, value in model.items() if key != "tree_of_life"}
    for model in _MANIFEST["classifiers"]
]


def _directories(model_type):
    return {
        model["model_str"]: model["id"] for model in KNOWN_MODELS
        if model["model_type"] == model_type
    }


BIOCLIP_DIRECTORIES = _directories("bioclip")
TIMM_DIRECTORIES = _directories("timm")
