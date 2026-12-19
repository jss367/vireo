"""Shared model metadata for inference, installation and cache management."""

from bundled_data import load_bundled_json

_MANIFEST = load_bundled_json("model_manifest.json")
ONNX_REPO = _MANIFEST["repository"]
DEFAULT_MODEL_ID = _MANIFEST["default_classifier"]
# Download and delete both use this allowlist of pipeline model directories.
PIPELINE_MODELS = _MANIFEST["pipeline"]

# Every folder of ONNX_REPO Vireo may download: the classifiers' ``hf_subdir``
# and the pipeline models' ``subfolder``. Settings lists exactly these models,
# with their size on disk and a Delete button, so weights fetched from any
# other folder would fill the models folder with files nothing shows or removes.
LISTED_ONNX_SUBFOLDERS = frozenset(
    [model.get("hf_subdir", model["id"]) for model in _MANIFEST["classifiers"]]
    + [spec["subfolder"] for spec in PIPELINE_MODELS.values()]
)


class UnlistedModelError(ValueError):
    """A download from ONNX_REPO named a folder ``model_manifest.json`` does not list."""


def require_listed_download(repo_id: str, subfolder: str | None) -> None:
    """Refuse a download from ONNX_REPO outside the folders the manifest lists.

    A model downloaded on first use (the eye-keypoint models, MegaDetector,
    SAM2, DINOv2) needs a ``pipeline`` entry in ``model_manifest.json`` before
    it can be fetched, and that entry is what puts it in Settings. Other
    repositories are a user's own models, which Settings lists from
    ``models.json``.
    """
    if repo_id == ONNX_REPO and subfolder not in LISTED_ONNX_SUBFOLDERS:
        raise UnlistedModelError(
            f"{ONNX_REPO} folder {subfolder!r} is not listed in model_manifest.json; "
            "add it there so Settings shows and can delete the downloaded model."
        )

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
