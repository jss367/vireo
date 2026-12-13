"""Contracts for reference data used in catalog repairs, downloads and inference."""

import re

import pytest
from bundled_data import load_bundled_json


def test_duplicate_json_keys_cannot_silently_replace_records(tmp_path):
    path = tmp_path / "duplicate.json"
    path.write_text('{"groups": {"birds": 1, "birds": 2}}', encoding="utf-8")
    with pytest.raises(ValueError, match=r"duplicate.json.*Duplicate key 'birds'"):
        load_bundled_json(str(path))


def test_corrections_document_the_evidence_for_catalog_repairs():
    for record in load_bundled_json("common_name_corrections.json"):
        assert record["reason"].strip()
        assert record["sources"] and all(url.startswith("https://") for url in record["sources"])


def test_only_normalized_corrections_affect_repair_and_cache_identity(monkeypatch):
    import species_identity
    from taxonomy import _index_corrections

    record = load_bundled_json("common_name_corrections.json")[0]

    def identity(**fields):
        index = _index_corrections([record | fields])
        monkeypatch.setattr(species_identity, "COMMON_NAME_CORRECTIONS", index)
        return species_identity.resolution_identity()

    original = identity(names=["Alias", "Other"])
    assert identity(names=["other", "ALIAS"], reason="Edited", sources=["https://example.org"]) == original
    assert identity(names=["Alias"]) != original
    assert identity(names=["Alias", "Other"], taxon_id=record["taxon_id"] + 1) != original


@pytest.mark.parametrize("change", [
    {"taxon_id": True}, {"taxon_id": -1}, {"scientific_name": " "},
    {"names": "alias"}, {"names": []}, {"names": ["''"]},
    {"names": ["Robin", " robin "]},
])
def test_invalid_correction_cannot_drive_repairs(change):
    from taxonomy import _index_corrections

    record = load_bundled_json("common_name_corrections.json")[0]
    with pytest.raises(ValueError):
        _index_corrections([record | change])


def test_imagenet_templates_preserve_embedding_identity():
    from classifier import OPENAI_IMAGENET_TEMPLATE, _prompt_template_identity

    assert len(OPENAI_IMAGENET_TEMPLATE) == 80
    assert all(template("{a label}").count("{a label}") == 1 for template in OPENAI_IMAGENET_TEMPLATE)
    # Digest of the original ordered set of 80 callable templates.
    assert _prompt_template_identity()["sha256"] == (
        "c0afd5014568446cdda9e8b8d4e8660e32da2f684e05a5fd1489b6abe9305877"
    )


def test_model_directories_are_unique_and_match_the_download_manifest():
    import classifier
    import model_manifest as manifest
    import text_encoder
    import timm_classifier

    assert classifier._MODEL_DIR_MAP is text_encoder._MODEL_DIR_MAP
    maps = {"bioclip": classifier._MODEL_DIR_MAP, "timm": timm_classifier._MODEL_DIR_MAP}
    ids = {model["id"] for model in manifest.KNOWN_MODELS}
    assert manifest.DEFAULT_MODEL_ID in ids
    assert len(ids) == len(manifest.KNOWN_MODELS)
    assert sum(map(len, maps.values())) == len(ids)
    for model in manifest.KNOWN_MODELS:
        assert maps[model["model_type"]][model["model_str"]] == model["id"]
    # The first BioCLIP has a distinct Tree of Life source identifier.
    assert "hf-hub:imageomics/bioclip" in manifest.TOL_SUPPORTED_MODEL_STRS
    assert "ViT-B-16" not in manifest.TOL_SUPPORTED_MODEL_STRS


def test_download_and_removal_paths_are_single_components():
    from model_manifest import KNOWN_MODELS, PIPELINE_MODELS

    def check_paths(model_id, folder, model):
        files = model["files"] + model.get("optional_files", [])
        assert files and len(files) == len(set(files))
        for component in [model_id, folder, *files]:
            assert re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9_.-]*", component)

    for model in KNOWN_MODELS:
        check_paths(model["id"], model["hf_subdir"], model)
    for model_id, model in PIPELINE_MODELS.items():
        check_paths(model_id, model["subfolder"], model)


def test_group_and_camera_lookup_keys():
    from camera_denoise import _MAKERS, _key
    from labels import TAXON_GROUPS
    from taxonomy import DEFAULT_INFORMAL_GROUPS

    assert len({group["id"] for group in TAXON_GROUPS.values()}) == len(TAXON_GROUPS)
    for group in TAXON_GROUPS.values():
        assert group["id"] > 0 and group["name"]
        assert bool(group.get("class")) != bool(group.get("kingdom"))
    for taxa in DEFAULT_INFORMAL_GROUPS.values():
        assert taxa and len(taxa) == len(set(taxa)) and all(taxa)
    for alias, maker in _MAKERS.items():
        assert alias == _key(alias) and maker == _key(maker)
