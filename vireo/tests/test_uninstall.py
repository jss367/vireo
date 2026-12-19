"""Exercise the desktop helper only in isolated native and legacy layouts."""

import json
import os
from pathlib import Path

import models
import pytest
from app_paths import default_path, initialize_layout
from db import Database
from services import uninstall


def _file(path, data=b"test"):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(data)
    return path


@pytest.fixture
def home(tmp_path, monkeypatch, request):
    monkeypatch.setenv("HOME", str(tmp_path))
    if getattr(request, "param", None) == "legacy":
        (tmp_path / ".vireo").mkdir()
    initialize_layout()
    monkeypatch.setattr(models, "CONFIG_PATH", default_path("model_config"))
    monkeypatch.setattr(models, "DEFAULT_MODELS_DIR", default_path("models"))
    monkeypatch.setattr(uninstall, "send2trash", lambda paths: pytest.fail(f"Unexpected Trash request: {paths}"))
    with Database(default_path("database")):
        pass
    data = Path(default_path("data"))
    _file(data / "config.json", b"{}")
    return data


def _apply(preview, *categories):
    return uninstall.cleanup(json.dumps({"stamp": preview["stamp"], "selected": categories}))


@pytest.mark.parametrize("home", ["native", "legacy"], indirect=True)
def test_default_selection_preserves_personal_files_and_shared_cache(home, monkeypatch):
    from services import hf_cache

    monkeypatch.setattr(hf_cache, "removable_inventory", lambda: (["example"], 100))
    monkeypatch.setattr(hf_cache, "remove", lambda keys: pytest.fail("unexpected shared cleanup"))
    root = Path(default_path("models"))
    managed = _file(root / "megadetector-v6" / "model.onnx")
    classifier = _file(root / "bioclip-vit-b-16" / "image_encoder.onnx.data")
    custom = _file(root / "sam2-tiny" / "image_encoder.onnx")
    models.register_model("personal", "Mine", "mine", str(custom))
    thumbs = Path(default_path("thumbnails"))
    generated = [_file(thumbs / "3_raw.jpg"), _file(home / "previews" / "3_1920.jpg"),
                 _file(home / "previews" / "paired" / "3_1920_raw_aa33.jpg"),
                 _file(Path(default_path("embeddings")) / ("a" * 64 + ".npy"))]
    log = _file(home / "vireo.log")
    kept = [custom, _file(thumbs / "holiday.jpg"), _file(thumbs / "3.xmp"),
            _file(managed.parent / "personal.onnx"), _file(home / "backups" / "catalog.db"),
            _file(home / "staging" / "1.raw"), _file(home / "external-edits" / "1.jpg"),
            home / "config.json", home / "vireo.db", home / "models.json"]
    preview = uninstall.cleanup("preview")
    assert preview["sizes"]["models"] == 8
    assert preview["sizes"]["caches"] == 16
    assert preview["sizes"]["shared"] == 100
    assert "catalog" in preview["blocked"]
    for path in [managed, classifier, log, *generated]:
        assert path.exists()
    assert _apply(preview, "models", "caches", "logs")["ok"]
    assert all(not path.exists() for path in [managed, classifier, log, *generated])
    assert all(path.exists() for path in kept)
    assert uninstall.cleanup("preview")["sizes"]["models"] == 0


def test_catalog_trash_only_after_close(home, monkeypatch):
    sent = []
    def trash(paths):
        assert not Path(default_path("database") + "-wal").exists()
        sent.extend(paths)
    monkeypatch.setattr(uninstall, "send2trash", trash)
    thumb = _file(Path(default_path("thumbnails")) / "1.jpg")
    preview = uninstall.cleanup("preview")
    with pytest.raises(ValueError, match="image caches"):
        _apply(preview, "catalog")
    assert not sent and thumb.exists()
    _apply(preview, "catalog", "caches")
    assert sent == [str(home / "vireo.db"), str(home / "config.json")]


@pytest.mark.parametrize("folder", uninstall.MEDIA)
def test_new_work_blocks_catalog_before_any_cleanup(home, folder):
    log = _file(home / "vireo.log")
    preview = uninstall.cleanup("preview")
    work = _file(home / folder / "work")
    with pytest.raises(ValueError, match="preserve work"):
        _apply(preview, "logs", "catalog")
    assert log.exists() and work.exists()


def test_stale_plan_unknown_selection_and_live_server_refused(home, monkeypatch):
    thumb = _file(Path(default_path("thumbnails")) / "1.jpg")
    preview = uninstall.cleanup("preview")
    with pytest.raises(ValueError, match="categories"):
        _apply(preview, "caches", "../external-edits")
    thumb.write_bytes(b"changed")
    with pytest.raises(ValueError, match="Storage changed"):
        _apply(preview, "caches")
    monkeypatch.setattr(uninstall.runtime, "acquire_single_instance", lambda pid: ("conflict", {}))
    with pytest.raises(ValueError, match="servers"):
        _apply(preview, "caches")
    assert thumb.read_bytes() == b"changed"


def test_linked_cache_is_never_traversed(home):
    external = _file(home / "personal" / "1.jpg")
    thumbs = Path(default_path("thumbnails"))
    thumbs.parent.mkdir(exist_ok=True, parents=True)
    try:
        thumbs.symlink_to(external.parent, target_is_directory=True)
    except OSError:
        pytest.skip("Directory symlink unavailable")
    preview = uninstall.cleanup("preview")
    assert "caches" in preview["blocked"]
    with pytest.raises(ValueError, match="linked"):
        _apply(preview, "caches")
    assert external.exists()


def test_shared_removal_refusal_preserves_catalog(home, monkeypatch):
    monkeypatch.setattr(uninstall, "supported", lambda: True)
    monkeypatch.setattr(uninstall.hf_cache, "removable_inventory", lambda: (["entry"], 55))
    def fail(keys):
        assert keys == ["entry"]
        return {"failed": [{"error": "busy"}]}
    monkeypatch.setattr(uninstall.hf_cache, "remove", fail)
    with pytest.raises(OSError, match="busy"):
        _apply(uninstall.cleanup("preview"), "shared", "catalog")


def test_cli_preview(home, capsys, monkeypatch):
    from app import main

    monkeypatch.setattr("sys.argv", ["vireo-server", "--uninstall-cleanup", "preview"])
    with pytest.raises(SystemExit) as result:
        main()
    assert result.value.code == 0
    preview = json.loads(capsys.readouterr().out)
    assert preview["catalog"] == str(home / "vireo.db")
    assert len(preview["stamp"]) == 64
    assert not os.path.exists(default_path("log"))


def test_photo_source_overlap_blocks_cleanup(home, monkeypatch):
    from repositories.storage import StorageRepository

    thumb = _file(Path(default_path("thumbnails")) / "1.jpg")
    monkeypatch.setattr(StorageRepository, "source_folder_paths", lambda self: [str(thumb.parent)])
    preview = uninstall.cleanup("preview")
    assert "caches" in preview["blocked"]
    with pytest.raises(ValueError, match="shared folder"):
        _apply(preview, "caches")
    assert thumb.exists()


def test_pending_metadata_blocks_catalog_even_after_preview(home, monkeypatch):
    from repositories.storage import StorageRepository

    preview = uninstall.cleanup("preview")
    monkeypatch.setattr(StorageRepository, "has_pending_changes", lambda self: True)
    with pytest.raises(ValueError, match="pending metadata"):
        _apply(preview, "catalog")
    assert (home / "vireo.db").is_file()
