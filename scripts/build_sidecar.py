#!/usr/bin/env python3
"""Build the Vireo sidecar binary for Tauri.

Usage:
    python scripts/build_sidecar.py [--ci]

Produces src-tauri/binaries/vireo-server-<target-triple> and, on macOS,
the matching Frameworks and Resources under dist/macos-sidecar/.
"""
import argparse
import os
import platform
import shutil
import subprocess
import sys
from pathlib import Path


def check_raw_decoder():
    from scripts.build_rawpy_snapshot import check_installation

    check_installation()


def assert_no_evaluation_modules(binary_path):
    """Inspect archive indexes without unpacking the app or running experiments."""
    from PyInstaller.archive.readers import CArchiveReader

    archive = CArchiveReader(str(binary_path))
    names = list(archive.toc)
    for name, entry in archive.toc.items():
        if entry[-1] == "z":  # PyInstaller's embedded Python module archive
            names.extend(archive.open_embedded_archive(name).toc)
    unexpected = [name for name in names if "encounter_eval" in name or "encounter-evaluation" in name]
    if unexpected:
        raise RuntimeError(f"Developer evaluation code leaked into the app: {unexpected}")


def assert_native_detail_bundled(binary_path):
    """Desktop builds must ship the accelerator, even though source installs may omit it."""
    from PyInstaller.archive.readers import CArchiveReader

    names = CArchiveReader(str(binary_path)).toc
    if not any(name.replace("\\", "/").startswith("vireo/_native_detail.") for name in names):
        raise RuntimeError("The sidecar is missing vireo._native_detail")


def sign_binary(binary_path, entitlements_path=None):
    """Sign the binary with the hardened runtime for macOS notarization."""
    if platform.system() != "Darwin":
        return

    identity = os.environ.get("APPLE_SIGNING_IDENTITY")
    if not identity:
        print("WARNING: APPLE_SIGNING_IDENTITY not set, skipping code signing")
        return

    cmd = [
        "codesign",
        "--sign", identity,
        "--options", "runtime",       # Enable hardened runtime
        "--timestamp",                # Use Apple's timestamp server
        "--force",                    # Replace any existing signature
    ]
    if entitlements_path and os.path.exists(entitlements_path):
        cmd.extend(["--entitlements", entitlements_path])
    cmd.append(binary_path)

    print(f"Signing: {' '.join(cmd)}")
    subprocess.run(cmd, check=True)
    print(f"Signed: {binary_path}")

    # Verify the signature
    subprocess.run(
        ["codesign", "--verify", "--verbose", binary_path],
        check=True,
    )
    print(f"Signature verified: {binary_path}")


def get_target_triple():
    """Get the Rust target triple for the current platform."""
    result = subprocess.run(
        ["rustc", "--print", "host-tuple"],
        capture_output=True, text=True,
    )
    return result.stdout.strip()


def write_build_commit(repo_root):
    """Stamp the sidecar once; the desktop shell consumes the same build stamp."""
    root = subprocess.run(
        ["git", "rev-parse", "--show-toplevel"], cwd=repo_root,
        check=True, capture_output=True, text=True,
    )
    if Path(root.stdout.strip()).resolve() != Path(repo_root).resolve():
        raise ValueError("Build sources must be the root of their own Git checkout")
    result = subprocess.run(
        ["git", "rev-parse", "HEAD"], cwd=repo_root,
        check=True, capture_output=True, text=True,
    )
    commit = result.stdout.strip()
    if len(commit) != 40 or any(c not in "0123456789abcdef" for c in commit):
        raise ValueError("Git did not return a full build commit")
    destination = Path(repo_root) / "build" / "build-commit.txt"
    destination.parent.mkdir(parents=True, exist_ok=True)
    destination.write_text(commit + "\n")
    return destination


def build_macos_sidecar(repo_root, pyinstaller_args):
    """Stage a console server with signed libraries and resources for the outer app."""
    python_module = [sys.executable, "-m"]
    # BUNDLE builds Apple's Frameworks/Resources layout and the relative
    # links between them. Generate a console spec so the server keeps
    # its CLI, stdio MCP transport, and subprocess behavior.
    staging = repo_root / "dist" / "macos-sidecar"
    spec_args = ["--specpath", str(staging)]
    identity = os.environ.get("APPLE_SIGNING_IDENTITY")
    if identity:
        spec_args.extend(["--codesign-identity", identity])
    subprocess.run(
        [*python_module, "PyInstaller.utils.cliutils.makespec", *spec_args, *pyinstaller_args],
        cwd=repo_root, check=True,
    )
    spec = staging / "vireo-server.spec"
    with spec.open("a", encoding="utf-8") as stream:
        stream.write("\napp = BUNDLE(coll, name='vireo-server.app', bundle_identifier='com.vireo.server')\n")
    subprocess.run(
        [*python_module, "PyInstaller", "--noconfirm", "--distpath", str(staging),
         "--workpath", str(staging / "work"), str(spec)],
        cwd=repo_root, check=True,
    )
    contents = staging / "vireo-server.app" / "Contents"
    src = contents / "MacOS" / "vireo-server"
    if not any((contents / "Frameworks" / "vireo").glob("_native_detail.*.so")):
        raise RuntimeError("The sidecar is missing vireo._native_detail")
    if any(contents.rglob("*encounter_eval*")) or any(contents.rglob("*encounter-evaluation*")):
        raise RuntimeError("Developer evaluation code leaked into the sidecar bundle")
    return src


def main():
    """Bundle and sign the server with the synchronized release manifest."""
    parser = argparse.ArgumentParser(description="Build sidecar binary")
    parser.add_argument(
        "--ci", action="store_true",
        help="Apply CI optimizations (strip debug symbols, exclude test packages)",
    )
    args = parser.parse_args()

    repo_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    # Fail before a lengthy build if the optional source-install build failed.
    sys.path.insert(0, repo_root)
    check_raw_decoder()
    from vireo._native_detail import Filters

    Filters(1)
    target = get_target_triple()
    print(f"Building sidecar for target: {target}")

    # Platform-specific path separator for --add-data
    sep = ";" if platform.system() == "Windows" else ":"
    vireo_dir = os.path.join(repo_root, "vireo")

    build_commit = write_build_commit(repo_root)

    is_macos = platform.system() == "Darwin"
    pyinstaller_args = [
        "--onedir" if is_macos else "--onefile",
        "--name", "vireo-server",
        "--runtime-hook", os.path.join(repo_root, "scripts", "pyinstaller_hooks", "startup.py"),
        "--additional-hooks-dir", os.path.join(repo_root, "scripts", "pyinstaller_hooks"),
        "--paths", vireo_dir,
        "--paths", repo_root,
        "--hidden-import", "vireo._native_detail",
        # Offline experiments have a separate environment/package. Exclude them
        # for local and release builds even if installed in the build environment.
        "--exclude-module", "encounter_eval",
        # Release metadata is synchronized with the desktop manifests before
        # building. Frozen servers cannot rely on installed Python metadata.
        "--add-data", f"{os.path.join(repo_root, 'pyproject.toml')}{sep}.",
        "--add-data", f"{build_commit}{sep}.",
        *(arg for skill in sorted((Path(repo_root) / "skills").glob("vireo-*/SKILL.md"))
          for arg in ("--add-data", f"{skill}{sep}skills/{skill.parent.name}")),
        # Bundle Flask templates and static assets — destinations are
        # relative to _MEIPASS, and Flask resolves them relative to
        # os.path.dirname(__file__) which is _MEIPASS for the entry script.
        "--add-data", f"{os.path.join(vireo_dir, 'templates')}{sep}templates",
        "--add-data", f"{os.path.join(vireo_dir, 'static')}{sep}static",
        "--add-data", f"{os.path.join(vireo_dir, 'site_render', 'guide_assets')}{sep}site_render/guide_assets",
        # Packaged data (taxonomy scientific-name synonyms) — taxonomy.py
        # resolves it relative to os.path.dirname(__file__) too.
        "--add-data", f"{os.path.join(vireo_dir, 'data')}{sep}data",
        "--hidden-import", "config",
        "--hidden-import", "db",
        "--hidden-import", "jobs",
        "--hidden-import", "scanner",
        "--hidden-import", "classifier",
        "--hidden-import", "classify_job",
        # A package: collect every submodule, including ones only tests and
        # function-local imports reach.
        "--collect-submodules", "classify_job",
        "--hidden-import", "thumbnails",
        "--hidden-import", "pipeline",
        "--hidden-import", "audit",
        "--hidden-import", "sync",
        "--hidden-import", "importer",
        "--hidden-import", "labels",
        "--hidden-import", "taxonomy",
        "--hidden-import", "models",
        "--hidden-import", "quality",
        "--hidden-import", "sharpness",
        "--hidden-import", "culling",
        "--hidden-import", "selection",
        "--hidden-import", "encounters",
        "--hidden-import", "grouping",
        "--hidden-import", "masking",
        "--hidden-import", "scoring",
        "--hidden-import", "compare",
        "--hidden-import", "panorama",
        "--hidden-import", "hdr_merge",
        "--hidden-import", "cv2",
        "--hidden-import", "dino_embed",
        "--hidden-import", "image_loader",
        "--hidden-import", "float_image",
        "--hidden-import", "tifffile",
        "--copy-metadata", "tifffile",
        "--hidden-import", "bursts",
        "--hidden-import", "detector",
        "--hidden-import", "timm_classifier",
        "--hidden-import", "text_encoder",
        "--hidden-import", "xmp",
        # Camera-clock audit; tzfpy carries its zone boundaries compiled in.
        "--hidden-import", "camera_clock",
        "--hidden-import", "time_zones",
        "--hidden-import", "tzfpy",
        "--hidden-import", "catalog",
        # ``vireo-server --mcp``: the MCP server and the SDK it is built on.
        # hook-mcp.py collects the SDK without importing its optional CLI.
        "--hidden-import", "mcp_server",
        # ONNX Runtime and related libraries
        "--hidden-import", "onnx_runtime",
        "--hidden-import", "onnxruntime",
        "--hidden-import", "tokenizers",
    ]

    if platform.system() in {"Windows", "Darwin"}:
        # ExifTool is the metadata backbone, not an optional integration.  A
        # desktop install cannot assume it exists on PATH, so include the
        # pinned, checksum-verified official distribution in the bundled
        # sidecar on Windows and macOS. metadata.py resolves it from
        # PyInstaller's _MEIPASS.
        from fetch_exiftool import fetch

        exiftool_dir = fetch(Path(repo_root) / "build" / "vendor" / "exiftool")
        pyinstaller_args += [
            "--add-data", f"{exiftool_dir}{sep}vendor/exiftool",
        ]

    if args.ci:
        # Exclude packages that bloat the binary but aren't needed at runtime
        pyinstaller_args += [
            "--exclude-module", "tkinter",
            "--exclude-module", "matplotlib",
            "--exclude-module", "notebook",
            "--exclude-module", "jupyter",
            "--exclude-module", "IPython",
            # Safety: prevent accidental bundling of PyTorch via transitive deps
            "--exclude-module", "torch",
            "--exclude-module", "torchvision",
            "--exclude-module", "lightning",
        ]
        # --strip only on macOS (Mach-O). On Windows it corrupts system
        # DLLs; on Linux it breaks ELF page alignment of scipy's bundled
        # OpenBLAS (libscipy_openblas64_), causing ImportError at startup.
        if platform.system() == "Darwin":
            pyinstaller_args.append("--strip")

    pyinstaller_args.append(os.path.join(repo_root, "vireo", "app.py"))

    if is_macos:
        src = build_macos_sidecar(Path(repo_root), pyinstaller_args)
    else:
        subprocess.run([sys.executable, "-m", "PyInstaller", *pyinstaller_args], cwd=repo_root, check=True)
        src = Path(repo_root) / "dist" / ("vireo-server.exe" if platform.system() == "Windows" else "vireo-server")
        assert_native_detail_bundled(src)

    assert_no_evaluation_modules(src)

    dest_dir = os.path.join(repo_root, "src-tauri", "binaries")
    os.makedirs(dest_dir, exist_ok=True)

    dest_name = f"vireo-server-{target}"
    if platform.system() == "Windows":
        dest_name += ".exe"
    dest = os.path.join(dest_dir, dest_name)

    shutil.copy2(src, dest)
    os.chmod(dest, 0o755)

    # Report size
    size_mb = os.path.getsize(dest) / (1024 * 1024)
    print(f"Sidecar binary: {dest} ({size_mb:.1f} MB)")

    # Sign the sidecar with hardened runtime
    entitlements = os.path.join(repo_root, "src-tauri", "Entitlements.plist")
    sign_binary(dest, entitlements)


if __name__ == "__main__":
    main()
