#!/usr/bin/env python3
"""Compare linear RAW development with the embedded camera JPEG on a private corpus."""

import argparse
import hashlib
import json
import subprocess
import sys
from pathlib import Path

import cv2
import numpy as np
from PIL import Image

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "vireo"))

from camera_denoise import resolve_profile  # noqa: E402
from image_edits import EDIT_MATH_VERSION, apply_recipe_to_loaded_image  # noqa: E402
from image_loader import RAW_DECODE_ALIGNED, RAW_DECODE_LINEAR, load_image  # noqa: E402
from local_masks import snapshot_pixels  # noqa: E402


def _patch(image, point, size):
    x, y = (round(f * n) for f, n in zip(point, image.size, strict=True))
    r = size // 2
    if x < r or y < r or x + r > image.size[0] or y + r > image.size[1]:
        raise ValueError(f"{size}px patch at {point} exceeds the rendered crop")
    with image.crop((x - r, y - r, x + r, y + r)) as patch:
        return np.asarray(patch.convert("RGB"))


def chroma_residual(rgb):
    """Fine color variation, in 8-bit units. Meaningful only on a smooth patch."""
    planes = cv2.cvtColor(rgb, cv2.COLOR_RGB2YCrCb).astype(np.float32)
    residual = planes - cv2.GaussianBlur(planes, (0, 0), 5)
    return round(float(np.sqrt(np.mean(residual[..., 1:] ** 2))), 3)


def edge_ratio(before, after):
    """Compare the strongest edges in the same RAW crop with the filter on and off."""
    def gradient(patch):
        gray = cv2.cvtColor(patch, cv2.COLOR_RGB2GRAY).astype(np.float32)
        smoothed = cv2.GaussianBlur(gray, (0, 0), 1.5)
        return np.hypot(cv2.Sobel(smoothed, -1, 1, 0), cv2.Sobel(smoothed, -1, 0, 1))

    reference = gradient(before)
    edges = reference > np.percentile(reference, 97)
    if not edges.any():
        return None
    return round(float(gradient(after)[edges].sum() / reference[edges].sum()), 4)


def _check_source(image, camera):
    if camera:
        if image is None or image.info.get("vireo_aligned_rendition") != "embedded-preview":
            raise ValueError("No near-full embedded camera JPEG")
    elif getattr(image, "encoding", None) != "linear":
        raise ValueError("Sensor decode failed or fell back to a JPEG")


def _measure(image, case, prefix):
    result = {"size": image.size}
    rgb = _patch(image, case["detail"], 384)
    Image.fromarray(rgb).save(f"{prefix}-detail.png")
    if "smooth" in case:
        flat = _patch(image, case["smooth"], 128)
        Image.fromarray(flat).save(f"{prefix}-smooth.png")
        result["chroma_rms"] = chroma_residual(flat)
    return result, rgb


def _render(case, src, mask, metadata, amount):
    recipe = case.get("recipe", {})
    controls = {**recipe.get("adjustments", {}), "denoise_mode": "camera", "noise_reduction": amount}
    return apply_recipe_to_loaded_image(
        src, {**recipe, "adjustments": controls}, max_size=case.get("max_size"),
        local_mask=mask, camera_metadata=metadata, native_size=src.size,
    )


def benchmark(case, root, out, index):
    path = (root / case["source"]).resolve()
    exif, = json.loads(subprocess.check_output(
        ["exiftool", "-j", "-n", "-Make", "-Model", "-ISO", str(path)]
    ))
    profile = resolve_profile(exif_data=exif)
    if not profile["iso"]:
        raise ValueError(f"Missing ISO on case {index}")
    result = {"case": index, "iso": profile["iso"], "model": profile["camera_model"],
              "profile": profile["match"], "sha256": hashlib.sha256(path.read_bytes()).hexdigest()}
    mask = None
    local = case.get("recipe", {}).get("local")
    if local:
        if local.get("background_denoise") or any(
            "noise_reduction" in r["adjustments"] for r in local.get("regions", [])
        ):
            raise ValueError("Remove local noise reduction for an isolated comparison")
        with Image.open(root / case["mask"]) as saved:
            mask = snapshot_pixels(saved)
    for camera in (True, False):
        mode = RAW_DECODE_ALIGNED if camera else RAW_DECODE_LINEAR
        src = load_image(path, max_size=None, raw_decode=mode)
        _check_source(src, camera)
        with src:
            for label, amount in ([("jpeg", 0)] if camera else [("off", 0), ("camera", 100)]):
                with _render(case, src, mask, profile, amount) as rendered:
                    result[label], detail = _measure(rendered, case, out / f"{index:02}-{label}")
                    if label == "off":
                        reference = detail
                    elif label == "camera":
                        result["raw_edge_ratio"] = edge_ratio(reference, detail)
    return result


def main():
    import rawpy

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("manifest", type=Path, help="JSON list of sources, detail and optional smooth patch centers")
    parser.add_argument("output", type=Path, help="New private directory for crops and measurements")
    parser.add_argument("--root", type=Path, help="Base for source and mask paths, defaults to manifest directory")
    args = parser.parse_args()
    cases = json.loads(args.manifest.read_text(encoding="utf-8"))
    if not cases:
        parser.error("The manifest must include at least one case")
    args.output.mkdir(mode=0o700, parents=True, exist_ok=False)
    report = {"edit_math_version": EDIT_MATH_VERSION, "libraw": rawpy.libraw_version,
              "opencv": cv2.__version__, "manifest_sha256": hashlib.sha256(args.manifest.read_bytes()).hexdigest(),
              "results": []}
    for index, case in enumerate(cases, 1):
        row = benchmark(case, args.root or args.manifest.parent, args.output, index)
        print(json.dumps(row), flush=True)
        report["results"].append(row)
    (args.output / "results.json").write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
