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

import auto_tone  # noqa: E402
from camera_denoise import resolve_profile  # noqa: E402
from image_edits import EDIT_MATH_VERSION, apply_recipe_to_loaded_image  # noqa: E402
from image_loader import RAW_DECODE_ALIGNED, RAW_DECODE_LINEAR, load_image  # noqa: E402
from local_masks import snapshot_pixels  # noqa: E402
from publication_detail import refine_detail  # noqa: E402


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
    for name, point in case.get("inspection", {}).items():
        if not name.isidentifier():
            raise ValueError("Use a simple name for each inspection patch")
        Image.fromarray(_patch(image, point, 384)).save(f"{prefix}-{name}.png")
    return result, rgb


def _render(case, src, mask, metadata, amount):
    recipe = case.get("recipe", {})
    controls = {**recipe.get("adjustments", {}), "denoise_mode": "camera", "noise_reduction": amount}
    return apply_recipe_to_loaded_image(
        src, {**recipe, "adjustments": controls}, max_size=case.get("max_size"),
        local_mask=mask, camera_metadata=metadata, native_size=src.size,
    )


def _subject_tone(case, src, mask, path, profile, prefix, failures):
    """Refit Subject from RAW. Hold only framing, mask and denoising fixed."""
    target = case["subject_tone"]
    reference = case["approved"]
    details = {k: v for k, v in reference["adjustments"].items() if k in ("noise_reduction", "denoise_mode")}
    local = reference.get("local", {"mask": case["snapshot"]})
    if local.get("ranges") or any(set(r["adjustments"]) - {"noise_reduction"} for r in local.get("regions", [])):
        raise ValueError("Subject tone requires a reference without local tone edits")
    recipe = {"crop": reference.get("crop"), "adjustments": details, "local": local}
    preview = load_image(path, max_size=auto_tone.SOURCE_LONG_EDGE, raw_decode=RAW_DECODE_LINEAR)
    _check_source(preview, False)
    with preview:
        fit = auto_tone.fit_loaded_image(
            preview, recipe, native_size=src.size, mask=mask, style="subject", camera_metadata=profile,
        )
    if fit["subject_source"] != "mask":
        raise ValueError("Subject tone lost the reference mask")
    recipe["adjustments"] = {**details, **fit["adjustments"]}
    if fit.get("subject_ranges"):
        recipe["local"] = {**local, "ranges": fit["subject_ranges"]}
    with apply_recipe_to_loaded_image(
        src, recipe, local_mask=mask, camera_metadata=profile, native_size=src.size,
    ) as rendered:
        if list(rendered.size) != case["size"]:
            raise ValueError("Subject tone framing changed")
        Image.fromarray(_patch(rendered, case["detail"], 384)).save(f"{prefix}-subject.png")
        rgb = np.asarray(rendered.convert("RGB"), dtype=np.float32)
    luma = rgb @ np.array([.2126, .7152, .0722], dtype=np.float32)
    values = {}
    for name, patch in target["patches"].items():
        x, y, width, height = patch["box"]
        if x < 0 or y < 0 or width <= 0 or height <= 0 or x + width > luma.shape[1] or y + height > luma.shape[0]:
            raise ValueError(f"Invalid subject tone patch: {name}")
        value = float(luma[y:y + height, x:x + width].mean())
        values[name] = value
        if not patch["min"] <= value <= patch["max"]:
            failures.append(f"Subject tone brightness changed in {name}")
    pale = float(np.mean(luma >= 0.98 * 255))
    if pale > target["max_near_white"]:
        failures.append("Subject tone washed out the background")
    return {"recipe": recipe, "brightness": values, "near_white": pale}


def _publication(case, root, out, index, path, profile, result):
    """Replay the actual automatic detail decision, keeping framing and tone fixed."""
    if case.get("sha256", result["sha256"]) != result["sha256"]:
        raise ValueError(f"Original changed for case {index}")
    snapshot = case["snapshot"]
    path_mask = root / case["mask"]
    if hashlib.sha1(path_mask.read_bytes()).hexdigest()[:12] != snapshot["ref"]:
        raise ValueError(f"Mask changed for case {index}")
    with Image.open(path_mask) as saved:
        mask = snapshot_pixels(saved)
    before = case["recipe"]
    failures = []
    src = load_image(path, max_size=None, raw_decode=RAW_DECODE_LINEAR)
    _check_source(src, False)
    with src, mask:
        automatic = refine_detail(src, before, profile, mask, lambda: snapshot)
        result["recipe"] = automatic
        if case.get("unchanged") and automatic != before:
            failures.append("Unexpected change to a clean photo")
        variants = {"before": before, "automatic": automatic}
        if "approved" in case:
            variants["approved"] = case["approved"]
        for label, recipe in variants.items():
            if recipe.get("crop") != before.get("crop"):
                raise ValueError("Use identical framing for all detail comparisons")
            if recipe.get("local", {}).get("mask", snapshot)["ref"] != snapshot["ref"]:
                raise ValueError("Local adjustment uses another mask")
            with apply_recipe_to_loaded_image(
                src, recipe, local_mask=mask, camera_metadata=profile, native_size=src.size,
            ) as rendered:
                if "size" in case and list(rendered.size) != case["size"]:
                    raise ValueError(f"Framing changed for case {index}")
                row, detail = _measure(rendered, case, out / f"{index:02}-{label}")
            result[label] = row
            if label == "before":
                reference = detail
                continue
            ratio = row["edge_ratio"] = edge_ratio(reference, detail)
            if "min_edge_ratio" in case and (ratio is None or ratio < case["min_edge_ratio"]):
                failures.append(f"{label} lost edge contrast")
            if "max_chroma_ratio" in case:
                base = result["before"]["chroma_rms"]
                if not base or row["chroma_rms"] > case["max_chroma_ratio"] * base:
                    failures.append(f"{label} left excess color noise")
        if "subject_tone" in case:
            result["subject_tone"] = _subject_tone(case, src, mask, path, profile, out / f"{index:02}", failures)
    result["failures"] = failures
    return result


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
    if "snapshot" in case:
        return _publication(case, root, out, index, path, profile, result)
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

    if any(row.get("failures") for row in report["results"]):
        raise SystemExit("RAW rendering regression. Inspect results.json and the native crops.")


if __name__ == "__main__":
    main()
