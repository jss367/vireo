# Camera-aware denoising

In the photo editor, open **Detail**, choose **Camera-aware** under
**Denoise method**, and increase **Denoise**. Inspect the result at 100% zoom
before saving. Zero leaves noise reduction off. **Reset Detail** restores
standard denoising and clears the detail adjustments.

The editor shows the detected camera and ISO, and whether it found matching
measurements. The bundled database contains measurements for 427 camera
models from darktable. Intermediate ISO values interpolate between measured
values; values outside a camera's measured range use the nearest endpoint
and are identified in the editor. Camera models match exactly after common
manufacturer prefixes, spacing, and punctuation are normalized. Unknown
cameras and missing ISO use noise estimated from the image itself.

Camera-aware denoising uses OpenCV non-local means to reduce luminance and
color noise before sharpening. It estimates noise from small patches in the
render and uses the camera measurements as a bounded guide. This is important
because a developed image's noise changes with demosaicing, camera processing,
exposure edits, and resizing. Copying a recipe or applying a preset resolves
the destination photo's camera and ISO; it never copies the source camera's
profile. Subject/background Denoise adjustments use the selected method too.

Adjacent pixels in a demosaiced RAW can share the same color error. A
measurement over just two adjacent pixels can miss most of that error.
Vireo measures differences at one and five pixels in each channel, limiting
the wider measurement where the fine one shows little noise. It gives color
differences a wider tolerance than brightness differences so the filter can
smooth color speckles while preserving fine luminance texture.

The mode works in previews, thumbnails, exports, and external-editor handoffs.
Existing recipes retain the standard denoiser unless explicitly changed.
Processing is local and requires no model download. Full-resolution exports
are slower than standard denoising; processing uses overlapping tiles to
bound temporary memory. Smaller previews estimate their own remaining noise,
so a full-resolution inspection is the best guide to fine detail.

## Smooth the background while protecting the subject

In **Local (Subject / Background)**, increase **Smooth background** for extra
camera-aware denoising outside the subject. The control starts at **Off**;
return it to zero to remove only this effect. It requires a subject mask.
**Show Protection** displays the area protected from this extra smoothing.
Use the existing brush controls to correct the mask, and **Save Changes** to
keep the edit. Undo, presets, previews, and exports retain the setting.

This pass runs after existing edits and preserves the rendered pixels inside
the protected area. Automatic masks have enclosed holes filled to protect
dark eyes and facial details. A small margin and an outward fade soften the
boundary without reducing protection inside the subject. Feather extends
that fade. Manually corrected masks retain their painted holes. Protection
depends on the mask, so check fine feathers and other important details at
100% zoom. Missing, misaligned, or empty masks disable the extra smoothing.

This control uses the existing camera-aware filter, including its image-noise
fallback. The experimental neural RAW denoiser is not part of this feature.

## Automatic publication edits

After choosing a crop and tone, Vireo checks small areas of smooth background
at the original resolution. If it finds visible grain, it renders the chosen
crop with the existing adjustments. It then tests **Smooth background** on
those areas using the same noise estimate as a full-resolution export. The
publication summary shows the amount when the trial reduces grain by at least
20% in the sampled areas.

This check requires an available original, a reliable mask for a single
subject, and enough smooth background inside the crop. It can add time to
the first preparation of a RAW file. Saved edits take precedence and the
publication adjustment leaves the catalog edit unchanged.

## Scope and limitations

An 8-bit guide supplies the filter correction. Developed RAW pixels retain
their floating-point precision through the correction. The linear sensor
measurements are a starting point. Image-based estimates limit their influence to 20% in
either direction. Very dense textures, banding, hot pixels, heavy compression,
and unusually processed images can defeat the estimator. Adjust the amount
or switch back to Standard when needed.

The algorithm and fallback are inspired by the distinction between sensor
noise and processed-image noise described in darktable's
[noise profiling documentation](https://www.darktable.org/2012/12/profiling-sensor-and-photon-noise/).
The filter uses [OpenCV non-local means](https://docs.opencv.org/4.13.0/d5/d69/tutorial_py_non_local_means.html).
The manufacturer aliases in `vireo/data/denoise/maker_aliases.json` map
normalized camera makes from photo metadata to the names used in the profiles.
Dataset provenance, contributor credits, and the dataset license are included
in `vireo/data/denoise/` and summarized in `THIRD_PARTY_NOTICES.md`.

## Comparing RAW development with the camera JPEG

Run this comparison on private copies of originals that have near-full
embedded JPEGs. Include low and high ISO examples and at least one masked
adjustment. Use the same manifest and inputs on both revisions. Keep the
manifest, originals, masks and generated crops outside the repository.

```sh
python scripts/benchmark_raw_development.py /private/cases.json /private/new-results
```

The script reads camera and ISO with ExifTool. Each case specifies a source
and a detail center. Coordinates are fractions of the final upright crop.
For a frame with a smooth background, add a second center in a patch free
of edges and texture. Omit `smooth` when no such patch exists.

```json
[
  {
    "source": "bird.nef",
    "detail": [0.42, 0.37],
    "smooth": [0.14, 0.21],
    "recipe": {"adjustments": {"exposure": 0.3}}
  }
]
```

Paths are relative to the manifest directory unless you supply `--root`.
The optional `recipe` and `max_size` follow the export settings. For local
edits, provide `mask` with the path to the matching snapshot PNG. The
benchmark rejects local noise reduction and refuses a JPEG fallback on the
sensor path. It creates a new directory and saves 384-pixel detail crops,
optional 128-pixel background crops and a JSON report. The three renders
share the same recipe except for noise reduction. The embedded JPEG and
untreated RAW have additional denoising off. The third uses camera-aware
denoising at 100 to test the full effect. Choose the actual amount by eye.

Compare the following measures alongside the crops at 100% zoom.

- `chroma_rms` measures fine color variation in the smooth patch. It uses
  the root mean square of the two 8-bit color channels after subtracting
  a Gaussian blur with a five-pixel standard deviation. Lower is smoother.
- `raw_edge_ratio` measures how much contrast remains at the strongest 3%
  of edges in the untreated RAW detail crop after light smoothing. A value
  near one suggests similar edge contrast. Fine texture can still change.
  For the camera JPEG, inspect detail visually because the camera may apply
  its own geometric and tonal corrections.
