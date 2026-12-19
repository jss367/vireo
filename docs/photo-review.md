# Reviewing photo quality before a release

Vireo should show the same exposure, color and composition when you open a
photograph from Browse or Highlights. A deliberate card crop, an edit or an
offline fallback can change the image. A naturally dark photo should stay dark.

## Publishing

1. Open **Build & Release** in GitHub Actions and download the photo review
   artifact linked in the Linux build summary. The artifact name includes the
   commit and build attempt. Use the latest successful Linux build for this run.
2. Unzip it and open `index.html`. Check the mixed grid first. Look for
   detail in the shadows, natural bird colors and a bright sky. Compare the
   Nikon references with the cards and the opened photos. Check the portrait,
   saved crop and restored thumbnail. Open the full screenshots to check for
   clipping, misplaced controls and overlays.
3. In **Review deployments**, approve **photo-review** only if the images and
   layout look right. Reject the deployment if they do not. Preserve the
   failing comparison with a regression test before trying a new release.

The tag and builds precede this review. The public release and website update
wait for it. Artifact-only builds produce a gallery without publishing.
The repository's `photo-review` environment requires a reviewer, allows the
maintainer who started a release to review it and disables administrator
bypass. Publication also checks GitHub's approval record for this run, so
deleting the environment cannot silently remove the requirement.

## Running the checks

With the development dependencies and Playwright browsers installed, run the
fast checks without downloading any camera files.

```bash
python -m pytest -o addopts='' -q tests/e2e/test_photo_quality.py --browser chromium
python -m pytest -q tests/test_photo_quality_gates.py
```

Relevant pull requests run the browser checks on Linux Chromium and macOS
WebKit. The tests start with an empty temporary catalog. A simulated Nikon
file offers a camera JPEG and a much darker working copy. The gallery also
uses Vireo's existing eagle and robin images and the shaded facade in the Z9
frame. Browser screenshots include any CSS effects and overlays.

For the release run, use a separate Python environment with the release
decoder installed by `scripts/build_rawpy_snapshot.py`, ExifTool on the
path and Chromium installed. The two public camera files download on the
first run. A missing sample or checksum mismatch fails the check.

```bash
python scripts/build_rawpy_snapshot.py --check
python -m pytest -o addopts='' -q tests/e2e/test_photo_quality.py tests/e2e/release_photos.py
python scripts/photo_review.py
```

Open `build/photo-review/index.html`. The release tests use the app's import,
scan and Process jobs, actual sensor decoding and the thumbnail repair pass.
Test species labels put the landscapes on Highlights. The Z9 companion is its embedded JPEG with capture metadata copied from the
RAW. An offline test moves a temporary copy out of reach. The gallery uses
temporary catalogs and contains no photos from a user's library.

## Maintaining references

The two JPEGs under `tests/e2e/photo_references/` are reductions of the
embedded camera JPEGs from the public CC0 [Nikon Z8 lossless](https://raw.pixls.us/getfile.php/6617/nice/)
and [Nikon Z9 HE](https://raw.pixls.us/getfile.php/5148/nice/) samples.
`scripts/check_nikon_raw.py` pins both checksums. To reproduce each reference,
extract the embedded JPEG with rawpy, resize to fit 1200 × 800 with Pillow
Lanczos resampling and save at JPEG quality 91 without metadata.

The three layout references are 144 × 96 reductions of 1440 × 960 Chromium
screenshots. Compare the full screenshots and the previous references before
copying an intentional layout change from `build/photo-review/camera/`.
Include the reason in the pull request and verify both browsers. Never refresh
the camera references from Vireo's rendered output.

Comparisons measure aspect ratio, channel bias, mean absolute error and the
95th percentile of errors over a 36 × 24 grid. The wider screenshot tolerance
allows small badges and browser resampling. This catches large visual changes.
Fine detail, subtle color shifts and new camera formats still need human review.
