# Reviewing photo quality before a release

Vireo should show the same exposure, color and composition when you open a
photograph from Browse or Highlights. A deliberate card crop, an edit or an
offline fallback can change the image. A naturally dark photo should stay dark.

## Automatic review and publication

For a version tag or a manual release, **Build & Release** runs the full
test suite on Linux, macOS and Windows, the browser suite and all three
platform builds in parallel. Once all checks pass on the release commit,
GitHub Actions wakes the T3 Code task **Review Vireo release photographs**.
Codex inspects the gallery and records its findings on the protected
`photo-review` deployment using the maintainer's GitHub account.
Approval lets publication and the website update continue automatically.
A clear visual defect blocks publication. An inconclusive review leaves
it pending for investigation.
Artifact-only builds produce the gallery without requesting approval.

The reviewer compares the mixed grid, Nikon cards, opened photos, orientation,
crop and restored thumbnail against their references. It also examines the
full screenshots for clipped controls, missing content, distortion and
obscuring overlays. Only the temporary offline view may look darker.

### If a release is waiting

A failed or canceled test job blocks review and publication. If a runner
was unavailable, rerun the affected job in **Build & Release**. The separate
**Full tests** run on `main` cannot unblock a release.

Once the checks pass, inspect the **Request Codex visual review** job and
the T3 task on the maintainer's Mac. The Mac must be online with T3 Connect
running and GitHub CLI authenticated as the reviewer. If the task was
interrupted, rerun the request job and its dependent publication job.
For a real regression, fix the rendering and add a regression test before
publishing a new candidate.

The Linux job summary links to the review artifact. To inspect it, unzip
the archive and open `index.html`. The artifact name includes the commit
and the attempt that built it. A partial retry may reuse a successful Linux
build from an earlier attempt of the same run.

### Setup and trust boundaries

The Actions secret `VIREO_PHOTO_REVIEW_WEBHOOK` holds the private webhook
URL from T3 task settings. The notification carries only the repository,
run ID, attempt and commit. Keep the URL private. Rotate the secret if the
task is recreated. The workflow requires successful delivery and a recorded
approval before publishing. The protected environment allows review by the
maintainer who started the release and disables administrator bypass.

The task runs a pinned copy of `scripts/release_photo_decision.py` from
the trusted repository. It verifies the workflow, initiator, revision, tag,
platform builds, gallery digest and pending environment independently with
GitHub. It extracts only images and checks the run and gallery again before
submitting a verdict. Update the task's pinned helper when changing those
checks or the expected image list. Never run code from a review artifact.

## Running the checks

With the development dependencies and Playwright browsers installed, run the
fast checks without downloading any camera files.

```bash
python -m pytest -o addopts='' -q tests/e2e/test_photo_quality.py --browser chromium
python -m pytest -q tests/test_photo_quality_gates.py
```

Relevant pull requests run the photo checks in Chromium and WebKit on Linux.
The [Linux worker](DEV_NOTES.md#linux-pull-request-checks) can supply both
photo and browser journey results. Releases also require WebKit on macOS.
The tests start with an empty temporary catalog. A simulated Nikon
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
Test species labels put the landscapes on Highlights. The Z9 companion is
its embedded JPEG with capture metadata copied from the RAW. An offline test moves a temporary copy out of reach. The gallery uses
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
Fine detail and subtle color shifts can still escape automated review. Add
representative files when supporting new cameras.
