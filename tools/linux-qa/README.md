# Continuous Vireo testing on Linux

This service tests the public repository’s main branch against disposable catalogs. It never checks out unmerged branches or accepts jobs from contributors.

The separate [pull request worker](../../docs/DEV_NOTES.md#linux-pull-request-checks) and GitHub Actions use the same [browser script](../../scripts/browser_smoke.sh). Chromium runs the [short list of Library tests](smoke.txt) on Linux and Windows. Routine WebKit checks run on Linux, with macOS WebKit required before release.

## What runs

All times use the host’s clock. A user service can finish its current run before another timer invocation of that service starts.

| Schedule | Service | Coverage |
| --- | --- | --- |
| Every 3 minutes | smoke | Check the latest main revision once. A burst of merges can share one run. |
| Every 10 minutes | stress | Run 12 seeded variations of keyboard review across a page boundary with all 167 photos checked and a delayed write. Check the grid and database after reload. |
| 00:35, 09:35 and 17:35 | explore | Rotate through six photographer tasks in Codex. Give it a fresh catalog and screenshots, and save its actions. Repeat a reported problem in an independent session. |
| 01:10 | journeys | Run the [browser workflows](journeys.txt) and a 5,000-file trip with repeated JPEGs, five NEFs and a video. The trip grid checks the photo entries. Separate tests scan and play video. |
| 02:30 | storage | Upgrade historical catalogs, exercise [storage failures](storage.txt), interrupted imports and exports, then run the nightly randomized photo-safety search. |
| 04:15 | performance | Measure [warm 1:1 photo switching](../../docs/ARCHITECTURE.md#performance-budgets) in Chrome, check the 100,000 and million-photo budgets and compare date, folder and filtered views. |
| 05:15 | quality | Verify the release decoder, check sensor output and replay species, subject and keeper comparisons locally. |
| 07:30 | digest | Summarize the past day in Omni, group repeated problems and expire evidence after 14 days. |

## Operate the service

Run these commands on the host.

```bash
systemctl --user list-timers 'vireo-qa*'
systemctl --user start vireo-qa@smoke.service
journalctl --user -u vireo-qa@stress.service -n 20
cd ~/.local/state/vireo-qa
cat daily.txt
cat stress.json
```

The latest result for each service includes its commit, run directory and seed. Look in `runs/<run>/` for logs, Playwright traces and failure screenshots, browser actions, model observations and measurements. Replay an available commit and seed from a result file with the following command. The replay preserves the scheduled result.

```bash
python3 -B ~/.local/share/vireo-qa/bin/qa.py stress \
  --revision "$(jq -r .commit stress.json)" --seed "$(jq -r .seed stress.json)"
```

To pause exploration, disable its timer and stop any active session. Reenable the timer to resume it.

```bash
systemctl --user disable --now vireo-qa-explore.timer
systemctl --user stop vireo-qa@explore.service
systemctl --user enable --now vireo-qa-explore.timer
```

A failing batch gets a second run on a fresh copy at the same revision and seed. A passing retry counts as flaky. Different failures on retry count as inconsistent. The daily review can draft up to two local `proposal.md` files for new browser problems. These are unverified suggestions. Reproduce and review them before submitting code. Existing pull-request automation handles failures of the hosted tests. This service has no command to push, publish, or merge changes.

## Data boundaries

Only the installed controller runs on the host. Each Vireo process runs in Bubblewrap with its own network namespace, temporary home and process tree. The app sees a disposable source snapshot, scratch output, Chrome and read-only runtime dependencies. Only the mixed trip and offline inference checks have access to the private fixture directory. The private files stay out of Git, hosted tests, and agent inputs.

Interactive exploration uses two public-domain bird images repeated across 100 records. Codex receives screenshots and has one tool for clicking, typing and navigating inside that session. There is a 24-action limit. The daily reviewer can receive public-fixture test logs and exploration notes. Codex sessions use the host’s existing account and consume its usage allowance. No model output is executed as code.

Scores measure agreement with frozen catalog decisions. A stored species tag can be mistaken. A flag may reflect taste, and a previously chosen subject is already reflected in the saved state. The subject replay measures how often accepting a suggestion would change those choices. The keeper replay uses the available measurements and a time-based grouping proxy. These checks cannot establish general accuracy. Keep the corpus fixed across comparisons and separate new evaluation sets from previous runs.

## Deploy a reviewed controller

`install.sh` updates a provisioned host. Run it from a reviewed source tree with `bash tools/linux-qa/install.sh`. It copies only the controller, manifests and the Library regression test into `~/.local/share/vireo-qa/bin`, then installs and enables the timers. The controller is updated separately from the application under test. No unattended dependency installation occurs.

A new host needs Python 3.14, Git, Bubblewrap with unprivileged namespaces, Chrome in `/opt/google/chrome`, user systemd with lingering, an authenticated `~/.local/bin/codex` and a local Omni event intake. Under `~/.local/share/vireo-qa`, prepare the following resources before installation.

- Initialize `source.git` as an empty bare repository. The first run fetches main. Create `venv` with the locked development dependencies using `UV_PROJECT_ENVIRONMENT="$HOME/.local/share/vireo-qa/venv" uv sync --frozen --no-install-project --extra dev` from the repository root.
- Put FFmpeg, FFprobe and ExifTool under `deps/usr/bin`, with their libraries under `deps/usr/lib/x86_64-linux-gnu` and `deps/usr/share/perl5`. Extract the verified Linux 3.14 decoder wheel from the Nikon RAW decoder workflow under `deps/decoder`. The quality job checks it against the [pinned release build](../../scripts/build_rawpy_snapshot.py).
- Populate `raw` with the five checksum-verified samples from [the Nikon check](../../scripts/check_nikon_raw.py). Put the iNat21 EVA-02 Large files listed in the [model manifest](../../vireo/data/model_manifest.json) under `models/timm-inat21-eva02-l`.
- Keep `fixtures` private. It holds 100 metadata-free cached JPEGs named `frame-000.jpg` through `frame-099.jpg`, a `labels.json` mapping each filename to a scientific name, [keeper replay](../../vireo/keeper_replay.py) groups in `keepers.json` and the [subject replay](../../docs/subject-validation.md) inputs in `encounters.json` and `references.json`. Never point the service at an active library.
- Run `python -m unittest discover -s tools/linux-qa` and exercise each mode. Check the system journal for failures before relying on unattended results.
