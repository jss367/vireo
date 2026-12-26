# Vireo - Claude Code Guide

## What is Vireo

AI-powered wildlife photo organizer. Flask backend, Jinja2 templates, vanilla JS frontend. No frontend framework.

## UI transparency is a hard rule

Read `CORE_PHILOSOPHY.md` ("Show the user what's happening / No black boxes") before writing or reviewing any user-facing status text — pills, badges, counters, summaries, "X of Y", "Already done", "Will run", readiness panels, progress phrases. Each one must answer the question users actually read it as, not a cheaper backend proxy. A pill that says "Already done" must mean *the next run would be a no-op given current settings* — not "there exists prior output somewhere." If the accurate signal needs the current UI selections (selected models, labels, variants, reclassify, etc.), build the endpoint that takes them; don't fall back to a global `COUNT(*) > 0`.

## Running

```bash
python vireo/app.py --port 8080
```

## Key paths

Default locations are resolved by `vireo/app_paths.py` and the desktop launcher
from `vireo/data/app_paths.json`. Existing `~/.vireo` installations retain that
layout until the offline, opt-in `--migrate-storage apply` command is used.
Migration keeps compatibility links and locks in `~/.vireo`; never remove
that folder while the migrated installation is in use. Fresh installs use platform data/cache roots; see
[the storage locations guide](docs/uninstalling.md#default-folders-and-upgrades).

- **Data root**: catalog `vireo.db`, settings `config.json`, labels, taxonomy,
  runtime locks, `vireo.log` (5 MB × 4), and persistent managed media.
- **Cache root**: models, thumbnails, embeddings, and computation results.
- **Managed media root**: always use `app_paths.media_root(thumb_dir)`; deriving
  it from the thumbnail parent would place unique photo copies in a purgeable
  cache on fresh installations. Explicit custom thumbnail paths keep their
  historical sibling layout.

## Tests

```bash
# All tests (from repo root) — rarely needed locally, see below
python -m pytest tests/ vireo/tests/ -n 4 -q

# Library views and catalog upgrades
python -m pytest vireo/tests/test_library_views.py vireo/tests/test_library_transition.py -v

# DB tests only
python -m pytest vireo/tests/test_db.py -v
```

**Local runs share one machine — cap the workers.** Several agents often run tests at the same time on a 64 GB Mac, and each xdist worker grows to ~3 GB over a full-suite run. Never pass `-n auto` locally (it starts 16 workers): use `-n 4` at most. Run the impact-selected subset below, not the full suite; `main` runs the full suite after merge, and the `ci-full-suite` label runs it on a PR. Five concurrent `-n auto` full-suite runs push the machine into ~49 GB of swap and stall every run.

Run the tests your diff can affect. `scripts/select_tests.py` maps `git diff` onto a per-test coverage map recorded on `main`, and falls back to the full suite for a change that line coverage cannot represent:

```bash
python scripts/select_tests.py fetch-map            # newest map from the "Full tests" workflow (needs gh)
python scripts/select_tests.py --run -- -n 4 -q      # run the selection
python scripts/select_tests.py --explain             # just print what would run and why
```

Tests use temp databases. `vireo/tests/test_app.py` isolates config via `cfg.CONFIG_PATH = str(tmp_path / "config.json")` to avoid polluting `~/.vireo/config.json`.

Do not monkeypatch `sqlite3.connect` globally in tests: coverage flushes per-test contexts to its own SQLite file at every test boundary, so a global fake crashes the xdist worker. Fake only the connection for the database path under test (see `test_pipeline_queue.py`).

[docs/testing.md](docs/testing.md) explains how the selection and CI sharding work, the Windows reruns, bounded waits (`testing.waits.synchronization_timeout(seconds)`, never a fixed `time.sleep`), and the browser suite in `tests/e2e`, which runs only when asked for by name.

## Checks that hold the code's shape

These tests compare the tree with a recorded baseline or a fixed rule. When one fails, change the code: a baseline entry may only shrink, and each test's writer refuses to raise or add one. [docs/architecture/code-checks.md](docs/architecture/code-checks.md) gives every check's rules and its `--write-baseline` command.

- **Type checking**: `basedpyright` checks `vireo/db.py` and the service, repository, pipeline-stage, scanner, classify-job, import-job and web packages. Fix a new error instead of adding it to `.basedpyright/baseline.json`. Every function under `vireo/services/`, `pipeline_stages/`, `scanner/`, `classify_job/`, `import_job/` and `web/` annotates each parameter and its return type.
- **Function length**: 100 lines per function, for Python under `vireo/` and for first-party scripts under `vireo/static/`. Split a long function instead of adding it to the baseline.
- **Parameter count**: 12 parameters per function under `vireo/`. Group parameters that mean one thing into a frozen dataclass.
- **Broad exception handlers**: each module's count of `except Exception`-style handlers is fixed. Catch what the try body can actually raise.
- **Import layering**: foundation, data, application, web, then `app`. A module may not import a higher layer, and no new import cycle may form.
- **Comment hygiene**: comments and docstrings say what the code does and why. They never mention `Codex`, review-comment ids, PR numbers, `moved verbatim` or `used to`.
- **Photo safety**: when you add an operation that copies, moves or deletes originals, add it as a rule in `vireo/tests/test_photo_safety_invariants.py`.
- **Migrations**: a schema migration never deletes detections, predictions, subject masks or the measurements taken from them. It sets those rows aside. See [Migrations keep derived data](docs/architecture/data-layer.md#migrations-keep-derived-data).

## Architecture

Layering: `vireo/app.py` wires the app; HTTP routes live in blueprints under `vireo/web/`; workflow, filesystem and cache logic lives in `vireo/services/` (which never imports from `vireo/web/`); SQL lives in `vireo/repositories/` (and the canonical schema in `vireo/canonical_schema.py`), behind the `Database` façade in `vireo/db.py`. See `docs/ARCHITECTURE.md` for the boundaries.

Read the matching guide before you change code in an area. Each guide describes the modules there, what each one owns, how tests patch them, and which tests hold their rules.

| Area | Read first |
| --- | --- |
| `vireo/db.py`, `vireo/repositories/`, the schema, migrations | [docs/architecture/data-layer.md](docs/architecture/data-layer.md) |
| `vireo/app.py`, the job runner, scanner, pipeline stages, classify and import jobs, config, the MCP server | [docs/architecture/core-modules.md](docs/architecture/core-modules.md) |
| `vireo/web/`: blueprints and request plumbing | [docs/architecture/web.md](docs/architecture/web.md) |
| `vireo/services/` and shared backend logic | [docs/architecture/services.md](docs/architecture/services.md) |
| Subject verdicts, candidate subjects, species highlights, the Highlights ranking, suggested edits, nearby-species checks, location picks | [docs/architecture/species-and-highlights.md](docs/architecture/species-and-highlights.md) |
| `vireo/static/`, `vireo/templates/`, the navbar, page hooks, module pages | [docs/architecture/frontend.md](docs/architecture/frontend.md), then the page's `vireo/static/<page>/README.md` |
| A failing ratchet or data-safety test | [docs/architecture/code-checks.md](docs/architecture/code-checks.md) |
| Test selection, CI, waits, browser tests | [docs/testing.md](docs/testing.md) |
| The PR agent and merge rules | [docs/pr-agent-routine.md](docs/pr-agent-routine.md) |

These rules apply in every area. The guides give the details and name the test that holds each one.

- Routes go in a blueprint under `vireo/web/`, never in `vireo/app.py`.
- New SQL goes in a repository behind a `Database` method or accessor, never through `db.conn`.
- A route, job step or service call that writes does it inside `with db.transaction():`. Never call `commit()` or `rollback()` inside one.
- A new table, index, trigger or view goes in `CanonicalSchema.create_tables` plus a migration. No other module creates schema.
- Production code publishes a file by rename only through `file_replace.replace_file`.
- Every delete that moves originals goes through the app's `TrashService`. Route tests take the `fake_trash` fixture and never patch Trash behavior on `app`.
- A job dict holds only JSON values, because `/api/jobs` publishes all of it.
- A test patches a name in the module that looks it up (`scanner.scan_run.extract_metadata`), which a patch on the package (`scanner.extract_metadata`) does not reach.
- A page never calls `window.confirm()`, `alert()` or `prompt()`. Use `Vireo.confirm`, `Vireo.prompt` and `Vireo.alert`.
- Every page is a module page: the template loads one `boot.js` and carries no inline `<script>` and no `on*=` attributes.

## Catalog and library

Each catalog has one photo library. **All photos** includes the photos from earlier workspaces. Imported views preserve earlier selections. The [Library guide](docs/library-views.md#upgrading-from-workspaces) explains the upgrade.

- Use **library** for the photos and their settings, **view** for a filtered or saved selection, and **catalog** for the database.
- `db.catalog_key` identifies the catalog for the life of the connection. Background jobs open their own connection to the same catalog. A view never changes the key.
- Legacy names such as `workspace_id` in SQL and API fields and `Database._ws_id()` in the data layer refer to that key. Preserve these contracts. A tool needs an explicit photo scope to follow the current Library view.
- Call `db.get_effective_config(cfg.load())` to apply library overrides from `catalog_settings.config_overrides` to the app preferences.

## Workflow

**All feature work, bug fixes, and non-trivial changes MUST be done in a git worktree.** Do not make changes directly on `main`. At the start of any implementation task, create a worktree before writing code.

1. Create a worktree and feature branch for the task.
2. Do all implementation work in the worktree.
3. Run tests before finishing. Preferred: `python scripts/select_tests.py --run -- -n 4 -q` (after `fetch-map`), which runs exactly what your diff can affect. Fallback when no map is available: `python -m pytest tests/test_workspaces.py vireo/tests/test_db.py vireo/tests/test_app.py vireo/tests/test_photos_api.py vireo/tests/test_edits_api.py vireo/tests/test_jobs_api.py vireo/tests/test_config.py -v`
4. **Create a PR** using `gh pr create`. Include what changed and test results in the PR description.
5. When review feedback arrives, push fixes to the **same branch**. The review bot re-reviews automatically on push.
6. Squash-merge when approved.

## Debugging tips

- Slow page navigation? Check if the bottom panel's SSE log stream or job polling is consuming Flask threads. The SSE stream and polling only run when the panel is open.
- Request timing is logged for all API calls at INFO level and slow requests (>0.5s) at WARNING level.
- The Flask dev server is single-process with threading. Long-running SSE connections can exhaust the thread pool.

## PR agent

`.github/workflows/pr-agent.yml` forwards `/claude-fix` comments, reviews and failed Tests runs to a Claude Code routine, which pushes fixes to the same branch. A PR is squash-merged only on an authorization bound to its current head: an approving review or a `/merge <head SHA>` comment from `jss367`, or a 👍 reaction from the Codex connector made after that head's first Tests run started. The merge also needs that head's Tests run to have succeeded, every review thread resolved, and no changes requested. [docs/pr-agent-routine.md](docs/pr-agent-routine.md) describes the whole cycle and its key files.

## Where documentation goes

This file is loaded into every session, so it holds only what applies to every change, plus the table of guides above.

- Do not add a module description, a per-feature note or a list of files to this file.
- Describe a module in its docstring, and a page in `vireo/static/<page>/README.md`.
- Put a rule that spans modules in the matching guide under `docs/architecture/`. A new guide gets a row in the table above.
- When behavior changes, rewrite or delete the text that described it. Do not append a note about the change.
- Before you add a paragraph, check whether reading the code already answers the question. If it does, leave the paragraph out.
