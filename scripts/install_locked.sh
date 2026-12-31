#!/usr/bin/env bash
# Install Vireo and the exact dependency versions in uv.lock into the active
# Python. Pass the optional extras to include, such as: dev build
#
# Release builds and the tests that gate them both use this script, so the
# versions that ship are the versions that were tested. It fails when uv.lock
# no longer matches pyproject.toml; run `uv lock` and commit the result.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."

extras=()
for extra in "$@"; do
    extras+=(--extra "$extra")
done

command -v uv >/dev/null || python -m pip install --quiet "uv==0.13.9"
# Windows Python ends the line with CRLF, and $(...) strips only the LF.
python_path=$(python -c "import sys; print(sys.executable)" | tr -d '\r')
requirements=$(mktemp)
trap 'rm -f "$requirements"' EXIT

uv export --quiet --locked --python "$python_path" --no-emit-project \
    ${extras[@]+"${extras[@]}"} > "$requirements"
uv pip install --no-config --python "$python_path" -r "$requirements"
uv pip install --no-config --python "$python_path" --no-deps -e .
