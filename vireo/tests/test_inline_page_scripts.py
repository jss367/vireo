"""Page JavaScript lives in vireo/static/, not inline in templates.

No template carries an inline ``<script>`` body: every page's code is the ES
modules of a module page (``frontend-module-pages.json``, checked by
``test_module_pages.py``), and the shared classic scripts a template or
partial loads come from ``<script src>``.
"""
import re
from pathlib import Path

TEMPLATES = Path(__file__).resolve().parents[1] / "templates"

# Non-blank lines of inline <script> per template. A template not listed here
# may have none. Lower an entry (or delete it at zero) when you move a page's
# script out; never raise one: put new page code in the page's modules
# under vireo/static/ instead.
INLINE_SCRIPT_LINE_LIMITS = {
}

_SCRIPT_RE = re.compile(r"<script\b([^>]*)>(.*?)</script>", re.S | re.I)


def _inline_script_lines(template):
    lines = 0
    for attrs, body in _SCRIPT_RE.findall(template.read_text(encoding="utf-8")):
        if "src=" not in attrs:
            lines += sum(1 for line in body.split("\n") if line.strip())
    return lines


def test_inline_page_script_only_shrinks():
    actual = {
        str(path.relative_to(TEMPLATES)): _inline_script_lines(path)
        for path in sorted(TEMPLATES.rglob("*.html"))
    }
    grown = {
        name: (lines, INLINE_SCRIPT_LINE_LIMITS.get(name, 0))
        for name, lines in actual.items()
        if lines > INLINE_SCRIPT_LINE_LIMITS.get(name, 0)
    }
    assert not grown, (
        "Inline <script> grew past its limit (lines, limit): "
        f"{grown}. Put page code in the page's modules under "
        "vireo/static/<page>/ instead."
    )
    shrunk = {
        name: (actual.get(name, 0), limit)
        for name, limit in INLINE_SCRIPT_LINE_LIMITS.items()
        if actual.get(name, 0) < limit
    }
    assert not shrunk, (
        "Inline <script> shrank below its limit (lines, limit): "
        f"{shrunk}. Lower INLINE_SCRIPT_LINE_LIMITS in "
        "vireo/tests/test_inline_page_scripts.py to match (delete entries at "
        "zero) so the move sticks."
    )
