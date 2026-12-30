"""Keep page labels, accessibility text and Help aligned with the current navigation."""

import json
import re
from html.parser import HTMLParser
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
RETIRED = re.compile(r"\b(?:workspaces?|pipelines?)\b", re.IGNORECASE)
# A folder, drive or archive Vireo cannot reach is "offline" everywhere.
NOT_OFFLINE = re.compile(r"\bunreachable\b|\bmissing folders?\b", re.IGNORECASE)
LABELS = {"title", "alt", "aria-label", "aria-description", "placeholder", "data-find-name"}


def _retired(text):
    """Whether copy uses a name the app no longer shows."""
    return RETIRED.search(text) or NOT_OFFLINE.search(text)


class PageText(HTMLParser):
    """Read copy independently of CSS classes, module paths and form values."""

    def __init__(self):
        super().__init__()
        self.text = []

    def handle_starttag(self, tag, attrs):
        self.text.extend(value for key, value in attrs if key in LABELS and value)

    def handle_data(self, data):
        if self.cdata_elem not in {"style", "script"}:
            self.text.append(data)


def test_page_labels_use_current_terminology():
    pages = [
        *(ROOT / "vireo/templates").rglob("*.html"),
        ROOT / "src-tauri/recovery/index.html",
        *(ROOT / "website/src/pages").rglob("*.astro"),
    ]
    found = []
    for page in pages:
        parser = PageText()
        parser.feed(page.read_text(encoding="utf-8"))
        parser.close()
        for text in parser.text:
            if _retired(text):
                found.append(f"{page.relative_to(ROOT)}: {text.strip()[:120]}")
    assert not found, "\n".join(found)


def test_generated_settings_use_current_terminology():
    from config_schema import SCHEMA

    for key, spec in SCHEMA.items():
        labels = (spec["category"], spec["label"], spec["desc"], *spec.get("enum_labels", {}).values())
        for label in labels:
            assert not _retired(label), f"{key}: {label}"


def test_help_uses_current_labels_but_allows_old_search_terms():
    entries = json.loads((ROOT / "vireo/static/help.json").read_text(encoding="utf-8"))
    for entry in entries:
        for key in ("question", "answer", "category"):
            assert not _retired(entry[key]), entry[key]
