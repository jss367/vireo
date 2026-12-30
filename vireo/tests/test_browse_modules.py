"""The comparison overlay is shared between Browse and Cull."""

import re
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
STATIC = REPO / "vireo" / "static"
TEMPLATES = REPO / "vireo" / "templates"


def test_compare_overlay_controls_are_the_ones_bind_controls_handles():
    html = (TEMPLATES / "_photo_compare.html").read_text(encoding="utf-8")
    used = set(re.findall(r'data-compare-control="([^"]+)"', html))
    source = (STATIC / "vireo-browse-compare.js").read_text(encoding="utf-8")
    handled = set(re.findall(r"action === '([a-z]+)'", source)) | {"stop"}
    assert used == handled, (used, handled)
    # Both pages that include the overlay bind it.
    assert "VireoBrowseCompare.bindControls(" in (STATIC / "library" / "selection.js").read_text(encoding="utf-8")
    # Cull's boot.js binds it through the forwarder in its shared.js.
    assert "VireoBrowseCompare.bindControls(" in (STATIC / "cull" / "shared.js").read_text(encoding="utf-8")
    assert "bindBrowseCompareControls(" in (STATIC / "cull" / "boot.js").read_text(encoding="utf-8")
