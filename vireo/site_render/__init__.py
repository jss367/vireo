"""Static HTML pages for a published site, built from payloads and optional map points.

The renderer never reads the catalog. Relative links, local scripts
and a bundled map work straight from disk and on any static host.

Every file it writes carries ``GENERATOR_MARKER``. The publisher refuses to
replace a generated file without it (``foreign_files``), so a site the
user built by hand in the same folder is never overwritten.
"""

from .guide import GUIDE_PATHS, FamilyGuide
from .pages import (
    GENERATOR_MARKER,
    FrontPage,
    SitePage,
    build_pages,
    foreign_files,
    plan_page_paths,
)

__all__ = [
    "GENERATOR_MARKER",
    "GUIDE_PATHS",
    "FamilyGuide",
    "FrontPage",
    "SitePage",
    "build_pages",
    "foreign_files",
    "plan_page_paths",
]
