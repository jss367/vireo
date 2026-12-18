"""Static HTML pages for a published site, built from its JSON payloads only.

This package reads nothing but the payloads ``site_publish`` writes (the Life
List and Highlights JSON, with each exported photo's ``image``, ``thumb`` and
pixel size), so it never touches the catalog and could run on any published
folder. The pages are plain HTML and CSS with relative links and no scripts,
so the site works when opened straight from disk and on any static host.

Every file it writes carries ``GENERATOR_MARKER``. The publisher refuses to
replace a page or stylesheet without it (``foreign_files``), so a site the
user built by hand in the same folder is never overwritten.
"""

from .pages import (
    GENERATOR_MARKER,
    SitePage,
    build_pages,
    foreign_files,
    plan_page_paths,
)

__all__ = [
    "GENERATOR_MARKER",
    "SitePage",
    "build_pages",
    "foreign_files",
    "plan_page_paths",
]
