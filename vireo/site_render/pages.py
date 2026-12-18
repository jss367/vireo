"""Build the pages of a published site from its Life List and Highlights."""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Any

from jinja2 import DictLoader, Environment, select_autoescape

from .theme import GENERATOR_MARKER, STYLESHEET, TEMPLATES

STYLESHEET_PATH = "assets/site.css"
DEFAULT_TITLE = "Wildlife Photos"
# The front page shows at most this many featured photos; the rest are one
# click away on the Highlights and species pages.
FEATURED_LIMIT = 12

_SLUG_RE = re.compile(r"[^a-z0-9]+")
_ENV = Environment(
    loader=DictLoader(TEMPLATES),
    autoescape=select_autoescape(default=True, default_for_string=True),
    trim_blocks=True,
    lstrip_blocks=True,
)


@dataclass(frozen=True)
class SitePage:
    """One generated file: its path inside the site and its text."""

    path: str
    content: str


@dataclass
class _Species:
    name: str
    slug: str
    scientific_name: str | None = None
    taxonomic_class: str | None = None
    number: int | None = None
    first_seen: str | None = None
    last_seen: str | None = None
    locations: list[str] = field(default_factory=list)
    in_life_list: bool = False
    photos: list[dict[str, Any]] = field(default_factory=list)
    photo_ids: set[Any] = field(default_factory=set)

    def include_photo(self, photo: dict[str, Any] | None) -> None:
        if not photo or not photo.get("image"):
            return
        key = photo.get("id") or photo["image"]
        if key in self.photo_ids:
            return
        self.photo_ids.add(key)
        self.photos.append(photo)

    @property
    def cover(self) -> dict[str, Any] | None:
        return self.photos[0] if self.photos else None


def _slugify(value: object, fallback: str) -> str:
    slug = _SLUG_RE.sub("-", str(value or "").lower()).strip("-")
    return slug or fallback


def _format_date(value: object) -> str:
    """``Mar 1, 2024`` for an ISO timestamp; empty when there is none."""
    if not value:
        return ""
    try:
        moment = datetime.fromisoformat(str(value))
    except ValueError:
        return str(value)[:10]
    if moment.tzinfo is not None:
        # The publish time is UTC; say the day it was where the user is.
        # Capture times carry no zone and are already the camera's local time.
        moment = moment.astimezone()
    return f"{moment:%b} {moment.day}, {moment.year}"


class _SiteModel:
    """The species, galleries and counts every page reads."""

    def __init__(self, life_list: dict[str, Any], highlights: dict[str, Any]) -> None:
        self.species: dict[tuple[str, Any], _Species] = {}
        self._by_name: dict[str, _Species] = {}
        self._slugs: set[str] = set()
        self.life_list = [self._add_life_list_entry(e) for e in life_list.get("species") or []]
        self.life_list.sort(key=lambda s: (s.number is None, s.number or 0, s.name.lower()))
        self.buckets = [self._add_bucket(b) for b in highlights.get("buckets") or []]
        self.buckets = [b for b in self.buckets if b[1]]
        unidentified = (highlights.get("unidentified") or {}).get("photos") or []
        self.unidentified = [p for p in unidentified if p.get("image")]
        self.has_life_list = bool(life_list.get("species"))
        self.has_highlights = bool(self.buckets or self.unidentified)

    def _species_for(self, name: str, taxon_id: Any = None) -> _Species:
        # Two taxa can share a display name; each keeps its own page. A name
        # without a taxon (a Highlights bucket) joins the first species of
        # that name.
        if taxon_id is not None:
            key: tuple[str, Any] = ("taxon", taxon_id)
        else:
            key = ("name", name)
            existing = self._by_name.get(name)
            if existing is not None:
                return existing
        existing = self.species.get(key)
        if existing is not None:
            return existing
        base = _slugify(name, "species")
        slug, n = base, 2
        while slug in self._slugs:
            slug, n = f"{base}-{n}", n + 1
        self._slugs.add(slug)
        entry = self.species[key] = _Species(name=name, slug=slug)
        self._by_name.setdefault(name, entry)
        return entry

    def _add_life_list_entry(self, entry: dict[str, Any]) -> _Species:
        species = self._species_for(str(entry.get("species") or "Unknown"), entry.get("taxon_id"))
        species.in_life_list = True
        species.scientific_name = entry.get("scientific_name")
        species.taxonomic_class = entry.get("taxonomic_class")
        species.number = entry.get("number")
        species.first_seen = entry.get("first_seen")
        species.last_seen = entry.get("last_seen")
        species.locations = [str(loc) for loc in entry.get("locations") or []]
        species.include_photo(entry.get("best"))
        for photo in entry.get("photos") or []:
            species.include_photo(photo)
        return species

    def _add_bucket(self, bucket: dict[str, Any]) -> tuple[_Species, list[dict[str, Any]]]:
        species = self._species_for(str(bucket.get("species") or "Unknown"), bucket.get("taxon_id"))
        photos = [p for p in bucket.get("photos") or [] if p.get("image")]
        for photo in photos:
            species.include_photo(photo)
        return species, photos

    @property
    def species_pages(self) -> list[_Species]:
        return [s for s in self.species.values() if s.photos or s.in_life_list]

    @property
    def photo_count(self) -> int:
        seen = {p.get("id") or p["image"] for s in self.species.values() for p in s.photos}
        seen.update(p.get("id") or p["image"] for p in self.unidentified)
        return len(seen)

    def featured(self) -> list[tuple[_Species | None, dict[str, Any]]]:
        """Highlight photos first (one per species), then Life List covers."""
        picks: list[tuple[_Species | None, dict[str, Any]]] = []
        used: set[int] = set()
        for species, photos in self.buckets:
            if photos and id(species) not in used:
                picks.append((species, photos[0]))
                used.add(id(species))
        for species in self.life_list:
            if species.cover and id(species) not in used:
                picks.append((species, species.cover))
                used.add(id(species))
        return picks[:FEATURED_LIMIT]

    def life_list_groups(self) -> list[tuple[str | None, list[_Species]]]:
        """One group per taxonomic class, or a single untitled group."""
        classes = {s.taxonomic_class for s in self.life_list}
        if len(classes) < 2:
            return [(None, self.life_list)]
        groups: dict[str, list[_Species]] = {}
        for species in self.life_list:
            groups.setdefault(species.taxonomic_class or "Other", []).append(species)
        return sorted(groups.items(), key=lambda item: (-len(item[1]), item[0]))


def _gallery_item(photo: dict[str, Any], species: _Species | None, root: str) -> dict[str, Any]:
    name = species.name if species else (photo.get("species") or "Unidentified")
    return {
        "image": root + photo["image"],
        "thumb": root + (photo.get("thumb") or photo["image"]),
        "width": photo.get("image_width"),
        "height": photo.get("image_height"),
        "thumb_width": photo.get("thumb_width") or photo.get("image_width"),
        "thumb_height": photo.get("thumb_height") or photo.get("image_height"),
        "alt": name,
        "date": _format_date(photo.get("timestamp")),
        "species_href": f"{root}species/{species.slug}.html" if species else None,
        "species_name": name,
    }


def _species_card(species: _Species, root: str) -> dict[str, Any]:
    cover = species.cover
    return {
        "name": species.name,
        "scientific_name": species.scientific_name,
        "href": f"{root}species/{species.slug}.html",
        "number": species.number,
        "first_seen": _format_date(species.first_seen),
        "photo_count": len(species.photos),
        "cover": _gallery_item(cover, species, root) if cover else None,
    }


class _Renderer:
    def __init__(self, model: _SiteModel, title: str, generated_at: str) -> None:
        self.model = model
        self.title = title.strip() or DEFAULT_TITLE
        self.updated = _format_date(generated_at)

    def _page(self, path: str, template: str, page_title: str | None, **context: Any) -> SitePage:
        root = "../" * path.count("/")
        html = _ENV.get_template(template).render(
            root=root,
            site_title=self.title,
            page_title=page_title,
            updated=self.updated,
            has_life_list=self.model.has_life_list,
            has_highlights=self.model.has_highlights,
            marker=GENERATOR_MARKER,
            **context,
        )
        return SitePage(path, html)

    def index(self) -> SitePage:
        model = self.model
        featured = [_gallery_item(p, s, "") for s, p in model.featured()]
        covered = next((s for s in model.life_list if s.cover), None)
        life_list_cover = _gallery_item(covered.cover, covered, "") if covered and covered.cover else None
        # Give the Highlights card a different photo from the Life List card
        # when there is one, so the two doors do not look the same.
        candidates = [p for _s, photos in model.buckets for p in photos] + model.unidentified
        distinct = [p for p in candidates if not covered or p is not covered.cover]
        highlights_photo = (distinct or candidates or [None])[0]
        return self._page(
            "index.html", "index.html", None,
            featured=featured,
            species_count=len(model.species_pages),
            photo_count=model.photo_count,
            life_list_cover=life_list_cover,
            highlights_cover=_gallery_item(highlights_photo, None, "") if highlights_photo else None,
        )

    def life_list(self) -> SitePage:
        groups = [
            (label, [_species_card(s, "") for s in members])
            for label, members in self.model.life_list_groups()
        ]
        # The Life List page lists every species, including one whose photos
        # all failed to export; its card says so instead of hiding it.
        return self._page(
            "life-list.html", "life_list.html", "Life List",
            groups=groups, species_count=len(self.model.life_list),
        )

    def highlights(self) -> SitePage:
        sections = [
            {
                "name": species.name,
                "href": f"species/{species.slug}.html",
                "photos": [_gallery_item(p, species, "") for p in photos],
            }
            for species, photos in self.model.buckets
        ]
        if self.model.unidentified:
            sections.append({
                "name": "Unidentified",
                "href": None,
                "photos": [_gallery_item(p, None, "") for p in self.model.unidentified],
            })
        return self._page("highlights.html", "highlights.html", "Highlights", sections=sections)

    def species(self, species: _Species) -> SitePage:
        root = "../"
        return self._page(
            f"species/{species.slug}.html", "species.html", species.name,
            species=species,
            first_seen=_format_date(species.first_seen),
            last_seen=_format_date(species.last_seen),
            photos=[_gallery_item(p, species, root) for p in species.photos],
        )


def build_pages(
    life_list: dict[str, Any],
    highlights: dict[str, Any],
    *,
    title: str = "",
    generated_at: str = "",
) -> list[SitePage]:
    """Every page and the stylesheet, in a stable order."""
    model = _SiteModel(life_list, highlights)
    renderer = _Renderer(model, title, generated_at)
    pages = [renderer.index()]
    if model.has_life_list:
        pages.append(renderer.life_list())
    if model.has_highlights:
        pages.append(renderer.highlights())
    pages.extend(renderer.species(s) for s in model.species_pages)
    pages.append(SitePage(STYLESHEET_PATH, STYLESHEET))
    return pages


def plan_page_paths(life_list: dict[str, Any], highlights: dict[str, Any]) -> list[str]:
    """The paths ``build_pages`` writes, without rendering them.

    The preflight calls this before any photo is exported, so a species whose
    photos would all fail to export is still counted; the real publish then
    writes its page only if it is on the Life List.
    """
    model = _SiteModel(_with_images(life_list), _with_images(highlights))
    paths = ["index.html"]
    if model.has_life_list:
        paths.append("life-list.html")
    if model.has_highlights:
        paths.append("highlights.html")
    paths.extend(f"species/{s.slug}.html" for s in model.species_pages)
    paths.append(STYLESHEET_PATH)
    return paths


def _with_images(payload: dict[str, Any]) -> dict[str, Any]:
    """A copy whose photos all claim an image, for planning before export."""

    def mark(photo: Any) -> Any:
        if isinstance(photo, dict) and photo.get("id"):
            return {**photo, "image": photo.get("image") or f"planned/{photo['id']}"}
        return photo

    copy: dict[str, Any] = dict(payload)
    copy["species"] = [
        {**e, "best": mark(e.get("best")), "photos": [mark(p) for p in e.get("photos") or []]}
        for e in payload.get("species") or []
    ]
    copy["buckets"] = [
        {**b, "photos": [mark(p) for p in b.get("photos") or []]}
        for b in payload.get("buckets") or []
    ]
    unidentified = payload.get("unidentified") or {}
    copy["unidentified"] = {
        **unidentified, "photos": [mark(p) for p in unidentified.get("photos") or []],
    }
    return copy


def foreign_files(destination: str | Path, paths: list[str]) -> list[str]:
    """The paths that already exist in ``destination`` without Vireo's marker.

    Publishing would overwrite these, and they were not written by this
    package, so the caller must stop rather than replace them.
    """
    found = []
    for rel_path in paths:
        target = Path(destination) / rel_path
        if not target.is_file():
            continue
        try:
            with target.open("r", encoding="utf-8", errors="replace") as handle:
                head = handle.read(4096)
        except OSError:
            found.append(rel_path)
            continue
        if GENERATOR_MARKER not in head:
            found.append(rel_path)
    return found
