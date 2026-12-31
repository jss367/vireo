"""Build the pages of a published site from its Life List and Highlights."""

from __future__ import annotations

import json
import re
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Any

from jinja2 import DictLoader, Environment, select_autoescape

from .guide import GUIDE_PATHS, FamilyGuide, Guide
from .theme import GENERATOR_MARKER, STYLESHEET, TEMPLATES
from .viewer import VIEWER

RANKS = ("class", "order", "family", "genus")
VIEWER_PATH = "assets/viewer.js"
STYLESHEET_PATH = "assets/site.css"
DEFAULT_TITLE = "Wildlife Photos"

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


@dataclass(frozen=True)
class FrontPage:
    """The photos the user chose for the front page, under a heading, in order."""

    title: str
    photo_ids: tuple[int, ...]


@dataclass(frozen=True)
class _Taxon:
    rank: str
    id: int
    name: str
    common_name: str | None

    @property
    def label(self) -> str:
        return self.common_name or self.name

    @property
    def path(self) -> str:
        if self.rank != "family":
            return f"taxonomy/{self.rank}-{self.id}.html"
        return f"families/{_slugify(self.name, 'family')}-{self.id}.html"


@dataclass
class _Species:
    name: str
    slug: str
    scientific_name: str | None = None
    taxonomic_class: str | None = None
    lineage: dict[str, _Taxon] = field(default_factory=dict)
    number: int | None = None
    first_seen: str | None = None
    last_seen: str | None = None
    locations: list[str] = field(default_factory=list)
    in_life_list: bool = False
    photos: list[dict[str, Any]] = field(default_factory=list)
    photo_ids: set[Any] = field(default_factory=set)

    @property
    def ancestors(self) -> list[_Taxon]:
        return [self.lineage[r] for r in RANKS if r in self.lineage]

    @property
    def taxonomy(self) -> tuple[str, ...]:
        return tuple(self.lineage[r].name if r in self.lineage else "\uffff"
                     for r in RANKS) + (self.scientific_name or self.name,)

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

    def __init__(self, life_list: dict[str, Any], highlights: dict[str, Any],
                 points: dict[int, tuple[float, float]] | None) -> None:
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

        # Attach each rank to the nearest known ancestor. Incomplete lineages
        # can lead straight to species even alongside a more detailed branch.
        self.groups: dict[_Taxon, list[_Species]] = {}
        self.children: dict[_Taxon | None, dict[_Taxon, None]] = {}
        self.leaves: dict[_Taxon, list[_Species]] = {}
        for member in sorted(self.life_list, key=lambda s: s.taxonomy):
            parent = None
            for node in member.ancestors:
                self.children.setdefault(parent, {})[node] = None
                self.groups.setdefault(node, []).append(member)
                parent = node
            if parent:
                self.leaves.setdefault(parent, []).append(member)
        self.families = {n: members for n, members in self.groups.items() if n.rank == "family"}
        # A shared classic script keeps family navigation local to file://
        # sites without repeating every sibling photo on every species page.
        self.albums = {
            n: f"assets/family-{n.id}.js" for n, members in self.families.items()
            if sum(bool(s.photos) for s in members) > 1
        }

        self.photos: dict[int | str, tuple[_Species | None, dict[str, Any]]] = {}
        for species in self.species_pages:
            for photo in species.photos:
                self.photos.setdefault(photo.get("id") or photo["image"], (species, photo))
        for photo in self.unidentified:
            self.photos.setdefault(photo.get("id") or photo["image"], (None, photo))
        self.places: dict[tuple[float, float], list[int]] = {}
        for pid, point in (points or {}).items():
            if pid in self.photos:
                self.places.setdefault(point, []).append(pid)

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
        raw_class = entry.get("taxonomic_class")
        lineage = dict(entry.get("lineage") or {})
        if isinstance(raw_class, dict):
            lineage.setdefault("class", raw_class)
        for rank, node in lineage.items():
            if isinstance(node.get("id"), int) and node.get("name"):
                species.lineage[rank] = _Taxon(rank, node["id"], node["name"], node.get("common_name"))
        if "class" in species.lineage:
            species.taxonomic_class = species.lineage["class"].label
        elif isinstance(raw_class, str):
            species.taxonomic_class = raw_class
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
        "photo_id": photo.get("id"),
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
        "taxonomy": " / ".join(species.taxonomy),
        "search": " ".join([species.name, species.scientific_name or "",
                            *(f"{node.name} {node.label}" for node in species.lineage.values())]),
        "family": species.lineage.get("family") if not root else None,
        "first_seen": _format_date(species.first_seen),
        "photo_count": len(species.photos),
        "cover": _gallery_item(cover, species, root) if cover else None,
    }


class _Renderer:
    def __init__(self, model: _SiteModel, title: str, generated_at: str, cover_id: int | None,
                 front_page: FrontPage | None, family_guide: FamilyGuide) -> None:
        self.guide = Guide(model, family_guide) if model.families else None
        self.cover_id = cover_id
        self.front_page = front_page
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
            has_taxonomy=bool(self.model.groups),
            has_families=bool(self.model.families),
            has_map=bool(self.model.places),
            has_life_list=self.model.has_life_list,
            has_highlights=self.model.has_highlights,
            viewer=template in {"index.html", "map.html", "highlights.html", "species.html"},
            marker=GENERATOR_MARKER,
            **context,
        )
        return SitePage(path, html)

    def guide_page(self, path: str) -> SitePage:
        assert self.guide
        model = self.model
        featured = []
        if self.front_page and self.guide.home:
            for pid in self.front_page.photo_ids:
                if item := self.guide.photos.get(str(pid)):
                    featured.append(item)
        cover = model.photos.get(self.cover_id) if self.cover_id else None
        content = self.guide.render(
            path, title=self.title, updated=self.updated, has_highlights=model.has_highlights,
            has_map=bool(model.places), roots=self.branches(None) if path not in self.guide.positions else [],
            featured=featured,
            featured_title=self.front_page.title if self.front_page else "",
            cover=cover[1]["image"] if cover else "",
        )
        return SitePage(path, content)

    def index(self) -> SitePage:
        if self.guide and self.guide.home:
            return self.guide_page("index.html")
        model = self.model
        chosen = [model.photos[pid] for pid in self.front_page.photo_ids
                  if pid in model.photos] if self.front_page else []
        cover = model.photos.get(self.cover_id) if self.cover_id else None
        if not cover:
            cover = chosen[0] if chosen else next(iter(model.photos.values()), None)
        hero = _gallery_item(cover[1], cover[0], "") if cover else None
        # Prefer a different image for each section, even with Highlights off.
        used = {hero["image"]} if hero else set()

        def choose(candidates):
            photo = next((p for p in candidates if p["image"] not in used), None)
            if not photo and candidates:
                photo = candidates[0]
            if photo:
                used.add(photo["image"])
                return _gallery_item(photo, None, "")
            return None

        roots = self.branches(None)
        for branch in roots:
            branch["cover"] = choose([s.cover for s in model.groups[branch["node"]] if s.cover])
        life_cover = choose([s.cover for s in model.life_list if s.cover])
        highlights_cover = choose([p for _, photos in model.buckets for p in photos] + model.unidentified)
        family_cover = choose([s.cover for group in model.families.values() for s in group if s.cover])
        return self._page(
            "index.html", "index.html", None,
            roots=roots,
            front_page_title=self.front_page.title if self.front_page else "",
            front_page=[_gallery_item(photo, species, "") for species, photo in chosen],
            species_count=len(model.species_pages),
            photo_count=len(model.photos), hero=hero,
            family_count=len(model.families),
            family_cover=family_cover, life_list_cover=life_cover, highlights_cover=highlights_cover,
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

    def branches(self, parent: _Taxon | None) -> list[dict[str, Any]]:
        cards = []
        for node in self.model.children.get(parent, {}):
            members = self.model.groups[node]
            cards.append({
                "node": node, "count": len(members),
                "cover": next((s.cover for s in members if s.cover), None),
                "genera": node.rank == "family" and node in self.model.children,
            })
        return cards

    def taxon(self, node: _Taxon, members: list[_Species]) -> SitePage:
        if node.rank == "family":
            return self.guide_page(node.path)
        lineage = members[0].ancestors
        branches = self.branches(node)
        return self._page(
            node.path, "taxon.html", node.label, node=node, count=len(members),
            ancestors=lineage[:lineage.index(node)], branches=branches,
            leaves=[_species_card(s, "../") for s in self.model.leaves.get(node, [])],
        )

    def album(self, family: _Taxon, path: str) -> SitePage:
        photos = [
            {"id": p.get("id"), "image": "../" + p["image"], "name": s.name,
             "href": f"../species/{s.slug}.html",
             "date": _format_date(p.get("timestamp"))}
            for s in self.model.families[family] for p in s.photos
        ]
        return SitePage(path, f"/* {GENERATOR_MARKER} */\nconst familyPhotos = {json.dumps(photos)};\n")

    def map_page(self) -> SitePage:
        from .land import LAND

        places = []
        for (lat, lon), ids in sorted(self.model.places.items(), reverse=True):
            photos = []
            for pid in ids:
                species, photo = self.model.photos[pid]
                photos.append(_gallery_item(photo, species, ""))
            places.append({
                "x": (lon + 180) / 3.6, "y": (90 - lat) / 1.8,
                "label": f"{abs(lat):.1f}°{'N' if lat >= 0 else 'S'}  {abs(lon):.1f}°{'E' if lon >= 0 else 'W'}",
                "photos": photos,
            })
        return self._page("map.html", "map.html", "Map", land=LAND, places=places)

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
        family = species.lineage.get("family")
        return self._page(
            f"species/{species.slug}.html", "species.html", species.name,
            species=species,
            album=self.model.albums.get(family) if family else None,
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
    points: dict[int, tuple[float, float]] | None = None,
    cover_id: int | None = None,
    front_page: FrontPage | None = None,
    family_guide: FamilyGuide | None = None,
) -> list[SitePage]:
    """Every page, stylesheet and script, in a stable order."""
    model = _SiteModel(life_list, highlights, points)
    renderer = _Renderer(model, title, generated_at, cover_id, front_page, family_guide or FamilyGuide())
    pages = [renderer.index()]
    if model.has_life_list:
        pages.append(renderer.life_list())
    if model.has_highlights:
        pages.append(renderer.highlights())
    if renderer.guide:
        pages.append(renderer.guide_page("families.html"))
        pages.extend(SitePage(path, content) for path, content in zip(GUIDE_PATHS, renderer.guide.assets(), strict=True))
    pages.extend(renderer.taxon(n, members) for n, members in model.groups.items())
    pages.extend(renderer.album(n, path) for n, path in model.albums.items())
    if model.places:
        pages.append(renderer.map_page())
    pages.extend(renderer.species(s) for s in model.species_pages)
    pages.append(SitePage(STYLESHEET_PATH, STYLESHEET))
    pages.append(SitePage(VIEWER_PATH, f"/* {GENERATOR_MARKER} */\n" + VIEWER))
    return pages


def plan_page_paths(life_list: dict[str, Any], highlights: dict[str, Any], *,
                    points: dict[int, tuple[float, float]] | None = None) -> list[str]:
    """The paths ``build_pages`` writes, without rendering them.

    The preflight calls this before any photo is exported, so a species whose
    photos would all fail to export is still counted; the real publish then
    writes its page only if it is on the Life List.
    """
    model = _SiteModel(_with_images(life_list), _with_images(highlights), points)
    paths = ["index.html"]
    if model.has_life_list:
        paths.append("life-list.html")
    if model.has_highlights:
        paths.append("highlights.html")
    if model.families:
        paths.append("families.html")
        paths.extend(GUIDE_PATHS)
    paths.extend(n.path for n in model.groups)
    paths.extend(model.albums.values())
    if model.places:
        paths.append("map.html")
    paths.extend(f"species/{s.slug}.html" for s in model.species_pages)
    paths.extend([STYLESHEET_PATH, VIEWER_PATH])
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
