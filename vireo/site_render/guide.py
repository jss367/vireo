"""Portable family browser built from the same taxon identities as the Life List."""

from __future__ import annotations

import base64
import json
from dataclasses import dataclass, field
from functools import cache
from itertools import chain
from pathlib import Path
from typing import TYPE_CHECKING, Any

from jinja2 import Environment, FileSystemLoader

from .theme import GENERATOR_MARKER

if TYPE_CHECKING:
    from .pages import _SiteModel, _Species, _Taxon

_ICONS = {
    "left": "M21 12H3m7-7-7 7 7 7",
    "right": "M3 12h18m-7-7 7 7-7 7",
    "close": "M5 5l14 14M19 5 5 19",
    "open": "M5 19 19 5M5 5h14v14",
    "search": "M16 16l5 5 M18 10.5a7.5 7.5 0 1 0 0 .01",
    "covers": "M3 3h7v7H3zM14 3h7v7h-7zM3 14h7v7H3zM14 14h7v7h-7z",
    "split": "M3 4h18v16H3zM10 4v16M5.5 8h2M5.5 12h2M5.5 16h2",
    "expand": "M4 9V4h5m6 0h5v5M4 15v5h5m6 0h5v-5",
}
ASSETS = Path(__file__).with_name("guide_assets")
GUIDE_PATHS = ("assets/guide.css", "assets/guide.js", "assets/guide-data.js")
_ENV = Environment(loader=FileSystemLoader(ASSETS), autoescape=True, trim_blocks=True, lstrip_blocks=True)


@dataclass(frozen=True)
class FamilyGuide:
    """Optional editorial choices. Missing preferences fall back to the published selection."""

    home: bool = False
    order: tuple[str, ...] = ()
    cover_species: dict[str, str] = field(default_factory=dict)
    labels: dict[str, str] = field(default_factory=dict)


@cache
def _stylesheet() -> str:
    # Fonts travel with the marked stylesheet so offline exports and the
    # publisher's overwrite protection need no special binary file handling.
    fonts = ASSETS / "fonts"
    license_text = (fonts / "LICENSE.txt").read_text(encoding="utf-8")
    css = (ASSETS / "guide.css").read_text(encoding="utf-8")
    for font in fonts.glob("*.woff2"):
        encoded = base64.b64encode(font.read_bytes()).decode("ascii")
        css = css.replace(f"fonts/{font.name}", f"data:font/woff2;base64,{encoded}")
    return f"/* {license_text.rstrip()} */\n{css}"


def _photo(photo: dict[str, Any]) -> dict[str, str]:
    return {
        "id": str(photo.get("id") or photo["image"]),
        "thumb": photo.get("thumb") or photo["image"],
        "image": photo["image"],
    }


def _species(member: _Species) -> dict[str, Any]:
    name = member.name
    scientific = member.scientific_name or ""
    suffix = f" ({scientific})"
    if scientific and name.casefold().endswith(suffix.casefold()):
        name = name[:-len(suffix)]
    return {
        "name": name, "scientific": scientific, "href": f"species/{member.slug}.html",
        "photos": [_photo(p) for p in member.photos],
    }


def _family(node: _Taxon, members: list[_Species], rank: int, options: FamilyGuide) -> dict[str, Any]:
    lineage = members[0].lineage
    ancestors = [n for n in members[0].ancestors if n.rank in ("class", "order")]
    by_genus: dict[_Taxon | None, list[_Species]] = {}
    for member in members:
        by_genus.setdefault(member.lineage.get("genus"), []).append(member)
    preferred = options.cover_species.get(node.name)
    cover = next((s.cover for s in members if s.cover and s.slug == preferred), None)
    cover = cover or next((s.cover for s in members if s.cover), None)
    genera = []
    for genus, group in by_genus.items():
        group.sort(key=lambda member: member.slug != preferred)
        genera.append({
            "id": f"genus-{genus.id}" if genus else "unassigned",
            "name": genus.name if genus else "",
            "species": [_species(member) for member in group],
        })
    genera.sort(key=lambda g: (not g["name"], -len(g["species"]), g["name"]))
    return {
        "name": options.labels.get(node.name, node.label),
        "scientific": node.name, "href": node.path, "rank": rank, "count": len(members),
        "group": f"class-{lineage['class'].id}" if "class" in lineage else "",
        "order": f"order-{lineage['order'].id}" if "order" in lineage else "",
        "ancestors": " ".join(f"{n.name} {n.label}" for n in ancestors),
        "cover": (cover.get("thumb") or cover["image"]) if cover else "",
        "image": cover["image"] if cover else "",
        "genera": genera,
    }


class Guide:
    """One catalog for the static directory, family pages and continuous viewer."""

    def __init__(self, model: _SiteModel, options: FamilyGuide) -> None:
        self.home = options.home
        priority = {name: i for i, name in enumerate(options.order)}
        self.families = [
            _family(node, members, rank, options)
            for rank, (node, members) in enumerate(model.families.items())
        ]
        self.families.sort(key=lambda f: (
            priority.get(f["scientific"], len(priority)), f["name"].casefold(),
        ))
        self.positions = {family["href"]: i for i, family in enumerate(self.families)}
        self.groups = {
            f"{n.rank}-{n.id}": n.label for n in model.groups if n.rank in ("class", "order")
        }
        # Preserve photographs outside a known family, including collections
        # with no species match. They never inflate any taxon's species count.
        self.others = [_species(s) for s in model.species_pages if "family" not in s.lineage]
        for photo in model.unidentified:
            self.others.append({
                "name": photo.get("species") or "Unidentified", "scientific": "",
                "href": "highlights.html", "photos": [_photo(photo)],
            })
        grouped = (s for f in self.families for genus in f["genera"] for s in genus["species"])
        self.photos = {
            photo["id"]: (species, photo)
            for species in chain(grouped, self.others)
            for photo in species["photos"]
        }
        self.species_count = len(model.species_pages)
        self.photo_count = len(model.photos)

    def assets(self) -> list[str]:
        data = json.dumps({"families": self.families, "others": self.others}, ensure_ascii=True)
        # A classic script works from file:// without fetch or a module loader.
        code = (ASSETS / "guide.js").read_text(encoding="utf-8")
        marker = f"/* {GENERATOR_MARKER} */\n"
        return [marker + _stylesheet(), marker + code, marker + f"const vireoGuide = {data};\n"]

    def render(self, path: str, **context: Any) -> str:
        selected = self.positions.get(path)
        return _ENV.get_template("guide.html").render(
            guide=self, families=self.families, position=selected,
            family=self.families[selected] if selected is not None else None,
            root="../" * path.count("/"), marker=GENERATOR_MARKER, icons=_ICONS, **context,
        )
