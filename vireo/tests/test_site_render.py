"""The published site's pages, built from Life List and Highlights payloads."""

import json

import site_render


def _photo(photo_id, species, **extra):
    return {
        "id": photo_id,
        "species": species,
        "timestamp": "2024-05-02T08:30:00",
        "image": f"images/photos/p-{photo_id}.jpg",
        "thumb": f"images/thumbs/p-{photo_id}.jpg",
        "image_width": 1600, "image_height": 1067,
        "thumb_width": 640, "thumb_height": 427,
        **extra,
    }


def _life_list(*entries):
    return {"species": list(entries), "meta": {}}


def _entry(name, number, photos, **extra):
    return {
        "species": name, "number": number, "first_seen": "2024-05-02T08:30:00",
        "last_seen": "2024-06-10T09:00:00", "locations": [],
        "best": photos[0] if photos else None, "photos": photos, **extra,
    }


def _pages(life_list, highlights=None, **kwargs):
    pages = site_render.build_pages(life_list, highlights or {"buckets": []}, **kwargs)
    return {page.path: page.content for page in pages}


def test_names_are_escaped_everywhere():
    hostile = '<script>alert("x")</script>'
    pages = _pages(
        _life_list(_entry(hostile, 1, [_photo(1, hostile)])),
        title='"><img src=x onerror=alert(1)>',
    )
    for path, html in pages.items():
        if path.endswith(".html"):
            assert "<script>" not in html
            assert "<img src=x" not in html
    assert "&lt;script&gt;" in pages["life-list.html"]


def test_every_page_carries_the_marker_and_links_relatively():
    pages = _pages(_life_list(_entry("Snowy Egret", 1, [_photo(1, "Snowy Egret")])))
    for html in pages.values():
        assert site_render.GENERATOR_MARKER in html[:4096]
    species = pages["species/snowy-egret.html"]
    assert 'href="../index.html"' in species
    assert 'src="../images/thumbs/p-1.jpg"' in species
    assert 'src="../images/photos/p-1.jpg"' in species
    assert 'width="640" height="427"' in species
    assert "May 2, 2024" in species and "Jun 10, 2024" in species


def test_colliding_slugs_get_distinct_pages():
    pages = _pages(_life_list(
        _entry("Gray Jay", 1, [_photo(1, "Gray Jay")]),
        _entry("Gray-Jay", 2, [_photo(2, "Gray-Jay")]),
    ))
    assert "species/gray-jay.html" in pages
    assert "species/gray-jay-2.html" in pages


def test_different_taxa_with_the_same_name_get_separate_pages():
    life = _life_list(
        _entry("Shared Bird", 1, [_photo(1, "Shared Bird")], taxon_id=1,
               scientific_name="Avis prima", locations=["Marsh Pond"]),
        _entry("Shared Bird", 2, [_photo(2, "Shared Bird")], taxon_id=2,
               scientific_name="Avis secunda", locations=["Ridge Trail"]),
    )
    pages = _pages(life)
    first, second = pages["species/shared-bird.html"], pages["species/shared-bird-2.html"]
    assert "Avis prima" in first and "Avis secunda" not in first
    assert "Marsh Pond" in first and "Ridge Trail" not in first
    assert "p-1.jpg" in first and "p-2.jpg" not in first
    assert "Avis secunda" in second and "Avis prima" not in second
    assert "Ridge Trail" in second and "Marsh Pond" not in second
    assert "p-2.jpg" in second and "p-1.jpg" not in second
    assert 'href="species/shared-bird.html"' in pages["life-list.html"]
    assert 'href="species/shared-bird-2.html"' in pages["life-list.html"]
    built = [p.path for p in site_render.build_pages(life, {"buckets": []})]
    assert site_render.plan_page_paths(life, {"buckets": []}) == built


def test_plan_matches_the_pages_built():
    life = _life_list(
        _entry("Snowy Egret", 1, [_photo(1, "Snowy Egret")]),
        _entry("Least Tern", 2, [_photo(2, "Least Tern")]),
    )
    highlights = {
        "buckets": [{"species": "Osprey", "photos": [_photo(3, "Osprey")]}],
        "unidentified": {"photos": [_photo(4, None)]},
    }
    built = [p.path for p in site_render.build_pages(life, highlights)]
    assert site_render.plan_page_paths(life, highlights) == built
    assert "species/osprey.html" in built


def test_a_species_without_an_exported_photo_stays_on_the_life_list():
    failed = {"id": 9, "species": "Least Tern"}  # export failed: no image
    pages = _pages(_life_list(_entry("Least Tern", 1, [failed])))
    assert "Least Tern" in pages["life-list.html"]
    assert "No photo published" in pages["life-list.html"]
    assert "No photo of this species was published." in pages["species/least-tern.html"]


def test_life_list_groups_by_class_only_when_there_are_several():
    one_class = _pages(_life_list(
        _entry("Snowy Egret", 1, [_photo(1, "Snowy Egret")], taxonomic_class="Aves"),
    ))
    assert "<h2>" not in one_class["life-list.html"]
    two_classes = _pages(_life_list(
        _entry("Snowy Egret", 1, [_photo(1, "Snowy Egret")], taxonomic_class="Aves"),
        _entry("Coyote", 2, [_photo(2, "Coyote")], taxonomic_class="Mammalia"),
    ))
    assert "Aves" in two_classes["life-list.html"]
    assert "Mammalia" in two_classes["life-list.html"]


def test_without_highlights_there_is_no_highlights_page_or_link():
    pages = _pages(_life_list(_entry("Snowy Egret", 1, [_photo(1, "Snowy Egret")])))
    assert "highlights.html" not in pages
    assert "highlights.html" not in pages["index.html"]


def test_front_page_shows_the_chosen_photos_in_order_and_nothing_it_picked():
    life = _life_list(*(
        _entry(name, n, [_photo(n * 10, name), _photo(n * 10 + 1, name)])
        for n, name in enumerate(["Snowy Egret", "Least Tern", "Osprey"], 1)
    ))
    plain = _pages(life)["index.html"]
    assert 'class="tile"' not in plain and "Featured" not in plain

    # Photo 99 was not published, so it cannot be shown.
    chosen = site_render.FrontPage("My <favorites>", (31, 99, 10))
    index = _pages(life, front_page=chosen)["index.html"]
    assert "<h2>My &lt;favorites&gt;</h2>" in index
    gallery = index.split("<h2>My", 1)[1]
    assert gallery.count('class="tile"') == 2
    assert gallery.index("p-31.jpg") < gallery.index("p-10.jpg")
    # The first chosen photo is the cover unless the user picked another.
    assert '<img src="images/photos/p-31.jpg"' in index
    assert '<img src="images/photos/p-20.jpg"' in _pages(life, front_page=chosen, cover_id=20)["index.html"]


def test_foreign_files_finds_pages_without_the_marker(tmp_path):
    (tmp_path / "index.html").write_text("<html>mine</html>")
    (tmp_path / "life-list.html").write_text(
        f"<!-- {site_render.GENERATOR_MARKER} --><html></html>"
    )
    found = site_render.foreign_files(tmp_path, ["index.html", "life-list.html", "highlights.html"])
    assert found == ["index.html"]


def test_front_page_section_cards_use_different_photos():
    egret = _photo(1, "Snowy Egret")
    tern = _photo(2, "Least Tern")
    index = _pages(
        _life_list(_entry("Snowy Egret", 1, [egret])),
        {"buckets": [{"species": "Snowy Egret", "photos": [egret]},
                     {"species": "Least Tern", "photos": [tern]}]},
    )["index.html"]
    life_card, highlights_card = index.split('class="section-card"')[1:3]
    assert "p-1.jpg" in life_card
    assert "p-2.jpg" in highlights_card


def test_field_guide_groups_by_identity_and_handles_unknown_species():
    birds = {"id": 1, "name": "Aves", "common_name": "Birds"}
    lineage = {
        "class": birds,
        "order": {"id": 2, "name": "Piciformes", "common_name": "Woodpeckers and Allies"},
        "family": {"id": 3, "name": "Picidae", "common_name": "Woodpeckers"},
        "genus": {"id": 4, "name": "Colaptes"},
    }
    life = _life_list(
        _entry("Northern Flicker", 1, [_photo(1, "Northern Flicker")], taxonomic_class=birds,
               lineage=lineage, scientific_name="Colaptes auratus"),
        _entry("Acorn Woodpecker", 2, [_photo(2, "Acorn Woodpecker")], taxonomic_class=birds,
               lineage={**lineage, "genus": {"id": 5, "name": "Melanerpes"}}),
        _entry("Unknown", 3, [], taxonomic_class=None),
    )
    points = {1: (12.3, -45.6), 2: (12.3, -45.6), 99: (0, 0)}
    pages = _pages(life, points=points, cover_id=2)
    assert list(pages) == site_render.plan_page_paths(life, {}, points=points)
    assert 'src="images/photos/p-2.jpg"' in pages["index.html"]
    assert "Birds" in pages["families.html"]
    family = pages["families/picidae-3.html"]
    assert "Northern Flicker" in family and "Acorn Woodpecker" in family
    assert "Unknown" not in family and "Unknown" in pages["life-list.html"]
    assert 'href="../taxonomy/genus-4.html"' in pages["species/northern-flicker.html"]
    assert 'id="genus-4"' in family
    assert pages["map.html"].count('class="pin"') == 1
    assert "12.3°N" in pages["map.html"] and "45.6°W" in pages["map.html"]
    assert "map.html" not in _pages(life, points={99: (0, 0)})
    assert "p-99.jpg" not in _pages(life, cover_id=99)["index.html"]


def test_class_object_without_lineage_and_missing_photos():
    life = _life_list(
        _entry("Jay", 1, [], taxonomic_class={"name": "Aves", "id": 1, "common_name": "Birds"}),
        _entry("Coyote", 2, [], taxonomic_class={"name": "Mammalia", "id": 2}),
    )
    pages = _pages(life)
    assert "Birds" in pages["life-list.html"] and "Mammalia" in pages["life-list.html"]
    assert "families.html" not in pages
    assert "map.html" not in pages


def test_taxonomy_skips_missing_ranks_and_keeps_species_without_a_genus():
    birds = {"id": 1, "name": "Aves", "common_name": "Birds"}
    lineage = {"class": birds, "family": {"id": 2, "name": "Hirundinidae"}}
    life = _life_list(
        _entry("Martin", 1, [_photo(1, "Martin")],
               lineage={**lineage, "genus": {"id": 3, "name": "Progne"}}),
        _entry("Swallow", 2, [], lineage=lineage),
        _entry("Other bird", 3, [], lineage={"class": birds}),
    )
    pages = _pages(life)
    assert list(pages) == site_render.plan_page_paths(life, {})
    assert 'href="taxonomy/class-1.html"' in pages["index.html"]
    birds_page = pages["taxonomy/class-1.html"]
    assert 'href="../families/hirundinidae-2.html#genera"' in birds_page
    assert 'href="../species/other-bird.html"' in birds_page
    family = pages["families/hirundinidae-2.html"]
    assert 'href="../taxonomy/genus-3.html"' in family
    assert 'id="genus-3"' in family and 'id="unassigned"' in family
    assert family.count('href="../species/swallow.html"') == 1
    assert family.count('href="../species/martin.html#photo-1"') == 1
    assert 'href="../species/martin.html"' in pages["taxonomy/genus-3.html"]
    assert "assets/family-2.js" not in pages


def test_family_home_renders_species_and_uses_only_published_photos():
    lineage = {
        "family": {"id": 20, "name": "Ramphastidae", "common_name": "Toucans"},
        "genus": {"id": 21, "name": "Ramphastos"},
    }
    life = _life_list(
        _entry("Egret", 1, [_photo(1, "Egret")], lineage={"family": {"id": 10, "name": "Ardeidae"}}),
        _entry("Toco Toucan", 2, [_photo(2, "Toco Toucan")], lineage=lineage),
        _entry("Keel-billed Toucan", 3, [_photo(3, "Keel-billed Toucan"), _photo(4, "Keel-billed Toucan")],
               lineage=lineage, scientific_name="Ramphastos sulfuratus"),
        _entry("Unknown family", 4, [_photo(5, "Unknown family")]),
    )
    options = site_render.FamilyGuide(home=True, order=("Ramphastidae",),
                                      cover_species={"Ramphastidae": "keel-billed-toucan"},
                                      labels={"Ardeidae": "Herons & Egrets"})
    pages = _pages(life, family_guide=options, cover_id=4,
                   front_page=site_render.FrontPage("Favorites", (5, 4, 99)))
    assert list(pages) == site_render.plan_page_paths(life, {})
    assert all(site_render.GENERATOR_MARKER in text[:4096] for text in pages.values())
    home = pages["index.html"]
    assert home.index("Ramphastidae") < home.index("Herons &amp; Egrets")
    assert 'name="vireo-cover" content="images/photos/p-4.jpg"' in home
    assert home.index('data-photo-id="5"') < home.index('data-photo-id="4"')
    assert 'data-photo-id="99"' not in home
    assert 'src="images/thumbs/p-3.jpg"' in home
    family = pages["families/ramphastidae-20.html"]
    assert family.count('class="tile"') == 2 and family.count('>2 species</span>') == 2
    assert 'id="genus-21"' in family and 'href="../species/keel-billed-toucan.html#photo-3"' in family
    assert 'src="../assets/guide.js"' in family and '<path d=""' not in family
    assert "data:font/woff2;base64," in pages["assets/guide.css"]
    data = pages["assets/guide-data.js"]
    assert "timestamp" not in data and "locations" not in data
    catalog = json.loads(data.split("const vireoGuide = ")[1].rstrip(";\n"))
    species = catalog["families"][0]["genera"][0]["species"]
    assert [p["id"] for item in species for p in item["photos"]] == ["3", "4", "2"]
    assert catalog["others"][0]["photos"][0]["id"] == "5"


def test_family_home_falls_back_to_the_existing_cover_without_families():
    life = _life_list(_entry("Egret", 1, [_photo(1, "Egret")]))
    assert _pages(life, family_guide=site_render.FamilyGuide(home=True)) == _pages(life)
