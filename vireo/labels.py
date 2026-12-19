"""Fetch regional species labels from iNaturalist for classification."""

import contextlib
import hashlib
import http.client
import json
import logging
import os
import re
import ssl
import tempfile
import threading
import urllib.parse
import urllib.request
from collections import OrderedDict

import certifi
from app_paths import default_path
from bundled_data import load_bundled_json
from file_replace import replace_file

log = logging.getLogger(__name__)

# Use certifi's CA bundle so HTTPS works on macOS without Install Certificates.command
_ssl_ctx = ssl.create_default_context(cafile=certifi.where())

INAT_API = "https://api.inaturalist.org/v1"

LABELS_DIR = default_path("labels")


class SpeciesLabels(list):
    """Prompt strings plus optional source identities; text remains unchanged.

    ``disambiguated`` and ``dropped_ambiguous`` record what
    :func:`disambiguate_labels` did to prompts two taxa would otherwise
    share, so callers can say so instead of presenting a silently shorter
    list (CORE_PHILOSOPHY: no black boxes). Both are plain lists of the
    final prompt strings and are not part of the label text itself.
    ``hybrid_crosses`` lists the prompts :func:`is_hybrid_cross` kept out of
    the classifier input, for the same reason. Their source identities are
    retained separately so saving still preserves manual tagging and recovery.
    """

    def __init__(self, names=(), identities=None, disambiguated=(), dropped=(),
                 hybrid_crosses=(), hybrid_cross_identities=None):
        super().__init__(names)
        self.identities = identities or {}
        self.disambiguated = list(disambiguated)
        self.dropped_ambiguous = list(dropped)
        self.hybrid_crosses = list(hybrid_crosses)
        self.hybrid_cross_identities = hybrid_cross_identities or {}


# "Genus × epithet" and "× Genus epithet" name a hybrid taxon in its own
# right (London plane, Platanus × hispanica); anything else holding the sign
# names the two parents of a cross.
_NAMED_HYBRID_TAXON = re.compile(
    r"^(?:[A-Z][a-z-]+ × [a-z-]+|× ?[A-Z][a-z-]+(?: [a-z-]+)?)$"
)


def is_hybrid_cross(name, entry=None):
    """Does this label name a cross between two parent taxa?

    "Common Black × Red-shouldered Hawk" is not a species the classifier can
    tell from its parents: the prompt embeds between them, takes probability
    from both and wins on crops that show neither clearly, so a regional list
    is classified without its crosses. The scientific name decides when the
    list records one ("Buteogallus anthracinus × Buteo lineatus"), so a cross
    with a plain common name is caught and a hybrid taxon with its own name
    ("Freeman's Maple", Acer × freemanii) is kept; a list without identities
    is judged on the prompt text.
    """
    scientific = entry.get("scientific_name") if isinstance(entry, dict) else None
    text = (scientific if isinstance(scientific, str) and scientific.strip() else name).strip()
    return "×" in text and not _NAMED_HYBRID_TAXON.match(text)


def _text_identity(names):
    return hashlib.sha256("\n".join(names).encode("utf-8")).hexdigest()


def _preferred_spelling(variants):
    """Pick one spelling for prompts that fold to the same keyword key.

    Prefer a spelling ``normalize_keyword_display`` leaves unchanged (i.e.
    already in the storage form, so the classifier's label and what
    ``add_prediction`` writes agree byte-for-byte). Sort first so both the
    preference and the fallback are deterministic regardless of label-set
    order.
    """
    from keyword_normalization import normalize_keyword_display

    if len(variants) == 1:
        return variants[0]
    ordered = sorted(variants)
    return next(
        (v for v in ordered if normalize_keyword_display(v) == v), ordered[0]
    )


def _representative_entry(members):
    """One identity for a taxon named by several sources.

    Names and ranks can change without changing the source taxon, so keep
    metadata selection deterministic across label-set order.
    """
    return min(
        (member[-1] for member in members),
        key=lambda value: json.dumps(value, sort_keys=True),
    )


def _taxon_key(entry):
    """What makes two identities the same taxon here.

    Identity first, binomial as the fallback: a source that names a
    species without an iNat ID still has to count as its own taxon.
    """
    entry = entry or {}
    return (entry.get("taxon_id")
            or (entry.get("scientific_name") or "").casefold()
            or None)


def _base_name(name, entry):
    """A prompt with its own scientific-name qualifier stripped.

    ``Honey Mushroom (Armillaria alpha)`` and a bare ``Honey Mushroom``
    for a second Armillaria are the same common name and must be weighed
    as one collision, or a merge of an already-qualified list with a list
    that never had to qualify would keep the bare prompt and hand the
    classifier back the ambiguity this module exists to remove. Both
    qualifiers this module writes count — the binomial and the
    ``(taxon N)`` fallback, which is equally persistable — and only a
    suffix that is the entry's *own* identity is stripped, so parentheses
    that belong to the name survive.
    """
    entry = entry or {}
    for qualifier in (entry.get("scientific_name"),
                      f"taxon {entry['taxon_id']}" if entry.get("taxon_id") else None):
        if not qualifier:
            continue
        suffix = f" ({qualifier})"
        if len(name) > len(suffix) and name.lower().endswith(suffix.lower()):
            return name[: -len(suffix)]
    return name


def _qualified_name(name, entry):
    """``Common Name (Scientific name)`` — the prompt for a shared name.

    Takes the whole identity, not just the binomial: the name may arrive
    carrying either qualifier this module writes, and re-qualifying
    ``Parrot (taxon 99999)`` without stripping its own suffix first would
    stack them.
    """
    from keyword_normalization import keyword_match_key

    scientific_name = (entry or {}).get("scientific_name")
    if not scientific_name:
        return name
    if keyword_match_key(name) == keyword_match_key(scientific_name):
        return name  # the prompt already *is* the binomial
    return f"{_base_name(name, entry)} ({scientific_name})"


def _emit_label_groups(groups):
    """Fold each name group into prompts: ``(emitted, dropped)``.

    One prompt per uncontested group, one per taxon in a contested group;
    ``dropped`` holds the unattributable prompts of contested groups.
    """
    emitted, dropped = [], []
    for group in groups.values():
        by_taxon = {}
        unattributed = []
        for index, name, entry in group:
            scientific_name = entry.get("scientific_name")
            if entry.get("ambiguous") or not scientific_name:
                unattributed.append((index, name, entry))
            else:
                by_taxon.setdefault(_taxon_key(entry), []).append(
                    (index, name, entry)
                )
        contested = len(by_taxon) > 1 or any(
            entry.get("ambiguous") for _i, _name, entry in unattributed
        )
        if not contested:
            # One taxon, or none at all: keep the historical spelling fold.
            # Every record in the group backs the surviving prompt, including
            # a spelling that lost the fold — it named the same species.
            spelling = _preferred_spelling([name for _i, name, _e in group])
            members = next(iter(by_taxon.values()), [])
            entry = _representative_entry(members) if members else None
            emitted.append([spelling, entry, spelling, False,
                            {index for index, _n, _e in group}])
            continue
        for members in by_taxon.values():
            spelling = _preferred_spelling([name for _i, name, _e in members])
            entry = _representative_entry(members)
            qualified = _qualified_name(spelling, entry)
            emitted.append([qualified, entry, spelling, True,
                            {index for index, _n, _e in members}])
        # A prompt with no scientific name in a contested group cannot be
        # qualified — and must not stand, because it would answer for
        # whichever taxon the model happened to mean.
        dropped.extend(name for _i, name, _e in unattributed)
    return emitted, dropped


def _contested_names(records):
    """Match keys that two or more taxa claim among ``records``."""
    from keyword_normalization import keyword_match_key

    claims = {}
    for record in records:
        claims.setdefault(keyword_match_key(record[0]), set()).add(
            _taxon_key(record[1])
        )
    return {key for key, taxa in claims.items() if len(taxa) > 1}


def _settle_contested_names(emitted, dropped):
    """Re-qualify emitted prompts that still collide by taxon id.

    Prompts with no taxon id left to tell them apart go to ``dropped``.
    """
    from keyword_normalization import keyword_match_key

    # Two groups can still land on one string: a source whose common name
    # literally reads "Foo (Alpha beta)" for another taxon, or two taxon
    # IDs sharing a binomial. Taking the collision after every group has
    # spoken keeps the outcome independent of label-set order, and the
    # taxon form is one ``SpeciesResolver.explicit_source`` already reads.
    # Fold the claim key the way SQLite and ``add_prediction`` do: two
    # prompts that differ only in case are one keyword downstream, so a
    # shared binomial under two taxon IDs collides even when the strings
    # are not byte-identical.
    settled = []
    disputed = _contested_names(emitted)
    for name, entry, spelling, was_split, sources in emitted:
        if keyword_match_key(name) in disputed:
            taxon_id = (entry or {}).get("taxon_id")
            if not taxon_id:
                # Nothing left to tell it apart by; it would answer for a
                # taxon that is not its own.
                dropped.append(name)
                continue
            # Strip whichever qualifier the spelling already carries, so a
            # reloaded fallback is re-qualified rather than stacked.
            name = f"{_base_name(spelling, entry)} (taxon {taxon_id})"
            was_split = True
        settled.append([name, entry, spelling, was_split, sources])
    return settled


def _settled_name_winners(settled):
    """``(still_disputed, winner)``: keys still shared, and who keeps each."""
    from keyword_normalization import keyword_match_key

    # A generated fallback can land on a name a third source already uses
    # verbatim. Nothing is left to qualify by at that point, so keep the
    # claimant the prompt actually names — ``explicit_source`` reads the
    # taxon out of the string, and attributing it to anyone else would be
    # wrong — and report the rest rather than overwriting an identity.
    still_disputed = _contested_names(settled)
    winner = {}
    for index in sorted(
        (i for i, r in enumerate(settled)
         if keyword_match_key(r[0]) in still_disputed),
        key=lambda i: (
            # The prompt names a taxon: that claimant, not another, is who
            # ``explicit_source`` would read out of it.
            f" (taxon {(settled[i][1] or {}).get('taxon_id')})" not in settled[i][0],
            json.dumps(settled[i][1], sort_keys=True),
        ),
    ):
        winner.setdefault(keyword_match_key(settled[index][0]), index)
    return still_disputed, winner


def disambiguate_labels(records):
    """Split prompts that two different taxa would otherwise share.

    iNaturalist's ``preferred_common_name`` is not unique: a single
    regional list gives "Honey Mushroom" to several *Armillaria* species,
    and case-only variants (``Chia`` = *Salvia columbariae* vs ``chia`` =
    *Salvia hispanica*) collide again once folded through
    ``keyword_match_key``. Feeding the classifier one prompt for two taxa
    means every prediction on it is unattributable, so ``Classifier``
    refuses the whole label set.

    ``records`` is a list of ``(name, identity_or_None)`` in source order.
    Groups that name a single taxon (or carry no source identity at all)
    collapse to one prompt, so their prompt text — and therefore
    ``compute_fingerprint`` and every cached run keyed on it — does not
    depend on this rewrite. A group naming two or more taxa is rewritten to ``Common
    Name (Scientific name)`` per taxon, which ``SpeciesResolver`` already
    reads back as explicit taxon evidence.

    Returns ``(names, identities, disambiguated, dropped, sources)``.
    ``dropped`` holds prompts no source can pin to one taxon — an older
    label file stores only ``{"ambiguous": True}`` for those, discarding
    the scientific names needed to split them, so they are left out
    rather than poisoning the run. Re-downloading the list recovers them.
    ``sources`` maps each
    surviving prompt to the indices of the records that produced it,
    which is the only exact answer to "did this file back a class" —
    every proxy for it (the name, the taxon, the collision group) is
    shared with records that did not.
    """
    # Import here rather than at module load: ``labels.py`` is imported
    # from environments (packaging, first-run bootstrap) that don't yet
    # have ``vireo/`` on ``sys.path``, and this helper is only reachable
    # once the app is running. Same for the other keyword_normalization
    # imports in this module.
    from keyword_normalization import keyword_match_key

    groups = {}
    for index, (name, entry) in enumerate(records):
        # Key on the unqualified name so an already-split prompt and a
        # bare one for a sibling taxon meet in the same group.
        key = keyword_match_key(_base_name(name, entry)) or name
        groups.setdefault(key, []).append((index, name, entry or {}))

    emitted, dropped = _emit_label_groups(groups)
    settled = _settle_contested_names(emitted, dropped)
    still_disputed, winner = _settled_name_winners(settled)

    names, identities, disambiguated, sources = [], {}, [], {}
    for index, (name, entry, _spelling, was_split, record_ids) in enumerate(settled):
        key = keyword_match_key(name)
        if key in still_disputed and winner[key] != index:
            dropped.append(name)
            continue
        names.append(name)
        sources[name] = record_ids
        if entry:
            identities[name] = entry
        if was_split:
            disambiguated.append(name)
    return names, identities, disambiguated, dropped, sources


# Major taxonomic groups with their iNaturalist taxon IDs
TAXON_GROUPS = load_bundled_json("taxon_groups.json")


def search_places(query):
    """Search for places by name using iNaturalist API.

    Args:
        query: search string (e.g., "California", "Virginia")

    Returns:
        list of {id, name, display_name, place_type}
    """
    params = urllib.parse.urlencode({"q": query})
    url = f"{INAT_API}/places/autocomplete?{params}"
    log.info("Searching iNaturalist places: %s", query)

    try:
        req = urllib.request.Request(url, headers={"User-Agent": "Vireo/1.0"})
        with urllib.request.urlopen(req, timeout=10, context=_ssl_ctx) as resp:
            data = json.loads(resp.read())
    except (OSError, ValueError, http.client.HTTPException, RecursionError):
        log.warning(
            "Failed to search iNaturalist places for '%s'", query, exc_info=True
        )
        return []

    results = []
    for r in data.get("results", []):
        results.append(
            {
                "id": r["id"],
                "name": r.get("name", ""),
                "display_name": r.get("display_name", r.get("name", "")),
            }
        )
    log.info("Found %d places for '%s'", len(results), query)
    return results


OBSERVATION_FILTERS = {
    "research": {
        "name": "Research grade",
        "description": "Community-verified wild observations only",
        "params": {"quality_grade": "research"},
    },
    "wild": {
        "name": "Wild only",
        "description": "All wild observations, including unverified",
        "params": {"captive": "false"},
    },
    "all": {
        "name": "All observations",
        "description": "Includes zoo and captive sightings",
        "params": {},
    },
}


def _fetch_species_counts_page(url, page, group_name, group_prefix,
                               progress_callback):
    """One ``species_counts`` page, retried up to three times; None on failure."""
    data = None
    for attempt in range(3):
        try:
            req = urllib.request.Request(
                url, headers={"User-Agent": "Vireo/1.0"}
            )
            with urllib.request.urlopen(req, timeout=60, context=_ssl_ctx) as resp:
                data = json.loads(resp.read())
            break
        except (OSError, ValueError, http.client.HTTPException, RecursionError):
            log.warning(
                "Fetch attempt %d failed for page %d of %s",
                attempt + 1,
                page,
                group_name,
                exc_info=True,
            )
            if attempt < 2:
                import time

                time.sleep(2)
            else:
                if progress_callback:
                    progress_callback(
                        f"{group_prefix}: failed after 3 attempts on page {page}",
                        0,
                        0,
                    )
    return data


class SpeciesCountsUnavailable(RuntimeError):
    """iNaturalist did not give a complete ``species_counts`` answer.

    A page could not be fetched after its retries, or an answer was not the
    shape the endpoint documents. Whatever pages arrived are not a species
    list: a caller that reads the list as complete must store none of it.
    """


SPECIES_COUNTS_PER_PAGE = 500


def _species_count_pages(query, filter_params, group_name, group_prefix,
                         progress_callback, *, complete=False, pause_seconds=0.0):
    """Yield ``(results, fetched, total)`` for each page of one ``species_counts`` query.

    Stops after the page that reaches ``total_results``, or at an empty page.
    Raises ``SpeciesCountsUnavailable`` when a page cannot be fetched. With
    ``complete``, an answer without a ``results`` list and a ``total_results``
    count, or an empty page before the total is reached, raises too, so a
    caller never mistakes part of a list for all of it. ``pause_seconds``
    waits between pages, for callers that make many requests in a row.
    """
    page = 1
    fetched = 0
    while True:
        params = urllib.parse.urlencode(
            {**query, "per_page": SPECIES_COUNTS_PER_PAGE, "page": page, **filter_params}
        )
        url = f"{INAT_API}/observations/species_counts?{params}"
        if page > 1 and pause_seconds:
            import time

            time.sleep(pause_seconds)
        data = _fetch_species_counts_page(
            url, page, group_name, group_prefix, progress_callback,
        )
        if data is None:
            raise SpeciesCountsUnavailable(
                f"Could not fetch page {page} of {group_name} species "
                f"from iNaturalist"
            )
        well_formed = (
            isinstance(data, dict) and isinstance(data.get("results"), list)
            and isinstance(data.get("total_results"), int)
        )
        if complete and not well_formed:
            raise SpeciesCountsUnavailable(
                f"iNaturalist's answer for page {page} of {group_name} species "
                f"was not a species list"
            )
        results = data.get("results", [])
        total = data.get("total_results", 0)
        if not results:
            if complete and fetched < total:
                raise SpeciesCountsUnavailable(
                    f"iNaturalist returned {fetched} of {total} {group_name} species"
                )
            return
        fetched = (page - 1) * SPECIES_COUNTS_PER_PAGE + len(results)
        yield results, fetched, total
        if fetched >= total:
            return
        page += 1


def _fetch_group_species(place_id, group, group_prefix, filter_params,
                         progress_callback, strict, records):
    """Page through one taxon group's species counts, appending to ``records``."""
    group_name = group["name"]

    if progress_callback:
        progress_callback(f"{group_prefix}: starting...", 0, 0)

    group_species = []
    pages = _species_count_pages(
        {"place_id": place_id, "taxon_id": group["id"]}, filter_params,
        group_name, group_prefix, progress_callback,
    )
    try:
        for results, fetched, group_total in pages:
            for r in results:
                taxon = r.get("taxon", {})
                common_name = taxon.get("preferred_common_name", "")
                scientific_name = taxon.get("name", "")
                name = common_name or scientific_name
                if name:
                    group_species.append(name)
                    entry = None
                    if scientific_name and isinstance(taxon.get("id"), int):
                        entry = {
                            "taxon_id": taxon["id"],
                            "scientific_name": scientific_name,
                            "common_name": common_name,
                            "rank": taxon.get("rank"),
                        }
                    records.append((name, entry))

            if progress_callback:
                progress_callback(
                    f"{group_prefix}: {fetched}/{group_total} species",
                    fetched,
                    group_total,
                )
    except SpeciesCountsUnavailable as error:
        if strict:
            raise RuntimeError(str(error)) from error

    log.info(
        "Fetched %d %s species for place %d",
        len(group_species),
        group_name,
        place_id,
    )


def _nearby_species_entry(result, group_name):
    """One checklist entry from a ``species_counts`` result, or raise.

    An entry Vireo could not match to a prediction later (no taxon id, no
    scientific name, no count) would make the stored list read as complete
    while missing a species, so it fails the fetch instead.
    """
    taxon = result.get("taxon") if isinstance(result, dict) else None
    count = result.get("count") if isinstance(result, dict) else None
    if (not isinstance(taxon, dict) or not isinstance(taxon.get("id"), int)
            or not isinstance(taxon.get("name"), str) or not taxon["name"].strip()
            or isinstance(count, bool) or not isinstance(count, int) or count < 0):
        raise SpeciesCountsUnavailable(
            f"iNaturalist's {group_name} species list held an entry Vireo could not read"
        )
    return {
        "taxon_id": taxon["id"],
        "scientific_name": taxon["name"].strip(),
        "common_name": taxon.get("preferred_common_name") or "",
        "rank": taxon.get("rank"),
        "count": count,
    }


def fetch_species_near(latitude, longitude, radius_km, group_key, *, pause_seconds=0.0):
    """Species of one taxon group with research-grade observations near a point.

    Asks ``species_counts`` for ``taxon_groups.json``'s ``group_key`` within
    ``radius_km`` of the point and returns every entry as ``{taxon_id,
    scientific_name, common_name, rank, count}``, where ``count`` is the
    number of matching observations. An empty list means iNaturalist answered
    and listed nothing.

    Raises ``SpeciesCountsUnavailable`` when any page fails after its retries
    or the answer is malformed: the result is the whole list or no list.
    """
    group = TAXON_GROUPS[group_key]
    query = {
        "lat": latitude, "lng": longitude, "radius": radius_km, "taxon_id": group["id"],
    }
    species = []
    pages = _species_count_pages(
        query, OBSERVATION_FILTERS["research"]["params"], group["name"], group["name"],
        None, complete=True, pause_seconds=pause_seconds,
    )
    for results, _fetched, _total in pages:
        species.extend(_nearby_species_entry(result, group["name"]) for result in results)
    log.info(
        "Fetched %d %s species within %s km of %s, %s",
        len(species), group["name"], radius_km, latitude, longitude,
    )
    return species


def fetch_species_list(
    place_id, taxon_groups, observation_filter="research", progress_callback=None,
    strict=False, drop_hybrid_crosses=False,
):
    """Fetch species observed in a region from iNaturalist.

    Args:
        place_id: iNaturalist place ID (e.g., 14 for California)
        taxon_groups: list of group keys from TAXON_GROUPS (e.g., ['birds', 'mammals'])
        observation_filter: one of 'research', 'wild', 'all'
        progress_callback: optional callable(message, current=None, total=None)
        strict: raise ``RuntimeError`` when a page cannot be fetched instead
            of returning the species gathered so far. A caller that treats
            the list as complete must not mistake a dropped connection for
            "iNaturalist has nothing more".
        drop_hybrid_crosses: leave out the taxa :func:`is_hybrid_cross`
            names, listing them on the result's ``hybrid_crosses``. A list
            saved for classification asks for this; a caller matching an
            existing list's prompts to taxa needs every taxon iNaturalist
            returned.

    Returns:
        SpeciesLabels of species prompts. Names two taxa share are
        rewritten to ``Common Name (Scientific name)`` by
        ``disambiguate_labels`` before the list is returned, so a fetch
        that spans plants and fungi cannot hand the classifier one prompt
        for several species.
    """
    filter_params = OBSERVATION_FILTERS.get(
        observation_filter, OBSERVATION_FILTERS["research"]
    )["params"]

    records = []

    for gi, group_key in enumerate(taxon_groups):
        group = TAXON_GROUPS.get(group_key)
        if not group:
            continue

        group_prefix = f"[{gi + 1}/{len(taxon_groups)}] {group['name']}"
        _fetch_group_species(
            place_id, group, group_prefix, filter_params,
            progress_callback, strict, records,
        )

    names, identities, disambiguated, dropped, _sources = disambiguate_labels(records)
    hybrid_crosses = []
    hybrid_cross_identities = {}
    if drop_hybrid_crosses:
        hybrid_crosses = [name for name in names if is_hybrid_cross(name, identities.get(name))]
        hybrid_cross_identities = {name: identities[name] for name in hybrid_crosses if name in identities}
        excluded = set(hybrid_crosses)
        names = [name for name in names if name not in excluded]
        identities = {name: entry for name, entry in identities.items() if name not in excluded}
        disambiguated = [name for name in disambiguated if name not in excluded]
    if disambiguated:
        log.info(
            "%d fetched prompts shared a common name with another taxon and "
            "were qualified with its scientific name", len(disambiguated),
        )

    if progress_callback:
        left_out = (
            f", {len(hybrid_crosses)} hybrid "
            f"cross{'' if len(hybrid_crosses) == 1 else 'es'} left out"
            if hybrid_crosses else ""
        )
        progress_callback(
            f"Done — {len(names)} total species{left_out}",
            len(names),
            len(names),
        )

    return SpeciesLabels(
        names, identities, disambiguated, dropped, hybrid_crosses, hybrid_cross_identities,
    )


def save_labels(name, place_id, place_name, taxon_groups, species,
                 observation_filter="research"):
    """Save a labels list to disk.

    Args:
        name: label set name (e.g., "California Birds")
        place_id: iNaturalist place ID
        place_name: human-readable place name
        taxon_groups: list of group keys used
        species: list of species names
        observation_filter: one of 'research', 'wild', 'all'

    Returns:
        path to saved labels file
    """
    os.makedirs(LABELS_DIR, exist_ok=True)

    slug = re.sub(r'[^a-z0-9]+', '-', name.lower()).strip('-')
    labels_path = os.path.join(LABELS_DIR, f"{slug}.txt")
    meta_path = os.path.join(LABELS_DIR, f"{slug}.json")

    # Keep the fetched source complete for manual tagging and identity recovery;
    # classifier loading applies the cross filter separately.
    saved_names = sorted(set(species) | set(getattr(species, "hybrid_crosses", [])))
    species_text = "".join(sp + "\n" for sp in saved_names)
    _atomic_write_text(labels_path, species_text)

    # Write metadata
    filter_info = OBSERVATION_FILTERS.get(
        observation_filter, OBSERVATION_FILTERS["research"]
    )
    meta = {
        "name": name,
        "place_id": place_id,
        "place_name": place_name,
        "taxon_groups": taxon_groups,
        "observation_filter": observation_filter,
        "observation_filter_name": filter_info["name"],
        "species_count": len(saved_names),
        "labels_file": labels_path,
    }
    identities = {**getattr(species, "identities", {}),
                  **getattr(species, "hybrid_cross_identities", {})}
    if identities:
        meta["label_identities"] = identities
        meta["labels_text_sha256"] = _text_identity(saved_names)
    _atomic_write_text(meta_path, json.dumps(meta, indent=2))

    return labels_path


def read_label_file(path):
    """Read a label file, returning its stripped, non-empty lines.

    UTF-8 with a cp1252 fallback: label files hold non-ASCII species names
    and current writes are explicitly UTF-8, but a Windows install that
    saved a label set before the writer became explicit stored the file in
    the locale default (cp1252). Reading that legacy file strictly as UTF-8
    raises ``UnicodeDecodeError`` on the first non-ASCII byte and silently
    drops the whole active set. Any caller opening a label file directly
    must route through here so the fallback protects every code path, not
    just ``load_merged_labels``.
    """
    try:
        with open(path, encoding="utf-8") as f:
            lines = f.readlines()
    except UnicodeDecodeError:
        log.warning(
            "Label file %s is not valid UTF-8; falling back to cp1252 "
            "for legacy Windows-written files",
            path,
        )
        with open(path, encoding="cp1252") as f:
            lines = f.readlines()
    names = [line.strip() for line in lines if line.strip()]
    identities = {}
    try:
        with open(os.path.splitext(path)[0] + ".json", encoding="utf-8") as f:
            meta = json.load(f)
        # Do not attach an old source identity after a user edits the prompts,
        # or during the small window between the two atomic file replacements.
        if meta.get("labels_text_sha256") == _text_identity(names):
            # Set membership, not ``in names``: a 26k-species regional list
            # otherwise costs 26k linear scans (~2s per read, on every
            # classify job and readiness check).
            present = set(names)
            for name, entry in meta.get("label_identities", {}).items():
                if name not in present or not isinstance(entry, dict):
                    continue
                if entry.get("ambiguous"):
                    identities[name] = {"ambiguous": True}
                elif (type(entry.get("taxon_id")) is int and entry["taxon_id"] > 0
                      and isinstance(entry.get("scientific_name"), str)
                      and entry["scientific_name"].strip()):
                    identities[name] = entry
    except (OSError, ValueError, TypeError, AttributeError):
        pass  # Legacy and hand-authored text files remain supported.
    return SpeciesLabels(names, identities)


def _atomic_write_text(path, text):
    """Write text to ``path`` via a sibling temp file + os.replace().

    Two concurrent label-fetch jobs targeting the same slug can otherwise
    interleave bytes inside a half-written .txt or .json. Atomic rename
    guarantees that any reader sees either the old contents or the full new
    contents, never a partial mix.
    """
    directory = os.path.dirname(path) or "."
    fd, tmp_path = tempfile.mkstemp(
        prefix=f".{os.path.basename(path)}.", suffix=".tmp", dir=directory
    )
    try:
        # Explicit UTF-8: label files hold species names with non-ASCII
        # characters (`Köhler’s Vine Snake`, `Hawaiʻi ʻamakihi`), and Python's
        # default text encoding is the locale codepage on Windows (cp1252),
        # which cannot represent U+02BB at all.
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            f.write(text)
        replace_file(tmp_path, path)
    except Exception:  # broad: remove the temp file on any failure, then re-raise
        with contextlib.suppress(OSError):
            os.unlink(tmp_path)
        raise


def delete_labels(labels_file):
    """Delete a label set from disk and deactivate if active.

    Args:
        labels_file: path to the .txt labels file
    """
    if not isinstance(labels_file, str) or not labels_file.endswith(".txt"):
        raise ValueError("Choose a label set from the labels directory")
    root = os.path.realpath(LABELS_DIR)
    candidates = [labels_file, labels_file.rsplit(".", 1)[0] + ".json"]
    for candidate in candidates:
        if os.path.dirname(os.path.realpath(candidate)) != root:
            raise ValueError("Label files must be inside the labels directory")
    # Remove .txt and corresponding .json
    if os.path.exists(labels_file):
        os.remove(labels_file)
    meta_path = labels_file.rsplit(".", 1)[0] + ".json"
    if os.path.exists(meta_path):
        os.remove(meta_path)

    # Remove from active labels if present
    active = get_active_labels()
    active_paths = [a["labels_file"] for a in active if a.get("labels_file") != labels_file]
    set_active_labels(active_paths)

    log.info("Deleted label set: %s", labels_file)


def get_saved_labels():
    """List all saved label sets.

    Returns:
        list of {name, place_name, taxon_groups, species_count, labels_file}
    """
    if not os.path.isdir(LABELS_DIR):
        return []

    result = []
    for fname in sorted(os.listdir(LABELS_DIR)):
        if fname.endswith(".json"):
            try:
                with open(os.path.join(LABELS_DIR, fname)) as f:
                    meta = json.load(f)
                result.append(meta)
            except (OSError, ValueError):
                log.warning("Skipping unreadable saved label set %s", fname, exc_info=True)
    return result


def get_active_labels():
    """Return the list of currently active label set metadata objects.

    Returns:
        list of metadata dicts (each has at least 'labels_file').
        Empty list if nothing is configured or files are missing.
    """
    config_path = default_path("active_labels")
    if not os.path.exists(config_path):
        return []

    try:
        with open(config_path) as f:
            data = json.load(f)
    except (OSError, ValueError):
        log.warning("Could not read the active label selection %s", config_path, exc_info=True)
        return []

    # New format: {"active_labels": ["/path/a.txt", "/path/b.txt"]}
    if "active_labels" in data and isinstance(data["active_labels"], list):
        paths = data["active_labels"]
    elif "labels_file" in data:
        # Old format: single object — migrate to list
        paths = [data["labels_file"]]
    else:
        return []

    # Resolve metadata for each path, skip missing files
    saved = get_saved_labels()
    saved_by_file = {s["labels_file"]: s for s in saved}
    result = []
    for p in paths:
        if not p or not os.path.exists(p):
            log.warning("Active label file missing, skipping: %s", p)
            continue
        meta = saved_by_file.get(p)
        if meta:
            result.append(meta)
        else:
            result.append({"labels_file": p})
    return result


def set_active_labels(labels_files):
    """Set the active label files.

    Args:
        labels_files: list of label file paths, or a single path string
                      (for backward compat).
    """
    config_path = default_path("active_labels")
    if isinstance(labels_files, str):
        labels_files = [labels_files]
    # Atomic: a torn in-place write reads back as [] in get_active_labels,
    # silently dropping every active label set.
    _atomic_write_text(config_path, json.dumps({"active_labels": labels_files}, indent=2))


def load_merged_labels(label_sets, *, drop_hybrid_crosses=True):
    """Read and merge species from multiple label sets.

    ``load_merged_labels_with_metas`` without the consumed-metas list; use
    that variant when the caller names label sources. Returns the sorted,
    deduplicated species names (see it for the dedupe rules). Set
    ``drop_hybrid_crosses=False`` only to reconstruct historical fingerprints.
    """
    labels, _ = load_merged_labels_with_metas(label_sets, drop_hybrid_crosses=drop_hybrid_crosses)
    return labels


# Two caches, because the two shapes cost differently. Both must hold a
# whole scan of the saved sets: the labels endpoint counts every set on
# each load, and the embedding matrix needs every set's full list to ask
# whether its embeddings are cached — a cache smaller than one scan is
# evicted in scan order and never hits. Counts are a few bytes, so that
# one holds many; the lists are megabytes, so that one is sized for a
# realistic library (a dozen regional lists is tens of MB) and evicts
# least-recently-used rather than wiping itself.
_SUMMARY_CACHE = OrderedDict()
_SUMMARY_CACHE_MAX = 256
_NORMALIZED_CACHE = OrderedDict()
_NORMALIZED_CACHE_MAX = 16
# Waitress serves these endpoints on 16 threads and Settings, Storage and
# autocomplete all reach the caches. Without this, one thread's
# ``move_to_end`` can hit a key another thread just evicted (KeyError), so
# every read and every insert takes the lock. The work itself stays
# outside it: two threads recomputing one list is waste, but holding a
# process-wide lock for half a second is a stall.
_CACHE_LOCK = threading.Lock()


def _cache_stamp(meta):
    """Cache key: the set's path plus the size and mtime of both files."""
    path = meta.get("labels_file", "")
    stamps = []
    for candidate in (path, os.path.splitext(path)[0] + ".json"):
        try:
            stat = os.stat(candidate)
            stamps.append((stat.st_mtime_ns, stat.st_size))
        except OSError:
            stamps.append(None)
    return (path, tuple(stamps))


def _cache_get(cache, key):
    with _CACHE_LOCK:
        value = cache.get(key)
        if value is not None:
            cache.move_to_end(key)
        return value


def _cache_put(cache, key, value, limit):
    with _CACHE_LOCK:
        cache[key] = value
        cache.move_to_end(key)
        while len(cache) > limit:
            cache.popitem(last=False)
    return value


def normalized_label_set(meta):
    """One saved set as classification will use it, memoized.

    Normalizing a 26k-species list costs ~0.5s, and the interactive
    surfaces ask repeatedly: the labels endpoint answers for every saved
    set each time Settings or Pipeline loads, and species autocomplete
    asks again on each keystroke. The answer depends only on the two
    files' contents, so key the cache on their size and mtime — an edit,
    a re-download or a restore changes one of those, and nothing else can
    change the result.
    """
    key = _cache_stamp(meta)
    cached = _cache_get(_NORMALIZED_CACHE, key)
    if cached is None:
        cached = _cache_put(
            _NORMALIZED_CACHE, key, load_merged_labels([meta]),
            _NORMALIZED_CACHE_MAX,
        )
        _cache_put(
            _SUMMARY_CACHE, key, _summary_counts(cached), _SUMMARY_CACHE_MAX,
        )
    return cached


def _summary_counts(labels):
    return (
        len(labels), len(labels.dropped_ambiguous), len(labels.hybrid_crosses),
    )


def label_set_summary(meta):
    """``(usable_count, skipped_count, hybrid_cross_count)`` for one saved set.

    Cached apart from the list it came from: every saved set is counted on
    each Settings and Pipeline load, and a cache sized for megabyte lists
    would evict each entry before the next scan could use it.
    """
    key = _cache_stamp(meta)
    cached = _cache_get(_SUMMARY_CACHE, key)
    if cached is None:
        merged = load_merged_labels([meta])
        cached = _cache_put(
            _SUMMARY_CACHE, key, _summary_counts(merged), _SUMMARY_CACHE_MAX,
        )
    return cached


def load_label_set(path, meta=None):
    """One file's labels exactly as the classify job will see them.

    ``read_label_file`` returns the raw prompt text. Every run the UI can
    start sends ``labels_files``, which routes through
    ``load_merged_labels``: it folds spelling variants, drops duplicate
    taxa and splits names two species share into ``Common Name
    (Scientific name)``. Callers that only *report* on a set — the
    embedding matrix, the cached-embedding check, the classify readiness
    panel — must ask the same question the job answers, or they describe
    and precompute a list that is never classified.

    That holds for a file with no identity sidecar too: ``Robin`` and
    ``robin`` are two prompts on disk and one class at runtime, so
    reporting the raw pair would name a count and warm an embedding
    identity the run never uses.

    Cached by :func:`normalized_label_set`, so every reporting surface
    shares one answer per file version rather than each remembering to
    ask for the cached flavour.
    """
    return normalized_label_set(meta or {"labels_file": path})


def _read_label_set_records(label_sets, *, drop_hybrid_crosses=True):
    """``(records, read_sets, hybrid_crosses)`` from every readable label file.

    ``records`` is the deduplicated ``(name, identity)`` list;
    ``read_sets`` pairs each set actually read with the indices of its
    records. ``hybrid_crosses`` holds the prompts :func:`is_hybrid_cross`
    kept out of ``records``: lists saved before fetches left them out still
    hold them on disk.
    """
    index_of = {}
    records = []
    read_sets = []
    hybrid_crosses = set()
    for ls in label_sets:
        path = ls.get("labels_file", "")
        if not path or not os.path.exists(path):
            log.warning("Label file missing, skipping: %s", path)
            continue
        try:
            labels = read_label_file(path)
        except FileNotFoundError:
            # Racing DELETE between os.path.exists above and the open() in
            # read_label_file — treat identically to the exists() miss so
            # consumed_metas reflects only files we actually read.
            log.warning("Label file vanished during read, skipping: %s", path)
            continue
        own = set()
        for name in labels:
            entry = labels.identities.get(name)
            if drop_hybrid_crosses and is_hybrid_cross(name, entry):
                hybrid_crosses.add(name)
                continue
            key = (name, json.dumps(entry, sort_keys=True))
            if key not in index_of:
                # The same prompt in two sets is one record, referenced by
                # both — so a duplicate still credits the file that holds it.
                index_of[key] = len(records)
                records.append((name, entry))
            own.add(index_of[key])
        read_sets.append((ls, own))
    return records, read_sets, sorted(hybrid_crosses)


def load_merged_labels_with_metas(label_sets, *, drop_hybrid_crosses=True):
    """Read and merge species, returning the metadata of the sets consumed.

    ``label_sets`` is a list of metadata dicts, each with a ``labels_file``
    key. Returns the sorted, deduplicated species names, deduped by the
    ASCII-NOCASE key (``keyword_match_key``) that ``add_prediction``,
    alternative dedupe and burst consensus use, matching SQLite's ``COLLATE
    NOCASE``. Label files mix curly and ASCII apostrophes (`Bosc's
    Fringe-toed lizard`) and hand-edited sets can differ only in case
    (`Say's Phoebe` vs `Say's phoebe`); two spellings of one species would
    split the softmax between near-duplicate classes, and since
    ``_build_custom_results`` thresholds each independently a valid
    prediction could fall below the threshold or lose an alternative slot.

    The fold decides only which of two COLLIDING spellings to drop; a label
    whose folded key is unique keeps its source spelling, because
    ``compute_fingerprint(labels)`` hashes this exact list and
    ``classifier_runs`` is keyed on it. Rewriting a non-colliding label
    would change the fingerprint of most shipped label sets and re-run
    inference over the whole catalog for no dedupe benefit.

    The second return value is the sublist of ``label_sets``
    whose file was actually opened and read in this same pass. Sets whose
    file is missing at read time — the ``load_merged_labels`` code path
    already skips them silently — are dropped from the returned metadata
    too, so callers naming the label source cannot claim a list that
    contributed nothing. Doing this in the same pass closes the race
    between a caller's existence check and this loader's read: the Settings
    DELETE endpoint can retire a label file while the classify job is
    loading, so any two-pass check disagrees with reality.
    """
    records, read_sets, hybrid_crosses = _read_label_set_records(label_sets, drop_hybrid_crosses=drop_hybrid_crosses)
    if hybrid_crosses:
        log.info(
            "Classifying without %d hybrid cross label(s), e.g. %s",
            len(hybrid_crosses), ", ".join(hybrid_crosses[:5]),
        )
    # ``disambiguate_labels`` groups by the ASCII-NOCASE key so case-only
    # variants collapse the same way SQLite's ``COLLATE NOCASE`` does,
    # keeps the source spelling of every group that names one taxon, and
    # splits the groups where two sources — or two entries of one source —
    # mean different species by the same name.
    merged, merged_identities, disambiguated, dropped, record_sources = (
        disambiguate_labels(records)
    )
    if dropped:
        log.warning(
            "Skipping %d label(s) whose name refers to multiple taxa with no "
            "scientific name on record; re-download the list to restore them: %s",
            len(dropped), ", ".join(sorted(set(dropped))[:20]),
        )
    # Two regional lists can use different names for the same taxon. A
    # duplicate softmax class would split its probability before thresholding.
    # Only source-backed identities justify dropping a prompt; legacy text
    # keeps the historical spelling/fingerprint behavior above.
    seen_taxa = set()
    seen_names = set()
    unique = []
    for name in sorted(merged):
        tid = merged_identities.get(name, {}).get("taxon_id")
        if tid is not None and tid in seen_taxa:
            continue
        if name in seen_names:
            continue  # a qualified name can meet a source that already used it
        if tid is not None:
            seen_taxa.add(tid)
        seen_names.add(name)
        unique.append(name)
    kept = set(unique)
    kept_identities = {
        name: merged_identities[name] for name in kept if name in merged_identities
    }
    # A file backs a class only if one of ITS records produced a prompt
    # that survived. Anything less exact credits a file whose prompts were
    # all dropped — and then ``describe_label_source`` names it,
    # ``labels_fingerprints`` records it, and deleting that useless file
    # later makes an otherwise unchanged merged run look stale.
    backing = set()
    for name in unique:
        backing |= record_sources.get(name, set())
    consumed_metas = []
    for ls, own in read_sets:
        if own & backing:
            consumed_metas.append(ls)
        else:
            log.warning(
                "Label file %s contributed no usable species to this merge; "
                "not recording it as a label source",
                ls.get("labels_file", ""),
            )
    return (
        SpeciesLabels(
            unique,
            kept_identities,
            [name for name in sorted(set(disambiguated)) if name in kept],
            sorted(set(dropped)),
            hybrid_crosses,
        ),
        consumed_metas,
    )
