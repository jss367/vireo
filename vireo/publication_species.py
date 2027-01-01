"""Cross-check automatic website choices against saved, per-animal evidence.

A catalog tag can name a background animal or come from an old import. Keep
the tag intact. A missing prediction, one dissenting model, or two that are
unsure and name different species are inconclusive.
Replacing a photo requires positive evidence for the new main subject.
"""

from dataclasses import dataclass
from functools import cached_property

from highlights_payload import HighlightsQuery, species_canonicalizer, species_rank_key
from species_identity import SpeciesResolver
from species_memberships import (
    candidate_subjects,
    photo_species_memberships,
    species_match_key,
    subject_is_background_like,
    subject_is_whole_frame,
)
from species_presence import (
    IN_FRAME,
    OUTSIDE_CROP,
    co_subject_sized,
    crop_geometry,
    species_presence,
    subjects_in_view,
)
from sql_chunks import chunked

#: Two models that name different species dispute a tag only if one is this sure.
SURE_DISSENT = .9
#: The most photos of one species looked through for an undisputed replacement.
REPLACEMENT_SEARCH = 256


@dataclass(frozen=True)
class SubjectCheck:
    match: bool = False
    conflict: str = ""


def _model_leaders(predictions, detection_id):
    """One vote per classifier on this animal, even if several guesses were saved."""
    leaders = {}
    for row in predictions:
        if row["detection_id"] != detection_id:
            continue
        model = row["classifier_model"]
        previous = leaders.get(model)
        if previous is None or (row["confidence"], row["id"]) > (previous["confidence"], previous["id"]):
            leaders[model] = row
    return leaders.values()


class WebsiteSubjects:
    def __init__(self, db, checkpoint):
        self.db = db
        self.checkpoint = checkpoint
        self.canonical = species_canonicalizer(db)
        self._evidence = {}

    @cached_property
    def resolver(self):
        return SpeciesResolver(db=self.db)

    def _matches(self, entry, prediction):
        """Use a source identity when both sides have one, then known spellings."""
        taxon_id, scientific = entry.get("inat_id"), entry.get("scientific_name")
        if not taxon_id and not scientific:
            # Highlights buckets only carry a display name.
            label = self.resolver.display(entry["species"])
            taxon_id, scientific = label.taxon_id, label.scientific_name
        return self._same((taxon_id, scientific, entry["species"]), self._identity(prediction))

    def _identity(self, prediction):
        identity = self.resolver.prediction(prediction)
        return identity.taxon_id, identity.scientific_name, prediction["species"]

    def _same(self, one, other):
        """Compare the best evidence both ``(taxon ID, scientific name, name)`` have."""
        if one[0] and other[0]:
            return one[0] == other[0]
        if one[1] and other[1]:
            return species_match_key(one[1]) == species_match_key(other[1])
        return self._key(one[2]) == self._key(other[2])

    def _key(self, name):
        return species_match_key(self.canonical(name) or name)

    def _check(self, entry, row, predictions):
        if entry.get("taxon_rank") not in (None, "species"):
            if row["species_names"]:
                return SubjectCheck(conflict="the photo also has a more specific species tag")
            return SubjectCheck()

        regions = [s for s in candidate_subjects(row)
                   if not subject_is_whole_frame(s) and not subject_is_background_like(s)]
        visible, primary = subjects_in_view(row, regions)
        if visible is None:
            return SubjectCheck()
        target = self._key(entry["species"])
        memberships = photo_species_memberships(row, self.canonical, HighlightsQuery().confidence_threshold)
        roles = species_presence(row, memberships, self.canonical)
        role = next((v for k, v in roles.items() if self._key(k) == target), None)
        if role and role.kind == IN_FRAME:
            return SubjectCheck(conflict="another animal is the main subject")
        if role and not role.measured:
            return SubjectCheck(conflict="quality was measured on another animal")

        # Highlights deliberately trusts a sole tag. Also check that a crop
        # hasn't removed every region matching that tag, including a new
        # output-only crop that has never been in the catalog.
        by_id = {p["id"]: p for p in predictions}
        named = [s for s in regions if (p := by_id.get(s["prediction_id"])) and self._matches(entry, p)]
        if (role and role.kind == OUTSIDE_CROP) or (named and not any(s in visible for s in named)):
            return SubjectCheck(conflict="the crop excludes the identified subject")
        if not primary:
            return SubjectCheck()
        leaders = _model_leaders(predictions, primary["detection_id"])
        # A second model supporting the tag prevents a veto. Only the
        # primary prediction can qualify a replacement.
        matches = {p["id"] for p in leaders if self._matches(entry, p)}
        if matches:
            return SubjectCheck(match=primary["prediction_id"] in matches)
        # Only a visible animal about as large as the main one exempts the
        # tag; a small background animal cannot outvote the main subject.
        named_subjects = [s for s in named if s in visible and co_subject_sized(s, primary)]
        if not named_subjects and len(leaders) >= 2 and self._firm(leaders):
            return SubjectCheck(conflict="multiple models disagree with the label on the main subject")
        return SubjectCheck()

    def _firm(self, leaders):
        """Whether dissenting models agree on another species, or one is sure of it."""
        first, *others = [self._identity(p) for p in leaders]
        return all(self._same(first, other) for other in others) or (
            max(p["confidence"] for p in leaders) >= SURE_DISSENT)

    def _read(self, ids):
        """``{photo_id: (candidate row or None, live predictions)}``"""
        self.checkpoint()
        rows = {r["id"]: r for r in self.db.species_curation.get_highlights_candidates(None, photo_ids=ids)}
        predictions = self.db.predictions.get_live_rows_by_photo(ids)
        return {pid: (rows.get(pid), predictions.get(pid, ())) for pid in ids}

    def preload(self, ids):
        """Read the evidence of many species' chosen photos at once, for ``check``."""
        for batch in chunked(list(dict.fromkeys(ids)), 500):
            self._evidence.update(self._read(batch))

    def check(self, entry, ids, overrides):
        """Keep evidence private and bounded even for large Life List buckets."""
        for batch in chunked(ids, 128):
            missing = [pid for pid in batch if pid not in self._evidence]
            evidence = {**self._evidence, **self._read(missing)} if missing else self._evidence
            for pid in batch:
                row, predictions = evidence[pid]
                if row is None:
                    yield pid, SubjectCheck(conflict="the photo is no longer available")
                    continue
                if pid in overrides:
                    row = {**row, "crop_geometry": crop_geometry(overrides[pid])}
                yield pid, self._check(entry, row, predictions)

    def alternatives(self, entry, photos, count):
        """Shortlist up to three distinct moments per missing placement.

        Keep the site's preferred order. Only read metadata until enough
        matching subjects have been found, before opening any originals.
        """
        if entry.get("taxon_rank") not in (None, "species"):
            return []
        candidates = []
        moments = set()
        for batch in chunked(photos, 128):
            ids = [p["id"] for p in batch]
            matches = {pid for pid, check in self.check(entry, ids, {}) if check.match}
            for photo in batch:
                pid = photo["id"]
                moment = (photo.get("timestamp") or "")[:19] or pid
                if pid in matches and moment not in moments:
                    candidates.append(photo)
                    moments.add(moment)
                    if len(candidates) >= 3 * count:
                        return candidates
        return candidates


def lacks_detail(photo):
    """Whether Process has yet to measure how much detail the photo's animal holds.

    The ranking compares photos by that detail first. A photo processed before
    Vireo measured it still has a score, from weaker evidence. One whose outline
    came out empty has nothing to measure.
    """
    return photo.get("subject_detail") is None and not photo.get("empty_subject_mask")


class SelectionReview:
    """Settle disputed photos of a species selection before anything is prepared.

    The website shows the photos Highlights shows, with one exception: a photo
    nobody chose by hand, whose animal the saved predictions name as another
    species, gives its place to the best-ranked photo whose animal does match,
    from its own burst or a later moment. When
    the species has none, the photo stays, because the label is the
    photographer's. Both outcomes are listed for the person publishing, and so
    are the species whose photo was picked without its detail measured: Vireo
    cannot tell how sharp the animal is until a Process run.
    """

    def __init__(self, db, checkpoint=lambda: None):
        self.subjects = WebsiteSubjects(db, checkpoint)
        self.changed = []
        self.kept = []
        self.unmeasured = []
        # The same species with every moment of each, to choose what to measure.
        self.unmeasured_moments = []

    def settle(self, rows, count, *, listed=None):
        """The photos each ``(row, moments)`` shows, with disputed ones replaced.

        A moment is a photo and the other frames of its burst, and gives at
        most one photo. ``count`` is None when every photo is shown: a
        dispute is then reported and nothing is replaced. ``listed`` holds
        the ``(photo id, species)`` pairs the site can show, when that is
        fewer than the rows hold. The others are neither reported nor used
        as replacements.
        """
        def reviewed(photo):
            return listed is None or (photo["id"], photo["species"]) in listed

        if count:
            self.subjects.preload([
                m[0]["id"] for _, moments in rows for m in moments[:count]
                if reviewed(m[0]) and not m[0].get("is_highlighted")
            ])
        return [self._row(row, moments, count, reviewed) for row, moments in rows]

    def _row(self, row, moments, count, reviewed):
        shown = moments[:count]
        first = shown[0][0] if shown else None
        if (first and len(moments) > len(shown) and reviewed(first)
                and lacks_detail(first) and not first.get("is_highlighted")):
            self.unmeasured.append(f"{row['species']} — {first['filename']}")
            self.unmeasured_moments.append((row["species"], [[p for p in m if reviewed(p)] for m in moments]))
        ids = [m[0]["id"] for m in shown if reviewed(m[0]) and not m[0].get("is_highlighted")]
        disputed = {pid: check.conflict for pid, check in self.subjects.check(row, ids, {}) if check.conflict}
        later = [[p for p in m if reviewed(p)] for m in moments[count:count + REPLACEMENT_SEARCH]] if count else []
        spares = self._undisputed(row, later) if disputed else iter(())
        waiting = None
        settled = []
        for photo, *mates in shown:
            problem = disputed.get(photo["id"])
            if not problem:
                settled.append(photo)
                continue
            own = self._undisputed(row, [[p for p in mates if reviewed(p)]] if count else [])
            mate, waiting = next(own, None), waiting or next(spares, None)
            # The disputed photo ranked this burst first, so its other frames
            # have to earn the place. A later moment waits for the next dispute.
            if mate and (not waiting or species_rank_key(mate) <= species_rank_key(waiting)):
                spare = mate
            else:
                spare, waiting = waiting, None
            name = f"{row['species']} — {photo['filename']}"
            if spare:
                self.changed.append(f"{name} → {spare['filename']} ({problem})")
            else:
                self.kept.append(f"{name}: {problem}")
            settled.append(spare or photo)
        return settled

    def _undisputed(self, row, moments):
        """The first photo of each moment whose animal matches the species."""
        for batch in chunked(moments, 32):
            ids = [p["id"] for moment in batch for p in moment]
            matches = {pid for pid, check in self.subjects.check(row, ids, {}) if check.match}
            for moment in batch:
                match = next((p for p in moment if p["id"] in matches), None)
                if match:
                    yield match
