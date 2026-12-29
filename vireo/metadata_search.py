"""SQL predicates for word and literal searches across photo metadata values.

Keep values separate: a phrase must occur in one value, not across adjacent
fields or JSON syntax. Read the catalog directly so scans, renames and edits
are searchable in the same transaction.
"""

from dataclasses import dataclass

from repositories.folder_subtrees import escape_like

# Values a person reads and might type. Byte counts, the content hash, burst
# ids and computed scores are left out: nobody searches for them, and their
# long digit and hex runs answered short number searches by accident.
PHOTO_TEXT_COLUMNS = (
    "filename", "extension", "timestamp", "flag", "camera_make", "camera_model", "lens",
    "companion_path",
)
PHOTO_NUMBER_COLUMNS = (
    "width", "height", "rating", "focal_length", "aperture", "shutter_speed",
    "iso", "latitude", "longitude",
)
PHOTO_COLUMNS = PHOTO_TEXT_COLUMNS + PHOTO_NUMBER_COLUMNS

PREDICTION_COLUMNS = (
    "species", "scientific_name", "classifier_model", "category",
    "taxonomy_kingdom", "taxonomy_phylum", "taxonomy_class", "taxonomy_order",
    "taxonomy_family", "taxonomy_genus",
)


# File size and layout tags: where embedded previews and image data sit
# in the file and how many bytes they take. Exiftool also reports the previews
# themselves as "(Binary data N bytes, ...)" placeholders.
LAYOUT_TAGS = (
    "FileSize", "StripOffsets", "StripByteCounts", "TileOffsets", "TileByteCounts",
    "ThumbnailOffset", "ThumbnailLength", "JpgFromRawStart", "JpgFromRawLength",
    "OtherImageStart", "OtherImageLength", "PreviewImageStart", "PreviewImageLength",
    "MPImageStart", "MPImageLength",
)


WORD_SEARCH_OPS = ("word", "word_prefix", "phrase")


@dataclass(frozen=True)
class SearchTerm:
    """One literal from the search parser or a saved contains rule."""

    value: str
    op: str

    @property
    def like(self) -> str:
        return f"%{escape_like(self.value)}%"

    def text_sql(self, column: str) -> str:
        """Use SQLite's fast substring scan to skip nonmatches before checking
        boundaries. Lower both operands with SQLite's own LIKE case rules.
        """
        candidate = f"{column} LIKE ? ESCAPE '\\'"
        if self.op not in WORD_SEARCH_OPS:
            return candidate
        prefix = int(self.op == "word_prefix")
        return (f"CASE WHEN {candidate} THEN "
                f"vireo_search_word(lower({column}), lower(?), {prefix}) ELSE 0 END")

    @property
    def text_params(self) -> list[str]:
        if self.op not in WORD_SEARCH_OPS:
            return [self.like]
        return [self.like, self.value]


def value_matches(term, value, value_type, number_text=False):
    """Whether one rendered value matches the term; binds ``term_binds``.

    A number matches from the start. ``7688`` finds file number 7688, not shutter count
    157688 or a coefficient of 0.0029115676880. With ``number_text``, file
    tags written as text made only of numbers ("2.86 0.177", "180 600 5.6
    6.3") count as numbers too, matching where any of them starts. Scalar
    numbers may omit their leading sign, but never match within an exponent.
    """
    scalar_number = f"{value_type} IN ('integer', 'real')"
    number_text_like = "0"
    if number_text:
        number_text_like = f"{value_type} = 'text' AND {value} NOT GLOB '*[^0-9 .,+-]*'"
    return (
        f"(CASE WHEN {scalar_number} OR ({number_text_like}) "
        f"THEN lower({value}) GLOB ? "
        f"OR ({scalar_number} AND lower(ltrim({value}, '+-')) GLOB ?) "
        f"OR ({number_text_like} AND lower({value}) GLOB ?) "
        f"ELSE {term.text_sql(value)} END)"
    )


def term_binds(term):
    """The binds for one ``value_matches``: number-start GLOBs, then text."""
    glob = "".join(f"[{ch}]" if ch in "*?[" else ch for ch in term.value.lower())
    return [f"{glob}*", f"{glob}*", f"*[^0-9.]{glob}*", *term.text_params]


def prediction_search_values(alias):
    """Searchable expressions for a ``predictions`` row aliased ``alias``.

    A custom-label row's stored scientific name may be another species' guess
    (legacy burst enrichment put Amazona rhodocorytha on "Lilac-crowned
    Amazon"), so it only answers a search when it is evidence; the label stays
    searchable either way. The rank columns stay: those guesses were nearly
    always a confusable neighbour, so their higher ranks are right, and SQL
    cannot resolve a label to correct them.
    """
    from species_identity import stored_taxonomy_evidence_sql

    return [
        f"CASE WHEN {stored_taxonomy_evidence_sql(alias)} THEN {alias}.scientific_name END"
        if column == "scientific_name" else f"{alias}.{column}"
        for column in PREDICTION_COLUMNS
    ]


def values_contain(term, columns):
    """Columns are trusted SQL expressions, never user input. Binds ``term_binds``."""
    return (
        "EXISTS (SELECT 1 FROM json_each(json_array("
        + ", ".join(columns)
        + ")) search_value WHERE "
        + value_matches(term, "CAST(search_value.atom AS TEXT)", "search_value.type")
        + ")"
    )


# Every character SQLite can produce when it reads a JSON number back as
# text ("1.0e-05", "1.23456789012346e+19", "-Inf"), case-folded like LIKE.
_NUMBER_TEXT_CHARS = frozenset("0123456789.+-e")


def raw_text_rules_out(term):
    """Whether a row's raw EXIF text lacking ``term`` proves no value matches.

    The per-value search compares SQLite's rendering of each value, which
    can differ from the stored text. Strings differ only through escapes
    (``"\\u0068awk"`` renders as ``hawk``); the SQL takes any row holding a
    backslash down the full walk. Numbers are re-rendered outright:
    ``0.7999999999999999`` reads back as ``0.8``, ``5.0e2`` as ``500.0`` and
    ``1e999`` as ``Inf``. So the shortcut is only sound for a term no number
    can render as.
    """
    folded = term.lower()
    return "\0" not in term and not (set(folded) <= _NUMBER_TEXT_CHARS or folded in "-inf")


# These cached file tags have authoritative, editable catalog counterparts.
# Searching their stale copies would resurrect removed keywords/ratings.
MANAGED_PATHS = (
    "$.XMP.Subject", "$.XMP.HierarchicalSubject", "$.IPTC.Keywords",
    "$.XMP.Rating", "$.XMP.Label", "$.XMP.ColorLabel",
    "$.File.FileName", "$.File.Directory", "$.System.FileName", "$.System.Directory",
)

# How a file tag value reads back: JSON booleans as words, everything else
# as SQLite renders the atom.
TAG_VALUE = (
    "(CASE WHEN search_tag.type IN ('true', 'false') "
    "THEN search_tag.type ELSE CAST(search_tag.atom AS TEXT) END)"
)

EXIF_SEARCH_TEXT_TABLE = "photo_exif_search_text"


def exif_tags(source):
    """``FROM`` body yielding ``source``'s searchable file tags as ``search_tag``.

    Containers and nulls drop out with the layout tags and binary
    placeholders, because their ``TAG_VALUE`` is NULL.
    """
    paths_sql = ", ".join(f"'{path}'" for path in MANAGED_PATHS)
    layout_sql = ", ".join(f"'{tag}'" for tag in LAYOUT_TAGS)
    return (
        f"json_tree(json_remove(CASE WHEN json_valid({source}) THEN {source} "
        f"ELSE '{{}}' END, {paths_sql})) search_tag "
        f"WHERE search_tag.key NOT IN ({layout_sql}) "
        f"AND {TAG_VALUE} NOT LIKE '(Binary data %'"
    )


def exif_search_text(source):
    """Every searchable tag value of ``source``, rendered and joined.

    Tag names stay out: ``GPSLongitude`` is in every GPS photo's EXIF, so a
    raw-text check let "long" through for all of them and the full walk then
    found nothing. A value that matches a term contains it, so text lacking
    the term proves no tag matches.
    """
    return (
        f"(SELECT COALESCE(group_concat({TAG_VALUE}, char(31)), '') "
        f"FROM {exif_tags(source)})"
    )


def exif_search_text_triggers():
    """``(name, sql)`` for the triggers that keep the search text current.

    Every writer of ``photos.exif_data`` goes through SQLite, so triggers
    cover scans, repairs and capture-time edits without each one knowing.
    """
    upsert = (
        f"INSERT OR REPLACE INTO {EXIF_SEARCH_TEXT_TABLE} (photo_id, value_text) "
        f"VALUES (NEW.id, {exif_search_text('NEW.exif_data')});"
    )
    return [
        (f"trg_{EXIF_SEARCH_TEXT_TABLE}_{suffix}",
         f"CREATE TRIGGER trg_{EXIF_SEARCH_TEXT_TABLE}_{suffix} AFTER {event} ON photos "
         f"BEGIN {upsert} END")
        for suffix, event in (("insert", "INSERT"), ("update", "UPDATE OF exif_data"))
    ]


def has_metadata_rule(node):
    """Whether a request would repeat a metadata search across page queries."""
    if isinstance(node, list):
        return any(has_metadata_rule(child) for child in node)
    if not isinstance(node, dict):
        return False
    if "field" in node:
        return node["field"] == "metadata"
    return has_metadata_rule(node.get("rules"))


def photo_values_contain(term):
    """Probe the covering index without fetching a photo's overflow pages."""
    # A bare fragment may start anywhere in a camera filename. Quoting it
    # or asking for a prefix explicitly requires a word boundary there too.
    tests, params = [], []
    text_columns = PHOTO_TEXT_COLUMNS
    if term.op == "word":
        tests.append("m.filename LIKE ? ESCAPE '\\'")
        params.append(term.like)
        text_columns = tuple(c for c in text_columns if c != "filename")
    if raw_text_rules_out(term.value):
        # SQLite can store nonnumeric text even in a REAL or INTEGER column.
        # Check those exceptions without formatting every number as JSON.
        tests.extend(term.text_sql(f"m.{column}") for column in text_columns)
        tests.extend(
            f"(typeof(m.{column}) = 'text' AND {term.text_sql(f'm.{column}')})"
            for column in PHOTO_NUMBER_COLUMNS
        )
        params.extend(term.text_params * (len(text_columns) + len(PHOTO_NUMBER_COLUMNS)))
    else:
        tests.append(values_contain(term, [f"m.{c}" for c in text_columns + PHOTO_NUMBER_COLUMNS]))
        params.extend(term_binds(term))
    condition = " OR ".join(tests)
    return (
        "EXISTS (SELECT 1 FROM photos m INDEXED BY idx_photos_metadata "
        f"WHERE m.id = p.id AND ({condition}))",
        params,
    )


def photo_metadata_predicates(term, species_condition, species_params):
    """Check each shared folder and keyword once, then look up its photos."""
    photo, photo_params = photo_values_contain(term)
    folder = (
        "p.folder_id IN (SELECT search_folder.id FROM folders search_folder WHERE "
        + values_contain(term, ["search_folder.path", "search_folder.name"])
        + ")"
    )
    keyword = (
        "p.id IN (SELECT photo_id FROM photo_keywords WHERE photo_id IS NOT NULL AND keyword_id IN ("
        "SELECT k.id FROM keywords k "
        "LEFT JOIN taxa t ON t.id = k.taxon_id WHERE "
        + values_contain(term, [
            "k.name", "k.latitude", "k.longitude",
            "t.name", "t.common_name", "t.rank", "t.kingdom",
        ])
        + f" OR ({species_condition})))"
    )
    binds = term_binds(term)
    tags, tag_params = exif_predicate(term)
    return [photo, folder, keyword, tags], [*photo_params, *binds, *binds, *species_params, *tag_params]


def exif_predicate(term):
    """Read the full photo row only when its individual tags need checking."""
    # A word cannot match a number or cross the separator between indexed
    # values. Check its boundaries directly in the index. For numbers, keep
    # the broader LIKE prefilter so a numeric prefix still reaches the walk.
    value = term.value
    check_raw_text = raw_text_rules_out(value)
    definitive = (check_raw_text and "\x1f" not in value
                  and any(ch not in "0123456789 .,+-" for ch in value))
    test = term.text_sql("search_text.value_text") if definitive else "search_text.value_text LIKE ? ESCAPE '\\'"
    indexed = (
        f"(SELECT {test} "
        f"FROM {EXIF_SEARCH_TEXT_TABLE} search_text WHERE search_text.photo_id = p.id)"
    )
    params = term.text_params if definitive else [term.like]
    raw_check = ""
    if check_raw_text:
        raw_check = (
            "AND (typeof(source.exif_data) != 'text' OR source.exif_data LIKE ? ESCAPE '\\' "
            "OR instr(source.exif_data, char(92)) > 0) "
        )
        params.append(term.like)
    walk = (
        "EXISTS (SELECT 1 FROM photos source WHERE source.id = p.id "
        f"{raw_check}AND EXISTS (SELECT 1 FROM "
        + exif_tags("source.exif_data")
        + " AND "
        + value_matches(term, TAG_VALUE, "search_tag.type", number_text=True)
        + "))"
    )
    binds = [*params, *term_binds(term)]
    if definitive:
        return f"COALESCE({indexed}, {walk})", binds
    return f"(COALESCE({indexed}, 1) AND {walk})", binds
