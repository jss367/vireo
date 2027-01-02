"""Quick-filter (filter-bar shortcut) configuration: shape, validation, API."""

import json

import filter_shortcuts as fs
import pytest


def _by_id(entries):
    return {entry["id"]: entry for entry in entries}


def test_defaults_reproduce_the_bar_the_app_shipped_with():
    """An untouched install renders the original five buttons, in order."""
    entries = fs.normalize(None)
    assert [e["id"] for e in entries] == [
        "missing_species", "missing_location",
        "flag_picked", "flag_unflagged", "flag_rejected",
    ]
    assert [e["label"] for e in entries][:2] == [
        "Missing species", "Missing place tag",
    ]


def test_stored_default_label_reads_with_the_current_wording():
    """A list saved before the default was reworded shows the new default."""
    def missing(field):
        return {"field": field, "op": "is", "value": 0}

    stored = [
        {"id": "missing_location", "label": "Missing location tag",
         "rules": missing("has_location_keyword")},
        {"id": "mine", "label": "Missing location tag", "rules": missing("has_gps")},
    ]
    assert [e["label"] for e in fs.normalize(stored)] == [
        "Missing place tag", "Missing location tag",
    ]
    stored[0]["label"] = "No town yet"
    assert fs.normalize(stored)[0]["label"] == "No town yet"


def test_older_reject_shortcut_still_covers_both_statuses_and_keeps_custom_labels():
    stored = {"id": "flag_rejected", "label": "× Rejected", "group": "flag",
              "rules": {"field": "flag", "op": "is", "value": "rejected"}}
    assert fs.normalize([stored]) == [_by_id(fs.normalize(None))["flag_rejected"]]
    assert fs.normalize([{**stored, "label": "My rejects"}])[0]["label"] == "My rejects"


def test_kind_is_derived_from_the_rule_shape():
    entries = _by_id(fs.normalize(None))
    assert entries["missing_species"]["kind"] == "missing"
    assert entries["missing_species"]["field"] == "has_species"
    assert entries["flag_picked"]["kind"] == "enum"
    assert entries["flag_picked"]["value"] == "flagged"
    grouped_rule = fs.normalize([{
        "id": "x", "label": "Either",
        "rules": {"mode": "any", "rules": [
            {"field": "rating", "op": ">=", "value": 4},
            {"field": "flag", "op": "is", "value": "flagged"},
        ]},
    }])
    assert grouped_rule[0]["kind"] == "rules"
    assert grouped_rule[0]["field"] is None


def test_enum_rule_with_a_list_value_is_not_an_enum_shortcut():
    """``in`` clauses toggle as a whole clause; only a single value merges."""
    entries = fs.normalize([{
        "id": "x", "label": "Picked or rejected",
        "rules": {"field": "flag", "op": "in", "value": ["flagged", "rejected"]},
    }])
    assert entries[0]["kind"] == "rules"


def test_groups_split_into_the_containers_the_bar_renders():
    groups = fs.grouped(fs.normalize(None))
    assert [(g["group"], g["style"]) for g in groups] == [
        ("missing", fs.STYLE_PILLS), ("flag", fs.STYLE_SEGMENTED),
    ]
    assert [s["id"] for s in groups[0]["shortcuts"]] == [
        "missing_species", "missing_location",
    ]


def test_ungrouped_shortcuts_share_one_pill_row():
    """A newly added button joins the pills instead of opening its own box."""
    groups = fs.grouped(fs.normalize([
        {"id": "a", "label": "Keepers", "rules": {"field": "rating", "op": ">=", "value": 4}},
        {"id": "b", "label": "Untagged", "rules": {"field": "has_species", "op": "is", "value": 0}},
    ]))
    assert len(groups) == 1
    assert groups[0]["style"] == fs.STYLE_PILLS
    assert [s["id"] for s in groups[0]["shortcuts"]] == ["a", "b"]


def test_segmented_style_needs_one_field_and_a_group():
    """Two enum values from different fields are pills, not a segment."""
    groups = fs.grouped(fs.normalize([
        {"id": "a", "label": "Picked", "group": "mix",
         "rules": {"field": "flag", "op": "is", "value": "flagged"}},
        {"id": "b", "label": "Red", "group": "mix",
         "rules": {"field": "color_label", "op": "is", "value": "red"}},
    ]))
    assert groups[0]["style"] == fs.STYLE_PILLS


@pytest.mark.parametrize("rules", [
    {"field": "not_a_field", "op": "is", "value": 1},
    {"field": "flag", "op": "contains", "value": "flagged"},
    {"field": "flag", "op": "is", "value": "sideways"},
    {"field": "rating", "op": "is", "value": {"nested": "object"}},
    {"mode": "any", "rules": []},
    {"mode": "sometimes", "rules": [{"field": "rating", "op": "is", "value": 4}]},
    "not even a dict",
    None,
])
def test_unusable_entries_are_dropped_rather_than_rendered(rules):
    """A button that could never match anything must not reach the bar."""
    assert fs.normalize([{"id": "x", "label": "Bad", "rules": rules}]) == []


def test_recent_windows_survive_and_bad_ones_do_not():
    """"In the last N days" is a {n, unit} window, not a scalar value."""
    entries = fs.normalize([{
        "id": "x", "label": "Last 30 days",
        "rules": {"field": "timestamp", "op": "recent", "value": {"n": 30, "unit": "days"}},
    }])
    assert entries[0]["rules"]["value"] == {"n": 30, "unit": "days"}
    for bad in ({"n": 0, "unit": "days"}, {"n": 3, "unit": "fortnights"},
                {"unit": "days"}, 30, "30 days"):
        assert fs.normalize([{"id": "x", "label": "Bad", "rules": {
            "field": "timestamp", "op": "recent", "value": bad}}]) == []


@pytest.mark.parametrize("rules", [
    # The rule compiler rejects a list for a scalar operator...
    {"field": "flag", "op": "is", "value": ["flagged"]},
    {"field": "rating", "op": ">=", "value": [4]},
    # ...a scalar where a list operator needs one...
    {"field": "flag", "op": "in", "value": "flagged"},
    # ...and `between` with anything other than two bounds.
    {"field": "rating", "op": "between", "value": [3]},
    {"field": "rating", "op": "between", "value": [1, 2, 3]},
    # A list whose items are not storable scalars is not silently shortened.
    {"field": "flag", "op": "in", "value": ["flagged", {"nested": 1}]},
])
def test_list_values_must_match_what_the_operator_can_execute(rules):
    """A button that 400s the query when clicked is worse than no button."""
    assert fs.normalize([{"id": "x", "label": "Bad", "rules": rules}]) == []


def test_list_operators_keep_their_usable_values():
    entries = fs.normalize([
        {"id": "a", "label": "Picked or rejected",
         "rules": {"field": "flag", "op": "in", "value": ["flagged", "rejected"]}},
        {"id": "b", "label": "Three to five",
         "rules": {"field": "rating", "op": "between", "value": [3, 5]}},
    ])
    assert [entry["rules"]["value"] for entry in entries] == [
        ["flagged", "rejected"], [3, 5],
    ]


@pytest.mark.parametrize("value,expected", [
    (1, 1), ("1", 1), (True, 1), ("true", 1),
    (0, 0), ("0", 0), (False, 0), ("false", 0),
])
def test_boolean_values_normalize_to_what_the_rule_engine_accepts(value, expected):
    entries = fs.normalize([{"id": "x", "label": "GPS", "rules": {
        "field": "has_gps", "op": "is", "value": value}}])
    assert entries[0]["rules"]["value"] == expected


@pytest.mark.parametrize("value", ["yes", "no", 2, -1, "", "maybe"])
def test_boolean_values_the_rule_engine_rejects_are_dropped(value):
    """`_boolean_predicate` 400s on anything outside its true/false tokens."""
    assert fs.normalize([{"id": "x", "label": "GPS", "rules": {
        "field": "has_gps", "op": "is", "value": value}}]) == []


def test_case_sensitivity_survives_normalization():
    """`case` is part of what a text rule matches, not decoration."""
    entries = fs.normalize([
        {"id": "a", "label": "Exact", "rules": {
            "field": "filename", "op": "is", "value": "IMG.JPG", "case": True}},
        {"id": "b", "label": "Loose", "rules": {
            "field": "filename", "op": "is", "value": "IMG.JPG"}},
        # A field without case_toggle has no case dimension to carry.
        {"id": "c", "label": "Flag", "rules": {
            "field": "flag", "op": "is", "value": "flagged", "case": True}},
    ])
    assert entries[0]["rules"]["case"] is True
    assert "case" not in entries[1]["rules"]
    assert "case" not in entries[2]["rules"]


@pytest.mark.parametrize("value,expected", [
    (4, 4), ("4", 4), (4.0, 4), ("4.5", 4.5),
])
def test_numeric_values_are_coerced_to_numbers(value, expected):
    entries = fs.normalize([{"id": "x", "label": "R", "rules": {
        "field": "rating", "op": ">=", "value": value}}])
    assert entries[0]["rules"]["value"] == expected


@pytest.mark.parametrize("rules", [
    {"field": "rating", "op": ">=", "value": "four"},
    {"field": "file_size", "op": "between", "value": [1, "big"]},
    {"field": "timestamp", "op": ">=", "value": "soon"},
    {"field": "timestamp", "op": "<=", "value": 20260101},
])
def test_values_the_comparison_cannot_use_are_dropped(rules):
    """SQLite accepts these and matches nothing — a button that lies."""
    assert fs.normalize([{"id": "x", "label": "Bad", "rules": rules}]) == []


@pytest.mark.parametrize("value", ["nan", "inf", "-inf", float("inf"), float("nan")])
def test_non_finite_numbers_are_dropped(value):
    """They serialize as tokens no JSON parser accepts, losing the whole row."""
    assert fs.normalize([{"id": "x", "label": "N", "rules": {
        "field": "rating", "op": ">=", "value": value}}]) == []


@pytest.mark.parametrize("rules", [
    {"field": "filename", "op": "contains", "value": float("nan")},
    {"field": "flag", "op": "in", "value": ["flagged", float("inf")]},
    {"field": "file_size", "op": "between", "value": [0, float("inf")]},
])
def test_non_finite_values_are_dropped_whatever_the_field(rules):
    """One of these anywhere in the list costs the bar its whole row."""
    entries = fs.normalize([{"id": "x", "label": "N", "rules": rules}])
    assert entries == []
    assert "Infinity" not in json.dumps(entries) and "NaN" not in json.dumps(entries)


@pytest.mark.parametrize("value", ["2026-99-99", "2026-02-31", "2026-13-01", "20260101"])
def test_impossible_calendar_dates_are_dropped(value):
    assert fs.normalize([{"id": "x", "label": "D", "rules": {
        "field": "timestamp", "op": ">=", "value": value}}]) == []


def test_a_single_value_in_rule_is_stored_as_is():
    """One shape per filter: `in [x]` and `is x` are the same button."""
    entries = fs.normalize([{"id": "x", "label": "Picked", "rules": {
        "field": "flag", "op": "in", "value": ["flagged"]}}])
    assert entries[0]["rules"] == {"field": "flag", "op": "is", "value": "flagged"}
    assert entries[0]["kind"] == "enum"
    assert fs.find_duplicate([
        {"id": "a", "label": "A", "rules": {"field": "flag", "op": "is", "value": "flagged"}},
        {"id": "b", "label": "B", "rules": {"field": "flag", "op": "in", "value": ["flagged"]}},
    ]) == ("A", "B")


def test_a_date_comparison_keeps_a_real_date():
    entries = fs.normalize([{"id": "x", "label": "Since", "rules": {
        "field": "timestamp", "op": ">=", "value": "2026-01-01"}}])
    assert entries[0]["rules"]["value"] == "2026-01-01"


def test_two_buttons_cannot_apply_the_same_rule():
    """Clicking either would light both, and a chip carries one label."""
    pair = [
        {"id": "a", "label": "Keepers",
         "rules": {"field": "rating", "op": ">=", "value": 4}},
        {"id": "b", "label": "Portfolio",
         "rules": {"field": "rating", "op": ">=", "value": 4}},
    ]
    assert fs.find_duplicate(pair) == ("Keepers", "Portfolio")
    # Key order in the stored JSON does not make two rules different.
    assert fs.find_duplicate([
        {"id": "a", "label": "One", "rules": {"op": ">=", "value": 4, "field": "rating"}},
        {"id": "b", "label": "Two", "rules": {"field": "rating", "op": ">=", "value": 4}},
    ]) == ("One", "Two")
    assert fs.find_duplicate(fs.DEFAULT_SHORTCUTS) is None
    # A stored list that predates the check still renders one button.
    assert [entry["label"] for entry in fs.normalize(pair)] == ["Keepers"]


def test_a_pinned_visual_model_survives_normalization():
    """Dropping it lets the API substitute whichever model is active."""
    entries = fs.normalize([
        {"id": "a", "label": "Indexed", "rules": {
            "field": "has_visual_index", "op": "is", "value": 1,
            "model": "legacy-model"}},
        {"id": "b", "label": "Any index", "rules": {
            "field": "has_visual_index", "op": "is", "value": 1}},
        # Only this field carries a model; elsewhere the key is noise.
        {"id": "c", "label": "GPS", "rules": {
            "field": "has_gps", "op": "is", "value": 1, "model": "legacy-model"}},
    ])
    assert entries[0]["rules"]["model"] == "legacy-model"
    assert "model" not in entries[1]["rules"]
    assert "model" not in entries[2]["rules"]
    # Pinned and unpinned are different filters, not duplicates.
    assert fs.find_duplicate(
        [{"id": "a", **{k: v for k, v in entries[0].items() if k in ("label", "rules")}},
         {"id": "b", **{k: v for k, v in entries[1].items() if k in ("label", "rules")}}]
    ) is None


def test_a_qualified_leaf_toggles_as_its_own_clause():
    """The missing-tag and enum rebuilds would drop the qualifier."""
    pinned = fs.normalize([{"id": "a", "label": "No legacy index", "rules": {
        "field": "has_visual_index", "op": "is", "value": 0,
        "model": "legacy-model"}}])[0]
    assert pinned["kind"] == "rules"
    assert pinned["rules"]["model"] == "legacy-model"
    cased = fs.normalize([{"id": "b", "label": "Exact", "rules": {
        "field": "filename", "op": "is", "value": "IMG.JPG", "case": True}}])[0]
    assert cased["kind"] == "rules"
    # Without a qualifier the ordinary classification still applies.
    assert fs.normalize([{"id": "c", "label": "No index", "rules": {
        "field": "has_visual_index", "op": "is", "value": 0}}])[0]["kind"] == "missing"


@pytest.mark.parametrize("value", ["2026-01-01T08:00Z", "2026-01-01T10:00+02:00",
                                   "2026-01-01T10:00-0500"])
def test_offset_bearing_timestamps_are_dropped(value):
    """Stored timestamps carry no zone, and the comparison is textual."""
    assert fs.normalize([{"id": "x", "label": "Since", "rules": {
        "field": "timestamp", "op": ">=", "value": value}}]) == []


@pytest.mark.parametrize("value,expected", [
    ("2026-01-01 12:00", "2026-01-01T12:00"),
    ("2026-01-01T12:00", "2026-01-01T12:00"),
    ("2026-01-01", "2026-01-01"),
])
def test_timestamps_are_stored_with_the_scanner_separator(value, expected):
    """A space sorts before "T", so it would sweep in earlier photos."""
    entries = fs.normalize([{"id": "x", "label": "Since", "rules": {
        "field": "timestamp", "op": ">=", "value": value}}])
    assert entries[0]["rules"]["value"] == expected


def test_a_group_keeps_only_its_usable_children():
    entries = fs.normalize([{
        "id": "x", "label": "Mixed",
        "rules": {"mode": "any", "rules": [
            {"field": "rating", "op": ">=", "value": 4},
            {"field": "not_a_field", "op": "is", "value": 1},
        ]},
    }])
    assert entries[0]["rules"]["rules"] == [
        {"field": "rating", "op": ">=", "value": 4},
    ]


def test_rule_nesting_is_bounded():
    node = {"field": "rating", "op": ">=", "value": 4}
    for _ in range(fs.MAX_RULE_DEPTH + 1):
        node = {"mode": "all", "rules": [node]}
    assert fs.normalize([{"id": "x", "label": "Deep", "rules": node}]) == []


def test_ids_are_minted_and_deduplicated():
    entries = fs.normalize([
        {"label": "One", "rules": {"field": "rating", "op": ">=", "value": 4}},
        {"id": "dup", "label": "Two", "rules": {"field": "rating", "op": ">=", "value": 3}},
        {"id": "dup", "label": "Three", "rules": {"field": "rating", "op": ">=", "value": 2}},
    ])
    ids = [entry["id"] for entry in entries]
    assert len(set(ids)) == 3
    assert all(ids)


def test_label_falls_back_to_the_rule_and_is_bounded():
    entries = fs.normalize([
        {"id": "a", "rules": {"field": "has_species", "op": "is", "value": 0}},
        {"id": "b", "rules": {"field": "flag", "op": "is", "value": "rejected"}},
        {"id": "c", "label": "L" * 200,
         "rules": {"field": "rating", "op": ">=", "value": 4}},
    ])
    assert entries[0]["label"] == "No species"
    assert entries[1]["label"] == "All rejects"
    assert len(entries[2]["label"]) == fs.MAX_LABEL_LEN


def test_empty_list_means_no_quick_filters_but_a_missing_key_means_defaults():
    assert fs.normalize([]) == []
    assert len(fs.normalize(None)) == len(fs.DEFAULT_SHORTCUTS)
    assert len(fs.normalize("garbage")) == len(fs.DEFAULT_SHORTCUTS)


def test_for_storage_keeps_only_the_stored_shape():
    stored = fs.for_storage(fs.normalize(None))
    assert set(stored[0]) == {"id", "label", "group", "rules"}
    # Round-trips: what we store normalizes back to what we rendered.
    assert fs.normalize(stored) == fs.normalize(None)


def test_boolean_true_is_a_plain_clause_not_a_missing_shortcut():
    entries = fs.normalize([{
        "id": "x", "label": "Has GPS",
        "rules": {"field": "has_gps", "op": "is", "value": 1},
    }])
    assert entries[0]["kind"] == "rules"


# ---- API --------------------------------------------------------------


def test_shortcuts_endpoint_serves_the_bar_and_the_settings_defaults(app_and_db):
    app, _ = app_and_db
    data = app.test_client().get("/api/filters/shortcuts").get_json()
    assert [s["id"] for s in data["shortcuts"]] == [s["id"] for s in data["defaults"]]
    assert [g["style"] for g in data["groups"]] == ["pills", "segmented"]


def test_config_post_validates_and_stores_quick_filters(app_and_db):
    import config as cfg

    app, _ = app_and_db
    client = app.test_client()
    resp = client.post("/api/config", json={"filter_shortcuts": [
        {"id": "keepers", "label": "Keepers",
         "rules": {"field": "rating", "op": ">=", "value": 4}},
        {"id": "junk", "label": "Nonsense",
         "rules": {"field": "no_such_field", "op": "is", "value": 1}},
    ]})
    assert resp.status_code == 200
    stored = cfg.load()["filter_shortcuts"]
    assert stored == [{"id": "keepers", "label": "Keepers", "group": "",
                       "rules": {"field": "rating", "op": ">=", "value": 4}}]
    served = client.get("/api/filters/shortcuts").get_json()["shortcuts"]
    assert [s["label"] for s in served] == ["Keepers"]
    assert served[0]["kind"] == "rules"


def test_config_post_can_clear_every_quick_filter(app_and_db):
    import config as cfg

    app, _ = app_and_db
    client = app.test_client()
    assert client.post("/api/config", json={"filter_shortcuts": []}).status_code == 200
    assert cfg.load()["filter_shortcuts"] == []
    assert client.get("/api/filters/shortcuts").get_json()["shortcuts"] == []


def test_config_post_ignores_a_non_list_payload(app_and_db):
    """A malformed write leaves the configured row alone."""
    import config as cfg

    app, _ = app_and_db
    client = app.test_client()
    client.post("/api/config", json={"filter_shortcuts": "wat"})
    assert cfg.load()["filter_shortcuts"] == fs.for_storage(fs.normalize(None))


def _many_shortcuts(n):
    """n distinct shortcuts — two buttons may not share one rule."""
    return [{"id": f"s{i}", "label": f"S{i}",
             "rules": {"field": "file_size", "op": ">=", "value": i}} for i in range(n)]


def test_writes_past_the_cap_are_refused_not_silently_trimmed(app_and_db):
    """A dropped button looks saved until the page is reloaded."""
    import config as cfg

    app, _ = app_and_db
    client = app.test_client()
    before = cfg.load()["filter_shortcuts"]
    resp = client.post("/api/config", json={
        "filter_shortcuts": _many_shortcuts(fs.MAX_SHORTCUTS + 1),
    })
    assert resp.status_code == 400
    assert str(fs.MAX_SHORTCUTS) in resp.get_json()["error"]
    assert cfg.load()["filter_shortcuts"] == before
    assert client.post("/api/config", json={
        "filter_shortcuts": _many_shortcuts(fs.MAX_SHORTCUTS),
    }).status_code == 200
    assert len(cfg.load()["filter_shortcuts"]) == fs.MAX_SHORTCUTS


def test_write_paths_refuse_two_buttons_with_one_rule(app_and_db):
    import json

    import config as cfg

    app, _ = app_and_db
    client = app.test_client()
    pair = [
        {"id": "a", "label": "Keepers",
         "rules": {"field": "rating", "op": ">=", "value": 4}},
        {"id": "b", "label": "Portfolio",
         "rules": {"field": "rating", "op": ">=", "value": 4}},
    ]
    before = cfg.load()["filter_shortcuts"]
    resp = client.post("/api/config", json={"filter_shortcuts": pair})
    assert resp.status_code == 400
    assert "Portfolio" in resp.get_json()["error"]
    assert cfg.load()["filter_shortcuts"] == before

    resp = client.post("/api/settings/import", json={
        "json": json.dumps({"filter_shortcuts": pair}),
    })
    assert resp.status_code == 400
    assert "filter_shortcuts" in resp.get_json()["errors"]


def test_settings_import_rejects_a_list_past_the_cap(app_and_db):
    import json

    app, _ = app_and_db
    resp = app.test_client().post("/api/settings/import", json={
        "json": json.dumps({"filter_shortcuts": _many_shortcuts(fs.MAX_SHORTCUTS + 1)}),
    })
    assert resp.status_code == 400
    assert "filter_shortcuts" in resp.get_json()["errors"]


def test_settings_import_rejects_a_malformed_quick_filter_list(app_and_db):
    import json

    app, _ = app_and_db
    client = app.test_client()
    resp = client.post("/api/settings/import", json={
        "json": json.dumps({"filter_shortcuts": {"not": "a list"}}),
    })
    assert resp.status_code == 400
    assert "filter_shortcuts" in resp.get_json()["errors"]


def test_settings_import_normalizes_quick_filters(app_and_db):
    import json

    import config as cfg

    app, _ = app_and_db
    client = app.test_client()
    resp = client.post("/api/settings/import", json={
        "json": json.dumps({"filter_shortcuts": [
            {"label": "Keepers", "rules": {"field": "rating", "op": ">=", "value": 4}},
            {"label": "Broken", "rules": {"field": "rating", "op": "under", "value": 4}},
        ]}),
    })
    assert resp.status_code == 200, resp.get_json()
    stored = cfg.load()["filter_shortcuts"]
    assert [entry["label"] for entry in stored] == ["Keepers"]
    assert stored[0]["id"]


def test_taxonomic_group_button_keeps_the_group_names():
    entry = {"id": "birds", "label": "Birds", "rules": {
        "field": "taxon", "op": "in", "value": ["inat:3"],
        "value_labels": {"inat:3": "Birds", "inat:9": "Removed", "inat:4": 7}}}
    [button] = fs.normalize([entry])
    assert button["rules"] == {"field": "taxon", "op": "in", "value": ["inat:3"], "value_labels": {"inat:3": "Birds"}}
