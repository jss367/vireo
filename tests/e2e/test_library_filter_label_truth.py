"""A filter's label says what the rule selects, whatever spelling stored it.

Each test builds every spelling of a rule the filter bar rewrites, asks the
rule engine which photos it selects, and reads the rule's label from every
place one is drawn: the bar's chip, the Library's chip, Settings' description,
the Save view summary, the rule's row in the Filters panel and the panel's
pressed buttons.
"""

from playwright.sync_api import expect

_YES, _NO = [True, 1, "1", "true"], [False, 0, "0", "false"]
_SAYS_YES = {"With GPS", "With a place tag", "Exported", "Edited"}
_SAYS_NO = {"Missing GPS", "Missing place tag", "Missing species", "Not yet exported", "Not yet edited"}
_PLACES = ("chip", "bar", "library", "settings", "row")

# Every button that shows a filter as on, with the expression a click on it alone makes.
_BUTTONS = """() => {
    const name = b => b.dataset.preset || (b.dataset.shortcut ? 'quick filter ' + b.dataset.shortcut
        : b.dataset.color ? 'color ' + b.dataset.color : 'Unrated');
    window.filterButtons = [...document.querySelectorAll(
        '.vf-preset-groups [data-preset]:not([hidden]), .vf-unrated, .vf-shortcuts [data-shortcut], .vf-quick-colors [data-color]',
    )].map(b => [name(b), b]);
    return window.filterButtons.map(([label, b]) => {
        VireoFilter.loadExpression([]);
        b.click();
        return [label, VireoFilter.getUserRules()];
    });
}"""

# The label each place draws for a rule, and the buttons that show as on for it.
_READ = """async rules => {
    const library = await import('/static/library/filters.js');
    return rules.map(rule => {
        VireoFilter.loadExpression([rule]);
        return {
            chip: [...document.querySelectorAll('#libraryFilters .vf-chip > span:first-child')]
                .map(e => e.textContent.trim()).join(' + '),
            bar: VireoFilter.chipLabel(rule),
            library: library.describe(rule),
            settings: VireoFilter.describeRule(rule),
            row: [...document.querySelectorAll('.vf-rule-tree .vf-rule-row select, .vf-rule-tree .vf-rule-row input')]
                .map(e => e.tagName === 'SELECT' ? e.selectedOptions[0]?.text : e.value).join(' '),
            pressed: window.filterButtons.filter(([, b]) => b.getAttribute('aria-pressed') === 'true').map(([label]) => label),
        };
    });
}"""


class _Bar:
    def __init__(self, live_server, page):
        self.db = live_server["db"]
        self.page = page
        page.set_default_timeout(5000)
        page.goto(live_server["url"] + "/library")
        expect(page.locator(".lv-card")).to_have_count(5)
        page.wait_for_function("VireoFilter.isReady()")
        self.fields = {f["key"]: f for f in page.request.get(live_server["url"] + "/api/filters/fields").json()["fields"]}
        self.buttons = {label: (rules, self.selects(rules)) for label, rules in page.evaluate(_BUTTONS)}
        assert {"With GPS", "Missing GPS", "Exclude rejected", "Unrated"} <= set(self.buttons)

    def selects(self, rules):
        """The photos the rule engine selects, or None when it refuses the rule."""
        try:
            return frozenset(self.db.collections.query_photo_ids(rules, sort="name"))
        except ValueError:
            return None

    def read(self, rules):
        return self.page.evaluate(_READ, rules)

    def check_pressed(self, rule, got, selected):
        """A button shows as on only for a rule that selects what the button selects."""
        for label in got["pressed"]:
            assert self.buttons[label][1] == selected, (rule, label)


def _leaf_fields(node):
    return {node["field"]} if "field" in node else set().union(*map(_leaf_fields, node["rules"]))


def test_every_yes_or_no_label_says_what_the_rule_selects(live_server, page):
    bar = _Bar(live_server, page)
    yes_no = [key for key, spec in bar.fields.items() if spec["type"] == "boolean"]
    assert len(yes_no) >= 10
    refused = 0
    for field in yes_no:
        truth = {"yes": bar.selects([{"field": field, "op": "is", "value": 1}]),
                 "no": bar.selects([{"field": field, "op": "is", "value": 0}])}
        assert None not in truth.values() and truth["yes"] != truth["no"], field
        plain = dict(zip(truth, bar.read([{"field": field, "op": "is", "value": 1},
                                           {"field": field, "op": "is", "value": 0}]), strict=True))
        for place in _PLACES:
            assert plain["yes"][place] in _SAYS_YES or plain["yes"][place].endswith(" is Yes"), (field, place, plain["yes"])
            assert plain["no"][place] in _SAYS_NO or plain["no"][place].endswith(" is No"), (field, place, plain["no"])
        for answer in truth:
            # Each button that selects this answer on this field alone shows as on.
            for label, (rules, selected) in bar.buttons.items():
                if selected == truth[answer] and _leaf_fields(rules) == {field}:
                    assert label in plain[answer]["pressed"], (field, answer, label)
        rules = [{"field": field, "op": op, "value": [value] if op in ("in", "not_in") else value}
                 for op in ("is", "equals", "is not", "in", "not_in") for value in _YES + _NO]
        accepted = []
        for rule, got in zip(rules, bar.read(rules), strict=True):
            selected = bar.selects([rule])
            bar.check_pressed(rule, got, selected)
            if selected is None:
                # The engine refuses the rule, so no label may read as a yes or a no.
                refused += 1
                assert not got["pressed"], rule
                for place in _PLACES:
                    assert got[place] not in (plain["yes"][place], plain["no"][place]), (rule, place, got)
                continue
            assert selected in truth.values(), rule
            answer = "yes" if selected == truth["yes"] else "no"
            assert got == plain[answer], (rule, answer)
            accepted.append((rule, got["chip"]))
        # The Save view summary lists the same words as the chips.
        page.evaluate("rules => VireoFilter.loadExpression(rules)", [rule for rule, _ in accepted])
        page.locator("#saveView").click()
        expect(page.locator("#dialogBody")).to_contain_text(" · ".join(chip for _, chip in accepted))
        page.keyboard.press("Escape")
        expect(page.locator("#dialogBody")).to_be_hidden()
    # The engine refuses a list operator on a yes/no field and reads everything else.
    assert refused == len(yes_no) * 16


def test_one_value_lists_and_older_operators_read_as_the_clause_they_select(live_server, page):
    bar = _Bar(live_server, page)
    checked = 0
    for field, spec in bar.fields.items():
        if spec["type"] == "enum":
            pairs = [(alias, plain) for value in spec.get("values") or [] for alias, plain in (
                ({"field": field, "op": "equals", "value": value}, {"field": field, "op": "is", "value": value}),
                ({"field": field, "op": "in", "value": [value]}, {"field": field, "op": "is", "value": value}),
                ({"field": field, "op": "not_in", "value": [value]}, {"field": field, "op": "is not", "value": value}),
            )]
        elif spec["type"] == "rating":
            pairs = [({"field": field, "op": op, "value": value}, {"field": field, "op": "is", "value": stars})
                     for stars in range(6) for op in ("is", "equals") for value in (stars, str(stars))]
            pairs += [({"field": field, "op": ">=", "value": str(stars)}, {"field": field, "op": ">=", "value": stars})
                      for stars in range(1, 6)]
        else:
            continue
        aliases = bar.read([alias for alias, _ in pairs])
        plains = bar.read([plain for _, plain in pairs])
        for (alias, plain), got, want in zip(pairs, zip(aliases, plains, strict=True), plains, strict=True):
            got = got[0]
            selected, same = bar.selects([alias]), bar.selects([plain])
            bar.check_pressed(alias, got, selected)
            bar.check_pressed(plain, want, same)
            if selected == same and selected is not None:
                # The same clause: the same buttons show as on.
                assert got["pressed"] == want["pressed"], (alias, got, want)
                checked += 1
                continue
            # Not the same clause to the engine, so nothing may name it as that clause.
            assert not got["pressed"], alias
            for place in _PLACES:
                assert got[place] != want[place], (alias, place, got)
    assert checked > 40
