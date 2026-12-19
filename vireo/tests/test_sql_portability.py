"""SQL runs on the oldest SQLite Vireo ships with.

The Linux desktop build bundles the system SQLite of Ubuntu 22.04, 3.37.2
(``build-release.yml``). Development machines and the test runners have a
newer one, where syntax added since then works, so a query that uses it passes
every other test and fails with a syntax error in the Linux app.
"""
import ast
import re
from pathlib import Path

import pytest

VIREO = Path(__file__).resolve().parents[1]

# Added in 3.38 or later, with what to write instead.
NEWER_SQL = {
    r"->>": "json_extract(value, '$.key')",
    r"\bunixepoch\s*\(": "CAST(strftime('%s', value) AS INTEGER)",
    r"\bIS\s+(?:NOT\s+)?DISTINCT\s+FROM\b": "IS / IS NOT",
    r"\b(?:RIGHT|FULL)\s+(?:OUTER\s+)?JOIN\b": "LEFT JOIN",
    r"\b(?:octet_length|unhex|timediff|concat_ws|string_agg|json_pretty|jsonb(?:_\w+)?)\s*\(": "Python",
}
NEWER = re.compile("|".join(NEWER_SQL))


def _newer_sql(tree):
    """``(line, text)`` of each string literal holding SQL newer than 3.37."""
    return [
        (node.lineno, match.group())
        for node in ast.walk(tree)
        if isinstance(node, ast.Constant) and isinstance(node.value, str)
        and (match := NEWER.search(node.value))
    ]


def test_no_sql_newer_than_the_linux_builds_sqlite():
    found = [
        f"{path.relative_to(VIREO)}:{line}: {text}"
        for path in sorted(VIREO.rglob("*.py"))
        if not {"tests", "testing"} & set(path.relative_to(VIREO).parts)
        for line, text in _newer_sql(ast.parse(path.read_text(encoding="utf-8")))
    ]
    assert not found, (
        "SQLite 3.37.2, bundled with the Linux app, cannot run these. "
        f"Use an older form (see NEWER_SQL): {found}"
    )


@pytest.mark.parametrize("sql", [
    "SELECT value ->> 0 FROM t", "SELECT unixepoch('now')", "SELECT 1 WHERE a IS NOT DISTINCT FROM b",
    "SELECT * FROM a FULL OUTER JOIN b", "SELECT concat_ws(',', a, b)",
])
def test_newer_sql_is_found(sql):
    assert _newer_sql(ast.parse(f"q = {sql!r}\nf = f'{{x}} {sql.replace(chr(39), '')}'"))


def test_older_sql_is_allowed():
    sql = "SELECT strftime('%s', t, 'unixepoch'), json_extract(v, '$[0]') FROM a LEFT JOIN b WHERE a.x IS NOT b.x"
    assert not _newer_sql(ast.parse(f"q = {sql!r}"))
