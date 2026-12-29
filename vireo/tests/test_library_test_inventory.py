"""Keep the frozen Browse test index and its Library references usable."""

import ast
import csv
from collections import Counter
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]


def test_library_test_inventory_has_a_live_reference_for_each_original_case():
    path = ROOT / "docs" / "audits" / "library-test-inventory.csv"
    with path.open(encoding="utf-8", newline="") as stream:
        rows = list(csv.DictReader(stream))
    assert [int(row["Case"]) for row in rows] == list(range(1, 457))
    assert len({(row["Original file"], row["Original test"]) for row in rows}) == 456
    follow_up = Counter(row["Prior coverage"] for row in rows if row["Prior coverage"])
    assert follow_up == {"Test gap": 116, "Partial coverage": 118}
    smoke = (ROOT / "scripts" / "browser_smoke.sh").read_text(encoding="utf-8")
    shared = set(smoke.split("common=(", 1)[1].split(")", 1)[0].split())
    functions = {}
    for source in (ROOT / "tests" / "e2e").glob("test_library_*.py"):
        tree = ast.parse(source.read_text(encoding="utf-8"))
        for func in tree.body:
            if isinstance(func, (ast.FunctionDef, ast.AsyncFunctionDef)) and func.name.startswith("test_"):
                name = f"{source.name}::{func.name}"
                assert name not in functions, name
                functions[name] = func
    for row in rows:
        assert row["Original file"].startswith(("test_browse_", "test_lightbox_"))
        assert row["Original test"].startswith("test_")
        assert int(row["Original line"]) > 0
        assert row["Behavior"]
        assert row["Current route"] in {"Library", "Shared tool", "Details", "Changed workflow", "Retired mechanism"}
        name = row["Related Library test"]
        assert name in functions, row
        assert bool(row["Regression check"]) == bool(row["Prior coverage"]), row
        if not row["Prior coverage"]:
            continue
        path = f"tests/e2e/{name}"
        assert path in shared or path.split("::")[0] in shared, row
        for decorator in functions[name].decorator_list:
            assert not ast.unparse(decorator).startswith(("pytest.mark.skip", "pytest.mark.xfail")), row
