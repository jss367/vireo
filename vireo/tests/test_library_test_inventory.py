"""Keep the frozen Browse test index and its Library references usable."""

import ast
import csv
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]


def test_library_test_inventory_has_a_live_reference_for_each_original_case():
    path = ROOT / "docs" / "audits" / "library-test-inventory.csv"
    with path.open(encoding="utf-8", newline="") as stream:
        rows = list(csv.DictReader(stream))
    assert [int(row["Case"]) for row in rows] == list(range(1, 457))
    assert len({(row["Original file"], row["Original test"]) for row in rows}) == 456
    functions = set()
    for source in (ROOT / "tests" / "e2e").glob("test_library_*.py"):
        tree = ast.parse(source.read_text(encoding="utf-8"))
        functions.update(
            f"{source.name}::{func.name}" for func in tree.body
            if isinstance(func, (ast.FunctionDef, ast.AsyncFunctionDef)) and func.name.startswith("test_")
        )
    for row in rows:
        assert row["Original file"].startswith(("test_browse_", "test_lightbox_"))
        assert row["Original test"].startswith("test_")
        assert int(row["Original line"]) > 0
        assert row["Behavior"]
        assert row["Current route"] in {"Library", "Shared tool", "Details", "Changed workflow", "Retired mechanism"}
        assert row["Related Library test"] in functions, row
