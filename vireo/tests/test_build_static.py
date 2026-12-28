import os
import subprocess
import sys
import tempfile


def test_build_static_produces_files():
    """build_static.py produces HTML files with no Jinja2 syntax."""
    with tempfile.TemporaryDirectory() as outdir:
        result = subprocess.run(
            [sys.executable, "scripts/build_static.py", "--outdir", outdir],
            capture_output=True, text=True,
        )
        assert result.returncode == 0, result.stderr

        for asset in ("index.html", "recovery.js", "recovery.css", "vireo.png"):
            assert os.path.isfile(os.path.join(outdir, "recovery", asset))

        # Check that output files exist
        expected_pages = [
            "browse.html", "library.html", "review.html", "lightroom.html", "audit.html",
            "cull.html", "pipeline.html", "pipeline_review.html",
            "workspace.html", "id_conflicts.html",
            "settings.html", "stats.html", "logs.html", "system_health.html",
        ]
        for page in expected_pages:
            path = os.path.join(outdir, page)
            assert os.path.isfile(path), f"Missing: {page}"
            with open(path, encoding="utf-8") as f:
                content = f.read()
            # No Jinja2 syntax should remain
            assert "{%" not in content, f"{page} still has Jinja2 block tags"
            assert "{{" not in content, f"{page} still has Jinja2 variable tags"
            # Navbar content should be inlined
            assert 'class="navbar"' in content, f"{page} missing navbar"
