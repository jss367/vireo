"""Assemble an offline gallery from the required release test outputs."""
import os
from html import escape
from pathlib import Path

from PIL import Image

REPORT = Path(__file__).resolve().parents[1] / "build" / "photo-review"


def gallery(root, revision):
    def figure(path, caption):
        # Missing or unreadable evidence must block publication.
        with Image.open(root / path) as image:
            image.verify()
        return (
            f'<figure><a href="{path}"><img src="{path}" alt="{caption}"></a>'
            f'<figcaption>{caption}</figcaption></figure>'
        )

    def group(title, items):
        return f'<section><h2>{title}</h2><div>{"".join(items)}</div></section>'

    parts = ["""<!doctype html>
<html lang="en"><meta charset="utf-8"><meta name="viewport" content="width=device-width">
<title>Vireo release photo review</title>
<style>
body{font:16px/1.5 system-ui;background:#18191b;color:#eee;max-width:1550px;margin:auto;padding:3vw}
section{margin:3em 0}h2{font-size:1.3em}div{display:grid;gap:1em;grid-template-columns:repeat(auto-fit,minmax(min(250px,100%),1fr))}
figure{margin:0}img{width:100%;height:auto;display:block}figcaption{padding-top:.5em;color:#ddd}
code{overflow-wrap:anywhere}figcaption,code{font-size:.9em}
</style>
<h1>Vireo release photo review</h1>""",
             f"<code>{escape(revision)}</code>",
             """<p>Compare exposure, color and framing against each reference. Select an image to inspect it at full size.
Check for clipped controls, missing photos, stretched birds and overlays that obscure subjects.
The offline copy can look darker. After reconnection the thumbnail should match the camera again.</p>
<p>Approve <b>photo-review</b> in GitHub Actions only if the gallery looks right. Reject the deployment if any view fails.</p>"""]
    parts.append(group("Browse in mixed light", [figure("wildlife/browse.png", "Browse")]))
    for name in ("eagle", "robin", "shadow"):
        parts.append(group(name.capitalize(), [
            figure(f"wildlife/{name}-reference.png", "Expected center crop"),
            figure(f"wildlife/{name}.png", "Browse card"),
        ]))
    for title, folder in [("Nikon Z8 after import", "import"), ("Nikon Z9 paired with JPEG", "pair"),
                          ("Portrait orientation", "portrait"), ("Saved crop", "crop")]:
        parts.append(group(title, [figure(f"{folder}/{view}.jpg", view.capitalize())
                                   for view in ("reference", "thumbnail", "preview", "full", "original")]))
    parts.append(group("Nikon Z8 with the drive disconnected and restored", [
        figure("import/reference.jpg", "Camera reference"),
        figure("process/offline.jpg", "Offline fallback"),
        figure("process/restored.jpg", "After thumbnail repair"),
    ]))
    for title, folder, reference in [("Nikon Z8 after Process", "process", "import"),
                                     ("Nikon Z9 after scan", "pair", "pair")]:
        views = ("browse", "highlights", "lightbox")
        parts.append(group(title, [figure(f"{reference}/reference.jpg", "Camera reference"),
                                   *(figure(f"{folder}/{view}-photo.png", view.capitalize()) for view in views)]))
        parts.append(group(f"{title} in the app", [figure(f"{folder}/{view}.png", view.capitalize())
                                                   for view in views]))
    return "\n".join(parts) + "\n</html>\n"


if __name__ == "__main__":
    document = gallery(REPORT, os.environ.get("GITHUB_SHA", "Local verification"))
    (REPORT / "index.html").write_text(document, encoding="utf-8")
