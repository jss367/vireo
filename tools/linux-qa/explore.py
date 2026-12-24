"""Screen-only MCP controls for a disposable, network-isolated Vireo session."""

import asyncio
import json
import os
import shutil
import sys
from pathlib import Path

import config
from app import create_app
from db import Database
from e2e.threaded_server import start_server
from mcp.server.mcpserver import Image, MCPServer
from PIL import Image as Photo
from playwright.async_api import async_playwright
from services import keyword_tagging, photo_ingest, workspace_folders

server = MCPServer("Vireo")
root = Path("/tmp/trip")
results = Path("/results")
page = None
steps = 0


def seed():
    os.environ["VIREO_DISABLE_BROWSER_AUTH"] = "1"
    root.mkdir()
    thumbs = root / "thumbs"
    thumbs.mkdir()
    originals = root / "birds"
    originals.mkdir()
    config.save({**config.load(), "setup_complete": True})
    samples = [("American Robin", "robin"), ("Bald Eagle", "eagle")]
    with Database(str(root / "catalog.db")) as db:
        folder = workspace_folders.add_folder(db, str(originals))
        with db.transaction():
            for index in range(100):
                species, stem = samples[index % 2]
                path = originals / f"frame-{index:03}.jpg"
                if index < 2:
                    with Photo.open(f"tests/e2e/photo_references/{stem}.webp") as image:
                        image.convert("RGB").save(path, quality=95)
                        image.thumbnail((400, 400))
                        image.convert("RGB").save(root / f"{stem}.jpg")
                else:
                    shutil.copyfile(originals / f"frame-{index % 2:03}.jpg", path)
                with Photo.open(path) as image:
                    pid = photo_ingest.add_photo(
                        db, folder, path.name, ".jpg", path.stat().st_size, path.stat().st_mtime,
                        timestamp=f"2025-12-{1 + index // 10:02}T09:00:{index % 10:02}",
                        width=image.width, height=image.height,
                    )
                shutil.copyfile(root / f"{stem}.jpg", thumbs / f"{pid}.jpg")
                keyword_tagging.tag_photo(db, pid, db.keywords.add(species, is_species=True))
    app = create_app(db_path=str(root / "catalog.db"), thumb_cache_dir=str(thumbs))
    return start_server(app)[2]


async def open_browser():
    print("Building scratch catalog", file=sys.stderr, flush=True)
    url = seed()
    print("Launching browser", file=sys.stderr, flush=True)
    driver = await async_playwright().start()
    browser = await driver.chromium.launch(channel="chrome")
    context = await browser.new_context(viewport={"width": int(os.environ["WIDTH"]), "height": 800})
    tab = await context.new_page()
    tab.set_default_timeout(25000)
    tab.on("pageerror", lambda error: record("errors", str(error)))
    tab.on("response", lambda r: record("errors", f"{r.status} {r.url}") if r.status >= 500 else None)
    await tab.goto(url + "/")
    await tab.locator(".lv-card").first.wait_for()
    return tab


def record(name, entry):
    with (results / f"{name}.jsonl").open("a") as f:
        print(json.dumps(entry), file=f)


@server.tool(structured_output=False)
async def screen(action: str = "look", x: int = 0, y: int = 0, value: str = "") -> Image:
    """See Vireo. Use look, click, double, right, press (value e.g. Control+f), type, scroll (value pixels), back or reload. Coordinates are screenshot pixels."""
    global page, steps
    if page is None:
        page = await open_browser()
    if steps >= 24:
        raise ValueError("Stop here and report your observations.")
    steps += 1
    value = value[:150]
    if action in ("click", "double", "right"):
        await page.mouse.click(x, y, button="right" if action == "right" else "left",
                               click_count=2 if action == "double" else 1)
    elif action == "press":
        await page.keyboard.press(value)
    elif action == "type":
        await page.keyboard.insert_text(value)
    elif action == "scroll":
        await page.mouse.move(x, y)
        await page.mouse.wheel(0, max(-4000, min(4000, int(value))))
    elif action == "back":
        await page.go_back()
    elif action == "reload":
        await page.reload()
    elif action != "look":
        raise ValueError("Unknown action")
    record("steps", [action, x, y, value])
    # Allow a human-scale pause before showing the agent the next frame.
    await asyncio.sleep(0.45)
    pixels = await page.screenshot(path=results / f"step-{steps:02}.jpg", type="jpeg", quality=80)
    return Image(data=pixels, format="jpeg")


if __name__ == "__main__":
    with (results / "browser.log").open("a") as log:
        os.dup2(log.fileno(), sys.stderr.fileno())
        server.run()
