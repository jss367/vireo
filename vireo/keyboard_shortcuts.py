"""Command definitions shared by settings validation and the browser.

Run python vireo/keyboard_shortcuts.py to refresh the checked-in ES module.
"""

import json
import re
from pathlib import Path

INHERITED = {"pick": "flag", "reject": "reject", "clear": "unflag", "zoom": "zoom"}
DEFAULTS = {
    "navigation": {
        "import": "",
        "pipeline": "",
        "jobs": "",
        "pipeline_review": "",
        "pipeline_rapid_review": "",
        "review": "",
        "cull": "",
        "misses": "",
        "highlights": "",
        "website": "",
        "inaturalist": "",
        "browse": "",
        "edit": "",
        "map": "",
        "location_review": "",
        "dashboard": "",
        "storage": "",
        "audit": "",
        "card_cleanup": "",
        "move": "",
        "id_conflicts": "",
        "settings": "",
        "library_tools": "",
        "lightroom": "",
        "shortcuts": "",
        "keywords": "",
        "duplicates": "",
        "system_health": "",
        "logs": ""
    },
    "review": {
        "accept": "a",
        "reject": "r",
        "skip_pending": "s"
    },
    "pipeline_rapid_review": {
        "forward": "arrowright",
        "previous": "arrowleft",
        "leave": "s",
        "undo": "ctrl+z",
        "apply": "ctrl+enter",
        "applyNext": "ctrl+shift+enter",
        "previousBurst": "arrowup",
        "nextBurst": "arrowdown",
        "grid": "g",
        "pair": "c",
        "single": "v",
        "eyes": "e",
        "exit": "escape"
    },
    "browse": {
        "rate_0": "shift+0",
        "rate_1": "1",
        "rate_2": "2",
        "rate_3": "3",
        "rate_4": "4",
        "rate_5": "5",
        "flag": "p",
        "reject": "x",
        "unflag": "u",
        "undo": "ctrl+z",
        "redo": "ctrl+shift+z",
        "color_red": "6",
        "color_yellow": "7",
        "color_green": "8",
        "color_blue": "9",
        "select_all": "ctrl+a",
        "compare": "c",
        "zoom": "z",
        "toggle_boxes": "b",
        "toggle_ui": "h",
        "clear_grid": ""
    }
}

# Contexts coexist with global commands. Local contexts are mutually exclusive.
PHOTO_SCOPES = {
    **{f"rate_{n}": "grid viewer lightbox" for n in range(6)},
    **{f"color_{name}": "grid viewer lightbox" for name in ("red", "yellow", "green", "blue")},
    **{name: "grid viewer lightbox misses burst cull inspector" for name in ("flag", "reject")},
    "unflag": "grid viewer lightbox misses burst cull",
    "compare": "grid", "clear_grid": "grid", "select_all": "grid",
    "undo": "grid viewer lightbox", "redo": "grid viewer lightbox",
    "zoom": "viewer lightbox burst", "toggle_boxes": "lightbox", "toggle_ui": "grid viewer lightbox",
}

# Each row owns an action, even if several keys invoke it.
FIXED = [
    ("global", "?", "Keyboard shortcuts for this view"),
    ("global", "ctrl+k", "Search pages and commands"),
    ("global", "ctrl+f", "Find in the active view"),
    ("global", "f1", "Open Help"),
    ("global", "control+tab", "Next tab"),
    ("global", "control+shift+tab", "Previous tab"),
    ("global", "escape", "Close the top layer"),
    ("global", "ctrl+z", "Undo in the active history"),
    ("global", "ctrl+shift+z", "Redo in the active history"),
    ("global", "backslash", "Pause or resume active filters"),
    ("desktop", "ctrl+shift+p", "Run Process"),
    ("desktop", "ctrl+,", "Settings"),
    ("desktop", "ctrl+i", "Import photos"),
    ("desktop", "ctrl+shift+i", "Import folder"),
    ("desktop", "ctrl+e", "Export selected photos"),
    ("desktop", "ctrl+shift+e", "Open in external editor"),
    ("desktop", "ctrl+alt+c", "Copy photo path"),
    ("desktop", "ctrl+r", "Reload"),
    ("desktop", "ctrl+shift+b", "Open in browser"),
    ("desktop", "ctrl+shift+j", "Jobs"),
    ("desktop", "ctrl+shift+d", "Dashboard"),
    ("desktop", "ctrl+shift+w", "Folders and history"),
    ("desktop", "ctrl+shift+l", "Logs"),
    ("grid", "arrowleft arrowright arrowup arrowdown", "Move focus"),
    ("grid", "shift+arrowleft shift+arrowright shift+arrowup shift+arrowdown", "Extend selection"),
    ("grid", "space", "Toggle selection"),
    ("grid", "escape", "Clear selection"),
    ("grid", "enter v e", "Open focused photo"),
    ("grid viewer", "i", "Inspect photo"),
    ("grid viewer lightbox cull", "f", "Fullscreen"),
    ("viewer lightbox", "g", "Return to grid"),
    ("viewer lightbox", "0", "Fit to window"),
    ("viewer lightbox", "plus =", "Zoom in"),
    ("viewer lightbox", "- _", "Zoom out"),
    ("lightbox", "i", "Photo details"),
    ("lightbox", "shift+f10 contextmenu", "Open photo menu"),
    ("viewer lightbox burst cull editor compare highlights", "arrowleft arrowright", "Previous or next photo"),
    ("burst cull", "g", "Grid"),
    ("burst cull", "c", "Compare two frames"),
    ("burst cull", "v", "Single frame"),
    ("burst cull", "e", "Align eyes"),
    ("burst", "delete backspace", "Remove from group where allowed"),
    ("burst", "ctrl+enter", "Apply staged changes"),
    ("cull", "shift+f", "Flip focus crops"),
    ("misses", "arrowleft arrowright arrowup arrowdown j k", "Move by photo or row"),
    ("misses", "shift+j shift+k shift+arrowleft shift+arrowright shift+arrowup shift+arrowdown", "Extend selection"),
    ("misses", "b", "Open focused miss in Browse"),
    ("misses", "enter", "Open focused miss in Lightbox"),
    ("misses", "escape", "Clear selection"),
    ("editor", "enter", "Commit edit or crop"),
    ("editor", "space", "Hold to pan"),
    ("editor", "[ ]", "Change brush size"),
    ("editor", "alt", "Hold to erase"),
    ("editor", "delete backspace", "Remove selected curve point"),
    ("editor", "arrowup arrowdown arrowleft arrowright", "Nudge a focused curve point, Shift for larger steps"),
]
RESERVED = {
    "ctrl+w", "ctrl+q", "ctrl+t", "ctrl+n", "ctrl+c", "ctrl+v", "ctrl+x", "ctrl+s",
    "ctrl+tab", "ctrl+shift+tab", "tab", "shift+tab", "shift+?", "alt+f4", "enter",
    *(f"ctrl+{i}" for i in range(10)), *(f"ctrl+shift+{i}" for i in range(10)),
}
HISTORY = {"undo": "ctrl+z", "redo": "ctrl+shift+z"}


def normalize(value: str) -> str:
    """Canonical serialized key. A blank string alone explicitly disables an action."""
    value = value.lower()
    if value == " " or value.endswith("+ "):
        value = value[:-1] + "space"
    if value == "+" or value.endswith("++"):
        value = value[:-1] + "plus"
    *mods, key = value.strip().split("+")
    modifiers = {"ctrl" if mod == "meta" else mod for mod in mods}
    if key in {"plus", "?"}:
        modifiers.discard("shift")
    if key == "\\":
        key = "backslash"
    order = ("ctrl", "shift", "alt")
    if not modifiers.issubset(order) or (not key and value) or (len(key) == 1 and not key.isprintable()):
        raise ValueError("Press a key with the modifiers.")
    if len(key) > 1 and not re.fullmatch(
        r"space|plus|backslash|enter|escape|tab|backspace|delete|insert|home|end|pageup|pagedown|"
        r"arrow(up|down|right|left)|f([1-9]|1[0-9]|2[0-4])|contextmenu", key
    ):
        raise ValueError("Press a key with the modifiers.")
    return "+".join([mod for mod in order if mod in modifiers] + [key])


def _fixed_conflict(scope: str, action: str, key: str) -> str | None:
    if key == HISTORY.get(action) or (action == "exit" and key == "escape"):
        return None
    if key in RESERVED or (key == "ctrl+a" and action != "select_all"):
        return "system shortcut"
    if re.search(r"(^|\+)arrow(up|down|left|right)$", key) and action not in {
        "forward", "previous", "previousBurst", "nextBurst"
    }:
        return "arrow navigation"
    for contexts, keys, label in FIXED:
        if key in keys.split() and (scope == "navigation" or scope in contexts.split()
                                    or contexts in ("global", "desktop")):
            return label
    if scope == "navigation" and "+" not in key:
        return "page navigation requires a modifier"
    return None


def conflicts(config: dict[str, dict[str, str]]) -> dict[str, str]:
    """Check the effective map per surface, including inherited queue bindings."""
    seen: dict[tuple[str, str], str] = {}
    errors: dict[str, str] = {}
    for ctx, defaults in DEFAULTS.items():
        actions = {**defaults, **config.get(ctx, {})}
        if ctx == "pipeline_rapid_review":
            for action, shared in INHERITED.items():
                actions.setdefault(action, config.get("browse", {}).get(shared, DEFAULTS["browse"][shared]))
        for action, value in actions.items():
            if action not in defaults and not (ctx == "pipeline_rapid_review" and action in INHERITED):
                continue
            if not value:
                continue
            path = f"{ctx}.{action}"
            try:
                key = normalize(value)
            except (ValueError, AttributeError):
                errors[path] = "Unsupported key"
                continue
            for scope in PHOTO_SCOPES[action].split() if ctx == "browse" else [ctx]:
                fixed = _fixed_conflict(scope, action, key)
                other = seen.get((scope, key)) or seen.get(("navigation", key))
                if fixed or other:
                    errors[path] = f"{key} conflicts with {fixed or other}"
                seen[scope, key] = path
    return errors


def browser_module() -> str:
    """Produce plain data for synchronous use, including before settings load."""
    exports = {
        "BINDINGS": DEFAULTS, "INHERITED": INHERITED, "PHOTO_SCOPES": PHOTO_SCOPES,
        "FIXED": FIXED, "RESERVED": sorted(RESERVED), "HISTORY": HISTORY,
    }
    content = "// Generated by python vireo/keyboard_shortcuts.py.\n"
    for name, value in exports.items():
        if name == "FIXED":
            content += "/** @type {[string,string,string][]} */\n"
            literal = "[\n" + "".join("  " + json.dumps(row) + ",\n" for row in FIXED) + "]"
        else:
            literal = json.dumps(value, indent=2)
        content += f"export const {name} = {literal};\n"
    return content


if __name__ == "__main__":
    (Path(__file__).parent / "static/shortcuts/commands.js").write_text(browser_module(), encoding="utf-8")
