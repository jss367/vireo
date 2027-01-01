"""Drive one packaged Vireo process through macOS Accessibility."""

import subprocess
import time
from pathlib import Path

import AppKit
import ApplicationServices as ax
import Quartz


class MissingControl(TimeoutError):
    """Accessibility never listed something the page should show."""


def preflight():
    session = Quartz.CGSessionCopyCurrentDictionary()
    if not session or session.get("CGSSessionScreenIsLocked"):
        raise RuntimeError("Unlock the test desktop before running the macOS UI checks")
    if not ax.AXIsProcessTrusted():
        raise RuntimeError(
            "Accessibility permission required. Allow the test runner in System Settings → "
            "Privacy & Security → Accessibility, then restart it in a logged-in desktop session."
        )


def attr(element, name):
    if element is None:
        return None
    error, value = ax.AXUIElementCopyAttributeValue(element, "AX" + name, None)
    return value if not error else None


def matches_path(element, path):
    # AppKit can return either /tmp or /private/tmp for the same selection.
    value = attr(element, "Value")
    return isinstance(value, str) and value.startswith("/") and Path(value).resolve() == path.resolve()


def descendants(element, depth=40):
    if element is None or depth < 0:
        return
    yield element
    for child in attr(element, "Children") or []:
        yield from descendants(child, depth - 1)


def check(error, action):
    if error:
        raise RuntimeError(f"Accessibility failed to {action} (AX error {error})")


def press(element):
    check(ax.AXUIElementPerformAction(element, "AXPress"), "press control")


class Desktop:
    def __init__(self, process):
        self.process = process
        self.app = ax.AXUIElementCreateApplication(process.pid)
        ax.AXUIElementSetMessagingTimeout(self.app, 2)

    def wait(self, description, probe, timeout=15):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if self.process.poll() is not None:
                raise RuntimeError(f"Vireo exited while waiting for {description} (code {self.process.returncode})")
            if result := probe():
                return result
            time.sleep(0.15)
        raise TimeoutError(f"Timed out waiting for {description}")

    def find(self, description, probe, timeout=15):
        """Wait for something the page shows, so that on_page() may reload it."""
        try:
            return self.wait(description, probe, timeout)
        except TimeoutError as missing:
            raise MissingControl(str(missing)) from missing

    def window(self):
        return next((w for w in attr(self.app, "Windows") or [] if attr(w, "Subrole") == "AXStandardWindow"), None)

    def find_id(self, name):
        # A focused field in a WebKit modal can be visible via AXFocusedUIElement
        # while the old AXChildren tree is still cached.
        focused = attr(self.app, "FocusedUIElement")
        for _ in range(5):
            if focused is None or attr(focused, "Role") in ("AXWebArea", "AXWindow"):
                break
            if attr(focused, "DOMIdentifier") == name:
                return focused
            focused = attr(focused, "Parent")
        return next((e for e in descendants(self.window()) if attr(e, "DOMIdentifier") == name), None)

    def control(self, name, timeout=15):
        def ready():
            item = self.find_id(name)
            return item if attr(item, "Enabled") else None

        return self.find(f"#{name}", ready, timeout)

    def named(self, name, role="AXButton", within="viewDialog"):
        def lookup():
            root = self.find_id(within) if isinstance(within, str) else within or self.window()
            for item in descendants(root):
                if (
                    attr(item, "Role") == role
                    and name in (attr(item, "Title"), attr(item, "Description"))
                    and attr(item, "Enabled")
                ):
                    return item

        description = f"{name!r} in #{within}" if isinstance(within, str) else repr(name)
        return self.find(description, lookup)

    def fill(self, field, text):
        check(ax.AXUIElementSetAttributeValue(field, "AXFocused", True), "focus field")
        self.wait("field focus", lambda: attr(field, "Focused"))
        check(ax.AXUIElementSetAttributeValue(field, "AXValue", text), "enter path")
        self.wait("path in field", lambda: attr(field, "Value") == text)

    def activate(self):
        if not attr(self.app, "Frontmost"):
            running = AppKit.NSRunningApplication.runningApplicationWithProcessIdentifier_(self.process.pid)
            if running is None:
                raise RuntimeError("Vireo quit before activation")
            running.activateWithOptions_(AppKit.NSApplicationActivateIgnoringOtherApps)
            self.wait("test application to have focus", lambda: attr(self.app, "Frontmost"))

    def shortcut(self, code, target=None):
        """Send a physical key only to the test application's webview."""
        self.activate()
        if target is not None:
            check(ax.AXUIElementSetAttributeValue(target, "AXFocused", True), "focus control")
            self.wait("keyboard focus", lambda: attr(target, "Focused"))
        source = Quartz.CGEventSourceCreate(Quartz.kCGEventSourceStateHIDSystemState)
        for down in (True, False):
            event = Quartz.CGEventCreateKeyboardEvent(source, code, down)
            Quartz.CGEventSetFlags(event, 0)
            Quartz.CGEventPostToPid(self.process.pid, event)

    def menu(self, name, bar="View"):
        self.activate()

        def lookup():
            for top in attr(attr(self.app, "MenuBar"), "Children") or []:
                if attr(top, "Title") == bar:
                    for item in descendants(top, 2):
                        if attr(item, "Role") == "AXMenuItem" and attr(item, "Title") == name and attr(item, "Enabled"):
                            return item

        press(self.wait(f"{bar} → {name}", lookup))
        # WebKit exposes the new controls before the page modules have
        # attached their click handlers. Wait out the menu transition and
        # require the web area to finish loading before the first action.
        time.sleep(0.5)
        self.wait("page load after " + name, self.page_loaded)

    def page_loaded(self):
        web = next((e for e in descendants(self.window(), 6) if attr(e, "Role") == "AXWebArea"), None)
        return web is not None and attr(web, "Loaded") and not attr(web, "Busy")

    def on_page(self, name, steps, bar="View", attempts=3):
        """Open a page from the menu and run steps that are safe to repeat there.

        WebKit sometimes stops listing part of a page to Accessibility after
        the page changes, although it is on screen and works. Nothing done on
        that page brings it back; a new load does.
        """
        for attempt in range(1, attempts + 1):
            self.menu(name, bar)
            try:
                return steps()
            except MissingControl as missing:
                if attempt == attempts:
                    raise
                print(f"  {missing}. Opening {name} again")

    def show_menu(self, item):
        check(ax.AXUIElementPerformAction(item, "AXShowMenu"), "open context menu")

    def expand(self, name):
        summary = self.named(name, "AXDisclosureTriangle", None)
        if not attr(summary, "Expanded"):
            # WebKit summaries expose keyboard focus but no AXPress action.
            self.shortcut(49, summary)  # Space
            self.wait(f"{name} to expand", lambda: attr(summary, "Expanded"))

    def text(self, value, within=None):
        def lookup():
            root = self.find_id(within) if within else self.window()
            return next(
                (e for e in descendants(root) if attr(e, "Role") == "AXStaticText" and attr(e, "Value") == value), None
            )

        return self.find(repr(value), lookup)

    def click(self, name, role="AXButton", within=None):
        press(self.named(name, role, within))

    def value(self, field, expected):
        self.wait(
            f"{attr(field, 'DOMIdentifier') or attr(field, 'Title')} to be {expected!r}",
            lambda: attr(field, "Value") == expected,
        )

    def selected_path(self, field, path):
        self.wait(
            f"the chosen path in {attr(field, 'DOMIdentifier') or attr(field, 'Title')}",
            lambda: matches_path(field, path),
        )

    def key(self, character, code):
        # Target the launched PID, never the system-wide focused window.
        for down in (True, False):
            check(ax.AXUIElementPostKeyboardEvent(self.app, ord(character), code, down), "send key")

    def sheet(self):
        return next(
            (
                s
                for s in attr(self.window(), "Children") or []
                if attr(s, "Role") == "AXSheet" and attr(s, "Identifier") == "open-panel"
            ),
            None,
        )

    def browse(self, within, folder=None):
        self.pick(self.named("Browse…", within=within), folder, f"Browse in #{within}")

    def pick(self, control, path, label):
        """Exercise a specific picker. None means open it and cancel."""
        print(f"  {label} — {'select' if path else 'cancel'}")
        self.activate()
        press(control)
        sheet = self.wait(f"native macOS Open panel after {label}", self.sheet)

        # All the native controls we need are near the top. Don't enumerate
        # files or sidebar entries, which might include personal folders.
        def native(identifier):
            return next((item for item in descendants(sheet, 2) if attr(item, "Identifier") == identifier), None)

        # AppKit exposes the sheet before its opening animation finishes
        # and drops keystrokes sent during the transition.
        self.wait("Open panel controls", lambda: attr(native("CancelButton"), "Enabled"))
        time.sleep(0.5)
        button = "CancelButton"
        if path is not None:
            folder = path if path.is_dir() else path.parent
            self.activate()
            self.key("/", 44)  # Go to Folder
            self.wait("Go to Folder sheet", lambda: native("GoToWindow"))

            def path_field():
                field = attr(self.app, "FocusedUIElement")
                return field if attr(field, "Identifier") == "PathTextField" else None

            field = self.wait("Go to Folder path", path_field)
            self.fill(field, str(path) + ("/" if path.is_dir() else ""))
            time.sleep(0.4)  # Allow Go to Folder to resolve the path.
            self.key("\r", 36)
            self.wait(
                "selected folder in Open panel",
                lambda: (
                    (self.window() and not self.sheet())
                    or (not native("GoToWindow") and attr(native("where popup"), "Value") == folder.name)
                ),
            )
            time.sleep(0.4)  # Close Go to Folder before confirming the parent sheet.
            # Some versions accept the path directly on Return. The caller
            # still checks the selected path in Vireo or the resulting file.
            if self.window() and not self.sheet():
                return
            button = "OKButton"
        self.wait(button, lambda: attr(native(button), "Enabled"))
        press(native(button))
        self.wait("Open panel to close", lambda: self.window() and not self.sheet())
        time.sleep(0.4)

    def quit(self):
        running = AppKit.NSRunningApplication.runningApplicationWithProcessIdentifier_(self.process.pid)
        if running is None or not running.terminate():
            raise RuntimeError("Vireo did not accept Quit")
        if self.process.wait(timeout=20) != 0:
            raise RuntimeError(f"Vireo exited with code {self.process.returncode}")

    def diagnostics(self, directory):
        # Never capture the desktop, other instances, or the contents of an
        # open file chooser. AX identifiers work without Screen Recording.
        window = self.window()
        web = next((e for e in descendants(window, 6) if attr(e, "Role") == "AXWebArea"), None)
        identifiers = [name for e in descendants(web) if (name := attr(e, "DOMIdentifier"))]
        (directory / "controls.txt").write_text(f"Open panel: {bool(self.sheet())}\n" + "\n".join(identifiers))
        if web is None or self.sheet() or not Quartz.CGPreflightScreenCaptureAccess():
            return
        for info in Quartz.CGWindowListCopyWindowInfo(Quartz.kCGWindowListOptionOnScreenOnly, 0):
            if info["kCGWindowOwnerPID"] == self.process.pid and info["kCGWindowLayer"] == 0:
                subprocess.run(
                    ["screencapture", "-x", "-o", "-l", str(info["kCGWindowNumber"]), directory / "window.png"],
                    timeout=5,
                    check=False,
                )
                break
