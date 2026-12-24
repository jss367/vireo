"""Drive one packaged Vireo process through macOS Accessibility."""

import subprocess
import time

import AppKit
import ApplicationServices as ax
import Quartz


def preflight():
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

    def window(self):
        return next((w for w in attr(self.app, "Windows") or [] if attr(w, "Subrole") == "AXStandardWindow"), None)

    def find_id(self, name):
        return next((e for e in descendants(self.window()) if attr(e, "DOMIdentifier") == name), None)

    def control(self, name, timeout=15):
        def ready():
            item = self.find_id(name)
            return item if attr(item, "Enabled") else None

        return self.wait(f"#{name}", ready, timeout)

    def named(self, name, role="AXButton", within="viewDialog"):
        def lookup():
            root = self.find_id(within) if within else self.window()
            for item in descendants(root):
                if (
                    attr(item, "Role") == role
                    and name in (attr(item, "Title"), attr(item, "Description"))
                    and attr(item, "Enabled")
                ):
                    return item

        return self.wait(f"{name!r} in #{within}" if within else repr(name), lookup)

    def fill(self, field, text):
        check(ax.AXUIElementSetAttributeValue(field, "AXFocused", True), "focus field")
        self.wait("field focus", lambda: attr(field, "Focused"))
        check(ax.AXUIElementSetAttributeValue(field, "AXValue", text), "enter path")
        self.wait("path in field", lambda: attr(field, "Value") == text)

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
        press(self.named("Browse…", within=within))
        sheet = self.wait(f"native macOS Open panel after Browse in #{within}", self.sheet)

        # All the native controls we need are near the top. Don't enumerate
        # files or sidebar entries, which might include personal folders.
        def native(identifier):
            return next((item for item in descendants(sheet, 2) if attr(item, "Identifier") == identifier), None)

        # AppKit exposes the sheet before its opening animation finishes
        # and drops keystrokes sent during the transition.
        self.wait("Open panel controls", lambda: attr(native("CancelButton"), "Enabled"))
        time.sleep(0.5)
        button = "CancelButton"
        if folder is not None:
            self.key("/", 44)  # Go to Folder
            self.wait("Go to Folder sheet", lambda: native("GoToWindow"))

            def path_field():
                field = attr(self.app, "FocusedUIElement")
                return field if attr(field, "Identifier") == "PathTextField" else None

            field = self.wait("Go to Folder path", path_field)
            self.fill(field, str(folder) + "/")
            time.sleep(0.4)  # Allow Go to Folder to resolve the path.
            self.key("\r", 36)
            self.wait(
                "selected folder in Open panel",
                lambda: not native("GoToWindow") and attr(native("where popup"), "Value") == folder.name,
            )
            time.sleep(0.4)  # Close Go to Folder before confirming the parent sheet.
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
