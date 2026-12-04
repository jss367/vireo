"""Mark the boundary between bundle extraction and Python startup in the desktop log."""

import os

# Consume the flag so subprocesses spawned later do not report another launch.
if os.environ.pop("VIREO_LOG_BUNDLE_STARTUP", None) == "1":
    print("Startup: bundled Python interpreter running, loading application", flush=True)
