# Windows 11 Support

Vireo supports 64-bit Windows 11. The Windows build runs the
same local application and machine-learning models as the macOS and Linux builds.
CPU inference is the guaranteed configuration; CUDA and DirectML are not part
of the support commitment yet.

## Included components

- The installer includes the 64-bit ExifTool distribution used for photo
  dates, GPS, camera data, and metadata repair.
- The installer checks for and can bootstrap the Microsoft Edge WebView2
  runtime used by the desktop interface.
- Windows code signing is optional in the release pipeline. Unsigned
  installers can show an "unknown publisher" warning during installation.
- Vireo enables long-path awareness. Windows must also have **Enable Win32
  long paths** turned on for deeply nested libraries; Settings reports when
  that system policy is disabled.
- Uninstalling Vireo removes the application but preserves its data. Fresh
  installations use `%LOCALAPPDATA%\Vireo` (caches under `Cache`); existing
  installations keep `.vireo` under the home directory. See the
  [uninstall guide](uninstalling.md) for backup and cleanup locations. XMP files and photos are never application-owned and are not
  removed.

## Optional integrations

Vireo detects standard Windows installation locations and also accepts an
explicit executable path under Settings → Paths.

- Darktable and `darktable-cli` are required only for Darktable development.
- Adobe DNG Converter is required only for developing Nikon High Efficiency
  NEFs in Darktable. Vireo's desktop builds [decode these files
  natively](nikon-high-efficiency.md) for the built-in editor.
- Lightroom Classic is required only for Lightroom catalog workflows.
- Remote import, archive, and move require both the Windows OpenSSH Client
  optional feature and a user-installed GNU rsync. Vireo tests both programs
  before enabling a transfer and preserves originals after any failed or
  unverified transfer.

## Supported storage

Supported storage includes local NTFS libraries, removable exFAT media, and
mounted Server Message Block (SMB) shares through drive-letter or Universal
Naming Convention (UNC) paths. Windows symlinks are processed when
the current account has permission, but enabling Developer Mode is not a
requirement. A disconnected drive, locked file, read-only destination, or
failed verification must produce an error and leave the original untouched.

## Reporting a Windows problem

Choose Help → Report an Issue to review a draft and open it on GitHub.
Posted issues are public. If you need more detail, choose Download diagnostics
to save the Windows build, architecture, WebView2 version, inference provider,
dependency readiness, filesystem type and recent logs locally. Check for private
information before sharing excerpts.

## Release certification

Windows validation includes automated Python, browser, Rust, sidecar,
installer, restart, and uninstall-preservation checks. Signed builds also
verify Authenticode signatures. Before publishing, certify the release on a
clean 64-bit Windows 11 virtual machine and a physical Windows 11 machine with
local and removable or network storage.

The manual journey covers fresh install, JPEG and supported RAW imports, model
download, CPU classification, process/review/cull/browse/edit/export,
duplicates, map, iNaturalist, Lightroom import, Darktable, DNG conversion,
local and remote moves, publishing, update from the previous release, and
uninstall. Do not publish with a confirmed Windows startup, updater, data-loss,
or core-workflow blocker.
