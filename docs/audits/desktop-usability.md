# Vireo desktop usability audit

December 24, 2026 · macOS · [Native picker fix](https://github.com/jss367/vireo/pull/2992)

The starting report was a click on **Export Photo → Browse** that produced no
visible response. The dialog plugin rejected the request before opening a
window. The shared bridge now passes the plugin's required `options` object.
This audit exercised the corrected bridge and looked for other controls that
could appear to do nothing.

## What we exercised

The Mac run used a debug build with its own application identifier, a loopback
server, a disposable catalog and generated JPEGs. Native checks used the
application's own menus and macOS open panels. Browser tests used the real
page code and a temporary test server. For dialog errors the tests rejected
the native call at the bridge boundary.

| Workflow | Observable result |
| --- | --- |
| Editor export on Mac | Cancel kept the existing destination. Creating and selecting a new folder in the Mac sheet filled the field. Export wrote a decodable 600 × 400 JPEG there. View job details opened the matching successful job. |
| File and Tools menus on Mac | Import Folder opened the copy workflow. Add Folders in Place opened the in-place workflow. Both allowed multiple directories. Lightroom Browse opened a single-file sheet. |
| Import on Mac | A preview found the generated photo. Add in place indexed it in its original location. A separate copy import produced an archive file byte-for-byte equal to its source. |
| View and Help menus on Mac | All 27 page destinations opened. Possible Misses and Storage were rechecked individually after slower loads. Keyboard Shortcuts, Vireo Help and System Health opened. |
| Photo navigation on Mac | Next and Previous changed the displayed filename and photo ID. Returning to the grid and moving forward targeted the expected photo for a four-star rating. |
| Library, editor and review in WebKit and Chromium | Checked selection, comparison, crop and return, sorting, rating, prediction targets, export scope, dialog blocking and recovery from failed requests. |
| Storage and offline files in WebKit and Chromium | Chose a folder from both Work Locally entry points, verified the copied file and exercised sync back. Saved an offline original and its sidecar before removing the disposable catalog entry. |

Opening a page establishes reachability only. The audit did not exercise every
combination of controls, a signed release installer, native Windows or Linux
dialogs, a physical card or network outage, or publication to an external
service. Removal tests used disposable files.

## Defects and regression checks

| Symptom | Cause and fix | Repeatable check |
| --- | --- | --- |
| Start import could require a second click after typing an archive path. | The destination change handler rewrote the button's text between mouse down and mouse up. WebKit dropped the click. Keep the text node when the label is unchanged. | Fill the destination last and click once. Verify the copy request. |
| Identify → Previous Photo and Next Photo were silent in Library and the editor. | Only Classic Browse and the shared lightbox handled the menu. Library now uses its grid and viewer navigation. The editor uses its existing guard for unsaved work. | Check the focused card, viewer ID and editor position. Open another dialog and confirm the photo stays put. |
| Add folder and Work Locally showed an ineffective Browse button outside the shell. | The bridge function exists in a browser but cannot display a system panel. Directory inputs now share the in-page folder browser. | Select a subfolder, confirm the destination and check the local copy. Escape must leave the parent dialog open. |
| A rejected system dialog could leave a user with no next step. | Recover in the folder browser for import, card cleanup, library folders, local copies and settings. Lightroom offers path entry and retry. Save a Copy offers a manual path and preserves the original. | Reject the dialog request and complete the action. Check cancellation separately so it never opens a second picker. |
| Folder shortcuts could stay on Loading after a failed listing. | Pictures and Volumes now show a failure and allow another choice. | Fail the initial Pictures lookup, then open Home and verify selection is enabled. |

## Before a desktop release

The pull request workflow runs the desktop control tests in WebKit on macOS
and Chromium on Windows and Linux. The checks include native request shape,
selection, cancellation, rejection, first-click import and photo navigation.
The WebKit test helpers resolve module URLs against the page origin so they
can also observe pages reached by shortcuts.

On the packaged application, use a disposable catalog and a folder containing
two distinguishable JPEGs. Repeat these checks with the actual system dialogs.

1. Open Import Folder from File. Cancel once. Reopen, choose the source,
   type a new archive path and click Start import once. Verify the copied
   bytes, the catalog entries and the job receipt.
2. Open the first photo. Use Next, Previous and a rating command. Verify the
   filename and rating after reopening the catalog.
3. In Export Photo, click Browse, cancel and check the old value. Choose a
   different folder with spaces in its name. Export, open the completed job
   and inspect the output in that exact folder.
4. Open Lightroom import and check that Browse offers a file chooser. Cancel
   without changing the path. Repeat folder selection in Add folder and Work
   Locally at the minimum 800 × 600 desktop window size.
