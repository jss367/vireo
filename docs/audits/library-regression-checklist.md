# Library regression checklist

The reference is [Vireo v0.85.0](https://github.com/jss367/vireo/tree/07c7d296b6c4eef460e00ed85bc26d9be263dd39/tests/e2e), the last release before Library became the landing page. The [test inventory](library-test-inventory.csv) lists all 456 test functions whose filenames began with `test_browse_` or `test_lightbox_`. Parameter combinations count once. Source lines refer to that release.

Use **Behavior** and **Current route** to find a workflow. **Related Library test** names the browser test for that workflow or its entry point.

The follow-up audit covered 234 cases. Filter **Prior coverage** to see the 116 missing tests and 118 partially covered cases. **Regression check** describes what the Library must now do. The other 222 rows have blank follow-up columns. A single test can exercise several outcomes, such as keeping the current photo visible while the next original loads, recovering from failure and retrying.

The historical inventory records the retired grid. Run the current Library and shared tool tests for coverage. Where the interaction changed, check the result in the current interface. For example, Library keeps offline photos in the result, checks explicit frame IDs before writes and shows an unavailable visual search with the old grid disabled. It retries a failed speculative preview when the user opens the photo. A background failure should never trigger repeated original downloads.

| Current route | What to check |
| --- | --- |
| Library | Start in the default grid or its photo viewer. Exercise the action, the state after it and the path back. |
| Shared tool | Check the handoff from Library and run the tool’s own tests for the controls inside it. |
| Changed workflow | Keep the user-visible outcome where it applies. Check the new interaction described below. |
| Retired mechanism | The old floating action bar or workspace startup code has no equivalent on the landing page. Check the corresponding user workflow in Library. |

## Review before release

Start with a test catalog that has a burst, paired files, rated photos, an offline folder and enough photos to scroll past two pages. Open the app at `/` after setup. Confirm it lands on `/library`. Confirm that old `/browse` bookmarks open the right filters and photo in Library.

- [ ] **Viewer and inspection.** Step quickly in both directions, including with a slow thumbnail and while closing. The filename, pixels, review controls and return focus must refer to the same frame. Check Fit, 1:1, fullscreen, retry, the position counter and Inspect across a page boundary. Try one unavailable original. The default viewer warms at most two nearby small previews. Inspect uses the shared viewer’s separate memory budget and eye tracking.
- [ ] **Keyboard and selection.** Click a photo to select it. Check a range and double-click a checked photo to open it. Confirm the group stays checked. Remove one photo with its checkbox, Space or a modifier click. Clear the selection with Escape, empty grid space and Clear selection. Confirm no edit targets remain. Right-click inside and outside a selection, compare, rate, label, undo and redo. Confirm that a shortcut in either viewer targets only its visible photo. Typing into search must leave review marks alone.
- [ ] **Grid and stacks.** Scroll, change thumbnail size, resize the sidebar and reverse the sort. Verify the visible photo and checked IDs. Expand a stack, check individual members, collapse during a slow read and try again. Verify the partial checkbox and that checking the cover includes all matching frames. The Library uses explicit frame controls in place of double-click timers.
- [ ] **Search and navigation.** Combine folder, keyword, predicted species, format and rating filters. Clear, pause and restore a search. Check a saved view, a photo link, an empty result and a drive reconnect. Offline photos stay in the library. Folder health and import activity refresh the grid separately from user navigation.
- [ ] **Photo information and editing.** Compare the preview histogram before and after an upgrade. Read the reviewer note, reflag, inspect subjects, correct a species and save a crop. Return to the same photo. Copy saved edits from the clicked frame and paste only to the checked frames. Check a group with different species and places. In the grid Inspector, verify keyword counts, fill only missing locations, undo the edit, resize the panel and reopen it. Use Details for the advanced metadata tools.
- [ ] **Batch and cross-page actions.** Compare, rank, review a burst, show the selection on the map and inspect export settings. Check the count before preparing originals, creating a fixed collection or confirming a deletion. Cancel deletion and return to the checked grid. Check Library tools for video management, storage and pending transfers.

These boxes are a repeatable hands-on release check. Browser tests use isolated catalogs and simulated slow or missing files. They cannot establish real drive latency, desktop menu behavior or the visual feel of stepping through a large RAW shoot.

## Keeping coverage useful

When changing a shared tool, run its tests and follow the route from Library. Add a case to [the default-route tests](../../tests/e2e/test_library_recovery.py) for a new regression, including failure and recovery when relevant. [Grid and viewer tests](../../tests/e2e/test_library_continuity.py) check which photos actually received an edit, what was visible during a slow load and where the grid settled. Point the corresponding inventory entry to the test that checks the outcome. The pull request browser job exercises these journeys in Chromium and WebKit.

The [inventory test](../../vireo/tests/test_library_test_inventory.py) checks that every follow-up points to an active test in the shared [browser checks](../../scripts/browser_smoke.sh). When renaming a test, update the reference and keep it in the shared checks for both browsers. When behavior changes, update the outcome and its assertion together.

Use the commands below from the repository root. Run one group at a time.

```sh
python -m pytest -o addopts='' -q -n 4 tests/e2e/test_library_*.py --browser chromium --browser webkit
python -m pytest -o addopts='' -q -n 4 tests/e2e/test_browse_*.py tests/e2e/test_lightbox_*.py
npm run check:frontend
```

For a source comparison, use the immutable release above. Read each original file in filename order and each test in source order. Preserve the original test name and location when replacing a related test. The inventory check verifies unique historical entries and that each related Library test still exists.
