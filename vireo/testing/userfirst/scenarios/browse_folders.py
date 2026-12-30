"""Regression scenario for #597: orphan folders stay visible in Library.

A folder whose ``parent_id`` points at an unlinked (or ``status != 'ok'``)
parent used to disappear from the browse sidebar tree — the renderer groups
by ``parent_id`` and only descends from the ``'root'`` bucket, so any folder
whose parent wasn't in the returned set was stranded. ``folders.tree``
now rewrites ``parent_id`` to the nearest visible ancestor (or NULL).

This scenario uses ``orphan_folder_seed``: one folder (``2024``) is linked to
the workspace but its DB-level parent (``archive``) is unlinked. The child
must still appear in the browse sidebar.
"""


def run(session):
    session.goto("/library")
    session.page.wait_for_selector(".lv-card[data-photo]")
    session.page.locator("#viewAxes summary", has_text="Folders").click()
    rows = session.page.locator("#viewAxes details:has(> summary:text-is('Folders')) .lv-grow[data-row]")
    rows.first.wait_for()
    session.screenshot("browse-folder-tree")
    tree = rows.evaluate_all("rows => rows.map(r => ({id:r.dataset.row,name:r.textContent.trim()}))")

    # Compact folder rows include the path prefix even when the parent has no row.
    names = [t["name"].rsplit("/", 1)[-1] for t in tree]
    session.assert_that(
        "2024" in names,
        f"expected orphan-parent folder '2024' to appear in sidebar; got {names!r}",
    )
    session.assert_that(
        "inbox" in names,
        f"expected control folder 'inbox' in sidebar; got {names!r}",
    )
    # The unlinked parent must not leak into the sidebar.
    session.assert_that(
        "archive" not in names,
        f"unlinked parent 'archive' should not appear in sidebar; got {names!r}",
    )

    # Clicking the orphan folder should filter the grid to its one photo.
    if "2024" not in names:
        return

    rows.filter(has_text="2024").first.click()
    session.page.wait_for_function("document.querySelectorAll('.lv-card').length === 1")
    session.screenshot("browse-folder-filtered")

    filtered_filenames = session.eval(
        """(() => Array.from(document.querySelectorAll('.lv-card[data-photo]'))
            .map(c => c.dataset.filename || ''))()"""
    )
    session.assert_that(
        any("archive2024" in f for f in filtered_filenames),
        f"expected orphan folder's photo to appear when filtered; got {filtered_filenames!r}",
    )
    # The control folder's photo must be filtered out — otherwise the click
    # was a no-op and the regression guard would miss the failure mode.
    session.assert_that(
        not any("inbox_" in f for f in filtered_filenames),
        f"expected control folder's photo to be excluded when filtering by orphan; got {filtered_filenames!r}",
    )
    session.assert_that(
        len(filtered_filenames) == 1,
        f"expected exactly one photo after filtering by orphan folder; got {filtered_filenames!r}",
    )
