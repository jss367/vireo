# Organize a photo archive

Open **Organize → Archive** to see what would happen if you changed the folder structure of your originals. Existing links to `/move` still open Quick Move. You can keep your current layout indefinitely.

## Compare layouts

1. Start with one shoot. Choose folders, a collection without visual search, a selection from Photo Move, your workspace, or the entire catalog. Folder selections include cataloged descendants in this workspace. Overlapping selections count once. **Entire catalog** also includes other workspaces.
2. Choose a parent folder on a local or mounted drive. For an existing archive, you can select the current parent. Choose **Year / Date** and click **Analyze archive**. Vireo saves a review in the catalog and leaves your files alone.
3. Analyze a second layout with the same selection. Use **Compare with another saved plan** to see both sets of totals and each photo’s proposed path in the other plan. Expand **Destination folders** to inspect a branch. Review saved plans from the workspace where you created them.
4. Check the status filter for conflicts, missing files and uncertain metadata. Expand a photo’s companion list to see the other paths that would change. Search and filters only change the display. To leave specific photos out, check **Exclude** and review the smaller plan.
5. Back up your originals and catalog. Check available space, affected workspaces and the final count before confirming. Confirmation applies to **all ready photos in the current plan**, including any hidden by filters.

For a photo taken in Brazil on March 1, 2026, the layout `%Y/%Y-%m-%d` gives `2026/2026-03-01`. The layout `{country}/%Y/%Y-%m-%d` gives `Brazil/2026/2026-03-01` if the location hierarchy identifies Brazil at the selected level.

Geographic layouts read Vireo’s location keywords. Choose whether the hierarchy starts with a country or a continent followed by a country. Check the paths if you use a mix of regions, countries and sites. Vireo does no coordinate lookup. Custom layouts can also use `{place}` for the selected location and `{type}` for the original’s file extension.

## What moves together

Vireo checks the original, its cataloged RAW/JPEG pair, matching XMP and Adobe Camera Raw sidecars, and supported matching developed images in the local or configured output directory. Vireo holds ambiguous groups, missing originals and occupied paths for review. It leaves both copies of a byte-identical original in place. Numbered names for collisions and modification dates for missing capture dates are opt-in. Unrelated files and empty directories stay where they are.

Vireo rechecks the approved paths, copies and compares the files byte for byte, then updates its catalog and records a receipt before removing the verified originals. Other workspaces keep access to their photos. Lightroom and other external catalogs may need to reconnect to moved files.

## Recover an interrupted move

Use **Jobs** to pause or cancel a running job. Reopen its saved plan to check progress. After an interruption, inspect any files left at both paths. **Review remaining moves** creates a fresh review of pending groups. A collision or changed file can prevent a retry.

**Preview reverse move** checks completed groups against the receipt. The original directories must still be available, the old filenames must be free and the moved files must be unchanged. Confirm the new plan to return eligible files. Archive moves have their own receipts and are outside the general Undo history.
