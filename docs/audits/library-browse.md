# Browse behavior after the Library update

The comparison uses the default Browse page in v0.85.0 and the Library page that replaced it at startup in v0.86.0. The code reviewed through v0.87.0 still offered the original page at `/browse`. Its existing search tests could pass while the default page at `/library` failed.

The new page previously turned the entire search box into one literal metadata condition. The spaces in `swallow tailed humm` made that phrase miss *Swallow-tailed Hummingbird*. The regression test starts at the application entry point after setup, chooses Brazil, searches, saves the result and reopens the view. The fixture includes a matching bird outside Brazil and a different photo in Brazil.

## Workflow checks

| Workflow | Behavior after the changes | Where to check |
| --- | --- | --- |
| Find photos | Live typing, Find, quoted phrases, Boolean expressions, syntax errors and keyword-only mode use the shared Browse filter bar. | Library search box |
| Combine filters | Quick filters, nested conditions, Pause and Clear keep the view’s other constraints. Value counts include offline members and respect the same visibility rules as the grid. | Filters and the sidebar |
| Reopen a search | Search text and scope survive saving, reloading and Back. Old literal conditions have an explicit option to retry as separate words. | Saved views |
| Arrange results | Thumbnail and card preferences, configured burst intervals and cover-first selection order apply in the grid. Visual matches retain their relevance order through paging and selection. | Thumbnail slider, grouping, sorting and Stacks |
| Review a selection | Comparison, color labels, undo, ranking and burst review are accessible from the grid. Export Selected requires checked photos. | Keyboard, Actions and the context menu |
| Inspect and edit in the grid | The resizable Inspector shows the current view, one checked photo or the full selection. Review marks, partial keywords and missing locations can be edited without leaving the grid. | Inspector, selection counts and Undo |
| Open additional tools | Details opens the existing full Browse tools with the active scope or checked photos. The server rechecks membership. Incomplete or offline selections cannot launch a partial batch action. | Details, keyword dialog and Back |
| Keep the current photo visible | Loading an earlier batch preserves the focused card if it is onscreen. Scrolling away keeps the reader’s new position. | Reverse the order in a long grid |

## Scope and limits

This audit covers the photo workflows affected by the change in default page. Library retains its cross-folder navigation, saved views, snapshots and checked selections. Click a photo to select it and double-click to open the viewer. The detailed grid still offers advanced metadata tools, editing dialogs and the calendar. The independent **Classic Browse** entry still opens its own browsing state.

The automated checks use isolated catalogs and Chromium. They cover the default entry point, the Library grid, the original Browse page and the transfer between them. They do not certify every native menu, model, storage device or platform. Ranking and burst review use the existing destination pages. The audit does not evaluate their scoring algorithms.

The [Library regression checklist](library-regression-checklist.md) extends this review to all 456 historical browser tests, including the controls now available through Inspect.

The main regression cases live in [Library browser tests](../../tests/e2e/test_library_browse_parity.py) and [Library query tests](../../vireo/tests/test_library_views.py). Run them alongside the existing Library navigation, interaction, scroll, photo action and saved view tests when changing the default Browse experience.
