# Sync panel JavaScript

`vireo/templates/_sync_panel.html` is a partial: the pending-XMP-changes
notice and the Review Changes dialog, included by the Library, Browse, Review,
Location Review, Pipeline Review and System Health. The notice is declared in the partial and moved
into the navbar's notifications panel (`navbar-standing-notices.js`), where
the bell counts it. It loads classic scripts from
`vireo/static/sync-panel/` by responsibility, deferred, with `boot.js` last.
The partial sits before each including page's own scripts, so the functions
those pages call (`checkPendingSync`, `runSync`) exist by the time they run.
Browser tests read and set the panel's globals (`_syncModalOpen`,
`_syncPreviewData`, ...) and call `openSyncPreview` directly.

| File | Responsibility |
| --- | --- |
| `state.js` | Shared state: the preview and its load (token, abort controller, timers, display limit, completeness), the change-type filters, the dialog and lightbox-panel state, and the running sync job |
| `status.js` | The pending-changes notice: its text, the running job, and polling `/api/sync/status` (`checkPendingSync`) |
| `run.js` | `runSync`, `_syncShowSyncResult`, which reports what actually reached the sidecars, and `_syncToastResult`, which says the same in a toast |
| `preview-load.js` | The dialog's thumbnail size, progress line and action buttons, and the progressive load of `/api/sync/preview` (restarted once when a sync starts or the queue changes) |
| `preview-render.js` | Change-type labels and styles, grouping changes, and rendering the filters, summary, groups and photos |
| `preview-actions.js` | Closing the dialog, Sync to XMP for the checked types, discards, and the type filters |
| `lightbox-panel.js` | The pending-changes panel beside the lightbox and its per-photo discards |
| `boot.js` | Registers the `runSync` page hook (the native menu's Sync Metadata; was `sync-panel-page-hooks.js`), binds the controls that used to carry inline handlers, the dialog's thumbnail clicks and the lightbox listeners |

Markup rendered by `preview-render.js` still carries inline handlers that
call these globals.

## Choosing photos to sync

In Review Changes, choose a saved import or a single folder to limit the
preview. A saved import uses the current members of its saved photo list.
The folder selection includes only photos directly in that folder. Checking
change types further narrows the writes. Discard in selection removes all
pending changes within that selection, including unchecked types.

Every page uses the same scope. The job checks the selected change IDs and
revision at submission and again when it claims the changes. A moved photo,
a changed selection, or a replaced change blocks a stale request. Empty
selections stay empty. Closing and reopening starts a library-wide review.

## Guards

- A sync that ends without counts is reported as a failure or a cancellation,
  never as "Wrote 0"; a cancelled run that already saw failures reports them.
- `_syncPreviewComplete`, not `_syncPreviewLoading`, enables Sync and
  Discard, so a partial load never offers actions on a truncated queue.
- `_syncPreviewLoadToken` and the abort controller drop responses from a
  superseded load.

The desktop Write XMP Metadata command uses `runVisibleSync()` while
Review Changes is open. It waits for a complete preview and requires
checked change IDs. Outside Review Changes, the command asks for
confirmation before syncing the whole library.
