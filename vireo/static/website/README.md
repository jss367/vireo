# Website page JavaScript

The Website page at `/website` loads the shared folder browser and
`boot.js`. The entry module binds `data-site-on` controls and starts the
first publishing estimate. `publish.js` builds the request and follows the
job. `measure.js` starts a measuring run for species whose photo was picked
without measurements. `site-export.js` handles the separate full-resolution
export dialog.

- `refreshPublishPreflight()` owns `state.publishPreflightSequence`. Any settings
  change increments it and invalidates earlier responses, and a new preflight
  cancels the one still running. `state.publishPreflightReady` keeps
  Publish disabled until the current preflight succeeds.
- `state.publishJob` is the job the page started and follows to the end.
  Progress and completion callbacks ignore a stream whose job is no longer
  `state.publishJob`, Publish refuses to start a second job while it is not
  `done`, and Open website / Show folder act only on a finished one (the server
  opens the job's own `index_file`, never a path from the page).
- The native folder pickers compare `publishFolderBrowser().sequence` before and
  after `pickDirectory()`, and reopen the in-page browser without a fresh
  browse when it moved.
- `state.siteExportStarting` blocks a second start and keeps the dialog open while
  the job request is in flight.
