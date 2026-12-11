// Compile-only contracts for the Map page's ES modules. Invalid calls must
// remain errors under the page's strict configuration; an unused expect-error
// directive fails the check.
import { describeUnplottableFocus, showUnplottableFocusNotice } from '../../vireo/static/map/focus.js';
import { state } from '../../vireo/static/map/state.js';
import { mapStatusHtml } from '../../vireo/static/map/status.js';

export function verifyMapContracts() {
  mapStatusHtml({
    photos: [], total_without_coordinates: 0, total_photos: 0, total_geolocated: 0,
    truncated: false, total_filtered: 0, render_limit: 0,
  });
  describeUnplottableFocus({reason: 'not_found'}).actions.length;
  state.selectionIds = [1];

  // @ts-expect-error map status requires coverage counters and photo rows
  mapStatusHtml({photos: []});
  // @ts-expect-error Location keywords carry numeric ids.
  describeUnplottableFocus({location_keywords: [{id: '7', name: 'Park'}]});
  // @ts-expect-error Show-all is a callback.
  showUnplottableFocusNotice({reason: 'unavailable'}, 'reload');
  // @ts-expect-error Photo identifiers are numeric.
  state.selectionIds = ['1'];
}
