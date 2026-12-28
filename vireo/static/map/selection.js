// Selection mode for the Map page. Browse's View on Map on several photos
// stores their ids in sessionStorage and opens /map?source=selection; the map
// then plots only those photos (still narrowed by the filter bar) and says why
// each selected photo it leaves off is missing. boot.js reads the selection
// once into `state.selectionIds`.

import { safeFetch, showToast } from './shared.js';
import { state } from './state.js';

/**
 * The photo ids of the selection the URL asks for, or null when the map shows
 * the library. Says so in a toast when the URL asks for a selection that is
 * no longer stored.
 *
 * @returns {number[] | null}
 */
export function readMapSelectionIds() {
  if (new URLSearchParams(window.location.search).get('source') !== 'selection') {
    return null;
  }
  try {
    /** @type {unknown} */
    var stored = JSON.parse(sessionStorage.getItem('vireoMapSelection') || 'null');
    if (stored && typeof stored === 'object' && 'photo_ids' in stored && Array.isArray(stored.photo_ids)) {
      var ids = stored.photo_ids.filter(function(id) {
        return typeof id === 'number' && Number.isSafeInteger(id) && id > 0;
      });
      if (ids.length) return /** @type {number[]} */ (ids);
    }
  } catch (e) { /* A selection that cannot be read is reported below. */ }
  // Opened in a new tab, or the tab's session storage was cleared: there is
  // no selection to show, so say so rather than silently mapping everything.
  showToast('The selection to show on the map is no longer available, so the map shows all photos.', 'error');
  return null;
}

export function mapSelectionScopeLabel() {
  if (!state.selectionIds) return null;
  return 'Map · ' + state.selectionIds.length.toLocaleString() + ' selected photos';
}

// The selection travels in a POST body: a large one would not fit in a URL.
/** @param {unknown} rules @param {unknown} visual @returns {Promise<MapGeoResponse>} */
export function fetchMapSelection(rules, visual) {
  return safeFetch('/api/photos/geo', {
    method: 'POST',
    headers: {'Content-Type': 'application/json'},
    body: JSON.stringify({photo_ids: state.selectionIds, rules: rules, visual: visual}),
  });
}
