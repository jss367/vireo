// Saving the visible highlights as a collection (replace or new).
// ES module.

import { collapsedRowPhotos } from './cards.js';
import { confirmAction, safeFetch, showToast } from './shared.js';
import { loadHighlights, sortedBuckets } from './loading.js';
import { loadMoreSection } from './render.js';
import { state } from './state.js';
import { otherSections } from './ordering.js';
import { highlightsScopeParams } from './scope.js';
import { speciesLibraryParams } from './views.js';

/** @type {number[]} */
let visibleSnapshot = [];

function saveName() {
  return /** @type {HTMLInputElement} */ (document.getElementById('saveNameInput')).value.trim();
}

function matchingCollections() {
  const name = saveName();
  return state.existingCollections.filter(c => c.name === name);
}

export function refreshSaveTarget() {
  const matches = matchingCollections();
  const warning = /** @type {HTMLElement} */ (document.getElementById('saveDuplicateWarning'));
  const replace = /** @type {HTMLButtonElement} */ (document.getElementById('replaceBtn'));
  const save = /** @type {HTMLButtonElement} */ (document.querySelector('[data-highlights-on="click:saveNew"]'));
  const target = matches.length === 1 ? matches[0] : null;
  warning.textContent = matches.length > 1
    ? 'Several collections have this name. Save a copy or choose a different name.'
    : 'A collection named “' + saveName() + '” already exists.';
  warning.style.display = matches.length ? 'block' : 'none';
  replace.style.display = target ? '' : 'none';
  replace.dataset.collectionId = target ? String(target.id) : '';
  replace.textContent = target && !target.can_add_photos ? 'Convert to fixed photos…' : 'Replace…';
  save.textContent = matches.length ? 'Save a copy' : 'Save';
  save.disabled = !saveName() || !visibleSnapshot.length;
  replace.disabled = !visibleSnapshot.length;
}

export async function showSaveModal() {
  const scopeName = state.currentScopeName;
  const ids = state.currentData ? Array.from(new Set(collectVisiblePhotoIds())) : [];
  try { state.existingCollections = await safeFetch('/api/collections'); } catch { return; }
  /** @type {HTMLInputElement} */ (document.getElementById('saveNameInput')).value = 'Highlights - ' + scopeName;
  visibleSnapshot = ids;
  const scope = /** @type {HTMLElement} */ (document.getElementById('saveScope'));
  scope.textContent = ids.length
    ? ids.length + (ids.length === 1 ? ' distinct photo. ' : ' distinct photos. ') +
      'Collapsed rows include only the frames shown. Visible undecided and unidentified photos are included.'
    : 'No photos are visible. Change the filters to include photos before saving.';
  refreshSaveTarget();
  /** @type {HTMLElement} */ (document.getElementById('saveModal')).classList.add('open');
}

export function closeSaveModal() {
  /** @type {HTMLElement} */ (document.getElementById('saveModal')).classList.remove('open');
}

export function collectVisiblePhotoIds() {
  // "What's currently visible on the page" = the photos rendered in
  // each bucket (respecting expand state) plus the rows under them.
  /** @type {number[]} */
  var ids = [];
  var perRow = parseInt(/** @type {HTMLInputElement} */ (document.getElementById('perRowSlider')).value);
  /** @param {HighlightsSection} row @param {boolean} expanded */
  function addRow(row, expanded) {
    var visible = expanded ? row.photos : collapsedRowPhotos(row.photos, perRow);
    visible.forEach(function(p) { ids.push(p.id); });
  }
  sortedBuckets().forEach(function(b) { addRow(b, state.expandedBuckets.has(b.species)); });
  var data = /** @type {HighlightsData} */ (state.currentData);
  (data.undecided || []).forEach(function(section) {
    addRow(section, state.expandedBuckets.has(section.key));
  });
  if (data.unidentified?.photo_count) addRow(data.unidentified, state.unidentifiedExpanded);
  return ids;
}

// Export follows the photo limit even when a row is expanded for comparison.
// Ask for the full selection so All includes photos beyond the first page.
export async function exportSpeciesPhotos() {
  const button = /** @type {HTMLButtonElement} */ (document.getElementById('exportSpecies'));
  const slider = /** @type {HTMLInputElement} */ (document.getElementById('perRowSlider'));
  const limit = Number(slider.value);
  const data = state.currentData;
  const params = highlightsScopeParams();
  const scope = params.toString();
  const seq = state.highlightsLoadSeq;
  const changed = () => showToast('The photo selection changed. Review Highlights and try again.', 'error');
  if (!data?.catalog || scope !== state.loadedHighlightsScope) return changed();
  const others = otherSections(data);
  const rows = [...(data.buckets || []), ...others];
  // A loaded prefix can end in burst mates while eligible photos remain on
  // later pages. Load those rows until they hold the requested count.
  if (limit !== 21) {
    button.disabled = true;
    try {
      for (const row of rows) {
        while (row.has_more && collapsedRowPhotos(row.photos, limit).length < limit) {
          if (!await loadMoreSection(row, others.includes(row))) return changed();
        }
      }
    } catch {
      return changed();
    } finally {
      button.disabled = false;
    }
    if (data !== state.currentData || seq !== state.highlightsLoadSeq) return changed();
  }
  const shown = new Set(rows.flatMap(row => collapsedRowPhotos(row.photos, limit).map(p => p.id)));
  if (!shown.size) return showToast('No photos match this selection.', 'info');
  params.set('view', 'selection');
  params.set('per_species', String(limit === 21 ? 0 : limit));
  button.disabled = true;
  try {
    /** @type {{catalog:string, photo_ids:number[]}} */
    const result = await safeFetch('/api/highlights?' + params, undefined, {toast:false});
    const ids = new Set(result.photo_ids);
    if (data !== state.currentData || seq !== state.highlightsLoadSeq || scope !== highlightsScopeParams().toString()
        || limit !== Number(slider.value) || data.catalog !== result.catalog
        || (limit !== 21 && ids.size !== shown.size) || [...shown].some(id => !ids.has(id))) return changed();
    const destination = speciesLibraryParams();
    const key = crypto.randomUUID();
    sessionStorage.setItem('vireo.species.export', JSON.stringify({...result, key}));
    destination.set('species_export', key);
    location.assign('/library?' + destination);
  } catch (error) {
    showToast('Could not open Export. ' + (error instanceof Error ? error.message : String(error)), 'error');
  } finally {
    button.disabled = false;
  }
}

/** @param {'replace' | 'new'} mode */
export async function doSave(mode) {
  var name = saveName();
  if (!name) return;
  const photoIds = visibleSnapshot;

  if (!photoIds.length) return;
  if (mode === 'new') {
    var baseName = name;
    var counter = 2;
    var names = state.existingCollections.map(function(c) { return c.name; });
    while (names.indexOf(name) >= 0) {
      name = baseName + ' (' + counter + ')';
      counter++;
    }
  }

  let endpoint = '/api/highlights/save';
  /** @type {object} */
  let payload = {photo_ids: photoIds, name};
  if (mode === 'replace') {
    const matches = matchingCollections();
    const existing = matches.length === 1 ? matches[0] : null;
    if (!existing || document.getElementById('replaceBtn')?.dataset.collectionId !== String(existing.id)) {
      refreshSaveTarget();
      return;
    }
    const kind = existing.has_visual ? 'visual collection' : existing.can_add_photos ? 'collection' : 'smart collection';
    if (!await confirmAction({
      title: 'Replace the ' + kind + ' “' + name + '”?',
      message: 'This will replace its contents and rules with a fixed list of ' + photoIds.length +
        (photoIds.length === 1 ? ' visible photo.' : ' visible photos.') + ' This cannot be undone.',
      confirmLabel: existing.can_add_photos ? 'Replace' : 'Convert to fixed photos',
      danger: true,
    })) return;
    if (name !== saveName() || matchingCollections()[0] !== existing) return;
    endpoint = '/api/collections/' + existing.id;
    payload = {
      rules: [{field: 'photo_ids', value: photoIds}], visual: null,
      expected: {id: existing.id, name, rules: existing.rules, visual_json: existing.visual_json},
    };
  }
  try {
    await safeFetch(endpoint, {
      method: mode === 'replace' ? 'PUT' : 'POST',
      headers: {'Content-Type': 'application/json'},
      body: JSON.stringify(payload),
    });
  } catch {
    // safeFetch already showed the error. Keep the typed name and make
    // the next attempt confirm the current definition after a conflict.
    try {
      state.existingCollections = await safeFetch('/api/collections', {}, {toast: false});
      refreshSaveTarget();
    } catch { /* The server still checks the previous definition on retry. */ }
    return;
  }
  closeSaveModal();
  await loadHighlights(true);
}
