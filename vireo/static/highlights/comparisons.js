// Compare only unbeaten highlights. A choice orders the two photos on screen,
// then the server computes the next pair, including any transitive decisions.
import { safeFetch, showToast, VireoBrowseCompare } from './shared.js';
import { loadHighlights, sortedBuckets } from './loading.js';
import { highlightsScopeParams, selectedScope } from './scope.js';
import { state } from './state.js';

/** @param {string} id */
function button(id) {
  return /** @type {HTMLButtonElement} */ (document.getElementById(id));
}

/** @param {HighlightsBucket} bucket */
function isTied(bucket) {
  return bucket.best_decision?.kind === 'tie' && bucket.best_decision.tied_photo_ids.length > 1;
}

/** @param {HighlightsBucket[]} buckets */
export function updateComparisonCount(buckets) {
  var count = buckets.filter(isTied).length;
  var start = button('compareFavorites');
  start.textContent = 'Compare favorites (' + count + ' species)';
  start.disabled = !count || saving;
}

var saving = false;
/** @type {Set<string>} */
var skipped = new Set();
/** @type {HighlightComparison} */
var viewer;
/** @type {HighlightsBucket | undefined} */
var activeBucket;
var listeners = new AbortController();

export function bindComparisons() {
  // The shared compare partial ships pair navigation by default; Highlights
  // compares one tie at a time, so swap in its favorite-choice controls.
  document.querySelectorAll('#browseCompareOverlay .pair-navigation-control')
    .forEach(el => { /** @type {HTMLElement} */ (el).hidden = true; });
  document.querySelectorAll('#browseCompareOverlay .favorite-comparison-control')
    .forEach(el => { /** @type {HTMLElement} */ (el).hidden = false; });
  viewer = VireoBrowseCompare.create({
    findPhoto: id => activeBucket?.photos.find(photo => photo.id === id),
    fetch: safeFetch, showToast, syncZoom: true,
  });
  VireoBrowseCompare.bindControls(document, () => viewer);
  button('compareFavorites').addEventListener('click', () => {
    skipped.clear();
    void nextPair();
  });
}

/** @param {string} text */
function status(text) {
  var count = document.getElementById('browseCompareCount');
  if (count) count.textContent = text;
}

async function nextPair() {
  if (saving) return;
  if (state.loadedHighlightsScope !== highlightsScopeParams().toString()) {
    viewer.close();
    showToast('Wait for Highlights to finish loading, then try again.', 'warning');
    return;
  }
  var remaining = sortedBuckets().filter(b => isTied(b) && !skipped.has(b.species));
  const bucket = remaining[0];
  activeBucket = bucket;
  var ids = bucket?.best_decision?.tied_photo_ids;
  if (!bucket || !ids || ids.length < 2) {
    viewer.close();
    showToast(skipped.size ? 'Skipped species are available to compare again.' : 'All ties in this view resolved.', 'success');
    return;
  }
  listeners.abort();
  listeners = new AbortController();
  var signal = listeners.signal;
  var pair = ids.slice(0, 2);
  var title = document.querySelector('.browse-compare-title');
  if (title) title.textContent = bucket.display_name || bucket.species;
  var choices = [button('chooseA'), button('chooseB')];
  choices.forEach(btn => { btn.disabled = true; });
  var skip = button('skipSpecies');
  skip.disabled = false;
  skip.addEventListener('click', () => {
    skipped.add(bucket.species);
    void nextPair();
  }, {signal});
  var opening = viewer.open(pair);
  status('Loading photos…');
  await opening;
  if (signal.aborted || !viewer.isOpen()) return;
  // The shared viewer reuses both image elements. Never offer to choose
  // while either pane still shows the previous pair or has failed to load.
  try {
    await Promise.all(['A', 'B'].map(pane =>
      /** @type {HTMLImageElement} */ (document.getElementById('browseCompareImg' + pane)).decode()));
  } catch {
    if (!signal.aborted && viewer.isOpen()) status('Photo unavailable. Skip this species or close to retry.');
    return;
  }
  if (signal.aborted || !viewer.isOpen()) return;
  status(ids.length + ' tied photos · ' + remaining.length + ' species left');
  choices.forEach((btn, index) => {
    btn.disabled = false;
    btn.addEventListener('click', () => void prefer(bucket, pair, index), {signal});
  });
}

/** @param {HighlightsBucket} bucket @param {number[]} pair @param {number} index */
async function prefer(bucket, pair, index) {
  if (saving || !viewer.isOpen()) return;
  if (state.loadedHighlightsScope !== highlightsScopeParams().toString()
      || !state.currentData?.buckets?.includes(bucket)) {
    viewer.close();
    showToast('Highlights changed. Reopen the comparison to continue.', 'warning');
    return;
  }
  saving = true;
  for (var id of ['chooseA', 'chooseB', 'skipSpecies', 'compareFavorites']) button(id).disabled = true;
  status('Saving choice…');
  try {
    const scope = selectedScope();
    await safeFetch('/api/photo-preferences', {
      method: 'POST', headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        ...scope, purpose: 'species_representative', species: bucket.species,
        photo_id: pair[index], rules: [...(scope.rules || []), {field: 'photo_ids', value: pair}],
      }),
    });
    status('Choice saved. Updating highlights…');
    await loadHighlights();
  } catch {
    // safeFetch or the page's loading status reports the failure.
    viewer.close();
    return;
  } finally {
    saving = false;
    updateComparisonCount(state.currentData?.buckets || []);
  }
  if (viewer.isOpen()) await nextPair();
}
