// Presets change the photo controls only. The Library view stays in this tab.
import { readsLibraryView } from './library-view.js';
import { highlightSpeciesScope } from './scope.js';
import { speciesNavigation } from './shared.js';

/** @param {string} id */
function field(id) { return /** @type {HTMLInputElement} */ (document.getElementById(id)); }

/** @type {Record<string, {confirmation:string, choice:string, limit:number, sort:string, hint:string}>} */
const presets = {
  life: {confirmation:'life', choice:'all', limit:1, sort:'taxonomy',
    hint:'Confirmed species with available photos. Checklist also counts offline sightings.'},
  highlights: {confirmation:'all', choice:'all', limit:5, sort:'best',
    hint:'Confirmed identifications and suggestions, ranked within each species.'},
  portfolio: {confirmation:'all', choice:'only', limit:21, sort:'best',
    hint:'Only photos you chose as highlights.'},
  unknown: {confirmation:'unconfirmed', choice:'all', limit:5, sort:'confidence',
    hint:'Predicted identifications to review and photos without a species guess.'},
};

export function describeLimit() {
  const slider = field('perRowSlider');
  const label = slider.value === '21' ? 'All' : slider.value;
  slider.setAttribute('aria-valuetext', label);
  field('perRowValue').textContent = label;
}

function syncControls() {
  const confirmation = field('confirmationFilter').value;
  const unidentified = field('includeUnidentified');
  unidentified.disabled = ['life', 'confirmed'].includes(confirmation) || field('highlightSelectionFilter').value !== 'all';
  if (unidentified.disabled) unidentified.checked = false;
  field('confidenceSlider').disabled = ['life','confirmed'].includes(confirmation);
  const preset = presets[field('speciesPreset').value];
  const picker = /** @type {HTMLSelectElement} */ (document.getElementById('speciesPreset'));
  field('speciesHeading').textContent = preset && picker.selectedOptions[0]?.text || 'Highlights';
  field('presetHint').textContent = preset?.hint || 'Your filters apply within the current photo view.';
  describeLimit();
}

/** @param {string} name */
function applyPreset(name) {
  const preset = presets[name];
  if (!preset) return;
  field('speciesPreset').value = name;
  field('confirmationFilter').value = preset.confirmation;
  field('highlightSelectionFilter').value = preset.choice;
  field('includeUnidentified').checked = true;
  field('perRowSlider').value = String(preset.limit);
  field('sortSelect').value = preset.sort;
  field('qualitySlider').value = '0';
  field('qualityValue').textContent = '0.00';
  field('confidenceSlider').value = '70';
  field('confidenceValue').textContent = '70%';
  syncControls();
}

/** Carry a classic folder, collection or axis selection into the Library too.
 * @param {string} mode */
function openMode(mode) {
  sessionStorage.setItem('vireo.species.photos', JSON.stringify({
    preset:field('speciesPreset').value, confirmation:field('confirmationFilter').value,
    choice:field('highlightSelectionFilter').value, unidentified:field('includeUnidentified').checked,
    quality:field('qualitySlider').value, confidence:field('confidenceSlider').value,
    limit:field('perRowSlider').value, sort:field('sortSelect').value,
    search:field('highlightSearch').value, speciesSearch:field('speciesSearch').value,
  }));
  const params = speciesLibraryParams();
  params.set('tool','life-list');
  params.set('mode',mode);
  location.assign('/library?' + params);
}

export function speciesLibraryParams() {
  const params = new URLSearchParams();
  if (!readsLibraryView()) {
    sessionStorage.setItem('vireo.library.transfer',
      JSON.stringify({...speciesNavigation.selection(), base:highlightSpeciesScope()}));
    params.set('source','filters');
  }
  return params;
}

function restorePhotos() {
  const saved = JSON.parse(sessionStorage.getItem('vireo.species.photos') || 'null');
  if (!saved) return applyPreset('life');
  field('speciesPreset').value = saved.preset;
  field('confirmationFilter').value = saved.confirmation;
  field('highlightSelectionFilter').value = saved.choice;
  field('includeUnidentified').checked = saved.unidentified;
  field('perRowSlider').value = saved.limit;
  field('sortSelect').value = saved.sort;
  field('qualitySlider').value = saved.quality;
  field('qualityValue').textContent = (Number(saved.quality) / 100).toFixed(2);
  field('confidenceSlider').value = saved.confidence;
  field('confidenceValue').textContent = saved.confidence + '%';
  field('highlightSearch').value = saved.search ?? '';
  field('speciesSearch').value = saved.speciesSearch ?? '';
}

/** @param {()=>void} reload */
export function bindSpeciesViews(reload) {
  const picker = field('speciesPreset');
  const params = new URLSearchParams(location.search);
  const requested = params.get('preset');
  if (params.get('resume') === 'species') restorePhotos();
  else if (requested && Object.hasOwn(presets,requested)) applyPreset(requested);
  else if (field('perRowSlider').value !== '5' || field('sortSelect').value !== 'best') picker.value = 'custom';
  syncControls();
  picker.addEventListener('change', () => {
    applyPreset(picker.value);
    reload();
  });
  for (const id of ['confirmationFilter','highlightSelectionFilter','includeUnidentified',
    'perRowSlider','qualitySlider','confidenceSlider','sortSelect']) {
    field(id).addEventListener('change', () => {
      picker.value = 'custom';
      syncControls();
      if (['confirmationFilter','highlightSelectionFilter','includeUnidentified'].includes(id)) reload();
    });
  }
  field('speciesChecklist').addEventListener('click', () => openMode('checklist'));
  field('speciesExplorer').addEventListener('click', () => openMode('explorer'));
}
