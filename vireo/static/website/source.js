// Website has its own saved destinations. A new site starts from this window's view.
import {safeFetch} from './shared.js';
import {bindSourceSidebar} from './source-sidebar.js';

/** @typedef {Record<string, any>} Data */
/** @type {Data | null} */
let active = null;
let token = '';
const text = /** @type {HTMLElement} */ (document.getElementById('siteScope'));
const picker = /** @type {HTMLSelectElement} */ (document.getElementById('navPhotoView'));
const sites = /** @type {HTMLSelectElement} */ (document.getElementById('siteProfiles'));
const folder = /** @type {HTMLInputElement} */ (document.getElementById('publishDest'));

/** @param {string} id */
function field(id) { return /** @type {HTMLInputElement} */ (document.getElementById(id)); }

// Saved sites can use limits outside the menu's suggested values.
/** @param {string} id @param {number} count */
function restoreCount(id,count) {
  const select = /** @type {HTMLSelectElement} */ (document.getElementById(id));
  const value = String(count);
  if (!Array.from(select.options).some(option => option.value === value)) select.add(new Option(value,value));
  select.value = value;
}

/** @param {Data} options */
function restoreOptions(options) {
  const pairs = {
    publishPages:'include_pages', publishLifeList:'include_life_list', publishHighlights:'include_highlights',
    publishMap:'include_map', publishPrepare:'auto_prepare', publishLocations:'include_locations',
    publishSpeciesPreset:'species_preset',
    publishMaxSize:'max_size', publishTitle:'site_title',
  };
  for (const [id,key] of Object.entries(pairs)) {
    if (!(key in options)) continue;
    const item = field(id);
    if (item.type === 'checkbox') item.checked = options[key];
    else item.value = options[key] ?? '';
  }
  field('publishFamilyHome').checked = !!options.family_home;
  field('publishSeparate').checked = !!options.species_preset && options.limit_per_bucket != null &&
    options.limit_per_bucket !== options.photos_per_species;
  if (options.photos_per_species != null) restoreCount('publishSpeciesCount',options.photos_per_species);
  restoreCount('publishGalleryCount',options.limit_per_bucket ?? 3);
  const preset = field('publishSpeciesPreset');
  if (!options.species_preset && 'include_life_list' in options) {
    // An existing site keeps its two limits until the user chooses a preset.
    preset.value = 'legacy';
    preset.dataset.checklist = String(options.photos_per_species ?? 1);
    preset.dataset.gallery = String(options.limit_per_bucket ?? 3);
  }
  const frontPage = /** @type {HTMLSelectElement} */ (document.getElementById('publishFrontPage'));
  const chosen = String(options.front_page_collection || '');
  if (chosen && !Array.from(frontPage.options).some(option => option.value === chosen)) {
    frontPage.add(new Option('Collection no longer available', chosen));
  }
  frontPage.value = chosen;
  const cover = field('publishCover');
  cover.value = '';
  cover.dataset.saved = String(options.cover_id || '');
}

export function sourceRequest() {
  if (!active) throw new Error('Choose a photo view first.');
  return {library_source:active, source_token:token};
}

/** @param {WebsitePublishPreflight} data */
export function describeSource(data) {
  token = data.source_token || '';
  const count = data.source_count;
  const title = picker.selectedOptions[0]?.text || data.source_name;
  text.textContent = title + ' · ' + (count ?? 0).toLocaleString() + (count === 1 ? ' source photo. ' : ' source photos. ') +
    'The photo selection uses this view.';
}

/** @param {Data} catalog */
function currentView(catalog) {
  const key = sessionStorage.getItem('vireo.library.active');
  if (!key) return null;
  if (key !== catalog.catalog) return {scope:{},name:'Unavailable view'};
  let stored;
  try {
    stored = JSON.parse(sessionStorage.getItem('vireo.library.' + catalog.catalog) || 'null');
  } catch {
    return {scope:{},name:'Unavailable view'};
  }
  if (!stored?.scope?.view || stored.catalog !== catalog.catalog) return {scope:{}, name:'Unavailable view'};
  const {view, saved_id:id} = stored.scope;
  const name = catalog.saved.find(/** @param {Data} v */ v => v.id === id)?.name ||
    catalog.origins.find(/** @param {Data} v */ v => v.id === view.source.id)?.name;
  const labels = new Map(stored.labels || []);
  const parts = Object.entries(view.choices || {}).map(([key, item]) => String(labels.get(key) || item.id));
  if (view.rules?.length || view.rules?.rules || view.visual) parts.push('Filtered');
  return {scope:stored.scope, name:[name, ...parts].filter(Boolean).join(' · ') || 'All photos'};
}

/** @param {() => void} changed */
export async function initializeSource(changed) {
  try {
    /** @type {[Data, Data]} */
    const [catalog, profiles] = await Promise.all([safeFetch('/api/library/views'), safeFetch('/api/website/sites')]);
    const frontPage = /** @type {HTMLSelectElement} */ (document.getElementById('publishFrontPage'));
    for (const row of profiles.collections || []) frontPage.add(new Option(row.name, String(row.id)));
    const current = currentView(catalog);
    const controls = Array.from(document.querySelectorAll('.website section input, .website section select'));
    const defaults = controls.filter(el=>el !== folder && el !== sites).map(el=>{
      const input = /** @type {HTMLInputElement} */ (el);
      return {input,value:input.value,checked:input.checked};
    });
    const all = {catalog:catalog.catalog, view:{version:1, source:{kind:'library'}}};
    const choices = new Map(/** @type {[string,Data][]} */ ([]));
    picker.replaceChildren();
    /** @param {string} key @param {string} label @param {Data} source */
    function choice(key, label, source) {
      choices.set(key,source);
      picker.add(new Option(label,key));
    }
    if (current) choice('current', 'Browse · ' + current.name, {...current.scope,catalog:catalog.catalog});
    choice('all', 'All photos', all);
    for (const row of catalog.saved) {
      if (!row.deleted) choice(String(row.id),row.name,{catalog:catalog.catalog,saved_id:row.id,revision:row.revision});
    }
    for (const [i, site] of profiles.sites.entries()) {
      const label = site.previous ? 'Review ' + site.previous + ' · ' + site.destination : site.destination;
      sites.add(new Option(label,String(i)));
      const id = site.source.saved_id;
      const name = catalog.saved.find(/** @param {Data} v */ v => v.id === id)?.name;
      choice('site' + i,'Saved site · ' + (name || label), site.source);
    }
    const sidebar = bindSourceSidebar(catalog, id => {
      picker.value = id ? String(id) : 'all';
      picker.dispatchEvent(new Event('change'));
    }, source => {
      if (picker.value !== 'modified') {
        picker.querySelector('option[value="modified"]')?.remove();
        const name = picker.value === 'all' || picker.value === 'current'
          ? 'Filtered photos' : picker.selectedOptions[0]?.text + ' · Modified';
        picker.add(new Option(name,'modified'));
      }
      choices.set('modified',source);
      picker.value = 'modified';
      picker.dispatchEvent(new Event('change'));
    });
    const update = () => {
      active = choices.get(picker.value) || null;
      void sidebar(active,picker.value === 'modified');
      token = '';
      text.textContent = 'Checking source photos…';
      changed();
    };
    function loadSite() {
      const profile = profiles.sites[sites.value];
      folder.value = profile?.destination || '';
      picker.value = profile ? 'site' + sites.value : current ? 'current' : 'all';
      for (const {input,value,checked} of defaults) {
        input.value = value;
        if (input.type === 'checkbox') input.checked = checked;
      }
      restoreOptions(profile?.settings || {});
      update();
    }
    sites.addEventListener('change', loadSite);
    function restoreSite() {
      if (current || sites.value || !folder.value) return;
      const index = profiles.sites.findIndex(/** @param {Data} site */site=>site.destination === folder.value);
      if (index < 0) return;
      sites.value = String(index);
      loadSite();
    }
    folder.addEventListener('vireo:restore-site',restoreSite);
    const requested = location.hash === '#publication' && sessionStorage.getItem('vireo.reviewSite');
    if (requested) {
      sessionStorage.removeItem('vireo.reviewSite');
      const index = profiles.sites.findIndex(/** @param {Data} site */ site => site.destination === requested);
      if (index < 0) {
        text.textContent = 'This site no longer has saved settings. Choose a photo view to begin a new site.';
        folder.value = '';
      } else {
        sites.value = String(index);
        loadSite();
      }
    } else restoreSite();
    field('exportView').disabled = false;
    picker.addEventListener('change',()=>{
      field('publishCover').value = '';
      delete field('publishCover').dataset.saved;
      update();
    });
    picker.hidden = false;
    sites.hidden = !profiles.sites.length;
    if (!requested) update();
  } catch {
    text.textContent = 'Could not load the photo source. Reopen the view in Browse.';
  }
}
