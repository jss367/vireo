import {bindRepresentatives} from './representatives.js';
import {calendar,drawDetections,gridControls,smartCollections} from './grid-tools.js';
import {cardBadges,evidence,reviewLocations,editPhoto,createCopy,bindComposites,composites} from './photo-tools.js';
import {folderMenu} from './folder-menu.js';
import {selectionPredictions} from './predictions.js';
import {runAction} from './batch-actions.js';
import {embedded} from './metadata.js';
import {bindInspector,visualSearchStatus} from './inspector.js';
import {offerVisualSetup,visualSetup} from './visual-setup.js';
import {disclosure} from './stacks.js';
import {keywordManager,bindAxes,choicePath,dateLabel,drawSavedViews,libraryFolders,openFolderDraft,showComparison,VireoLoadingStatus} from './shared.js';
import {bindPicker,populatePicker,showView,syncSidebar} from './view-picker.js';
import {showDashboard} from './dashboard.js';
import {lifeControls,lifeOrdering,lifeMode} from './life-list.js';
import {jobSettings,processWorkspace} from './job-settings.js';
import {applyExportPreset, markExportCustom, selectedExportMetadataFields, updateExportFormatControls} from './export-settings.js';
import {mapView} from './map.js';
import {mapFilters} from './map-filters.js';
import {el,input,node,button,entry,dialog,modal,results,errorBox,failure,panel,panelSignal,dialogGeneration,
  reopenOnHistoryChange,reopenPanel} from './controls.js';
// Shared, window-local photo viewer. Each request carries its complete source.
import {checkPendingSync,exportHistory,filesMoving,nativeMenuPhotoIdsOverride,request,setNativeMenuPhotoIdsOverride} from './shared.js';
import {highlightControls,photoFacts,photoFlagNote,photoHeading} from './photo-actions.js';
import {independentOfKeywords,describe,chipLabel,initBar,restoreBar,pausedBar,barIndex,showFilters,missingTagNote} from './filters.js';
import {editLabel,openActions,showSelection} from './actions-menu.js';
import {inspecting,listPosition,openInspector,options,position,removePhoto} from './lightbox.js';
import {showPhoto} from './viewer.js';
import {linkedScope} from './links.js';
import {bindVideos,focusedVideo,focusVideo,videoSummary,videoTiles} from './videos.js';
import {leaveFullscreen} from './inspect.js';
import {burst,compare,deleteLabel,mapHint,photoMenu,rank} from './selection.js';
import {bindGrid,checkCard,focusCard,initSize,members} from './grid.js';
import {canChangeHistory,saveReview} from './keyboard.js';
import {reviewRow,shownRow} from './review-row.js';
import {anchorCard, filterPosition, editPosition, survivingPosition, onScreen, resetScroll, savePosition, saveViewHistory, showGrid} from './scroll.js';
import {reviewChoices,reviewProgress,reviewSetFacts,reviewSetName,reviewStatus} from './review-start.js';
/** @typedef {Record<string, any>} Data */
/** @typedef {{id: string|number|number[],exclude?:number[], include?:Data, op: string}} Choice */
/** @typedef {{version: number, catalog:string, source:Data, rules?:Data|Data[], visual?:Data, choices:Record<string, Choice>}} View */
/** @typedef {{view:View, saved_id?:number,revision?:number,collection_id?:number,review_token?:string,}} Scope */
const tools = new Map(Object.entries({browse:'Browse', map:'Map',
  dashboard:'Dashboard', keywords:'Keywords', 'life-list':'Highlights', cull:'Cull', review:'Identify',
  inaturalist:'iNaturalist', locations:'Review Photo Locations', audit:'Audit', 'id-conflicts':'ID Conflicts',
  misses:'Possible misses', process:'Process', export:'Export'}));
const reviewTools = new Set(['cull','review','locations','id-conflicts','misses','audit']);
/** @param {string} name */
function toolPath(name) { return name === 'locations' ? '/locations/review' : '/' + name; }
bindComposites();
const url = new URL(location.href);
const query = url.searchParams;
let tool = query.get('tool') || 'browse';
// Highlights has its own page, which reads this tab's view. Links that still
// name it as a tool here choose the view first and then open that page.
const openHighlights = tool === 'highlights' && !query.has('save');
if (!tools.has(tool)) tool = 'browse';
let lastTool = tool;
let opening = 0;
let generation = 0;
/** @type {{generation:number,anchor:number}|undefined} */
let retryGrid;
let page = 1;
/** @type {ReturnType<typeof showGrid>|undefined} */ let grid;
const viewProgress = VireoLoadingStatus.create(el('viewLoading'), {content:results});
let ready = false;
let savedCopy = '';
let lostChecks = false;
// An out-of-view link has its own grid until the viewer closes. Leave the
// originating tab's remembered view alone while inspecting that photo.
let linkedPhoto = false;
let pendingSave = query.has('save');
let cancel = new AbortController();
const size = 80;
const selected = new Set(/** @type {number[]} */ ([]));
/** @type {Data} */ let catalog;
/** @type {Data} */ let result;
/** @type {Scope} */ let scope;
/** @type {Map<string, string>} */ const labels = new Map();
/** @type {(message?:string) => void} */ let reloadAxes;
// Every way out of the Library to a tool page goes through leaveFor. It saves
// Library mode and this tab's view first, so the tool keeps the Library's tabs
// and Library returns to the view. The address then states the photos outright:
// one fixed review set, or the whole library. libraryHandoff in
// vireo-library-links.js reads it, and the tool leaves out any photo scope it
// saved. Highlights reads the view just saved.
/** @param {string} name @param {Data|null} set */
function toolAddress(name, set) {
  if (name === 'highlights') return '/highlights';
  // Older versions ignore the collection on /id-conflicts and open All Photos.
  if (set) return (name === 'id-conflicts' ? '/id-conflicts/review' : toolPath(name)) +
    '?collection_id=' + set.collection + '&library_review=' + encodeURIComponent(set.review);
  const named = name === 'locations' ? 'scope=all&' :
    name === 'id-conflicts' ? 'collection_id=' + catalog.whole_collection + '&' : '';
  return toolPath(name) + '?' + named + 'library_scope=all';
}
/**
 * `gen` is the generation of the view the caller acted on. A caller that waited
 * for the server passes the one it started with, and nothing happens when the
 * user has since moved to another view or tool.
 * @param {string} name @param {Data|null} [set] @param {{replace?:boolean, gen?:number}} [options]
 */
function leaveFor(name, set = null, {replace = false, gen = generation} = {}) {
  if (gen !== generation) return false;
  remember(false, true);
  if (replace) location.replace(toolAddress(name, set));
  else location.assign(toolAddress(name, set));
  return true;
}
/** @param {number} collection @param {string} [review] */
function browseCollection(collection,review) {
  tool = 'browse';
  scope = {view:fresh(),collection_id:collection,review_token:review};
  restoreBar(scope.view);
  labels.clear();
  change();
}
async function reopenReview() {
  const seq = panel('Reopen review');
  const data = await request('library/views?reviews=1');
  if (seq !== dialogGeneration) return;
  if (data.catalog !== catalog.catalog) throw new Error('Catalog changed. Reopen the library.');
  if (!data.reviews.length) modal.append(node('p','No fixed reviews in this library.'));
  for (const row of data.reviews) {
    modal.append(node('h3',row.name),node('p',reviewSetFacts(row)));
    const actions = node('div','','lv-tools');
    actions.append(button('Browse',()=>browseCollection(row.collection,row.review)));
    for (const path of reviewTools) {
      actions.append(button(tools.get(path) || path,()=>leaveFor(path, row)));
    }
    if (row.imported) for (const task of ['quality','species']) {
      actions.append(button(task === 'quality' ? 'Review quality' : 'Review species', async () => {
        const run = await request('review/imports',{
          expected_workspace_id:data.active,run_key:'library-import-' + row.collection + '-' + row.imported.replace(/\D/g,''),
          collection_ids:[row.collection],tasks:['quality','species']
        });
        if (seq === dialogGeneration) location.assign('/import/reviews/queue?' + new URLSearchParams({
          expected_workspace_id:String(data.active),run_key:run.run_key,task
        }));
      }));
    }
    modal.append(actions);
  }
}
el('reopenReview').addEventListener('click',()=>reopenReview().catch(failure));
/** @param {number} id */
function chooseView(id) {
  if (id) return openSaved(id);
  reset();
}
function sessionKey() { return 'vireo.library.' + catalog.catalog; }
/** @param {number} [originId] @returns {View} */
function fresh(originId) {
  return {version:1, catalog:catalog.catalog, source:originId ?
    {kind:'imported', id:originId} : {kind:'library'}, choices:{}};
}
/** @param {Data} old */
function transfer(old) {
  if (old.catalog && old.catalog !== catalog.catalog) throw new Error('These photos belong to another catalog.');
  const view = fresh();
  const base = old.base;
  if (base.rules) view.rules = base.rules;
  if (base.visual) view.visual = base.visual;
  if (base.folder_id) view.choices.folders = {id:base.folder_id, op:old.direct ? 'exact' : 'under'};
  if (base.year) view.choices.dates = {id:base.year, op:'under'};
  for (const axis of ['species','dates','places']) {
    const item = old[axis === 'species' ? 'choice' : axis];
    if (item) view.choices[axis] = {id:item.op === 'only' ? item.id.replace(/:only$/, '') : item.id, op:item.op};
  }
  scope = {view};
  if (base.collection_id) Object.assign(scope, {collection_id:base.collection_id, });
}
el('manageCollections').addEventListener('click',()=>{
  if (ready) smartCollections(browseCollection).catch(failure);
});
/** @param {string} field @param {string|boolean} value */
function gridFilter(field,value) {
  if (!ready) return;
  const rules = [scope.view.rules || []].flat().filter(rule=>rule.field !== field);
  if (value) rules.push({field,value});
  if (rules.length) scope.view.rules = rules;
  else delete scope.view.rules;
  relax();
}
el('viewMedia').addEventListener('change',()=>gridFilter('library_media',input('viewMedia').value));
el('onlineOnly').addEventListener('change',()=>gridFilter('available_photos',input('onlineOnly').checked));
const inspectPreference = 'vireo.library.inspectOnOpen';
input('inspectOnOpen').checked = localStorage.getItem(inspectPreference) === 'true';
el('inspectOnOpen').addEventListener('change',()=>{
  localStorage.setItem(inspectPreference,String(input('inspectOnOpen').checked));
});
el('quickCalendar').addEventListener('click',()=>el('calendarGrid').click());
el('quickBoxes').addEventListener('click',()=>el('detectionGrid').click());
el('calendarGrid').addEventListener('click',()=>{
  if (ready) calendar(scope,day=>browseRule({field:'capture_period',op:'under',value:day})).catch(failure);
});
function showBoxes() { return el('detectionGrid').getAttribute('aria-pressed') === 'true'; }
el('detectionGrid').addEventListener('click',()=>{
  if (!ready) return;
  el('detectionGrid').setAttribute('aria-pressed',String(!showBoxes()));
  el('quickBoxes').setAttribute('aria-pressed',String(showBoxes()));
  savePosition();
  void load();
});
function remember(push = false, leaving = false, restoring = false) {
  if (push) linkedPhoto = false;
  if (push && grid) savePosition();
  const state = {scope, tool, page, savedCopy, lostChecks, linkedPhoto, paused:pausedBar(), catalog:catalog.catalog, labels:[...labels.entries()]};
  const addr = new URL('/library', location.href);
  if (scope.saved_id) {
    addr.searchParams.set('view', String(scope.saved_id));
    addr.searchParams.set('catalog', catalog.catalog);
  }
  if (tool !== 'browse') addr.searchParams.set('tool', tool);
  if (tool === 'life-list') addr.searchParams.set('mode', lifeMode());
  // Save checks only on a handoff, never as a filter or part of a shared URL.
  // Returning validates their membership against the newly resolved view.
  const handoff = leaving && selected.size ? {...state,toolSelection:[...selected]} : state;
  // A pending refresh can finish as the editor opens. Keep the return
  // key on this entry only, outside the remembered Library preferences.
  // Back and Forward already supplied this state. Rewriting it counts
  // against WebKit’s limit on rapid history updates.
  if (!restoring) saveViewHistory(push ? {...state,toolSelection:[...selected]}
    : {...handoff, inatReview:history.state?.inatReview}, addr, push);
  if (lastTool !== tool) {
    lastTool = tool;
    window.dispatchEvent(new Event('vireo:library-tool'));
  }
  if (!linkedPhoto) sessionStorage.setItem(sessionKey(), JSON.stringify(handoff));
  sessionStorage.setItem('vireo.library.active', catalog.catalog);
}
// Full-page navigation bypasses openLibraryTool, including links, desktop
// commands and the location bar. pagehide also covers Back and reload.
function saveDeparture() {
  // Refresh temporarily disables the grid. Preserve the checks even while
  // the new page is in flight. Return always resolves membership again.
  if (!scope || !catalog || linkedPhoto || (opening && opening !== scope.saved_id)) return;
  if (grid) savePosition();
  const current = history.state;
  const state = {scope,tool,savedCopy,paused:pausedBar(),catalog:catalog.catalog,labels:[...labels.entries()],
    page:current?.position ? current.page : page, position:current?.position,
    toolSelection:[...selected], lostChecks};
  saveViewHistory({...current,...state});
  try {
    sessionStorage.setItem(sessionKey(),JSON.stringify(state));
  } catch {
    // Never leave a stale selection behind if a large set exceeds storage.
    sessionStorage.removeItem(sessionKey());
  }
}
/** @param {Data} state */
function restore(state) {
  if (state.catalog !== catalog.catalog) throw new Error('Catalog changed. Choose a source.');
  scope = structuredClone(state.scope);
  lostChecks = !!state.lostChecks;
  linkedPhoto = !!state.linkedPhoto;
  restoreBar(scope.view,state.paused);
  savedCopy = state.savedCopy || '';
  tool = tools.has(state.tool) ? state.tool : 'browse';
  page = state.page || 1;
  labels.clear();
  for (const [k,v] of state.labels || []) labels.set(k,v);
}
/** @param {number} id */
async function openSaved(id, push = true) {
  if (push && grid) savePosition();
  const seq = ++generation;
  opening = id;
  const recheck = !push && scope?.saved_id === id;
  if (!recheck) {
    selected.clear();
    lostChecks = false;
  }
  linkedPhoto = false;
  el('keywordManager').hidden = true;
  el('libraryFilters').inert = true;
  ready = false;
  updateInspector();
  cancel.abort();
  grid = undefined;
  dirty = false;
  returnCard = null;
  gridActions = undefined;
  cancel = new AbortController();
  setActionsInert(true);
  reloadAxes('Opening view…');
  window.VireoFilter.setResultTotal(null);
  for (const key of ['coverage','toolSummary','earlierResults','laterResults','filterChips']) el(key).replaceChildren();
  dialog.close();
  results.replaceChildren();
  viewProgress.done();
  results.setAttribute('aria-busy','true');
  viewProgress.start('Opening saved view…');
  errorBox.hidden = true;
  showView(id, 'Opening view…');
  try {
    // Resolve the definition, counts, and first page in the same read snapshot.
    const data = await readPage({saved_id:id, catalog:catalog.catalog, retain:selectionToCheck()}, 1);
    if (generation !== seq) return;
    labels.clear();
    scope = {saved_id:id, revision:data.saved.revision, view:{...data.view, catalog:catalog.catalog, choices:data.view.choices || {}}};
    restoreBar(scope.view);
    savedCopy = JSON.stringify(scope.view);
    page = 1;
    remember(push);
    dirty = selected.size > 0;
    await load(0, data);
  } catch (e) {
    if (generation !== seq) return;
    viewProgress.done();
    results.setAttribute('aria-busy','false');
    showView(undefined, 'View unavailable');
    reloadAxes('View unavailable');
    failure(e);
    errorBox.append(button('Retry', refresh), button('All photos', () => reset()));
    offerVisualSetup(e,refresh);
  }
}
function reset(id = 0, {preserve = false, push = true} = {}) {
  scope = {view:fresh(id)};
  restoreBar(scope.view);
  labels.clear();
  if (preserve) relax();
  else change(push);
}
// The card checked last. Checking a stack checks its frames too.
function lastChecked() {
  const id = [...selected].at(-1) || 0;
  const row = result?.photos?.find(/** @param {Data} card */ card => card.members?.includes(id));
  return row && members(row).every(member => selected.has(member)) ? row.id : id;
}
function relax(seekChecked = true) {
  const position = filterPosition(seekChecked ? lastChecked() : 0);
  page = 1;
  if (selected.size) dirty = true;
  remember(true);
  void load(Number(position?.photo || 0), null, position);
}
function change(push = true) {
  lostChecks = false;
  page = 1;
  selected.clear();
  remember(push);
  load();
}
// Normal tab clicks, Pages, shortcuts and the command palette all take
// this path. Keep the view in the tab, including refinements absent from
// its shareable URL. A pending saved view always wins over the old scope.
/** @param {string} next */
function openLibraryTool(next) {
  if (tool === next || !tools.has(next) || dialog.open) return;
  if (reviewTools.has(next) && scope && !opening) {
    if (!selected.size && wholeLibrary(next)) return void leaveFor(next);
  }
  if (scope && !opening && ready) {
    saveViewHistory({...history.state,toolSelection:[...selected]});
    tool = next;
    return relax(false);
  }
  tool = next;
  if (opening) { void openSaved(opening); return; }
  if (scope) relax(false);
}
/** @param {boolean} inert */
function setActionsInert(inert) {
  for (const id of ['actionMenu','clearSelection','saveView']) el(id).inert = inert;
}
// Navigation can start as soon as we know the view definition. Until a
// saved view or collection opens, scope holds the old view or a placeholder.
function readSidebar() {
  return scope && !opening && !scope.collection_id ? {scope,signal:cancel.signal} : null;
}
function toolbar() {
  el('library').classList.toggle('lv-map-mode',tool === 'map');
  el('library').classList.toggle('lv-compact',tool !== 'browse');
  document.title = (tools.get(tool) || 'Browse') + ' · Vireo';
  const grid = reviewTools.has(tool) || ['browse','process','export'].includes(tool);
  gridControls(tool,grid);
  showFilters(tool);
  el('library').classList.toggle('lv-browsing',tool === 'browse');
  el('browseShortcuts').hidden = tool !== 'browse';
  chips();
}
/** @param {string} axis @param {Choice|null} choice */
function choose(axis, choice, label = '') {
  if (choice) scope.view.choices[axis] = choice;
  else delete scope.view.choices[axis];
  labels.set(axis, label);
  if (choice) change();
  else relax();
}
/** @param {...string} skip */
function hasFilters(...skip) {
  const {choices,rules,visual} = scope.view;
  // A collection still loading, or one that failed to, is no whole library.
  return !!(scope.collection_id || Object.keys(choices).some(axis => !skip.includes(axis)) ||
    (Array.isArray(rules) ? rules.length : rules) || visual);
}
// Dates offers alternatives to the date selection. Only the other filters,
// the source and a snapshot's fixed membership can narrow that list.
function dateSource() {
  const {view,saved_id:id} = scope;
  const saved = id && catalog.saved.find(/** @param {Data} row */ row => row.id === id);
  if (saved && !view.choices.dates && savedCopy === JSON.stringify(view)) return saved.name;
  const name = saved?.snapshot ? saved.name :
    catalog.origins.find(/** @param {Data} row */ row => row.id === view.source.id)?.name;
  if (!hasFilters('dates')) return name || 'All photos';
  if (name) return name + ' · Filtered';
  return hasFilters('dates','folders') ? 'Filtered photos' : 'Filtered by folder';
}
// True when the tab can open its tool with no review set on the photos of this view.
/** @param {string} name */
function wholeLibrary(name) {
  if (!catalog.tools_read_library || scope.saved_id || scope.view.source.id || hasFilters()) return false;
  // Cull with no review set shows the analysis it last stored, and a
  // Process run on one folder can have written that. It always gets a set.
  if (name === 'cull') return false;
  // ID Conflicts reads one collection, so it needs the one that holds every photo.
  return name !== 'id-conflicts' || !!catalog.whole_collection;
}
// Names a review set after the photos it holds: the saved view, or the filters in use, worded as their chips are.
function viewSummary() {
  const {view, saved_id:id} = scope;
  const saved = id && catalog.saved.find(/** @param {Data} row */ row => row.id === id)?.name;
  if (saved) return saved + (savedCopy === JSON.stringify(view) ? '' : ' (modified)');
  const rules = Array.isArray(view.rules) ? view.rules : view.rules ? [view.rules] : [];
  return [catalog.origins.find(/** @param {Data} row */ row => row.id === view.source.id)?.name,
    ...Object.entries(view.choices).map(([axis, choice]) => chipLabel(axis, choice, labels.get(axis))),
    ...rules.map(describe), view.visual && 'Visually similar to “' + view.visual.prompt + '”'].filter(Boolean).join(', ') || 'All photos';
}

function syncView() {
  const {view, saved_id:id} = scope;
  const filtered = hasFilters();
  const name = id ? catalog.saved.find(/** @param {Data} row */ row => row.id === id && !row.deleted)?.name :
    catalog.origins.find(/** @param {Data} row */ row => row.id === view.source.id)?.name;
  if (id) {
    if (!name) return showView(undefined, 'View unavailable');
    showView(id, savedCopy === JSON.stringify(view) ? '' : name + ' · Modified', name);
  } else {
    showView(undefined, filtered ? (name ? name + ' · Filtered' : 'Filtered photos') : name);
  }
}
function chips() {
  const active = [scope.view.rules || []].flat();
  el('viewMedia').hidden = el('availabilityLabel').hidden = tool !== 'browse';
  input('viewMedia').value = active.find(rule=>rule.field === 'library_media')?.value || '';
  input('onlineOnly').checked = active.some(rule=>rule.field === 'available_photos');
  syncView();
  const bar = el('filterChips');
  bar.replaceChildren();
  for (const [axis, choice] of Object.entries(scope.view.choices)) {
    const chip = button(chipLabel(axis, choice, labels.get(axis)) + ' ×', () => choose(axis, null));
    chip.title = choicePath(axis, labels.get(axis));
    bar.append(chip);
  }
  const rules = scope.view.rules;
  if (rules) {
    const fields = Array.isArray(rules) ? rules : [rules];
    const editable = window.VireoFilter.isReady() ? barIndex(scope.view) : -1;
    fields.forEach((rule,index)=>{
      if (index === editable) return;
      function remove() {
        fields.splice(index,1);
        if (fields.length) scope.view.rules = fields;
        else delete scope.view.rules;
      }
      bar.append(button(describe(rule) + ' ×',()=>{ remove(); relax(); }));
      // Old search chips are indistinguishable from intentional literal
      // metadata filters. Offer to reinterpret one without editing its source.
      if (window.VireoFilter.isReady() && rule.field === 'metadata' && rule.op === 'contains' && typeof rule.value === 'string' &&
          /\s/.test(rule.value) && editable === -1 && !scope.view.visual && !pausedBar()) {
        bar.append(button('Search as separate words',()=>{
          const text = rule.value;
          try { window.VireoSearch.parse(text,{field:'metadata'}); }
          catch (error) { failure(error); return; }
          remove();
          window.VireoFilter.quickSearch(text);
        }));
      }
    });
  }
  if (!window.VireoFilter.isReady() && scope.view.visual) {
    bar.append(node('span', 'Visually similar to “' + scope.view.visual.prompt + '”'));
  }
  if (scope.saved_id && savedCopy !== JSON.stringify(scope.view)) {
    const id = scope.saved_id;
    bar.append(button('Reset saved view', () => openSaved(id)));
  }
  if (scope.saved_id && scope.view.source.id) {
    bar.append(button('Leave saved view', () => reset(scope.view.source.id)));
  } else if (!scope.saved_id && bar.childElementCount) {
    const hasBar = window.VireoFilter.isReady() && (barIndex(scope.view) !== -1 || scope.view.visual || pausedBar());
    const clear = button(hasBar ? 'Clear all filters' : 'Clear filters', () => reset(scope.view.source.id,{preserve:true}));
    clear.title = 'Remove sidebar choices, search and filters. Keep selected photos.';
    bar.append(clear);
  }
}
/** @param {Data} rule */
function refine(rule) {
  const base = scope.view.rules;
  scope.view.rules = [...(Array.isArray(base) ? base : base ? [base] : []), rule];
}
// Until the user picks an order, each view uses its own: oldest first within
// a date, trip or folder, newest first elsewhere. The server decides, since a
// saved view's definition is unknown here until its first page arrives.
let autoSort = true;
for (const key of ['viewSort','viewGroup','viewStacks']) {
  const field = input(key);
  const legacy = key === 'viewStacks' ? 'vireo.browse.stacks' : key === 'viewSort' ? 'vireo.browse.sort' : '';
  const saved = localStorage.getItem('vireo.library.' + key) ?? (legacy && window.VireoViewPreferences.read(legacy));
  if (key === 'viewStacks') field.checked = saved === 'true' || saved === '1';
  else if (saved && field instanceof HTMLSelectElement && [...field.options].some(o => o.value === saved)) {
    field.value = saved;
    if (key === 'viewSort') autoSort = false;
  }
  field.addEventListener('change', () => {
    // Picking the view's own order hands the choice back to each view.
    if (key === 'viewSort') autoSort = ready && field.value === result.default_sort;
    localStorage.setItem('vireo.library.' + key, key === 'viewStacks' ? String(field.checked)
      : key === 'viewSort' && autoSort ? 'auto' : field.value);
    const anchor = anchorCard();
    page = 1;
    remember();
    load(anchor instanceof HTMLElement ? Number(anchor.dataset.photo) : 0);
  });
}


// Confirmed species and predictions are separate choices. Rank only while
// this panel is open, within the same view that will receive the filter.
/** @param {HTMLDetailsElement} section */
function predictions(section) {
  const list = node('div','','lv-list');
  section.append(list);
  let revision = 0;
  async function refresh() {
    const seq = ++revision;
    const current = readSidebar();
    if (!current || !section.open) return;
    const {scope,signal} = current;
    list.textContent = 'Counting predictions…';
    try {
      const data = await request('library/resolve',{...scope,predicted_species:true},signal);
      if (seq !== revision || signal.aborted) return;
      list.textContent = data.species.length ? '' : 'No predictions in this view.';
      let count = 0;
      function more() {
        list.querySelector('.lv-more')?.remove();
        for (const row of data.species.slice(count,count+10)) {
          const line = node('div','','lv-row');
          const pick = button(row.species,() => {
            refine({field:'top_predicted_species',op:'is',value:row.species});
            tool = 'browse';
            change();
          },'lv-grow');
          pick.append(node('small',photoCount(row.count)));
          line.append(pick);
          list.append(line);
        }
        count += 10;
        if (count < data.species.length) list.append(button('Show more',more,'lv-more'));
      }
      more();
    } catch {
      if (seq === revision && !signal.aborted) list.replaceChildren(node('span','Predictions unavailable. '),button('Retry',refresh));
    }
  }
  return refresh;
}

el('findViews').addEventListener('input',savedRows);
function savedRows() {
  // bindPicker handles clicks on [data-view-id] buttons for the whole sidebar,
  // and syncSidebar marks the current view, so the rows need no handler here.
  drawSavedViews(catalog, undefined, () => {}, manage);
  syncSidebar();
}
async function catalogInfo() {
  applyCatalog(await request('library/views'));
}
/** @param {Data} data */
function applyCatalog(data) {
  if (catalog && data.catalog !== catalog.catalog) throw new Error('Catalog changed. Reopen the library.');
  if (!catalog) initSize(data.thumb_default);
  catalog = data;
  el('recentlyDeleted').removeAttribute('disabled');
  populatePicker(catalog.saved);
  savedRows();
  if (scope && !opening) syncView();
}
/** @param {string} action @param {Data|null} row */
async function edit(action,row,name='') {
  const target = row ? {saved_id:row.id,revision:row.revision} : scope;
  const saved = await request('library/views',{...target,action,name,catalog:catalog.catalog});
  dialog.close();
  if (action === 'delete' && row) {
    const current = (opening || scope?.saved_id) === saved.id;
    if (current) reset(0,{push:false});
    applyCatalog({...catalog,saved:catalog.saved.filter(/** @param {Data} item */ item => item.id !== saved.id)});
    const gen = generation;
    window.showToast?.('Deleted view “' + row.name + '”.','info',{
      undo:()=>restoreView(saved,current && gen === generation).catch(failure)
    });
    return;
  }
  await catalogInfo();
  return openSaved(saved.id);
}
/** @param {Data} row @param {boolean} reopen */
async function restoreView(row,reopen) {
  const gen = generation;
  const seq = dialogGeneration;
  await request('library/views',{action:'restore',catalog:catalog.catalog,saved_id:row.id,revision:row.revision});
  await catalogInfo();
  if (reopen && gen === generation && seq === dialogGeneration) return openSaved(row.id);
  window.showToast?.('View restored.','success');
}
async function recentlyDeleted() {
  const seq = panel('Recently deleted');
  const data = await request('library/views?deleted=1',undefined,panelSignal());
  if (seq !== dialogGeneration) return;
  if (data.catalog !== catalog.catalog) throw new Error('Catalog changed. Reopen the library.');
  if (!data.deleted.length) {
    modal.append(node('p','No saved views to restore.'));
    return;
  }
  modal.append(node('p','You can restore a view for 30 days after deleting it. Your photos stay in the library.'));
  for (const row of data.deleted) {
    const line = node('div','','lv-inline');
    const label = node('p',row.name,'lv-grow');
    const expires = window.VireoTime.dateTime(new Date(row.expires * 1000),{dateStyle:'medium',timeStyle:'short'});
    label.append(node('small',(row.snapshot ? 'Snapshot' : 'Live view') + ' · Restore by ' + expires));
    const restore = button('Restore',async () => {
      restore.disabled = true;
      try { await restoreView(row,true); }
      finally { restore.disabled = false; }
    });
    restore.setAttribute('aria-label','Restore ' + row.name);
    line.append(label,restore);
    modal.append(line);
  }
}
el('recentlyDeleted').addEventListener('click',()=>recentlyDeleted().catch(failure));
/** @param {Data} row */
function manage(row) {
  panel(row.name);
  const text = entry('View name',row.name);
  const rename = button('Rename', () => edit('rename',row,text.value));
  const group = entry('Group name',row.group_name || '');
  const move = button('Move to group',()=>edit('group',row,group.value.trim()));
  // Each action applies only what its own field changed, so a button with
  // nothing to apply is disabled, and an emptied group field ungroups.
  const sync = () => {
    rename.disabled = !text.value.trim() || text.value === row.name;
    const target = group.value.trim();
    move.disabled = target === (row.group_name || '');
    move.textContent = target || !row.group_name ? 'Move to group' : 'Ungroup';
  };
  text.addEventListener('input',sync);
  group.addEventListener('input',sync);
  sync();
  const footer = node('div','','lv-dialog-footer');
  footer.append(button(row.pin_order ? 'Unpin' : 'Pin', () => edit('pin',row)),
    button('Duplicate', () => edit('duplicate',row,text.value + ' copy')),
    button('Delete view', () => edit('delete',row),'lv-danger'));
  modal.append(field('Name',text,rename),
    field('Group',group,move),
    footer,node('p','Restore a deleted view within 30 days under Library tools → Recently deleted.','lv-hint'));
}
/** @param {string} label @param {HTMLInputElement} input @param {HTMLButtonElement} action */
function field(label,input,action) {
  const box = node('div','','lv-field');
  const row = node('div','','lv-inline');
  row.append(input,action);
  box.append(node('span',label,'lv-field-label'),row);
  return box;
}
/** @param {number} n */
function photoCount(n) { return n.toLocaleString() + (n === 1 ? ' photo' : ' photos'); }

// The server refuses the same names. Checking here saves a failed request and
// says which of the two is wrong.
/** @param {string} name */
function nameProblem(name) {
  if (!name.trim()) return 'Enter a name for this view';
  if (name.length > 120) return 'This name is ' + name.length + ' characters long. Use 120 or fewer.';
  return '';
}
function saveView() {
  if (!ready) return;
  panel('Save view');
  const text = entry('View name', result.saved?.name || '');
  const actions = node('div','','lv-tools');
  /** @param {string} action */
  const save = action => {
    const problem = nameProblem(text.value);
    if (!problem) return edit(action,null,text.value);
    text.focus();
    throw new Error(problem);
  };
  if (!result.saved?.snapshot) actions.append(button('Save new live view', () => save('create'),'lv-primary'));
  actions.append(button('Save snapshot', () => save('snapshot')));
  text.addEventListener('input', () => el('dialogError').replaceChildren());
  text.addEventListener('keydown', event => {
    if (event.key !== 'Enter' || event.isComposing) return;
    event.preventDefault();
    actions.querySelector('button')?.click();
  });
  if (result.saved && !result.saved.snapshot) actions.append(button('Update ' + result.saved.name, () => edit('update',null)));
  const constraints = Array.from(el('filterChips').querySelectorAll('button'))
    .map(b=>b.textContent || '').filter(s=>s.endsWith(' ×')).map(s=>s.slice(0,-2));
  if (!pausedBar()) {
    for (const chip of document.querySelectorAll('#libraryFilters .vf-chip > span:first-child')) {
      constraints.push(chip.textContent || '');
    }
  }
  modal.append(node('p',result.source + ' · ' + photoCount(result.total) + ' · ' + result.offline.toLocaleString() + ' offline'),
    node('p',constraints.join(' · ')),text,
    node('p','Live views include future matches. Snapshots retain just the photos matching now.'),actions);
  text.focus();
}
el('saveView').addEventListener('click', saveView);


/** @param {number} id */
function media(id, kind='thumbnail') {
  return '/api/library/media/' + catalog.catalog + '/' + id + '/' + kind;
}
/** @type {Element|null} */ let returnCard = null;
let dirty = false;
/** @type {ReturnType<typeof bindGrid> | undefined} */
let gridActions;
const updateInspector = bindInspector(() => ({
  tool,ready:ready && !gridActions?.pending(),scope,result,selected,
}), (action, keywordType) => {
  if (!ready || dirty || dialog.open || tool !== 'browse' || !el('keywordManager').hidden ||
      !['keyword','keyword-remove'].includes(action)) {
    return metadataChanged();
  }
  void checkPendingSync();
  if (keywordType === 'general' && !scope.saved_id && independentOfKeywords(scope.view)) {
    updateInspector();
    reloadAxes();
    return;
  }
  dirty = true;
  const frame = anchorCard()?.closest('.lv-frame');
  void load(Number(frame?.getAttribute('data-photo') || 0), null, 'live', !!frame);
});

// Inspect can fetch another page after deletion without rendering its cards.
/** @param {number} [inspected] */
function reconcile(inspected=0) {
  if (inspecting()) return;
  if (returnCard) gridActions?.returned?.(returnCard);
  const card = returnCard || (inspected ? null : results.querySelector('.lv-frame:focus-within') || anchorCard());
  returnCard = null;
  if (!ready) return;
  if (!dirty && (card || !inspected)) return focusCard(card);
  const anchor = inspected || Number(card?.getAttribute('data-photo') || 0);
  if (result.photos) page = 1;
  return load(anchor, null, undefined, !!card?.matches('.lv-frame'));
}
dialog.addEventListener('close', async () => {
  if (!dialog.open && ready && linkedPhoto && !inspecting()) {
    // A plain photo link has All photos behind it, so closing goes back to
    // the view this tab had. A link into a fixed review set names its photos,
    // and closing keeps them as this tab's view.
    if (scope.view.rules) {
      linkedPhoto = false;
      remember();
      return reconcile();
    }
    const previous = JSON.parse(sessionStorage.getItem(sessionKey()) || 'null');
    if (previous?.scope) {
      restore(previous);
      tool = 'browse';
      // This entry still holds the linked photo's All photos scope. Record
      // the restored view here, since loadFromHistory skips the rewrite.
      remember();
      return loadFromHistory(previous.toolSelection,previous.position).catch(failure);
    }
  }
  if (dialog.open || (!returnCard && !dirty)) return;
  // The grid stays inert while the browser exits native fullscreen.
  await leaveFullscreen();
  if (!dialog.open && (returnCard || dirty)) await reconcile();
});

function afterHistoryChange() {
  void checkPendingSync();
  dirty = true;
  if (!ready) return;
  if (dialog.open) return reopenPanel?.();
  return reconcile();
}

/** @type {Record<string,string>} */
const locations = {reviewed_gps:'Reviewed GPS', exif:'EXIF GPS', assigned:'Assigned map location', none:'No coordinates'};

/** @param {Data} row @param {string} field */
function cardField(row, field) {
  switch (field) {
    case 'location_status': return locations[row.location_status];
    case 'sharpness': return row.sharpness != null && 'Sharpness ' + Math.round(row.sharpness);
    case 'species': return (row.species_labels || row.species)?.join(', ');
    case 'dimensions': return row.width && row.height && row.width + ' × ' + row.height;
    case 'file_size': return row.file_size && window.formatBytes(row.file_size);
    case 'extension': return [...new Set([row.extension,row.companion_extension].filter(Boolean)
      .map(ext => ext.replace(/^\./,'').toUpperCase()))].join(' + ');
    case 'quality_score': return row.quality_score != null && 'Quality ' + row.quality_score.toFixed(2);
    case 'prediction_confidence': {
      const score = 'stack_confidence' in row ? row.stack_confidence : row.prediction_confidence;
      const lead = 'stack_confidence' in row && row.members.length > 1;
      return score != null && (lead ? 'Stack leader ' : 'Species score ') + (score * 100).toFixed(2) + '%';
    }
  }
}

/** @param {Data} row @param {string[] | null} fields */
function cardDetails(row, fields) {
  const offline = row.folder_status === 'missing' && 'Offline';
  const color = row.color_label && row.color_label + ' label';
  if (fields) return [offline, color, ...fields.map(field => cardField(row,field))];
  const choice = row.highlight_count ? (row.tied ? 'Tied for best' : 'Highlight 1') : '';
  return [choice, offline, row.total && photoCount(row.total), row.timestamp?.slice(0,10) || row.last_seen?.slice(0,10), color];
}

/** @param {Data} row */
function cardInfo(row) {
  const info = node('small');
  const fields = row.filename && Array.isArray(catalog.card_fields) ? catalog.card_fields : null;
  // Keep the flag and rating visible even when a long species name gets cut off.
  const flag = (!fields || fields.includes('flag')) && row.flag;
  const picked = flag === 'flagged';
  const suggested = flag === 'rejected' && row.rejection_status === 'suggested';
  const label = picked ? 'Picked' : suggested ? 'Suggested reject' : flag === 'rejected' ? 'Rejected' : '';
  if (label) {
    const style = picked ? 'lv-pick' : suggested ? 'lv-suggested-reject' : 'lv-reject';
    const badge = node('span',label,'lv-card-flag ' + style);
    const icon = node('span',picked ? '⚑' : suggested ? '?' : '✕');
    icon.setAttribute('aria-hidden','true');
    badge.prepend(icon);
    info.append(badge);
  }
  const rating = (!fields || fields.includes('rating')) && Number(row.rating);
  if (rating) {
    const stars = node('span','','lv-card-rating');
    stars.setAttribute('role','img');
    stars.setAttribute('aria-label',rating === 1 ? '1 star' : rating + ' stars');
    stars.append(node('span','★'),' ' + rating);
    info.append(stars);
  }
  const details = cardDetails(row,fields).filter(Boolean).join(' · ');
  if (details) info.append(node('span',details,'lv-card-details'));
  const place = fields?.includes('location_name') && row.location_name;
  if (place) {
    const tag = node('span',place,'lv-card-place');
    const pin = node('span','📍 ');
    pin.setAttribute('aria-hidden','true');
    tag.prepend(pin);
    info.append(tag);
  }
  const capture = row.timestamp && fields?.includes('capture_date') && window.VireoTime.captureDateTime(row.timestamp);
  if (capture) {
    const [day,...clock] = capture.split(' ');
    const time = node('time',day);
    time.dateTime = row.timestamp;
    if (clock.length) time.append(' ',node('span',clock.join(' ')));
    info.append(time);
  }
  info.title = [label,rating && '★ ' + rating,details,place,capture].filter(Boolean).join(' · ');
  return info;
}

// A review can update the displayed rows without starting a new load.
let reviewRevision = 0;
/** @type {import('./keyboard.js').Review} */
function review(ids, edit, {toggle = true} = {}) {
  const signal = cancel.signal;
  // A shortcut for the color a single photo already shows clears it. Explicit
  // menu commands pass toggle:false so they apply the color they name.
  if (toggle && edit.action === 'color_label' && ids.length === 1 && edit.value) {
    const displayed = shownRow(Number(ids[0]))?.marks().color_label
      ?? results.querySelector('[data-photo="' + ids[0] + '"]')?.getAttribute('data-color-label');
    if (displayed === edit.value) edit = {action:'color_label',value:''};
  }
  // Filters edit the scope in place, so compare a snapshot to tell whether the
  // user moved to another view while this edit waited in the write queue.
  const view = JSON.stringify(scope);
  saveReview(scope, ids, edit, () => {
    void checkPendingSync();
    if (JSON.stringify(scope) !== view) return;
    reviewRevision++;
    const targets = new Set(ids);
    // A reload started by an earlier queued edit replaces these cards. Skip the
    // in-place update, but still reconcile below so the grid reflects this write.
    if (!signal.aborted) {
      const cards = results.getElementsByClassName('lv-card');
      const rows = /** @type {Data[]} */ (result.photos || result.groups || []);
      rows.forEach((row, i) => {
        if (!targets.has(row.id)) return;
        row[edit.action] = edit.value;
        if (edit.action === 'flag') row.rejection_status = edit.value === 'rejected' ? 'confirmed' : '';
        const card = cards.item(i);
        if (card) tint(card,row);
        card?.querySelector('small')?.replaceWith(cardInfo(row));
      });
    }
    if (!signal.aborted) selectionStrip();
    const open = Number(dialog.dataset.photoId);
    if (targets.has(open) && shownRow(open)) {
      shownRow(open)?.saved(edit);
      if (edit.action === 'flag') modal.querySelector('.lv-flag-note')?.remove();
    }
    // Membership, leaders and order may have changed. Let an open viewer
    // finish stepping through its photos before rebuilding the grid.
    // A reload since keydown may have read before this write committed.
    if (signal.aborted || scope.view.rules || input('viewSort').value === 'rating' ||
        input('viewStacks').checked || !result.photos) {
      dirty = true;
      if (!dialog.open) void reconcile();
    } else updateInspector();
  });
}

// Inspect and both Edit commands follow the opened stack when a frame
// is visible, and otherwise the grid in its displayed order.
/** @param {number} id @returns {Data[]} */
function photoOrder(id) {
  const rows = result.photos || result.groups || [];
  const cover = rows.find(/** @param {Data} row */ row => row.frames?.some(/** @param {Data} frame */ frame => frame.id === id));
  return cover?.frames || rows;
}
// The grid only retains the batches it has rendered. Ask for ordered IDs,
// without fetching thumbnails or metadata for the rest of the shoot.
/** @param {number} id @param {AbortSignal} signal @param {import('./photo-tools.js').EditorOptions} options */
async function editFromView(id,signal,options) {
  if (!ready || signal.aborted) return;
  const rows = photoOrder(id);
  const partial = rows === result.photos && rows.length < (result.card_total ?? result.total);
  const gen = generation;
  try {
    const ids = partial ? (await request('library/resolve',
      {...scope,...ordering(),ids_only:true,covers_only:true},signal)).ids : rows.map(row=>row.id);
    if (signal.aborted || gen !== generation) return;
    if (partial && !ids.includes(id)) throw new Error('This photo left the view. Refresh before editing.');
    editPhoto(id,ids,selected,options);
  } catch (error) {
    if (!signal.aborted && gen === generation) failure(error);
  }
}
/** @param {number} id */
function inspectPhoto(id) {
  if (!ready || !grid || inspecting() || !result.photos) return false;
  const rows = photoOrder(id);
  const cover = rows !== result.photos;
  const row = rows.find(/** @param {Data} p */ p => p.id === id);
  if (!row) return false;
  const total = cover ? rows.length : result.card_total ?? result.total;
  openInspector(row,rows,total,cover ? 0 : size,grid,cancel.signal,last => {
    returnCard = results.querySelector((cover ? '.lv-frame' : '.lv-card') + '[data-photo="' + last + '"]');
    void reconcile(last);
  });
  return true;
}

/** @param {number} id @param {Data} [row] @param {boolean} [full] */
async function detail(id, row={}, full=false) {
  const seq = panel();
  const signal = panelSignal();
  const buttons = node('div','','lv-tools lv-controls');
  const photos = result.photos || result.groups || [];
  // A card or neighbor passes its own row. Highlight comparisons pass a
  // focus that only names the species group.
  /** @type {Data} */
  const focus = row.cover || row;
  const current = photos.includes(focus) ? focus : photos.find(/** @param {Data} p */ p =>
    p.id === id && (!focus.identity || p.identity === focus.identity));
  const targetCard = current ? results.getElementsByClassName('lv-card').item(photos.indexOf(current)) : null;
  let reopen = () => detail(id, current || focus);
  reopenOnHistoryChange(signal, () => reopen());
  if (current && grid) {
    for (const [label, step, edge] of /** @type {const} */ ([
      ['Previous', -1, grid.previous], ['Next', 1, grid.next],
    ])) {
      const neighbor = () => photos[photos.indexOf(current) + step];
      if (!neighbor() && !edge.more()) continue;
      const move = button(label, async () => {
        if (!neighbor()) {
          move.disabled = true;
          await edge.load();
          move.disabled = false;
        }
        if (seq !== dialogGeneration || !dialog.open) return;
        const target = neighbor();
        if (target) return detail(target.id, target);
        if (edge.more()) throw new Error('Could not load the adjacent photo. Try again.');
        move.remove();
      }, 'lv-' + label.toLowerCase());
      buttons.append(move);
    }
  }
  // A stack member shares the grid position of its cover, never its pixels.
  const member = targetCard?.querySelector('.lv-frame[data-photo="' + id + '"]') || null;
  const card = member || (current?.id === id ? targetCard : null);
  const view = showPhoto({id, buttons, base:media(id, ''), card, filename:member ? member.querySelector('strong')?.textContent || '' : card ? current.filename : '', full, review,
    shown:() => { returnCard = member || targetCard; }});
  if (current && result.photos) {
    const place = position(photos, result.card_total ?? result.total, size, current.id);
    if (place) buttons.prepend(node('span',place.position.toLocaleString() + ' / ' + place.total.toLocaleString(),'lv-position'));
    if (current.id === id || member) view.status.before(button('Inspect', () => inspectPhoto(id), 'lv-inspect'));
  }
  const marksRow = reviewRow(edit => review([id], edit));
  buttons.after(marksRow.row);
  // The grid row is current unless history changed behind the open viewer.
  if (!dirty && result.photos && current?.id === id) marksRow.fill(current);
  const data = await request('library/resolve', {...scope, photo_id:id}, signal).catch(error => {
    // Without a grid thumbnail the failed request was our only source of pixels.
    if (!signal.aborted && dialog.open) {
      view.reveal();
      buttons.append(button('Retry details', () => detail(id, current || focus)));
      failure(error);
    }
    return null;
  });
  if (!data || seq !== dialogGeneration || !dialog.open) return;
  view.resolve(data.filename, data.preview_sizes, data.status === 'missing', data.render_key);
  // A shortcut can finish before this detail request returns.
  const flagNote = marksRow.wrote('flag') ? '' : photoFlagNote(data);
  marksRow.fill(data);
  for (const member of current?.members || []) view.status.before(button('#' + member, () => detail(member,current)));
  const highlights = highlightControls(data, scope, highlightsChanged, media, detail, focus);
  const heading = photoHeading(data, version => editFromView(id,signal,{version,comparison:highlights.comparison()}),
    version => previewAction('export', [id], {version}));
  // Undo and redo reopen this photo through afterHistoryChange. Keep the
  // chosen species and comparison, and the stack row a member came from.
  reopen = () => detail(id, current && current.id !== id ? current :
    {...highlights.comparison(), identity:current?.identity});
  document.addEventListener('vireo:edit-history-changed', () => {
    if (dialog.open) highlightsChanged();
  }, {signal});
  view.title.replaceWith(heading);
  const narrow = node('div','','lv-tools');
  marksRow.row.after(highlights.panel, photoFacts(data), narrow);
  if (flagNote) marksRow.row.after(node('p',flagNote,'lv-flag-note'));
  narrow.after(embedded(data,scope,signal));
  narrowPhoto(narrow,data,id);
}

/** @param {HTMLElement} narrow @param {Data} data @param {number} id */
function narrowPhoto(narrow,data,id) {
  narrow.append(button('Species evidence and predictions…',()=>evidence(scope,id)));
  narrow.append(button('Show in folder',()=>{
    scope = {view:fresh(scope.view.source.id)};
    restoreBar(scope.view);
    labels.clear();
    scope.view.choices.folders = {id:data.folder_id,op:'exact'};
    labels.set('folders',data.path);
    selected.clear();
    tool = 'browse';
    page = 1;
    remember(true);
    load(id);
  }));
  const day = data.timestamp?.slice(0,10);
  if (day) narrow.append(button('Narrow to ' + day,()=>{
    refine({field:'capture_period',op:'under',value:day});
    tool = 'browse'; change();
  }));
  for (const tag of data.tags) narrow.append(button('Narrow to ' + tag.name,()=>{
    refine({field:'keyword_identity',op:'equals',value:tag.identity,label:tag.name});
    tool = 'browse'; change();
  }));
  narrow.after(exportHistory(id, data.status === 'missing' ? undefined :
    row => previewAction('export', [id], {version:row.version?.id,previous:row}).catch(failure)));
}

// Defer the grid reload while the user compares photos in the viewer.
// A write can also finish after the dialog was closed.
let refreshCovers = false;
function highlightsChanged() {
  if (tool !== 'life-list') return;
  refreshCovers = true;
  if (!dialog.open && ready) void load();
}
dialog.addEventListener('close', () => {
  if (refreshCovers && !dialog.open && ready) void load();
});

/** @param {Element} card @param {Data} row */
function tint(card,row) {
  if (row.color_label) card.setAttribute('data-color-label',row.color_label);
  else card.removeAttribute('data-color-label');
}

/** @param {string} identity @param {string} label */
function showKeywordPhotos(identity, label) {
  browseRule({field:'keyword_identity', op:'equals', value:identity, label});
}

/** @param {Data} rule */
function browseRule(rule) {
  refine(rule);
  tool = 'browse';
  change();
}

const keywordMode = 'vireo.library.keywordMode';
async function manageKeywords(name = '') {
  const gen = generation;
  const manager = await keywordManager();
  if (gen !== generation || tool !== 'keywords') return;
  const section = el('keywordManager');
  section.hidden = false;
  localStorage.setItem(keywordMode,'manage');
  section.closest('main')?.scrollTo(0, 0);
  await manager.showManager(name, showKeywordPhotos);
}
el('backToKeywords').addEventListener('click', async () => {
  localStorage.setItem(keywordMode,'browse');
  await load();
  el('toolSummary').querySelector('button')?.focus();
});

/** @param {Data} row */
function card(row) {
  const div = node('article','',row.cover ? 'lv-frame' : 'lv-card');
  div.dataset.photo = String(row.id);
  if (row.filename) div.dataset.filename = row.filename;
  tint(div,row);
  div.toggleAttribute('data-offline',row.folder_status === 'missing');
  const open = button('', () => detail(row.id, row));
  open.addEventListener('click',event=>{
    if (event.detail !== 2 || tool !== 'browse' || !input('inspectOnOpen').checked) return;
    // WebKit does not focus a clicked button. Nested viewer tools need a return target.
    open.focus({preventScroll:true});
    if (inspectPhoto(row.id)) event.stopImmediatePropagation();
  },{capture:true});
  const preview = node('span', '', 'lv-thumbnail');
  const placeholder = node('span', 'Loading thumbnail…');
  const img = node('img');
  img.alt = '';
  img.dataset.thumbnailSrc = media(row.id) + '?v=' + encodeURIComponent(row.render_key);
  img.addEventListener('error', () => { placeholder.textContent = 'Thumbnail unavailable'; });
  img.addEventListener('load', () => {
    placeholder.hidden = true;
    if (row.detections) drawDetections(preview,img,row);
  });
  preview.append(img, placeholder);
  cardBadges(preview,row);
  open.append(preview);
  if (!row.filename || !catalog.card_fields || catalog.card_fields.includes('filename')) {
    const name = row.life_number ? '#' + row.life_number + ' · ' + row.label : row.filename || row.label;
    open.append(node('strong',name));
  } else open.setAttribute('aria-label',row.filename);
  // Chronological Life List cards show when the species first entered this view.
  open.append(cardInfo(row.life_number ? {...row,timestamp:row.first_seen,last_seen:null} : row));
  div.append(open);
  if (row.contenders) {
    div.append(button((row.confirmed ? 'Confirmed' : 'Suggested') + ' · Top ' + row.contenders.length,()=>{
      panel(row.label);
      const strip = node('div','','lv-tools');
      for (const id of row.contenders) {
        const open = button('',()=>detail(id),'lv-contender');
        const image = node('img');
        image.alt = 'Open photo ' + id;
        image.dataset.thumbnailSrc = media(id);
        open.append(image);
        strip.append(open);
      }
      modal.append(strip);
    }));
  } else if (row.identity) {
    const actions = node('div', '', 'lv-tag-actions');
    actions.append(button('View photos', () => {
      if (tool === 'keywords') return showKeywordPhotos(row.identity, row.label);
      refine({field:'species_branch',op:'exact',value:row.identity,workspace_id:null,label:row.label});
      tool='browse';
      change();
    }));
    if (tool === 'keywords') actions.append(button('Manage…', () => manageKeywords(row.label)));
    div.append(actions);
  } else {
    div.addEventListener('contextmenu', event => {
      event.stopPropagation();
      const group = members(row);
      const ids = group.every(id => selected.has(id)) ? [...selected] : group;
      const signal = cancel.signal;
      const edit = (version='') => editFromView(row.id,signal,{version});
      photoMenu(event, ids, row, {
        evidence:()=>ids.length > 1 ? selectionPredictions(scope,ids).catch(failure) : evidence(scope,row.id),
        edit:()=>edit(), versions:()=>editFromView(row.id,signal,{showVersions:true}), copy:()=>createCopy(scope,row.id,signal,edit),
        open:() => inspectPhoto(row.id), review, map:() => showOnMap(ids), mapHint:mapHint(ids,result.photos || []), paste:() => checkEdits(ids), exportPhotos:() => previewAction('export',ids),
        locations:time=>reviewLocations(ids,catalog.active,time),
        details:action => openDetails(ids, action),
        narrow:() => { refine({field:'photo_ids',value:group}); change(); },
      });
    });
    const tick = node('input');
    tick.type = 'checkbox';
    tick.setAttribute('aria-label','Select ' + row.filename);
    checkCard(tick,row,selected);
    div.append(tick);
    if (row.members?.length > 1) div.append(disclosure(row,members(row),{...scope,detections:showBoxes()},cancel.signal,card));
  }
  return div;
}
function activePhotos() {
  if (!ready || el('actionMenu').inert) return [];
  // The shared photo menu records the photo it was opened on (e.g. one
  // Compare image) before calling a page hook; that target wins over the grid.
  const override = nativeMenuPhotoIdsOverride();
  if (Array.isArray(override) && override.length) {
    setNativeMenuPhotoIdsOverride(null);
    return override.slice();
  }
  if (inspecting()) {
    const id = window.vireoLightboxSession.displayedPhotoId();
    return id && id === window.vireoLightboxSession.requestedPhotoId() ? [id] : [];
  }
  if (dialog.open) return dialog.dataset.photoId ? [Number(dialog.dataset.photoId)] : [];
  return gridActions?.targets() ?? [...selected];
}

/** @param {number[]} ids */
function showOnMap(ids) {
  if (!ids.length) return;
  refine({field:'photo_ids',value:ids});
  tool = 'map';
  relax();
}

/** @param {number[]} ids */
async function checkEdits(ids) {
  const signal = cancel.signal;
  const data = await request('library/resolve',{...scope,selection:ids,check_edits:true},signal);
  if (signal.aborted) return false;
  if (!data.editable) throw new Error('All photos must be online to paste edits.');
  return true;
}

/** @param {number[]} ids @param {string} [action] */
function openDetails(ids, action) {
  if (!ready || el('actionMenu').inert || !ids.length || gridActions?.pending()) return;
  const targets = [...ids];
  void runAction(scope,targets,action || '',cancel.signal,()=>previewAction('collection',targets)).catch(failure);
}

function clearChecked() {
  lostChecks = false;
  if (gridActions) return gridActions.clear();
  selected.clear();
  actionLabel();
}
el('clearSelection').addEventListener('click',clearChecked);
new MutationObserver(selectionStrip).observe(dialog, {attributes:true, attributeFilter:['open']});

// The first click of a double-click selects the card and shows the strip,
// which may then sit over that card. Let clicks reach the grid until a
// double-click could no longer follow.
/** @type {ReturnType<typeof setTimeout>|undefined} */ let stripArrival;
function selectionStrip() {
  const strip = el('selectionStrip');
  const wasHidden = strip.hidden;
  // The viewer has its own review row, so the strip steps aside while it is open.
  strip.hidden = tool !== 'browse' || !selected.size || !ready || !!gridActions?.pending() || dialog.open;
  if (strip.hidden) {
    strip.replaceChildren();
    return;
  }
  if (wasHidden) {
    strip.classList.add('lv-arriving');
    clearTimeout(stripArrival);
    stripArrival = setTimeout(() => strip.classList.remove('lv-arriving'), 500);
  }
  const ids = [...selected];
  const marks = reviewRow(menuEdit);
  const rows = (result.photos || []).filter(/** @param {Data} p */ p=>selected.has(p.id));
  const shared = (/** @type {string} */ field) => rows.length === ids.length &&
    rows.every(/** @param {Data} p */ p=>p[field] === rows[0][field]) ? rows[0][field] : null;
  // A mixed selection must not offer to clear everyone's flag as if all rejects were confirmed.
  const flag = shared('flag');
  const status = shared('rejection_status');
  marks.fill({rating:shared('rating'),flag:flag === 'rejected' && !status ? null : flag,
    rejection_status:status, color_label:shared('color_label')});
  const tools = node('div','','lv-tools');
  if (ids.length > 1) tools.append(button('Compare',()=>compare(ids)),button('Burst',()=>burst(ids)));
  tools.append(button('Edit',()=>openDetails(ids,'edit')),button('Export',()=>previewAction('export',ids),'lv-primary'));
  strip.replaceChildren(node('strong',ids.length.toLocaleString() + ' selected'),marks.row,tools);
}

// A short sample follows checks across grid pages without fetching a second
// set of results. The review step still verifies availability and membership.
function targetSamples() {
  const row = node('div','','lv-target-samples');
  row.setAttribute('aria-hidden','true');
  const sample = selected.size ? selected : (result.photos || []).map(/** @param {Data} p */ p=>p.id);
  for (const id of sample) {
    const image = node('img');
    image.alt = '';
    image.addEventListener('error',()=>image.remove());
    image.src = media(id);
    row.append(image);
    if (row.childElementCount === 4) break;
  }
  return row;
}

function processCount() {
  const count = document.getElementById('processTarget');
  count?.parentElement?.querySelector('.lv-target-samples')?.replaceWith(targetSamples());
  if (count) count.textContent = viewSummary() + ' · ' + (selected.size
    ? photoCount(selected.size) + ' selected of ' + result.total.toLocaleString()
    : photoCount(result.available) + ' available' + (result.offline ? ' · ' + result.offline.toLocaleString() + ' offline' : ''));
}

function actionLabel() {
  if (selected.size) lostChecks = false;
  // A reload can snapshot history before pagehide fires.
  const state = history.state;
  if (ready && state?.scope && (selected.size || state.toolSelection?.length || state.lostChecks !== lostChecks)) {
    saveViewHistory({...state,toolSelection:[...selected],lostChecks});
  }
  updateInspector();
  if (tool === 'process') processCount();
  selectionStrip();
  showSelection(selected.size);
  el('clearSelection').hidden = !selected.size && !gridActions?.pending() && tool !== 'browse';
  if (ready && reviewTools.has(tool)) reviewSummary();
}
function reviewSummary() {
  if (startingReview) return el('toolSummary').replaceChildren(reviewStatus);
  const name = tools.get(tool) || '';
  el('toolSummary').replaceChildren(...reviewChoices({
    tool:name, total:result.total, picked:selected.size, whole:wholeLibrary(tool), existing:result.review,
    open:() => leaveFor(tool), start:startReview, resume:() => leaveFor(tool, result.review),
  }));
  const header = node('div','','lv-review-source');
  header.append(node('strong',name),node('span',viewSummary() + ' · ' + photoCount(result.total)));
  if (tool === 'cull' && result.cull) {
    header.append(targetSamples());
    const {masks,scored} = result.cull;
    header.append(node('small',masks.toLocaleString() + ' with subject masks · ' + scored.toLocaleString() +
      ' with quality scores in this view. Start a fixed set to keep these photos together across analysis runs.'));
  }
  if (tool === 'id-conflicts' && !wholeLibrary(tool)) header.append(node('small','Compare models on a fixed set that matches these photos.'));
  el('toolSummary').prepend(header);
}
// One click fixes the photos on screen as a review set and opens the tool on it.
let startingReview = false;
async function startReview(all=false) {
  if (startingReview) return;
  startingReview = true;
  errorBox.hidden = true;
  reviewSummary();
  try { await fixReviewSet(all); }
  finally {
    startingReview = false;
    reviewProgress.done();
    if (ready && reviewTools.has(tool)) reviewSummary();
  }
}
async function fixReviewSet(all=false) {
  // The photos, the name and the tool all belong to the view on screen at the
  // click. Every load of another view, filter or tool advances `generation`.
  const gen = generation, target = tool, ids = all ? [] : [...selected];
  const expected = ids.length || result.total;
  const description = photoCount(expected) + ' for ' + tools.get(target);
  reviewProgress.start('Preparing ' + description + '…');
  const name = reviewSetName((ids.length ? photoCount(ids.length) + ' from ' : '') + viewSummary(), result.review?.name);
  const data = await request('library/preview',{...scope,action:'collection',...(ids.length ? {selection:ids} : {})});
  // The user moved on while the photos were being fixed, so nothing is made.
  if (gen !== generation) return;
  if (!data.token || data.count !== expected) {
    void load();
    throw new Error('These photos changed. Check the grid, then start the review again.');
  }
  reviewProgress.start('Saving the review of ' + description + '…');
  const created = await request('library/collections',{action:'collection',token:data.token,name});
  if (leaveFor(target, created, {gen})) return;
  // The set was saved after the user moved on. They stay where they are, and
  // a review tab reloads so it offers to continue this set.
  window.showToast?.('Saved the review set ' + name + '. Find it under Library tools → Reopen review.', 'info');
  if (reviewTools.has(tool) && scope && !opening) void load(Number(anchorCard()?.dataset.photo || 0));
}
function comparisonPhotos() {
  const {choices,source} = scope.view;
  if (!hasFilters() && !source.id && !scope.saved_id) return 'all photos in your Library';
  if (!choices.dates) return 'photos in this view';
  if (choices.dates.op === 'under') return 'photos from ' + dateLabel(choices.dates);
  return 'photos in this view (' + dateLabel(choices.dates) + ')';
}

// Let the user reach every point without asking Leaflet to draw the whole library.
function mapBatches() {
  if (result.located <= result.limit) return;
  const batches = node('select');
  batches.setAttribute('aria-label','Photos plotted on map');
  for (let start=0; start<result.located; start+=result.limit) {
    const end = Math.min(result.located,start+result.limit);
    batches.add(new Option('Plot ' + (start+1).toLocaleString() + '–' + end.toLocaleString()));
  }
  batches.selectedIndex = page-1;
  batches.addEventListener('change',()=>{
    page = batches.selectedIndex+1;
    remember();
    void load();
  });
  el('toolSummary').append(batches);
}

/** @param {GridPosition} [position] */
function render(position) {
  const total = result.card_total ?? result.total;
  const status = el('toolSummary');
  results.replaceChildren();
  results.className = '';
  status.replaceChildren();
  resetScroll();
  actionLabel();
  if (tool === 'dashboard') {
    showDashboard(result,scope,cancel.signal,browseRule,media,detail,() => openLibraryTool('browse'),
      ()=>openLibraryTool('process'));
    return;
  }
  if (tool === 'inaturalist') return showComparison(results,scope,cancel.signal,comparisonPhotos());
  if (tool === 'map') {
    mapFilters(status,scope,cancel.signal,choose,change,relax);
    return mapView(result,detail,cancel.signal,media,()=>{
      for (const field of ['has_reviewed_gps','has_gps','has_coord_location_keyword']) {
        refine({field,op:'is',value:0});
      }
      tool='browse';
      change();
    });
  }
  if (tool === 'keywords') {
    const modes = node('div','','lv-keyword-modes');
    modes.append(node('strong','Browse tags'),button('Manage keywords',()=>manageKeywords()),
      node('span',total.toLocaleString() + ' tags used in this view'));
    status.append(modes);
    if (localStorage.getItem(keywordMode) === 'manage') void manageKeywords().catch(failure);
  }
  const lifeHandled = tool === 'life-list' &&
    lifeControls(result,scope,cancel.signal,browseRule,() => { page=1; remember(); void load(); });
  const note = missingTagNote(tool, scope.view);
  if (note) status.append(node('p', note));
  if (lifeHandled) {
    el('sizeLabel').hidden = true;
    return;
  }
  if (tool === 'export') status.append(button('Preview export…',()=>previewAction(tool),'lv-primary'));
  if (tool === 'process') {
    const plan = node('section','','lv-plan');
    plan.id = 'processWorkspace';
    const head = node('div','','lv-plan-head');
    const target = node('span');
    target.id = 'processTarget';
    const preview = button('Preview process…',()=>previewAction('process'));
    preview.disabled = true;
    head.append(node('h2','Process'),target,node('div','','lv-target-samples'),preview);
    plan.append(head);
    status.prepend(plan);
    processWorkspace(plan,cancel.signal,preview,()=>previewAction('process',[...selected],{reviewNow:true}));
    processCount();
    status.append(button('Library subject evidence',()=>location.assign('/pipeline#subjectCounts')),
      button('Collections, labels and maintenance…',()=>location.assign('/pipeline?from=library')));
  }
  results.className = tool === 'cull' ? 'lv-grid lv-cull' : 'lv-grid';
  grid = showGrid({data:result, page, size, signal:cancel.signal, card,
    read:(index,anchor) => readPage(scope, index,anchor,false),
    videos:result.videos?.clips.length ? videoTiles({clips:result.videos.clips, ...ordering(), info:cardInfo, play:playVideo,
      named:!catalog.card_fields || catalog.card_fields.includes('filename')}) : undefined,
    remember:index => {
      if (page !== index) { page = index; remember(); }
    },
  });
  const signal = cancel.signal;
  gridActions = bindGrid({grid, rows:result.photos || result.groups, photos:!!result.photos,
    signal, selected, changed:actionLabel, review, open:(row, full) => detail(row.id,row,full),
    inspect:inspectPhoto,
    read:async () => (await request('library/resolve',{...scope,ids_only:true,...ordering()},signal)).ids,
  });
  if (position) void grid.restore(position);
  if (!results.childElementCount && tool === 'browse' && !result.total &&
      !scope.saved_id && !scope.view.source.id && !hasFilters()) {
    const empty = node('div','','lv-empty');
    const link = node('a','Add photos');
    link.href = '/import';
    empty.append(node('h2','Your library is empty'),node('p','Import photos to browse by date, place and taxon.'),link);
    results.append(empty);
  }
  if (!results.childElementCount) {
    const empty = node('div','','lv-empty');
    empty.append(node('p','No matching photos in this view.'));
    if (hasFilters()) empty.append(button('Show all photos',()=>reset(scope.view.source.id)));
    results.append(empty);
  }
}
function ordering() {
  return {sort:input('viewSort').value, group:input('viewGroup').value, stacks:input('viewStacks').checked};
}
// The clips of a view come whole with its first batch of photos.
/** @param {Data} target @param {number} index */
function readPage(target, index, anchor=0, videos=true) {
  return request('library/resolve', {...target, detections:showBoxes(), tool:reviewTools.has(tool) ? 'review' : tool,
    ...(tool === 'cull' ? {review_tool:tool} : {}),
    preview:tool === 'inaturalist', ...(videos && tool === 'browse' ? {videos} : {}), size, page:index, ...(anchor ? {anchor} : {}),
    ...ordering(), ...(autoSort ? {sort:'auto'} : {}), ...(tool === 'life-list' ? lifeOrdering() : {})}, cancel.signal, window.Vireo.api.searchLaneHeaders('library-grid',generation));
}
// A whole-view selection can be larger than the request body limit.
function selectionToCheck() {
  return selected.size && selected.size <= 1000 ? [...selected] : undefined;
}
/** @param {Data} data */
function showCoverage(data) {
  const coverage = el('coverage');
  if (!['browse','dashboard'].includes(tool) && !scope.view.visual) {
    coverage.title = '';
    coverage.textContent = photoCount(data.total);
    if (tool !== 'map') coverage.append(' · ' + data.available.toLocaleString() + ' available');
    if (data.offline) coverage.append(' · ' + data.offline.toLocaleString() + ' offline');
    return;
  }
  coverage.title = data.visual_search ? 'Visual search uses ' + data.model + '.' : '';
  const available = data.available.toLocaleString() + ' available · ';
  const offline = data.offline.toLocaleString() + ' offline · ';
  coverage.textContent = tool === 'dashboard' ? available + (data.offline ? offline : '') :
    photoCount(data.total) + ' · ' + available + offline;
  const videos = videoSummary(data.videos, input('viewSort').value, input('viewGroup').value);
  if (videos) {
    const manage = button(videos, () => el('openVideos').click(), 'lv-visual-setup');
    manage.title = 'Manage videos';
    coverage.append(manage, ' · ');
  }
  const line = visualSearchStatus(data).line;
  const counts = data.coverage || data;
  if (!data.visual_search || counts.indexed < (counts.candidates ?? data.total)) {
    const setup = button(line, () => visualSetup(refresh), 'lv-visual-setup');
    setup.title = data.visual_search ? 'Index more photos with ' + data.model : 'Set up visual search';
    coverage.append(setup);
  } else coverage.append(line);
}
/** @typedef {{photo:string, group?:string, top:number, column?:number}} GridPosition */
/** @param {Data[]} photos @param {number} anchor @param {boolean} expand @param {boolean} focus */
function restoreCard(photos, anchor, expand, focus) {
  const target = photos.find(p => p.id === anchor || p.members.includes(anchor));
  const card = target && results.querySelector('[data-photo="' + target.id + '"]');
  if (!card) return;
  // Removing a filter anchors the grid while the user keeps editing the rule.
  if (focus && !el('vireoFilterBar').contains(document.activeElement)) focusCard(card);
  const stack = card.querySelector('.lv-stack');
  if ((expand || target.id !== anchor) && stack instanceof HTMLDetailsElement) {
    stack.dataset.restoreFrame = String(anchor);
    stack.open = true;
  }
}

/** @param {Data} target */
async function readEditedPage(target) {
  const signal = cancel.signal;
  const start = editPosition(id => !selected.has(id));
  const data = await readPage(target, start?.page || page, Number(start?.photo || 0));
  if (signal.aborted) return data;
  const now = editPosition(id => !selected.has(id));
  if (now && now.page !== start?.page && now.page !== data.page) {
    return readPage(target,now.page,Number(now.photo));
  }
  return data;
}

// A cover can stop matching while other checked frames move to another
// page. Choose one survivor from that same stack, with at most one new read.
/** @param {number[]} ids @param {number} anchor */
function reconcileChecks(ids, anchor) {
  const wasChecked = selected.has(anchor);
  const visible = new Set(ids);
  const before = selected.size;
  for (const id of selected) if (!visible.has(id)) selected.delete(id);
  if (selected.size < before) {
    lostChecks = !selected.size;
    window.showToast?.(selected.size.toLocaleString() + ' of ' + before.toLocaleString() +
      ' selected photos still match this view.', 'warning');
  }
  // Restoring focus to the scroll anchor would make it an edit target
  // when none of the checked photos survived the filter.
  if (!selected.size) return 0;
  if (!wasChecked || selected.has(anchor)) return anchor;
  const stack = result?.photos?.find(/** @param {Data} row */ row => row.id === anchor || row.members?.includes(anchor));
  return stack?.members?.find(/** @param {number} id */ id => selected.has(id)) || anchor;
}

// A flag or rating can remove the last match on this page. Group queries
// may only know their full count when at least one card was returned.
/** @param {Data} data @param {number} index */
function fallbackPage(data, index) {
  const current = data.page || index;
  if (current <= 1 || (data.photos || data.groups)?.length !== 0) return 0;
  return Math.max(1, Math.min(current - 1, Math.ceil((data.card_total ?? data.total) / size)));
}

/** @param {number} [anchor] @param {Data|null} [initial] @param {GridPosition|'live'} [position] */
async function load(anchor=0, initial=null, position=undefined, expand=false, focus=true) {
  const gen = ++generation;
  retryGrid = undefined;
  const video = focusedVideo();
  refreshCovers = false;
  // Validate small selections against the same read snapshot as the page.
  const reconciling = dirty;
  const checkSelection = reconciling && selected.size;
  const within = checkSelection && selectionToCheck();
  opening = 0;
  el('keywordManager').hidden = true;
  cancel.abort();
  grid = undefined;
  dirty = false;
  returnCard = null;
  gridActions = undefined;
  cancel = new AbortController();
  dialog.close();
  ready = false;
  updateInspector();
  errorBox.hidden = true;
  results.inert = true;
  results.setAttribute('aria-busy','true');
  el('selectionStrip').hidden = true;
  el('earlierResults').replaceChildren();
  el('laterResults').replaceChildren();
  el('toolSummary').replaceChildren();
  el('coverage').replaceChildren();
  window.VireoFilter.setResultTotal(null);
  if (!initial) viewProgress.start('Loading photos…');
  setActionsInert(true);
  toolbar();
  reloadAxes(scope.collection_id ? 'Opening collection…' : '');
  try {
    const query = within ? {...scope,retain:within} : scope;
    let data = initial || await (position === 'live' ? readEditedPage(query) : readPage(query, page, anchor));
    if (gen !== generation) return;
    if (checkSelection) {
      const ids = data.retained ?? (await request('library/resolve',{...scope,ids_only:true},cancel.signal)).ids;
      if (gen !== generation) return;
      const requested = anchor;
      anchor = reconcileChecks(ids, anchor);
      if (anchor && anchor !== requested && !data.photos?.some(/** @param {Data} row */ row =>
        row.id === anchor || row.members.includes(anchor))) {
        data = await readPage(scope, 1, anchor);
        if (gen !== generation) return;
      }
    }
    for (let earlier = fallbackPage(data,page); earlier; earlier = fallbackPage(data,page)) {
      page = earlier;
      remember();
      data = await readPage(scope, page);
      if (gen !== generation) return;
    }
    if (scope.collection_id) {
      scope = {view:data.view};
      restoreBar(scope.view);
      remember();
      // The toolbar was drawn before the collection's rules were known.
      chips();
      reloadAxes();
    }
    if (data.page && data.page !== page) { page = data.page; remember(); }
    result = data;
    if (autoSort) input('viewSort').value = data.default_sort;
    el('libraryFilters').inert = false;
    window.VireoFilter.setResultTotal(data.total);
    window.VireoFilter.setVisualInfo(data.coverage);
    showCoverage(data);
    ready = true;
    el('reopenReview').removeAttribute('disabled');
    viewProgress.done();
    // Selection validation can drop the very card that was at the top.
    // Measure against the old DOM using the IDs that survived the edit.
    const place = position === 'live' ? survivingPosition(data.photos,page) : position;
    render(place);
    if (tool === 'map') mapBatches();
    results.inert = false;
    results.setAttribute('aria-busy','false');
    setActionsInert(false);
    if (focus && anchor && data.photos) restoreCard(data.photos, anchor, expand, position !== 'live');
    focusVideo(video, position === 'live' && !place);
    if (pendingSave) { pendingSave = false; saveView(); }
    // A queued review edit finished while this page was loading. Reload again
    // so the grid reads after that write instead of keeping the earlier state.
    if (dirty && !dialog.open) void reconcile();
  } catch (error) {
    if (gen !== generation) return;
    el('libraryFilters').inert = false;
    // A later user navigation supersedes the retry, even if it also failed.
    if (reconciling) retryGrid = {generation:gen, anchor:anchor || 0};
    if (scope.collection_id) reloadAxes('Collection unavailable');
    results.setAttribute('aria-busy','false');
    viewProgress.fail(results.childElementCount ? 'Couldn’t update photos. Previous results are dimmed.' : 'Couldn’t load photos.');
    failure(error);
    errorBox.append(button('Retry',refresh),button('Clear view',()=>reset()));
    offerVisualSetup(error,refresh);
  }
}
// Ignore the commit token and the one-time selection check when comparing
// snapshots. A background job can write to the catalog without changing a card.
/** @param {Data} data */
function gridSnapshot(data) {
  return JSON.stringify({...data, catalog_revision:undefined, retained:undefined});
}

function refreshTarget() {
  const position = grid ? savePosition() : undefined;
  // Ignore a focused photo the user has scrolled away from.
  const active = document.activeElement?.closest('[data-photo]');
  const focused = onScreen(active) ? active : null;
  const anchor = Number(focused?.getAttribute('data-photo') || position?.photo || 0);
  return {position, focused, anchor, page};
}

/** @param {boolean} [automatic] */
async function refresh(automatic = false) {
  const gen = generation;
  const data = await request('library/views');
  if (gen !== generation || (automatic && !idleBrowse())) return;
  if (!automatic) applyCatalog(data);
  if (opening) return openSaved(opening, false);
  if (selected.size) dirty = true;
  if (scope?.saved_id) {
    const id = scope.saved_id;
    const row = data.saved.find(/** @param {Data} r */ r => r.id === id);
    if (!row || row.deleted || row.revision !== scope.revision) {
      if (automatic) applyCatalog(data);
      if (automatic && (pausedBar() || savedCopy !== JSON.stringify(scope.view))) {
        failure(new Error('This saved view changed. Reopening it will clear your temporary filters.'));
        errorBox.append(button('Reopen view', refresh));
        return;
      }
      return openSaved(id,false);
    }
  }
  const target = refreshTarget();
  if (!automatic) return load(target.anchor, null, target.position, false, !!target.focused);

  // Keep the current grid interactive until the replacement is ready. An edit,
  // selection, dialog or scroll during the read takes precedence over the poll.
  const revision = reviewRevision;
  let index = target.page;
  let next = await readPage(scope,index,target.anchor);
  const currentView = () => gen === generation && idleBrowse() && revision === reviewRevision;
  for (let earlier = fallbackPage(next,index); earlier; earlier = fallbackPage(next,index)) {
    if (!currentView()) return;
    index = earlier;
    next = await readPage(scope,index);
  }
  if (!currentView()) return;
  const current = refreshTarget();
  if (current.page !== target.page || current.focused !== target.focused ||
      current.position?.photo !== target.position?.photo) return;
  const fieldsChanged = JSON.stringify(catalog.card_fields) !== JSON.stringify(data.card_fields);
  applyCatalog(data);
  if (!fieldsChanged && next.photos.length === result.photos.length && gridSnapshot(next) === gridSnapshot(result)) {
    result.catalog_revision = next.catalog_revision;
    // Counts outside the grid can change even when the cards match.
    reloadAxes();
    updateInspector();
    return;
  }
  await load(current.anchor, next, current.position, false, !!current.focused);
}


/** @param {string} action @param {number[]} [ids]
 * @param {{version?:string,previous?:Data,edit?:import('./keyboard.js').Edit,wholeConfirmed?:boolean,reviewNow?:boolean}} [options] */
async function previewAction(action,ids=[...selected],options={}) {
  const {version,previous,edit,wholeConfirmed,reviewNow} = options;
  if (!ready) return;
  if (!ids.length && lostChecks && !wholeConfirmed) {
    panel('Selection changed');
    modal.append(node('p','None of the photos you checked still match this view. Select photos again or preview the entire view.'));
    if (result.total) modal.append(button('Preview all ' + photoCount(result.total),
      () => previewAction(action,[],{...options,wholeConfirmed:true})));
    return;
  }
  const seq = panel('Review targets');
  const targets = {...scope,action,
    ...(ids.length ? {selection:ids} : {}), ...(version ? {version_id:version} : {})};
  const data = await request('library/preview',targets);
  if (seq !== dialogGeneration || !dialog.open) return;
  const job = action === 'export' || action === 'process';
  modal.append(node('p',data.count + (data.count === 1 ? ' photo · ' : ' photos · ') + data.offline + (job ? ' offline skipped' : ' offline included')));
  if (!data.count) return;
  if (data.blocked) {
    modal.append(node('p',filesMoving));
    return;
  }
  if (!data.token || (ids.length && data.count + (job ? data.offline : 0) !== ids.length)) {
    throw new Error('Selection changed. Select the photos again.');
  }
  if (edit) return confirmEdit(seq,data,edit);
  if (!job) return createSet(data);
  return jobSettings(action, data, previous, targets, undefined, reviewNow);
}
// An edit to the whole view or a large selection states its target count and
// waits for this button. The manifest token fixes that set of photos.
/** @param {number} seq @param {Data} data @param {import('./keyboard.js').Edit} edit */
function confirmEdit(seq,data,{action,value}) {
  const submit = button(editLabel({action,value}) + ' on ' + photoCount(data.count),async () => {
    submit.disabled = true;
    try {
      await request('batch/' + action,{library_manifest:data.token,[action]:value === '' ? null : value});
      if (seq === dialogGeneration && dialog.open) { void checkPendingSync(); selected.clear(); await load(); }
      else metadataChanged();
    } finally { submit.disabled = false; }
  },'lv-primary');
  modal.append(node('p','Shared photo metadata changes everywhere. Undo is recorded with these settings.'),submit);
}
/** @param {Data} data */
function createSet(data) {
  const name = entry('Collection name',result.saved?.name || '');
  const submit = button('Create collection',async () => {
    submit.disabled = true;
    try {
      const created = await request('library/collections',{action:'collection',token:data.token,name:name.value});
      if (!submit.isConnected || !dialog.open) return;
      panel('Created ' + name.value);
      if (reviewTools.has(tool)) {
        modal.append(button('Open collection in ' + tools.get(tool),()=>leaveFor(tool, created),'lv-primary'));
      }
      modal.append(button('Open collection in Browse',()=>browseCollection(created.collection,created.review)));
    } finally { submit.disabled = false; }
  },'lv-primary');
  modal.append(node('p','Save these photos as a fixed collection. New matches stay out.'),name,submit);
}
// The native command says “Export Selected Photos”. An empty selection
// must not silently turn into a request to inspect every original.
function openLibraryExport() {
  if (!ready || dialog.open) return;
  const ids = [...selected];
  if (ids.length) return previewAction('export',ids).catch(failure);
  panel('Export photos');
  modal.append(node('p', 'No photos selected. Select photos in Browse or preview the entire view.'));
  if (result.total) modal.append(button('Preview all ' + photoCount(result.total), () => previewAction('export',[],{wholeConfirmed:true})));
}
// A rating, flag or color chosen in the menu changes up to this many checked
// photos at once. A larger selection, or the whole view, confirms its count first.
const directEditLimit = 100;
/** @param {import('./keyboard.js').Edit} edit */
function menuEdit(edit) {
  const ids = [...selected];
  if (ids.length && ids.length <= directEditLimit) return review(ids,edit,{toggle:false});
  return previewAction(edit.action,ids,{edit});
}
el('actionMenu').addEventListener('click', () => {
  if (!ready) return;
  const ids = [...selected];
  const hint = mapHint(ids,result.photos || []);
  /** @type {[string, (() => unknown)?, {disabled?:boolean, disabledHint?:string, danger?:boolean}?][]} */
  const commands = [['Export…',()=>previewAction('export')],['Process…',()=>previewAction('process')],
    ['Fixed collection…',()=>previewAction('collection')]];
  if (ids.length) commands.push([''],['Show only selected photos',()=>{ refine({field:'photo_ids',value:ids}); relax(); }],
    ['Name locations from GPS',()=>reviewLocations(ids,catalog.active,false)],
    ['Group missing GPS by time',()=>reviewLocations(ids,catalog.active,true)]);
  if (ids.length > 1) for (const {label,onClick,disabled,disabledHint} of composites(ids)) {
    commands.push([label,onClick,{disabled,disabledHint}]);
  }
  const single = ids[0];
  if (ids.length === 1 && single && result.photos) {
    const signal = cancel.signal;
    const edit = (version='')=>editFromView(single,signal,{version});
    commands.push(['Create virtual copy',()=>createCopy(scope,single,signal,edit)],['View versions',()=>editFromView(single,signal,{showVersions:true})]);
  }
  if (ids.length > 1) commands.push(['Compare in pairs',()=>compare(ids)],['Review as a burst',()=>burst(ids)]);
  if (ids.length) commands.push([ids.length > 1 ? 'Rank these photos' : 'Rank this burst',()=>rank(ids)],
    ['Add keyword…',()=>openDetails(ids,'keyword')],['Add to collection…',()=>openDetails(ids,'collection')],
    ['Set photo pin…',()=>openDetails(ids,'pin')],
    ['Adjust capture time…',()=>openDetails(ids,'time')],
    ['Details and metadata…',()=>openDetails(ids)],
    // The same command as the photo menu, off for the same reason.
    ['Show on map',()=>showOnMap(ids),{disabled:!!hint,disabledHint:hint}],
    ['Edit selected photos…',()=>openDetails(ids,'edit')],
    ['Prepare full-resolution files',()=>openDetails(ids,'prepare')],
    [deleteLabel(ids),()=>openDetails(ids,'delete'),{danger:true}],[''],
    ['Clear selection',clearChecked]);
  openActions(ids.length ? ids.length === 1 ? '1 selected photo' : ids.length.toLocaleString() + ' selected photos'
    : 'All ' + photoCount(result.total) + ' in view', menuEdit, commands);
});

/** @param {number[]} [checked] */
async function loadFromHistory(checked = history.state?.toolSelection, position = history.state?.position, focus = 0) {
  const editor = history.state?.editorReturn;
  const back = editor || history.state?.detailsReturn;
  if (back?.selected?.length) dirty = true;
  // Leaving for the editor fires pagehide, which saves the grid position
  // and its batch. Fall back to anchoring on the edited photo without one.
  remember(false, false, !!history.state?.scope && !back);
  selected.clear();
  if (!back && checked?.length) {
    for (const id of checked) selected.add(id);
    dirty = true;
  }
  if (!input('viewSort').value) input('viewSort').value = 'date_desc';
  if (back) {
    // Native form restoration can use the wrong select when the sidebar
    // is still being rebuilt. Use the ordering of the grid we left.
    input('viewSort').value = back.sort;
    input('viewGroup').value = back.group;
    input('viewStacks').checked = back.stacks;
    for (const id of back.selected) selected.add(id);
  }
  const loading = load(focus || (position ? 0 : back?.id || 0), null, focus ? undefined : position);
  const gen = generation;
  await loading;
  if (!editor || gen !== generation || !ready || dialog.open) return;
  if (!position) {
    const main = el('library').querySelector('main');
    if (main && back.top != null) main.scrollTop = back.top;
  }
  await detail(back.id, back.comparison).catch(failure);
}

/** @param {number} id @param {Scope|null} linked */
async function openLinkedPhoto(id, linked = null) {
  if (!Number.isSafeInteger(id) || id <= 0) throw new Error('Invalid photo link.');
  if (query.has('catalog') && query.get('catalog') !== catalog.catalog) throw new Error('Photo belongs to another catalog.');
  /** @type {Scope} */
  const target = linked || {view:fresh()};
  if (query.has('library_review')) {
    // The link names one fixed review set. Check the photo is in it before
    // the grid shows anything, so a stale link never opens other photos.
    target.collection_id = Number(query.get('collection_id'));
    target.review_token = query.get('library_review') || '';
    await request('library/resolve',{...target,selection:[id],browse_rules:true});
  }
  tool = 'browse';
  linkedPhoto = sessionStorage.getItem('vireo.library.active') === catalog.catalog && !!sessionStorage.getItem(sessionKey());
  scope = target;
  restoreBar(scope.view);
  remember();
  const loading = load(id);
  const gen = generation;
  await loading;
  if (gen !== generation || !ready) return;
  const row = result.photos.find(/** @param {Data} p */ p => p.id === id || p.members.includes(id));
  if (!row) throw new Error('This photo is no longer in the library.');
  const action = query.get('photo_action');
  if (action && ['keyword','location','collection'].includes(action)) return openDetails([id], action);
  if (action === 'export') return previewAction('export',[id]);
  await detail(id,row);
}

async function reviewSpeciesExport() {
  const raw = sessionStorage.getItem('vireo.species.export');
  sessionStorage.removeItem('vireo.species.export');
  const transfer = JSON.parse(raw || 'null');
  const ids = transfer?.photo_ids;
  // An empty selection has a different meaning in Library (the entire view).
  if (!ready || !transfer || transfer.key !== query.get('species_export') || transfer.catalog !== catalog.catalog
      || !Array.isArray(ids) || !ids.length || !ids.every(id => Number.isSafeInteger(id) && id > 0)) {
    throw new Error('The export selection is unavailable. Reopen Export photos in Highlights.');
  }
  await previewAction('export', ids);
}

async function start() {
  bindPicker(chooseView);
  // The saved expression belongs to the view. Fetch the grid even if the
  // field registry is slow or unavailable, keeping the controls inert until ready.
  const bar = el('vireoFilterBar');
  bar.inert = true;
  initBar(() => scope, reason => {
    if (opening || !scope) return;
    if (['filterRemoved','quickSearchCleared','filtersCleared','filtersPaused'].includes(reason || '')) relax();
    else change();
  }).then(() => {
    bar.inert = false;
    if (ready) chips();
  }).catch(() => {
    bar.hidden = true;
    el('libraryFilters').append(node('span','Search filters couldn’t load. '), button('Reload filters',()=>location.reload()));
    if (ready) chips();
  });
  showFilters(tool);
  await catalogInfo();
  reloadAxes = bindAxes({
    manageFolder:(id,path,anchor,filter)=>folderMenu(id,path,anchor,filter,()=>reset(),cancel.signal).catch(failure),
    read:readSidebar, choose, labels, chips, sessionKey, dateSource,
  }, predictions);
  const stored = sessionStorage.getItem(sessionKey());
  let position;
  /** @type {number[]|undefined} */ let checked;
  const linked = history.state?.scope ? null : linkedScope(query,fresh());
  if (history.state?.scope) restore(history.state);
  else if (query.has('library_selection')) {
    // Older tabs passed the selection separately so URLs never contained a large batch.
    const raw = sessionStorage.getItem('vireo.browse.transfer');
    const batch = history.state?.librarySelection || (raw && JSON.parse(raw));
    const ids = batch?.ids;
    if (!batch?.key || batch.key !== query.get('library_selection') || batch.scope?.view?.catalog !== catalog.catalog ||
        (ids !== undefined && (!Array.isArray(ids) || !ids.length || !ids.every(Number.isSafeInteger)))) {
      throw new Error('This temporary selection has expired. Select the photos again in Browse.');
    }
    await request('library/resolve',{...batch.scope,selection:ids,browse_rules:true});
    scope = batch.scope;
    if (ids) {
      checked = ids;
      refine({field:'photo_ids',value:ids});
    }
    restoreBar(scope.view);
  } else if (query.has('photo_id')) return openLinkedPhoto(Number(query.get('photo_id')),linked);
  else if (query.has('view')) {
    if (query.has('catalog') && query.get('catalog') !== catalog.catalog) throw new Error('View belongs to another catalog.');
    await openSaved(Number(query.get('view')),false);
    if (openHighlights && scope?.saved_id) leaveFor('highlights', null, {replace:true});
    return;
  } else if (query.get('source') === 'filters') {
    const raw = sessionStorage.getItem('vireo.library.transfer');
    sessionStorage.removeItem('vireo.library.transfer');
    if (!raw) throw new Error('Reopen this view from Browse.');
    transfer(JSON.parse(raw));
    restoreBar(scope.view);
  } else if (linked) {
    scope = linked;
    restoreBar(scope.view);
  } else if (query.get('source') === 'library') scope = {view:fresh()};
  else if (sessionStorage.getItem('vireo.library.active')) {
    if (!stored || sessionStorage.getItem('vireo.library.active') !== catalog.catalog) throw new Error('Choose a source for this catalog.');
    const destination = tool;
    const saved = JSON.parse(stored);
    restore(saved);
    checked = saved.toolSelection;
    tool = destination;
    if (destination === saved.tool) position = saved.position;
    else page = 1;
  } else scope = {view:fresh()};
  if (openHighlights) return leaveFor('highlights', null, {replace:true});
  // A review tab reached from another page opens its tool on the whole library,
  // as a click on that tab here does. An entry already in history shows the grid.
  if (!history.state?.scope && !checked?.length && reviewTools.has(tool) && wholeLibrary(tool)) return leaveFor(tool, null, {replace:true});
  const focus = !history.state?.scope && tool === 'browse' ? Number(query.get('focus')) : 0;
  await loadFromHistory(checked, position, Number.isSafeInteger(focus) && focus > 0 ? focus : 0);
  if (query.has('species_export')) return reviewSpeciesExport().catch(failure);
  if (query.get('folders') === 'add') await openFolderDraft();
  else if (query.has('folders') || query.get('panel') === 'folder') await libraryFolders();
  else if (query.get('panel') === 'collections') await smartCollections(browseCollection,'',Number(query.get('edit_rules')),true);
}
function idleBrowse() {
  return ready && tool === 'browse' && !document.hidden && !inspecting() && !selected.size &&
    !gridActions?.pending() && canChangeHistory() && !results.querySelector('.lv-stack[open]') &&
    el('keywordManager').hidden && !document.querySelector('dialog[open]');
}

// A staged folder may disappear when its files merge into a day already
// in the archive. Match paths from the old grid to the committed moves.
/** @param {number} gen */
async function followArchive(gen) {
  const choice = scope.view.choices.folders;
  if (!choice || !result.folder_paths) return true;
  const tree = await request('folders?with_workspace=1&archive_since=' + result.archive_version,undefined,cancel.signal);
  if (generation !== gen || !ready || choice !== scope.view.choices.folders) return false;
  const moved = new Map();
  for (const row of tree.folders) {
    for (const path of row.archived_from || []) moved.set(path,row.id);
  }
  /** @param {number} id @returns {number} */
  const remap = id => moved.get(result.folder_paths[id]) ?? id;
  choice.id = Array.isArray(choice.id) ? [...new Set(choice.id.map(remap))] : remap(Number(choice.id));
  if (choice.exclude) choice.exclude = [...new Set(choice.exclude.map(remap))];
  labels.delete('folders');
  remember();
  return true;
}

// Keep checking folder health during a review. Its existing reconciliation
// waits for the viewer to close and revalidates checked photos.
async function followCatalog() {
  if (document.hidden || tool !== 'browse') return;
  if (!ready && retryGrid?.generation === generation) {
    dirty = true;
    return load(retryGrid.anchor);
  }
  if (!ready) return;
  const gen = generation;
  const state = await request('library/views?activity=1');
  if (gen !== generation || !ready || state.catalog !== catalog.catalog) return;
  if (state.archive_version > result.archive_version) {
    if (await followArchive(gen)) metadataChanged();
    return;
  }
  if (state.health !== result.folder_health) return metadataChanged();
  document.dispatchEvent(new Event('vireo:catalog-checked'));
  if (!idleBrowse()) return;
  const changed = state.catalog_revision && state.catalog_revision !== result.catalog_revision;
  if (changed || state.latest !== result.latest_import) await refresh(true);
}
let checkingCatalog = false;
let catalogTimer = window.setTimeout(checkCatalog,20000);
async function checkCatalog() {
  if (checkingCatalog) return;
  checkingCatalog = true;
  window.clearTimeout(catalogTimer);
  try {
    await followCatalog();
  } catch {
    // The next check retries.
  } finally {
    checkingCatalog = false;
    // Leave the sidebar and Inspector a full interval after a slow read.
    catalogTimer = window.setTimeout(checkCatalog,20000);
  }
}
document.addEventListener('visibilitychange',checkCatalog);
window.addEventListener('focus',checkCatalog);
window.addEventListener('vireo:archive-version',event=>{
  if (ready && /** @type {CustomEvent} */ (event).detail.version > result.archive_version) void checkCatalog();
});
window.addEventListener('popstate',event=>{
  if (!event.state?.scope) return location.reload();
  try {
    restore(event.state);
    loadFromHistory().catch(failure);
  } catch (error) { failure(error); }
});
window.addEventListener('pagehide', event => {
  saveDeparture();
  if (!event.persisted) cancel.abort();
});
window.addEventListener('pageshow',event=>{
  if (event.persisted && scope) loadFromHistory().catch(failure);
});
// The shared photo menu (e.g. on a Compare image) writes ratings, color labels
// and flags itself; flags settle through `lightbox:flagchanged`. Membership,
// order and selection may change, so reload the grid.
// A load in flight may have read before this write; it reconciles when done.
const metadataChanged = () => {
  void checkPendingSync();
  dirty = true;
  if (ready && !dialog.open && el('keywordManager').hidden) void reconcile();
};
document.addEventListener('photo:metadatachanged', metadataChanged);
for (const event of ['lightbox:flagchanged','lightbox:photodeleted','lightbox:renderchanged',
    'lightbox:keywordadded','lightbox:specieschanged','vireo:folder-health-changed']) {
  document.addEventListener(event, metadataChanged);
}
window.Vireo.registerPageHooks({
  applyExportPreset: applyExportPreset,
  markExportCustom: markExportCustom,
  selectedExportMetadataFields: selectedExportMetadataFields,
  updateExportFormatControls: updateExportFormatControls,
  removeDeletedLightboxPhoto: (id,result) => {
    removePhoto(id,result);
    selected.delete(id);
    dirty = true;
  },
  getLightboxListPosition: listPosition,
  getLightboxOpenOptions: options,
  openBrowseShortcutPhoto: () => inspectPhoto(activePhotos()[0] || 0),
  beforeHistoryChange: canChangeHistory,
  afterHistoryChange: afterHistoryChange,
  openExportModal: openLibraryExport,
  getExportSelectionCount: () => selected.size,
  openLibraryTool: openLibraryTool,
  getActiveSelection: activePhotos,
  getDetailPhotoId: () => Number(document.getElementById('detailImg')?.dataset.photoId) || null,
  moveBrowseSelection: step => {
    if (dialog.open) {
      const next = dialog.querySelector(step < 0 ? '.lv-previous' : '.lv-next');
      if (next instanceof HTMLButtonElement) next.click();
      else failure(step < 0 ? 'No previous photo.' : 'No next photo.');
      return;
    }
    if (!ready || !gridActions) return false;
    return gridActions.move(step < 0 ? 'ArrowLeft' : 'ArrowRight');
  },
  openBrowseCompare: () => compare(activePhotos()),
  openBestBatchForIds: rank,
  openSelectedInBurstReview: () => burst(activePhotos()),
  batchSetRating: value => review(activePhotos(), {action:'rating',value}),
  batchSetFlag: value => review(activePhotos(), {action:'flag',value}),
  batchDelete: () => openDetails(activePhotos(),'delete'),
  batchAddKeyword: () => openDetails(activePhotos(),'keyword'),
  addToCollection: () => openDetails(activePhotos(),'collection'),
  openCaptureTimeModal: () => openDetails(activePhotos(),'time'),
  openPhotoExportModal: ids => {
    if (inspecting()) window.closeLightbox();
    return previewAction('export',ids);
  },
  getPhotoMenuOptions: (_id,target) => target.closest('#browseCompareOverlay')
    ? {closePreview:() => el('browseCompareOverlay').click()} : undefined,
});
const playVideo = bindVideos(query, () => Number(scope?.view.choices.folders?.id) || 0, () => {
  if (!ready || dialog.open || tool !== 'browse' || !el('keywordManager').hidden) return metadataChanged();
  dirty = true;
  // A scan can finish long after the dialog closed, while a photo has the focus.
  const photo = document.activeElement?.closest('.lv-card')?.getAttribute('data-photo');
  void load(0, null, 'live').then(() => {
    if (photo && document.activeElement === document.body) {
      focusCard(results.querySelector('.lv-card[data-photo="' + photo + '"]'));
    }
  });
});
void checkPendingSync();
bindRepresentatives();
// Links from other pages open one of these on arrival. Neither needs the grid.
const arrival = {videos:'openVideos', sync:'syncBannerReviewButton'}[query.get('panel') || ''];
if (arrival) el(arrival).click();
start().catch(error => {
  showView(undefined, 'View unavailable');
  failure(error);
});
