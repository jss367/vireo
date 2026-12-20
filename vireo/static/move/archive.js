// Saved reviews are immutable. Only a plan id and confirmed count can start a move.
import { compare, el, input, planLabel, quantity, scopeName, select, showRows, summary } from './archive-review.js';
import { showConfirm } from './confirm-modal.js';
import { loadFolders } from './folders.js';
import { safeFetch } from './shared.js';
import { state } from './state.js';

/** @type {ArchivePlan[]} */
let plans = [];
/** @type {ArchivePlan | null} */
let current = null;
let page = 1;
let directory = '';
let comparison = '';
let requestId = 0;
let busy = false;
let opened = false;
/** @type {Set<number>} */
const excluded = new Set();

/** @param {string} message */
function status(message) { el('Status').textContent = message; }

/** @param {boolean} value */
function lock(value) {
  busy = value;
  /** @type {HTMLFieldSetElement} */ (el('Form')).disabled = value;
  select('History').disabled = value;
  el('Actions').querySelectorAll('button').forEach(b => { b.disabled = value; });
}

function layout() {
  return select('Layout').value === 'custom' ? input('Custom').value.trim() : select('Layout').value;
}

function options() {
  return {
    scope: select('Scope').value, destination: input('Dest').value.trim(), template: layout(),
    folders: Array.from(el('Folders').querySelectorAll('input:checked'), c => Number(c.getAttribute('value'))),
    collection: Number(select('Collection').value),
    photos: select('Scope').value === 'selection' ? Array.from(state.selectedPhotos) : [],
    country_level: Number(select('Country').value),
    rename: input('Rename').checked, use_modified: input('Modified').checked,
  };
}

function sources() {
  const active = new Set(options().folders);
  const preselect = new URLSearchParams(location.search).get('folder_id');
  const list = document.createDocumentFragment();
  for (const folder of state.allFolders) {
    const label = document.createElement('label');
    const box = document.createElement('input');
    box.type = 'checkbox';
    box.value = String(folder.id);
    box.checked = active.has(folder.id) || (!active.size && box.value === preselect);
    label.append(box, folder.path);
    list.append(label);
  }
  el('Folders').replaceChildren(list);
  hints();
}

function hints() {
  const scope = select('Scope').value;
  el('Folders').hidden = scope !== 'folders';
  el('Collection').hidden = scope !== 'collection';
  el('ScopeHint').textContent = ({
    folders: 'Includes cataloged photos in this workspace. Overlapping selections count once.',
    collection: 'Albums and filters without a visual search are available.',
    selection: quantity(state.selectedPhotos.size) + ' selected. Select photos in Photo Move first.',
    catalog: 'Includes photos outside this workspace. Check all affected workspaces before moving.',
    workspace: 'Includes every cataloged photo visible in this workspace.',
  })[scope] || '';
  el('CustomBox').hidden = select('Layout').value !== 'custom';
  el('Geo').hidden = !/\{(place|country|continent)\}/.test(layout());
  if (layout().includes('{continent}')) select('Country').value = '2';
  el('Example').textContent = (input('Dest').value.trim() || 'Destination') + ' / ' + layout();
}

function clearReview() {
  requestId++;
  current = null;
  excluded.clear();
  el('Review').hidden = true;
  select('History').value = '';
  status('');
}

async function historyList() {
  const result = /** @type {{plans:ArchivePlan[], collections:{id:number,name:string}[]}} */ (
    await safeFetch('/api/archive/plans'));
  plans = result.plans;
  const history = select('History');
  history.replaceChildren(new Option('Saved plans (' + plans.length + ')', ''));
  for (const p of plans) history.add(new Option(planLabel(p), p.id));
  history.value = current?.id || '';
  const collection = select('Collection');
  const selected = collection.value;
  collection.replaceChildren(new Option('Choose a collection…', ''));
  for (const c of result.collections) collection.add(new Option(c.name, String(c.id)));
  collection.value = selected;
}

/** @param {string} id @param {boolean} [initial] */
async function readPage(id, initial = false) {
  const seq = ++requestId;
  const params = new URLSearchParams({page: String(page), directory, compare: comparison, search: input('Search').value,
    status: select('Filter').value});
  const data = /** @type {ArchivePage} */ (await safeFetch('/api/archive/plans/' + id + '?' + params));
  if (seq !== requestId) return;
  current = data.plan;
  if (initial) {
    select('History').value = id;
    summary(data.plan);
    compare(plans, data.plan, id => { comparison = id; browse(1); });
    el('Review').hidden = false;
    actions(data.plan);
    if (select('Filter').value) {
      await readPage(id);
      return;
    }
  }
  showRows(data, page, directory, excluded);
}

/** @param {string} id */
async function openPlan(id) {
  clearReview();
  directory = '';
  comparison = '';
  page = 1;
  input('Search').value = '';
  select('Filter').value = '';
  if (id) await readPage(id, true);
}

/** @param {string} title @param {() => unknown} handler @param {boolean} [primary] */
function action(title, handler, primary = false) {
  const button = document.createElement('button');
  button.className = 'btn ' + (primary ? 'btn-primary' : 'btn-secondary');
  button.textContent = title;
  button.addEventListener('click', handler);
  button.disabled = busy;
  el('Actions').appendChild(button);
}

/** @param {ArchivePlan} plan */
function actions(plan) {
  el('Actions').replaceChildren();
  const ready = plan.summary.counts.ready || 0;
  if (plan.state === 'review') {
    action('Discard plan', async () => {
      await safeFetch('/api/archive/plans/' + plan.id, {method: 'DELETE'});
      clearReview();
      await historyList();
    });
    if (excluded.size) {
      if (excluded.size < ready) {
        action('Review ' + quantity(ready - excluded.size) + (ready - excluded.size === 1 ? ' remaining photo' : ' remaining photos'),
          () => start({parent: plan.id, exclude: Array.from(excluded)}), true);
      }
      action('Clear exclusions', () => openPlan(plan.id));
    } else if (ready) {
      action('Review ' + quantity(ready) + (ready === 1 ? ' move' : ' moves'), () => confirmRun(plan, ready), true);
    }
  } else {
    if (plan.moved) action('Preview reverse move', () => start({parent: plan.id, reverse: true}));
    if (plan.moved < ready) action('Review remaining moves', () => start({parent: plan.id}));
    action('Refresh progress', () => openPlan(plan.id));
  }
}

/** @param {ArchivePlan} plan @param {number} count */
function confirmRun(plan, count) {
  const message = scopeName(plan) + '. Move ' + quantity(count) +
    ' ready ' + (count === 1 ? 'photo' : 'photos') + ' in this plan, including any hidden by review filters? ' +
    (plan.options.action === 'reverse' ? 'Files return to their original paths.' :
      'Destination parent folder · ' + plan.options.destination + '.') +
    ' Companions move with each photo. Vireo verifies copies before removing originals. ' +
    'External catalogs may need to be reconnected. Reversing requires unchanged files and free original paths.';
  showConfirm('Confirm archive changes', message, () => {
    if (current?.id === plan.id) void start({plan_id: plan.id, count, catalog: plan.options.scope === 'catalog'}, true);
  });
}

/** @param {string} id */
async function waitForJob(id) {
  for (;;) {
    const job = /** @type {ArchiveJob} */ (await safeFetch('/api/jobs/' + id));
    if (job.status === 'completed') return job.result;
    if (job.status === 'failed' || job.status === 'cancelled') {
      throw Error(job.errors?.[0] || 'Job ' + job.status + '. Review the saved plan and Jobs for details.');
    }
    const p = job.progress;
    status((p?.phase || 'Archive job') + ' · ' + job.status +
      (p?.total ? ' · ' + quantity(p.current || 0) + ' of ' + quantity(p.total) : '') +
      ' · Manage this job in Jobs.');
    await new Promise(resolve => setTimeout(resolve, 750));
  }
}

/** @param {object} body @param {boolean} [run] */
async function start(body, run = false) {
  if (busy) return;
  const old = current?.id;
  lock(true);
  clearReview();
  status(run ? 'Rechecking approved files…' : 'Analyzing originals and companions…');
  try {
    const response = /** @type {{job_id:string}} */ (await safeFetch('/api/archive/' + (run ? 'run' : 'analyze'),
      {method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify(body)}));
    const result = await waitForJob(response.job_id);
    await historyList();
    if (result?.plan_id) await openPlan(result.plan_id);
    status(run ? quantity(result?.moved || 0) + (result?.moved === 1 ? ' photo' : ' photos') + ' moved. Review the receipt below.' :
      'Review saved. No photos moved. Analyze another layout to compare plans.');
  } catch (error) {
    if (run && old) await openPlan(old);
    status(error instanceof Error ? error.message : 'Check Jobs for details.');
  } finally {
    lock(false);
    if (run) void loadFolders();
  }
}

/** @param {number} number */
function browse(number) {
  page = number;
  if (current) void readPage(current.id);
}

export function bindArchive() {
  document.addEventListener('archive-open', () => {
    if (!opened) sources();
    opened = true;
    hints();
    if (!busy) void historyList();
  });
  document.addEventListener('move-folders-loaded', () => { if (opened) sources(); });
  el('Form').addEventListener('input', () => { clearReview(); hints(); });
  el('Analyze').addEventListener('click', () => start(options()));
  select('History').addEventListener('change', () => openPlan(select('History').value));
  select('Filter').addEventListener('change', () => browse(1));
  let timer = 0;
  input('Search').addEventListener('input', () => {
    clearTimeout(timer);
    timer = window.setTimeout(() => browse(1), 180);
  });
  el('Prev').addEventListener('click', () => browse(page - 1));
  el('Next').addEventListener('click', () => browse(page + 1));
  el('Rows').addEventListener('change', e => {
    const box = e.target;
    if (!current || !(box instanceof HTMLInputElement) || !box.dataset.skip) return;
    if (box.checked) excluded.add(Number(box.dataset.skip));
    else excluded.delete(Number(box.dataset.skip));
    status(excluded.size ? quantity(excluded.size) + ' excluded. Review remaining photos to save a smaller plan.' : '');
    actions(current);
  });
  el('Review').addEventListener('click', e => {
    const button = e.target instanceof Element && e.target.closest('button[data-path]');
    if (button instanceof HTMLButtonElement) {
      directory = decodeURIComponent(button.dataset.path || '');
      browse(1);
    }
  });
}
