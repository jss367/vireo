// Shared classifier and species-list pickers. A saved process may arrive
// before the list of installed models, so hold its selection until render.
let refresh = () => {};
let changed = () => {};

/** @param {()=>void} onRefresh @param {()=>void} onChanged */
export function connect(onRefresh, onChanged) {
  refresh = onRefresh;
  changed = onChanged;
}

/** @type {string[] | null | undefined} */
let pendingSelection;

/** @returns {string[] | null} */
export function selectedModelIds() {
  const ids = Array.from(/** @type {NodeListOf<HTMLInputElement>} */ (document.querySelectorAll('.model-checkbox:checked')), cb => cb.value);
  return ids.length ? ids : null;
}

/** @param {string[] | null | undefined} ids */
export function applySavedModels(ids) {
  const picker = document.getElementById('modelPicker');
  if (!picker || !picker.dataset.loaded) {
    pendingSelection = ids || null;
    return;
  }
  picker.querySelectorAll('[data-missing-model]').forEach(el => el.remove());
  const remaining = new Set(ids || []);
  picker.querySelectorAll('.model-checkbox').forEach(function(input) {
    const cb = /** @type {HTMLInputElement} */ (input);
    cb.checked = ids?.length ? remaining.delete(cb.value) : cb.defaultChecked;
  });
  for (const id of remaining) {
    const label = document.createElement('label');
    label.dataset.missingModel = '1';
    const cb = document.createElement('input');
    cb.className = 'model-checkbox';
    cb.type = 'checkbox';
    cb.value = id;
    cb.checked = true;
    cb.addEventListener('change', modelChanged);
    label.append(cb, id + ' is unavailable. Install it or uncheck it.');
    picker.append(label);
  }
  updateLabelsPickerState();
  refresh();
}

function modelChanged() {
  changed();
  updateLabelsPickerState();
  refresh();
}

// -- Card 2: Classify --
/** @typedef {{id:string;name:string;model_str?:string;downloaded?:boolean;supports_label_lists?:boolean;label_list_tag?:string}} Model */
/** @param {{models: Model[], active_id?:string}} data */
export function renderModels(data) {
  var div = /** @type {HTMLElement} */ (document.getElementById('modelPicker'));
  div.innerHTML = '';
  var downloaded = data.models.filter(function(m) { return m.downloaded; });
  if (downloaded.length === 0) {
    div.innerHTML = '<span style="color:var(--text-muted);">No models downloaded — go to Settings</span>';
  } else {
    downloaded.forEach(function(m) {
      var label = document.createElement('label');
      label.style.cssText = 'display:block;cursor:pointer;padding:2px 0;';
      var cb = document.createElement('input');
      cb.type = 'checkbox';
      cb.className = 'model-checkbox';
      cb.value = m.id;
      cb.dataset.name = m.name;
      cb.dataset.supportsLists = m.supports_label_lists ? '1' : '0';
      cb.style.cssText = 'accent-color:var(--accent);margin-right:4px;';
      cb.addEventListener('change', modelChanged);
      if (m.id === data.active_id) cb.defaultChecked = cb.checked = true;
      label.appendChild(cb);
      label.appendChild(document.createTextNode(m.name + (m.model_str ? ' (' + m.model_str + ')' : '')));
      if (m.label_list_tag) {
        var pill = document.createElement('span');
        pill.textContent = m.label_list_tag;
        pill.style.cssText = 'margin-left:6px;padding:1px 6px;border-radius:8px;font-size:10px;color:var(--text-faint);background:var(--surface-2,rgba(255,255,255,0.06));';
        label.appendChild(pill);
      }
      div.appendChild(label);
    });
  }
  div.dataset.loaded = '1';
  if (pendingSelection !== undefined) {
    applySavedModels(pendingSelection);
    pendingSelection = undefined;
  }
  updateLabelsPickerState();
}

// Grey out the labels picker when no selected model uses label lists,
// or show a "BioCLIP-only" note when selection is mixed.
export function updateLabelsPickerState() {
  var picker = /** @type {HTMLElement} */ (document.getElementById('labelsPicker'));
  var note = /** @type {HTMLElement} */ (document.getElementById('labelsPickerNote'));
  if (!picker || !note) return;
  picker.inert = false;
  var selected = Array.from(/** @type {NodeListOf<HTMLInputElement>} */ (document.querySelectorAll('.model-checkbox:checked')));
  if (selected.length === 0) {
    picker.style.opacity = '';
    picker.style.pointerEvents = '';
    note.style.display = 'none';
    return;
  }
  var supporting = selected.filter(function(cb) { return cb.dataset.supportsLists === '1'; });
  var nonSupporting = selected.filter(function(cb) { return cb.dataset.supportsLists !== '1'; });
  if (supporting.length === 0) {
    // Only fixed-class-set models selected — list selection does nothing.
    picker.style.opacity = '0.4';
    picker.style.pointerEvents = 'none';
    picker.inert = true;
    var names = nonSupporting.map(function(cb) { return cb.dataset.name; }).join(', ');
    note.textContent = names + ' uses a fixed class set — label lists do not apply.';
    note.style.display = '';
  } else if (nonSupporting.length > 0) {
    // Mixed: list applies only to the supporting models.
    picker.style.opacity = '';
    picker.style.pointerEvents = '';
    var ignoringNames = nonSupporting.map(function(cb) { return cb.dataset.name; }).join(', ');
    note.textContent = 'Note: ' + ignoringNames + ' ignores label lists (fixed class set).';
    note.style.display = '';
  } else {
    picker.style.opacity = '';
    picker.style.pointerEvents = '';
    note.style.display = 'none';
  }
}

export function getSelectedLabelFiles() {
  /** @type {string[]} */ var files = [];
  /** @type {NodeListOf<HTMLInputElement>} */ (document.querySelectorAll('.labels-run-cb:checked')).forEach(function(cb) {
    files.push(cb.value);
  });
  return files;
}

/** @typedef {{labels_file:string;name?:string;usable_count?:number;species_count?:number}} LabelList */
/** @param {{active?:LabelList[], labels?:LabelList[]}} data @param {string[]} [selectFiles] */
export function renderLabels(data, selectFiles) {
  var div = /** @type {HTMLElement} */ (document.getElementById('labelsPicker'));
  var active = data.active || [];
  var activePaths = new Set(
    selectFiles || active.map(function(a) { return a.labels_file; })
  );

  div.textContent = '';
  if (!data.labels || data.labels.length === 0) {
    var empty = document.createElement('span');
    empty.style.cssText = 'color:var(--text-dim);font-size:12px;';
    empty.textContent = '(Tree of Life — all species)';
    div.appendChild(empty);
  } else {
    data.labels.forEach(function(l) {
      var isActive = activePaths.has(l.labels_file);
      var label = document.createElement('label');
      label.style.cssText = 'display:flex;align-items:center;gap:4px;color:var(--text-secondary);cursor:pointer;padding:2px 0;';
      var cb = document.createElement('input');
      cb.type = 'checkbox';
      cb.className = 'labels-run-cb';
      cb.value = l.labels_file;
      cb.checked = isActive;
      cb.addEventListener('change', refresh);
      cb.style.cssText = 'accent-color:var(--accent);';
      label.appendChild(cb);
      var usable = (l.usable_count !== undefined && l.usable_count !== null)
        ? l.usable_count : (l.species_count || 0);
      label.appendChild(document.createTextNode(' ' + l.name + ' (' + usable + ')'));
      div.appendChild(label);
    });
  }

  updateLabelsPickerState();
}

export function classifierSelectionProblem() {
  if (document.querySelector('[data-missing-model] input:checked')) {
    return 'Install missing classifiers or uncheck them.';
  }
  if (document.querySelector('#modelPicker[data-loaded] .model-checkbox') &&
      !document.querySelector('.model-checkbox:checked')) {
    return 'Select a classifier or turn off Classify.';
  }
  return '';
}
