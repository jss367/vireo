// Dedicated unresolved identities: candidate alternatives never count as
// several species actually present. The catalog owns these review groups.
// ES module.

import { getVisibleItems } from './grid.js';
import { safeFetch, showToast } from './shared.js';
import { state } from './state.js';

/** @typedef {{group_id:string,candidates:string[],reason:string,missing_evidence:string,photo_ids:number[]}} IdentityGroup */
/** @type {IdentityGroup[]} */ var groups = [];
var epoch = 0;
var busy = false;
/** @type {number|null} */ var workspaceId = null;
var workspaceChanged = false;
/** @type {string|null} */ var editing = null;

/** @param {string} id */
function element(id) { return /** @type {HTMLElement} */ (document.getElementById(id)); }
/** @param {string} id */
function field(id) { return /** @type {HTMLTextAreaElement} */ (element(id)); }
function photos() { return /** @type {HTMLSelectElement} */ (element('identityPhotos')); }
/** @param {string} message */
function status(message) { element('identityAlternativesStatus').textContent = message; }
/** @param {number} count */
function photoCount(count) { return count + (count === 1 ? ' photo' : ' photos'); }
function selectedCount() {
  element('identityPhotoCount').textContent = photoCount(photos().selectedOptions.length) + ' selected';
}
function reset() {
  editing = null;
  element('identityCancelEdit').hidden = true;
  /** @type {HTMLFormElement} */ (element('identityAlternativesForm')).reset();
  photos().replaceChildren();
  selectedCount();
}
/** @param {number} id @param {string} label @param {boolean} selected */
function addPhotoOption(id, label, selected) {
  var option = document.createElement('option');
  option.value = String(id);
  option.textContent = label;
  option.selected = selected;
  photos().appendChild(option);
}
function choosePhotos() {
  if (busy || state.predictionsReloading) return;
  reset();
  var visible = getVisibleItems();
  var ids = new Set(visible.map(function(p) { return p.photo_id; }));
  var bursts = new Set(visible.map(function(p) { return p.group_id; }).filter(Boolean));
  var seen = new Set();
  state.predictions.forEach(function(p) {
    if ((!ids.has(p.photo_id) && !bursts.has(p.group_id)) || seen.has(p.photo_id)) return;
    seen.add(p.photo_id);
    addPhotoOption(p.photo_id, p.filename || 'Photo ' + p.photo_id, false);
  });
  status(photoCount(seen.size) + ' listed. Select the frames that share the uncertain identity.');
}
/** @param {IdentityGroup} group */
function editGroup(group) {
  if (busy) return;
  reset();
  editing = group.group_id;
  /** @type {HTMLDetailsElement} */ (element('identityAlternativesEditor')).open = true;
  element('identityCancelEdit').hidden = false;
  group.photo_ids.forEach(function(id) { addPhotoOption(id, 'Photo ' + id, true); });
  field('identityCandidates').value = group.candidates.join('\n');
  field('identityReason').value = group.reason;
  field('identityEvidence').value = group.missing_evidence;
  selectedCount();
  field('identityCandidates').focus();
}
/** @param {string} label @param {()=>unknown} action */
function button(label, action) {
  var el = document.createElement('button');
  el.type = 'button';
  el.textContent = label;
  el.disabled = busy || workspaceChanged;
  el.addEventListener('click', action);
  return el;
}
/** @param {HTMLElement} article @param {IdentityGroup} group */
function resolutionControls(article, group) {
  var label = document.createElement('label');
  label.textContent = 'Photos to resolve';
  var selection = document.createElement('select');
  selection.multiple = true;
  selection.size = Math.min(6, group.photo_ids.length);
  selection.disabled = busy || workspaceChanged;
  group.photo_ids.forEach(function(id) {
    var option = document.createElement('option');
    option.value = String(id);
    option.textContent = 'Photo ' + id;
    selection.appendChild(option);
  });
  label.appendChild(selection);
  article.appendChild(label);
  var count = document.createElement('p');
  count.setAttribute('aria-live', 'polite');
  var actions = group.candidates.map(function(name) {
    var action = button('Resolve as ' + name, function() {
      var ids = Array.from(selection.selectedOptions).map(function(option) { return Number(option.value); });
      if (ids.length) write('/api/identity-alternatives/resolve', {group_id: group.group_id, photo_ids: ids, species: name});
    });
    return action;
  });
  function update() {
    var selected = selection.selectedOptions.length;
    count.textContent = selected + ' of ' + photoCount(group.photo_ids.length) + ' selected to resolve. Other frames remain unresolved.';
    actions.forEach(function(action) { action.disabled = busy || workspaceChanged || selected === 0; });
  }
  selection.addEventListener('change', update);
  article.appendChild(button('Select all frames to resolve', function() {
    if (busy) return;
    Array.from(selection.options).forEach(function(option) { option.selected = true; });
    update();
  }));
  article.appendChild(count);
  actions.forEach(function(action) { article.appendChild(action); });
  update();
}
function render() {
  var root = element('identityAlternativesGroups');
  root.replaceChildren();
  groups.forEach(function(group) {
    var article = document.createElement('article');
    var heading = document.createElement('h3');
    heading.textContent = group.candidates.join(' or ') + ' — unresolved';
    article.appendChild(heading);
    var note = document.createElement('p');
    note.textContent = photoCount(group.photo_ids.length) + '. ' +
      (group.candidates.length === 1 ? 'One candidate remains; identification still needs explicit confirmation. ' : '') + group.reason +
      (group.missing_evidence ? ' Missing evidence: ' + group.missing_evidence : '');
    article.appendChild(note);
    var members = document.createElement('details');
    var summary = document.createElement('summary');
    summary.textContent = 'Inspect photos';
    members.appendChild(summary);
    group.photo_ids.forEach(function(id) {
      var link = document.createElement('a');
      link.href = '/review?photo_id=' + id;
      link.textContent = 'Photo ' + id + ' ';
      members.appendChild(link);
    });
    article.appendChild(members);
    article.appendChild(button('Edit alternatives and evidence', function() { editGroup(group); }));
    resolutionControls(article, group);
    root.appendChild(article);
  });
}
async function load() {
  var requestEpoch = ++epoch;
  element('identityAlternativesCount').textContent = '';
  try {
    var result = /** @type {{groups:IdentityGroup[],photo_count:number,workspace_id:number}} */ (await safeFetch('/api/identity-alternatives', {}, {toast: false}));
    if (requestEpoch !== epoch) return;
    if (workspaceId !== null && result.workspace_id !== workspaceId) {
      workspaceChanged = true;
      status('The active workspace changed. Reload this page before editing identification.');
      /** @type {HTMLButtonElement} */ (element('identitySave')).disabled = true;
      render();
      return;
    }
    workspaceId = result.workspace_id;
    groups = result.groups;
    element('identityAlternativesCount').textContent = '(' + photoCount(result.photo_count) + ' in this workspace)';
    render();
  } catch (error) {
    if (requestEpoch === epoch) status('Could not load unresolved species groups. Reopen this panel to retry.');
  }
}
/** @param {string} url @param {Record<string,unknown>} body */
async function write(url, body) {
  if (busy || workspaceChanged || workspaceId === null) return;
  busy = true;
  ++epoch;
  /** @type {HTMLButtonElement} */ (element('identitySave')).disabled = true;
  render();
  status('Saving identification…');
  try {
    var result = /** @type {{warning?:string}} */ (await safeFetch(url, {
      method: 'POST', headers: {'Content-Type': 'application/json'},
      body: JSON.stringify(Object.assign({}, body, {observed_workspace_id: workspaceId})),
    }));
    reset();
    /** @type {HTMLDetailsElement} */ (element('identityAlternativesEditor')).open = false;
    status(result.warning || 'Identification saved. Undo is available in edit history.');
    if (result.warning) showToast(result.warning, 'warning');
    document.dispatchEvent(new CustomEvent('vireo:edit-history-changed'));
  } catch (error) {
    status('Could not confirm the save. Reload the group before trying again.');
  } finally {
    busy = false;
    /** @type {HTMLButtonElement} */ (element('identitySave')).disabled = false;
    await load();
  }
}
/** Bind the panel's controls and the assignment-conflict list, then load the groups. */
function bindIdentityAlternativesPanel() {
  const conflicts = /** @type {HTMLDetailsElement} */ (element('assignmentConflicts'));
  async function loadConflicts() {
    if (!conflicts.open) return;
    const list = element('assignmentConflictList');
    try {
      const data = await safeFetch('/api/species/assignment-conflicts', {}, {toast: false});
      list.replaceChildren();
      for (const assignment of data.assignments) {
        const link = document.createElement('a');
        link.href = '/browse?photo_id=' + assignment.photo_id;
        link.textContent = assignment.species + ' · Photo ' + assignment.photo_id;
        list.append(link, document.createElement('br'));
      }
      if (!data.assignments.length) list.textContent = 'No outstanding conflicts.';
    } catch { list.textContent = 'Could not load assignment conflicts.'; }
  }
  conflicts.addEventListener('toggle', loadConflicts);
  document.addEventListener('vireo:edit-history-changed', loadConflicts);
  element('identityLoadPhotos').addEventListener('click', choosePhotos);
  element('identitySelectPhotos').addEventListener('click', function() {
    if (busy) return;
    Array.from(photos().options).forEach(function(option) { option.selected = true; });
    selectedCount();
  });
  photos().addEventListener('change', selectedCount);
  element('identityCancelEdit').addEventListener('click', reset);
  element('identityAlternativesForm').addEventListener('submit', function(event) {
    event.preventDefault();
    write('/api/identity-alternatives', {
      group_id: editing, photo_ids: Array.from(photos().selectedOptions).map(function(option) { return Number(option.value); }),
      candidates: field('identityCandidates').value.split('\n').filter(function(name) { return name.trim(); }),
      reason: field('identityReason').value, missing_evidence: field('identityEvidence').value,
    });
  });
  element('identityAlternativesPanel').addEventListener('toggle', function() {
    if (!busy) load();
  });
  document.addEventListener('vireo:edit-history-changed', function() { if (!busy) load(); });
  load();
}

/**
 * Bind the panel once the document has loaded. Its edit-history listeners are
 * added then, after the ones boot.js adds while it runs.
 */
export function bindIdentityAlternatives() {
  document.addEventListener('DOMContentLoaded', bindIdentityAlternativesPanel);
}
