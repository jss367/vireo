// Species menus, search, confirmation, and history hooks.
// ES module.

import { renderedAction } from './action-markup.js';
import { pipelineReviewGroupFlagInFlight } from './flags.js';
import { pipelineReviewRenderedCards, renderResults } from './results.js';
import {
  applyReviewResults, cloneReviewData, isScopedReviewView, loadReviewScopeResults, notifyReadOnlyScopedView,
  photoIdsInReviewScope, refreshLatestScopeSnapshotIfCurrent, renderHistoryCacheStaleBanner,
} from './scope.js';
import {
  checkPendingSync, escapeHtml, registerPageHooks, safeFetch, showToast, VireoTextSearch,
} from './shared.js';
import { reviewEncounterSpecies } from './species-preview.js';
import { buildSpeciesConflictEvidence } from './species-conflicts.js';
import { currentReviewResults, requireReviewValue, state } from './state.js';
import { refreshLocalSummaryCounts, updateSummaryBar } from './summary.js';
import { speciesNameArg } from './view-controls.js';

// -- Species confirmation --

/** @type {HTMLElement | null} */ var activeDropdown = null;
/** @type {Record<string,boolean>} */ var speciesConfirmInFlight = {};

/** @param {number[]} photoIds */
function speciesConfirmPhotoKey(photoIds) {
  return 'photos:' + (photoIds || []).slice().sort(function(a, b) { return a - b; }).join(',');
}

/** @param {ReviewEncounter} enc @param {number | null} [burstIdx] */
function speciesConfirmPendingFor(enc, burstIdx) {
  if (!enc) return false;
  var photoIds;
  if (burstIdx != null && enc.bursts && enc.bursts[burstIdx ?? -1]) {
    photoIds = requireReviewValue(requireReviewValue(enc.bursts)[burstIdx ?? -1]).photo_ids;
  } else {
    photoIds = enc.photo_ids;
  }
  return !!speciesConfirmInFlight[speciesConfirmPhotoKey(photoIds)];
}

// Whether a burst's own species widget would show something the encounter
// header does not: another species, several species, or another confirmed
// state. Confirming an encounter stores its species on every burst, so a
// stored override alone does not make the burst different.
/** @param {ReviewEncounter} enc @param {ReviewBurst} burst */
export function burstSpeciesDiffersFromEncounter(enc, burst) {
  var ovr = burst.species_override;
  if (!ovr) return false;
  var encounterSpecies = enc.confirmed_species || (enc.species ? enc.species[0] : null);
  if ((ovr.species || encounterSpecies) !== encounterSpecies) return true;
  if (!!ovr.confirmed !== !!enc.species_confirmed) return true;
  return Array.isArray(ovr.species_list) &&
    (ovr.species_list.length !== 1 || ovr.species_list[0] !== encounterSpecies);
}

/** @param {ReviewEncounter} enc @param {number} encIdx @param {string} level @param {number | null} [burstIdx] */
export function renderSpeciesWidget(enc, encIdx, level, burstIdx) {
  // level: 'encounter' or 'burst'
  var isConfirmed, displayName, candidateSpecies;
  if (level === 'burst') {
    var burst = enc.bursts[burstIdx ?? -1];
    var ovr = requireReviewValue(burst).species_override;
    if (ovr) {
      isConfirmed = !!ovr.confirmed;
      candidateSpecies = ovr.species || enc.confirmed_species || (enc.species ? enc.species[0] : null);
    } else {
      // No per-burst override: inherit from the encounter so confirming the
      // encounter visibly cascades to every burst.
      isConfirmed = !!enc.species_confirmed;
      candidateSpecies = enc.confirmed_species || (enc.species ? enc.species[0] : null);
    }
    displayName = candidateSpecies || 'Add species';
  } else {
    isConfirmed = enc.species_confirmed;
    candidateSpecies = enc.confirmed_species || (enc.species ? enc.species[0] : null);
    displayName = candidateSpecies || 'Add species';
  }

  var hasCandidate = !!candidateSpecies;
  var identity = state.pipelineResults && currentReviewResults().species_identities && requireReviewValue(currentReviewResults().species_identities)[candidateSpecies || ''];
  if (identity) displayName = identity.display_name;
  var isPending = speciesConfirmPendingFor(enc, burstIdx);
  var cls = isConfirmed ? 'confirmed' : (hasCandidate ? 'unconfirmed' : 'missing');
  var badge = isConfirmed ? '&#10003;' : (hasCandidate ? '?' : '+');
  var widgetCls = level === 'burst' ? 'burst-species-widget' : 'species-widget';

  var idKey = burstIdx != null ? burstIdx : 'enc';
  var html = '<span class="' + widgetCls + '" data-species-widget="1" data-level="' + level + '" data-enc="' + encIdx + '" data-burst="' + (burstIdx != null ? burstIdx : '') + '">';
  html += '<span class="species-name ' + cls + '" title="' + (isPending ? 'Confirming species...' : (hasCandidate ? 'Change species' : 'Add species')) + '"'
    + (isPending ? '' : renderedAction('click', 'toggleSpeciesDropdown', {enc: encIdx, burst: burstIdx}))
    + '>' + escapeHtml(displayName) + '</span>';
  html += '<span class="species-badge ' + cls + '">' + badge + '</span>';
  if (!isConfirmed && hasCandidate) {
    html += '<button class="species-confirm-btn"' + renderedAction('click', 'confirmSpecies', {enc: encIdx, burst: burstIdx}) + ' title="' + (isPending ? 'Confirming species...' : 'Confirm as ' + escapeHtml(displayName)) + '"' + (isPending ? ' disabled aria-busy="true"' : '') + '>&#10003;</button>';
  }

  html += '<div class="species-dropdown" id="spDrop_' + encIdx + '_' + idKey + '"></div>';
  html += '</span>';
  return html;
}

// A large review can have thousands of species widgets. Build the search
// controls and prediction rows only for the menu the user actually opens.
/** @param {ReviewEncounter} enc @param {number} encIdx @param {number | null} [burstIdx] */
function renderSpeciesDropdownContents(enc, encIdx, burstIdx) {
  var level = burstIdx != null ? 'burst' : 'encounter';
  var predictions = level === 'burst'
    ? (requireReviewValue(requireReviewValue(enc.bursts)[burstIdx ?? -1]).species_predictions || []) : (enc.species_predictions || []);
  var idKey = burstIdx != null ? burstIdx : 'enc';
  var html = '';
  html += '<div class="species-dropdown-search"><div class="search-control"><input type="text" placeholder="Search or type a new name..."' + renderedAction('input', 'searchSpecies', {enc: encIdx, burst: burstIdx}) + renderedAction('keydown', 'speciesInputKey') + '>';
  html += '<button class="search-option-btn species-dropdown-match-case' + (state.speciesDropdownSearchOptions.matchCase ? ' active' : '') + '" type="button" aria-pressed="' + (state.speciesDropdownSearchOptions.matchCase ? 'true' : 'false') + '"' + renderedAction('click', 'toggleSpeciesDropdownSearchOption', {option: 'match_case'}) + ' title="Match case">Aa</button>';
  html += '<button class="search-option-btn species-dropdown-whole-word' + (state.speciesDropdownSearchOptions.wholeWord ? ' active' : '') + '" type="button" aria-pressed="' + (state.speciesDropdownSearchOptions.wholeWord ? 'true' : 'false') + '"' + renderedAction('click', 'toggleSpeciesDropdownSearchOption', {option: 'whole_word'}) + ' title="Match whole word">ab</button></div></div>';

  // "Use encounter label" option for burst level
  var encounterLabel = enc.confirmed_species || (enc.species ? enc.species[0] : null);
  if (level === 'burst' && encounterLabel) {
    html += '<div class="species-dropdown-item"' + renderedAction('click', 'clearBurstOverride', {enc: encIdx, burst: burstIdx}) + '>';
    html += '<span class="sp-name" style="color:var(--text-dim);">Use encounter label (' + escapeHtml(encounterLabel) + ')</span>';
    html += '</div>';
  }

  // Prediction rows
  predictions.forEach(function(sp) {
    var modelParts = (sp.models || []).map(function(m) {
      return escapeHtml(m.model) + ' ' + (m.confidence * 100).toFixed(0) + '%';
    });
    html += '<div class="species-dropdown-item"' + renderedAction('click', 'confirmSpecies', {enc: encIdx, burst: burstIdx, species: speciesNameArg(sp.species)}) + '>';
    html += '<span class="sp-name">' + escapeHtml(sp.species) + '</span>';
    html += '<span class="sp-models">' + modelParts.join(', ') + '</span>';
    html += '</div>';
  });

  // Search results container
  html += '<div id="spSearch_' + encIdx + '_' + idKey + '"></div>';
  return html;
}

/** @param {Event} event @param {number} encIdx @param {number | null} [burstIdx] */
export function toggleSpeciesDropdown(event, encIdx, burstIdx) {
  event.stopPropagation();
  if (state.pipelineResults && currentReviewResults().encounters && speciesConfirmPendingFor(requireReviewValue(currentReviewResults().encounters[encIdx]), burstIdx)) return;
  var id = 'spDrop_' + encIdx + '_' + (burstIdx != null ? burstIdx : 'enc');
  var el = /** @type {HTMLElement} */ (document.getElementById(id));
  if (!el) return;
  var isOpen = el.classList.contains('open');
  // Close any open dropdown
  closeAllDropdowns();
  if (!isOpen) {
    el.innerHTML = renderSpeciesDropdownContents(requireReviewValue(currentReviewResults().encounters[encIdx]), encIdx, burstIdx);
    el.classList.add('open');
    activeDropdown = el;
    var input = /** @type {HTMLInputElement} */ (el.querySelector('input'));
    if (input) setTimeout(function() { input.focus(); }, 50);
  }
}

export function closeAllDropdowns() {
  clearTimeout(_searchTimer || undefined);
  _searchTimer = null;
  _speciesSearchSeq++;
  /** @type {NodeListOf<HTMLElement>} */ (document.querySelectorAll('.species-dropdown.open')).forEach(function(d) {
    d.classList.remove('open');
    d.replaceChildren();
  });
  activeDropdown = null;
}

/** @type {ReturnType<typeof setTimeout> | null} */ var _searchTimer = null;
// Bumped on every keystroke and on close, so a search already in flight can
// tell it is stale and not fill the list with results for an older query.
var _speciesSearchSeq = 0;
function renderSpeciesDropdownSearchOptions() {
  /** @type {NodeListOf<HTMLButtonElement>} */ (document.querySelectorAll('.species-dropdown-match-case')).forEach(function(btn) {
    btn.classList.toggle('active', state.speciesDropdownSearchOptions.matchCase);
    btn.setAttribute('aria-pressed', state.speciesDropdownSearchOptions.matchCase ? 'true' : 'false');
  });
  /** @type {NodeListOf<HTMLButtonElement>} */ (document.querySelectorAll('.species-dropdown-whole-word')).forEach(function(btn) {
    btn.classList.toggle('active', state.speciesDropdownSearchOptions.wholeWord);
    btn.setAttribute('aria-pressed', state.speciesDropdownSearchOptions.wholeWord ? 'true' : 'false');
  });
}

/** @param {Event} event @param {'match_case' | 'whole_word'} option */
export function toggleSpeciesDropdownSearchOption(event, option) {
  if (event) event.stopPropagation();
  if (option === 'match_case') {
    state.speciesDropdownSearchOptions.matchCase = !state.speciesDropdownSearchOptions.matchCase;
  }
  if (option === 'whole_word') {
    state.speciesDropdownSearchOptions.wholeWord = !state.speciesDropdownSearchOptions.wholeWord;
  }
  renderSpeciesDropdownSearchOptions();
  var dropdown = event && event.target ? /** @type {HTMLElement} */ (event.target).closest('.species-dropdown') : null;
  var input = dropdown ? /** @type {HTMLInputElement} */ (dropdown.querySelector('.species-dropdown-search input')) : null;
  if (input) input.dispatchEvent(new Event('input', {bubbles: true}));
}

/** @param {Event} event @param {number} encIdx @param {number | null} [burstIdx] */
export function searchSpecies(event, encIdx, burstIdx) {
  var q = /** @type {HTMLInputElement} */ (event.target).value.trim();
  var targetId = 'spSearch_' + encIdx + '_' + (burstIdx != null ? burstIdx : 'enc');
  var container = /** @type {HTMLElement} */ (document.getElementById(targetId));
  if (!container) return;
  // Cancel the pending search before the early returns below: typing "ro"
  // then clearing the field must not let the "ro" search fire and fill the
  // list afterwards.
  clearTimeout(_searchTimer || undefined);
  _searchTimer = null;
  var seq = ++_speciesSearchSeq;
  if (!q) { container.innerHTML = ''; return; }

  function renderInto(/** @type {HTMLElement} */ target, /** @type {string} */ typed, /** @type {string[]} */ results) {
    var hasExact = results.some(function(name) {
      return state.speciesDropdownSearchOptions.matchCase
        ? name === typed
        : name.toLowerCase() === typed.toLowerCase();
    });
    var html = '';
    if (!hasExact) {
      html += '<div class="species-dropdown-item" data-freeform="1">'
        + '<span class="sp-name">Use &ldquo;' + escapeHtml(typed) + '&rdquo;</span>'
        + '<span class="sp-models" style="color:var(--text-dim);">new name</span>'
        + '</div>';
    }
    results.forEach(function(name) {
      html += '<div class="species-dropdown-item"' + renderedAction('click', 'confirmSpecies', {enc: encIdx, burst: burstIdx, species: speciesNameArg(name)}) + '>';
      html += '<span class="sp-name">' + escapeHtml(name) + '</span>';
      html += '<span class="sp-models" style="color:var(--text-dim);">search</span>';
      html += '</div>';
    });
    target.innerHTML = html;
    var freeRow = /** @type {HTMLElement} */ (target.querySelector('[data-freeform="1"]'));
    if (freeRow) {
      freeRow.addEventListener('click', function(e) {
        confirmSpecies(e, encIdx, burstIdx, typed);
      });
    }
  }

  if (q.length < 2) {
    renderInto(container, q, []);
    return;
  }

  _searchTimer = setTimeout(async function() {
    var params = new URLSearchParams({q: q});
    VireoTextSearch.appendParams(params, state.speciesDropdownSearchOptions);
    var results;
    try {
      results = await safeFetch('/api/species/search?' + params.toString(), {}, { toast: false });
    } catch (e) {
      results = [];
    }
    if (seq !== _speciesSearchSeq || !container.isConnected) return;
    if (!results || !Array.isArray(results)) results = [];
    renderInto(container, q, results);
  }, 250);
}

/** @param {KeyboardEvent} event @param {number} encIdx @param {number | null} [burstIdx] */
export function speciesInputKey(event, encIdx, burstIdx) {
  if (event.key !== 'Enter') return;
  // Skip while an IME composition is active — Enter finalizes
  // character conversion in East Asian input methods.
  if (event.isComposing || event.keyCode === 229) return;
  event.preventDefault();
  var typed = (/** @type {HTMLInputElement} */ (event.target).value || '').trim();
  if (!typed) return;
  confirmSpecies(event, encIdx, burstIdx, typed);
}

/** @param {ReviewEncounter[]} encounters */
export function encounterStructureSignature(encounters) {
  return JSON.stringify((encounters || []).map(function(enc) {
    return {
      photo_ids: enc.photo_ids || [],
      bursts: (enc.bursts || []).map(function(burst) {
        return (burst && burst.photo_ids) || burst || [];
      }),
    };
  }));
}

/** @param {HTMLElement} node @param {number} encIdx @param {number | null} [burstIdx] */
function replaceSpeciesWidgetNode(node, encIdx, burstIdx) {
  if (!node || !state.pipelineResults || !currentReviewResults().encounters) return;
  const enc = requireReviewValue(currentReviewResults().encounters[encIdx]);
  if (!enc) return;
  var level = node.getAttribute('data-level') || (burstIdx != null ? 'burst' : 'encounter');
  var nodeBurst = node.getAttribute('data-burst');
  var targetBurstIdx = nodeBurst === '' || nodeBurst == null ? null : parseInt(nodeBurst, 10);
  node.outerHTML = renderSpeciesWidget(enc, encIdx, level, targetBurstIdx);
}

/** @param {number} encIdx @param {number | null} [burstIdx] */
function rerenderSpeciesWidgets(encIdx, burstIdx) {
  // Partial widget updates change the live card without regenerating its
  // cached markup. Invalidate it so Undo can restore a former state even
  // when that state happens to match the markup from the last full render.
  var rendered = pipelineReviewRenderedCards.get(encIdx);
  if (rendered) rendered.html = null;
  var selector = '[data-species-widget="1"][data-enc="' + encIdx + '"]';
  if (burstIdx != null) selector += '[data-burst="' + burstIdx + '"]';
  document.querySelectorAll(selector).forEach(function(node) {
    replaceSpeciesWidgetNode(/** @type {HTMLElement} */ (node), encIdx, burstIdx);
  });
}

/** @param {number} encIdx */
function speciesConfirmNeedsFullRender(encIdx) {
  if (state.hideConfirmed || state.speciesFilter) return true;
  // Reconcile both disappearing and newly introduced warnings. A partial
  // edit can make a previously confirmed burst unconfirmed, so the rendered
  // card alone cannot tell us whether its conflict tally needs updating.
  var rendered = pipelineReviewRenderedCards.get(encIdx);
  if (rendered && rendered.node.querySelector('.species-conflict-badge')) return true;
  var results = currentReviewResults();
  var enc = results.encounters[encIdx];
  if (!enc) return true;
  var ids = new Set(enc.photo_ids);
  /** @type {Record<number,ReviewPhoto>} */ var photoMap = {};
  results.photos.forEach(function(photo) {
    if (ids.has(photo.id)) photoMap[photo.id] = photo;
  });
  return Object.values(buildSpeciesConflictEvidence(photoMap, [enc])).some(issue => !!issue?.severity);
}

/** @param {number} encIdx @param {number | null} [burstIdx] @param {boolean} [forceFullRender] */
function refreshAfterSpeciesConfirm(encIdx, burstIdx, forceFullRender) {
  updateSummaryBar(refreshLocalSummaryCounts());
  if (forceFullRender || speciesConfirmNeedsFullRender(encIdx)) {
    renderResults();
  } else {
    rerenderSpeciesWidgets(encIdx, burstIdx);
  }
}

/** @param {Event} event @param {number} encIdx @param {number | null | undefined} burstIdx @param {string | null | undefined} speciesName */
export async function confirmSpecies(event, encIdx, burstIdx, speciesName) {
  if (event && event.stopPropagation) event.stopPropagation();
  closeAllDropdowns();

  // /api/encounters/species reloads and rewrites the saved cache on the
  // server, so calling it from a regrouped scope view would
  // overwrite the persisted review with only the scoped photo set. Block
  // it here — the inline species chip/dropdown buttons that call us have
  // no scope awareness of their own.
  if (isScopedReviewView() || (state.pipelineResults && currentReviewResults().source === 'browse-selection')) {
    notifyReadOnlyScopedView();
    return;
  }

  const enc = requireReviewValue(currentReviewResults().encounters[encIdx]);
  if (!enc) return;

  // Determine which species to confirm
  if (!speciesName) {
    if (burstIdx != null && enc.bursts && enc.bursts[burstIdx ?? -1]) {
      var ovr = requireReviewValue(requireReviewValue(enc.bursts)[burstIdx ?? -1]).species_override;
      speciesName = (ovr && ovr.species) || enc.confirmed_species || (enc.species ? enc.species[0] : null);
    } else {
      speciesName = enc.confirmed_species || (enc.species ? enc.species[0] : null);
    }
  }
  if (!speciesName) return;

  // Determine photo IDs
  var photoIds;
  if (burstIdx != null && enc.bursts && enc.bursts[burstIdx ?? -1]) {
    photoIds = requireReviewValue(requireReviewValue(enc.bursts)[burstIdx ?? -1]).photo_ids;
  } else {
    photoIds = enc.photo_ids;
  }
  photoIds = photoIdsInReviewScope(photoIds);
  if (!photoIds.length) return;
  /** @type {ReviewSpeciesEdit} */ var initial = {species: speciesName, photo_ids: photoIds};
  if (burstIdx != null) initial.burst_index = burstIdx;
  var previewKey = speciesConfirmPhotoKey(photoIds);
  if (speciesConfirmInFlight[previewKey]) return;
  speciesConfirmInFlight[previewKey] = true;
  rerenderSpeciesWidgets(encIdx, burstIdx);
  var body;
  try { body = await reviewEncounterSpecies(initial); }
  finally { delete speciesConfirmInFlight[previewKey]; rerenderSpeciesWidgets(encIdx, burstIdx); }
  if (!body) return;
  return applyReviewedSpecies(body, encIdx, burstIdx);
}

/** @param {ReviewSpeciesEdit} body @param {number} encIdx @param {number | null | undefined} burstIdx */
async function applyReviewedSpecies(body, encIdx, burstIdx) {
  if (isScopedReviewView() || currentReviewResults().source === 'browse-selection') return;
  var pendingKey = speciesConfirmPhotoKey(body.photo_ids);
  if (speciesConfirmInFlight[pendingKey]) return;
  speciesConfirmInFlight[pendingKey] = true;
  rerenderSpeciesWidgets(encIdx, burstIdx);

  var previousStructure = encounterStructureSignature(currentReviewResults().encounters);

  var resp;
  try {
    resp = await safeFetch('/api/encounters/species', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({...body, response_mode: 'compact'}),
    });
  } catch (e) {
    delete speciesConfirmInFlight[pendingKey];
    rerenderSpeciesWidgets(encIdx, burstIdx);
    return;
  }
  delete speciesConfirmInFlight[pendingKey];
  if (!resp || !resp.ok) {
    rerenderSpeciesWidgets(encIdx, burstIdx);
    return;
  }

  var forceFullRender = await applySpeciesResponse(resp, previousStructure);
  if (resp.low_confidence_photo_ids && resp.low_confidence_photo_ids.length) {
    showToast(
      'Tagged ' + resp.low_confidence_photo_ids.length + ' low-confidence detector ' +
      (resp.low_confidence_photo_ids.length === 1 ? 'photo' : 'photos'),
      'info'
    );
  }
  refreshAfterSpeciesConfirm(encIdx, burstIdx, forceFullRender);
  checkPendingSync();
  refreshLatestScopeSnapshotIfCurrent();
}

/** @param {ReviewSpeciesResponse} resp @param {string} previousStructure */
export async function applySpeciesResponse(resp, previousStructure) {
  var results = currentReviewResults();
  if (resp.response_mode === 'compact' && resp.encounter_changes) {
    var delta = resp.encounter_changes;
    var signature = encounterStructureSignature(results.encounters);
    var digest = await speciesStructureDigest(signature);
    if (isScopedReviewView()) return false;
    // Another tab or an in-flight response may have regrouped this review.
    // Never splice server indices into a different local structure.
    if (!digest || digest !== delta.base_structure_digest ||
        signature !== encounterStructureSignature(currentReviewResults().encounters)) {
      return reloadReviewAfterSpeciesChange();
    }
    results = currentReviewResults();
    var memberships = new Set(results.encounters.map(enc => JSON.stringify(enc.photo_ids)));
    if (!delta.removed.every(ids => memberships.has(JSON.stringify(ids)))) {
      return reloadReviewAfterSpeciesChange();
    }
    var removed = new Set(delta.removed.map(ids => JSON.stringify(ids)));
    var encounters = results.encounters.filter(enc => !removed.has(JSON.stringify(enc.photo_ids)));
    delta.upserts.forEach(function(update) {
      encounters.splice(update.index, 0, update.encounter);
    });
    results.encounters = encounters;
  } else if (resp.encounters) {
    results.encounters = resp.encounters;
  }
  if (resp.summary) results.summary = resp.summary;
  return encounterStructureSignature(results.encounters) !== previousStructure;
}

/** @param {string} signature @returns {Promise<string | null>} */
async function speciesStructureDigest(signature) {
  if (typeof crypto === 'undefined' || !crypto.subtle) return null;
  var bytes = await crypto.subtle.digest('SHA-256', new TextEncoder().encode(signature));
  return Array.from(new Uint8Array(bytes), byte => byte.toString(16).padStart(2, '0')).join('');
}

async function reloadReviewAfterSpeciesChange() {
  var seq = ++state.reviewScopeRequestSeq;
  var workspaceId = state.pipelineReviewWorkspaceId;
  try {
    var data = await safeFetch('/api/pipeline/page-init?include=results', {}, {toast: false});
    if (seq !== state.reviewScopeRequestSeq || workspaceId !== state.pipelineReviewWorkspaceId || isScopedReviewView()) return false;
    if (!data.results || (data.workspace_id != null && data.workspace_id !== workspaceId)) {
      showToast('Species saved, but the review changed. Reload to see the latest photo groups.', 'info');
      return false;
    }
    state.cachedPipelineResults = cloneReviewData(data.results);
    state.cachedResultsCacheInfo = cloneReviewData(data.results_cache_info || null);
    applyReviewResults(data.results, data.results_cache_info || null);
    return true;
  } catch (_) {
    showToast('Species saved, but the latest photo groups could not be loaded. Reload the review.', 'error');
    return false;
  }
}

/** @param {Event} event @param {number} encIdx @param {number | null} [burstIdx] */
export async function clearBurstOverride(event, encIdx, burstIdx) {
  event.stopPropagation();
  closeAllDropdowns();
  if (isScopedReviewView() || (state.pipelineResults && currentReviewResults().source === 'browse-selection')) {
    notifyReadOnlyScopedView();
    return;
  }
  const enc = requireReviewValue(currentReviewResults().encounters[encIdx]);
  if (!enc || !enc.bursts || !enc.bursts[burstIdx ?? -1]) return;
  var burst = enc.bursts[burstIdx ?? -1];
  try {
    var response = await safeFetch('/api/pipeline/save-cache', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({clear_override: {
        encounter_photo_ids: enc.photo_ids,
        burst_photo_ids: requireReviewValue(burst).photo_ids,
        expected_override: requireReviewValue(burst).species_override || null,
      }}),
    });
    if (response.encounters) currentReviewResults().encounters = response.encounters;
    if (response.summary) currentReviewResults().summary = response.summary;
  } catch (_) { return; }

  renderResults();
  updateSummaryBar(refreshLocalSummaryCounts());
  refreshLatestScopeSnapshotIfCurrent();
}

export function bindPipelineReviewSpeciesDropdown() {
    // Close dropdown on outside click
    document.addEventListener('click', function(e) {
      if (activeDropdown && !activeDropdown.contains(/** @type {Node | null} */ (e.target)) &&
          !/** @type {HTMLElement} */ (e.target).classList.contains('species-name')) {
        closeAllDropdowns();
      }
    });
}

export function registerPipelineReviewHistoryHooks() {
  // Grouping, flags and other photo edits share the durable library history.
  registerPageHooks({
    beforeHistoryChange: function() {
      if (Object.keys(pipelineReviewGroupFlagInFlight).length) {
        showToast('A photo edit is still finishing — try again in a moment', 'info');
        return false;
      }
      if (/** @type {HTMLElement | null} */ (document.querySelector('.grm-overlay.open, .inspect-overlay.open'))) {
        showToast('Finish or close Group Review before undoing saved edits', 'info');
        return false;
      }
      return true;
    },

    /** @param {unknown} change */
    afterHistoryChange: async function(change) {
      renderHistoryCacheStaleBanner(/** @type {{pipeline_cache_stale?: boolean; undone?: string; redone?: string; entry_id?: number}} */ (change));
      var seq = ++state.reviewScopeRequestSeq;
      var data = await safeFetch('/api/pipeline/page-init?include=results', {}, {toast: false});
      if (seq !== state.reviewScopeRequestSeq || !data || !data.results) return;
      var results = data.results;
      state.cachedPipelineResults = cloneReviewData(results);
      state.cachedResultsCacheInfo = cloneReviewData(data.results_cache_info || null);
      if (!isScopedReviewView()) applyReviewResults(results, data.results_cache_info || null);
      else loadReviewScopeResults();
    },
  });
}
