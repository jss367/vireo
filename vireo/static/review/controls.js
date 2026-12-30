// Toolbar and tabs: confidence, model, sort, photo size, stats, status tabs, and the Accept All button.
// ES module.

import { reviewCardCounts } from './cards.js';
import { visiblePendingCards } from './decisions.js';
import { renderFingerprintFilterPill, renderPhotoFilterPill } from './deep-links.js';
import { closeReviewVisibleRowsCache, openReviewVisibleRowsCache, renderGrid } from './grid.js';
import { showReviewPreview } from './loading.js';
import { renderReviewQueue } from './queue.js';
import { checkPendingSync, escapeAttr, escapeHtml } from './shared.js';
import { state } from './state.js';

/** @param {number} val */ export function setMinConfidence(val) {
  state.minConfidence = Number(val);
  renderAll();
}

/* ---------- Render ---------- */
export function renderAll() {
  showReviewPreview();
  // Nothing below changes a row or a filter, so the steps share one
  // filtered, sorted and indexed copy of the rows (see reviewVisibleRows).
  openReviewVisibleRowsCache();
  try {
    renderModelFilter();
    renderFingerprintFilterPill();
    renderPhotoFilterPill();
    renderStats();
    renderTabs();
    renderButtons();
    renderGrid();
    checkPendingSync();
    renderReviewQueue();
  } finally {
    closeReviewVisibleRowsCache();
  }
}

function renderModelFilter() {
  var sel = /** @type {HTMLSelectElement} */ (document.getElementById('modelFilter'));
  if (state.availableModels.length <= 1) {
    sel.style.display = 'none';
    return;
  }
  sel.style.display = '';
  sel.innerHTML = '<option value="all">All models (' + state.availableModels.length + ')</option>';
  state.availableModels.forEach(function(m) {
    var count = state.predictions.filter(function(p) { return p.model === m; }).length;
    var selected = state.currentModel === m ? ' selected' : '';
    sel.innerHTML += '<option value="' + escapeAttr(m) + '"' + selected + '>' + escapeHtml(m) + ' (' + count + ')</option>';
  });
}

/** @param {string} model */ export function switchModel(model) {
  state.currentModel = model;
  renderAll();
}

/** @param {string} sort */ export function changeSort(sort) {
  state.currentSort = sort;
  renderAll();
}

function renderStats() {
  if (state.mode !== 'review') return;
  // The tabs carry every count; the heading and the window title name the
  // one that says how much is left to do.
  var title = 'Identify species (' + (reviewCardCounts().pending || 0).toLocaleString() + ' pending cards)';
  /** @type {HTMLElement} */ (document.getElementById('title')).textContent = title;
  document.title = 'Vireo - ' + title;
}

function renderTabs() {
  var tabsEl = /** @type {HTMLElement} */ (document.getElementById('tabs'));
  if (state.mode !== 'review') {
    tabsEl.innerHTML = '';
    return;
  }
  var counts = reviewCardCounts();

  var tabs = [
    { id: 'all', label: 'All' },
    { id: 'pending', label: 'Pending' },
    { id: 'accepted', label: 'Accepted' },
    { id: 'rejected', label: 'Rejected' },
  ];
  tabsEl.innerHTML = tabs.map(function(t) {
    var cls = state.currentTab === t.id ? 'tab active' : 'tab';
    var count = counts[t.id] || 0;
    return '<div class="' + cls + '" data-tab="' + t.id + '" title="' + count.toLocaleString() + ' cards">' +
      t.label + '<span class="count">' + count.toLocaleString() + '</span></div>';
  }).join('');
}

/** @param {string} tab */ export function switchTab(tab) {
  state.currentTab = tab;
  renderAll();
}

export function renderButtons() {
  var acceptAllBtn = /** @type {HTMLButtonElement} */ (document.getElementById('acceptAllBtn'));
  if (state.predictionsReloading) {
    acceptAllBtn.style.display = '';
    acceptAllBtn.disabled = true;
    acceptAllBtn.textContent = 'Reloading…';
    return;
  }
  acceptAllBtn.disabled = false;
  var pending = visiblePendingCards().length;
  if (pending > 0) {
    acceptAllBtn.style.display = '';
    acceptAllBtn.textContent = 'Accept All (' + pending.toLocaleString() + ')';
  } else {
    acceptAllBtn.style.display = 'none';
  }
}

/* ---------- Settings ---------- */
/** @param {string} val */ export function updateThumbSize(val) {
  var parsed = parseInt(val, 10);
  if (isNaN(parsed)) parsed = 400;
  state.thumbSize = Math.max(200, Math.min(600, parsed));

  var slider = /** @type {HTMLInputElement} */ (document.getElementById('thumbSizeSlider'));
  if (slider) slider.value = String(String(state.thumbSize));
  var value = /** @type {HTMLElement} */ (document.getElementById('thumbSizeVal'));
  if (value) value.textContent = state.thumbSize + 'px';
  var grid = /** @type {HTMLElement} */ (document.getElementById('grid'));
  if (grid) grid.style.setProperty('--card-width', state.thumbSize + 'px');

}
