// Group Review zones and cards, selection, and the loupe's photo and predictions.
// ES module.

import { reviewRelativeScore, reviewScoreBasis } from './evidence.js';
import { _grmUpdateIndicator, grmRefreshResetAllVisibility } from './group-cards.js';
import { grmUpdateApplyLabel } from './group-changes.js';
import {
  _grmApplyAllCardTransforms, grmHideSelectedEyeCrosshair, grmLoupeReset, grmUpdateSelectedEyeCrosshair,
} from './group-loupe.js';
import {
  _grmAfterLoupeSourceChange, grmLoupePhotoUrl, grmNaturalDims, grmPhotoUrl, grmUpdateResLabel, grmView,
} from './group-resolution.js';
import { grmState } from './group-session.js';
import { comparisonItems, decisionButtons, escapeAttr, escapeHtml, syncBurstComparison } from './shared.js';

export function renderGroupModal() {
  var items = grmState.items.filter(function(it) { return !grmState.removed.has(it.id); });

  // Find AI best
  /** @type {number|null} */ var bestId = null;
  var bestScore = -1;
  items.forEach(function(it) {
    if ((it.quality_score || 0) > bestScore) { bestScore = it.quality_score || 0; bestId = it.photo_id; }
  });

  /** @param {ReviewPrediction} it @param {number} index */ function renderCard(it, index) {
    var isBest = it.photo_id === bestId;
    var isSelected = grmState.selectedIds && grmState.selectedIds.has(it.photo_id);
    var cls = 'grm-card' + (isSelected ? ' selected' : '') + (isBest ? ' ai-best' : '');
    var qScore = it.quality_score != null ? Math.round(it.quality_score * 100) : '-';
    var sharp = it.subject_sharpness != null ? Math.round(it.subject_sharpness) : (it.sharpness != null ? Math.round(it.sharpness) : '-');
    var boxSharp = it.box_sharpness != null ? Math.round(it.box_sharpness) : null;
    var confPct = reviewRelativeScore(it.confidence);

    var src = grmPhotoUrl(it);
    var nat = grmNaturalDims(it);
    var imgStyle = 'width:' + nat.w + 'px;height:' + nat.h + 'px;';
    var scoresHtml = 'Q: <span class="score-val">' + qScore + '</span> S: <span class="score-val">' + sharp + '</span>';
    if (boxSharp != null) scoresHtml += ' Box: <span class="score-val">' + boxSharp + '</span>';
    return '<div class="' + cls + '" data-photo-id="' + it.photo_id + '" data-number="' + (index + 1) + '" data-pred-id="' + it.id + '"' +
      ' data-nat-w="' + nat.w + '" data-nat-h="' + nat.h + '">' +
      '<div class="grm-card-img-box">' +
      '<img alt="' + escapeAttr(it.filename) + '" src="' + src + '" style="' + imgStyle + '" loading="lazy" draggable="false">' +
      '<span class="grm-card-data"></span><span class="grm-fallback">No usable eye · full frame</span></div>' +
      '<div class="grm-card-info" title="' + escapeAttr(it.filename + ' · ' + it.species + ' · ' + confPct + '%' + reviewScoreBasis(it) + ' · ' + (it.model || '') + ' · Quality ' + qScore + ' · Sharpness ' + sharp) + '">' +
        '<div class="grm-card-species">' + (isBest ? '★ ' : '') + escapeHtml(it.species || '') + ' <span style="font-weight:400;color:var(--text-dim,#888);">' + confPct + '%' + reviewScoreBasis(it) + ' · ' + escapeHtml(it.model || grmState.model || '') + '</span></div>' +
        '<div class="grm-card-scores">' + scoresHtml + '</div>' +
      '</div>' + decisionButtons(index + 1) +
    '</div>';
  }

  /** @type {HTMLElement} */ (document.getElementById('grmCandidates')).innerHTML = items.map(renderCard).join('');

  // Species input — prefill with the group consensus. Matches the backend
  // consensus_prediction algorithm: pick the species with the highest sum of
  // per-frame confidence (== count × avg_confidence), tie-broken by vote count.
  if (!grmState.initialized && items.length > 0) {
    /** @type {Record<string,{count:number;confSum:number}>} */ var votes = {};
    items.forEach(function(it) {
      if (!it.species) return;
      if (!votes[it.species]) votes[it.species] = { count: 0, confSum: 0 };
      var vote = votes[it.species]; if (vote) vote.count += 1;
      if (vote) vote.confSum += (it.confidence || 0);
    });
    var consensus = '';
    var bestConf = -1, bestCount = -1;
    Object.keys(votes).forEach(function(sp) {
      var v = votes[sp]; if (!v) return;
      if (v.confSum > bestConf || (v.confSum === bestConf && v.count > bestCount)) {
        bestConf = v.confSum;
        bestCount = v.count;
        consensus = sp;
      }
    });
    grmState.initialized = true;
    /** @type {HTMLInputElement} */ (document.getElementById('grmSpecies')).value = consensus;
  }

  syncBurstComparison();
  grmUpdateApplyLabel();

  // Re-apply offset indicators and the per-card transforms — cover-fit
  // always needs an explicit transform now that <img>s are laid out at
  // natural source-pixel size. innerHTML wipes inline styles each render.
  document.querySelectorAll(/** @type {'div'} */ ('.grm-card')).forEach(function(card) {
    _grmUpdateIndicator(card);
  });
  _grmApplyAllCardTransforms(grmView.loupeLastX, grmView.loupeLastY);
  grmRefreshResetAllVisibility();
}

export function _grmVisibleItems() {
  return grmState.items.filter(function(it) { return !grmState.removed.has(it.id); });
}

export function _grmEnsureSelectedIds() {
  if (!grmState.selectedIds) grmState.selectedIds = new Set();
  return grmState.selectedIds;
}

export function grmSyncZoneCards() {
  const visible = new Set(_grmVisibleItems().map(it => it.photo_id));
  document.querySelectorAll('#grmCandidates .grm-card').forEach(card => {
    if (!visible.has(Number(card.getAttribute('data-photo-id')))) card.remove();
  });
  syncBurstComparison();
  grmRefreshResetAllVisibility();
  grmUpdateApplyLabel();
}

/** @param {number|string} anchorId @param {number|string} photoId */ function _grmSelectRange(anchorId, photoId) {
  var selectedIds = _grmEnsureSelectedIds();
  var items = comparisonItems();
  var a = items.findIndex(function(it) { return it.id === anchorId; });
  var b = items.findIndex(function(it) { return it.id === photoId; });
  if (a < 0 || b < 0) {
    selectedIds.add(photoId);
    return;
  }
  var start = Math.min(a, b);
  var end = Math.max(a, b);
  for (var i = start; i <= end; i++) {
    var item = items[i]; if (item) selectedIds.add(item.id);
  }
}

/** @param {number|string} photoId @param {string} mode */ export function grmSelect(photoId, mode) {
  var selectedIds = _grmEnsureSelectedIds();
  if (mode === 'toggle') {
    if (selectedIds.has(photoId)) {
      selectedIds.delete(photoId);
      if (grmState.selected === photoId) {
        var remaining = Array.from(selectedIds);
        grmState.selected = remaining[remaining.length - 1] ?? null;
      }
    } else {
      selectedIds.add(photoId);
      grmState.selected = photoId;
      grmState.selectionAnchor = photoId;
    }
  } else if (mode === 'range') {
    if (!grmState.selectionAnchor) grmState.selectionAnchor = grmState.selected || photoId;
    _grmSelectRange(grmState.selectionAnchor, photoId);
    grmState.selected = photoId;
  } else {
    if (mode !== 'focus' && grmState.selected === photoId && selectedIds.size === 1 && selectedIds.has(photoId)) {
      selectedIds.clear();
      grmState.selected = null;
      grmState.selectionAnchor = null;
    } else {
      selectedIds.clear();
      selectedIds.add(photoId);
      grmState.selected = photoId;
      grmState.selectionAnchor = photoId;
    }
  }
  syncBurstComparison();
  grmRefreshSelectedLoupe();
}

export function grmRefreshSelectedLoupe() {
  var loupeImg = /** @type {HTMLImageElement} */ (document.getElementById('grmLoupePhoto'));
  var loupeInfo = /** @type {HTMLElement} */ (document.getElementById('grmLoupeInfo'));
  var loupePreds = /** @type {HTMLElement} */ (document.getElementById('grmLoupePreds'));
  if (!loupeImg || !loupeInfo || !loupePreds) return;
  if (grmState.selected) {
    var nextSrc = grmLoupePhotoUrl(grmState.selected);
    if (loupeImg.getAttribute('src') !== nextSrc) {
      grmHideSelectedEyeCrosshair();
      loupeImg.src = nextSrc;
      _grmAfterLoupeSourceChange();
    } else {
      grmUpdateSelectedEyeCrosshair();
    }
    var item = grmState.items.find(function(it) { return it.photo_id === grmState.selected; });
    if (item) {
      var sharp = item.subject_sharpness != null ? Math.round(item.subject_sharpness) : (item.sharpness != null ? Math.round(item.sharpness) : '?');
      var boxSharp = item.box_sharpness != null ? ' — box sharpness: ' + Math.round(item.box_sharpness) : '';
      loupeInfo.textContent = (item.filename || '') + ' — sharpness: ' + sharp + boxSharp + ' — move cursor to compare';
      loupePreds.innerHTML = renderLoupePreds(item);
    }
    grmUpdateResLabel();
  } else {
    grmHideSelectedEyeCrosshair();
    loupeImg.src = '';
    loupeInfo.textContent = 'Select a photo to preview. Hover to compare sharpness across all frames.';
    loupePreds.innerHTML = '';
    grmLoupeReset();
  }
}

/** @param {ReviewPrediction} item */ function renderLoupePreds(item) {
  var preds = [];
  if (item.species) {
    preds.push({ species: item.species, confidence: item.confidence || 0, top: true });
  }
  (item.alternatives || []).forEach(function(a) {
    preds.push({ species: a.species, confidence: a.confidence || 0, top: false });
  });
  preds = preds.slice(0, 5);
  var header = '<div class="grm-loupe-preds-title">This photo\u2019s top predictions</div>';
  if (!preds.length) {
    return header + '<div class="grm-loupe-preds-empty">No predictions available.</div>';
  }
  return header + preds.map(function(p) {
    return '<div class="grm-loupe-preds-row' + (p.top ? ' top' : '') + '">' +
      '<span>' + escapeHtml(p.species) + '</span>' +
      '<span class="conf">' + reviewRelativeScore(p.confidence) + '% relative</span>' +
    '</div>';
  }).join('');
}
