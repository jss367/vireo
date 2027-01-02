import { restoreOverlayFocus, safeFetch } from './navbar-shared-helpers.js';

/** @type {number | null} */ var _pipelineEscToken = null;
/** @type {HTMLElement | null} */ var _pipelineReturnFocus = null;

/** @param {number} photoId */
export function openPipeline(photoId) {
  var alreadyOpen = !!_pipelineEscToken;
  if (!alreadyOpen) _pipelineReturnFocus = document.activeElement instanceof HTMLElement ? document.activeElement : null;
  if (alreadyOpen) Keymap.popEsc(_pipelineEscToken ?? -1);
  _pipelineEscToken = Keymap.pushEsc(function() { closePipeline(); });

  var overlay = /** @type {HTMLElement} */ (document.getElementById('pipelineOverlay'));
  var content = /** @type {HTMLElement} */ (document.getElementById('pipelineContent'));
  overlay.classList.add('active');
  if (!alreadyOpen) Keymap.lockBodyScroll();
  content.innerHTML = '<p style="color:var(--text-dim);">Loading analysis results…</p>';

  /** @type {Promise<NavPipelinePhotoData>} */ (safeFetch('/api/photos/' + photoId + '/pipeline', {}, { toast: false }))
    .then(function(/** @type {NavPipelinePhotoData} */ data) { renderPipeline(data, photoId); })
    .catch(function(e) { content.innerHTML = '<p style="color:var(--danger);">Failed to load: ' + escapeHtml(e.message) + '</p>'; });
}

export function closePipeline() {
  var ownedFocus = document.getElementById('pipelineOverlay')?.contains(document.activeElement);
  var returnFocus = _pipelineReturnFocus;
  _pipelineReturnFocus = null;
  var wasOpen = !!_pipelineEscToken;
  if (wasOpen) { Keymap.popEsc(_pipelineEscToken ?? -1); _pipelineEscToken = null; }
  /** @type {HTMLElement} */ (document.getElementById('pipelineOverlay')).classList.remove('active');
  if (wasOpen) Keymap.unlockBodyScroll();
  if (wasOpen && ownedFocus) restoreOverlayFocus(returnFocus);
}

// Raw match scores come in two scales that must never be mixed: a bounded
// cosine similarity (BioCLIP) and an unbounded class logit (iNat21). Render
// each at the precision its scale deserves; the server already refuses to
// compare one against a threshold calibrated for the other.
/** @param {unknown} value @param {string} [scoreKind] */
function formatMatchScore(value, scoreKind) {
  if (value == null) return '—';
  return scoreKind === 'logit' ? Number(value).toFixed(1) : Number(value).toFixed(3);
}

// The one line that answers what a confidence pill gets read as: did anything
// in the list actually match? "uncalibrated" and "unavailable" deliberately
// render as neither pass nor fail — no threshold means no verdict, and
// dressing a missing verdict up as a passing one is the exact failure this
// whole surface exists to remove.
/** @type {Record<string,{color: string; label: string}>} */ var MATCH_SUMMARY_STYLES = {
  unlisted:     { color: 'var(--warning)', label: 'No good match in this label list' },
  listed:       { color: 'var(--accent)',  label: 'Matched a label in this list' },
  uncalibrated: { color: 'var(--text-dim)', label: 'Match strength recorded, not judged' },
  unavailable:  { color: 'var(--text-dim)', label: 'Match strength not recorded' },
};

// The photo-level state alone is not safe to render. It resolves to `listed`
// as soon as ONE run clears its floor, and a photo can hold two species or be
// scored by two models — so "matched a label" would sit above a table in which
// a specific run explicitly matched nothing. Whenever a positively-failing run
// exists it takes the headline, and the failing runs are named individually.
/** @param {NavMatchSummary | null | undefined} summary */
function renderMatchSummary(summary) {
  if (!summary || !summary.state) return '';
  var failures = summary.unlisted_runs || [];
  var mixed = summary.state !== 'unlisted' && failures.length > 0;
  var style = mixed
    ? { color: 'var(--warning)',
        label: failures.length + (failures.length === 1 ? ' run' : ' runs') +
               ' matched nothing in the label list' }
    : MATCH_SUMMARY_STYLES[summary.state];
  if (!style) return '';
  var html = '<div class="pipeline-match-summary" style="border-left:3px solid ' +
    style.color + ';padding:8px 10px;margin:8px 0;background:var(--bg-secondary);border-radius:0 4px 4px 0;">';
  html += '<div style="color:' + style.color + ';font-weight:600;font-size:13px;">' +
    escapeHtml(style.label) + '</div>';
  if (mixed) {
    // Name the detection as well as the model: with two animals in the frame
    // "BioCLIP failed" is ambiguous about which subject it failed on, and the
    // per-run table below is keyed by detection.
    failures.forEach(function(run) {
      html += '<div style="color:var(--text-dim);font-size:12px;margin-top:4px;">' +
        escapeHtml(run.classifier_model || run.model || '') +
        ' on detection ' + escapeHtml(String(run.detection_id)) + ': ' +
        escapeHtml(run.explanation || '') + '</div>';
    });
    // Why the photo is not being called unidentifiable has three different
    // answers, and saying the wrong one would invent a passing grade nobody
    // gave. `listed` means another run genuinely cleared its floor. Otherwise
    // a run was never judged — but "no floor was calibrated for it" and "it
    // recorded no match strength at all" are different facts with different
    // fixes (calibrate vs. re-classify), so the blocking runs are read back
    // rather than assumed (CodeRabbit on ecb275c).
    var blockers = (summary.runs || []).filter(function(r) {
      return r && (r.state === 'uncalibrated' ||
                   (r.state === 'unavailable' && r.blocks_unlisted));
    });
    var blockedByUncalibrated = blockers.some(function(r) {
      return r.state === 'uncalibrated';
    });
    var blockedByUnrecorded = blockers.some(function(r) {
      return r.state === 'unavailable';
    });
    var mixedReason;
    if (summary.state === 'listed') {
      mixedReason = 'Another run on this photo did clear its floor, so the ' +
        'photo is not unidentifiable — but the predictions from the runs ' +
        'above are the closest available labels, not matches.';
    } else {
      var unjudgedBecause = blockedByUncalibrated && blockedByUnrecorded
        ? 'one with no calibrated floor for its score, another with no ' +
          'recorded match strength at all'
        : blockedByUnrecorded
          ? 'with no recorded match strength'
          : 'with no calibrated floor for its score';
      mixedReason = 'Another run on this photo went unjudged (' +
        unjudgedBecause + '), so the photo is not being called unmatched on ' +
        'the strength of the runs above — but nothing has vouched for it ' +
        'either.';
    }
    html += '<div style="color:var(--text-muted);font-size:11px;margin-top:6px;">' +
      escapeHtml(mixedReason) + '</div>';
  } else {
    (summary.assessments || []).forEach(function(a) {
      if (!a || !a.explanation) return;
      html += '<div style="color:var(--text-dim);font-size:12px;margin-top:4px;">' +
        escapeHtml(a.model) + ': ' + escapeHtml(a.explanation) + '</div>';
    });
  }
  // Only offer calibration when calibration is actually the missing piece. A
  // run that recorded no match strength has nothing for a floor to judge, so
  // pointing the user at the calibration script would send them to fix
  // something that is not broken.
  var suggestCalibration = summary.state === 'uncalibrated' && (
    !summary.runs ||
    summary.runs.some(function(r) { return r && r.state === 'uncalibrated'; })
  );
  if (suggestCalibration) {
    html += '<div style="color:var(--text-muted);font-size:11px;margin-top:6px;">' +
      'Run scripts/calibrate_match_threshold.py to derive a floor from your own confirmed IDs.</div>';
  }
  html += '</div>';
  return html;
}

// One run's own verdict, for the table that lists every run this photo has.
// A run against a label list the user has since replaced is labelled
// superseded rather than pass/fail: the number is real, but judging it beside
// the current list's rows would put a verdict from an abandoned list next to
// predictions it never produced. `is_current` is set by the same
// latest-fingerprint rule the predictions table is pinned to.
/** @type {Record<string,{color: string; label: string; title: string}>} */ var MATCH_RUN_VERDICTS = {
  unlisted:     { color: 'var(--warning)',  label: 'no match',
                  title: 'Nothing in this label list matched, by the calibrated floor for this model.' },
  listed:       { color: 'var(--accent)',   label: 'match',
                  title: 'The best label cleared the calibrated floor for this model.' },
  uncalibrated: { color: 'var(--text-dim)', label: 'not judged',
                  title: 'Score recorded, but no threshold is calibrated for this model.' },
  unavailable:  { color: 'var(--text-dim)', label: 'not recorded',
                  title: 'No raw score was stored for this run.' },
};

/** @param {NavMatchRun} row */
function matchRunVerdict(row) {
  if (row.is_current === 0 || row.is_current === false) {
    return {
      color: 'var(--text-muted)', label: 'superseded',
      title: 'Run against a label list that has since been replaced for this ' +
             'detection. Kept for history; it does not affect the verdict above.',
    };
  }
  if (row.part_of != null) {
    return {
      color: 'var(--text-muted)', label: 'likely part',
      title: 'This crop likely shows part of a larger animal. Its guess is excluded from species suggestions.',
    };
  }
  var state = (row.assessment && row.assessment.state) || 'unavailable';
  return MATCH_RUN_VERDICTS[state] || /** @type {{color: string; label: string; title: string}} */ (MATCH_RUN_VERDICTS.unavailable);
}

// The run's best background prompt beside its best label. A region that
// matched "tree bark" about as well as any species is flagged, since its
// best label is then the species nearest to scenery, not an identification.
/** @param {NavMatchRun} r */
function backgroundCell(r) {
  var bg = r.background;
  if (!bg || bg.background_score == null) return '<td style="color:var(--text-dim);">—</td>';
  var text = escapeHtml(formatMatchScore(bg.background_score, r.score_kind)) +
    ' <span style="color:var(--text-dim);">' + escapeHtml(String(bg.background_prompt || '')) + '</span>';
  var color = bg.state === 'background' ? 'var(--warning)' : 'var(--text-primary)';
  return '<td style="color:' + color + ';" title="' + escapeAttr(String(bg.explanation || '')) + '">' + text + '</td>';
}

// Every recorded run on this photo, including the ones step 4's table cannot
// show: full-image classification and detections under the current detector
// threshold. Those are routinely where the species a user is asking about
// actually came from, so listing them here is the difference between the
// inspector explaining the photo and quietly omitting the relevant half.
/** @param {NavMatchRun[] | undefined} rows @param {Record<number, number>} numbers */
function renderMatchScoreTable(rows, numbers) {
  if (!rows || rows.length === 0) return '';
  var html = '<div style="margin-top:10px;">';
  html += '<div class="pipeline-stat" style="color:var(--text-muted);">Match strength per run</div>';
  html += '<table class="pipeline-table"><tr><th>Model</th><th>Best label</th><th>Match</th>' +
    '<th>Margin</th><th>Background</th><th>Labels</th><th>Detection</th><th>Verdict</th></tr>';
  rows.forEach(function(r) {
    var region = numbers[r.detection_id ?? -1];
    var det = r.detector_model === 'full-image'
      ? 'full image'
      : (region == null ? '' : '#' + region + ' ') +
        escapeHtml(String(r.detector_model || '')) + ' ' +
        (r.detector_confidence == null ? '' : Math.round(r.detector_confidence * 100) + '%');
    if (r.part_of != null && numbers[r.part_of] != null) det += ' · part of #' + numbers[r.part_of];
    var verdict = matchRunVerdict(r);
    html += '<tr>' +
      '<td style="color:var(--text-dim);">' + escapeHtml(r.classifier_model) + '</td>' +
      '<td>' + escapeHtml(r.top_species || '—') + '</td>' +
      '<td>' + escapeHtml(formatMatchScore(r.max_match_score, r.score_kind)) + '</td>' +
      '<td style="color:var(--text-dim);">' + escapeHtml(formatMatchScore(r.match_margin, r.score_kind)) + '</td>' +
      backgroundCell(r) +
      '<td style="color:var(--text-dim);">' + (r.label_count == null ? '—' : r.label_count) + '</td>' +
      '<td style="color:var(--text-dim);">' + det + '</td>' +
      '<td style="color:' + verdict.color + ';" title="' + escapeAttr(verdict.title) + '">' +
        escapeHtml(verdict.label) + '</td>' +
    '</tr>';
  });
  html += '</table></div>';
  return html;
}

/** @param {NavInspectorRegion[] | undefined} regions @returns {Record<number, number>} */
function regionNumbers(regions) {
  /** @type {Record<number, number>} */
  var numbers = {};
  (regions || []).forEach(function(r) { numbers[r.detection_id] = r.number; });
  return numbers;
}

/** @param {NavBox} b */
function boxStyle(b) {
  return 'left:' + (b.x * 100) + '%;top:' + (b.y * 100) + '%;width:' + (b.w * 100) + '%;height:' + (b.h * 100) + '%;';
}

// What Highlights does with each region: the server's
// species_memberships.explain_subject_roles, in words.
/** @param {NavInspectorRegion} r @param {number} floorPct */
function highlightsRoleText(r, floorPct) {
  var sp = r.highlights_species ? '“' + r.highlights_species + '”' : '';
  switch (r.highlights_role) {
    case 'tagged': return 'Matches your tag ' + sp;
    case 'bucket': return 'Opens the ' + sp + ' bucket';
    case 'second_species': return 'Opens the ' + sp + ' bucket as a second species';
    case 'same_species': return 'Same species as another region (' + sp + ')';
    case 'tags_disagree': return 'Not shown: your tags on this photo match none of its regions';
    case 'background': return 'Not shown: matched background scenery about as well as any species';
    case 'conflicting_labels':
      return 'Possible background. Nearby photos give conflicting guesses for this area (' +
        (r.conflicting_labels || []).join(', ') + '). ' +
        (r.nearby_dismissals ? 'Overlapping boxes in ' + r.nearby_dismissals + ' other photos were marked “Not an animal”. ' : '') +
        'Omitted from species suggestions.';
    case 'below_floor': return 'Not shown: a second region needs a detector score of at least ' + floorPct + '%';
    case 'spans_frame': return 'Not shown: spans the frame, so it is treated as scenery beside the subject';
    default: return 'Not classified yet';
  }
}

/** @param {NavInspectorRegion} r */
function regionDetectorText(r) {
  if (r.detector_model === 'reviewer-selected') return 'drawn by you';
  var text = escapeHtml(String(r.detector_model || '')) + ' ' + Math.round(r.detector_confidence * 100) + '%';
  // The detector's score is for its own label. A person or vehicle region
  // is listed here only because the classifier recognized an animal in it,
  // or because the reviewer said it holds one.
  if (r.faint_reason) return escapeHtml(r.faint_reason);
  if (r.detector_category) {
    text += ' as ' + escapeHtml(r.detector_category)
      + (r.kept_by === 'reviewer' ? ', kept: you marked it as an animal' : ', kept: the classifier recognized an animal');
  }
  return text;
}

// Every region the detector kept, numbered as drawn on the image, so a
// species in the tables below can be traced to the part of the photo it
// came from, and the subject the lightbox shows can be told apart from a
// trunk strip beside it.
/** @param {NavInspectorRegion[]} regions @param {number} floorPct */
function renderRegionTable(regions, floorPct) {
  var html = '<table class="pipeline-table" style="margin-top:8px;"><tr><th>#</th><th>Detector</th>' +
    '<th>Best label</th><th>Lightbox</th><th>Highlights</th></tr>';
  regions.forEach(function(r) {
    var label = r.top_species
      ? escapeHtml(r.top_species) + ' <span style="color:var(--text-dim);">' + Math.round(Number(r.top_confidence) * 100) + '%</span>'
      : '—';
    var subject = r.is_subject ? '<b>Subject</b>' + (r.chosen ? ' (your choice)' : '') : '—';
    if (r.spans_frame) subject += ' <span style="color:var(--text-dim);">· spans frame</span>';
    html += '<tr><td>' + r.number + '</td><td style="color:var(--text-dim);">' + regionDetectorText(r) + '</td>' +
      '<td>' + label + '</td><td>' + subject + '</td>' +
      '<td style="color:var(--text-dim);">' + escapeHtml(highlightsRoleText(r, floorPct)) +
      // The server's sentence when a nearby-species list chose the species
      // Highlights names over the best label (nearby_species.explain_pick).
      (r.location_pick ? '<div class="pipeline-location-pick">By location: ' + escapeHtml(r.location_pick) + '</div>' : '') +
      '</td></tr>';
  });
  html += '</table>';
  return html;
}

/**
 * Overlay every region within the image frame; keep captions outside it.
 * @param {number} photoId @param {NavBox} db @param {NavBox | null | undefined} cropBox
 * @param {NavInspectorRegion[]} [regions]
 */
function renderDetectionImage(photoId, db, cropBox, regions = []) {
  var hasCrop = cropBox?.x != null;
  var overlays = regions.length ? regions.map(function(r) {
    return '<div class="' + (r.is_subject ? 'pipeline-det-box' : 'pipeline-region-box') + '" style="' + boxStyle(r.box) + '">' +
      '<span class="pipeline-region-tag">' + r.number + '</span></div>';
  }).join('') : '<div class="pipeline-det-box" style="' + boxStyle(db) + '"></div>';
  var legend = regions.length
    ? 'Bold box = subject; other numbered boxes = retained regions'
    : 'Solid box = detection';
  return '<div class="pipeline-images"><div class="pipeline-img-wrap"><div class="pipeline-img-frame">' +
    '<img src="/photos/' + photoId + '/full" alt="Detection">' + overlays +
    (hasCrop ? '<div class="pipeline-crop-box" style="' + boxStyle(/** @type {NavBox} */ (cropBox)) + '"></div>' : '') +
    '</div><div class="pipeline-img-label">' + legend +
    (hasCrop ? ', dashed box = classifier crop' : '') + '</div></div></div>';
}

/** @param {NavPipelinePhotoData} data @param {number} photoId */
function renderDetectionStep(data, photoId) {
  var diag = data.classification_diagnostics || {};
  var detectorThresholdPct = Math.round((diag.detector_confidence_threshold != null ? diag.detector_confidence_threshold : 0.2) * 100);
  var maxDetectorPct = diag.max_detector_confidence != null ? Math.round(diag.max_detector_confidence * 100) : null;
  var regions = data.regions || [];
  var html = '<div class="pipeline-step">' +
    '<div class="pipeline-step-header"><span class="pipeline-step-num">2</span><span class="pipeline-step-title">Subject Detection (MegaDetector)</span></div>';
  if (data.selection_explanation) html += '<p>' + escapeHtml(data.selection_explanation) + '</p>';
  if (diag.part_count) {
    html += '<p>' + diag.part_count + (diag.part_count === 1 ? ' smaller box likely shows' : ' smaller boxes likely show') +
      ' part of a larger animal. Vireo excludes these crops from species suggestions.</p>';
  }
  if (data.detection_box && data.detection_box.x != null) {
    var db = /** @type {NavBox} */ (data.detection_box);
    var cropBox = data.crop_box;
    html += renderDetectionImage(photoId, db, cropBox, regions) +
      '<div style="margin-top:8px;">' +
        '<div class="pipeline-stat">Subject confidence: <b>' + Math.round(Number(data.detection_conf) * 100) + '%</b></div>' +
        '<div class="pipeline-stat">Subject size: <b>' + Math.round((db.w * db.h) * 10000) / 100 + '%</b> of frame</div>' +
      '</div>';
  } else if ((diag.hidden_detection_count || 0) > 0) {
    html += '<p style="color:var(--text-dim);font-size:13px;">No subject above the current detector threshold. ' +
      diag.hidden_detection_count + ' lower-confidence detection' + (diag.hidden_detection_count === 1 ? ' is' : 's are') +
      ' stored' + (maxDetectorPct != null ? ' (best ' + maxDetectorPct + '%, threshold ' + detectorThresholdPct + '%)' : '') + '.</p>';
  } else if (diag.blank_frame) {
    html += blankFrameNote('Subject detection');
  } else {
    html += '<p style="color:var(--text-dim);font-size:13px;">No subject detected</p>';
  }
  if (regions.length) {
    html += renderRegionTable(regions, Math.round((data.secondary_subject_floor ?? 0.5) * 100));
  }
  return html + '</div>';
}

// Predictions from every region in one table, grouped by region in the
// order the image numbers them, so a runner-up row is never mistaken for
// a guess about the subject when it came from another region.
/** @param {NavPipelinePrediction[]} predictions @param {Record<number, number>} numbers */
function renderPredictionTable(predictions, numbers) {
  var rows = predictions.slice().sort(function(a, b) {
    var ra = numbers[a.detection_id ?? -1] ?? Infinity;
    var rb = numbers[b.detection_id ?? -1] ?? Infinity;
    return ra - rb || b.confidence - a.confidence;
  });
  var html = '<table class="pipeline-table"><tr><th>Region</th><th>Species</th><th>Confidence</th><th>Match</th><th>Model</th><th>Status</th><th>Category</th></tr>';
  rows.forEach(function(p) {
    var pct = Math.round(p.confidence * 100);
    var statusColor = p.status === 'accepted' ? 'var(--accent)' : p.status === 'rejected' ? 'var(--danger)' : 'var(--text-dim)';
    var region = numbers[p.detection_id ?? -1];
    // Species/model values can carry user-typed text (freeform species
    // confirms, custom label files) — escape before interpolating.
    html += '<tr>' +
      '<td style="color:var(--text-dim);">' + (region == null ? '—' : '#' + region) + '</td>' +
      '<td>' + escapeHtml(p.species) + (p.scientific_name ? '<br><span style="font-size:11px;color:var(--text-dim);font-style:italic;">' + escapeHtml(p.scientific_name) + '</span>' : '') + '</td>' +
      '<td><span class="pipeline-conf-bar" style="width:' + pct + 'px;"></span> ' + pct + '%</td>' +
      '<td style="color:var(--text-dim);" title="Raw pre-softmax match score — absolute, and unchanged by which other labels are in the list">' +
        (p.match_score == null ? '&mdash;' : escapeHtml(formatMatchScore(p.match_score))) + '</td>' +
      '<td style="color:var(--text-dim);">' + escapeHtml(p.model) + '</td>' +
      '<td style="color:' + statusColor + ';">' + escapeHtml(p.status) + '</td>' +
      '<td style="color:var(--text-dim);">' + escapeHtml(p.category) + '</td>' +
    '</tr>';
  });
  return html + '</table>';
}

/** @param {NavPipelinePhotoData} data */
function renderOriginalStep(data) {
  var html = '';
  html += '<div class="pipeline-step">' +
    '<div class="pipeline-step-header"><span class="pipeline-step-num">1</span><span class="pipeline-step-title">Original Image</span></div>' +
    '<div class="pipeline-stat"><b>' + escapeHtml(data.filename) + '</b></div>' +
    (data.width ? '<div class="pipeline-stat">' + data.width + ' &times; ' + data.height + '</div>' : '') +
    (data.timestamp ? '<div class="pipeline-stat">' + escapeHtml(window.VireoTime.captureDateTime(data.timestamp, true)) + '</div>' : '') +
    '</div>';
  return html;
}

/** @param {NavPipelinePhotoData} data @param {number} photoId */
function renderCropStep(data, photoId) {
  var hasDetection = data.detection_box && data.detection_box.x != null;
  var html = '';
  html += '<div class="pipeline-step">' +
    '<div class="pipeline-step-header"><span class="pipeline-step-num">3</span><span class="pipeline-step-title">Classification Input (BioCLIP)</span></div>' +
    '<div class="pipeline-images">' +
      '<div class="pipeline-img-wrap" style="max-width:300px;">' +
        '<img src="/photos/' + photoId + '/crop" alt="Crop">' +
        '<div class="pipeline-img-label">' + (hasDetection ? 'Cropped + padded subject (region 1)' : 'Full image (no detection)') + '</div>' +
      '</div>' +
    '</div>' +
  '</div>';
  return html;
}

// The taxonomy path and burst-vote lines under the prediction table.
/** @param {NavPipelinePrediction[]} predictions */
function renderPredictionContext(predictions) {
  var html = '';
  // Taxonomy hierarchy
  var withTax = predictions.find(function(p) { return p.taxonomy_order; });
  if (withTax) {
    var parts = [];
    if (withTax.taxonomy_kingdom) parts.push(withTax.taxonomy_kingdom);
    if (withTax.taxonomy_phylum) parts.push(withTax.taxonomy_phylum);
    if (withTax.taxonomy_class) parts.push(withTax.taxonomy_class);
    if (withTax.taxonomy_order) parts.push(withTax.taxonomy_order);
    if (withTax.taxonomy_family) parts.push(withTax.taxonomy_family);
    if (withTax.taxonomy_genus) parts.push(withTax.taxonomy_genus);
    html += '<div style="margin-top:8px;font-size:12px;color:var(--text-dim);">' +
      '<span style="color:var(--text-muted);">Taxonomy:</span> ' +
      parts.map(escapeHtml).join(' &rsaquo; ') +
    '</div>';
  }

  // Group info
  var grouped = predictions.find(function(p) { return p.group_id; });
  if (grouped) {
    html += '<div style="margin-top:8px;">' +
      '<div class="pipeline-stat">Burst group: <b>' + grouped.group_id + '</b></div>' +
      '<div class="pipeline-stat">Votes: <b>' + grouped.vote_count + '/' + grouped.total_votes + '</b></div>' +
    '</div>';
  }
  return html;
}

// A blank frame is a photo with no picture in it: the detector recognizes
// one before running the model, and nothing downstream runs on it.
/** @param {string} stage the step that was skipped, as the sentence's subject */
function blankFrameNote(stage) {
  return '<p style="color:var(--text-dim);font-size:13px;">Blank frame: every pixel has the same brightness, ' +
    'so there is nothing to detect or identify. ' + stage + ' was not run on it.</p>';
}

// Why no prediction is listed: which stage ran, and what hid its output.
/** @param {NonNullable<NavPipelinePhotoData['classification_diagnostics']>} diag */
function renderNoPredictionsNote(diag) {
  var detectorThreshold = diag.detector_confidence_threshold != null ? diag.detector_confidence_threshold : 0.2;
  var detectorThresholdPct = Math.round(detectorThreshold * 100);
  var maxDetectorPct = diag.max_detector_confidence != null ? Math.round(diag.max_detector_confidence * 100) : null;
  var html = '';
  var currentPreds = diag.current_prediction_count || 0;
  var hiddenPreds = diag.hidden_prediction_count || 0;
  var classifierRuns = diag.classifier_run_count || 0;
  var fullImagePreds = diag.full_image_prediction_count || 0;
  var fullImageRuns = diag.full_image_classifier_run_count || 0;
  if (hiddenPreds > 0) {
    html += '<p style="color:var(--text-dim);font-size:13px;">Classification ran, but ' +
      hiddenPreds + ' stored prediction' + (hiddenPreds === 1 ? ' is' : 's are') +
      ' attached to detection' + (hiddenPreds === 1 ? '' : 's') +
      ' below the current detector threshold' +
      (maxDetectorPct != null ? ' (best detection ' + maxDetectorPct + '%, threshold ' + detectorThresholdPct + '%)' : '') + '.</p>';
    // Both conditions routinely hold at once — a weak box plus a full-image
    // pass. Naming only the first left the species the user is looking at
    // unexplained, because it usually came from the full-image run this
    // table excludes. The per-run table below lists them.
    if (fullImagePreds > 0) {
      html += '<p style="color:var(--text-dim);font-size:13px;">' + fullImagePreds +
        ' further prediction' + (fullImagePreds === 1 ? '' : 's') +
        ' came from classifying the full image, which this table excludes.</p>';
    }
  } else if (fullImagePreds > 0) {
    html += '<p style="color:var(--text-dim);font-size:13px;">Classification ran using the full image because no detector box was available.</p>';
  } else if (fullImageRuns > 0) {
    html += '<p style="color:var(--text-dim);font-size:13px;">Classification ran using the full image, but no predictions were stored above the classification threshold.</p>';
  } else if (classifierRuns > 0 && currentPreds === 0) {
    html += '<p style="color:var(--text-dim);font-size:13px;">Classification ran, but no predictions were stored above the classification threshold.</p>';
  } else if (diag.part_count && currentPreds > 0) {
    html += '<p>Stored predictions for likely parts are excluded. Run classification on the larger region.</p>';
  } else if ((diag.hidden_detection_count || 0) > 0 && !diag.visible_detection_count) {
    html += '<p style="color:var(--text-dim);font-size:13px;">No predictions visible because all stored detections are below the current detector threshold.</p>';
  } else if (diag.blank_frame) {
    html += blankFrameNote('Species identification');
  } else {
    html += '<p style="color:var(--text-dim);font-size:13px;">No predictions yet &mdash; run classification first</p>';
  }
  return html;
}

/** @param {NavPipelinePhotoData} data */
function renderClassificationStep(data) {
  var html = '<div class="pipeline-step">' +
    '<div class="pipeline-step-header"><span class="pipeline-step-num">4</span><span class="pipeline-step-title">Classification Results</span></div>';

  // The confidence column below is a softmax over whichever label list ran,
  // so it always sums to 1 and always crowns a winner — it cannot say whether
  // anything in the list actually fit. Lead with the verdict that can, so a
  // 99% is never read as agreement when the list simply had nothing right in
  // it. Rendered above the table because it qualifies every row in it.
  html += renderMatchSummary(data.match_summary);

  if (data.predictions && data.predictions.length > 0) {
    html += renderPredictionTable(data.predictions, regionNumbers(data.regions));
    html += renderPredictionContext(data.predictions);
  } else {
    html += renderNoPredictionsNote(data.classification_diagnostics || {});
  }
  html += renderMatchScoreTable(data.match_scores, regionNumbers(data.regions));
  return html + '</div>';
}

/** @param {NavPipelinePhotoData} data */
function renderQualityStep(data) {
  var html = '';
  html += '<div class="pipeline-step">' +
    '<div class="pipeline-step-header"><span class="pipeline-step-num">5</span><span class="pipeline-step-title">Quality Scoring</span></div>' +
    '<div class="pipeline-stat">Overall sharpness: <b>' + (data.sharpness != null ? Math.round(data.sharpness) : 'N/A') + '</b></div>' +
    '<div class="pipeline-stat">Subject sharpness: <b>' + (data.subject_sharpness != null ? Math.round(data.subject_sharpness) : 'N/A') + '</b></div>' +
    '<div class="pipeline-stat">Quality score: <b>' + (data.quality_score != null ? data.quality_score : 'N/A') + '</b></div>' +
  '</div>';

  return html;
}

/** @param {NavPipelinePhotoData} data */
function renderKeywordsStep(data) {
  var html = '';
  if (data.keywords && data.keywords.length > 0) {
    html += '<div class="pipeline-step">' +
      '<div class="pipeline-step-header"><span class="pipeline-step-num">6</span><span class="pipeline-step-title">Current Keywords</span></div>' +
      '<div style="display:flex;gap:6px;flex-wrap:wrap;">';
    data.keywords.forEach(function(k) {
      // Keyword names are user-controlled (typed confirms, XMP imports).
      html += '<span style="background:var(--bg-tertiary);padding:3px 8px;border-radius:4px;font-size:12px;">' + escapeHtml(k.name) + '</span>';
    });
    html += '</div></div>';
  }

  return html;
}

/** @param {NavPipelinePhotoData} data @param {number} photoId */
function renderPipeline(data, photoId) {
  var c = /** @type {HTMLElement} */ (document.getElementById('pipelineContent'));
  c.innerHTML = '<div class="pipeline-steps">' +
    renderOriginalStep(data) +
    renderDetectionStep(data, photoId) +
    renderCropStep(data, photoId) +
    renderClassificationStep(data) +
    renderQualityStep(data) +
    renderKeywordsStep(data) +
    '</div>';
}
