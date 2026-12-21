/* Panorama selection is captured when the dialog opens, before asynchronous work. */
/* exported openPanoramaModal, startPanorama */

/** @type {number[]} */
var panoramaPhotoIds = [];
var panoramaBusy = false;
/** @typedef {'panorama' | 'hdr' | 'stack'} CompositeKind */
/** One dialog serves the three composites; each element names the kinds it belongs to. */
var COMPOSITES = {
  panorama: {title: 'Create Panorama', name: 'Panorama', url: '/api/jobs/panorama', format: 'panoramaFormat', size: 'panoramaInputSize'},
  hdr: {title: 'Merge to HDR', name: 'HDR merge', url: '/api/jobs/hdr', format: 'hdrFormat', size: 'fullInputSize'},
  stack: {title: 'Stack Focus', name: 'Focus stack', url: '/api/jobs/focus-stack', format: 'panoramaFormat', size: 'fullInputSize'},
};
/** @type {CompositeKind} */
var panoramaKind = 'panorama';

/** @param {number[]} ids @param {CompositeKind} [kind] */
function openPanoramaModal(ids, kind = 'panorama') {
  if (!panoramaBusy) {
    panoramaKind = kind;
    document.querySelectorAll('[data-hdr-only], [data-panorama-only], [data-stack-only]').forEach(function(el) {
      if (el instanceof HTMLElement) el.hidden = !el.hasAttribute('data-' + kind + '-only');
    });
    var title = COMPOSITES[kind].title;
    /** @type {HTMLElement} */ (document.getElementById('panoramaTitle')).textContent = title;
    /** @type {HTMLElement} */ (document.getElementById('panoramaSubmit')).textContent = title;
    panoramaPhotoIds = ids.slice();
    /** @type {HTMLElement} */ (document.getElementById('panoramaSelection')).textContent = ids.length + ' photos selected';
    /** @type {HTMLElement} */ (document.getElementById('panoramaStatus')).textContent = '';
  }
  /** @type {HTMLElement} */ (document.getElementById('panoramaOverlay')).classList.add('open');
  /** @type {HTMLElement} */ (document.getElementById('panoramaSubmit')).focus();
}

function closePanoramaModal() {
  /** @type {HTMLElement} */ (document.getElementById('panoramaOverlay')).classList.remove('open');
  window._vireoNativeMenuPhotoIdsOverride = null;
}

/** @param {boolean} busy */
function setPanoramaBusy(busy) {
  panoramaBusy = busy;
  document.querySelectorAll('#panoramaOverlay input, #panoramaOverlay select, #panoramaSubmit, #panoramaBrowse').forEach(function(el) {
    if (el instanceof HTMLInputElement || el instanceof HTMLSelectElement || el instanceof HTMLButtonElement) el.disabled = busy;
  });
}

async function startPanorama() {
  if (panoramaBusy) return;
  setPanoramaBusy(true);
  var status = /** @type {HTMLElement} */ (document.getElementById('panoramaStatus'));
  var composite = COMPOSITES[panoramaKind];
  var name = composite.name;
  status.textContent = 'Starting ' + name + '…';
  try {
    /** @type {{job_id: string}} */
    var data = await safeFetch(composite.url, {
      method: 'POST',
      headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({
        // Only the HDR merge reads it: off for a tripod bracket that has too little detail to align.
        align: panoramaKind === 'hdr' ? /** @type {HTMLInputElement} */ (document.getElementById('hdrAlign')).checked : undefined,
        photo_ids: panoramaPhotoIds.slice(),
        // Only the panorama reads it: the surface the photos are drawn on.
        projection: panoramaKind === 'panorama' ? /** @type {HTMLSelectElement} */ (document.getElementById('panoramaProjection')).value : undefined,
        destination: /** @type {HTMLInputElement} */ (document.getElementById('panoramaDestination')).value.trim(),
        format: /** @type {HTMLSelectElement} */ (document.getElementById(composite.format)).value,
        input_size: Number(/** @type {HTMLSelectElement} */ (document.getElementById(composite.size)).value),
        reveal: /** @type {HTMLInputElement} */ (document.getElementById('panoramaReveal')).checked,
      }),
    }, {toast: false});
    status.textContent = 'Loading photos… You can close this dialog and follow progress or cancel in Jobs. Cancellation waits for the current processing stage.';
    safeEventSource('/api/jobs/' + data.job_id + '/stream', {
      /** @param {{phase?: string} & VireoEtaProgress} progress */
      onProgress: function(progress) {
        status.textContent = (progress.phase || 'Processing photos') + window.VireoEta.estimateSuffix(progress) + '… Follow progress or cancel in Jobs.';
      },
      /** @param {PanoramaDone} done */
      onComplete: function(done) {
        setPanoramaBusy(false);
        if (!done.result || !done.result.path) {
          status.textContent = name + ' ' + (done.status || 'failed') + ': ' + ((done.errors || [])[0] || 'No file saved.');
          showToast(status.textContent, 'error');
          return;
        }
        var result = done.result;
        status.textContent = 'Saved ' + result.width + ' × ' + result.height + ' ' + name + ': ' + result.path
          + (done.status === 'cancelled' ? ' (Cancellation arrived after the file was saved.)' : '');
        showToast(name + ' saved: ' + result.path, 'success');
      },
      onError: function() {
        // Losing the progress stream does not cancel the server job.
        status.textContent = 'Progress connection lost. Check Jobs for the result before starting another.';
        setPanoramaBusy(false);
      },
    });
  } catch (error) {
    status.textContent = (error instanceof Error ? error.message : '') || 'Could not start ' + name;
    setPanoramaBusy(false);
  }
}

/** @type {HTMLElement} */ (document.getElementById('panoramaOverlay')).addEventListener('click', function(event) {
  if (event.target === this) closePanoramaModal();
});
