/* Shared by Browse and Storage: managed originals are shared across workspaces. */
window.VireoReleaseOriginals = (function() {
  var running = false;
  var confirming = false;
  var storageLabel = 'Release cached originals across all workspaces…';

  /** @param {boolean} value @param {{current: number, total: number}} [progress] */
  function setRunning(value, progress) {
    running = value;
    var button = /** @type {HTMLButtonElement | null} */ (document.getElementById('releaseLocalOriginalsBtn'));
    if (!button) return;
    button.disabled = value;
    button.textContent = progress
      ? 'Checking ' + progress.current + '/' + progress.total
      : value ? 'Releasing…' : storageLabel;
  }

  /** @param {ReleaseScope} scope @param {string} description */
  async function confirmRelease(scope, description) {
    /** @type {{cached: number, bytes: number, not_cached: number}} */
    var estimate = await safeFetch('/api/storage/release-preview', {
      method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify(scope),
    }, {toast: false});
    if (!estimate.cached) {
      showToast('No cached originals to release for ' + description + '.', 'info');
      return false;
    }
    var summary = estimate.cached.toLocaleString() +
      (estimate.cached === 1 ? ' cached original' : ' cached originals') +
      ' to check, up to ' + formatBytes(estimate.bytes) + ' estimated.';
    if (estimate.not_cached) summary += ' ' + estimate.not_cached.toLocaleString() + ' without a cached original.';
    return Vireo.confirm({
      title: 'Release cached originals for ' + description + '?',
      message: summary + '\n\n' +
        'Vireo will keep copies if the source is unavailable or the source image changed. ' +
        'Other cached originals and their cached sidecars will be removed.\n\n' +
        'Source photos, edits, ratings, thumbnails, processing results and Work Locally folders stay intact. ' +
        'All workspaces share this cache. Full-resolution access will use source storage again.',
      confirmLabel: 'Release cached originals',
      danger: true,
    });
  }

  /** @param {ReleaseScope} scope @param {string} description */
  async function release(scope, description) {
    if (running || confirming) return;
    confirming = true;
    try {
      if (!(await confirmRelease(scope, description))) return;
    } catch (error) {
      showToast('Could not check cached originals. ' + (error instanceof Error ? error.message : String(error)), 'error');
      return;
    } finally {
      confirming = false;
    }
    setRunning(true);
    try {
      /** @type {{job_id: string}} */
      var data = await safeFetch('/api/jobs/release-local-originals', {
        method: 'POST', headers: {'Content-Type': 'application/json'},
        body: JSON.stringify(scope),
      });
      showToast('Checking source files and releasing cached originals…', 'info');
      safeEventSource('/api/jobs/' + data.job_id + '/stream', {
        /** @param {{current: number, total: number}} progress */
        onProgress: function(progress) { setRunning(true, progress); },
        /** @param {{status?: string, result?: ReleaseResult}} done */
        onComplete: function(done) {
          setRunning(false);
          var result = done.result;
          if (!result) {
            showToast('Cached originals could not be released. See Jobs for details.', 'error');
            return;
          }
          var released = result.released || 0;
          var summary = released.toLocaleString() +
            (released === 1 ? ' cached original released, ' : ' cached originals released, ') +
            formatBytes(result.bytes || 0) + ' reclaimed';
          if (result.kept) summary += ', ' + result.kept.toLocaleString() + ' kept';
          if (result.not_cached) summary += ', ' + result.not_cached.toLocaleString() + ' not cached';
          if (result.failed) summary += ', ' + result.failed.toLocaleString() + ' failed';
          var remaining = result.total - result.processed;
          if (remaining > 0) summary += ', ' + remaining.toLocaleString() + ' not checked';
          if (done.status === 'cancelled') summary = 'Release stopped: ' + summary;
          if (result.kept_reasons && result.kept_reasons.length) {
            summary += '. ' + result.kept_reasons[0] + '. See Jobs for details.';
          }
          showToast(summary, done.status === 'failed' ? 'error' : result.kept || done.status !== 'completed' ? 'info' : 'success');
          // Storage shows the space just freed; other pages register no reload.
          var loadStoragePanel = Vireo.pageHook('loadStoragePanel');
          if (loadStoragePanel) loadStoragePanel();
          window.dispatchEvent(new CustomEvent('vireo-job-done', {detail: {job_id: data.job_id}}));
        },
        onError: function() {
          setRunning(false);
          showToast('Connection lost while releasing cached originals. Check Jobs for the result.', 'error');
        },
      });
    } catch (error) {
      setRunning(false);
      showToast('Could not start release: ' + (error instanceof Error ? error.message : String(error)), 'error');
    }
  }

  function storageButton() {
    return '<button id="releaseLocalOriginalsBtn" class="btn-manage" ' +
      (running ? 'disabled ' : '') +
      'onclick="VireoReleaseOriginals.release({all_cached: true}, \'all cached photos across every workspace\')">' + storageLabel + '</button>';
  }

  return {release: release, storageButton: storageButton, isRunning: function() { return running || confirming; }};
})();
