// Compact job time estimates, shared by the job cards and every page that
// follows the same event stream. Page modules reach these through their
// shared.js. Classic script.
(function() {
  'use strict';

  /** @param {number} seconds */
  function estimatedDuration(seconds) {
    seconds = Math.round(seconds);
    if (seconds < 60) return Math.max(1, seconds) + 's';
    var minutes = Math.round(seconds / 60);
    if (minutes < 60) return minutes + 'm';
    return Math.floor(minutes / 60) + 'h' + (minutes % 60 ? ' ' + minutes % 60 + 'm' : '');
  }

  /** @param {[number,number]} bounds */
  function estimateRange(bounds) {
    var low = estimatedDuration(bounds[0]);
    var high = estimatedDuration(bounds[1]);
    return low === high ? '~' + low : low + '–' + high;
  }

  /** @param {VireoEtaProgress} data */
  function phaseEstimate(data) {
    if (data.eta_state === 'ready' && data.eta_seconds && data.eta_seconds > 0) {
      var what = data.eta_phase === 'working_copies' ? 'Working copies' : 'Copy and index';
      return what + ' · ~' + estimatedDuration(data.eta_seconds) + ' left';
    }
    return data.job_eta ? '~' + estimatedDuration(data.job_eta.seconds) + ' left in this phase' : '';
  }

  /** @param {VireoEtaProgress} data */
  function estimateSuffix(data) {
    return data.job_eta ? ' · ' + phaseEstimate(data) : '';
  }

  window.VireoEta = {estimatedDuration, estimateRange, phaseEstimate, estimateSuffix};
})();
