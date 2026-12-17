// Compact estimates for job cards and pages following the same event stream.

/** @param {number} seconds */
export function estimatedDuration(seconds) {
  seconds = Math.round(seconds);
  if (seconds < 60) return Math.max(1, seconds) + 's';
  var minutes = Math.round(seconds / 60);
  if (minutes < 60) return minutes + 'm';
  return Math.floor(minutes / 60) + 'h' + (minutes % 60 ? ' ' + minutes % 60 + 'm' : '');
}

/** @param {[number,number]} bounds */
export function estimateRange(bounds) {
  var low = estimatedDuration(bounds[0]);
  var high = estimatedDuration(bounds[1]);
  return low === high ? '~' + low : low + '–' + high;
}

/** @param {{job_eta?: {seconds:number} | null, eta_state?: string, eta_seconds?: number, eta_phase?: string}} data */
export function phaseEstimate(data) {
  if (data.eta_state === 'ready' && data.eta_seconds && data.eta_seconds > 0) {
    var what = data.eta_phase === 'working_copies' ? 'Working copies' : 'Copy and index';
    return what + ' · ~' + estimatedDuration(data.eta_seconds) + ' left';
  }
  return data.job_eta ? '~' + estimatedDuration(data.job_eta.seconds) + ' left in this phase' : '';
}

/** @param {{job_eta?: {seconds:number} | null}} data */
export function estimateSuffix(data) {
  return data.job_eta ? ' · ' + phaseEstimate(data) : '';
}
