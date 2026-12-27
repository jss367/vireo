/* Export job outcome for the export modal (Browse and Photo Editor).
 *
 * Starting an export only queues a background job, so the modal's "Export
 * started" toast says nothing about whether any file was written. A job that
 * fails at once (an offline original folder, say) would otherwise be visible
 * only in the jobs panel, and the click would look like it had done nothing. watch()
 * follows the job's stream and toasts what actually happened; outcome() is
 * the pure mapping from the job's terminal event to that toast.
 *
 * Classic script: VireoExportJob is the page global the export modals call.
 */
/* exported VireoExportJob */

/**
 * @typedef {{exported?: number, errors?: string[], renamed?: number, history_error_count?: number,
 *   destination?: string, destinations?: string[],
 *   written_destinations?: string[], metadata?: {metadata_free: boolean,
 *   description: string, categories: Record<string, {requested: number,
 *   written: number, unavailable: number, failed: number, not_attempted: number}>}}} ExportJobResult
 * @typedef {{status?: string, result?: ExportJobResult | null,
 *   errors?: string[]}} ExportJobDone
 */
var VireoExportJob = (function() {
  var VISIBLE_ERRORS = 2;

  /** @param {number} n */
  function photos(n) {
    return n.toLocaleString() + ' photo' + (n === 1 ? '' : 's');
  }

  // Where the files went: one folder by name, several by count. Only folders
  // that received a file count; a folder whose photos all failed does not.
  /** @param {ExportJobResult} result */
  function where(result) {
    var destinations = result.written_destinations || result.destinations || [];
    if (destinations.length > 1) return ' to ' + destinations.length + ' folders';
    var destination = destinations[0] || result.destination;
    return destination ? ' to ' + destination : '';
  }

  /** @param {string[]} errors */
  function errorDetail(errors) {
    var shown = errors.slice(0, VISIBLE_ERRORS).join('; ');
    var more = errors.length - VISIBLE_ERRORS;
    return more > 0 ? shown + '; and ' + more.toLocaleString() + ' more' : shown;
  }

  /** @param {ExportJobResult} result */
  function metadataDetail(result) {
    var metadata = result.metadata;
    if (!metadata) return '';
    if (metadata.metadata_free) return '. Metadata: none selected (metadata-free export)';
    /** @type {Record<string, string>} */
    var labels = {species: 'Species keywords', common_name: 'Common names',
      scientific_name: 'Scientific names', capture_date: 'Capture date',
      capture_time: 'Capture time', rating: 'Rating', location: 'Location (GPS)',
      camera: 'Camera & exposure', export_id: 'Export ID'};
    return '. Metadata (photo counts): ' + Object.entries(metadata.categories).map(function(entry) {
      var field = entry[0];
      var counts = entry[1];
      var text = (labels[field] || field) + ' ' + counts.written + '/' + counts.requested + ' written';
      if (counts.unavailable) text += ', ' + counts.unavailable + ' unavailable';
      if (counts.failed) text += ', ' + counts.failed + ' failed';
      if (counts.not_attempted) text += ', ' + counts.not_attempted + ' not attempted';
      return text;
    }).join('; ');
  }

  /** @param {ExportJobResult} result */
  function missingMetadata(result) {
    return !!(result.metadata && Object.values(result.metadata.categories).some(function(counts) {
      return counts.unavailable || counts.failed || counts.not_attempted;
    }));
  }

  /**
   * The job's `complete` event ({status, result, errors}) to the
   * {message, type} showToast shows for it.
   * @param {ExportJobDone | null | undefined} done
   * @returns {{message: string, type: string}}
   */
  function outcome(done) {
    done = done || {};
    var result = done.result;
    if (done.status === 'expired') {
      return {
        message: 'Export finished, but its result is no longer available. Check the jobs panel.',
        type: 'warning',
      };
    }
    if (!result) {
      if (done.status === 'cancelled') {
        return {message: 'Export stopped before any photo was exported', type: 'warning'};
      }
      var jobErrors = done.errors || [];
      return {
        message: 'Export failed: ' + (jobErrors.length
          ? errorDetail(jobErrors)
          : 'the job ended before producing a result.'),
        type: 'error',
      };
    }
    var exported = result.exported || 0;
    var errors = result.errors || [];
    var message;
    if (done.status === 'cancelled') {
      message = exported
        ? 'Export stopped after exporting ' + photos(exported) + where(result)
        : 'Export stopped before any photo was exported';
    } else if (exported) {
      message = 'Exported ' + photos(exported) + where(result);
    } else {
      message = 'Nothing was exported';
    }
    if (exported && result.renamed) {
      message += ' (' + result.renamed.toLocaleString() + ' saved with a numbered name)';
    }
    if (result.history_error_count) {
      message += '. ' + errorDetail(errors);
    } else if (errors.length) {
      message += '. ' + photos(errors.length) + ' failed: ' + errorDetail(errors);
    }
    message += metadataDetail(result);
    var type = errors.length ? 'error'
      : done.status === 'cancelled' || missingMetadata(result) ? 'warning'
      : exported ? 'success' : 'warning';
    return {message: message, type: type};
  }

  /** @param {ExportJobResult} result */
  function metadataWarning(result) {
    /** @type {Record<string, string>} */
    var labels = {species: 'Species keywords', common_name: 'Common names',
      scientific_name: 'Scientific names', capture_date: 'Capture date',
      capture_time: 'Capture time', rating: 'Rating', location: 'GPS location', camera: 'Camera metadata', export_id: 'Export ID'};
    var missing = Object.entries(result.metadata?.categories || {}).filter(function(entry) {
      return entry[1].unavailable || entry[1].failed || entry[1].not_attempted;
    });
    if (missing.length !== 1) return 'Some selected metadata could not be written';
    var field = missing[0];
    if (!field) return '';
    var counts = field[1];
    return (labels[field[0]] || field[0]) + (counts.unavailable && !counts.written && !counts.failed && !counts.not_attempted
      ? ' unavailable' : ' could not be written for some photos');
  }

  /** @param {ExportJobDone} done */
  function summary(done) {
    var result = done.result;
    if (!result) return done.status === 'expired' ? 'Export result is no longer available.'
      : done.status === 'cancelled' ? 'Export stopped.' : 'Export failed.';
    var count = result.exported || 0;
    var message = done.status === 'cancelled'
      ? (count ? 'Export stopped after exporting ' + photos(count) : 'Export stopped before any photo was exported')
      : count ? 'Exported ' + photos(count) : 'Nothing was exported';
    var failed = (result.errors?.length || 0) - (result.history_error_count || 0);
    if (failed > 0) message += '. ' + photos(failed) + ' failed';
    if (result.history_error_count) message += '. Could not save export history for ' + photos(result.history_error_count);
    if (missingMetadata(result)) message += '. ' + metadataWarning(result);
    else if (result.metadata?.metadata_free) message += '. No metadata selected';
    return message + '.';
  }

  /** @param {string | null | undefined} jobId */
  function watch(jobId) {
    if (!jobId || typeof safeEventSource !== 'function') return;
    safeEventSource('/api/jobs/' + encodeURIComponent(jobId) + '/stream', {
      /** @param {ExportJobDone} done */
      onComplete: function(done) {
        if (typeof document !== 'undefined') {
          document.querySelectorAll('.export-history[open]').forEach(panel => {
            panel.dispatchEvent(new Event('vireo:exports-changed'));
          });
        }
        var toast = outcome(done);
        showToast(summary(done), toast.type, {
          details: toast.message, jobId: jobId, revealExport: (done.result?.exported || 0) > 0,
        });
      },
      // The stream dropped (or the job was already gone) before the outcome
      // arrived, so say where to find it rather than leaving the user guessing.
      // This replaces the generic "Connection lost" toast, not adds to it.
      quietError: true,
      onError: function() {
        showToast('Could not follow the export to the end. Check job details.', 'warning', {jobId: jobId});
      },
    });
  }

  return {outcome: outcome, watch: watch};
})();
