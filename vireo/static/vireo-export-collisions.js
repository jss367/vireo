/* Filename-collision notice for the export modal (Browse and Photo Editor).
 *
 * Export never overwrites: a name already taken on disk (or by an earlier
 * photo in the same export) is saved with a numbered suffix such as _2.
 * Rather than stating that policy to everyone, the modal asks the server's
 * /api/jobs/export/preflight which names would actually change for the
 * current settings, and shows #exportCollisionNotice only when some would.
 *
 * Each host page registers a buildExportPreflightRequest page hook
 * (vireo-page-hooks.js), returning the
 * name-deciding settings (photos, destination, template, format, ...), or
 * null when they cannot describe an export yet (e.g. an out-of-range custom
 * size). The check re-runs, debounced, whenever that request changes: on
 * any control edit, and when pages call schedule() after changing controls
 * programmatically, which fires no input events.
 *
 * At submit the page runs the preflight again and passes the result to
 * acknowledged(). Export may start only when nothing is renamed or the
 * notice already shows exactly those renames; otherwise the notice is
 * updated and the page stops so the user sees it before clicking again.
 * This replaces a window.confirm, which the desktop webview never shows
 * (it returns a truthy promise, so the export started unannounced).
 *
 * The first planned output includes template directories, the optional
 * subfolder and any collision suffix. Metadata choices alone leave that
 * path in place while the counts refresh.
 */
/* exported VireoExportCollisions */

var VireoExportCollisions = (function() {
  var DEBOUNCE_MS = 350;
  var VISIBLE_RENAMES = 5;
  /** @type {number | null} */
  var timer = null;
  var checkGeneration = 0;
  /** @type {string | null} */
  var shownSignature = null;
  // The request describes filenames and the selected metadata categories.
  /** @type {string | null} */
  var checkedKey = null;
  // The settings behind the displayed path, or null while checking.
  /** @type {string | null} */
  var locationShownKey = null;

  /** @param {string} id */
  function $(id) { return document.getElementById(id); }
  function overlay() { return $('exportOverlay'); }
  function notice() { return $('exportCollisionNotice'); }
  function locationLine() { return $('exportLocation'); }

  /** @param {ExportPreflightRequest | null} body @param {ExportPreflightResult | null} [preflight] */
  function renderMetadata(body, preflight) {
    var el = $('exportMetadataSummary');
    if (!el) return;
    /** @type {Record<string, string>} */
    var labels = {species: 'Species keywords', common_name: 'Common names',
      scientific_name: 'Scientific names', capture_date: 'Capture date',
      capture_time: 'Capture time', rating: 'Rating', location: 'Location (GPS)',
      camera: 'Camera & exposure', export_id: 'Export ID'};
    var fields = (body && body.metadata_fields) || [];
    el.textContent = body ? (fields.length ? 'Metadata:' : 'Metadata: None selected — metadata-free export') : '';
    el.hidden = !body;
    if (fields.length) {
      const list = document.createElement('ul');
      for (const field of fields) {
        const item = document.createElement('li');
        item.textContent = labels[field] || field;
        list.appendChild(item);
      }
      el.appendChild(list);
    }
    const privacy = $('exportPrivacy');
    if (!privacy) return;
    const counts = fields.includes('location') && preflight?.location_summary;
    privacy.hidden = !counts;
    privacy.textContent = counts
      ? counts.gps_count + ' of ' + counts.photo_count + ' with GPS\n' +
        (counts.approximate_count ? counts.approximate_count + ' of those use their place\u2019s map point' +
          (counts.unknown_accuracy_count ? ' (' + counts.unknown_accuracy_count + ' with no accuracy radius set)' : '') + '\n' : '') +
        counts.place_count + ' of ' + counts.photo_count + ' with place names'
      : '';
  }

  /** @param {ExportPreflightRequest | null} body */
  function locationKey(body) {
    return body ? JSON.stringify({...body, metadata_fields: undefined}) : null;
  }

  /** @param {string} text */
  function setLocation(text) {
    var el = locationLine();
    if (!el) return;
    el.textContent = text;
    el.hidden = !text;
  }

  /** @param {ExportPreflightResult} preflight @param {string | null} key */
  function renderLocation(preflight, key) {
    locationShownKey = key;
    if (!preflight.first_output_path) {
      setLocation('Location unavailable: Vireo could not find the original files.');
      return;
    }
    const el = locationLine();
    if (!el) return;
    el.hidden = false;
    el.textContent = 'Location: ';
    const path = document.createElement('span');
    path.className = 'export-path';
    // Keep separators in the copied path and wrap between names when possible.
    for (const part of preflight.first_output_path.split(/(?<=[\\/])/)) {
      path.appendChild(filenameSpan(part));
    }
    el.appendChild(path);
    const count = preflight.destination_folder_count || 0;
    if (count > 1) {
      el.append(count.toLocaleString() + ' original folders');
    }
  }

  /** @param {ExportPreflightResult} preflight */
  function signature(preflight) {
    return JSON.stringify([preflight.rename_count, preflight.renames || []]);
  }

  function hide() {
    shownSignature = null;
    var el = notice();
    if (!el) return;
    el.hidden = true;
    el.textContent = '';
  }

  // A name wider than the summary column can still wrap inside it.
  /** @param {string} name */
  function filenameSpan(name) {
    var span = document.createElement('span');
    span.className = 'export-path-part';
    span.textContent = name;
    return span;
  }

  /** @param {ExportPreflightResult} preflight */
  function render(preflight) {
    var el = notice();
    if (!el) return;
    var count = preflight && preflight.rename_count;
    if (!count) {
      hide();
      return;
    }
    var renames = (preflight.renames || []).slice(0, VISIBLE_RENAMES);
    el.textContent = '';
    var summary = document.createElement('div');
    // "Taken" covers both causes: a file already on disk, and an earlier
    // photo in this export resolving to the same name.
    summary.textContent = count === 1
      ? '1 filename is already taken, so Vireo will add a number to it. Nothing is overwritten.'
      : count.toLocaleString() + ' filenames are already taken, so Vireo will add a number to them. Nothing is overwritten.';
    el.appendChild(summary);
    var list = document.createElement('ul');
    list.className = 'export-collision-list';
    renames.forEach(function(rename) {
      var item = document.createElement('li');
      item.appendChild(filenameSpan(rename.requested_name));
      item.appendChild(document.createTextNode(' → '));
      item.appendChild(filenameSpan(rename.export_name));
      list.appendChild(item);
    });
    if (count > renames.length) {
      var more = document.createElement('li');
      more.textContent = '…and ' + (count - renames.length).toLocaleString() + ' more';
      list.appendChild(more);
    }
    el.appendChild(list);
    el.hidden = false;
    shownSignature = signature(preflight);
  }

  function currentRequest() {
    var build = Vireo.pageHook('buildExportPreflightRequest');
    return build ? build() : null;
  }

  /** @param {ExportPreflightRequest} body @param {number} generation */
  async function check(body, generation) {
    timer = null;
    /** @type {ExportPreflightResult} */
    var preflight;
    try {
      preflight = await safeFetch('/api/jobs/export/preflight', {
        method: 'POST',
        headers: {'Content-Type': 'application/json'},
        body: JSON.stringify(body),
      }, {toast: false});
    } catch (error) {
      // Typing a destination passes through relative and missing paths.
      // Keep the collision notice quiet (the check at submit reports a real
      // failure), but say why there is no location rather than leave it on
      // "checking".
      if (generation !== checkGeneration || !isOpen()) return;
      setLocation('Location unavailable: ' + (error instanceof Error ? error.message : String(error)));
      return;
    }
    if (generation !== checkGeneration || !isOpen()) return;
    if (!preflight || preflight.error) {
      setLocation(preflight && preflight.error ? 'Location unavailable: ' + preflight.error : '');
      return;
    }
    render(preflight);
    renderLocation(preflight, locationKey(body));
    renderMetadata(body, preflight);
  }

  function isOpen() {
    var el = overlay();
    return !!(el && el.classList.contains('open'));
  }

  // When the settings change, a pending or in-flight check and the notice
  // on screen describe names that no longer apply: drop them until the new
  // result lands.
  function schedule() {
    if (!isOpen()) return;
    const body = currentRequest();
    var key = body ? JSON.stringify(body) : null;
    if (key === checkedKey) return;
    renderMetadata(body);
    checkedKey = key;
    var generation = ++checkGeneration;
    hide();
    if (!body) {
      locationShownKey = null;
      setLocation('');
    } else if (locationKey(body) !== locationShownKey) {
      locationShownKey = null;
      setLocation('Location: checking\u2026');
    }
    if (timer) clearTimeout(timer);
    timer = null;
    if (body) {
      timer = setTimeout(function() { check(body, generation); }, DEBOUNCE_MS);
    }
  }

  function reset() {
    checkGeneration++;
    checkedKey = null;
    locationShownKey = null;
    if (timer) clearTimeout(timer);
    timer = null;
    hide();
    setLocation('');
    renderMetadata(null);
  }

  // Export was clicked: its own preflight supersedes any live check, so a
  // late live response cannot replace what the submit decides to show.
  function cancelPending() {
    checkGeneration++;
    if (timer) clearTimeout(timer);
    timer = null;
    // A location still "checking" would otherwise stay that way if the
    // submit fails; blank it and let the next edit check again.
    if (locationShownKey === null) {
      checkedKey = null;
      setLocation('');
    }
  }

  // Called with the submit-time preflight.
  /** @param {ExportPreflightResult} preflight */
  function acknowledged(preflight) {
    cancelPending();
    renderLocation(preflight, locationKey(currentRequest()));
    renderMetadata(currentRequest(), preflight);
    if (!preflight.rename_count) {
      hide();
      return true;
    }
    if (shownSignature === signature(preflight)) return true;
    render(preflight);
    var el = notice();
    if (el && el.scrollIntoView) el.scrollIntoView({block: 'nearest'});
    return false;
  }

  function init() {
    const container = overlay();
    if (!container) return;
    ['input', 'change'].forEach(function(type) {
      container.addEventListener(type, function(event) {
        var target = event.target;
        if (!(target instanceof Element) || !target.matches('input, select, textarea')) return;
        schedule();
      });
    });
  }
  init();

  return {
    schedule: schedule,
    reset: reset,
    cancelPending: cancelPending,
    acknowledged: acknowledged,
  };
})();
