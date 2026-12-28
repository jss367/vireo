// Species lists, taxonomy, place search, and embedding precomputation.
// ES module.

import { loadEmbeddingMatrix } from './maintenance.js';
import { settingsErrorMessage } from './page.js';
import {
  confirmInPage, escapeAttr, escapeHtml, estimateSuffix, formatBytes, safeEventSource, safeFetch, showToast,
} from './shared.js';

/* ---------- Labels ---------- */
/** @type {number|null} */ var selectedPlaceId = null;
var selectedPlaceName = '';
/** @type {ReturnType<typeof setTimeout>|null} */ var searchTimer = null;

export async function loadLabels() {
  try {
    /** @type {{labels?:SettingsLabel[];active?:SettingsLabel[]}} */ var data = await safeFetch('/api/labels', {}, { toast: false });
    var labels = data.labels || [];
    var active = data.active || [];
    var activePaths = new Set(active.map(function(a) { return a.labels_file; }));

    if (labels.length === 0) {
      /** @type {HTMLElement} */ (document.getElementById('labelsContent')).innerHTML = '<span style="color:var(--text-faint);font-size:13px;">No species lists downloaded yet. Use the form below to download one.</span>';
      return;
    }

    var html = '';
    labels.forEach(function(l) {
      var isActive = activePaths.has(l.labels_file);
      var groups = (l.taxon_groups || []).map(function(g) { return g.charAt(0).toUpperCase() + g.slice(1); }).join(', ');

      html += '<div style="padding:8px 0;border-bottom:1px solid var(--border-subtle);display:flex;align-items:center;gap:8px;">';
      html += '<label style="display:flex;align-items:center;gap:8px;flex:1;cursor:pointer;">';
      html += '<input type="checkbox" class="label-active-cb" value="' + escapeAttr(l.labels_file) + '"' +
              (isActive ? ' checked' : '') + ' style="accent-color:var(--accent);">';
      html += '<div>';
      html += '<span data-find-name="' + escapeAttr(l.name) + '" style="font-size:13px;color:var(--text-primary);font-weight:600;">' + escapeHtml(l.name) + '</span>';
      // The count a run receives, not the count on disk: they differ when
      // names are shared between species, and the warning below says so.
      var usable = (l.usable_count !== undefined && l.usable_count !== null)
        ? l.usable_count : (l.species_count || 0);
      html += '<div style="font-size:11px;color:var(--text-dim);">' + usable + ' species &middot; ' + groups + '</div>';
      if (l.ambiguous_count) {
        html += '<div style="font-size:11px;color:var(--warning,#d08700);margin-top:2px;">' +
                l.ambiguous_count + ' name' + (l.ambiguous_count > 1 ? 's' : '') +
                ' shared by several species and skipped when classifying &middot; ' +
                'download this list again to split them by scientific name</div>';
      }
      if (l.hybrid_cross_count) {
        html += '<div style="font-size:11px;color:var(--text-dim);margin-top:2px;">' +
                l.hybrid_cross_count + ' hybrid cross' + (l.hybrid_cross_count > 1 ? 'es' : '') +
                ' between two species left out when classifying</div>';
      }
      html += '</div>';
      html += '</label>';
      html += '<button data-label-path="' + escapeAttr(l.labels_file) + '" data-label-name="' + escapeAttr(l.name) + '" data-label-action="delete" ' +
              'style="background:none;color:var(--danger);border:1px solid var(--danger);border-radius:4px;padding:3px 10px;font-size:11px;cursor:pointer;white-space:nowrap;" ' +
              'title="Delete this label set">Delete</button>';
      html += '</div>';
    });

    // Summary line
    var totalSpecies = active.reduce(function(sum, a) {
      return sum + ((a.usable_count !== undefined && a.usable_count !== null)
        ? a.usable_count : (a.species_count || 0));
    }, 0);
    if (active.length > 0) {
      html += '<div style="padding:8px 0;font-size:12px;color:var(--accent);">' +
              active.length + ' label set' + (active.length > 1 ? 's' : '') + ' active &middot; ~' +
              totalSpecies.toLocaleString() + ' species</div>';
    }

    /** @type {HTMLElement} */ (document.getElementById('labelsContent')).innerHTML = html;
  } catch(e) {
    /** @type {HTMLElement} */ (document.getElementById('labelsContent')).innerHTML = '<span style="color:var(--danger);font-size:13px;">Failed to load</span>';
  }
}

export async function updateActiveLabels() {
  /** @type {string[]} */ var paths = [];
  document.querySelectorAll(/** @type {'input'} */ ('.label-active-cb:checked')).forEach(function(cb) {
    paths.push(cb.value);
  });
  try {
    await safeFetch('/api/labels/active', {
      method: 'POST',
      headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({labels_files: paths}),
    });
  } catch(e) { /* safeFetch shows the error. */ }
  loadLabels();
}

/** @param {string} labelsFile @param {string} name */ export async function deleteLabelSet(labelsFile, name) {
  if (!(await confirmInPage({
    title: 'Delete label set "' + name + '"?', confirmLabel: 'Delete label set', danger: true,
  }))) return;
  try {
    await safeFetch('/api/labels', {
      method: 'DELETE',
      headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({labels_file: labelsFile}),
    });
  } catch(e) { /* safeFetch shows the error. */ }
  loadLabels();
}

export async function loadTaxonGroups() {
  try {
    /** @type {{key:string;name:string}[]} */ var groups = await safeFetch('/api/labels/taxon-groups', {}, { toast: false });
    var html = '';
    groups.forEach(function(g) {
      var checked = (g.key === 'birds') ? ' checked' : '';
      html += '<label style="font-size:12px;color:var(--text-secondary);display:flex;align-items:center;gap:4px;cursor:pointer;">' +
        '<input type="checkbox" class="taxon-cb" value="' + g.key + '"' + checked + ' style="accent-color:var(--accent);"> ' +
        g.name + '</label>';
    });
    /** @type {HTMLElement} */ (document.getElementById('taxonCheckboxes')).innerHTML = html;
  } catch(e) {
    /** @type {HTMLElement} */ (document.getElementById('taxonCheckboxes')).textContent =
      'Could not load the wildlife groups. Reload the page to try again.';
  }
}

export async function loadObservationFilters() {
  try {
    /** @type {{key:string;name:string;description:string}[]} */ var filters = await safeFetch('/api/labels/observation-filters', {}, { toast: false });
    var html = '';
    filters.forEach(function(f) {
      var checked = (f.key === 'research') ? ' checked' : '';
      html += '<label style="font-size:12px;color:var(--text-secondary);display:flex;align-items:center;gap:4px;cursor:pointer;">' +
        '<input type="radio" name="obs-filter" value="' + f.key + '"' + checked + ' style="accent-color:var(--accent);"> ' +
        f.name + ' <span style="color:var(--text-faint);">— ' + f.description + '</span></label>';
    });
    /** @type {HTMLElement} */ (document.getElementById('observationFilterRadios')).innerHTML = html;
  } catch(e) {
    /** @type {HTMLElement} */ (document.getElementById('observationFilterRadios')).textContent =
      'Could not load the observation filters. Reload the page to try again.';
  }
}

export function searchPlacesDebounced() {
  // Clear selection if user is typing something new
  if (selectedPlaceId) {
    selectedPlaceId = null;
    selectedPlaceName = '';
    /** @type {HTMLButtonElement} */ (document.getElementById('fetchLabelsBtn')).disabled = true;
    /** @type {HTMLInputElement} */ (document.getElementById('placeSearch')).style.borderColor = 'var(--border-secondary)';
  }
  if (searchTimer) clearTimeout(searchTimer);
  searchTimer = setTimeout(searchPlaces, 300);
}

async function searchPlaces() {
  var q = /** @type {HTMLInputElement} */ (document.getElementById('placeSearch')).value.trim();
  var dropdown = /** @type {HTMLElement} */ (document.getElementById('placeDropdown'));
  if (q.length < 2) {
    dropdown.innerHTML = '';
    return;
  }
  try {
    /** @type {{id:number;name:string;display_name?:string}[]} */ var places = await safeFetch('/api/labels/search-places?q=' + encodeURIComponent(q), {}, { toast: false });
    if (places.length === 0) {
      dropdown.innerHTML = '<div style="padding:8px 10px;font-size:12px;color:var(--text-dim);">No places found</div>';
      return;
    }
    var html = '';
    places.slice(0, 8).forEach(function(p) {
      var dn = p.display_name || p.name || '';
      // The dropdown's delegated listeners (events.js) highlight the row
      // under the pointer and select the one clicked.
      html += '<div style="padding:8px 10px;font-size:13px;color:var(--text-secondary);cursor:pointer;border-bottom:1px solid var(--border-secondary);" ' +
        'data-place-id="' + p.id + '" data-place-name="' + escapeAttr(dn) + '">' +
        escapeHtml(dn) + '</div>';
    });
    dropdown.innerHTML = html;
  } catch(e) {
    dropdown.innerHTML = '<div style="padding:8px 10px;font-size:12px;color:var(--danger);">Error: ' + escapeHtml(String(settingsErrorMessage(e) || e)) + '</div>';
  }
}

/** @param {number|string} id @param {string} name */ export function selectPlace(id, name) {
  selectedPlaceId = parseInt(String(id), 10);
  selectedPlaceName = name;
  /** @type {HTMLElement} */ (document.getElementById('placeDropdown')).innerHTML = '';
  /** @type {HTMLInputElement} */ (document.getElementById('placeSearch')).value = String(name);
  /** @type {HTMLInputElement} */ (document.getElementById('placeSearch')).style.borderColor = 'var(--accent)';
  /** @type {HTMLButtonElement} */ (document.getElementById('fetchLabelsBtn')).disabled = false;
}

export async function fetchLabels() {
  if (!selectedPlaceId) return;
  /** @type {string[]} */ var groups = [];
  document.querySelectorAll(/** @type {'input'} */ ('.taxon-cb:checked')).forEach(function(cb) {
    groups.push(cb.value);
  });
  if (groups.length === 0) { showToast('Select at least one taxon group', 'warning'); return; }

  var btn = /** @type {HTMLButtonElement} */ (document.getElementById('fetchLabelsBtn'));
  var status = /** @type {HTMLElement} */ (document.getElementById('fetchLabelsStatus'));
  btn.disabled = true;
  status.textContent = String('Starting download...');

  try {
    var data = await safeFetch('/api/jobs/fetch-labels', {
      method: 'POST',
      headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({
        place_id: selectedPlaceId,
        place_name: selectedPlaceName,
        taxon_groups: groups,
        observation_filter: (document.querySelector(/** @type {'input'} */ ('input[name="obs-filter"]:checked')) || {}).value || 'research',
      }),
    }, { toast: false });
    status.textContent = String('Fetching species...');

    var progressDiv = /** @type {HTMLElement} */ (document.getElementById('fetchLabelsProgress'));
    var progressFill = /** @type {HTMLElement} */ (document.getElementById('fetchLabelsFill'));
    progressDiv.style.display = '';

    safeEventSource('/api/jobs/' + data.job_id + '/stream', {
      onProgress: function(p) {
        if (p.current_file) status.textContent = String(p.current_file) + estimateSuffix(p);
        if ((p.total || 0) > 0 && (p.current || 0) > 0) {
          progressFill.style.width = Math.round(((p.current || 0) / (p.total || 1)) * 100) + '%';
        }
      },
      onComplete: function(result) {
        if (result.status === 'completed' && result.result) {
          status.textContent = String('Done! ' + result.result.species_count + ' species downloaded.');
          status.style.color = 'var(--accent)';
          progressFill.style.width = '100%';
          var precompute = result.result.embedding_precompute;
          if (precompute) {
            startBackgroundEmbeddingPrecompute(precompute, {
              status: status,
              progressDiv: progressDiv,
              progressFill: progressFill
            });
          }
        } else {
          status.textContent = String('Failed: ' + (result.errors || []).join(', '));
          status.style.color = 'var(--danger)';
        }
        btn.disabled = false;
        loadLabels();
        loadEmbeddingMatrix();
        if (!(result.status === 'completed' && result.result && result.result.embedding_precompute)) {
          setTimeout(function() { progressDiv.style.display = 'none'; }, 3000);
        }
      },
      onError: function() {
        status.textContent = String('Connection lost');
        btn.disabled = false;
      }
    });
  } catch(e) {
    status.textContent = String('Error: ' + settingsErrorMessage(e));
    btn.disabled = false;
  }
}

/** @param {SettingsEmbeddingPrecompute} precompute @param {{status?:HTMLElement;progressDiv?:HTMLElement;progressFill?:HTMLElement}=} opts */ async function startBackgroundEmbeddingPrecompute(precompute, opts) {
  if (!precompute || !precompute.model_id || !precompute.labels_file) return;
  opts = opts || {};
  var status = opts.status;
  const progressDiv = opts.progressDiv;
  var progressFill = opts.progressFill;
  var modelName = precompute.model_name || 'active model';
  if (status) {
    status.textContent = String('Pre-computing embeddings for ' + modelName + ' in background...');
    status.style.color = 'var(--text-dim)';
  }
  if (progressDiv) progressDiv.style.display = '';
  if (progressFill) progressFill.style.width = '0%';

  try {
    var data = await safeFetch('/api/jobs/precompute-embeddings', {
      method: 'POST',
      headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({
        model_id: precompute.model_id,
        labels_file: precompute.labels_file
      }),
    }, { toast: false });

    safeEventSource('/api/jobs/' + data.job_id + '/stream', {
      onProgress: function(p) {
        if (status && p.current_file) {
          status.textContent = String(p.current_file.replace(/^Computing embeddings/, 'Pre-computing embeddings')) + estimateSuffix(p);
        }
        if (progressFill && (p.total || 0) > 0) {
          progressFill.style.width = Math.round(((p.current || 0) / (p.total || 1)) * 100) + '%';
        }
      },
      onComplete: function(result) {
        if (result.status === 'completed') {
          if (status) {
            status.textContent = String('Embeddings cached for ' + modelName + '.');
            status.style.color = 'var(--accent)';
          }
          if (progressFill) progressFill.style.width = '100%';
        } else if (status) {
          var detail = (
            (result.errors && result.errors[0]) ||
            (result.failure && result.failure.message) ||
            'Unknown error'
          );
          // Keep the actionable explanation while hiding the usually long
          // ONNXRuntime diagnostic that follows it. The complete exception
          // remains available in Jobs and Logs.
          detail = detail.split(' Underlying error:')[0] || detail;
          status.textContent = String('Species list downloaded, but embedding precompute failed: ' + detail);
          status.style.color = 'var(--warning)';
        }
        loadEmbeddingMatrix();
        if (progressDiv) setTimeout(function() { progressDiv.style.display = 'none'; }, 3000);
      },
      onError: function() {
        if (status) {
          status.textContent = String('Species list downloaded; embedding precompute is still listed in Jobs.');
          status.style.color = 'var(--warning)';
        }
      }
    });
  } catch(e) {
    if (status) {
      status.textContent = String('Species list downloaded; embedding precompute did not start: ' + settingsErrorMessage(e));
      status.style.color = 'var(--warning)';
    }
    if (progressDiv) setTimeout(function() { progressDiv.style.display = 'none'; }, 3000);
  }
}

/* ---------- Taxonomy ---------- */
// Why a taxonomy file on disk is not linking species keywords to taxa, or ''.
// Keyword creation reads the catalog's taxa, which a file can be missing from.
/** @param {{common_names_outdated?: boolean, catalog_taxa?: number}} d */
function taxonomyStateNote(d) {
  if (d.common_names_outdated) {
    return 'This file was made before Vireo checked which species a common name belongs to, so it links no keyword to a species by common name. Re-download to link your species keywords.';
  }
  if (!d.catalog_taxa) {
    return 'Not loaded into this catalog yet, so new species keywords get no species link. Vireo loads it shortly after it starts; Re-download loads it now.';
  }
  return '';
}

export async function loadTaxonomy() {
  try {
    var d = await safeFetch('/api/taxonomy/info', {}, { toast: false });
    var html = '';
    if (d.available) {
      html += '<div style="display:flex;align-items:center;gap:12px;">';
      html += '<div>';
      html += '<div style="font-size:14px;color:var(--text-primary);">iNaturalist Taxonomy</div>';
      // The catalog's own count when the file has been loaded into it; the
      // file-size estimate otherwise.
      html += '<div style="font-size:12px;color:var(--text-dim);">' + (d.catalog_taxa
        ? d.catalog_taxa.toLocaleString() + ' taxa in the catalog'
        : '~' + (d.taxa_count || 0).toLocaleString() + ' taxa in the file');
      if (d.last_updated) html += ' &middot; Updated ' + d.last_updated;
      if (d.file_size) html += ' &middot; ' + formatBytes(d.file_size);
      html += '</div></div>';
      var taxonomyNote = taxonomyStateNote(d);
      html += '<button data-taxonomy-action="download" style="margin-left:auto;background:' + (taxonomyNote ? 'var(--accent);color:var(--accent-text)' : 'var(--bg-tertiary);color:var(--text-secondary)') + ';border:none;border-radius:4px;padding:6px 14px;font-size:12px;cursor:pointer;">Re-download</button>';
      html += '</div>';
      if (taxonomyNote) html += '<div style="font-size:12px;color:var(--warning, #F0A030);margin-top:8px;">' + taxonomyNote + '</div>';
    } else {
      html += '<div style="margin-bottom:8px;">';
      html += '<div style="font-size:13px;color:var(--text-dim);">No taxonomy downloaded.</div>';
      html += '<div style="font-size:12px;color:var(--text-dim);margin-top:4px;">The taxonomy adds taxonomic hierarchy to predictions (order, family, genus), enables filtering by group (e.g. Raptors, Waterfowl), and auto-types existing and newly-synced keywords as species. Classification works without it — if you don\'t need these features, you can skip this.</div>';
      html += '</div>';
      html += '<button data-taxonomy-action="download" style="background:var(--accent);color:var(--accent-text);border:none;border-radius:4px;padding:8px 20px;font-size:13px;cursor:pointer;">Download iNaturalist Taxonomy</button>';
    }
    /** @type {HTMLElement} */ (document.getElementById('taxonomyContent')).innerHTML = html;
  } catch(e) {
    /** @type {HTMLElement} */ (document.getElementById('taxonomyContent')).innerHTML = '<span style="color:var(--danger);font-size:13px;">Failed to load</span>';
  }
}

export async function downloadTaxonomy() {
  try {
    var data = await safeFetch('/api/jobs/download-taxonomy', { method: 'POST' });
    /** @type {HTMLElement} */ (document.getElementById('taxonomyContent')).innerHTML = '<span style="color:var(--text-dim);font-size:13px;">Downloading... (check Jobs panel for progress)</span>';
    safeEventSource('/api/jobs/' + data.job_id + '/stream', {
      onComplete: function() {
        loadTaxonomy();
      }
    });
  } catch(e) { /* safeFetch shows the error. */ }
}
