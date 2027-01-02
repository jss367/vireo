import {sourceRequest,describeSource} from './source.js';
// Website publishing: options, the preflight summary, the folder browser, and the job.

import { offerMeasuring } from './measure.js';
import { renderWorkspaceSummary } from './site-export.js';
import { publishFolderBrowser, state } from './state.js';
import {
  createFolderBrowser, hasEventSource, hasPickDirectory, isTauriApp, pickDirectory, safeEventSource,
  estimateSuffix, jobLink, preflightRequest, safeFetch, showToast,
} from './shared.js';

let selectionToken = '';

function speciesPreset() {
  return /** @type {HTMLSelectElement} */ (document.getElementById('publishSpeciesPreset'));
}

function speciesCount() {
  return /** @type {HTMLSelectElement} */ (document.getElementById('publishSpeciesCount'));
}

/** @returns {WebsitePublishOptions} */ export function publishRequestOptions() {
  var pages = /** @type {HTMLInputElement} */ (document.getElementById('publishPages')).checked;
  var locations = /** @type {HTMLInputElement} */ (document.getElementById('publishLocations'));
  var cover = /** @type {HTMLSelectElement} */ (document.getElementById('publishCover'));
  const frontPage = /** @type {HTMLSelectElement} */ (document.getElementById('publishFrontPage'));
  const preset = speciesPreset();
  const legacy = preset.value === 'legacy';
  const separate = !legacy && !document.getElementById('publishGalleryRow')?.hidden &&
    /** @type {HTMLInputElement} */ (document.getElementById('publishSeparate')).checked;
  const galleryCount = Number(/** @type {HTMLSelectElement} */ (document.getElementById('publishGalleryCount')).value);
  const count = Number(speciesCount().value);
  return {
    ...(legacy ? {} : {species_preset:preset.value}),
    auto_prepare: /** @type {HTMLInputElement} */ (document.getElementById('publishPrepare')).checked,
    include_map: pages && /** @type {HTMLInputElement} */ (document.getElementById('publishMap')).checked,
    family_home: pages && /** @type {HTMLInputElement} */ (document.getElementById('publishFamilyHome')).checked,
    cover_id: pages && !cover.disabled && cover.value ? Number(cover.value) : null,
    front_page_collection: pages && !legacy && frontPage.value ? Number(frontPage.value) : null,
    include_life_list: /** @type {HTMLInputElement} */ (document.getElementById('publishLifeList')).checked,
    photos_per_species: legacy ? Number(preset.dataset.checklist) : count,
    include_highlights: /** @type {HTMLInputElement} */ (document.getElementById('publishHighlights')).checked,
    limit_per_bucket: legacy ? Number(preset.dataset.gallery) : separate ? galleryCount : count,
    include_locations: !locations.disabled && locations.checked,
    include_pages: pages,
    site_title: /** @type {HTMLInputElement} */ (document.getElementById('publishTitle')).value.trim(),
    max_size: /** @type {HTMLSelectElement} */ (document.getElementById('publishMaxSize')).value,
  };
}

/** @param {number} count @param {string} singular @param {string} plural */ export function pluralizePublishCount(count, singular, plural) {
  return count.toLocaleString() + ' ' + (count === 1 ? singular : plural);
}

export function previewCover() {
  var cover = /** @type {HTMLSelectElement} */ (document.getElementById('publishCover'));
  var preview = /** @type {HTMLImageElement} */ (document.getElementById('publishCoverPreview'));
  preview.hidden = !cover.value || cover.disabled || !!cover.selectedOptions[0]?.disabled;
  if (!preview.hidden) {
    const catalog = sourceRequest().library_source.catalog;
    preview.src = '/api/library/media/' + encodeURIComponent(catalog) + '/' + Number(cover.value) + '/thumbnail';
  }
}

/** @param {NonNullable<WebsitePublishPreflight['covers']>} photos */
function updateCovers(photos) {
  var cover = /** @type {HTMLSelectElement} */ (document.getElementById('publishCover'));
  var current = cover.dataset.saved || cover.value;
  delete cover.dataset.saved;
  var choices = document.createDocumentFragment();
  choices.append(new Option('Automatic', ''));
  photos.forEach(function(photo) {
    choices.append(new Option(photo.species + ' · ' + photo.filename, String(photo.id)));
  });
  cover.replaceChildren(choices);
  if (current && !photos.some(p => String(p.id) === current)) {
    const missing = new Option('Previous cover unavailable · choose another',current);
    missing.disabled = true;
    cover.add(missing);
  }
  cover.value = current;
  previewCover();
}

let availableGps = 0;
function renderPublishPrivacy() {
  const privacy = /** @type {HTMLElement} */ (document.getElementById('publishPrivacy'));
  if (!state.publishPreflightReady) {
    privacy.textContent = '';
    return;
  }
  const options = publishRequestOptions();
  const destination = /** @type {HTMLInputElement} */ (document.getElementById('publishDest')).value.trim();
  privacy.textContent = 'Website folder: ' + (destination || 'Choose a folder') + '. ' +
    availableGps + (availableGps === 1 ? ' photo has GPS. ' : ' photos have GPS. ') +
    (options.include_locations ? 'Includes place keywords. ' : 'Place keywords omitted. ') +
    (options.include_map && availableGps ? 'Map coordinates rounded to 0.1°.' : 'GPS omitted.');
}

/** @param {WebsitePublishPreflight} data */ export function renderPublishPreflight(data) {
  var options = publishRequestOptions();
  describeSource(data);
  selectionToken = data.selection_token || '';
  if (data.covers) updateCovers(data.covers);
  var parts = [];
  if (options.include_life_list) {
    parts.push(pluralizePublishCount(
      data.life_list_species, 'confirmed species', 'confirmed species'
    ));
  }
  if (options.include_highlights) {
    parts.push(pluralizePublishCount(
      data.highlight_buckets, 'gallery group', 'gallery groups'
    ));
    if (data.unidentified_photos) {
      parts.push(pluralizePublishCount(
        data.unidentified_photos, 'unidentified photo', 'unidentified photos'
      ));
    }
  }
  if (options.include_life_list && options.include_highlights && data.checklist_photos != null && data.gallery_photos != null) {
    parts.push(pluralizePublishCount(data.checklist_photos,'checklist photo','checklist photos'),
      pluralizePublishCount(data.gallery_photos,'gallery photo','gallery photos'));
  }
  parts.push(pluralizePublishCount(data.image_count, 'unique photo', 'unique photos'));
  if (options.include_map) parts.push(data.mapped_photos
    ? pluralizePublishCount(data.mapped_photos, 'mapped photo', 'mapped photos')
    : 'no map (no coordinates available)');
  if (options.include_pages) parts.push(pluralizePublishCount(data.page_count || 0, 'page', 'pages'));
  parts.push(pluralizePublishCount(data.data_file_count, 'data file', 'data files'));
  const summary = /** @type {HTMLElement} */ (document.getElementById('publishPreflight'));
  const prep = data.preparation;
  summary.textContent = (prep && !options.species_preset ? 'Before automatic preparation · ' : 'Will publish ') + parts.join(' · ') + '.';
  if (prep) {
    const note = document.createElement('div');
    if (prep.ready != null) {
      const readiness = document.createElement('div');
      readiness.textContent = 'Species rows · ' + prep.ready + ' ready · ' + prep.pending + ' to prepare · '
        + prep.review + ' needing review. Vireo rechecks the source files before publishing.';
      summary.append(readiness);
    }
    note.textContent = pluralizePublishCount(prep.without_edits, 'photo', 'photos') + ' without saved edits. '
      + (options.species_preset ? 'Automatic edits keep these photos.'
        : (options.include_life_list && prep.candidates != null && prep.unresolved != null
          ? prep.candidates.toLocaleString() + ' Life List candidates. '
          + prep.unresolved.toLocaleString() + ' species tied or missing a quality score. ' : '')
          + 'Photos and counts can change during preparation.');
    summary.append(note);
  }
  if (data.front_page) {
    const note = document.createElement('div');
    const {name, shown, left_out: leftOut} = data.front_page;
    note.textContent = 'Home page · ' + pluralizePublishCount(shown, 'photo', 'photos') + ' from ' + name + '.'
      + (leftOut ? ' ' + pluralizePublishCount(leftOut, 'more is', 'more are') + ' outside this photo selection.' : '');
    summary.append(note);
  }
  showLabelChecks(summary, data.label_checks);
  listItems(summary, 'Species whose photo was picked before Vireo measured its sharpness', data.unmeasured || []);
  if (data.unmeasured?.length) offerMeasuring(summary, () => ({...publishRequestOptions(), ...sourceRequest()}));
}

/** @param {HTMLElement} parent @param {WebsiteLabelChecks|undefined} checks */
function showLabelChecks(parent, checks) {
  listItems(parent, 'Photos replaced because their labels are disputed', checks?.changed || []);
  listItems(parent, 'Labels to check, published as they are', checks?.kept || []);
}

export async function refreshPublishPreflight() {
  var sequence = ++state.publishPreflightSequence;
  var preview = /** @type {HTMLElement} */ (document.getElementById('publishPreflight'));
  var btn = /** @type {HTMLButtonElement} */ (document.getElementById('publishSubmitBtn'));
  var options = publishRequestOptions();
  state.publishPreflightReady = false;
  btn.disabled = true;
  // Cancels the estimate still running, also when nothing is left to estimate.
  const init = preflightRequest({ method: 'POST', headers: { 'Content-Type': 'application/json' } });
  if (!options.include_life_list && !options.include_highlights) {
    preview.textContent = 'Select the species checklist, photo gallery, or both.';
    return;
  }
  preview.textContent = 'Calculating what will be published…';
  try {
    /** @type {WebsitePublishPreflight} */ var data = await safeFetch('/api/jobs/publish-site/preflight', {
      ...init,
      body: JSON.stringify({...options, ...sourceRequest(), cover_choices: options.include_pages}),
    }, { toast: false });
    if (sequence !== state.publishPreflightSequence) return;
    renderPublishPreflight(data);
    state.publishPreflightReady = true;
    availableGps = data.gps_count ?? 0;
    renderPublishPrivacy();
    const cover = /** @type {HTMLSelectElement} */ (document.getElementById('publishCover'));
    const missing = !cover.disabled && !!cover.selectedOptions[0]?.disabled;
    if (missing) preview.append(' The previous cover is unavailable. Choose a new cover or Automatic.');
    btn.disabled = !data.image_count || missing;
  } catch (error) {
    if (sequence !== state.publishPreflightSequence) return;
    const scope = document.getElementById('siteScope');
    if (scope) scope.textContent = 'Could not check the photo source. The summary below says why.';
    preview.textContent = 'Could not calculate the publish size: ' + (error instanceof Error ? error.message : String(error));
  }
}

export function publishSettingsChanged() {
  var pages = /** @type {HTMLInputElement} */ (document.getElementById('publishPages')).checked;
  /** @type {HTMLInputElement} */ (document.getElementById('publishMap')).disabled = !pages;
  const familyHome = /** @type {HTMLInputElement} */ (document.getElementById('publishFamilyHome'));
  familyHome.disabled = !pages || !/** @type {HTMLInputElement} */ (document.getElementById('publishLifeList')).checked;
  /** @type {HTMLSelectElement} */ (document.getElementById('publishCover')).disabled =
    !pages || (!familyHome.disabled && familyHome.checked);
  /** @type {HTMLSelectElement} */ (document.getElementById('publishFrontPage')).disabled = !pages;
  const auto = /** @type {HTMLInputElement} */ (document.getElementById('publishPrepare')).checked;
  /** @type {HTMLElement} */ (document.getElementById('publishPrepareHint')).hidden = !auto;
  previewCover();
  updateSpeciesControls();
  state.publishPreflightReady = false;
  state.publishPreflightSequence++;
  renderPublishPrivacy();
  /** @type {HTMLButtonElement} */ (document.getElementById('publishSubmitBtn')).disabled = true;
  clearTimeout(state.publishPreflightTimer ?? undefined);
  state.publishPreflightTimer = setTimeout(refreshPublishPreflight, 250);
}

function updateSpeciesControls() {
  const preset = speciesPreset();
  const legacy = preset.value === 'legacy';
  const checklist = /** @type {HTMLInputElement} */ (document.getElementById('publishLifeList'));
  const gallery = /** @type {HTMLInputElement} */ (document.getElementById('publishHighlights'));
  checklist.disabled = preset.value === 'unknown';
  if (checklist.disabled) {
    checklist.checked = false;
    gallery.checked = true;
  }
  gallery.disabled = checklist.disabled;
  /** @type {HTMLInputElement} */ (document.getElementById('publishLocations')).disabled = !checklist.checked;
  const both = !legacy && checklist.checked && gallery.checked;
  const separate = !legacy && gallery.checked && /** @type {HTMLInputElement} */ (document.getElementById('publishSeparate')).checked;
  // A saved gallery-only site can have its own limit even with the checklist off.
  /** @type {HTMLElement} */ (document.getElementById('publishCountRow')).hidden = legacy || (separate && !checklist.checked);
  /** @type {HTMLElement} */ (document.getElementById('publishSeparateRow')).hidden = !both;
  /** @type {HTMLElement} */ (document.getElementById('publishGalleryRow')).hidden = !separate;
  /** @type {HTMLElement} */ (document.getElementById('publishCountLabel')).textContent =
    separate ? 'Checklist photos per species' : 'Photos per species';
  /** @type {HTMLElement} */ (document.getElementById('publishFrontPageRow')).hidden = legacy;
  /** @type {HTMLElement} */ (document.getElementById('publishPrepareLabel')).textContent = legacy
    ? 'Automatically choose and edit photos' : 'Automatically edit photos without saved edits';
  /** @type {Record<string,string>} */
  const hints = {
    life:separate ? 'Confirmed species only. Both sections use the same ranking.' : 'Confirmed species only, even those with no quality score. A photo gallery would repeat the checklist’s photos.',
    highlights:'The gallery includes predictions and unidentified photos. Only confirmed species appear on the checklist.',
    portfolio:'Only photos you chose as highlights. Only confirmed species appear on the checklist.',
    unknown:'The gallery shows predictions and unidentified photos. These do not count as confirmed sightings.',
    legacy:'This site keeps its previous limits of ' + preset.dataset.checklist + ' per checklist species and '
      + preset.dataset.gallery + ' per gallery group. Choose a preset to change the limits.',
  };
  /** @type {HTMLElement} */ (document.getElementById('publishSelectionHint')).textContent = hints[preset.value] || '';
}

export function bindPublishFields() {
  const preset = speciesPreset();
  preset.addEventListener('change', () => {
    const checklist = /** @type {HTMLInputElement} */ (document.getElementById('publishLifeList'));
    if (checklist.disabled) checklist.checked = true;
    /** @type {HTMLInputElement} */ (document.getElementById('publishHighlights')).checked = preset.value !== 'life';
    speciesCount().value = preset.value === 'life' ? '1' : preset.value === 'portfolio' ? '0' : '5';
  });
  const title = /** @type {HTMLInputElement} */ (document.getElementById('publishTitle'));
  title.addEventListener('keydown', event => {
    if (event.key === 'Tab' && !event.shiftKey && !event.ctrlKey && !event.altKey && !event.metaKey
        && !event.isComposing && !title.value) {
      title.value = title.placeholder;
    }
  });

  const folder = /** @type {HTMLInputElement} */ (document.getElementById('publishDest'));
  let edited = false;
  let needsSave = false;
  folder.addEventListener('input', () => {
    edited = needsSave = true;
    renderPublishPrivacy();
  });
  const url = '/api/website/destination';
  /** @type {Promise<{workspace_id:number, destination:string}>} */
  const saved = safeFetch(url, undefined, {toast: false});
  let pending = saved.then(data => {
    if (!edited && !folder.value && !sessionStorage.getItem('vireo.library.active')) {
      folder.value = data.destination;
      folder.dispatchEvent(new Event('vireo:restore-site'));
      renderPublishPrivacy();
    }
    return data.workspace_id;
  }).catch(() => null);

  // Serialize changes so a slow save cannot undo a later choice or clear.
  function rememberFolder() {
    edited = true;
    needsSave = false;
    renderPublishPrivacy();
    const destination = folder.value.trim();
    pending = pending.then(async workspaceId => {
      if (workspaceId === null) return null;
      await safeFetch(url, {
        method: 'PUT', keepalive: true, headers: {'Content-Type': 'application/json'},
        body: JSON.stringify({workspace_id: workspaceId, destination}),
      }).catch(() => { /* safeFetch shows the error. */ });
      return workspaceId;
    });
  }
  folder.addEventListener('change', rememberFolder);
  window.addEventListener('pagehide', () => {
    if (needsSave) rememberFolder();
  });
}

/** @param {string} path */
function selectPublishFolder(path) {
  const folder = /** @type {HTMLInputElement} */ (document.getElementById('publishDest'));
  folder.value = path;
  folder.dispatchEvent(new Event('change'));
}

export function createPublishFolderBrowser() {
  return createFolderBrowser({
    overlayId: 'folderBrowser',
    defaultMode: 'destination',
    modes: {
      siteExport: {
        title: 'Select Site Export Folder',
        multiple: false,
        showCounts: false,
        startPath: function() { return /** @type {HTMLInputElement} */ (document.getElementById('siteExportDest')).value.trim(); },
        onSelect: function(path) { /** @type {HTMLInputElement} */ (document.getElementById('siteExportDest')).value = path; renderWorkspaceSummary(); },
      },
      destination: {
        title: 'Select Website Publish Folder',
        multiple: false,
        showCounts: false,
        startPath: function() {
          return /** @type {HTMLInputElement} */ (document.getElementById('publishDest')).value.trim();
        },
        onSelect: selectPublishFolder,
      },
    },
  });
}

export async function browsePublishDest() {
  var destination = /** @type {HTMLInputElement} */ (document.getElementById('publishDest'));
  if (hasPickDirectory()) {
    var seqBeforePicker = publishFolderBrowser().sequence;
    try {
      var selected = await pickDirectory('Select website publish folder', {
        defaultPath: destination.value.trim() || undefined,
      });
      const path = Array.isArray(selected) ? selected[0] : selected;
      if (path) {
        selectPublishFolder(path);
        return;
      }
      if (isTauriApp()) return;
      if (publishFolderBrowser().sequence !== seqBeforePicker) {
        publishFolderBrowser().open('destination', {skipInitialBrowse: true});
        return;
      }
    } catch (error) {
      console.error('Could not open native publish-folder picker:', error);
    }
  }
  publishFolderBrowser().open('destination');
}

/** Choose one exact live job in this library. */
export async function loadPublishTiming() {
  const picker = /** @type {HTMLSelectElement} */ (document.getElementById('publishAfter'));
  /** @type {{active:{type:string,id:string,workspace_id:number,status:string,started_at:string,ephemeral?:boolean,config?:{collection_name?:string}}[],active_workspace_id:number}} */
  const jobs = await safeFetch('/api/jobs', {}, {toast:false});
  for (const job of jobs.active) {
    if (job.ephemeral || job.workspace_id !== jobs.active_workspace_id ||
        !['queued','running','pausing','paused'].includes(job.status)) continue;
    const name = job.config?.collection_name || window.formatJobType?.(job.type) || job.type;
    picker.add(new Option('After ' + name + ' · ' + new Date(job.started_at).toLocaleString(), job.id));
  }
  const timing = /** @type {HTMLElement} */ (document.getElementById('publishTiming'));
  function updateTiming() {
    const hold = document.getElementById('queueModeLink')?.hidden === false;
    timing.hidden = picker.options.length < 2 && !hold;
    const first = picker.options.item(0);
    if (first) first.textContent = hold ? 'Keep on hold' : 'Publish now';
    const followUps = /** @type {HTMLElement} */ (document.getElementById('publishFollowUps'));
    const submit = /** @type {HTMLButtonElement} */ (document.getElementById('publishSubmitBtn'));
    followUps.hidden = !picker.value;
    submit.textContent = picker.value || hold ? 'Queue website export' : 'Publish';
  }
  window.addEventListener('pageshow', updateTiming);
  picker.addEventListener('change', updateTiming);
  updateTiming();
}

function showQueuedWebsite() {
  setPublishStatus('Website export queued. Manage it in Jobs.');
  const link = /** @type {HTMLAnchorElement} */ (document.getElementById('publishCheckJob'));
  link.href = '/jobs?view=queue';
  link.textContent = 'Open queue';
  link.hidden = false;
}

export async function startPublishSite() {
  var dest = /** @type {HTMLInputElement} */ (document.getElementById('publishDest')).value.trim();
  var status = /** @type {HTMLElement} */ (document.getElementById('publishStatus'));
  var btn = /** @type {HTMLButtonElement} */ (document.getElementById('publishSubmitBtn'));
  if (!dest) {
    status.textContent = 'Destination folder is required.';
    return;
  }
  if (!state.publishPreflightReady) {
    status.textContent = 'Wait for the publish summary to finish.';
    return;
  }
  if (state.publishJob && !state.publishJob.done) {
    status.textContent = 'A publish is still running. Wait for it to finish.';
    return;
  }
  btn.disabled = true;
  state.publishJob = null;
  const prerequisite = /** @type {HTMLSelectElement} */ (document.getElementById('publishAfter'))?.value;
  setPublishStatus(prerequisite ? 'Queuing website export…' : 'Starting publish…');
  const started = Date.now();
  jobLink('publishCheckJob', 'publish-site');
  try {
    var publishOptions = publishRequestOptions();
    publishOptions.destination = dest;
    if (publishOptions.species_preset) publishOptions.selection_token = selectionToken;
    const review = /** @type {HTMLInputElement} */ (document.getElementById('publishReview'));
    /** @type {{job_id:string; queued?:boolean}} */ var data = await safeFetch('/api/jobs/publish-site', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({...publishOptions, ...sourceRequest(),
        ...(prerequisite ? {after_job:prerequisite, refresh_selection:true} : {}),
        ...(review?.checked ? {review_after_inspection:true} : {})}),
    });
    if (!data?.job_id) throw new Error('Missing job id.');
    if (data.queued) {
      showQueuedWebsite();
      return;
    }
    jobLink('publishCheckJob', 'publish-site', data.job_id);
    var job = {id: data.job_id, done: false};
    state.publishJob = job;
    setPublishStatus('Publishing…');
    followPublishJob(job);
  } catch (error) {
    if (prerequisite) {
      setPublishStatus(error instanceof Error ? error.message : 'Check the queue in Jobs.');
      return;
    }
    const code = Number(/** @type {{status?: number}} */ (error)?.status);
    if (code >= 400 && code < 500 && code !== 408) {
      setPublishStatus('Could not start publishing: ' + (error instanceof Error ? error.message : String(error)));
    } else {
      jobLink('publishCheckJob', 'publish-site', state.publishJob?.id, started);
      setPublishStatus('Could not confirm publish status. Check Jobs before trying again.');
    }
  } finally {
    btn.disabled = !state.publishPreflightReady;
  }
}

/** @param {string} message @param {boolean} [showActions] */
function setPublishStatus(message, showActions) {
  /** @type {HTMLElement} */ (document.getElementById('publishStatus')).textContent = message;
  /** @type {HTMLElement} */ (document.getElementById('publishDone')).hidden = !showActions;
}

/** @param {string[]} errors */
function showRemainingPublishErrors(errors) {
  if (errors.length < 2) return;
  var details = document.createElement('details');
  var summary = document.createElement('summary');
  summary.textContent = 'Show ' + pluralizePublishCount(errors.length - 1, 'more error', 'more errors');
  details.append(summary);
  errors.slice(1).forEach(function(error) {
    var line = document.createElement('div');
    line.textContent = error;
    details.append(line);
  });
  document.getElementById('publishStatus')?.append(details);
}

/** @param {HTMLElement} parent @param {string} label @param {string[]} items */
function listItems(parent, label, items) {
  if (!items.length) return;
  const details = document.createElement('details');
  const summary = document.createElement('summary');
  summary.textContent = label + ' (' + items.length + ')';
  details.append(summary);
  for (const item of items) {
    const row = document.createElement('div');
    row.textContent = item;
    details.append(row);
  }
  parent.append(details);
}

/** @param {WebsitePreparation} prep */
function showPreparation(prep) {
  const status = /** @type {HTMLElement} */ (document.getElementById('publishStatus'));
  const line = document.createElement('div');
  line.textContent = (prep.reused ? pluralizePublishCount(prep.reused, 'selection reused', 'selections reused') + ' · ' : '')
    + (prep.measurements_reused ? 'Reused measurements for '
      + pluralizePublishCount(prep.measurements_reused, 'photo', 'photos') + ' · ' : '')
    + prep.compared.toLocaleString() + ' candidates checked · ' + prep.inspected.toLocaleString()
    + ' original checks · ' + (prep.measurement_note ? prep.measurement_note + ' · ' : '')
    + (prep.eyes ? prep.eyes + ' eye focus checks · ' : '')
    + prep.automatic_edits + ' automatic edits, including ' + prep.automatic_crops + ' crops.';
  status.append(line);
  listItems(status, 'Review before republishing', prep.review);
  listItems(status, 'Changed selections', prep.changed);
  listItems(status, 'Automatic edits', prep.edits);
}

/** @param {WebsitePublishProgress} progress */
export function publishProgressText(progress) {
  if (progress.phase_total) {
    return progress.phase + ' · ' + (progress.checked || 0).toLocaleString() + ' checked, '
      + (progress.skipped || 0).toLocaleString() + ' skipped out of ' + progress.phase_total.toLocaleString()
      + (progress.reused ? ' · ' + pluralizePublishCount(progress.reused, 'selection reused', 'selections reused') : '')
      + estimateSuffix(progress);
  }
  if (!progress.total) return progress.phase || 'Publishing…';
  return 'Publishing photos · ' + (progress.current || 0).toLocaleString() + ' of '
    + progress.total.toLocaleString() + estimateSuffix(progress);
}

/** @param {{id:string, done:boolean}} job */
function followPublishJob(job) {
  if (!hasEventSource()) {
    setPublishStatus('Publishing. Follow progress in the Jobs panel.');
    return;
  }
  safeEventSource('/api/jobs/' + encodeURIComponent(job.id) + '/stream', {
    onProgress: function(raw) {
      var progress = /** @type {WebsitePublishProgress} */ (raw);
      if (state.publishJob !== job) return;
      setPublishStatus(publishProgressText(progress));
    },
    onComplete: function(raw) {
      if (state.publishJob !== job) return;
      job.done = true;
      var done = /** @type {WebsitePublishDone} */ (raw);
      var outcome = publishOutcome(done);
      setPublishStatus(outcome.message, outcome.hasSite);
      if (done.status !== 'cancelled') showRemainingPublishErrors(done.result?.errors || []);
      if (done.status !== 'cancelled' && done.result?.preparation) showPreparation(done.result.preparation);
      if (done.status !== 'cancelled') {
        listItems(/** @type {HTMLElement} */ (document.getElementById('publishStatus')),
          'Changed while publishing', done.result?.updated_photos || []);
        showLabelChecks(/** @type {HTMLElement} */ (document.getElementById('publishStatus')), done.result?.label_checks);
      }
      showToast(outcome.message, outcome.kind);
    },
    quietError: true,
    onError: function() {
      if (state.publishJob !== job) return;
      job.done = true;
      setPublishStatus('Lost track of the publish before it finished. Check the Jobs panel for the result.');
    },
  });
}

/**
 * What a finished publish did, in the words the page and the toast show.
 * Counts come from the job's result, not from what was asked for.
 *
 * @param {WebsitePublishDone} done
 * @returns {{message:string, kind:string, hasSite:boolean}}
 */
export function publishOutcome(done) {
  var result = done.result || {};
  var errors = result.errors || [];
  var exported = result.exported_images || 0;
  var total = result.photo_count || 0;
  var photos = total > exported
    ? exported.toLocaleString() + ' of ' + pluralizePublishCount(total, 'photo', 'photos')
    : pluralizePublishCount(exported, 'photo', 'photos');
  var pageCount = (result.pages || []).filter(function(path) { return path.endsWith('.html'); }).length;
  var hasSite = !!result.index_file;
  if (done.status === 'cancelled') {
    return {message: 'Publishing stopped. The folder was left as it was.', kind: 'info', hasSite: false};
  }
  // A publish replaces the folder's files only at the very end, so a result
  // without data files means nothing in the folder changed.
  if (!(result.data_files || []).length) {
    var reason = errors[0] || done.errors?.[0] || done.error || 'nothing was written';
    var prefix = total && !exported ? 'Published ' + photos + '. The folder was left unchanged. ' : 'Publishing failed: ';
    return {message: prefix + reason, kind: 'error', hasSite: false};
  }
  var target = result.index_file || result.destination;
  var message = 'Published ' + photos
    + (pageCount ? ' and ' + pluralizePublishCount(pageCount, 'page', 'pages') : '')
    + (target ? ' to ' + target : '') + '.';
  const reused = result.reused_images || 0;
  if (reused) {
    message += ' ' + (exported - reused).toLocaleString() + ' newly rendered, ' + reused.toLocaleString() + ' unchanged.';
  }
  if (errors.length) {
    message += ' ' + pluralizePublishCount(errors.length, 'photo', 'photos') + ' could not be published: ' + errors[0];
  }
  const review = (result.preparation?.review || result.label_checks?.kept || []).length;
  if (review) message += ' Review ' + pluralizePublishCount(review, 'issue', 'issues') + ' below.';
  const cameraJpegs = result.camera_jpeg_count || 0;
  if (cameraJpegs) {
    message += ' Vireo could not decode the RAW data of ' + pluralizePublishCount(cameraJpegs, 'edited photo', 'edited photos')
      + ' and used the camera’s JPEG, so their brightness can differ from the edit preview.';
  }
  return {message: message, kind: errors.length || review || cameraJpegs ? 'warning' : 'success', hasSite: hasSite};
}

/** @param {'open'|'reveal'} action */
async function publishedSiteAction(action) {
  var job = state.publishJob;
  if (!job || !job.done) return;
  try {
    /** @type {{ok:boolean, reason?:string, path?:string}} */ var data = await safeFetch(
      '/api/jobs/' + encodeURIComponent(job.id) + '/published-site',
      {method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify({action: action})},
    );
    if (!data.ok) showToast((data.reason || 'Could not open the website') + (data.path ? ': ' + data.path : ''), 'error');
  } catch (error) {
    // safeFetch has already shown the server's message.
  }
}

export function openPublishedSite() { return publishedSiteAction('open'); }
export function revealPublishedSite() { return publishedSiteAction('reveal'); }
