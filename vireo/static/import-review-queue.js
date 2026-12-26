// The queue is advisory. Opening evidence never records an inspection.
(function () {
  'use strict';

  /**
   * @typedef {{number:number, key:string, thumbnail_url?:string, status:string, photo_ids:number[], pending_ids:number[],
   *   changed:Record<string,string[]>, missing_subject_ids:number[], offline_ids:number[],
   *   next_action:string, sidecar_pending_ids:number[], multiple_subject_ids:number[], grouped:boolean, partial:boolean}} Group
   * @typedef {{id:number, filename:string, pending:boolean, preview_url:string, original_focus_url:string,
   *   focus_crop_url:string, focus_crop_mask_url:string|null, mask_url:string|null, flag:string, rating:number,
   *   sidecar_pending:boolean, location_path:string[], quality_pct?:number, reasons?:string[], analysis:{explanation:string}|null,
   *   subject_check?:{measured_id:number|null,reflection_peer?:number,warnings:string[],
   *     alternatives:{detection_id:number,support:number,aligned_above?:boolean}[]},
   *   regions:{id:number,crop_url:string}[], species_assignments:{species:string}[],
   *   species:{review_reasons:string[],subjects:{detection_id:number,predictions:{candidate:boolean,species:string}[]}[]}|null}} Frame
   * @typedef {{frames:Frame[], retryable_ids:number[], incomplete_ids:number[], version:string,
   *   comparison:{incomplete:boolean, ranking_status:string, ranked_candidate_id:number|null, reason:string|null}|null}} Evidence
   * @typedef {{photo_id:number, all_subjects_supported:boolean, existing_assignment:boolean,
   *   subjects:{identity:{name:string}|null, reason:string, basis:string}[]}} SpeciesSet
   * @typedef {{alternatives:{photo_id:number, basis:string, difference:number, score:number, eye:{focus_url:string,native_window_px:number}|null}[],
   *   concerns:{photo_id:number, reason:string}[], unranked_ids:number[]}} Quality
   * @typedef {{token:string, blind:boolean, changes:{photo_id:number, species:string}[], review_ids:number[], policy:{mode:string}}} Preview
   * @typedef {{workspace_id:number, run_key:string, task:string, revision:number, unavailable:number,
   *   show:string, grouping_error:string|null, grouping_jobs:{id:string}[], groups:Group[], next_cursor:string|null,
   *   saved_comparison?:{total:number,eligible:number,baseline:number,complete:boolean,leader:number|null,
   *     options:{photo_id:number,detection_ids:number[],urls:string[]}[],undecided:number[],
   *     frames:{id:number,filename:string,saved:boolean,eligible:boolean,reason:string|null,focus_crop_url:string|null,focus_crop_mask_url:string|null}[]},
   *   group?:Group, evidence?:Evidence, proposals?:{quality?:Quality,species?:{photos:SpeciesSet[],unresolved:number,conflicts:{reason:string}[]},tracking:{links:number,tracks:{members:{photo_id:number,detection_id:number}[]}[]}}, matching_groups:number,
   *   counts:{groups:number, open_groups:number, pending:number, unchecked:number, sidecar_pending:number,
   *     missing_subjects:number, affected_frames:number, deferred_missing_subjects:number, deferred_affected_frames:number,
   *     by_status:{completed:number, deferred:number, changed:number, unstarted:number}},
   *   recovery:{storage:Record<string,{free:number}|null>, active_jobs:{type:string,status:string}[],
   *     import_attempts:{retry_of:string|null, status:string, verified:number|null, failed:number|null, copied:number|null, unverified_duplicate:number|null}[],
   *     archives:{collection_id:number, state:string, has_error:number}[]}}} Queue
   */

  /** @template {keyof HTMLElementTagNameMap} K @param {ParentNode} parent @param {K} tag @param {string} [text] */
  function add(parent, tag, text = '') {
    const element = document.createElement(tag);
    element.textContent = text;
    parent.append(element);
    return element;
  }

  // The navbar's on-screen name for a job type (navbar-shared-helpers.js).
  /** @param {string} type */
  function jobName(type) {
    return typeof window.formatJobType === 'function' ? window.formatJobType(type) : type;
  }

  /** @param {Queue} queue @param {Record<string,string>} [filter] */
  function url(queue, filter = {}) {
    return '/import/reviews/queue?' + new URLSearchParams({
      expected_workspace_id: String(queue.workspace_id), run_key: queue.run_key, task: queue.task, ...filter,
    });
  }

  /** @param {HTMLElement} parent @param {Queue} queue */
  function summary(parent, queue) {
    const c = queue.counts;
    const s = c.by_status;
    add(parent, 'h2', s.completed + ' of ' + c.groups + ' groups completed · ' + c.pending + ' photos to review');
    add(parent, 'p', s.unstarted + ' unstarted · ' + s.deferred + ' deferred · ' + s.changed + ' with later changes · ' + c.sidecar_pending + ' pending sidecar writes');
    if (c.missing_subjects) add(parent, 'p', c.missing_subjects + ' photos lack an animal region in open comparisons covering ' + c.affected_frames + ' frames.');
    if (c.deferred_missing_subjects) add(parent, 'p', 'Deferred groups contain ' + c.deferred_missing_subjects + ' missing subjects across ' + c.deferred_affected_frames + ' frames.');
    if (queue.unavailable) add(parent, 'p', queue.unavailable + ' imported photos are unavailable and excluded from the groups.').className = 'marked';
    if (c.unchecked) add(parent, 'p', c.unchecked + ' earlier decisions have no catalog snapshot to compare.');
    if (queue.grouping_error) add(parent, 'p', queue.grouping_error + '. Unassigned frames appear individually.').className = 'marked';
    if (queue.grouping_jobs.length) add(parent, 'p', 'Grouping is in progress. Refresh before deciding.').className = 'marked';
    const details = add(parent, 'details');
    const r = queue.recovery;
    add(details, 'summary', 'Storage, verification and recovery · ' + r.active_jobs.length + ' active jobs');
    for (const job of r.active_jobs) add(details, 'p', jobName(job.type) + ' · ' + job.status);
    for (const [name, data] of Object.entries(r.storage)) {
      add(details, 'small', name + (data ? ' · ' + window.formatBytes(data.free) + ' free' : ' · free space unknown'));
    }
    for (const job of r.import_attempts) {
      add(details, 'p', (job.retry_of ? 'Retry' : 'Import') + ' · ' + job.status + ' · ' + (job.verified ?? 'unknown') +
        ' verified · ' + (job.copied ?? 'unknown') + ' copied · ' + (job.failed ?? 'unknown') + ' failed · ' +
        (job.unverified_duplicate ?? 'unknown') + ' unverified duplicates');
    }
    if (!r.import_attempts.length) add(details, 'p', 'No saved copy verification report for this selection.');
    for (const a of r.archives) add(details, 'p', 'Archive for import ' + a.collection_id + ' · ' + a.state + (a.has_error ? ' · check transfer error' : ''));
    add(details, 'a', 'View jobs and recovery options').href = '/jobs';
  }

  /** @param {HTMLElement} parent @param {Queue} queue */
  function list(parent, queue) {
    const nav = add(parent, 'nav');
    for (const [show, label] of Object.entries({open:'Open', ready:'With subjects', blocked:'Needs attention', all:'All groups'})) {
      const link = add(nav, 'a', label);
      link.href = url(queue, {show});
      if (show === queue.show) link.setAttribute('aria-current', 'page');
    }
    if (!queue.groups.length) add(parent, 'p', 'No groups match this filter.');
    for (const group of queue.groups) {
      const section = add(parent, 'section');
      section.className = 'section group';
      const thumb = add(section, 'img');
      thumb.alt = '';
      thumb.loading = 'lazy';
      thumb.src = group.thumbnail_url || '/thumbnails/' + group.photo_ids[0] + '.jpg';
      const text = add(section, 'div');
      add(text, 'h3', 'Group ' + group.number + ' · ' + group.status.replace('_', ' '));
      add(text, 'small', group.pending_ids.length + ' open of ' + group.photo_ids.length + ' · ' +
        group.missing_subject_ids.length + ' missing subjects · ' + group.multiple_subject_ids.length + ' with multiple subjects');
      add(text, 'p', group.next_action);
      add(section, 'a', 'View all frames →').href = url(queue, {group_key:group.key});
    }
    if (queue.next_cursor) add(parent, 'a', 'More groups →').href = url(queue, {show:queue.show, cursor:queue.next_cursor});
  }

  /** @param {HTMLElement} parent @param {string} src @param {string} label */
  function image(parent, src, label) {
    const link = add(parent, 'a');
    link.href = src;
    link.target = '_blank';
    link.rel = 'noopener';
    const img = add(link, 'img');
    img.loading = 'lazy';
    img.alt = label;
    img.addEventListener('error', () => { img.alt = 'Image unavailable'; });
    img.src = src;
    link.append(label);
  }

  /** @param {HTMLElement} box @param {Frame} frame */
  function subjectCheck(box, frame) {
    const check = frame.subject_check;
    if (!check) return;
    const labels = new Map([
      ['owner_unavailable', 'No matching animal box for the measured region. Check the full image.'],
      ['nearly_full_frame', 'The measured region covers almost the whole frame. Check the background.'],
      ['tiny_region', 'The measured region covers less than 0.01% of the image. Check the intended animal.'],
      ['comparison_excluded', 'Analysis completed but this frame is excluded from the comparison.'],
      ['multiple_animals', 'Several detections may cover the same animal or different animals.'],
    ]);
    for (const code of check.warnings) {
      const label = labels.get(code);
      if (label) add(box, 'p', label);
    }
    const measured = frame.regions.findIndex(r => r.id === check.measured_id);
    if (measured >= 0) add(box, 'small', 'Measured region · Subject ' + (measured + 1));
    const peer = frame.regions.find(r => r.id === check.reflection_peer);
    if (peer) add(box, 'a', 'Possible reflection · compare the vertical mirror match above').href = peer.crop_url;
    if (!check.alternatives.length) return;
    add(box, 'p', 'These regions overlap detections more consistently in both adjacent frames. Check identity before choosing.');
    for (const candidate of check.alternatives.slice(0, 3)) {
      const i = frame.regions.findIndex(r => r.id === candidate.detection_id);
      const region = frame.regions[i];
      if (!region) continue;
      const item = add(box, 'p');
      add(item, 'a', 'Compare subject ' + (i + 1) + ' · at least ' +
        Math.floor(candidate.support * 100) + '% overlap').href = region.crop_url;
      if (candidate.aligned_above) add(item, 'small', ' Directly above the measured region. Check for a reflection.');
    }
  }

  /** @param {HTMLElement} parent @param {Frame} frame @param {Group} group @param {SpeciesSet} [proposed] */
  function card(parent, frame, group, proposed) {
    const box = add(parent, 'section');
    box.className = 'section';
    add(box, 'h3', frame.filename + (frame.pending ? '' : ' · completed context'));
    const changed = group.changed[frame.id];
    if (changed) add(box, 'p', 'Changed since review · ' + changed.join(', ')).className = 'marked';
    add(box, 'small', 'Flag ' + frame.flag + ' · Rating ' + frame.rating + (frame.sidecar_pending ? ' · Sidecar pending' : ''));
    const media = add(box, 'div');
    media.className = 'photos';
    image(media, frame.preview_url, 'Composition');
    image(media, frame.focus_crop_url, 'Focus detail');
    const links = add(box, 'p');
    add(links, 'a', 'Original detail').href = frame.original_focus_url;
    const mask = frame.focus_crop_mask_url || frame.mask_url;
    if (mask) add(links, 'a', ' · Mask').href = mask;
    frame.regions.forEach((region, i) => { add(links, 'a', ' · Subject ' + (i + 1)).href = region.crop_url; });
    subjectCheck(box, frame);
    if (frame.quality_pct != null) add(box, 'p', 'Quality score ' + frame.quality_pct + ' / 100');
    if (frame.reasons?.length) add(box, 'small', frame.reasons.join(' · '));
    add(box, 'small', frame.analysis?.explanation || 'Analysis unavailable');
    if (frame.location_path.length) add(box, 'small', frame.location_path.join(' › '));
    if (frame.species_assignments.length) add(box, 'p', 'Saved · ' + frame.species_assignments.map(s => s.species).join(', '));
    if (proposed) {
      add(box, 'h3', proposed.all_subjects_supported ? 'Proposed identification' : 'Identification incomplete');
      proposed.subjects.forEach((s, i) => {
        add(box, 'p', 'Subject ' + (i + 1) + ' · ' + (s.identity?.name || 'Unknown') + ' · ' + s.basis.replace('_', ' '));
        add(box, 'small', s.reason);
      });
      if (proposed.existing_assignment) add(box, 'small', 'Saved labels will be preserved.');
    }
    if (frame.species) {
      frame.species.subjects.forEach(s => {
        const i = frame.regions.findIndex(region => region.id === s.detection_id);
        const names = new Set(s.predictions.filter(p => p.candidate).map(p => p.species));
        if (names.size && i >= 0) add(box, 'p', 'Subject ' + (i + 1) + ' suggestions · ' + Array.from(names).join(', '));
      });
      for (const message of frame.species.review_reasons) add(box, 'small', message);
    }
  }

  /** @param {HTMLElement} parent @param {Queue} queue @param {Group} group @param {string} action @param {boolean} blind */
  function prepare(parent, queue, group, action, blind) {
    const label = blind ? 'Save blind ' + action + ' proposal' : 'Preview exact ' + action + ' changes';
    const button = add(parent, 'button', label);
    button.type = 'button';
    const scope = {expected_workspace_id:queue.workspace_id, run_key:queue.run_key};
    const status = add(parent, 'small');
    status.setAttribute('role', 'status');
    button.addEventListener('click', async () => {
      const api = window.Vireo?.api;
      if (!api) return;
      button.disabled = true;
      status.textContent = 'Checking original frames…';
      try {
        /** @type {Preview} */
        const result = await api.json('/api/review/imports/proposals', {
          method:'POST', headers:{'Content-Type':'application/json'},
          body:JSON.stringify({...scope, operation:blind ? 'observe' : 'preview', action, group_key:group.key}),
        });
        if (result.blind) {
          status.textContent = 'Saved for comparison after review. No catalog decisions changed. ' +
            'Reveal it from this import’s review history once every photo in the group has an individual judgment.';
          return;
        }
        status.textContent = result.changes.length + ' additions · ' + result.review_ids.length + ' photos require individual review';
        if (!result.changes.length) return;
        const rows = add(parent, 'ul');
        for (const item of result.changes) add(rows, 'li', 'Photo ' + item.photo_id + ' · add ' + item.species);
        const approve = add(parent, 'button', 'Apply these ' + result.changes.length + ' additions');
        approve.type = 'button';
        approve.addEventListener('click', async () => {
          approve.disabled = true;
          try {
            /** @type {{photo_ids:number[], sidecar_pending_ids:number[]}} */
            const receipt = await api.json('/api/review/imports/apply', {
              method:'POST', headers:{'Content-Type':'application/json'},
              body:JSON.stringify({...scope, token:result.token, mode:result.policy.mode, actor:'photographer'}),
            });
            status.textContent = receipt.photo_ids.length + ' additions verified at apply time · ' +
              receipt.sidecar_pending_ids.length + ' sidecars queued. Refresh the queue to check current decisions.';
            add(parent, 'a', 'Refresh queue').href = url(queue);
          } catch (error) {
            status.textContent = error instanceof Error ? error.message : 'Refresh the queue before trying again.';
          }
        });
      } catch (error) {
        status.textContent = error instanceof Error ? error.message : 'Refresh to check the comparison.';
        button.disabled = false;
      }
    });
  }

  /** @param {HTMLElement} parent @param {Queue} queue @param {Group} group @param {Evidence} evidence */
  function savedMeasurements(parent, queue, group, evidence) {
    if (queue.task !== 'quality' || !group.grouped || group.partial || group.offline_ids.length ||
        group.photo_ids.length < 2 || queue.grouping_jobs.length) return;
    const saved = queue.saved_comparison;
    if (!saved) {
      if (evidence.comparison?.incomplete) {
        add(parent, 'a', 'Check saved measurements for the whole burst').href =
          url(queue, {group_key:group.key, saved_subjects:'{}'});
      }
      return;
    }
    const box = add(parent, 'section');
    box.className = 'section';
    add(box, 'h3', 'Saved measurement preview');
    add(box, 'p', 'Check that each crop shows the intended animal. The original comparison and flags stay unchanged.');
    if (!saved.options.length) {
      add(box, 'p', 'No current saved measurements are available for this burst.');
      return;
    }
    if (saved.undecided.length) {
      /** @type {Map<number, HTMLSelectElement>} */
      const choices = new Map();
      for (const option of saved.options) {
        if (option.detection_ids.length < 2) continue;
        const photo = evidence.frames.find(f => f.id === option.photo_id);
        const row = add(box, 'div');
        add(row, 'strong', photo?.filename);
        const select = add(row, 'select');
        select.setAttribute('aria-label', 'Choose subject for ' + photo?.filename);
        add(select, 'option', 'Choose an animal').value = '';
        option.detection_ids.forEach((id, index) => {
          const label = 'Subject ' + (index + 1);
          add(select, 'option', label).value = String(id);
          const link = add(row, 'a', ' Inspect ' + label);
          link.href = option.urls[index] || '';
          link.target = '_blank';
          link.rel = 'noopener';
        });
        choices.set(option.photo_id, select);
      }
      const button = add(box, 'button', 'Compare selected subjects');
      const message = add(box, 'p');
      button.addEventListener('click', () => {
        /** @type {Record<number, number>} */
        const ids = {};
        for (const [pid, select] of choices) {
          if (!select.value) { message.textContent = 'Choose one subject for each photo listed.'; return; }
          ids[pid] = Number(select.value);
        }
        location.href = url(queue, {group_key:group.key, saved_subjects:JSON.stringify(ids)});
      });
      return;
    }
    add(box, 'p', 'Comparable frames · ' + saved.baseline + ' of ' + saved.total + ' originally · ' +
      saved.eligible + ' of ' + saved.total + ' in this preview');
    const leader = saved.frames.find(f => f.id === saved.leader);
    if (saved.complete && leader) add(box, 'p', 'Provisional leader · ' + leader.filename);
    if (!saved.complete) add(box, 'p', 'Comparison still incomplete. Check the missing measurements before choosing.');
    const details = add(box, 'details');
    add(details, 'summary', 'Inspect the comparison frame by frame');
    for (const frame of saved.frames) {
      const row = add(details, 'p', frame.filename + (frame.saved ? ' · Saved subject' : ' · Default subject'));
      if (frame.reason) add(row, 'span', ' · ' + frame.reason);
      if (frame.focus_crop_url) add(row, 'a', ' · Focus').href = frame.focus_crop_url;
      if (frame.focus_crop_mask_url) add(row, 'a', ' · Mask').href = frame.focus_crop_mask_url;
    }
  }

  /** @param {HTMLElement} parent @param {Queue} queue @param {Group} group @param {Evidence} evidence */
  function detail(parent, queue, group, evidence) {
    add(parent, 'a', '← Open groups').href = url(queue);
    add(parent, 'h2', 'Group ' + group.number + ' · ' + group.photo_ids.length + ' frames');
    add(parent, 'p', group.next_action);
    if (group.grouped && !group.partial && !queue.grouping_jobs.length) {
      if (queue.proposals) prepare(parent, queue, group, queue.task === 'species' ? 'species' : 'pick', false);
      else if (group.status === 'unstarted') {
        for (const action of queue.task === 'species' ? ['species'] : ['pick', 'reject']) prepare(parent, queue, group, action, true);
      }
    }
    if (queue.proposals) {
      const tracks = queue.proposals.tracking;
      add(parent, 'h3', tracks.links + ' provisional links between subjects');
      const names = new Map(evidence.frames.map(f => [f.id, f.filename]));
      tracks.tracks.filter(t => t.members.length > 1).forEach(t => {
        add(parent, 'small', t.members.map(m => names.get(m.photo_id) + ' · region ' + m.detection_id).join(' → '));
      });
      const quality = queue.proposals.quality;
      if (quality) {
        add(parent, 'h3', 'Alternative frames to inspect');
        add(parent, 'p', 'Even the sharpest frame may be unusable. Check all frames for distinctive behavior. No picks or rejects are automatic.');
        const order = add(parent, 'ol');
        quality.alternatives.forEach(item => {
          const row = add(order, 'li', names.get(item.photo_id) + ' · ' +
            item.basis.replaceAll('_', ' ') + ' · score ' + item.score.toFixed(2) +
            ' · difference from earlier frames ' + item.difference.toFixed(2));
          if (!item.eye) add(row, 'small', ' · No verified eye detail used. Check the face.');
          if (item.eye) add(row, 'a', ' · Inspect eye at original scale (' + item.eye.native_window_px + ' px)').href = item.eye.focus_url;
        });
        for (const c of quality.concerns) add(parent, 'p', names.get(c.photo_id) + ' · ' + c.reason);
        if (quality.unranked_ids.length) add(parent, 'p', quality.unranked_ids.length + ' frames excluded from ranking remain in the comparison.');
      }
    } else if (group.grouped && !group.partial && !queue.grouping_jobs.length) {
      add(parent, 'a', 'Compare animals in original frames').href = url(queue, {group_key:group.key, proposals:'1'});
    }
    const result = evidence.comparison;
    if (result?.reason) add(parent, 'p', result.reason);
    if (result?.ranked_candidate_id) {
      const best = evidence.frames.find(f => f.id === result.ranked_candidate_id);
      if (best) add(parent, 'p', 'Provisional leader · ' + best.filename + '. Check every frame before deciding.').className = 'marked';
    }
    if (queue.task === 'species') add(parent, 'p', 'Check each subject. Matching suggestions do not establish that two frames show the same animal.');
    savedMeasurements(parent, queue, group, evidence);
    if (evidence.retryable_ids.length) add(parent, 'p', evidence.retryable_ids.length + ' open frames can retry analysis.');
    const grid = add(parent, 'div');
    grid.className = 'frames';
    const sets = queue.proposals?.species;
    if (sets) add(parent, 'p', sets.unresolved + ' unresolved photos · ' + sets.conflicts.length + ' track conflicts');
    const proposed = new Map(sets?.photos.map(p => [p.photo_id, p]));
    for (const frame of evidence.frames) card(grid, frame, group, proposed.get(frame.id));
  }

  /** @param {HTMLElement} title @param {HTMLElement} status @param {HTMLElement} parent */
  async function load(title, status, parent) {
    const api = window.Vireo?.api;
    if (!api) throw new Error('Vireo is unavailable.');
    /** @type {Queue} */
    const queue = await api.json('/api/review/imports/queue' + location.search);
    title.textContent = (queue.task === 'quality' ? 'Quality' : 'Species') + ' review · ' + queue.run_key;
    status.textContent = 'Revision ' + queue.revision + ' · Opening evidence leaves decisions and inspection counts unchanged.';
    if (queue.group && queue.evidence) detail(parent, queue, queue.group, queue.evidence);
    else {
      summary(parent, queue);
      list(parent, queue);
    }
  }

  const title = document.getElementById('queue-title');
  const status = document.getElementById('queue-status');
  const parent = document.getElementById('queue-results');
  if (title && status && parent) load(title, status, parent).catch(error => { status.textContent = error.message; });
})();
