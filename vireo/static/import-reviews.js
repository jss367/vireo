// Import review history. Only explicit reports contribute to these measures.
(function () {
  'use strict';

  /**
   * @typedef {{completed:number, vireo_percent:number, vireo_handled:number,
   *   agent_per_1000:number, inspected:{agent:number, photographer:number}}} Rates
   * @typedef {Rates & {report_counts:{agent:number, photographer:number}, batch_approvals:number,
   *   audit_inspections:number, outcomes:Record<string,number>}} Task
   * @typedef {{mode:string, choices:string[], validated:boolean, paused:boolean, release:string, choice_id:number|null}} Policy
   * @typedef {{token:string, action:string, blind:boolean, photo_count:number, ready:boolean,
   *   sample:Record<string,number[]>|null}} Proposal
   * @typedef {{photos?:{photo_id:number, subjects:{identity:string|null, basis:string}[]}[],
   *   alternatives?:{photo_id:number, basis:string}[], control_id?:number|null, unranked_ids?:number[]}} Prediction
   * @typedef {{policies:Record<string,Policy>, proposals:Proposal[],
   *   verified_writes:number, audit_count:number, outstanding_audits:number, audit_failures:number, processing_ms:number,
   *   changed:Record<string,number[]>, sidecar_pending:number, unavailable:number, comparable:boolean}} Review
   * @typedef {{run_key:string, review?:Review, started_at:string, photo_count:number, tasks:string[],
   *   app_version:string, collection_ids:number[], revision:number, workspace_id:number,
   *   overall:Rates, by_task:Record<string,Task>}} Run
   */

  /** @template {keyof HTMLElementTagNameMap} K @param {ParentNode} parent @param {K} tag @param {string} [text] */
  function add(parent, tag, text = '') {
    const element = document.createElement(tag);
    element.textContent = text;
    parent.append(element);
    return element;
  }

  /** @param {HTMLElement} row @param {string} title @param {number} value @param {number} total
   *  @param {string} label @param {string} detail */
  function measure(row, title, value, total, label, detail) {
    const box = add(row, 'div');
    add(box, 'small', title);
    add(box, 'span', label).className = 'number';
    const bar = add(box, 'meter');
    bar.setAttribute('aria-label', title);
    bar.max = total;
    bar.value = value;
    add(box, 'small', detail);
  }

  /** @param {HTMLElement} parent @param {string} title @param {string[]} columns
   *  @param {Run} run @param {(t:Task) => (number|string)[]} cells */
  function table(parent, title, columns, run, cells) {
    const grid = add(parent, 'table');
    add(grid, 'caption', title);
    const header = add(add(grid, 'thead'), 'tr');
    for (const label of ['Task', ...columns]) add(header, 'th', label).scope = 'col';
    const body = add(grid, 'tbody');
    for (const [task, values] of Object.entries(run.by_task)) {
      const row = add(body, 'tr');
      add(row, 'th', task).scope = 'row';
      for (const cell of cells(values)) add(row, 'td', String(cell));
    }
  }

  /** @param {Prediction} prediction @returns {string[]} */
  function summarize(prediction) {
    if (prediction.photos) {
      return prediction.photos.map(p => 'Photo ' + p.photo_id + ' · ' + (p.subjects.length
        ? p.subjects.map(s => (s.identity || 'Unknown') + ' (' + s.basis.replace(/_/g, ' ') + ')').join(', ')
        : 'no subjects'));
    }
    const lines = (prediction.alternatives ?? []).map(a => 'Photo ' + a.photo_id + ' · ' + a.basis.replace(/_/g, ' ') +
      (a.photo_id === prediction.control_id ? ' · control' : ''));
    if (prediction.unranked_ids?.length) lines.push('Unranked · photos ' + prediction.unranked_ids.join(', '));
    return lines;
  }

  /** @param {HTMLElement} parent @param {Run} run @param {Proposal} proposal */
  function reveal(parent, run, proposal) {
    const row = add(parent, 'div');
    const label = 'blind ' + proposal.action + ' prediction · ' + proposal.photo_count + ' photos';
    if (!proposal.ready) {
      add(row, 'small', 'Saved ' + label + ' · finish individual review to reveal');
      return;
    }
    const button = add(row, 'button', 'Reveal saved ' + label);
    button.type = 'button';
    const status = add(row, 'small');
    status.setAttribute('role', 'status');
    button.addEventListener('click', async () => {
      const api = window.Vireo?.api;
      if (!api) return;
      button.disabled = true;
      try {
        /** @type {{prediction:Prediction}} */
        const result = await api.json('/api/review/imports/proposals', {
          method: 'POST', headers: {'Content-Type': 'application/json'},
          body: JSON.stringify({expected_workspace_id:run.workspace_id, run_key:run.run_key,
            operation:'reveal', token:proposal.token}),
        });
        const lines = add(row, 'ul');
        for (const line of summarize(result.prediction)) add(lines, 'li', line);
        status.textContent = 'Saved prediction revealed. Compare it with your individual judgments.';
      } catch (error) {
        button.disabled = false;
        status.textContent = error instanceof Error ? error.message : 'Refresh to check this proposal.';
      }
    });
  }

  /** @param {HTMLElement} parent @param {Run} run @param {Review} review */
  function controls(parent, run, review) {
    add(parent, 'h3', 'Review settings for this import');
    add(parent, 'p', 'Observe saves predictions for later comparison. Assist shows suggestions for review. Automatic changes require separate validation and your choice for this import.');
    for (const [action, policy] of Object.entries(review.policies)) {
      const row = add(parent, 'div');
      add(row, 'strong', action.charAt(0).toUpperCase() + action.slice(1) + ' · ' +
        (policy.paused ? 'paused after audit' : policy.validated ? 'validated cases only' : 'individual review required'));
      for (const mode of policy.choices) {
        const button = add(row, 'button', mode === 'automatic' ? 'Enable automatic changes for this import' : mode);
        button.type = 'button';
        button.disabled = mode === policy.mode;
        button.setAttribute('aria-pressed', String(button.disabled));
        button.addEventListener('click', async () => {
          const api = window.Vireo?.api;
          if (!api) return;
          button.disabled = true;
          try {
            await api.json('/api/review/imports/proposals', {
              method: 'POST', headers: {'Content-Type': 'application/json'},
              body: JSON.stringify({expected_workspace_id:run.workspace_id, run_key:run.run_key,
                operation:'mode', action, mode, release:policy.release, choice_id:policy.choice_id}),
            });
            location.reload();
          } catch (error) {
            button.disabled = false;
            add(row, 'small', error instanceof Error ? error.message : 'Refresh to check the active policy.');
          }
        });
      }
    }
    const changed = new Set(Object.values(review.changed).flat());
    add(parent, 'h3', 'Verification and follow-up');
    add(parent, 'p', review.proposals.length + ' saved proposals · ' + review.verified_writes + ' verified species additions · ' +
      (review.processing_ms / 1000).toFixed(1) + ' seconds preparing proposals');
    add(parent, 'p', review.audit_count + ' audit inspections · ' + review.outstanding_audits + ' still due · ' + review.audit_failures + ' flagged for review · ' +
      changed.size + ' photos changed since review · ' + review.sidecar_pending + ' pending sidecars · ' + review.unavailable + ' unavailable');
    if (!review.comparable) add(parent, 'strong', 'Exclude this run from savings estimates until review, verification and follow-up are complete.');
    for (const proposal of review.proposals.filter(p => p.blind)) reveal(parent, run, proposal);
    const ids = new Set(review.proposals.flatMap(p => p.ready && p.sample ? Object.values(p.sample).flat() : []));
    if (ids.size) {
      const samples = add(parent, 'details');
      add(samples, 'summary', 'Inspect audit samples · ' + ids.size + ' photos');
      for (const id of ids) {
        add(samples, 'a', 'Photo ' + id).href = '/photos/' + id + '/focus-crop?source=original';
        samples.append(' ');
      }
    }
  }

  /** @param {HTMLElement} parent @param {Run} run @param {boolean} open */
  function renderRun(parent, run, open) {
    const section = add(parent, 'section');
    section.className = 'section';
    const row = add(section, 'div');
    row.className = 'measurements';
    const title = add(row, 'div');
    const n = run.photo_count;
    const all = run.overall;
    add(title, 'strong', run.run_key);
    add(title, 'small', run.started_at.slice(0, 16) + ' UTC · ' + n + ' photos');
    add(title, 'small', run.tasks.join(' + ') + ' · Vireo ' + run.app_version);
    measure(row, 'Completed', all.completed, n, all.completed + ' / ' + n, (n - all.completed) + ' open or unreported');
    measure(row, 'Handled by Vireo', all.vireo_handled, n, all.vireo_percent + '%', all.vireo_handled + ' photos');
    measure(row, 'Agent reviews per 1,000', all.inspected.agent, n, String(all.agent_per_1000), all.inspected.agent + ' photos inspected');
    const links = add(section, 'p');
    for (const task of run.tasks) {
      const query = new URLSearchParams({expected_workspace_id: String(run.workspace_id), run_key: run.run_key, task});
      if (links.firstChild) links.append(' · ');
      add(links, 'a', 'Open ' + task + ' queue →').href = '/import/reviews/queue?' + query;
    }
    const details = add(section, 'details');
    details.open = open;
    add(details, 'summary', 'Decisions and inspections by task');
    const grid = add(details, 'div');
    grid.className = 'breakdown';
    table(grid, 'Progress by task', ['Completed', 'Handled by Vireo', 'Agent reviews per 1,000'], run,
      t => [t.completed + ' / ' + n, t.vireo_percent + '%', t.agent_per_1000]);
    table(grid, 'One outcome per photo', ['Vireo batch', 'Agent', 'Photographer', 'Deferred', 'Unresolved', 'Unknown', 'Pending'], run,
      t => ['approved', 'agent', 'photographer', 'deferred', 'unresolved', 'unknown', 'pending'].map(k => t.outcomes[k] ?? 0));
    table(grid, 'Review effort including repeat visits', ['Agent photos', 'Agent visits', 'Photographer photos', 'Photographer visits', 'Batch approvals', 'Audits'], run,
      t => [t.inspected.agent, t.report_counts.agent, t.inspected.photographer, t.report_counts.photographer, t.batch_approvals, t.audit_inspections]);
    add(details, 'small', 'Import collections ' + run.collection_ids.join(', ') + ' · Revision ' + run.revision);
    if (run.review) controls(details, run, run.review);
    const params = new URLSearchParams({expected_workspace_id: String(run.workspace_id), run_key: run.run_key});
    const link = add(details, 'a', 'Download report (JSON)');
    link.href = '/api/review/imports?' + params;
    link.download = run.run_key + '.json';
  }

  /** @param {HTMLElement} status @param {HTMLElement} parent */
  async function load(status, parent) {
    const api = window.Vireo?.api;
    if (!api) throw new Error('Vireo is unavailable.');
    /** @type {{id:number, name:string}} */
    const workspace = await api.json('/api/workspaces/active?include_folders=0');
    const params = new URLSearchParams({expected_workspace_id: String(workspace.id)});
    const before = new URLSearchParams(location.search).get('before');
    if (before) params.set('before', before);
    /** @type {{runs:Run[], next_before:number|null}} */
    const data = await api.json('/api/review/imports?' + params);
    status.textContent = 'Reported work in ' + workspace.name + '. Compare imports with the same tasks and similar completion. Refresh to see new reports.';
    if (!data.runs.length) {
      const empty = document.getElementById('empty-history');
      if (empty instanceof HTMLTemplateElement) parent.append(empty.content.cloneNode(true));
      return;
    }
    add(parent, 'p', 'Vireo gets credit when every requested task was approved in bulk or applied by policy without individual judgment. Each photo counts once overall. Agent inspections include deferred photos and audits. Missing reports can understate the work.');
    data.runs.forEach((run, index) => renderRun(parent, run, index === 0));
    if (data.next_before) add(parent, 'a', 'Older imports →').href = '?before=' + data.next_before;
  }

  const status = document.getElementById('review-status');
  const parent = document.getElementById('review-history');
  if (status && parent) load(status, parent).catch(error => { status.textContent = error.message; });
})();
