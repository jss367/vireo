// Render only the current page of files. All catalog strings are plain text.
import { escapeHtml as esc } from './shared.js';

/** @type {Record<string, string>} */
const labels = {
  ready: 'Ready to move', unchanged: 'Already in place', identical: 'Identical original',
  conflict: 'Conflict', date: 'Check date', location: 'Check location', missing: 'Missing file',
  review: 'Needs review', moved: 'Moved',
};

/** @param {string} id */
export function el(id) {
  const item = document.getElementById('archive' + id);
  if (!item) throw Error('Missing archive control ' + id);
  return item;
}

/** @param {string} id */
export function select(id) { return /** @type {HTMLSelectElement} */ (el(id)); }
/** @param {string} id */
export function input(id) { return /** @type {HTMLInputElement} */ (el(id)); }

/** @param {number} n */
export function quantity(n) { return n.toLocaleString(); }

/** @param {number} n */
function bytes(n) {
  const level = Math.min(4, Math.max(0, Math.floor(Math.log(Math.max(1, n)) / Math.log(1024))));
  return (n / 1024 ** level).toLocaleString(undefined, {maximumFractionDigits: 1}) +
    ' ' + ['B', 'KiB', 'MiB', 'GiB', 'TiB'][level];
}

/** @param {ArchivePlan} p */
export function planLabel(p) {
  const action = p.options.action === 'reverse' ? 'Reverse' : p.options.template;
  return new Date(1000 * p.created).toLocaleString() + ' · ' + action + ' · ' + p.state;
}

/** @param {ArchivePlan} p */
export function scopeName(p) {
  const names = /** @type {Record<string,string>} */ ({
    catalog: 'Entire catalog across all workspaces', workspace: 'Current workspace',
    collection: 'Collection', selection: 'Photo selection', folders: 'Selected folders',
  });
  return names[p.options.scope] || p.options.scope;
}

/** @param {ArchivePlan} p */
function counts(p) {
  const c = {...p.summary.counts};
  c.ready = (c.ready || 0) - p.moved;
  c.moved = p.moved;
  return c;
}

/** @param {ArchivePlan} p */
function statLine(p) {
  const {total} = p.summary;
  const c = counts(p);
  const review = total - (c.ready || 0) - (c.unchanged || 0) - p.moved;
  const stats = [
    ['Examined', total, ''], ['Already in place', c.unchanged || 0, ''],
    [p.state === 'review' ? 'Ready to move' : 'Pending', c.ready || 0, 'archive-ready'],
    ['Needs review', review, review ? 'archive-warning' : ''],
  ];
  if (p.moved) stats.push(['Moved', p.moved, 'archive-ready']);
  return '<div class="archive-stats">' + stats.map(([label, n, cls]) =>
    '<div class="archive-stat"><strong class="' + cls + '">' + quantity(Number(n)) +
    '</strong>' + label + '</div>').join('') + '</div>';
}

/** @param {ArchivePlan} p */
function tree(p) {
  /** @type {ArchiveBranch} */
  const root = {children: new Map(), count: 0, path: ''};
  const dirs = Object.entries(p.summary.folders);
  for (const [path, groups] of dirs) {
    let node = root;
    const n = Object.values(groups).reduce((a, b) => a + b, 0);
    for (const part of path.split(/[\\/]/).filter(Boolean)) {
      let child = node.children.get(part);
      if (!child) {
        child = {children: new Map(), count: 0, path: ''};
        node.children.set(part, child);
      }
      child.count += n;
      node = child;
    }
    node.path = path;
  }
  return '<details><summary>Destination folders (' + quantity(dirs.length) +
    ')</summary>' + branch(root) + '</details>';
}

/** @param {ArchiveBranch} node @returns {string} */
function branch(node) {
  return Array.from(node.children, ([name, child]) => {
    const title = esc(name) + ' · ' + quantity(child.count);
    const link = child.path ? '<button class="archive-folder" data-path="' +
      encodeURIComponent(child.path) + '">' + (child.children.size ? 'Show files here' : title) + '</button>' : '';
    if (!child.children.size) return link + '<br>';
    return '<details' + (node.children.size === 1 ? ' open' : '') +
      '><summary>' + title + '</summary>' + link + branch(child) + '</details>';
  }).join('');
}

/** @param {ArchivePlan} p */
export function summary(p) {
  const s = p.summary;
  const reverse = p.options.action === 'reverse';
  const affected = s.affected.map(w => esc(w.name) + ' (' + quantity(w.photo_count) + ')');
  const space = reverse ? '' : ' · ' + bytes(s.free) + ' free at destination when analyzed';
  const title = reverse ? 'Return files to their original paths' : esc(p.options.template);
  el('Summary').innerHTML = '<h3>' + title + '</h3><p class="desc">' +
    esc(scopeName(p)) + ' · ' + esc(planLabel(p)) + '</p>' +
    (reverse ? '' : '<p>' + esc(p.options.destination) + '</p>') + statLine(p) +
    '<p>Planned transfer including companions · ' + bytes(s.bytes) + space + '</p>' +
    '<p>Other workspaces with these photos · ' + (affected.join(', ') || 'None') + '</p>' +
    (p.state === 'interrupted' ? '<p class="archive-warning">Move interrupted. Copies may remain at either path. Check Jobs before continuing.</p>' : '') +
    tree(p) + '<div id="archiveComparison"></div>';
  const filter = select('Filter');
  filter.replaceChildren(new Option('All photos', ''));
  for (const [key, n] of Object.entries(counts(p))) {
    if (n) filter.add(new Option((labels[key] || key) + ' (' + quantity(n) + ')', key));
  }
  if ((counts(p).ready || 0) > 0) filter.value = 'ready';
}

/** @param {ArchivePlan[]} plans @param {ArchivePlan} current @param {(id: string) => void} change */
export function compare(plans, current, change) {
  const box = el('Comparison');
  const alternatives = plans.filter(p => p.id !== current.id);
  if (!alternatives.length) return;
  const picker = document.createElement('select');
  picker.className = 'move-control';
  picker.setAttribute('aria-label', 'Compare with a saved plan');
  picker.add(new Option('Compare with another saved plan…', ''));
  for (const p of alternatives) picker.add(new Option(planLabel(p), p.id));
  const other = document.createElement('div');
  picker.addEventListener('change', () => {
    const p = alternatives.find(a => a.id === picker.value);
    change(picker.value);
    other.innerHTML = p ? '<p>' + esc(scopeName(p)) + ' · ' + esc(p.options.destination) +
      ' · ' + bytes(p.summary.bytes) + ' planned</p>' + statLine(p) : '';
  });
  box.replaceChildren(picker, other);
}

/** @param {ArchiveRow} row @param {Set<number> | null} excluded */
function fileRow(row, excluded) {
  const alt = row.alternative;
  const comparison = alt === undefined ? '' : '<small class="archive-alternative">Other plan · ' +
    (alt ? esc(labels[alt.status] || alt.status) + (alt.target ? ' → <code>' + esc(alt.target) + '</code>' : '') :
      'Photo outside this plan') + '</small>';
  const skip = row.status === 'ready' && excluded ?
    '<label class="archive-skip"><input type="checkbox" data-skip="' + row.id + '"' +
      (excluded.has(row.id) ? ' checked' : '') + '> Exclude</label>' : '';
  const style = row.status === 'ready' || row.status === 'moved' ? 'archive-ready' :
    row.status === 'unchanged' ? '' : 'archive-warning';
  const details = row.files.length > 1 ? '<details><summary>' +
    (row.files.length - 1) + ' companion or developed files</summary>' +
    row.files.slice(1).map(f => '<div><code>' + esc(f.source) + ' → ' +
      esc(f.target || 'Unresolved') + '</code></div>').join('') + '</details>' : '';
  return '<div class="archive-item"><div><code>' + esc(row.source) + '</code>' +
    (row.target && row.target !== row.source ? '<div>→ <code>' + esc(row.target) + '</code></div>' : '') +
    comparison + '</div><div class="' + style + '">' + esc(labels[row.status] || row.status) +
    '<small>' + esc(row.status === 'moved' ? 'Verified and cataloged' : row.detail) +
    '</small>' + skip + '</div>' + details + '</div>';
}

/** @param {ArchivePage} data @param {number} page @param {string} directory @param {Set<number>} excluded */
export function showRows(data, page, directory, excluded) {
  const start = (page - 1) * 50;
  el('Rows').innerHTML = data.rows.map(r => fileRow(r, data.plan.state === 'review' ? excluded : null)).join('') || '<p>No matching photos.</p>';
  el('Directory').innerHTML = directory ? esc(directory) +
    ' <button class="archive-folder" data-path="">Clear folder</button>' : '';
  el('Range').textContent = data.total ? quantity(start + 1) + '–' +
    quantity(start + data.rows.length) + ' of ' + quantity(data.total) : '0 photos';
  input('Prev').disabled = page === 1;
  input('Next').disabled = start + data.rows.length >= data.total;
}
