// Best Batch is advisory. Inspecting a score selects a frame in the current
// layout without changing its decision or reordering the comparison grid.
/**
 * @typedef {object} RankedFrame
 * @property {number} id
 * @property {number|null} rank
 * @property {string} filename
 * @property {string[]} [reasons]
 * @property {number|null} [focus]
 * @property {string} [focus_basis]
 * @property {{measurement_name?:string, measurement:number, cohort_size:number}|null} [focus_evidence]
 */

/** @param {RankedFrame} card */
function focusDescription(card) {
  const basis = card.focus_basis === 'eye' ? 'eye' : card.focus_basis === 'detail' ? 'detail' : 'subject';
  const parts = [];
  if (card.focus != null) parts.push('Relative ' + basis + ' focus ' + Math.round(card.focus * 100) + '/100');
  const raw = card.focus_evidence;
  if (raw) parts.push((raw.measurement_name || 'Tenengrad') + ' ' + raw.measurement.toFixed(2)
    + ' across ' + raw.cohort_size + ' comparable frames');
  return parts.concat(card.reasons || []).join(' · ') || 'No focus evidence';
}

/** @param {RankedFrame} card @param {(id:number) => void} inspect */
function rankingRow(card, inspect) {
  const row = document.createElement('button');
  row.type = 'button';
  row.value = String(card.id);
  const label = document.createElement('strong');
  label.textContent = (card.rank == null ? 'Unranked' : '#' + card.rank) + '  ' + card.filename;
  const detail = document.createElement('span');
  detail.textContent = focusDescription(card);
  row.append(label, detail);
  row.addEventListener('click', () => inspect(card.id));
  return row;
}

/** @param {number[]} ids @param {AbortSignal} signal */
async function fetchRanks(ids, signal) {
  const response = await fetch('/api/photos/best-batch', {
    method: 'POST', headers: {'Content-Type': 'application/json'},
    body: JSON.stringify({photo_ids: ids}), signal,
  });
  const result = await response.json();
  if (!response.ok) throw new Error(result.error || 'Could not rank these frames.');
  /** @type {RankedFrame[]} */
  const cards = result.cards || [];
  const available = new Set(ids);
  if (!cards.length || !cards.every(card => available.delete(card.id))) {
    throw new Error('No matching rankings for this selection.');
  }
  const message = result.keep_review_message || 'Relative scores only. Inspect focus before choosing a keeper.';
  return {cards, message};
}

/** @param {() => number[]} currentIds @param {(id:number) => void} inspect */
export function bindRanking(currentIds, inspect) {
  const toggle = /** @type {HTMLButtonElement} */ (document.getElementById('grmRank'));
  const panel = /** @type {HTMLElement} */ (document.getElementById('grmRanking'));
  const status = /** @type {HTMLElement} */ (document.getElementById('grmRankStatus'));
  const list = /** @type {HTMLElement} */ (document.getElementById('grmRankRows'));
  const subjects = /** @type {HTMLAnchorElement} */ (document.getElementById('grmRankSubjects'));
  let selection = '';
  /** @type {AbortController | null} */
  let request = null;

  /** @type {number | null} */
  let current = null;

  function highlight() {
    for (const row of list.querySelectorAll('button')) {
      row.setAttribute('aria-current', String(Number(row.value) === current));
    }
  }

  function close() {
    request?.abort();
    request = null;
    panel.hidden = true;
    toggle.setAttribute('aria-expanded', 'false');
    list.replaceChildren();
  }

  toggle.addEventListener('click', async () => {
    if (!panel.hidden) return close();
    const ids = currentIds();
    if (ids.length < 2) return;
    selection = ids.join(',');
    request = new AbortController();
    const {signal} = request;
    panel.hidden = false;
    toggle.setAttribute('aria-expanded', 'true');
    // A separate tab keeps this burst and its pending decisions intact.
    subjects.href = '/best-batch?photo_id=' + ids[0] + '#photos=' + selection;
    status.textContent = 'Ranking ' + ids.length + ' frames…';
    try {
      const {cards, message} = await fetchRanks(ids, signal);
      if (signal.aborted) return;
      status.textContent = cards.length + ' of ' + ids.length + ' frames · ' + message;
      list.replaceChildren(...cards.map(card => rankingRow(card, inspect)));
      highlight();
      panel.scrollTop = 0;
    } catch (error) {
      if (!signal.aborted) status.textContent = error instanceof Error ? error.message : 'Ranking unavailable.';
    }
  });

  return {
    close,
    /** @param {number[]} ids @param {boolean} busy @param {number|null} active */
    sync(ids, busy, active) {
      if (active !== current) {
        current = active;
        if (!panel.hidden) highlight();
      }
      toggle.disabled = ids.length < 2 || busy;
      if (!panel.hidden && ids.join(',') !== selection) close();
    },
  };
}
