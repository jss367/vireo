import {button, el, node} from './controls.js';
import {request} from './shared.js';

/** @typedef {Record<string, any>} Data */
const descriptions = new Map(Object.entries({
  pending:'Checking photos…', empty:'No photos', library:'All photos', dates:'Dates',
  places:'Places', live:'Live view', linked:'Original membership', snapshot:'Snapshot'
}));

/** @param {Data} catalog @param {(entry: Data) => void} open */
export function previousViews(catalog, open) {
  const box = el('previousViews');
  box.replaceChildren();
  el('previousTools').hidden = !(catalog.previous.length || catalog.workspaces.length > 1);
  for (const entry of catalog.previous) {
    const workspace = catalog.workspaces.find(/** @param {Data} w */ w => w.id === entry.id);
    if (!workspace) continue;
    const saved = catalog.saved.find(/** @param {Data} row */ row => row.id === entry.view_id);
    const line = node('div','','lv-row');
    const target = button(workspace.name, () => open(entry), 'lv-grow');
    target.disabled = !entry.view && (!saved || saved.deleted);
    const label = saved?.deleted ? 'In Deleted' : descriptions.get(entry.outcome);
    target.append(node('small', [label, saved && saved.name !== workspace.name ? saved.name : ''].filter(Boolean).join(' · ')));
    line.append(target);
    box.append(line);
  }
}

/** Handle one selection at a time after the grid is usable. Each commit
 * survives a closed tab. A competing import can invalidate a read snapshot.
 * @param {Data} catalog @param {() => Promise<void>} refresh */
export async function bringAcross(catalog, refresh) {
  const notice = el('transitionNotice');
  const count = catalog.previous.filter(/** @param {Data} row */ row => row.outcome === 'pending').length;
  if (!count) return;
  notice.hidden = false;
  try {
    for (let step = 0; step < count; step++) {
      notice.textContent = 'Checking earlier photo sets · ' + (step + 1) + ' of ' + count;
      const data = await request('library/transition', {catalog:catalog.catalog});
      if (!data.more) break;
    }
    await refresh();
    notice.replaceChildren(button('See where your photo sets went', () => {
      const tools = /** @type {HTMLDetailsElement} */ (el('previousTools'));
      tools.open = true;
      tools.scrollIntoView({block:'nearest'});
      tools.querySelector('summary')?.focus();
      notice.hidden = true;
    }));
  } catch (error) {
    notice.replaceChildren(node('p','Some photo sets still need checking. Your originals are unchanged.'),
      node('small',String(error)),button('Resume', () => bringAcross(catalog, refresh)));
  }
}
