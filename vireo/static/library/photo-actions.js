// The editor works on a single photo or copy. Species choices always
// belong to the underlying photo, independent of the selected version.
import {button, el, input, node, panelSignal, select} from './controls.js';
import {editNavigation, request} from './shared.js';

/** @typedef {Record<string, any>} Data */
/** @typedef {{ids: number[], leaders: number[]}} Order */
/** @typedef {{species: string, revision: string, library: Order, view?: Order, photos: Record<number,{filename:string,render_key:string}>}} Choice */

/**
 * @param {Data} data @param {number[]} ids @param {Set<number>} selected
 * @param {()=>Data} comparison @param {(version:string)=>void} exportPhoto
 */
export function photoHeading(data, ids, selected, comparison, exportPhoto) {
  const header = node('div', '', 'lv-photo-title');
  header.dataset.photoId = data.id;
  header.append(node('h2', data.filename));
  if (data.status === 'missing') return header;
  /** @type {{id:string, kind:string, name:string}[]} */
  const versions = data.versions;
  const version = select('Version', [['', 'Current edit'], ...versions.map(v => [v.id, v.name])]);
  const edit = button('Edit photo', () => {
    const nav = editNavigation();
    nav?.setList(ids.includes(data.id) ? [...new Set(ids)] : [], data.id);
    // Keep the return target local to this history entry. A later visit to
    // the same saved view should not reopen a viewer from another session.
    const back = {
      id:data.id, comparison:comparison(), selected:[...selected], top:el('library').querySelector('main')?.scrollTop,
      sort:input('viewSort').value, group:input('viewGroup').value, stacks:input('viewStacks').checked,
    };
    history.replaceState({...history.state, editorReturn:back}, '');
    const url = new URL('/edit/' + data.id, location.href);
    if (version.value) url.searchParams.set('version', version.value);
    location.assign(url);
  }, 'lv-primary');
  const note = node('small');
  version.addEventListener('change', () => {
    const active = versions.find(v => v.id === version.value);
    edit.disabled = active?.kind === 'snapshot';
    edit.textContent = active?.kind === 'copy' ? 'Edit copy' : 'Edit photo';
    note.textContent = edit.disabled ? 'Snapshots are read-only. Choose Current edit or a copy to edit.' :
      active ? 'Preview and Highlights use the current edit.' : '';
  });
  if (versions.length) header.append(version);
  header.append(edit, button('Export…', () => exportPhoto(version.value)), note);
  return header;
}

/** Who flagged the photo and why, until the flag changes. @param {Data} data */
export function photoFlagNote(data) {
  if (!data.flag_note) return '';
  const {source,reason,at} = data.flag_note;
  return [source,reason,at?.slice(0,10)].filter(Boolean).join(' · ');
}

/** The facts under the viewer's controls, one labeled row each. @param {Data} data */
export function photoFacts(data) {
  const facts = node('dl','','lv-facts');
  /** @param {string} label @param {string} [value] */
  function fact(label, value) {
    if (value) facts.append(node('dt',label), node('dd',value));
  }
  fact('Original', data.status === 'missing' ? 'Offline' : '');
  // Burst frames are a second apart, so keep the seconds the cards leave out.
  fact('Captured', data.timestamp && window.VireoTime.captureDateTime(data.timestamp, true));
  fact('Camera', data.camera_model);
  fact('Lens', data.lens);
  fact('Folder', data.path);
  fact('Tags', data.tags.map(/** @param {Data} tag */ tag => tag.name).join(', ') || 'None');
  return facts;
}

/** @param {Order} order @param {number} index */
function rankText(order, index) {
  const id = order.ids[index];
  if (id === undefined) return order.ids.length ? 'Not highlighted' : 'No highlights yet';
  const rank = 'Highlight ' + (index + 1) + ' of ' + order.ids.length;
  if (order.leaders.length > 1 && order.leaders.includes(id)) return rank + ' · Tied for best';
  return index ? rank : rank + ' · Best';
}

/**
 * @param {Choice} entry @param {Order} order @param {number} current
 * @param {(id:number)=>string} media @param {(id:number)=>unknown} open
 */
function highlightStrip(entry, order, current, media, open) {
  const strip = node('div', '', 'lv-highlight-strip');
  const visible = new Set(entry.view?.ids || order.ids);
  order.ids.forEach((id, index) => {
    const photo = entry.photos[id];
    if (!photo) return;
    const item = button('', () => open(id));
    const image = node('img');
    image.alt = '';
    image.dataset.thumbnailSrc = media(id) + '?v=' + encodeURIComponent(photo.render_key);
    item.append(image, node('span', (index + 1) + ' · ' + photo.filename));
    item.title = photo.filename;
    if (id === current) item.setAttribute('aria-current', 'true');
    if (!visible.has(id)) {
      item.disabled = true;
      item.append(node('small', 'Outside this view'));
    }
    strip.append(item);
  });
  return strip;
}

/**
 * @param {Data} data @param {Data} scope @param {()=>void} changed
 * @param {(id:number)=>string} media
 * @param {(id:number, focus:Data)=>unknown} open @param {Data} focus
 */
export function highlightControls(data, scope, changed, media, open, focus) {
  const panel = node('div', '', 'lv-highlights');
  /** @type {Choice[]} */
  const choices = data.highlights;
  if (!choices.length) return {panel, comparison:() => ({})};
  const signal = panelSignal();
  const species = select('Species', choices.map(c => [c.species, c.species]));
  const range = select('Compare highlights in', [['view', 'This view'], ['library', 'All photos']]);
  const status = node('span');
  status.setAttribute('role', 'status');
  const actions = node('div', '', 'lv-tools');
  const hint = node('small');
  const list = node('details');
  panel.append(choices.length === 1 ? node('strong', species.value) : species,
    choices[0]?.view ? range : node('span', 'All photos'), status, actions, hint, list);
  if (!choices[0]?.view || focus.range === 'library') range.value = 'library';
  const tag = data.tags.find(/** @param {Data} tag */ tag => tag.identity === focus.identity);
  const preferred = choices.find(c => c.species === (focus.species || tag?.name));
  if (preferred) species.value = preferred.species;
  list.open = Boolean(focus.expanded);
  const comparison = () => ({species:species.value, range:range.value, expanded:list.open});
  species.addEventListener('change', draw);
  range.addEventListener('change', draw);

  function draw() {
    const entry = choices[species.selectedIndex];
    if (!entry) return;
    const order = range.value === 'view' && entry.view ? entry.view : entry.library;
    const index = order.ids.indexOf(data.id);
    status.textContent = rankText(order, index);
    const outside = entry.library.ids.length - order.ids.length;
    hint.hidden = !outside;
    hint.textContent = outside ? 'Choose All photos to compare with ' + outside +
      (outside === 1 ? ' more highlight.' : ' more highlights.') : '';
    actions.replaceChildren();
    list.hidden = !order.ids.length;
    list.replaceChildren(node('summary', 'View highlights (' + order.ids.length + ')'),
      highlightStrip(entry, order, data.id, media,
        id => open(id, comparison())));
    /** @param {string} label @param {string} action @param {boolean} [disabled] */
    function add(label, action, disabled=false) {
      const control = button(label, async () => {
        if (!entry || signal.aborted || panel.inert) return;
        panel.inert = true;
        el('dialogError').replaceChildren();
        const slot = species.selectedIndex;
        try {
          const updated = await request('library/species-highlights', {
            ...scope, photo_id:data.id, species:entry.species, target:range.value,
            action, revision_seen:entry.revision,
          });
          changed();
          if (signal.aborted) return;
          choices[slot] = updated;
          draw();
          if (action === 'remove') status.textContent = 'Removed from Highlights';
        } finally {
          panel.inert = false;
        }
      }, action === 'best' ? 'lv-primary' : '');
      control.disabled = disabled;
      actions.append(control);
    }
    if (index !== 0 || order.leaders.length > 1) add('Make best', 'best');
    if (index < 0) add('Add to Highlights', 'add');
    else {
      if (order.ids.length > 1) {
        add('Move up', 'up', index === 0);
        add('Move down', 'down', index === order.ids.length - 1);
      }
      add(entry.view ? 'Remove in all views' : 'Remove from Highlights', 'remove');
    }
  }
  draw();
  return {panel, comparison};
}
