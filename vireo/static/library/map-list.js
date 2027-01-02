// Page the list separately from the map. Never request 5,000 thumbnails to draw a map.
import {button, node} from './controls.js';
import {coordinates, positionCaption} from './map-layers.js';

const palette = ['#06786c','#cd375f','#3b67d3','#da7716','#9a48b8','#639522','#a33929','#0a99bc'];
const other = '#777c8a';
const unknown = '#647c90';

/** @param {string} color */
export function dot(color) {
  const mark = node('span','','lv-map-dot');
  mark.style.backgroundColor = color;
  return mark;
}

/** @param {LibraryMapPhoto[]} photos */
export function speciesLegend(photos) {
  const legend = node('details','','lv-map-legend');
  const entries = node('div');
  const counts = new Map();
  const labels = new Map();
  let unidentified = 0;
  for (const photo of photos) {
    const species = photo.species[0];
    if (species) {
      counts.set(species, (counts.get(species) || 0) + 1);
      labels.set(species, photo.species_labels?.[0] || species);
    } else unidentified++;
  }
  const sorted = [...counts].sort(([a,n],[b,m]) => m-n || a.localeCompare(b));
  const colors = new Map();
  /** @param {string} name @param {number} count @param {string} color */
  function add(name, count, color) {
    const item = node('span');
    item.append(dot(color),name,node('small',count.toLocaleString()));
    entries.append(item);
  }
  for (const [i,[name,count]] of sorted.slice(0, palette.length).entries()) {
    const color = palette[i] || other;
    colors.set(name,color);
    add(labels.get(name),count,color);
  }
  const remaining = sorted.slice(palette.length).reduce((sum,[,count]) => sum + count,0);
  if (remaining) add('Other species',remaining,other);
  if (unidentified) add('No confirmed species',unidentified,unknown);
  legend.open = true;
  legend.append(node('summary','Species colors'), entries);
  legend.title = 'One color per mapped photo, using its first confirmed species.';
  /** @param {LibraryMapPhoto} p */
  function color(p) {
    return p.species[0] ? colors.get(p.species[0]) || other : unknown;
  }
  return {legend,color};
}

/** @param {LibraryMapPhoto} photo @param {LibraryMapMedia} media */
export function thumbnail(photo, media) {
  const image = node('img');
  image.alt = '';
  image.loading = 'lazy';
  image.decoding = 'async';
  image.addEventListener('error', () => { image.style.visibility = 'hidden'; },{once:true});
  image.src = media(photo.id);
  return image;
}

/** @param {LibraryMapPhoto} point @param {LibraryMapMedia} media @param {LibraryMapDetail} detail */
export function popup(point, media, detail) {
  const body = node('div','','lv-map-popup');
  body.append(thumbnail(point,media),node('strong', point.filename));
  if (point.species.length) body.append(node('span',(point.species_labels || point.species).join(', ')));
  const accuracy = point.accuracy_m ? ' · ±' + point.accuracy_m.toLocaleString() + ' m' : '';
  body.append(node('small',positionCaption(point) + accuracy),node('small',coordinates(point)),
    button('Open photo',()=>detail(point.id),'lv-primary'));
  return body;
}

const pageSize = 50;
/**
 * @param {LibraryMapPhoto[]} points @param {LibraryMapMedia} media
 * @param {(photo:LibraryMapPhoto)=>string} color @param {LibraryMapDetail} detail
 * @param {(p:LibraryMapPhoto)=>void} reveal
 */
export function photoList(points, media, color, detail, reveal) {
  const panel = node('section','','lv-map-list');
  panel.setAttribute('aria-label','Photos with coordinates');
  const bar = node('div','','lv-map-pages');
  const range = node('strong');
  range.setAttribute('aria-live','polite');
  const previous = button('Previous', () => draw(start-pageSize));
  const next = button('Next', () => draw(start+pageSize));
  const all = button('Show all', () => show());
  bar.append(range,previous,next,all);
  const list = node('div','','lv-map-rows');
  panel.append(bar,list);
  let visible = points;
  let start = 0;
  let active = -1;
  /** @param {LibraryMapPhoto} p */
  function row(p) {
    const item = node('div','','lv-map-row');
    item.dataset.id = String(p.id);
    item.classList.toggle('active',p.id === active);
    const locate = button('', () => { highlight(p); reveal(p); }, 'lv-map-locate');
    locate.setAttribute('aria-label','Locate ' + p.filename);
    const info = node('span');
    const species = node('span','','lv-map-species');
    species.append(dot(color(p)),(p.species_labels || p.species).join(', ') || 'No confirmed species');
    const date = p.timestamp ? window.VireoTime.captureDateTime(p.timestamp) : '';
    const caption = [p.filename,date,p.rating ? p.rating + ' ★' : ''].filter(Boolean).join(' · ');
    info.append(species,node('strong',p.filename));
    if (date) info.append(node('small',date));
    info.append(node('small',positionCaption(p)));
    locate.title = [caption, positionCaption(p), coordinates(p)].join('\n');
    locate.append(thumbnail(p,media),info);
    const open = button('Open', () => detail(p.id));
    open.setAttribute('aria-label','Open photo ' + p.filename);
    item.append(locate,open);
    return item;
  }
  /** @param {number} offset */
  function draw(offset) {
    start = offset;
    const end = Math.min(start+pageSize,visible.length);
    all.hidden = visible === points;
    const prefix = all.hidden ? '' : 'Cluster · ';
    range.textContent = prefix + (start+1) + '–' + end + ' of ' + visible.length.toLocaleString();
    previous.hidden = next.hidden = visible.length <= pageSize;
    previous.disabled = !start;
    next.disabled = end === visible.length;
    list.replaceChildren(...visible.slice(start,end).map(row));
    list.scrollTop = 0;
  }
  /** @param {LibraryMapPhoto[]} [subset] */
  function show(subset = points) {
    visible = subset;
    active = -1;
    draw(0);
  }
  /** @param {LibraryMapPhoto} point */
  function highlight(point) {
    if (!visible.includes(point)) show();
    const page = Math.floor(visible.indexOf(point)/pageSize) * pageSize;
    active = point.id;
    if (page !== start) draw(page);
    list.querySelector('.active')?.classList.remove('active');
    const item = /** @type {HTMLElement} */ (list.querySelector('[data-id="' + active + '"]'));
    item.classList.add('active');
    if (item.offsetTop < list.scrollTop || item.offsetTop + item.offsetHeight > list.scrollTop + list.clientHeight) {
      list.scrollTop = item.offsetTop - Math.max(0, (list.clientHeight-item.offsetHeight)/2);
    }
  }
  draw(0);
  return {panel,highlight,show};
}
