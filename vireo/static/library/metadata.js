// Keep network drives asleep until someone asks for the sidecar. The summary
// is from the same Library snapshot as the selected photo's tags.
import {button, entry, node, modal, panel, panelSignal} from './controls.js';
import {request} from './shared.js';
import {histogram} from './viewer.js';
import {coordinates, positionCaption} from './map-layers.js';

/** @typedef {Record<string,any>} Data */

/** @param {Data} photo */
function facts(photo) {
  const list = node('dl','','li-facts');
  /** @param {string} label @param {unknown} value */
  function add(label, value) {
    if (value != null && value !== '' && value !== false) list.append(node('dt',label),node('dd',String(value)));
  }
  add('Camera',photo.camera_model || photo.camera_make);
  add('Lens',photo.lens);
  const shutter = Number(photo.shutter_speed);
  const exposure = [photo.focal_length && photo.focal_length + ' mm', photo.aperture && 'ƒ/' + photo.aperture,
    shutter > 0 && (shutter < 0.3 ? '1/' + Math.round(1/shutter) : shutter) + ' s',
    photo.iso && 'ISO ' + photo.iso];
  add('Exposure',exposure.filter(Boolean).join(' · '));
  add('Dimensions',photo.width && photo.height && photo.width + ' × ' + photo.height);
  add('Size',photo.file_size && window.formatBytes(photo.file_size));
  add('Folder',photo.path);
  add('Paired file',photo.companion_path);
  add('Quality',photo.quality_score?.toFixed(2));
  add('Sharpness',photo.sharpness?.toFixed(2));
  return list;
}

/** @param {Data} data */
function sidecar(data) {
  const section = node('div','','li-sidecar');
  section.append(node('strong','XMP sidecar'));
  if (!data.xmp_exists) {
    section.append(node('small',data.xmp_exists === false ? 'No sidecar found.' : 'Unavailable while offline.'));
    return section;
  }
  section.append(node('small',data.xmp_path));
  const inCatalog = new Map(data.tags.map(/** @param {Data} tag */ tag => [tag.name.toLowerCase(),tag.name]));
  for (const name of data.xmp_keywords) {
    const match = inCatalog.delete(name.toLowerCase());
    section.append(node('small',name + (match ? ' · In both' : ' · Sidecar only')));
  }
  for (const name of inCatalog.values()) section.append(node('small',name + ' · Catalog only'));
  if (!data.xmp_keywords.length) section.append(node('small','No keywords in the sidecar.'));
  return section;
}

/** @param {Data[]} rows */
function timeHistory(rows) {
  if (!rows.length) return document.createDocumentFragment();
  const section = node('div','','li-sidecar');
  section.append(node('strong','Capture time history'));
  for (const row of rows) {
    const oldTime = row.before_time.replace('T',' ') + ' ' + (row.before_offset || '(no offset)');
    const newTime = row.after_time.replace('T',' ') + ' ' + (row.after_offset || '(no offset)');
    section.append(node('small',row.filename + ' · ' + new Date(row.changed_at).toLocaleString()),
      node('small',oldTime + ' → ' + newTime));
  }
  return section;
}

/** @param {Data} groups */
function searchGroups(groups) {
  const parent = node('div','','li-embedded');
  const filter = entry('Search metadata');
  filter.type = 'search';
  const matches = node('div');
  const sections = Object.keys(groups).filter(key => groups[key] && typeof groups[key] === 'object')
    .sort((a,b) => Number(b === 'EXIF') - Number(a === 'EXIF') || a.localeCompare(b));
  function render() {
    const query = filter.value.trim().toLowerCase();
    const terms = query.split(/\s+/);
    matches.replaceChildren();
    for (const group of sections) {
      const list = node('dl','','li-facts');
      for (const [tag, raw] of Object.entries(groups[group])) {
        const value = typeof raw === 'object' ? JSON.stringify(raw) : String(raw);
        const row = (group + ' ' + tag + ' ' + value).toLowerCase();
        if (terms.every(term => row.includes(term))) {
          list.append(node('dt',tag),node('dd',value));
        }
      }
      if (!list.childElementCount) continue;
      const detail = node('details');
      detail.open = !!query || group === 'EXIF';
      detail.append(node('summary',group + ' · ' + list.childElementCount/2),list);
      matches.append(detail);
    }
    if (!matches.childElementCount) matches.append(node('small',query ? 'No matching metadata.' : 'No embedded metadata recorded.'));
  }
  filter.addEventListener('input',render);
  if (sections.length) parent.append(filter);
  parent.append(matches);
  render();
  return parent;
}

/** @param {Data} photo @param {Data} scope @param {AbortSignal} signal */
export function embedded(photo,scope,signal) {
  const section = node('details');
  const content = node('div');
  let loaded = false;
  async function read() {
    if (loaded || !section.open || signal.aborted) return;
    loaded = true;
    content.textContent = 'Reading metadata…';
    try {
      const response = await request('library/inspector',{...scope,metadata_id:photo.id},signal);
      if (!signal.aborted) content.replaceChildren(
        timeHistory(response.capture_time_history || []),searchGroups(response.groups),sidecar(response));
    } catch (error) {
      if (signal.aborted) return;
      loaded = false;
      content.replaceChildren(node('p',error instanceof Error ? error.message : 'Could not read metadata.'),button('Retry',read));
    }
  }
  section.append(node('summary','Metadata and XMP'),content);
  section.addEventListener('toggle',read,{signal});
  return section;
}

/** @param {Data} photo @param {Data} scope @param {AbortSignal} signal @param {boolean} [expanded] */
export function fileDetails(photo,scope,signal,expanded = false) {
  const result = node('div','','li-file');
  const stage = node('div');
  const plot = histogram(stage,signal);
  const image = node('img');
  image.alt = 'Preview of ' + photo.filename;
  image.addEventListener('error',()=>{ image.hidden = true; });
  image.addEventListener('load',()=>{ image.hidden = false; });
  stage.className = 'li-preview';
  stage.append(image);
  const src = document.querySelector('[data-photo="' + photo.id + '"] img')?.getAttribute('data-thumbnail-src');
  image.src = src || '/api/library/media/' + scope.view.catalog + '/' + photo.id + '/thumbnail?v=' + encodeURIComponent(photo.render_key || '');
  if (!expanded && window.vireoPhotoIsRawJpegPair(photo) && photo.status !== 'missing') {
    window.vireoRememberPhotoPair(photo);
    image.id = 'detailImg';
    image.dataset.photoId = String(photo.id);
    image.src = window.vireoThumbnailUrl(photo);
    const toggle = button('',()=>window.vireoTogglePairSource(photo.id));
    toggle.id = 'detailSourceControl';
    stage.append(toggle);
    queueMicrotask(()=>{ if (!signal.aborted) window.vireoUpdatePairSourceControls(photo.id); });
  }
  signal.addEventListener('abort',() => image.removeAttribute('src'),{once:true});
  result.append(stage);
  const info = embedded(photo,scope,signal);
  info.open = expanded;
  result.append(node('h3','File information'),facts(photo),plot,info);
  return result;
}

/** @param {Data} scope @param {number[]} ids @param {number} [index] */
export async function showDetails(scope,ids,index=0) {
  const id = ids[index];
  if (!id) return;
  panel('Photo details');
  const signal = panelSignal();
  const data = await request('library/inspector',{...scope,selection:[id]},signal);
  if (signal.aborted) return;
  const photo = data.photo;
  if (ids.length > 1) {
    const nav = node('div','','lv-tools');
    const previous = button('Previous',()=>showDetails(scope,ids,index-1));
    previous.disabled = !index;
    const next = button('Next',()=>showDetails(scope,ids,index+1));
    next.disabled = index === ids.length-1;
    nav.append(previous,node('span',(index+1) + ' of ' + ids.length),next);
    modal.append(nav);
  }
  modal.append(node('strong',photo.filename));
  if (photo.timestamp) modal.append(node('p',window.VireoTime.captureDateTime(photo.timestamp)));
  if (data.keywords.length) modal.append(node('p',data.keywords.map(/** @param {Data} tag */ tag=>tag.name).join(' · ')));
  const point = data.gps;
  modal.append(node('p', point ? [positionCaption(point),coordinates(point),
    point.accuracy_m ? 'Accuracy radius ' + point.accuracy_m + ' m' : 'Accuracy unknown'].join(' · ') :
    'No coordinates on this photo.'),fileDetails(photo,scope,signal,true));
}
