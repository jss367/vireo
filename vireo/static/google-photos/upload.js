// Shared by Browse, Library and the photo editor. Only the final confirmation
// starts a remote job. A preset's local folder never becomes an upload source.
/** @typedef {Record<string,any>} Data */

/** @template {keyof HTMLElementTagNameMap} T @param {T} tag @param {string} [text] */
function node(tag, text = '') {
  const element = document.createElement(tag);
  element.textContent = text;
  return element;
}

/** @param {string} path @param {Data} [body] @returns {Promise<Data>} */
async function request(path, body) {
  const response = await fetch('/api/' + path, body ? {
    method:'POST', headers:{'Content-Type':'application/json'}, body:JSON.stringify(body),
  } : {});
  const data = await response.json();
  if (!response.ok) throw new Error(data.error || 'Request failed');
  return data;
}

/** @param {Data} plan */
function fileSummary(plan) {
  const details = node('details');
  details.append(node('summary','Review filenames'));
  for (const [state, label] of Object.entries({new:'New', changed:'Changed', uncertain:'Unconfirmed', sent:'Already sent', removed:'Previously uploaded, now missing'})) {
    const names = plan.filenames[state];
    if (!names?.length) continue;
    const remaining = plan[state] - names.length;
    details.append(node('strong',label),node('p', names.join(' · ') + (remaining ? ' · ' + remaining + ' more' : '')));
  }
  return details;
}

/** @param {Data} plan @param {boolean} includeChanged @param {boolean} [retry] @param {boolean} [restore] */
export function uploadCount(plan, includeChanged, retry = false, restore = false) {
  return plan.new + (includeChanged ? plan.changed : 0) + (retry ? plan.uncertain : 0) + (restore ? plan.removed : 0);
}

/** @param {HTMLDialogElement} dialog @param {Data} body @param {Data} plan @param {string[]} albums
 * @param {() => void} finished */
function review(dialog, body, plan, albums, finished) {
  const title = node('h2','Send to Google Photos');
  const destination = plan.album ? (albums.includes(plan.album) ? 'Album · ' : 'New album · ') + plan.album : 'Library only';
  const changed = node('input');
  changed.type = 'checkbox';
  const include = node('label');
  include.append(changed, ' Upload changed photos as new copies');
  const retry = node('input');
  retry.type = 'checkbox';
  const retryLabel = node('label');
  retryLabel.append(retry, ' I checked Google Photos. Retry unconfirmed uploads even if this creates duplicates.');
  const restore = node('input');
  restore.type = 'checkbox';
  const restoreLabel = node('label');
  restoreLabel.append(restore,' Upload again (' + plan.removed + ' previously sent, now missing from this album)');
  const back = node('button','Back');
  const send = node('button');
  const message = node('p');
  message.setAttribute('role','status');
  const gps = node('p');
  const update = () => {
    const locations = uploadCount(plan.gps_by_state, changed.checked, retry.checked, restore.checked);
    gps.textContent = body.metadata_fields?.includes('location') ?
      'GPS included in ' + locations + (locations === 1 ? ' upload' : ' uploads') : 'Location excluded';
    const count = uploadCount(plan, changed.checked, retry.checked, restore.checked);
    send.disabled = count === 0;
    send.textContent = count ? 'Upload ' + count + (count === 1 ? ' photo' : ' photos') : 'Nothing to upload';
  };
  const actions = node('footer');
  send.className = 'gp-send';
  actions.append(back, send);
  dialog.replaceChildren(title, node('strong',plan.account), node('p',destination),
    node('p', plan.new + ' new · ' + plan.sent + ' already sent · ' + plan.changed + ' changed' +
      (plan.removed ? ' · ' + plan.removed + ' removed' : '')),
    node('p', 'JPEG ' + plan.quality + ' · ' + (plan.max_size ? plan.max_size + ' px long edge' : 'Full size')),
    node('p','Metadata · ' + plan.metadata),
    gps);
  if (plan.removed) dialog.append(restoreLabel);
  if (plan.new || plan.changed || plan.uncertain || plan.sent || plan.removed) dialog.append(fileSummary(plan));
  if (body.prepared_views) dialog.append(node('p',plan.automatic + ' automatic edits · Saved edits stay unchanged'));
  if (plan.skipped) dialog.append(node('p',plan.skipped + ' unavailable and skipped. Check the originals.'));
  if (plan.uncertain) dialog.append(node('p',plan.uncertain + ' previous uploads unconfirmed.'),retryLabel);
  if (plan.changed) dialog.append(include);
  dialog.append(node('p','Uploads use Google storage. Anyone with access to this album may see the photos.'),
    message, actions);
  restore.addEventListener('change',update);
  retry.addEventListener('change',update);
  changed.addEventListener('change',update);
  update();
  back.addEventListener('click', () => chooseAlbum(dialog, body, albums, finished));
  send.addEventListener('click', async () => {
    send.disabled = back.disabled = changed.disabled = retry.disabled = restore.disabled = true;
    const controller = new AbortController();
    dialog.addEventListener('cancel',event => event.preventDefault(),{signal:controller.signal});
    try {
      await request('jobs/google-photos', {...body, revision:plan.revision, include_changed:changed.checked, retry_uncertain:retry.checked,
        ...(restore.checked ? {restore_removed:true} : {})});
      dialog.close();
      finished();
    } catch (error) {
      message.textContent = error instanceof Error ? error.message : 'Check Jobs before retrying.';
      back.disabled = false;
    } finally {
      controller.abort();
    }
  });
  back.focus();
}

/** @param {HTMLDialogElement} dialog @param {Data} body @param {string[]} albums @param {() => void} finished */
function chooseAlbum(dialog, body, albums, finished) {
  const field = node('input');
  field.type = 'text';
  field.maxLength = 500;
  field.value = body.album || '';
  field.readOnly = !!body.comparison;
  field.placeholder = 'Leave blank for library only';
  const label = node('label','Album');
  const choices = node('datalist');
  choices.id = 'googleAlbumChoices';
  for (const title of albums) choices.append(new Option(title,title));
  field.setAttribute('list',choices.id);
  label.append(field, choices);
  const message = node('p');
  message.setAttribute('role','status');
  const cancel = node('button','Cancel');
  cancel.addEventListener('click', () => dialog.close());
  const check = node('button','Review upload');
  check.className = 'gp-send';
  const actions = node('footer');
  actions.append(cancel, check);
  dialog.replaceChildren(node('h2','Google Photos'),label,
    node('p',body.comparison ? 'This upload uses the album you compared. Review the selection before uploading.' :
      'Choose an album created here or type a new name. A matching name in Google Photos may create a separate album.'),
    node('p','Uses your JPEG and metadata settings. No local copy is saved.'), message, actions);
  if (body.preparationNotes?.length) message.textContent = body.preparationNotes.join(' · ');
  check.addEventListener('click', async () => {
    check.disabled = field.disabled = true;
    body.album = field.value.trim();
    try {
      const plan = await request('google-photos/preview',body);
      if (dialog.open) review(dialog, body, plan, albums, finished);
    } catch (error) {
      message.textContent = error instanceof Error ? error.message : 'Could not preview this upload.';
      check.disabled = field.disabled = false;
    }
  });
  field.focus();
}

let uploadListeners = new AbortController();

/** @param {() => Promise<Data|null>} selection @param {() => void} finished @param {AbortSignal} [signal] */
export function bindGoogleUpload(selection, finished, signal) {
  const button = /** @type {HTMLButtonElement|null} */ (document.getElementById('googleExport'));
  if (!button) return;
  uploadListeners.abort();
  uploadListeners = new AbortController();
  button.addEventListener('click', async () => {
    if (signal?.aborted || /** @type {HTMLButtonElement} */ (document.getElementById('exportSubmitBtn')).disabled) return;
    const dialog = node('dialog');
    dialog.className = 'gp-export';
    dialog.setAttribute('aria-label','Google Photos');
    document.body.append(dialog);
    const cancel = node('button','Cancel');
    cancel.addEventListener('click', () => dialog.close());
    const abort = () => dialog.close();
    signal?.addEventListener('abort', abort, {once:true});
    dialog.addEventListener('close', () => {
      signal?.removeEventListener('abort', abort);
      dialog.remove();
    });
    const status = node('p','Checking the Google Photos connection…');
    status.setAttribute('role','status');
    dialog.append(status, cancel);
    dialog.showModal();
    try {
      const data = await request('google-photos');
      if (!dialog.open) return;
      if (!data.connected) {
        const settings = node('a','Open Settings → Integrations');
        settings.href = '/settings?category=integrations#google-photos';
        status.textContent = 'Connect Google Photos to upload edited JPEGs.';
        dialog.append(settings);
        return;
      }
      status.textContent = 'Preparing selected photos. Follow progress in Jobs.';
      const body = await selection();
      if (!body || !dialog.open) return dialog.close();
      if (body.format !== 'jpg') throw new Error('Choose JPEG in the export settings.');
      chooseAlbum(dialog, body, data.albums, finished);
    } catch (error) {
      status.textContent = error instanceof Error ? error.message : 'Could not prepare photos.';
    }
  },{signal:uploadListeners.signal});
}

/** @param {() => Record<string,any>|null} selection @param {() => void} finished */
export function bindPhotoExport(selection, finished) {
  bindGoogleUpload(async () => {
    const body = selection();
    if (!body) throw new Error('Check the photo and export size.');
    body.quality = Number(/** @type {HTMLInputElement} */ (document.getElementById('exportQuality')).value);
    return body;
  }, finished);
}
