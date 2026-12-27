import {confirmInPage, openExternalWithRecovery, safeFetch} from './shared.js';

/** @typedef {Record<string,any>} Data */
/** @param {string} name */
function field(name) {
  return /** @type {HTMLInputElement} */ (document.getElementById('gp' + name));
}

/** @param {string} path @param {Data} body @returns {Promise<Data>} */
function post(path, body) {
  return safeFetch('/api/google-photos/' + path, {
    method:'POST', headers:{'Content-Type':'application/json'}, body:JSON.stringify(body),
  }, {toast:false});
}

/** @param {unknown} error */
function report(error) {
  const el = field(field('Connected').hidden ? 'Status' : 'Help');
  el.textContent = error instanceof Error ? error.message : 'Could not update Google Photos.';
}

/** @param {Data} data */
function showRules(data) {
  const list = field('Rules');
  list.replaceChildren();
  for (const rule of data.rules) {
    const row = document.createElement('div');
    const label = document.createElement('span');
    label.textContent = rule.name + ' → ' + (rule.album || 'Library only') + ' · ' + rule.preset + ' · ' + rule.metadata;
    row.append(label);
    for (const action of [rule.enabled ? 'pause' : 'resume','remove']) {
      const control = document.createElement('button');
      control.type = 'button';
      control.className = 'btn-sm';
      control.textContent = action.charAt(0).toUpperCase() + action.slice(1);
      control.addEventListener('click', async () => {
        control.disabled = true;
        try {
          await post('rules',{connection:data.connection, id:rule.id, action});
          await refresh();
        } catch (error) { report(error); }
        finally { control.disabled = false; }
      });
      row.append(control);
    }
    list.append(row);
  }
  const sources = Object.entries(data.sources).map(([id,name]) => new Option(String(name),id));
  field('Source').replaceChildren(...sources);
  field('Preset').replaceChildren(...data.presets.map(/** @param {string} name */ name => new Option(name,name)));
  if (data.presets.includes('Main')) field('Preset').value = 'Main';
  field('Albums').replaceChildren(...data.albums.map(/** @param {string} name */ name => new Option(name,name)));
  field('Existing').checked = false;
  field('Album').value = '';
  field('Add').disabled = !data.presets.length;
  field('Help').textContent = data.presets.length ? '' : 'Save a JPEG preset in Export to enable rules.';
  field('Add').dataset.connection = data.connection;
}

/** @param {string} connection */
async function reviewRule(connection) {
  const body = {connection, source:field('Source').value, preset:field('Preset').value,
    album:field('Album').value.trim(), include_existing:field('Existing').checked};
  const button = field('Add');
  button.disabled = true;
  try {
    const plan = await post('rules',body);
    const scope = body.include_existing ? 'Include ' + plan.count + ' current matches.' :
      'Exclude ' + plan.count + ' current matches.';
    if (!await confirmInPage({title:'Enable automatic uploads?',
      message:plan.name + ' → ' + plan.account + ' · ' + (body.album || 'Library only'),
      details:[scope, body.preset + ' · JPEG ' + plan.quality + ' · ' + (plan.max_size ? plan.max_size + ' px' : 'Full size'),
        'Metadata · ' + plan.metadata, 'Uploads use Google storage. People with album access may see new photos.'],
      confirmLabel:'Enable uploads'})) return;
    await post('rules',{...body,revision:plan.revision});
    await refresh();
  } finally { button.disabled = false; }
}

async function refresh() {
  /** @type {Data} */
  const data = await safeFetch('/api/google-photos?settings=1', {}, {toast:false});
  field('Status').textContent = data.connected ? 'Connected as ' + data.account : '';
  field('Connect').hidden = data.connected;
  field('Connected').hidden = !data.connected;
  if (data.connected) {
    showRules(data);
    field('Access').hidden = data.album_access;
    field('AccessInfo').textContent = data.album_access ?
      'Species comparisons check current membership in albums created by Vireo.' :
      'Comparisons use upload history. Allow Vireo to read photos and albums created by this app to check which photos are still in an album. Sign in again with the same account to keep your rules.';
  }
}

async function desktopClient() {
  const file = field('Client').files?.[0];
  if (!file || file.size > 65536) throw new Error('Choose the downloaded Desktop client JSON file.');
  let installed;
  try {
    installed = JSON.parse(await file.text())?.installed;
  } catch {
    throw new Error('Choose a valid Desktop client JSON file.');
  }
  if (!installed) throw new Error('Choose credentials for a Desktop app.');
  return {client_id:installed.client_id, client_secret:installed.client_secret};
}

async function connect(upgrade = false) {
  const options = upgrade ? {album_access:true, connection:field('Add').dataset.connection} : await desktopClient();
  const controller = new AbortController();
  field('Start').disabled = field('Access').disabled = field('Disconnect').disabled = true;
  try {
    const start = await post('oauth/start',options);
    field('Status').textContent = 'Approve access in your browser and return here within five minutes.';
    let canceled = false;
    field('Cancel').hidden = false;
    field('Cancel').addEventListener('click', () => {
      canceled = true;
      field('Status').textContent = 'Sign-in canceled.';
      post('oauth/finish',{attempt:start.attempt,cancel:true}).catch(report);
    }, {signal:controller.signal});
    await openExternalWithRecovery(start.authorize_url);
    while (!canceled) {
      await new Promise(resolve => setTimeout(resolve,1200));
      if (canceled) return;
      const result = await post('oauth/finish',{attempt:start.attempt});
      if (result.done) {
        field('Client').value = '';
        await refresh();
        return;
      }
    }
  } finally {
    controller.abort();
    field('Start').disabled = field('Access').disabled = field('Disconnect').disabled = false;
    field('Cancel').hidden = true;
  }
}

export function setupGooglePhotos() {
  field('Access').addEventListener('click', () => connect(true).catch(error => { field('Status').textContent = error.message; }));
  field('Start').addEventListener('click', () => connect().catch(report));
  field('Add').addEventListener('click', () => reviewRule(field('Add').dataset.connection || '').catch(report));
  field('Disconnect').addEventListener('click', async () => {
    if (!await confirmInPage({title:'Disconnect Google Photos?',
      message:'This removes access and automatic upload rules from this device. Uploaded photos remain in Google Photos.',
      confirmLabel:'Disconnect'})) return;
    try {
      await post('oauth/disconnect',{});
      await refresh();
    } catch (error) { report(error); }
  });
  refresh().catch(report);
}
