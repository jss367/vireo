import {button, dialogGeneration, el, entry, modal, node, panel, select} from './controls.js';
import {request} from './shared.js';

/** @typedef {Record<string, any>} Data */
const modes = new Map([['review','Review first'],['auto','Automatically add new photos'],['paused','Paused']]);

/** @param {string} catalog @param {Data} row */
async function check(catalog,row) {
  const seq = panel('Check library folder');
  const status = node('p','Looking for new photos…');
  modal.append(node('p',row.path),status);
  const body = {catalog,id:row.id};
  const preview = await request('library/folders',{...body,action:'check'});
  if (seq !== dialogGeneration) return;
  status.textContent = preview.message;
  for (const path of preview.sample || []) modal.append(node('p',path,'lv-path'));
  if (preview.count) {
    const add = button('Add ' + preview.count + ' in place',async () => {
      add.disabled = true;
      const job = await request('library/folders',{...body,action:'add',token:preview.token});
      if (seq === dialogGeneration) {
        status.textContent = job.message;
        add.remove();
      }
    },'lv-primary');
    modal.append(add);
  }
  modal.append(button('Back to folders',libraryFolders));
}

/** @param {Data} data @param {Data} row */
async function edit(data,row) {
  const seq = panel(row.id ? 'Folder settings' : 'Add folder');
  const path = entry('Folder path',row.path || '');
  const recent = node('datalist');
  recent.id = 'earlierRoots';
  for (const suggestion of data.suggestions) recent.append(new Option(suggestion,suggestion));
  path.setAttribute('list',recent.id);
  modal.append(node('p','Add photos in place. Vireo keeps your originals where they are.'),recent,path);
  if (window.pickDirectory) modal.append(button('Browse…', async () => {
    const picked = await window.pickDirectory?.('Choose an originals folder',{defaultPath:path.value});
    if (picked) path.value = Array.isArray(picked) ? picked[0] || '' : picked;
  }));
  const recursive = node('input');
  recursive.type = 'checkbox';
  recursive.checked = row.recursive === undefined || Boolean(row.recursive);
  const label = node('label');
  label.append(recursive,' Include subfolders');
  const mode = select('New photos',[...modes.entries()]);
  mode.value = row.mode || 'review';
  const skip = node('textarea');
  skip.rows = 3;
  skip.placeholder = 'One relative folder per line, such as Exports';
  skip.setAttribute('aria-label','Excluded subfolders');
  skip.value = (row.exclusions || []).join('\n');
  modal.append(label,node('p','New photos'),mode,node('p','Exclude subfolders'),skip,
    node('p','Automatic checks run while Vireo is open. Pausing keeps all imported photos and edits.'));
  const processes = await request('processes');
  if (seq !== dialogGeneration) return;
  const process = select('After import',[['','Import only'],...processes.map(/** @param {Data} p */ p => [String(p.id),p.name])]);
  process.value = String(row.process_id || '');
  const verify = node('input');
  verify.type = 'checkbox';
  if (row.id) {
    const consent = node('label');
    consent.append(verify,' I verified this is the original folder after moving or reconnecting the drive');
    modal.append(consent);
  }
  const submit = button('Review folder',async () => {
    submit.disabled = true;
    try {
      const draft = {catalog:data.catalog,id:row.id,revision:row.revision,path:path.value.trim(),
        mode:mode.value,recursive:recursive.checked,relink:verify.checked,
        exclusions:skip.value.split('\n').map(name=>name.trim()).filter(Boolean),
        process_id:Number(process.value) || null};
      if (row.id && mode.value === 'paused') {
        await request('library/folders',{...draft,action:'save'});
        if (seq === dialogGeneration) await libraryFolders();
        return;
      }
      submit.textContent = 'Checking folder…';
      const report = await request('library/folders',{...draft,action:'preview'});
      if (seq === dialogGeneration) review(data,draft,report);
    } finally {
      submit.textContent = 'Review folder';
      submit.disabled = false;
    }
  },'lv-primary');
  modal.append(node('p','After import'),process,submit,button('Cancel',libraryFolders));
}

/** @param {Data} data @param {Data} draft @param {Data} report */
function review(data,draft,report) {
  const seq = panel('Review folder');
  modal.append(node('strong',draft.path),node('p',modes.get(draft.mode) +
    (draft.recursive ? ' · Includes subfolders' : ' · This folder only')),
    node('p',report.existing + ' already in the library · ' + report.message));
  for (const path of report.excluded) modal.append(node('p','Skipping ' + path,'lv-path'));
  for (const path of report.sample) modal.append(node('p',path,'lv-path'));
  const confirm = button(draft.mode === 'auto' ? 'Enable automatic import' : 'Save folder',async () => {
    confirm.disabled = true;
    try {
      const saved = await request('library/folders',{...draft,action:'save',coverage:report.coverage});
      if (seq !== dialogGeneration) return;
      if (draft.mode === 'review') return check(data.catalog,{...draft,id:saved.id});
      return libraryFolders();
    } finally { confirm.disabled = false; }
  },'lv-primary');
  modal.append(confirm,button('Edit',()=>edit(data,draft)),button('Cancel',libraryFolders));
}

export async function openFolderDraft() {
  const raw = sessionStorage.getItem('vireo.folder.draft');
  sessionStorage.removeItem('vireo.folder.draft');
  if (!raw) return libraryFolders();
  const draft = JSON.parse(raw);
  const data = await request('library/folders');
  const existing = data.sources.find(/** @param {Data} row */row=>row.path === draft.path);
  await edit(data,existing || {path:draft.path,recursive:draft.recursive});
}

export async function libraryFolders() {
  const seq = panel('Library folders');
  const data = await request('library/folders');
  if (seq !== dialogGeneration) return;
  modal.append(node('p','Choose where Vireo looks for new photos. Every view draws from the same library.'),
    button('Add folder',()=>edit(data,{}),'lv-primary'));
  for (const row of data.sources) {
    const box = node('section','','lv-source');
    const controls = node('div','','lv-tools');
    box.append(node('strong',row.path),node('p',modes.get(row.mode) + (row.recursive ? ' · Includes subfolders' : ' · This folder only')));
    if (row.checked) box.append(node('p',new Date(row.checked*1000).toLocaleString() + ' · ' + row.status));
    if (row.mode !== 'paused') controls.append(button('Check now',()=>check(data.catalog,row)));
    controls.append(button('Settings',()=>edit(data,row)),button('Stop checking',()=>{
      panel('Stop checking this folder?');
      modal.append(node('p',row.path),node('p','Existing photos, files, and edits stay in place.'),
        button('Stop checking',async ()=>{
          await request('library/folders',{action:'stop',catalog:data.catalog,id:row.id,revision:row.revision});
          return libraryFolders();
        }), button('Cancel',libraryFolders));
    }));
    box.append(controls);
    modal.append(box);
  }
  if (data.suggestions.length) {
    const previous = node('details');
    previous.append(node('summary','Previously imported folders'));
    for (const path of data.suggestions) previous.append(button(path,()=>edit(data,{path}),'lv-path'));
    modal.append(previous);
  }
}

el('libraryFolders').addEventListener('click',libraryFolders);
