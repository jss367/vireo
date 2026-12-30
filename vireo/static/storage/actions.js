import { flushPendingStorageAutosave, loadStorageConfig } from './config.js';
import { storageFormatBytes as bytes } from './format.js';
import { openHfCacheModal } from './hf-cache.js';
import { refreshStoragePage, storageEl as el } from './panel.js';
import { state } from './state.js';
import { confirmInPage, formatDateTime, safeFetch, showToast } from './shared.js';

/** @typedef {{count:number,bytes:number,path:string,token:string}} CacheGroup */
/** @typedef {{groups:Record<string,CacheGroup>,kept:{bytes:number,files:number,excluded_folders:number},stale?:boolean,summary:string,freed_bytes:number,deleted:number,skipped:number}} Review */
/** @type {Record<string,string>} */
const descriptions = {
  thumbnails:'Thumbnails · The grid will reload more slowly',
  previews:'Previews · Opening a photo may take longer',
  paired:'Paired previews · Both originals must be available',
  embeddings:'Species label embeddings · Models will need to recompute these',
};
/** @type {Record<string,CacheGroup>} */
let groups = {};
/** @param {string} id */
function button(id) { return /** @type {HTMLButtonElement} */ (el(id)); }
/** @param {string} id */
function select(id) { return /** @type {HTMLSelectElement} */ (el(id)); }

function updateSelection() {
  /** @type {Record<string,string>} */
  const selection = {};
  let size = 0;
  for (const box of document.querySelectorAll('#cleanupChoices input:checked')) {
    if (!(box instanceof HTMLInputElement)) continue;
    const group = groups[box.value];
    if (!group) continue;
    size += group.bytes;
    selection[box.value] = group.token;
  }
  button('applyCleanup').disabled = !size;
  button('applyCleanup').textContent = 'Clear selected files · '+bytes(size);
  return selection;
}

function displayChoices() {
  const mode = select('cleanupMode').value;
  el('extraCleanup').hidden = mode === 'quick';
  const unused = state.storageOverviewCategories?.find(c=>c.hfCache)?.note;
  button('reviewDownloads').textContent = 'Review model downloads separately'+(unused ? ' · '+unused : '');
  const list = el('cleanupChoices');
  list.replaceChildren();
  for (const [key,data] of Object.entries(groups)) {
    if (mode === 'quick' && (key === 'embeddings' || key === 'paired')) continue;
    const label = document.createElement('label');
    const box = document.createElement('input');
    box.type = 'checkbox';
    box.value = key;
    box.checked = data.count > 0 && mode !== 'custom';
    box.disabled = !data.count;
    box.addEventListener('change',updateSelection);
    const path = document.createElement('small');
    path.textContent = data.count.toLocaleString()+' eligible · '+bytes(data.bytes)+' · '+data.path;
    label.append(box,descriptions[key] || key,path);
    list.append(label);
  }
  if (!list.querySelector('input:enabled')) {
    const empty = document.createElement('p');
    empty.textContent = mode === 'quick' ? 'No eligible thumbnails or previews. Choose Free more space to check other categories.' :
      'No eligible files in these categories.';
    list.append(empty);
  }
  updateSelection();
}

/** @param {object} body */
async function runReview(body) {
  const request = {method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(body)};
  /** @type {{job_id:string}} */
  const started = await safeFetch('/api/storage/review-cleanup',request);
  for (;;) {
    /** @type {{status:string,result?:Review,progress?:{current?:number,total?:number}}} */
    const job = await safeFetch('/api/jobs/'+encodeURIComponent(started.job_id));
    if (job.status === 'completed' && job.result) return job.result;
    if (['failed','cancelled','completed'].includes(job.status)) throw new Error('Cleanup '+job.status+'. Check Jobs for details.');
    const progress = job.progress;
    if (progress?.current) {
      el('reviewProgress').textContent = (progress.total ? 'Checking originals and clearing selected files · ' : 'Checking cache entries · ')+
        progress.current.toLocaleString()+(progress.total ? ' of '+progress.total.toLocaleString() : '')+'. Follow or cancel in Jobs.';
    }
    await new Promise(resolve=>setTimeout(resolve,700));
  }
}

/** @param {boolean} apply */
async function review(apply) {
  const selection = apply ? updateSelection() : null;
  if (apply && (!selection || !Object.keys(selection).length)) return;
  const progress = el('reviewProgress');
  if (state.reviewRunning) return;
  state.reviewRunning = true;
  button('clearSafeCachesBtn').disabled = true;
  el('cleanupReview').hidden = false;
  el('cleanupPlan').hidden = true;
  progress.textContent = 'Checking files across the library. Follow or cancel in Jobs.';
  el('cleanupReview').scrollIntoView({block:'nearest'});
  try {
    const result = await runReview(apply ? {selection,confirm:true} : {});
    if (apply) {
      progress.textContent = result.stale ? result.summary :
        'Removed '+result.deleted.toLocaleString()+(result.deleted === 1 ? ' file totaling ' : ' files totaling ')+bytes(result.freed_bytes)+'. Skipped '+result.skipped+' changed, unavailable or unverifiable files.';
      return;
    }
    groups = result.groups;
    const kept = result.kept;
    progress.textContent = 'Estimated savings before final verification. Originals and edits stay in place.';
    el('cleanupKept').textContent = 'Kept for offline use or missing verification data · '+kept.files.toLocaleString()+
      ' files ('+bytes(kept.bytes)+').'+(kept.excluded_folders ? ' Skipped '+kept.excluded_folders+' folders that overlap photo storage or use links.' : '');
    displayChoices();
    el('cleanupPlan').hidden = false;
    select('cleanupMode').focus();
  } catch (error) {
    progress.textContent = error instanceof Error ? error.message : 'Unable to check cleanup. See Jobs.';
  } finally {
    state.reviewRunning = false;
    button('clearSafeCachesBtn').disabled = false;
    if (apply) await refreshStoragePage();
  }
}

/** @type {Record<string,{preview:number,working:number,generated:number,days:number}>} */
const policies = {
  small:{preview:4,working:4,generated:2,days:7},
  balanced:{preview:20,working:20,generated:10,days:30},
  offline:{preview:64,working:80,generated:30,days:90},
};

function describePolicy() {
  const policy = policies[select('policyChoice').value];
  button('applyPolicy').disabled = !policy;
  const impact = policy
    ? policy.preview+' GB of previews, '+policy.working+' GB of working copies and '+policy.generated+' GB of retained renders and imported results for up to '+policy.days+' days. '
    : 'Adjust storage and retention limits individually below. ';
  el('policyImpact').textContent = impact+'Previews and working copies also share the photo cache limit in Settings. To take original photos offline, use Work Locally in Browse.';
}

async function loadPolicy() {
  const config = await loadStorageConfig();
  if (!config) {
    el('policyImpact').textContent = 'Could not read storage limits.';
    return;
  }
  select('policyChoice').value = Object.keys(policies).find(key=>{
    const item = policies[key];
    return item && item.preview*1024 === config.preview_cache_max_mb && item.working*1024 === config.working_copy_cache_max_mb &&
      item.generated*1024 === config.retained_cache_max_mb && item.days === config.retained_cache_max_age_days;
  }) || 'custom';
  describePolicy();
}

async function applyPolicy() {
  const policy = policies[select('policyChoice').value];
  if (!policy) return;
  const impact = el('policyImpact').textContent;
  if (state.pendingWorkingCopyQuotaMb != null || button('cfgWorkingCopyCacheMaxGb').disabled) {
    showToast('Finish the working-copy change before applying a policy.','error');
    return;
  }
  button('applyPolicy').disabled = select('policyChoice').disabled = true;
  try {
    await flushPendingStorageAutosave();
    /** @type {StorageReport} */
    const usage = await safeFetch('/api/storage');
    const over = Math.max(0,usage.working_copies.size-policy.working*1024**3);
    const previewOver = Math.max(0,usage.previews.size-policy.preview*1024**3);
    const agreed = await confirmInPage({
      title:'Apply this policy to the library?',
      message:impact+' Currently over the proposed limits by '+bytes(over)+' of working copies and '+bytes(previewOver)+' of previews. Lower limits can remove working copies and previews immediately. Maintenance can remove older renders and imported results. Offline access can change. Originals and photo edits stay.',
      confirmLabel:'Apply storage policy',danger:true,
    });
    if (!agreed) return;
    const payload = {working_copy_cache_max_mb:policy.working*1024,preview_cache_max_mb:policy.preview*1024,
      retained_cache_max_mb:policy.generated*1024,retained_cache_max_age_days:policy.days,_confirm_working_copy_eviction:true};
    await safeFetch('/api/config',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(payload)});
    /** @type {HTMLInputElement} */ (el('retainedCacheLimit')).value = String(policy.generated*1024);
    /** @type {HTMLInputElement} */ (el('retainedCacheAge')).value = String(policy.days);
    await loadStorageConfig();
    await refreshStoragePage();
    showToast('Storage policy applied','success');
  } catch {
    showToast('Could not confirm the storage policy. Refresh Storage to check current limits.','error');
  } finally {
    select('policyChoice').disabled = false;
    describePolicy();
  }
}

async function backupStatus() {
  const link = el('storageBackupStatus');
  try {
    /** @type {{last_backup_at?:string,secondary?:{error?:string}}} */
    const status = await safeFetch('/api/catalog-backups',{}, {toast:false});
    link.textContent = status.last_backup_at ? 'Last local backup · '+formatDateTime(new Date(status.last_backup_at)) : 'No daily or manual backup yet';
    if (status.secondary?.error) link.textContent += ' · Check secondary copy';
  } catch { link.textContent = 'Check catalog backups'; }
}

export function setupStorageActions() {
  button('clearSafeCachesBtn').addEventListener('click',()=>review(false));
  button('applyCleanup').addEventListener('click',()=>review(true));
  button('cancelCleanup').addEventListener('click',()=>{el('cleanupReview').hidden = true;});
  button('reviewDownloads').addEventListener('click',openHfCacheModal);
  select('cleanupMode').addEventListener('change',displayChoices);
  select('policyChoice').addEventListener('change',describePolicy);
  button('applyPolicy').addEventListener('click',applyPolicy);
  for (const id of ['cfgPreviewCacheMaxMb','cfgWorkingCopyCacheMaxGb','retainedCacheLimit','retainedCacheAge']) {
    document.getElementById(id)?.addEventListener('input',()=>{select('policyChoice').value='custom';describePolicy();});
  }
  loadPolicy();
  backupStatus();
}
