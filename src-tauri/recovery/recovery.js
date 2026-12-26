// Bundled with the desktop shell. No server requests, remote scripts or app settings.
'use strict';
const byId = id => document.getElementById(id);
const statusLine = byId('status');
const messages = {
  retry: 'Starting Vireo…',
  defaults: 'Starting with temporary app settings…',
  backups: 'Checking catalog backups…',
  restore: 'Waiting for confirmation and checking the selected backup…',
};
let newer = false;
let busy = false;

function showFailure(failure) {
  newer = failure.newer;
  const mismatch = failure.serverMismatch;
  document.querySelector('h1').textContent = mismatch ? failure.category : 'Vireo couldn’t start';
  byId('versions').hidden = !mismatch;
  byId('versions').textContent = mismatch ? failure.detail : '';
  byId('technical').hidden = mismatch;
  byId('catalogBackups').hidden = mismatch;
  document.querySelector('[data-action="download"]').hidden = !newer;
  byId('guidance').textContent = failure.guidance;
  byId('detail').textContent = failure.detail;
  byId('summary').textContent = failure.summary;
  document.querySelector('[data-action="defaults"]').hidden = newer || mismatch;
  byId('settingsNote').hidden = newer || mismatch;
  byId('inventory').hidden = true;
  byId('backups').replaceChildren();
}

function showBackups(data) {
  const list = byId('backups');
  list.replaceChildren();
  byId('inventory').hidden = false;
  const blocked = newer ? 'Update Vireo before restoring a backup.' : data.blocked;
  byId('blocked').textContent = blocked || (data.backups.length ? '' : 'No catalog backups were found.');
  for (const backup of data.backups) {
    const item = document.createElement('li');
    const info = document.createElement('div');
    const title = document.createElement('strong');
    const date = new Date(backup.created_at);
    const kind = {daily: 'Daily', manual: 'Manual', 'before-restore': 'Before restore'}[backup.kind] || 'Backup';
    title.textContent = backup.created_at && Number.isFinite(date.getTime())
      ? kind + ' · ' + date.toLocaleString() : backup.name;
    const facts = document.createElement('p');
    facts.className = 'hint';
    facts.textContent = [Number.isInteger(backup.photos) && backup.photos + ' photos',
      Number.isInteger(backup.workspaces) && backup.workspaces > 1 && backup.workspaces + ' earlier workspaces',
      backup.not_restorable_reason].filter(Boolean).join(' · ');
    info.append(title, facts);
    item.append(info);
    if (!blocked && backup.restorable) {
      const restore = document.createElement('button');
      restore.textContent = 'Restore…';
      restore.dataset.action = 'restore';
      restore.dataset.name = backup.name;
      restore.setAttribute('aria-label', 'Restore ' + title.textContent);
      item.append(restore);
    }
    list.append(item);
  }
  byId('inventory').scrollIntoView({block: 'nearest'});
}

async function run(action, name = null) {
  if (busy) return;
  busy = true;
  const buttons = document.querySelectorAll('button');
  buttons.forEach(button => { button.disabled = true; });
  statusLine.textContent = messages[action] || '';
  try {
    const data = await window.__TAURI_INTERNALS__.invoke('startup_recovery', {action, name});
    statusLine.textContent = '';
    if (action === 'status') showFailure(data);
    if (action === 'backups') showBackups(data);
    if (action === 'copy') statusLine.textContent = 'Summary copied.';
    if (action === 'restore' && data.staged) {
      byId('inventory').hidden = true;
      statusLine.textContent = 'Backup verified. Retry startup to restore it. The restore will also run if you quit and reopen Vireo.';
      document.querySelector('[data-action="retry"]').focus();
    }
    if ((action === 'defaults' || action === 'retry') && data) {
      showFailure(data);
      statusLine.textContent = data.serverMismatch ? 'The other server is still running.' :
        'Vireo still couldn’t start. Review the updated technical details.';
    }
  } catch (error) {
    statusLine.textContent = String(error);
  } finally {
    buttons.forEach(button => { button.disabled = false; });
    busy = false;
  }
}

document.addEventListener('click', event => {
  const button = event.target.closest('button[data-action]');
  if (button) void run(button.dataset.action, button.dataset.name);
});
void run('status');
