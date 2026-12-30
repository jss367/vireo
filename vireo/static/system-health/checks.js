import { formatBytes, read, time } from './shared.js';

// Keep the clipboard text separate from on-screen details. Only include
// fixed descriptions and validated counts, never raw API fields or errors.
/** @param {HealthStatus} status @param {string} detail @param {string} summary @returns {HealthResult} */
export function result(status, detail, summary) {
  return {status, detail, summary};
}

/** @param {AbortSignal} signal */
async function catalog(signal) {
  /** @type {{status: string}} */
  const data = await read('/api/system/catalog-health', signal);
  switch (data.status) {
    case 'ok': return result('ok', 'SQLite found no structural problems in a quick check.', 'Quick check passed');
    case 'failed': return result('failed', 'SQLite detected damage. Pause edits and review your recovery options.', 'Quick check failed');
    case 'busy': return result('unknown', 'The catalog is busy. Check again when other work finishes.', 'Busy');
    case 'timeout': return result('unknown', 'The quick check exceeded 15 seconds. Large catalogs can take longer.', 'Time limit reached');
    default: return result('unknown', 'Vireo could not read the catalog. Check access to its drive.', 'Unavailable');
  }
}

/** @param {AbortSignal} signal */
async function backups(signal) {
  /** @type {BackupHealth} */
  const data = await read('/api/catalog-backups', signal);
  if (data.pending_restore) {
    return result('review', 'A restore will replace the catalog on restart. Review it before quitting.', 'Restore scheduled');
  }
  if (data.last_restore?.ok === false) {
    return result('review', 'The last restore failed. Review the details in Settings.', 'Restore failed');
  }
  if (typeof data.daily_enabled !== 'boolean') throw new Error('Invalid backup status');
  if (!data.last_backup_at) {
    return result('review', data.daily_enabled ? 'Waiting for the first daily backup. You can also back up now.'
      : 'No daily or manual backup found. Daily backups are off.', 'No backup found');
  }
  const date = new Date(data.last_backup_at);
  if (!Number.isFinite(date.getTime())) throw new Error('Invalid backup date');
  const latest = 'Last backup on ' + time.dateTime(date) + '.';
  if (!data.daily_enabled) return result('review', latest + ' Daily backups are off.', 'Daily backups off');
  if (Date.now() - date.getTime() > 48 * 60 * 60 * 1000) {
    return result('review', latest + ' More than two days have passed. Back up now.', 'Over two days old');
  }
  return result('ok', latest + ' Daily backups are on.', 'Recent backup');
}

/** @param {AbortSignal} signal */
async function disk(signal) {
  /** @type {Record<string, DiskSpace | null>} */
  const data = await read('/api/system/disk-health', signal);
  const labels = {catalog: 'catalog', media: 'previews', thumbnails: 'thumbnails', models: 'models'};
  let least = Infinity;
  const low = [];
  const unknown = [];
  for (const [key, label] of Object.entries(labels)) {
    const space = data[key];
    if (!space || !Number.isFinite(space.free) || !(space.capacity > 0)) {
      unknown.push(label);
      continue;
    }
    least = Math.min(least, space.free);
    // Match the free space warning on Storage.
    if (space.free < 10 * 1024 ** 3 || space.free / space.capacity < 0.10) {
      low.push(label);
    }
  }
  const missing = unknown.length ? 'Could not check ' + unknown.join(', ') + '.' : '';
  if (low.length) {
    return result('review', 'Low space for ' + low.join(', ') + '. As little as ' + formatBytes(least) +
      ' free. ' + missing, 'Low disk space');
  }
  if (missing) return result('unknown', missing, 'Incomplete reading');
  return result('ok', 'At least ' + formatBytes(least) + ' free for the catalog, previews, thumbnails and models.', 'Space available');
}

/** @param {AbortSignal} signal */
async function folders(signal) {
  // Opening the page should not start an all-library scan of network
  // volumes. Check folders opens the existing live scan and relocation UI.
  const missing = await read('/api/folders/missing', signal);
  if (!Array.isArray(missing)) throw new Error('Invalid folder status');
  const count = missing.length;
  if (count) {
    return result('review', count + (count === 1 ? ' folder was' : ' folders were') +
      ' offline at last check. Reconnect the drive or locate the folders.', count + ' offline');
  }
  return result('ok', 'No offline folders reported in this library. Check folders for a live scan.', 'None reported offline');
}

/** @param {AbortSignal} signal */
async function sync(signal) {
  /** @type {{pending_count: number, pending_photo_count: number, active_job: object | null}} */
  const data = await read('/api/sync/status', signal);
  if (data.active_job) return result('info', 'Vireo is writing metadata to files.', 'Sync in progress');
  const count = data.pending_count;
  const photos = data.pending_photo_count;
  if (!Number.isInteger(count) || !Number.isInteger(photos) || count < 0 || photos < 0) throw new Error('Invalid sync counts');
  if (!count) return result('ok', 'No changes waiting to be written in this library.', 'Up to date');
  return result('review', count.toLocaleString() + (count === 1 ? ' change for ' : ' changes for ') +
    photos.toLocaleString() + (photos === 1 ? ' photo' : ' photos') + ' waiting to be written to XMP.',
  count.toLocaleString() + ' pending');
}

/** @param {AbortSignal} signal */
async function models(signal) {
  /** @type {ModelHealth} */
  const data = await read('/api/models/status', signal);
  const c = data.classification;
  if (typeof c.ready !== 'boolean') throw new Error('Invalid readiness status');
  if (data.available_models.some(m => m.state === 'incomplete')) {
    return result('review', 'A model is incomplete or failed verification. Repair it in Settings.', 'Repair needed');
  }
  if (data.available_models.some(m => m.state === 'unverified')) {
    return result('review', 'Some model files could not be verified. Choose “Verify all models” in Settings.', 'Verification incomplete');
  }
  if (c.ready) return result('ok', 'The active model is ready for identification.', 'Ready');
  if (c.model_ready && !c.labels_ready) {
    return {...result('review', 'Choose a species list in Settings to identify photos.', 'Labels needed'), needsLabels: true};
  }
  return result('info', 'Set up a model to identify species. You can browse and edit without one.', 'Optional setup');
}

/** @param {AbortSignal} signal */
async function exiftool(signal) {
  /** @type {{available: boolean, path?: string, version?: string}} */
  const data = await read('/api/exiftool/status', signal);
  if (typeof data.available !== 'boolean') throw new Error('Invalid ExifTool status');
  if (data.available) {
    return result('ok', 'ExifTool ' + (data.version || '') + ' is available for reading photo metadata.', 'Available');
  }
  return result('review', (data.path ? 'Repair' : 'Install') + ' ExifTool to read metadata during scans, then restart Vireo.',
    data.path ? 'Failed to run' : 'Missing');
}

/** @type {HealthCheck[]} */
export const checks = [
  {id: 'catalog', run: catalog}, {id: 'backups', run: backups}, {id: 'disk', run: disk},
  {id: 'folders', run: folders}, {id: 'sync', run: sync}, {id: 'models', run: models}, {id: 'exiftool', run: exiftool},
];
