import {button, dialog, errorBox, failure, modal, node, panel, panelSignal} from './controls.js';
import {request} from './shared.js';

/** @typedef {Record<string,any>} Data */
/** @typedef {() => Promise<unknown>} Refresh */

/** @param {number} n */
function photos(n) { return n.toLocaleString() + (n === 1 ? ' photo' : ' photos'); }

/** @param {unknown} error @param {Refresh} refresh */
export function offerVisualSetup(error, refresh) {
  if (!(error instanceof Error) || !('code' in error) || error.code !== 'visual_setup_required') return;
  errorBox.append(button('Set up visual search', () => visualSetup(refresh), 'lv-primary'));
  void visualSetup(refresh).catch(failure);
}

/** @param {Refresh} refresh */
export async function visualSetup(refresh) {
  panel('Set up visual search');
  const signal = panelSignal();
  const status = node('p', 'Checking your library…');
  status.setAttribute('role','status');
  modal.append(status);
  try {
    const plan = await request('visual-search/setup', undefined, signal);
    if (signal.aborted) return;
    if (plan.job_id) return watch(plan.job_id, refresh);
    status.textContent = plan.download_mb
      ? 'Download ' + plan.model + ' (about ' + plan.download_mb + ' MB) to search by description.'
      : 'Use ' + plan.model + ' on this computer. No download needed.';
    if (plan.offline) modal.append(node('p', photos(plan.offline) + ' offline. Reconnect those folders and run setup again to include them.'));
    if (!plan.download_mb && !plan.pending) {
      modal.append(node('p', 'No available photos need indexing.'), button('Refresh results', refresh));
      return;
    }
    if (plan.pending) {
      modal.append(node('p', 'Index ' + photos(plan.pending) + ' across your entire library, including photos outside this view. Large libraries can take hours.'));
    }
    modal.append(node('p', 'Photos stay on this computer. Existing search data, edits and species identifications stay intact.'));
    const download = plan.pending ? 'Download and index photos' : 'Download model';
    const start = button(plan.download_mb ? download : 'Index photos', async () => {
      start.disabled = true;
      status.textContent = 'Starting visual search setup…';
      try {
        const job = await request('jobs/visual-index', plan);
        if (!signal.aborted) await watch(job.job_id, refresh);
      } catch (error) {
        if (!signal.aborted) retry(error, refresh);
      }
    }, 'lv-primary');
    modal.append(start, button('Not now', () => dialog.close()));
    start.focus();
  } catch (error) {
    if (!signal.aborted) retry(error, refresh);
  }
}

/** @param {unknown} error @param {Refresh} refresh */
function retry(error, refresh) {
  modal.replaceChildren(node('h2', 'Visual search setup'), button('Check setup again', () => visualSetup(refresh)));
  failure(error);
}

/** @param {Data} progress */
function progressText(progress) {
  const {phase, current, total, unit} = progress;
  if (!total) return phase || 'Starting visual search setup…';
  const count = unit === 'bytes' ? Math.round(100 * current / total) + '%'
    : current.toLocaleString() + ' of ' + total.toLocaleString() + ' ' + (unit || '');
  return (phase || 'Preparing visual search') + ' · ' + count;
}

/** @param {string} id @param {Refresh} refresh */
async function watch(id, refresh) {
  panel('Preparing visual search');
  const signal = panelSignal();
  const status = node('p', 'Starting…');
  status.setAttribute('role','status');
  const meter = node('progress');
  meter.setAttribute('aria-label','Visual search setup');
  const stop = button('Stop', async () => {
    stop.disabled = true;
    try {
      await request('jobs/' + id + '/cancel', {});
      stop.textContent = 'Stopping…';
    }
    catch (error) { if (!signal.aborted) { stop.disabled = false; failure(error); } }
  });
  modal.append(status, meter, node('p', 'You can follow progress in Jobs and refresh Browse when it finishes. Stopping keeps indexed photos.'),
    button('Run in background', () => dialog.close()), stop);
  async function update() {
    try {
      const job = await request('jobs/' + id, undefined, signal);
      if (signal.aborted) return;
      if (job.status === 'completed') {
        dialog.close();
        window.showToast?.(job.summary || 'Visual search setup finished.', 'success');
        await refresh().catch(failure);
        return;
      }
      if (job.status === 'cancelled' || job.status === 'failed') {
        const message = job.status === 'cancelled' ? 'Setup stopped.' : job.summary || 'Setup failed.';
        modal.replaceChildren(node('h2', message), node('p', job.errors?.[0] || 'Completed work is saved.'),
          button('Check setup again', () => visualSetup(refresh)), button('Refresh results', refresh));
        return;
      }
      const progress = job.progress || {};
      status.textContent = job.status === 'paused' ? 'Paused. Resume in Jobs.' : progressText(progress);
      if (progress.total > 0) {
        meter.max = progress.total;
        meter.value = progress.current;
      } else meter.removeAttribute('value');
      setTimeout(update, 1000);
    } catch (error) {
      if (!signal.aborted) retry(error, refresh);
    }
  }
  await update();
}
