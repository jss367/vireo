// A recommendation is scoped to this row. Only an explicit Make best action
// changes the saved order of Highlights.
import { escapeAttr, openLightbox, photoThumbnailUrl, safeFetch, safeEventSource, showToast } from './shared.js';
import { bestPhotoLabel, highlightsScopeParams } from './scope.js';
import { makeTopHighlight } from './species.js';
import { state } from './state.js';

// Background suggestion updates redraw the rows. Keep the panel open only
// while the same recommendation is still attached to the row.
/** @type {WeakSet<HighlightPreparation>} */
const openReviews = new WeakSet();

// A redraw can replace the button while the preference is being saved.
/** @type {WeakMap<object, HTMLButtonElement>} */
const pendingPromotions = new WeakMap();

/** @param {Element} row @param {HighlightsBucket} bucket */
export function restoreReview(row, bucket) {
  if (!bucket.preparation || !openReviews.has(bucket.preparation)) return;
  const button = row.querySelector('.prepare-photo');
  if (button instanceof HTMLButtonElement) showPhotos(button, bucket);
}

/** A rerun cannot change a review that waits for the photographer. @param {HighlightPreparation | undefined} rec */
function awaitsChoice(rec) {
  return rec?.state === 'review' && rec.retry === false;
}

/** @param {HighlightPreparation} rec */
function reviewLabel(rec) {
  return awaitsChoice(rec) ? 'Needs review' : 'Needs review · Retry';
}

/** @param {HighlightsBucket} bucket */
export function preparationButton(bucket) {
  const rec = bucket.preparation;
  const label = rec?.state === 'ready' ? '✓ Ready · Review photos'
    : rec?.state === 'new' ? 'Compare ' + rec.count + ' new ' + (rec.count === 1 ? 'photo' : 'photos')
    : rec?.state === 'review' ? reviewLabel(rec)
    : rec?.state === 'changed' ? 'Update comparison' : 'Prepare best photo';
  const description = rec?.state === 'review' ? rec.problem : rec?.state === 'changed' ? rec.reason : '';
  const title = description ? '" title="' + escapeAttr(description) : '';
  return '<button class="bucket-action prepare-photo' + (rec?.state === 'ready' ? ' ready' : '')
    + '" data-action="prepare-photo" data-species="' + escapeAttr(bucket.species) + title + '">' + label + '</button>';
}

/** Show why a row needs review, with the photo Vireo held back when there is one.
 * @param {HTMLButtonElement} button @param {HighlightsBucket} bucket @param {HighlightPreparation} rec */
function explainReview(button, bucket, rec) {
  showToast(rec.problem || 'No clear choice. Check the photos or choose a Highlight.', 'warning');
  if (rec.photos?.length && !button.closest('.bucket')?.querySelector('.prepared-photos')) showPhotos(button, bucket);
}

/** @param {HTMLButtonElement} button @param {HighlightsBucket} bucket */
function showPhotos(button, bucket) {
  const row = button.closest('.bucket');
  const rec = bucket.preparation;
  if (!row || !rec?.photos?.length) return;
  const old = row.querySelector('.prepared-photos');
  button.setAttribute('aria-expanded', String(!old));
  if (old) { openReviews.delete(rec); old.remove(); return; }
  openReviews.add(rec);
  const panel = document.createElement('div');
  panel.className = 'prepared-photos';
  const photos = rec.photos;
  for (const photo of photos) {
    const card = document.createElement('div');
    const view = document.createElement('button');
    view.type = 'button';
    view.className = 'prepared-preview';
    const image = document.createElement('img');
    image.src = photoThumbnailUrl(photo);
    image.alt = photo.filename;
    const label = photo.id === rec.alternative ? 'Alternative'
      : rec.primary === rec.inat ? 'Website and iNaturalist' : photo.id === rec.inat ? 'iNaturalist' : 'Website';
    view.append(image, label);
    view.addEventListener('click', () => openLightbox(photo.id, photo.filename, photos));
    const filename = document.createElement('small');
    filename.textContent = photo.filename + ' · ' + (photo.timestamp || '').slice(0, 16).replace('T', ' ');
    card.append(view, filename);
    const promote = document.createElement('button');
    promote.type = 'button';
    promote.className = 'bucket-action';
    promote.textContent = bestPhotoLabel(true);
    if (pendingPromotions.has(photo)) {
      promote.disabled = true;
      pendingPromotions.set(photo, promote);
    }
    promote.addEventListener('click', async () => {
      if (pendingPromotions.has(photo)) return;
      pendingPromotions.set(photo, promote);
      try {
        await makeTopHighlight(bucket.species, photo.id, promote);
      } finally {
        const current = pendingPromotions.get(photo);
        if (current) current.disabled = false;
        pendingPromotions.delete(photo);
      }
    });
    card.append(promote);
    panel.append(card);
  }
  const note = document.createElement('p');
  note.textContent = rec.state === 'review' ? rec.problem || 'This photo needs review.'
    : rec.primary === rec.inat && !rec.alternative ? 'The same photo leads for both uses.'
    : rec.reason || 'Select either photo to view it in the lightbox.';
  panel.append(note);
  row.querySelector('.bucket-header')?.after(panel);
}

/** @param {HTMLButtonElement} button @param {HighlightsBucket} bucket */
export async function preparePhotos(button, bucket) {
  const scope = highlightsScopeParams().toString();
  const current = () => state.loadedHighlightsScope === scope && scope === highlightsScopeParams().toString()
    && button.isConnected && state.currentData?.buckets?.includes(bucket);
  if (!current()) return;
  if (bucket.preparation?.state === 'ready') return showPhotos(button, bucket);
  const saved = bucket.preparation;
  if (saved && awaitsChoice(saved)) return explainReview(button, bucket, saved);
  const label = button.textContent;
  button.textContent = 'Comparing…';
  try {
    /** @type {{job_id: string}} */
    const job = await safeFetch('/api/jobs/prepare-highlights?' + scope, {
      method: 'POST', headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({species: bucket.species, photo_id: bucket.photos[0]?.id}),
    });
    /** @type {HighlightPreparation} */
    const rec = await new Promise((resolve, reject) => {
      safeEventSource('/api/jobs/' + encodeURIComponent(job.job_id) + '/stream', {
        onProgress: p => { button.textContent = 'Comparing ' + p.current + ' of ' + p.total; },
        onComplete: done => {
          if (done.result?.recommendation) resolve(done.result.recommendation);
          else reject(new Error(done.error || done.result?.errors?.[0] || 'No comparison available. Check Jobs.'));
        },
        quietError: true,
        onError: () => reject(new Error('Lost contact with the comparison. Check Jobs.')),
      });
    });
    if (!current()) return;
    bucket.preparation = rec;
    const ready = rec.state === 'ready';
    button.textContent = ready ? '✓ Ready · Review photos' : reviewLabel(rec);
    button.title = !ready && rec.problem ? rec.problem : '';
    button.classList.toggle('ready', ready);
    if (ready) showPhotos(button, bucket);
    else explainReview(button, bucket, rec);
  } catch (error) {
    button.textContent = label;
    if (current()) showToast(error instanceof Error ? error.message : String(error), 'error');
  }
}
