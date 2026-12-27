// The header always shows the uncropped original. Only the large image
// follows the choice that will be sent, including an existing saved edit.

/** @param {number} id @param {LightboxRecipe|null|undefined} recipe @param {number} [size] */
export function previewUrl(id, recipe, size = 720) {
  const params = new URLSearchParams({size: String(size)});
  if (recipe) params.set('apply_crop', '1');
  params.set('recipe', JSON.stringify(recipe || {}));
  return '/photos/' + id + '/edit-preview?' + params;
}

/** @param {string} src @param {string} alt @param {string} className */
function imageMarkup(src, alt, className) {
  return '<div class="' + className + '" aria-busy="true">' +
    '<span class="inat-loading">Loading…</span>' +
    '<img loading="lazy" src="' + escapeAttr(src) + '" alt="' + alt + '">' +
    '<button type="button" class="inat-link" hidden>Preview unavailable · Retry</button></div>';
}

/** @param {InatQueueItem} item @param {number} idx @param {string} warning */
export function publicationPreview(item, idx, warning) {
  const note = item.publication_warning || item.comparison?.note;
  const automatic = item.publication_recipe;
  const recipe = automatic || item.edit_recipe;
  const label = automatic ? 'Automatic edits' : recipe ? 'Your edits' : 'Original';
  const alt = automatic ? 'Automatic edit preview' : recipe ? 'Your saved edit preview' : 'Original photo';
  const original = previewUrl(item.photo_id, null, 256);
  return '<div class="inat-preview" data-inat-preview="' + idx + '">' +
    '<div class="inat-card-header">' +
      '<figure>' + imageMarkup(original, 'Unedited full frame', 'inat-card-thumb') + '<figcaption>Original</figcaption></figure>' +
      '<div class="inat-photo-info"><strong>' + escapeHtml(item.filename) + '</strong>' +
        (note ? '<div class="inat-card-status">' + escapeHtml(note) + '</div>' : '') + warning +
      '</div>' +
    '</div>' +
    '<div class="inat-preview-heading">Photo to send' +
      '<span class="inat-edit-label" aria-live="polite">' + label + '</span>' +
      (automatic ? '<button type="button" class="inat-link" data-inat-edit>Keep editing</button>' : '') +
    '</div>' +
    imageMarkup(previewUrl(item.photo_id, recipe), alt, 'inat-outgoing') +
    (automatic ? '<label class="inat-auto-choice"><input type="checkbox" checked data-publication id="inatAuto' + idx +
      '"> Use automatic edits for this photo</label>' : '') +
  '</div>';
}

/** @param {HTMLElement} frame */
function bindImage(frame) {
  const image = /** @type {HTMLImageElement} */ (frame.querySelector('img'));
  const retry = /** @type {HTMLButtonElement} */ (frame.querySelector('button'));
  function settled() {
    if (!image.complete) return;
    frame.setAttribute('aria-busy', 'false');
    image.hidden = !image.naturalWidth;
    retry.hidden = !image.hidden;
  }
  /** @param {string} src */
  function load(src) {
    retry.hidden = true;
    image.hidden = false;
    // Hide the previous choice while the new RAW render is pending.
    frame.setAttribute('aria-busy', 'true');
    image.src = new URL(src, location.href).href;
  }
  image.addEventListener('load', settled);
  image.addEventListener('error', settled);
  retry.addEventListener('click', () => load(image.src));
  settled();
  return load;
}

/**
 * ``find`` returns the queued item for a preview's card index.
 * @param {HTMLElement} cards @param {(idx:number)=>InatQueueItem|undefined} find
 * @param {(item:InatQueueItem)=>void} edit
 */
export function bindPublicationPreviews(cards, find, edit) {
  cards.querySelectorAll('[data-inat-preview]').forEach(panel => {
    bindImage(/** @type {HTMLElement} */ (panel.querySelector('.inat-card-thumb')));
    const outgoing = /** @type {HTMLElement} */ (panel.querySelector('.inat-outgoing'));
    const load = bindImage(outgoing);
    const idx = Number(panel.getAttribute('data-inat-preview'));
    const item = find(idx);
    const choice = /** @type {HTMLInputElement | null} */ (panel.querySelector('[data-publication]'));
    const button = /** @type {HTMLButtonElement | null} */ (panel.querySelector('[data-inat-edit]'));
    if (!item || !choice || !button) return;
    button.addEventListener('click', () => edit(item));
    choice.addEventListener('change', () => {
      const label = /** @type {HTMLElement} */ (panel.querySelector('.inat-edit-label'));
      const enabled = choice.checked;
      button.hidden = !enabled;
      label.textContent = enabled ? 'Automatic edits' : 'Original';
      const image = /** @type {HTMLImageElement} */ (outgoing.querySelector('img'));
      image.alt = enabled ? 'Automatic edit preview' : 'Original photo';
      load(previewUrl(item.photo_id, enabled ? item.publication_recipe : null));
    });
  });
}
