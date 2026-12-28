// Editor navigation follows this tab across pages and reloads. Only the
// settings clipboard is shared with other tabs via localStorage.
//   - lastPhoto: the most recently viewed photo, so `/edit` (no id) can open
//     "the photo I was just looking at".
//   - nav list: the ordered photo ids of the surface you came from, so the
//     editor can offer Prev/Next.
//   - copied recipe: edit settings copied from one photo, to paste onto a
//     selection elsewhere.

// An iNaturalist review stays in this tab. Only its lookup key travels in
// the editor fragment and the history entry that owns the return trip.
/** @typedef {{key:string, index:number, items:InatQueueItem[], quick:boolean, failures:InatPreparationFailure[], fields:Record<string,string|boolean>}} InatReview */
const reviewKey = 'vireo.inatReview';

/** @param {string} key @returns {InatReview|null} */
function readInatReview(key) {
  if (!key) return null;
  try {
    const review = JSON.parse(sessionStorage.getItem(reviewKey) || 'null');
    return review?.key === key && Array.isArray(review.items) ? review : null;
  } catch { return null; }
}

/** @param {Omit<InatReview,'key'>} review */
export function editInatReview(review) {
  const item = review.items[review.index];
  if (!item?.publication_recipe) return;
  const key = crypto.getRandomValues(new Uint32Array(4)).join('-');
  sessionStorage.setItem(reviewKey, JSON.stringify({...review, key}));
  history.replaceState({...history.state, inatReview:key}, '');
  location.assign('/edit/' + item.photo_id + '#inat=' + key);
}

/** @param {string} key */
export function takeInatReview(key) {
  const review = readInatReview(key);
  if (review) sessionStorage.removeItem(reviewKey);
  return review;
}

/** @type {NavEditorNavigation} */
export var vireoEditNav = (function() {
  var LAST_KEY = 'vireo:lastPhoto';
  var NAV_KEY = 'vireo:editNav';
  var COPY_KEY = 'vireo:copiedRecipe';
  var COPY_PENDING_KEY = 'vireo:copiedRecipePending';
  /** @param {string} key */
  function storage(key) {
    return key === NAV_KEY || key === LAST_KEY ? sessionStorage : localStorage;
  }
  /** @template [T=unknown] @param {string} key @returns {T | null} */
  function read(key) {
    try { return JSON.parse(storage(key).getItem(key) || 'null'); }
    catch (_) { return null; }
  }
  /** @param {string} key @param {unknown} value */
  function write(key, value) {
    try {
      if (value == null) storage(key).removeItem(key);
      else storage(key).setItem(key, JSON.stringify(value));
    } catch {
      // A list too large for this tab must not leave an older order behind.
      if (key === NAV_KEY || key === LAST_KEY) {
        try { sessionStorage.removeItem(key); } catch { /* Storage disabled. */ }
      }
    }
  }
  /** @template T @param {() => T | Promise<T>} callback @returns {Promise<T>} */
  function withClipboardLock(callback) {
    if (navigator.locks && typeof navigator.locks.request === 'function') {
      return navigator.locks.request('vireo:editClipboard', callback);
    }
    return Promise.resolve().then(callback);
  }
  return {
    getInatDraft: function(id) {
      const key = new URLSearchParams(location.hash.slice(1)).get('inat');
      if (!key) return null;
      const review = readInatReview(key);
      const item = review?.items[review.index];
      return item?.photo_id === id ? item.publication_recipe || null : null;
    },
    setLastPhoto: function(id) {
      var n = Number(id);
      if (Number.isFinite(n) && n > 0) write(LAST_KEY, n);
    },
    getLastPhoto: function() {
      var n = Number(read(LAST_KEY));
      return Number.isFinite(n) && n > 0 ? n : null;
    },
    setList: function(photoList, currentId) {
      var ids = (photoList || [])
        .map(function(p) { return Number(p && typeof p === 'object' && p.id != null ? p.id : p); })
        .filter(function(n) { return Number.isFinite(n) && n > 0; });
      if (ids.length > 1) write(NAV_KEY, {ids: ids, from: Number(currentId) || null});
      else write(NAV_KEY, null);
    },
    getList: function() {
      /** @type {{ids?: number[]} | null} */ var nav = read(NAV_KEY);
      return nav && Array.isArray(nav.ids) ? nav.ids : null;
    },
    setCopiedRecipe: function(recipe, meta) {
      return withClipboardLock(function() {
        write(COPY_PENDING_KEY, null);
        if (!recipe || typeof recipe !== 'object') { write(COPY_KEY, null); return; }
        write(COPY_KEY, {recipe: recipe, unsaved: meta?.unsaved, source: (meta && meta.source) || null, at: (meta && meta.at) || null});
      });
    },
    beginCopiedRecipe: function() {
      return withClipboardLock(function() {
        var token = String(Date.now()) + ':' + Math.random().toString(36).slice(2);
        write(COPY_PENDING_KEY, token);
        return token;
      });
    },
    isCopiedRecipeCurrent: function(token) {
      return !!token && read(COPY_PENDING_KEY) === token;
    },
    setCopiedRecipeIfCurrent: function(recipe, meta, token) {
      return withClipboardLock(function() {
        if (!token || read(COPY_PENDING_KEY) !== token) return false;
        write(COPY_PENDING_KEY, null);
        if (!recipe || typeof recipe !== 'object') {
          write(COPY_KEY, null);
          return true;
        }
        write(COPY_KEY, {recipe: recipe, unsaved: meta?.unsaved, source: (meta && meta.source) || null, at: (meta && meta.at) || null});
        return true;
      });
    },
    cancelCopiedRecipe: function(token) {
      return withClipboardLock(function() {
        if (!token || read(COPY_PENDING_KEY) !== token) return false;
        write(COPY_PENDING_KEY, null);
        return true;
      });
    },
    getCopiedRecipe: function() { return read(COPY_KEY); },
    // Clear photo IDs that can go stale. Copied slider and crop settings
    // have no photo IDs and can stay.
    clearWorkspaceScopedCursors: function() {
      try { sessionStorage.removeItem(reviewKey); } catch { /* Storage disabled. */ }
      write(LAST_KEY, null);
      write(NAV_KEY, null);
    },
  };
})();
