import { refreshAfterPinChange } from './location.js';
import { getBrowseSelection } from './selection.js';
import { closePinEditor, openPinEditor, safeFetch, showToast } from './shared.js';

export { closePinEditor as closePhotoPins };

/** @param {number[]} ids @param {Element|null} [opener] */
export function openPhotoPins(ids, opener) {
  return openPinEditor(ids, {
    thumbnail: id => '/thumbnails/' + id + '.jpg',
    post: (action, body) => safeFetch('/api/location-review/pins/' + action, {
      method:'POST', headers:{'Content-Type':'application/json'}, body:JSON.stringify(body),
    }, {toast:false}),
    saved: (targets, message) => {
      showToast(message, 'success');
      return refreshAfterPinChange(targets);
    },
  }, opener);
}

export function bindPhotoPins() {
  document.getElementById('pinOpen')?.addEventListener('click', () => openPhotoPins(getBrowseSelection()));
}
