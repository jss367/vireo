// Folders and history page state. ES module: the page's other modules import `state`
// and read and write its fields; nothing here is a global.

import { safeFetch } from './shared.js';

export const state = {
  /** The library's folders by id, from the last folder render. @type {Record<number, LibraryFolder>} */
  foldersById: {},
};

/** @param {string} id */
export function byId(id) {
  return /** @type {HTMLElement} */ (document.getElementById(id));
}

/** The library (`/api/catalog`). @returns {Promise<LibraryCatalog>} */
export function fetchCatalog() {
  return safeFetch('/api/catalog', {}, { toast: false });
}
