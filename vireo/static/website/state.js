/**
 * @typedef {object} WebsiteState
 * @property {ReturnType<typeof setTimeout>|null} publishPreflightTimer
 * @property {number} publishPreflightSequence
 * @property {boolean} publishPreflightReady
 * @property {{id:string, done:boolean}|null} publishJob
 * @property {boolean} siteExportStarting
 * @property {VireoFolderBrowser|null} publishFolderBrowser
 *   The shared folder browser the publish and site-export pickers use, made
 *   by boot.js.
 */

/** @type {WebsiteState} */
export const state = {
  publishPreflightTimer: null,
  publishPreflightSequence: 0,
  publishPreflightReady: false,
  publishJob: null,
  siteExportStarting: false,
  publishFolderBrowser: null,
};

/** The shared folder browser; boot.js makes it before any picker can open. */
export function publishFolderBrowser() {
  if (!state.publishFolderBrowser) throw new Error('The Website folder browser is not ready');
  return state.publishFolderBrowser;
}
