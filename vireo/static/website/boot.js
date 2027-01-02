import {initializeSource} from './source.js';
import { state } from './state.js';
import {
  bindPublishFields, browsePublishDest, createPublishFolderBrowser, openPublishedSite, previewCover,
  loadPublishTiming, publishSettingsChanged, revealPublishedSite, startPublishSite,
} from './publish.js';
import {
  bindSiteExportEscape, browseSiteExportDest, closeSiteExportModal, openSiteExportModal, startSiteExport,
} from './site-export.js';

/** @type {Record<string, (event: Event) => unknown>} */
const handlers = {
  browsePublishDest, openPublishedSite, previewCover, publishSettingsChanged,
  revealPublishedSite, startPublishSite, browseSiteExportDest, closeSiteExportModal,
  openSiteExportModal, startSiteExport,
  siteExportBackdrop(event) {
    if (event.target === event.currentTarget) closeSiteExportModal();
  },
};

state.publishFolderBrowser = createPublishFolderBrowser();
bindPublishFields();
bindSiteExportEscape();
document.querySelectorAll('[data-site-on]').forEach(function(node) {
  const [event, name] = (node.getAttribute('data-site-on') || '').split(':');
  const handler = handlers[name || ''];
  if (!event || !handler) throw new Error('Unknown website control: ' + name);
  node.addEventListener(event, handler);
});
void initializeSource(publishSettingsChanged);
void loadPublishTiming().catch(() => {
  // Immediate publishing remains available if the job list cannot load.
  const timing = document.getElementById('publishTiming');
  if (timing) {
    timing.hidden = false;
    timing.append('Could not load jobs. Reload to queue this export.');
  }
});
