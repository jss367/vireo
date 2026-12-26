// The Process page's boundary with the shared navbar, vireo-utils.js,
// vireo-eta.js, pipeline-messages.js and the page-hook registry. Page modules import these
// names from here instead of reaching for globals, so this file is the one
// list of what the page uses from shared code.
//
// The forwarders look the global up at call time, as a classic script does,
// so one replaced at runtime (tests stub safeFetch) is still the one called,
// and a shared function that may be absent keeps its guard here. The helpers
// from vireo-utils.js are pure and loaded first by _navbar.html, so they are
// bound once.
// ES module.

export const escapeHtml = window.escapeHtml;
export const formatBytes = window.formatBytes;

/** The navbar's safeFetch, typed per endpoint this page reads (pipeline.d.ts). */
export const safeFetch = /** @type {PipelineSafeFetch} */ (
  /** @param {string} url @param {RequestInit=} init @param {{toast?: boolean}=} options */
  function(url, init, options) { return window.safeFetch(url, init, options); }
);

/**
 * The navbar's job-stream reader.
 * @param {string} url @param {PipelineStreamCallbacks} callbacks
 */
export function safeEventSource(url, callbacks) {
  return window.safeEventSource(url, callbacks);
}

/** @param {string} message @param {string=} kind */
export function showToast(message, kind) {
  if (typeof window.showToast === 'function') window.showToast(message, kind);
}

/** 'smooth', or 'auto' when the user asked for reduced motion. */
export function preferredScrollBehavior() {
  return window.preferredScrollBehavior();
}

/** @param {VireoEtaProgress} progress */
export function phaseEstimate(progress) {
  return window.VireoEta.phaseEstimate(progress);
}

/** A compact duration range (vireo-eta.js). @param {[number, number]} bounds */
export function estimateRange(bounds) {
  return window.VireoEta.estimateRange(bounds);
}

/**
 * A finished run's messages sorted into failures and notes
 * (pipeline-messages.js, which the template loads before the page's modules).
 * @param {string[]=} errors @param {string[]=} notes
 */
export function splitPipelineMessages(errors, notes) {
  return window.splitPipelineMessages(errors, notes);
}

/**
 * Hand the page hooks the shared navbar calls to the page-hook registry
 * (vireo-page-hooks.js). `test_module_pages.py` holds the names registered to
 * the page's `pageHooks` in frontend-module-pages.json.
 *
 * @param {VireoPageHooks} hooks
 */
export function registerPageHooks(hooks) {
  window.Vireo.registerPageHooks(hooks);
}

export {processEditor} from '../process-settings/fields.js';
