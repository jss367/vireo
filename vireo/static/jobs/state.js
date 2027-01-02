// Jobs page state: job lists, the selection, polling, and per-step UI state.
// ES module: the page's other modules import `state` and read and write its
// fields; nothing here is a global.

/**
 * @typedef {{collapsed?: boolean, sourceIndex?: number, leaves: string[]}} StepView
 * @typedef {object} JobsState
 * @property {Set<string>} restarting
 * @property {boolean} controlling
 * @property {JobsRow[]} activeJobs
 * @property {JobsPlan[]} plannedJobs
 * @property {JobsFollowUp[]} followUps
 * @property {boolean} plansUnavailable
 * @property {JobsRow[]} historyJobs
 * @property {number} historyLimit
 * @property {boolean} hasOlderHistory
 * @property {string | null} selectedJobId
 * @property {string | null} selectedSource
 * @property {Record<'active'|'history', JobsPollLane>} jobsPollState
 *   Active jobs and history refresh independently. A new explicit refresh
 *   retires its lane's older request; scheduled polls wait for that lane to
 *   settle.
 * @property {string | null} pendingLinkedJobId
 *   The `?job=X` URL parameter kept across failed polls so a transient
 *   first-snapshot failure does not abandon the selection. Each successful
 *   poll retries resolution; a job selection or view change clears it.
 * @property {string | null} historyRefreshSelectionId
 * @property {EventSource | null} sseSource
 * @property {Map<string, Map<string, StepView>>} stepViews
 * @property {Record<string, boolean>} cancellingJobIds
 *   Job ids the user has clicked Cancel on but the server hasn't yet moved
 *   out of the active list. Tracked here so subsequent renders (every 2s
 *   poll) keep showing the optimistic "Cancelling…" state instead of
 *   reverting to a fresh "Cancel" button.
 * @property {Record<string, {pending?: boolean; jobId?: string}>} inPlaceRestarts
 *   Pending restart controls, preserved across polling redraws.
 * @property {Record<string, boolean>} pendingImportRetries
 * @property {Record<string, JobsSourceCleanup>} sourceCleanupReviews
 *   Original-folder cleanup after a date-organized move, per job.
 * @property {number | null} activeWsId
 * @property {Record<number, string>} workspaceNames
 * @property {string} currentView
 *   'active', 'queue', 'history', or a job id.
 */

/** @returns {JobsPollLane} */
function pollLane() {
  return {generation: 0, pending: false, loaded: false, error: false, errorDetail: '', controller: null};
}

/** @type {JobsState} */
export const state = {
  restarting: new Set(),
  controlling: false,
  activeJobs: [],
  plannedJobs: [],
  followUps: [],
  plansUnavailable: false,
  historyJobs: [],
  historyLimit: 100,
  hasOlderHistory: false,
  selectedJobId: null,
  selectedSource: null,
  jobsPollState: {active: pollLane(), history: pollLane()},
  pendingLinkedJobId: null,
  historyRefreshSelectionId: null,
  sseSource: null,
  stepViews: new Map(),
  cancellingJobIds: {},
  inPlaceRestarts: {},
  pendingImportRetries: {},
  sourceCleanupReviews: {},
  activeWsId: null,
  workspaceNames: {},
  currentView: 'active',
};

export const LEAF_MAX = 20;

/** Step ids like "scan" are unique only within a job.
 * @param {string} jobId @param {string} stepId @returns {StepView}
 */
export function stepView(jobId, stepId) {
  let steps = state.stepViews.get(jobId);
  if (!steps) {
    steps = new Map();
    state.stepViews.set(jobId, steps);
  }
  let view = steps.get(stepId);
  if (!view) {
    view = {leaves: []};
    steps.set(stepId, view);
  }
  return view;
}

export function pruneStepViews() {
  const shown = new Set([...state.activeJobs, ...state.historyJobs].map(job => job.id));
  for (const id of state.stepViews.keys()) {
    if (!shown.has(id)) state.stepViews.delete(id);
  }
}

/** Require a template-owned element and verify its DOM interface.
 * @template {Element} T
 * @param {string} id
 * @param {{new (...args: never[]): T}} constructor
 * @returns {T}
 */
export function jobsElement(id, constructor) {
  var element = document.getElementById(id);
  if (!(element instanceof constructor)) throw new Error('Missing Jobs element: ' + id);
  return element;
}
