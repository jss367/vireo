// Measuring the species whose website photo was picked without measurements.
// The server chooses the photos and the stages; this asks first, then starts
// the Process run the plan described.

import {confirmInPage, jobLink, safeFetch} from './shared.js';

// How many left-out species the question names.
const NAMED = 5;

/** @template T @param {string} url @param {object} body @returns {Promise<T>} */
function post(url, body) {
  return safeFetch(url, {
    method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify(body),
  }, {toast: false});
}

/** @param {number} count @param {string} noun */
function counted(count, noun) {
  return count.toLocaleString() + ' ' + noun + (count === 1 ? '' : 's');
}

/** @param {string[]} names @param {string} reason @returns {string[]} */
function unable(names, reason) {
  if (!names.length) return [];
  const more = names.length - NAMED;
  return [(names.length === 1 ? '1 species' : names.length.toLocaleString() + ' species') + ' left out: ' + reason + ' ('
    + names.slice(0, NAMED).join(', ') + (more > 0 ? ' and ' + more.toLocaleString() + ' more' : '') + ')'];
}

/** @param {WebsiteContenders} found @returns {string[]} */
export function leftOut(found) {
  return [
    ...unable(found.no_animal, 'Vireo has not located an animal in their photos. Run Process with species identification first'),
    ...unable(found.offline, 'their photos are in folders Vireo can’t reach now'),
  ];
}

/** @param {WebsiteContenders} found @param {string|null|undefined} timeHint */
export function measureQuestion(found, timeHint) {
  return {
    title: 'Measure ' + counted(found.photo_ids.length, 'photo') + '?',
    message: 'Vireo outlines the animal and measures its sharpness on the likeliest photos of '
      + (found.species === 1 ? '1 species' : found.species.toLocaleString() + ' species')
      + '. Species names, flags and edits stay as they are.' + (timeHint ? '\n\n' + timeHint : ''),
    details: leftOut(found),
    confirmLabel: 'Measure photos',
  };
}

/** @param {object} request The publish request. @param {HTMLElement} status */
async function measure(request, status) {
  status.textContent = 'Choosing photos to measure…';
  /** @type {WebsiteContenders} */ const found = await post('/api/website/contenders', request);
  if (!found.photo_ids.length) {
    status.textContent = ['No photos can be measured now.', ...leftOut(found)].join(' ');
    return;
  }
  const body = {...found.process, photo_ids: found.photo_ids};
  /** @type {WebsiteProcessPlan} */ const plan = await post('/api/pipeline/plan', {...body, describe_run: true});
  status.textContent = '';
  if (!await confirmInPage(measureQuestion(found, plan.time_hint))) return;
  status.textContent = 'Starting…';
  /** @type {{job_id: string}} */ const job = await post('/api/jobs/pipeline', {...body, expected_run: plan.run});
  jobLink('publishCheckJob', 'pipeline', job.job_id);
  status.textContent = 'Measuring ' + counted(found.photo_ids.length, 'photo')
    + '. When the job finishes, reload this page to see the new choices.';
}

/**
 * Add the button under the list of unmeasured species.
 * @param {HTMLElement} parent @param {() => object} request Builds the publish request when pressed.
 */
export function offerMeasuring(parent, request) {
  const row = document.createElement('div');
  const button = document.createElement('button');
  const status = document.createElement('span');
  button.type = 'button';
  button.className = 'btn';
  button.id = 'measureContenders';
  button.textContent = 'Measure their best photos…';
  status.setAttribute('role', 'status');
  button.addEventListener('click', async () => {
    button.disabled = true;
    try {
      await measure(request(), status);
    } catch (error) {
      status.textContent = 'Could not start measuring: ' + (error instanceof Error ? error.message : String(error));
    } finally {
      button.disabled = false;
    }
  });
  row.append(button, ' ', status);
  parent.append(row);
}
