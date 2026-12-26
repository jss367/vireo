// "What counts as identified?": the library's subject types.
// ES module.

import { byId } from './state.js';
import { safeFetch } from './shared.js';

function subjectTypeBoxes() {
  return /** @type {HTMLInputElement[]} */ (Array.from(document.querySelectorAll('input[data-subject-type]')));
}

const controls = /** @type {HTMLFieldSetElement} */ (byId('subjectTypesContent'));
const status = byId('subjectTypesStatus');
const retry = byId('retrySubjectTypes');

export async function loadSubjectTypes() {
  // Read the effective subject_types (global defaults merged with library
  // overrides) so checkboxes match the actual current behavior.
  // An empty list disables the identified filter. Never offer the initial
  // unchecked boxes as a choice before the effective settings arrive.
  controls.disabled = true;
  retry.hidden = true;
  status.textContent = 'Loading identification settings…';
  try {
    const resp = /** @type {{types?: string[]} | null} */ (await safeFetch('/api/catalog/subject-types', {}, {toast:false}));
    if (!Array.isArray(resp?.types)) throw new Error('Missing identification settings');
    const current = new Set(resp.types);
    for (const cb of subjectTypeBoxes()) cb.checked = current.has(cb.dataset.subjectType || '');
    status.textContent = '';
    controls.disabled = false;
  } catch {
    status.textContent = 'Could not load identification settings.';
    retry.hidden = false;
  }
}

export async function saveSubjectTypes() {
  if (controls.disabled) return;
  controls.disabled = true;
  const types = subjectTypeBoxes()
    .filter(function(cb) { return cb.checked; })
    .map(function(cb) { return cb.dataset.subjectType; });
  status.textContent = 'Saving...';
  try {
    await safeFetch('/api/catalog/subject-types', {
      method: 'PUT',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ types: types }),
    });
    status.textContent = 'Saved.';
  } catch (e) {
    status.textContent = e instanceof Error && e.message ? e.message : 'Could not save identification settings.';
  } finally {
    controls.disabled = false;
  }
}
