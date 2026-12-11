// The data attributes that name a rendered element's action and its arguments.
// rendered-actions.js runs the named action from one listener per container.
// ES module.

import { escapeAttr } from './shared.js';

/**
 * Attribute text, with a leading space, for markup the page renders: the
 * action `name` to run on `eventType` and that action's arguments. A nullish
 * argument is left off and reads back as null; `stop` makes the listener stop
 * the event's propagation before the action runs.
 *
 * @param {'click' | 'input' | 'keydown'} eventType
 * @param {string} name
 * @param {ReviewActionArgs} [args]
 */
export function renderedAction(eventType, name, args) {
  var html = ' data-pr-' + eventType + '="' + name + '"';
  Object.entries(args || {}).forEach(function(entry) {
    var value = entry[1];
    if (value == null || value === false) return;
    html += ' data-pr-' + entry[0] + '="' + escapeAttr(value === true ? '1' : String(value)) + '"';
  });
  return html;
}

/** @param {Element} el @param {keyof ReviewActionArgs} key @returns {string | null} */
export function actionText(el, key) {
  return el.getAttribute('data-pr-' + key);
}

/** @param {Element} el @param {keyof ReviewActionArgs} key @returns {number | null} */
export function actionNumber(el, key) {
  var raw = el.getAttribute('data-pr-' + key);
  return raw == null || raw === '' ? null : Number(raw);
}
