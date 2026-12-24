export let dialogGeneration = 0;
let panelController = new AbortController();
export function panelSignal() { return panelController.signal; }
/** @param {string} id */
export function el(id) { return /** @type {HTMLElement} */ (document.getElementById(id)); }
/** @param {string} id */
export function input(id) { return /** @type {HTMLInputElement} */ (el(id)); }
/** @template {keyof HTMLElementTagNameMap} T @param {T} tag @param {string} [text] */
export function node(tag, text = '', cls = '') {
  const n = document.createElement(tag);
  n.textContent = text;
  if (cls) n.className = cls;
  return n;
}
/** @param {string} text @param {() => unknown} run */
export function button(text, run, cls = '') {
  const b = node('button', text, cls);
  b.type = 'button';
  b.addEventListener('click', () => Promise.resolve().then(run).catch(failure));
  return b;
}
/** @param {string} name @param {string[][]} options */
export function select(name, options) {
  const field = node('select');
  field.setAttribute('aria-label', name);
  for (const [key, label] of options) field.add(new Option(label, key));
  return field;
}
/** @param {string} placeholder @param {string} [value] */
export function entry(placeholder, value = '') {
  const field = node('input');
  field.placeholder = placeholder;
  field.setAttribute('aria-label', placeholder);
  field.value = value;
  return field;
}
export const dialog = /** @type {HTMLDialogElement} */ (el('viewDialog'));
export const modal = el('dialogBody');
export const results = el('viewResults');
export const errorBox = el('viewError');

/** @param {unknown} error */
export function failure(error) {
  if (error instanceof Error && error.name === 'AbortError') return;
  const box = dialog.open ? el('dialogError') : errorBox;
  box.hidden = false;
  box.textContent = error instanceof Error ? error.message : String(error);
}
// A photo transition keeps the outgoing view until its replacement is ready.
/** @param {string} [title] */
export function panel(title) {
  panelController.abort();
  panelController = new AbortController();
  if (title !== undefined) modal.replaceChildren(node('h2', title));
  else if (!dialog.open) modal.replaceChildren();
  el('dialogError').replaceChildren();
  if (!dialog.open) dialog.showModal();
  return ++dialogGeneration;
}
dialog.addEventListener('close', () => {
  if (dialog.open) return;
  panelController.abort();
  dialogGeneration++;
});
el('closeViewDialog').addEventListener('click', () => dialog.close());
