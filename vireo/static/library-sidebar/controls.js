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

/** @param {HTMLElement} handle @param {HTMLElement} pane
 * @param {{storage:string, max:()=>number, apply:(value:string)=>void, direction?:number, collapse?:()=>void}} options */
export function bindDivider(handle, pane, {storage, max, apply, direction = 1, collapse}) {
  const horizontal = handle.getAttribute('aria-orientation') === 'horizontal';
  const decrease = horizontal ? 'ArrowUp' : 'ArrowLeft';
  const increase = horizontal ? 'ArrowDown' : 'ArrowRight';
  const size = () => horizontal ? pane.offsetHeight : pane.offsetWidth;
  const min = Number(handle.getAttribute('aria-valuemin'));
  /** @param {number} value */
  const clamp = value => Math.min(max(), Math.max(min, value));
  let preferred = Number(localStorage.getItem(storage));
  let applied = '';

  function layout() {
    if (handle.offsetParent === null) return;
    const value = preferred ? clamp(preferred) + 'px' : '';
    if (applied !== value) {
      applied = value;
      apply(value);
    }
    handle.setAttribute('aria-valuemax',String(max()));
    handle.setAttribute('aria-valuenow',String(size()));
  }

  /** @param {number} next */
  function resize(next) {
    preferred = clamp(next);
    layout();
  }
  function persist() { localStorage.setItem(storage, String(preferred)); }

  /** @param {PointerEvent} event */
  const position = event => direction * (horizontal ? event.clientY : event.clientX);
  let start = 0;
  handle.addEventListener('pointerdown', event => {
    if (event.button || !event.isPrimary) return;
    // Pointer capture routes moves to the divider, but WebKit can still
    // start a text selection. Keep keyboard focus when canceling that default.
    event.preventDefault();
    handle.focus({preventScroll:true});
    handle.setPointerCapture(event.pointerId);
    start = size() - position(event);
  });
  handle.addEventListener('pointermove', event => {
    if (handle.hasPointerCapture(event.pointerId)) resize(start + position(event));
  });
  handle.addEventListener('lostpointercapture',persist);
  function reset() {
    preferred = 0;
    layout();
    localStorage.removeItem(storage);
  }
  handle.addEventListener('dblclick', collapse ?? reset);
  handle.addEventListener('keydown', event => {
    if (collapse && event.key === 'Enter') {
      event.preventDefault();
      reset();
      return;
    }
    const step = event.shiftKey ? 50 : 10;
    if (event.key === decrease) resize(size() - step * direction);
    else if (event.key === increase) resize(size() + step * direction);
    else if (event.key === 'Home') resize(min);
    else if (event.key === 'End') resize(max());
    else return;
    event.preventDefault();
    persist();
  });

  layout();
  return layout;
}
