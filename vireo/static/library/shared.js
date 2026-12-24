export function editNavigation() { return window.vireoEditNav; }
export const createDateOrder = window.createDateOrder;

/** @typedef {Record<string, any>} Data */
/** @param {string} path @param {Data} [body] @param {AbortSignal} [signal] @param {Record<string,string>} [headers] */
export async function request(path, body, signal, headers) {
  const response = await fetch('/api/' + path, {signal, ...(body ? {
    method:'POST', headers:{'Content-Type':'application/json', ...headers}, body:JSON.stringify(body),
  } : {})});
  const data = await response.json();
  if (!response.ok) throw new Error(data.error || 'Request failed');
  return data;
}

export function undo() { return window.doUndo(); }
export function redo() { return window.doRedo(); }

const defaults = window.vireoShortcutDefaults('browse');
/** @param {string} name */
export function binding(name) { return window._vireoShortcuts?.browse?.[name] ?? defaults[name] ?? ''; }
