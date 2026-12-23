export function editNavigation() { return window.vireoEditNav; }
export const createDateOrder = window.createDateOrder;

/** @typedef {Record<string, any>} Data */
/** @param {string} path @param {Data} [body] @param {AbortSignal} [signal] */
export async function request(path, body, signal) {
  const response = await fetch('/api/' + path, {signal, ...(body ? {
    method:'POST', headers:{'Content-Type':'application/json'}, body:JSON.stringify(body),
  } : {})});
  const data = await response.json();
  if (!response.ok) throw new Error(data.error || 'Request failed');
  return data;
}
