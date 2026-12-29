export const createDateOrder = window.createDateOrder;
export const browseForFolder = window.browseForFolder;
/** Opens Help scrolled to one of its categories. @param {string} category */
export function openHelp(category) { window.openHelpModal(category); }

/** @typedef {Record<string, any>} Data */
/** @param {string} path @param {Data} [body] @param {AbortSignal} [signal] @param {Record<string,string>} [headers] */
export async function request(path, body, signal, headers) {
  const response = await fetch('/api/' + path, {signal, ...(body ? {
    method:'POST', headers:{'Content-Type':'application/json', ...headers}, body:JSON.stringify(body),
  } : {})});
  const data = await response.json();
  if (!response.ok) throw Object.assign(new Error(data.error || 'Request failed'), {code:data.code});
  return data;
}

export const {postOperation} = window.vireoOperations;
