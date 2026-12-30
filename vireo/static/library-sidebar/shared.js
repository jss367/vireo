export const createDateOrder = window.createDateOrder;
export const browseForFolder = window.browseForFolder;

/** @param {string} op @param {string} [label] */
export function taxonChip(op,label) {
  if (!label) return 'Taxon filter';
  return op === 'unassigned' ? label : 'Taxon: ' + label;
}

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
