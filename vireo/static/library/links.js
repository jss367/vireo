// Addresses other pages open the Library with: /library?filters=…,
// ?keyword=…, ?location_status=…, ?folder_id=… and ?collection_id=….
// The filter bar reads the filters, so a link means the same on every page.

/** @typedef {Record<string, any>} Data */

/** @param {URLSearchParams} query @param {string} name */
function identifier(query, name) {
  if (!query.has(name)) return 0;
  const id = Number(query.get(name));
  // Opening the whole library here would show photos the link left out.
  if (!Number.isSafeInteger(id) || id <= 0) throw new Error('This link names an invalid ' + name.replace('_id','') + '.');
  return id;
}

/**
 * The view an address names, or null when it names none.
 * @param {URLSearchParams} query @param {Data} view an empty view of the library
 * @returns {{view:any, collection_id?:number}|null}
 */
export function linkedScope(query, view) {
  const folder = identifier(query,'folder_id');
  const collection = identifier(query,'collection_id');
  const filters = window.VireoFilter.linkedFilters(query);
  if (!folder && !collection && !filters) return null;
  if (filters?.root.rules.length) view.rules = [{...filters.root,_library_filters:true}];
  if (filters?.visual) view.visual = filters.visual;
  if (folder) view.choices.folders = {id:folder,op:'under'};
  return collection ? {view,collection_id:collection} : {view};
}
