// Website edits a copy of the source. Picking a published site must leave
// the tab's Browse view and the site's saved definition intact.
import {bindAxes,button,choicePath,drawSavedViews,el,failure,request,taxonChip} from './shared.js';

/** @typedef {Record<string, any>} Data */
/** @param {Data} catalog @param {(id:number)=>void} select @param {(scope:Data)=>void} refine */
export function bindSourceSidebar(catalog,select,refine) {
  const labels = new Map(/** @type {[string,string][]} */ ([]));
  let controller = new AbortController();
  /** @type {Data|null} */ let scope = null;
  const bar = el('refinements');
  const saved = () => drawSavedViews(catalog,scope?.saved_id,select);
  el('findViews').addEventListener('input',saved);

  /** @param {string} axis @param {Data|null} choice @param {string} [label] */
  function choose(axis,choice,label='') {
    if (!scope) return;
    const next = structuredClone(scope);
    if (choice) next.view.choices[axis] = choice;
    else delete next.view.choices[axis];
    labels.set(axis,label);
    refine(next);
  }
  function chips() {
    bar.replaceChildren();
    if (!scope) return;
    for (const [axis,choice] of Object.entries(/** @type {Data} */ (scope.view.choices))) {
      const label = labels.get(axis);
      const title = axis === 'species'
        ? taxonChip(choice.op,label)
        : axis + ' · ' + (label || String(choice.id));
      const chip = button(title + ' ×', () => choose(axis,null));
      chip.title = choicePath(axis,label);
      bar.append(chip);
    }
    if (scope.saved_id || bar.childElementCount || scope.view.rules || scope.view.visual || scope.view.source.id) {
      bar.append(button('Show all photos', () => select(0)));
    }
  }
  const refresh = bindAxes({
    sessionKey:()=> 'vireo.library.' + catalog.catalog, labels, choose, chips,
    read:()=>scope && {scope,signal:controller.signal},
  });

  /** @param {Data|null} source @param {boolean} modified */
  return async (source,modified) => {
    controller.abort();
    controller = new AbortController();
    const {signal} = controller;
    scope = null;
    el('viewError').hidden = true;
    el('viewAxes').inert = true;
    bar.replaceChildren();
    if (!modified) labels.clear();
    saved();
    if (!source) return;
    try {
      // A saved site's source may be a reference without its expanded rules.
      const view = source.view || (await request('library/resolve',{...source,preview:true},signal)).view;
      if (signal.aborted) return;
      scope = {...source,view:{...view,choices:view.choices || {}}};
      saved();
      chips();
      el('viewAxes').inert = false;
      refresh();
    } catch (error) {
      if (!signal.aborted) failure(error);
    }
  };
}
