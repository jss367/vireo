// Life List page state: the /api/life-list payload and its request sequence,
// per-species photo paging, the export column picks, and the explorer's drill, rank-view
// and leaf state. ES module: the page's other modules import `state` and read
// and write its fields; nothing here is a global.

/**
 * @typedef {object} LifeListState
 * @property {LifeData|null} currentData
 *   The /api/life-list payload, read by the filters, the cards and the
 *   lightbox listeners.
 * @property {number} lifeListLoadSeq
 *   Owned by loadLifeList(); a response for an older sequence is dropped.
 * @property {ReturnType<typeof setTimeout>|null} debounceTimer
 * @property {string|null} lifeListLightboxSpecies
 *   The species whose photos the lightbox is paging through.
 * @property {number|null} lifeListLightboxTaxonId
 *   The taxon identity, so shared common names page independently.
 * @property {Record<string,Promise<LifePhoto[]>>} lifeListLoadPromises
 *   One in-flight "more photos" page per species.
 * @property {Record<'species'|'photos',Record<string,boolean>|null>} lifeListExportColumnSelections
 * @property {{request: RequestInit, catalog: string}|null} library
 *   While embedded, every taxonomy request and photo link uses this view.
 * @property {LifeExplorer|null} explorerData
 *   Last payload from /api/life-list/explorer.
 * @property {LifeCrumb[]} explorerPath
 *   [{id,name,rank}] drill path from the class root down.
 * @property {LifeRankView|null} explorerRankView
 *   {rank,data,search,missingOnly,showAll} when the flat rank view is open.
 * @property {number} explorerViewReqId
 *   The explorer body's request token; a slower response is dropped.
 * @property {Record<number,LifeCrumb[]>} explorerSunburstLineage
 *   Node id -> root-to-node lineage.
 * @property {{species:LifeNode[]}|null} explorerLeafData
 *   Last species-leaf payload.
 * @property {LifeCrumb|null} explorerLeafGenus
 *   {id,name,rank} of the genus being shown.
 * @property {ReturnType<typeof setTimeout>|null} rankSearchTimer
 *   Debounce for the flat-view search input.
 * @property {boolean} explorerLoaded
 *   Lazy-load guard: the explorer is fetched once, on first open.
 */

/** @type {LifeListState} */
export const state = {
  currentData: null,
  lifeListLoadSeq: 0,
  debounceTimer: null,
  lifeListLightboxSpecies: null,
  lifeListLightboxTaxonId: null,
  lifeListLoadPromises: {},
  lifeListExportColumnSelections: {species: null, photos: null},
  library: null,
  explorerData: null,
  explorerPath: [],
  explorerRankView: null,
  explorerViewReqId: 0,
  explorerSunburstLineage: {},
  explorerLeafData: null,
  explorerLeafGenus: null,
  rankSearchTimer: null,
  explorerLoaded: false,
};
