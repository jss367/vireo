// Page state: the loaded results and photo map, the burst sessions and the
// active queue, the staged decisions for the open burst, and the zoom state.
// ES module; other modules write fields of `rapid`, never rebind it.

/** @type {RapidState} */
export var rapid = {
  results: null,
  photoMap: {},
  allSessions: [],
  sessions: [],
  sessionIndex: -1,
  items: [],
  picks: new Set(),
  rejects: new Set(),
  reviewed: new Set(),
  touched: new Set(),
  initialFlags: {},
  initialSpeciesKeywords: {},
  keywordStateSpecies: '',
  initialSpecies: '',
  history: [],
  currentIndex: -1,
  seeded: false,
  applying: false,
  loadError: false,
  historyRefreshFailed: false,
  zoomed: false,
  zoomPhotoId: null,
  zoomAnchor: null,
  zoomDrag: null,
  suppressZoomClick: false,
  // Bumped on each openSession; drops stale /group/state responses
  // when the user switches bursts before the previous fetch resolves.
  openToken: 0,
  queue: {
    filter: 'needs-species',
    includeRejected: false,
    multiOnly: false,
  },
  queuePromptResolve: null,
};

/** @type {Record<string,{label:string;empty:string}> & {all:{label:string;empty:string}}} */
export var QUEUE_FILTERS = {
  'needs-species': { label: 'Needs species', empty: 'No bursts need species review.' },
  'needs-culling': { label: 'Needs culling', empty: 'No bursts need culling review.' },
  'unreviewed': { label: 'Unreviewed', empty: 'No unreviewed bursts.' },
  later: { label: 'For later', empty: 'No bursts set aside. Choose For later on a frame and apply your decisions.' },
  'review-picks': { label: 'Review picks', empty: 'No reviewed picks yet.' },
  'all': { label: 'All', empty: 'No bursts to review. Group photos in Process Review to stage picks and rejects here.' },
};
