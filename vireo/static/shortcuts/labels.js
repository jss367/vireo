import { BINDINGS, INHERITED, PHOTO_SCOPES, FIXED, RESERVED, HISTORY } from './commands.js';
// The editable shortcuts: each context's title and action labels, and the
// default binding of every action.
// ES module.

/** @type {Record<string, Record<string, string>>} */
export const SHORTCUT_LABELS = {
  navigation: {
    _title: 'Navigation',
    import: 'Go to Import',
    pipeline: 'Go to Process',
    jobs: 'Go to Jobs',
    pipeline_review: 'Go to Review by encounter',
    pipeline_rapid_review: 'Go to Review queues',
    review: 'Go to Identify',
    cull: 'Go to Cull',
    misses: 'Go to Possible misses',
    highlights: 'Go to Highlights',
    website: 'Go to Website',
    inaturalist: 'Go to iNaturalist',
    browse: 'Go to Browse',
    edit: 'Go to Edit',
    map: 'Go to Map',
    location_review: 'Go to Review Photo Locations',
    dashboard: 'Go to Dashboard',
    storage: 'Go to Storage',
    audit: 'Go to Audit',
    card_cleanup: 'Go to Card cleanup',
    move: 'Go to Organize',
    id_conflicts: 'Go to ID Conflicts',
    settings: 'Go to Settings',
    library_tools: 'Go to Folders and history',
    lightroom: 'Go to Lightroom',
    shortcuts: 'Go to Shortcuts',
    keywords: 'Go to Keywords',
    duplicates: 'Go to Duplicates',
    system_health: 'Go to System Health',
    logs: 'Go to Logs',
  },
  review: {
    _title: 'Identify',
    accept: 'Accept prediction',
    reject: 'Reject prediction',
    skip_pending: 'Skip for now (keep pending)',
  },
  pipeline_rapid_review: {
    _title: 'Review queues',
    pick: 'Stage pick and advance',
    reject: 'Stage rejection and advance',
    forward: 'Next photo', previous: 'Previous photo',
    leave: 'Set aside for later and advance', undo: 'Undo last decision',
    clear: 'Clear staged decision without advancing',
    apply: 'Apply staged changes',
    applyNext: 'Apply and open the next burst',
    previousBurst: 'Previous burst', nextBurst: 'Next burst',
    grid: 'Show grid', pair: 'Compare two frames', single: 'Show one frame', eyes: 'Toggle eye alignment',
    exit: 'Return to encounters',
    zoom: 'Toggle zoom',
  },
  browse: {
    _title: 'Photo shortcuts',
    rate_0: 'Clear rating',
    clear_grid: 'Clear rating in grid only (optional alias)',
    rate_1: 'Rate 1',
    rate_2: 'Rate 2',
    rate_3: 'Rate 3',
    rate_4: 'Rate 4',
    rate_5: 'Rate 5',
    flag: 'Pick photo',
    reject: 'Reject photo',
    unflag: 'Clear flag',
    undo: 'Undo last action',
    redo: 'Redo last undo',
    select_all: 'Select all photos',
    compare: 'Compare selected photos in pairs',
    zoom: 'Toggle zoom',
    toggle_boxes: 'Toggle detection boxes (lightbox)',
    toggle_ui: 'Toggle panels or photo controls',
    color_red: 'Color label: Red',
    color_yellow: 'Color label: Yellow',
    color_green: 'Color label: Green',
    color_blue: 'Color label: Blue',
  },
};

/** @type {Record<string,Record<string,string | undefined>>} */
export const SHORTCUT_DEFAULTS = BINDINGS;

/** A context's default bindings, copied so edits never touch the defaults. @param {string} ctx */
export function defaultsFor(ctx) {
  return /** @type {Record<string, string>} */ (JSON.parse(JSON.stringify(SHORTCUT_DEFAULTS[ctx] || {})));
}

/** Review queues inherits these photo actions unless a legacy customization overrides one.
 * @type {Record<string,string>} */
export const RAPID_SHARED = INHERITED;

/** @param {Record<string,Record<string,string | undefined>>} shortcuts */
export function effectiveRapidBindings(shortcuts) {
  const rapid = {...SHORTCUT_DEFAULTS.pipeline_rapid_review};
  for (const [action, shared] of Object.entries(RAPID_SHARED)) {
    rapid[action] = photoKey(shortcuts.browse, shared);
  }
  const bindings = {...rapid, ...shortcuts.pipeline_rapid_review};
  for (const id of ['apply', 'applyNext']) if (bindings[id] === 'enter') bindings[id] = '';
  return bindings;
}

// Mirrored by the desktop Tools menu. The shortcut editor and native
// command bridge must also agree when the OS consumes the key first.
export const RUN_PROCESS_KEY = 'ctrl+shift+p';

/** An empty string is an explicit unassignment, including in inherited views.
 * @param {Record<string, string | undefined> | undefined} browse @param {string} action */
export function photoKey(browse, action) {
  return browse?.[action] ?? SHORTCUT_DEFAULTS.browse?.[action] ?? '';
}

/** @param {boolean} staged */
export function photoFlagTitles(staged) {
  return staged
    ? {pick: 'Stage photo as pick', reject: 'Stage photo rejection', clear: 'Clear staged decision'}
    : {pick: 'Save photo as pick', reject: 'Reject photo immediately', clear: 'Clear saved flag'};
}

/** @type {Record<string,string>} */
export const SCOPE_LABELS = {
  global:'General', desktop:'Desktop menu', navigation:'Go to page', grid:'Browse grid',
  viewer:'Browse viewer', lightbox:'Lightbox', misses:'Possible misses', burst:'Burst review',
  inspector:'Encounter photo inspector', cull:'Cull inspection', editor:'Photo editor',
  compare:'Compare', highlights:'Highlights suggestions', review:'Identify', pipeline_rapid_review:'Review queues',
};

/** @typedef {Record<string,Record<string,string | undefined>>} Bindings */
/** @param {string} ctx @param {string} action */
export function scopes(ctx, action) {
  if (ctx !== 'browse') return [ctx];
  return (/** @type {Record<string,string>} */ (PHOTO_SCOPES)[action] || '').split(' ');
}

/** Every row describes one effective shortcut on one surface, including inheritance.
 * @param {Bindings} config */
export function commandRows(config) {
  /** @type {{scope:string, label:string, key:string, ctx:string, action:string}[]} */
  const rows = [];
  for (const [views, keys, label] of FIXED) {
    for (const scope of views.split(' ')) rows.push({scope, key: keys, label, ctx:'', action:''});
  }
  for (const [ctx, labels] of Object.entries(SHORTCUT_LABELS)) {
    const values = ctx === 'pipeline_rapid_review' ? effectiveRapidBindings(config) :
      {...SHORTCUT_DEFAULTS[ctx], ...config[ctx]};
    for (const [action, title] of Object.entries(labels)) {
      const key = values[action];
      if (action === '_title' || !key) continue;
      for (const scope of scopes(ctx, action)) {
        const staged = scope === 'burst' || scope === 'cull';
        const titles = photoFlagTitles(staged);
        let label = title;
        if (ctx === 'browse') {
          if (action === 'toggle_ui' && scope === 'viewer') label = 'Toggle controls in fullscreen';
          if (action === 'flag') label = titles.pick;
          if (action === 'reject') label = titles.reject;
          if (action === 'unflag') label = scope === 'cull' ? 'Stage for review' : titles.clear;
        }
        rows.push({scope, key, label, ctx, action});
      }
    }
  }
  return rows;
}

/** @param {string} ctx @param {string} action @param {string} value @param {Bindings} config
 * @param {(ctx:string,action:string)=>void} [onOwner] */
export function collision(ctx, action, value, config, onOwner) {
  const key = value.toLowerCase().replace(/^meta\+/, 'ctrl+');
  if (!key) return null;
  if (RESERVED.includes(key) || (key === 'ctrl+a' && action !== 'select_all')) return 'System shortcut';
  if (/(^|\+)arrow(up|down|left|right)$/.test(key) &&
      !['forward','previous','previousBurst','nextBurst'].includes(action)) return 'Arrow navigation';
  if (ctx === 'navigation' && !key.includes('+')) return 'Page navigation needs a modifier';
  const surfaces = scopes(ctx, action);
  const inherited = ctx === 'browse' && Object.keys(RAPID_SHARED).find(id =>
    RAPID_SHARED[id] === action && !(id in (config.pipeline_rapid_review || {})));
  if (inherited) surfaces.push('pipeline_rapid_review');
  for (const row of commandRows(config)) {
    if (row.ctx === ctx && row.action === action) continue;
    if (row.ctx === 'pipeline_rapid_review' && row.action === inherited) continue;
    if (!row.key.toLowerCase().replace(/^meta\+/, 'ctrl+').split(' ').includes(key)) continue;
    if (ctx !== 'navigation' && !['desktop','global','navigation',...surfaces].includes(row.scope)) continue;
    if (row.scope === 'global' && ((action === 'exit' && key === 'escape') ||
        /** @type {Record<string,string>} */ (HISTORY)[action] === key)) continue;
    if (row.ctx) onOwner?.(row.ctx, row.action);
    return SCOPE_LABELS[row.scope] + ' · ' + row.label;
  }
  return null;
}
