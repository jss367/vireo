// The editable shortcuts: each context's title and action labels, and the
// default binding of every action.
// ES module.

/** @type {Record<string, Record<string, string>>} */
export const SHORTCUT_LABELS = {
  navigation: {
    _title: 'Navigation',
    import: 'Go to Import',
    pipeline: 'Go to Process',
    pipeline_review: 'Go to Review by encounter',
    review: 'Go to Identify',
    cull: 'Go to Cull',
    browse: 'Go to Browse',
    map: 'Go to Map',
    dashboard: 'Go to Dashboard',
    storage: 'Go to Storage',
    audit: 'Go to Audit',
    id_conflicts: 'Go to ID Conflicts',
    library_tools: 'Go to Folders and history',
    shortcuts: 'Go to Shortcuts',
    settings: 'Go to Settings',
    keywords: 'Go to Keywords',
    lightroom: 'Go to Lightroom',
  },
  review: {
    _title: 'Identify',
    accept: 'Accept prediction',
    reject: 'Reject prediction',
    skip_pending: 'Skip for now (keep pending)',
  },
  pipeline_rapid_review: {
    _title: 'Review queues',
    pick: 'Stage pick',
    reject: 'Stage rejection',
    forward: 'Next photo', previous: 'Previous photo',
    leave: 'Set aside for later and advance', undo: 'Undo last decision',
    clear: 'Clear staged decision',
    apply: 'Apply staged changes',
    applyNext: 'Apply and open the next burst',
    previousBurst: 'Previous burst', nextBurst: 'Next burst',
    grid: 'Show grid', pair: 'Compare two frames', single: 'Show one frame', eyes: 'Toggle eye alignment',
    exit: 'Return to encounters',
    zoom: 'Toggle zoom',
  },
  browse: {
    _title: 'Photo shortcuts',
    rate_0: 'Rate 0 (clear)',
    rate_1: 'Rate 1',
    rate_2: 'Rate 2',
    rate_3: 'Rate 3',
    rate_4: 'Rate 4',
    rate_5: 'Rate 5',
    flag: 'Pick photo (Browse, Lightbox, Possible misses, Review queues)',
    reject: 'Reject photo (Browse, Lightbox, Possible misses, Review queues)',
    unflag: 'Clear flag (Browse, Lightbox, Possible misses, Review queues)',
    undo: 'Undo last action',
    redo: 'Redo last undo',
    select_all: 'Select all photos',
    compare: 'Compare selected photos in pairs',
    zoom: 'Toggle zoom (Lightbox, Review queues)',
    toggle_boxes: 'Toggle detection boxes (lightbox)',
    toggle_ui: 'Toggle UI controls (lightbox)',
    color_red: 'Color label: Red',
    color_yellow: 'Color label: Yellow',
    color_green: 'Color label: Green',
    color_blue: 'Color label: Blue',
  },
};

/** @type {Record<string,Record<string,string | undefined>>} */
export const SHORTCUT_DEFAULTS = {
  navigation: {
    import: '', pipeline: '', pipeline_review: '', review: '',
    cull: '', browse: '', map: '',
    dashboard: '', storage: '', audit: '', id_conflicts: '', library_tools: '',
    shortcuts: '', settings: '', keywords: '', lightroom: '',
  },
  review: { accept: 'a', reject: 'x', skip_pending: 's' },
  pipeline_rapid_review: {
    forward: 'arrowright', previous: 'arrowleft', leave: 's', undo: 'ctrl+z',
    apply: 'ctrl+enter', exit: 'escape', applyNext: 'ctrl+shift+enter',
    previousBurst: 'arrowup', nextBurst: 'arrowdown', grid: 'g', pair: 'c', single: 'v', eyes: 'e',
  },
  browse: {
    rate_0: '0', rate_1: '1', rate_2: '2', rate_3: '3',
    rate_4: '4', rate_5: '5',
    flag: 'p', reject: 'x', unflag: 'u',
    undo: 'ctrl+z', redo: 'ctrl+shift+z', select_all: 'ctrl+a', compare: 'c', zoom: 'z',
    toggle_boxes: 'b', toggle_ui: 'h',
    color_red: '6', color_yellow: '7', color_green: '8', color_blue: '9',
  },
};

/** A context's default bindings, copied so edits never touch the defaults. @param {string} ctx */
export function defaultsFor(ctx) {
  return /** @type {Record<string, string>} */ (JSON.parse(JSON.stringify(SHORTCUT_DEFAULTS[ctx] || {})));
}

/** Review queues inherits these photo actions unless a legacy customization overrides one.
 * @type {Record<string,string>} */
export const RAPID_SHARED = {pick: 'flag', reject: 'reject', clear: 'unflag', zoom: 'zoom'};

/** @param {Record<string,Record<string,string | undefined>>} shortcuts */
export function effectiveRapidBindings(shortcuts) {
  const rapid = {...SHORTCUT_DEFAULTS.pipeline_rapid_review};
  for (const [action, shared] of Object.entries(RAPID_SHARED)) {
    rapid[action] = photoKey(shortcuts.browse, shared);
  }
  return {...rapid, ...shortcuts.pipeline_rapid_review};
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

/** Bare page keys take priority over navigation. The editor and dispatcher
 * must reserve the same letters, including customized page actions.
 * @param {string | undefined} binding
 * @param {Record<string,Record<string,string | undefined>>} shortcuts */
export function reservedPageKey(binding, shortcuts) {
  if (!binding || /^(ctrl|alt|shift|meta)\+/i.test(binding)) return false;
  const key = binding.toLowerCase();
  const reserved = ['a', 'b', 'c', 'e', 'f', 'g', 'h', 'j', 'k', 'p', 's', 'u', 'x', 'z'];
  if (!/^[a-z]$/.test(key) || reserved.includes(key)) return true;
  return Object.entries(shortcuts).some(([ctx, actions]) => ctx !== 'navigation'
    && Object.values(actions || {}).some(value => value?.toLowerCase() === key));
}
