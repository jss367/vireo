import { showToast } from './navbar-shared-helpers.js';

/** @type {number | null} */ var _reportEscToken = null;

const newIssue = 'https://github.com/jss367/vireo/issues/new';
// Keep the encoded URL short enough for system browser launchers.
const maxIssueUrl = 2000;
let reportRevision = 0;

function reportControls() {
  return {
    description: /** @type {HTMLTextAreaElement} */ (document.getElementById('reportDescription')),
    system: /** @type {HTMLInputElement} */ (document.getElementById('reportSystem')),
    review: /** @type {HTMLButtonElement} */ (document.getElementById('reportReviewBtn')),
    download: /** @type {HTMLButtonElement} */ (document.getElementById('reportDownloadBtn')),
    preview: /** @type {HTMLElement} */ (document.getElementById('reportPreview')),
    body: /** @type {HTMLTextAreaElement} */ (document.getElementById('reportBody')),
    destination: /** @type {HTMLElement} */ (document.getElementById('reportDestination')),
    status: /** @type {HTMLElement} */ (document.getElementById('reportStatus')),
  };
}

export function resetReportPreview() {
  reportRevision++;
  const c = reportControls();
  c.preview.hidden = true;
  c.body.value = '';
  c.destination.textContent = '';
  c.status.className = 'report-status';
  c.status.textContent = '';
  c.review.disabled = c.download.disabled = false;
  c.review.textContent = 'Review issue';
}

export function openReportModal() {
  if (document.getElementById('reportModal')?.classList.contains('active')) return;
  _reportEscToken = Keymap.pushEsc(closeReportModal);
  resetReportPreview();
  const c = reportControls();
  c.description.value = '';
  c.system.checked = true;
  document.getElementById('reportModal')?.classList.add('active');
  c.description.focus();
}

export function closeReportModal() {
  if (_reportEscToken) { Keymap.popEsc(_reportEscToken); _reportEscToken = null; }
  document.getElementById('reportModal')?.classList.remove('active');
  resetReportPreview();
}

/** @param {string} body */
function issueUrl(body) {
  const url = new URL(newIssue);
  url.searchParams.set('body', body);
  return url.href.length <= maxIssueUrl ? url.href : newIssue;
}

export function reviewReport() {
  const c = reportControls();
  if (c.preview.hidden) {
    prepareReport('draft');
    return;
  }
  openExternalWithRecovery(issueUrl(c.body.value));
}

export function downloadDiagnostics() {
  prepareReport('download');
}

/** @param {'draft' | 'download'} action */
async function prepareReport(action) {
  const c = reportControls();
  const description = c.description.value.trim();
  if (action === 'draft' && !description) {
    c.status.className = 'report-status error';
    c.status.textContent = 'Enter a description of the issue.';
    c.description.focus();
    return;
  }
  const revision = reportRevision;
  c.review.disabled = c.download.disabled = true;
  c.status.className = 'report-status';
  try {
    const response = await fetch('/api/report-issue', {
      method: 'POST',
      headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({action, description, include_system: c.system.checked}),
    });
    const data = await response.json();
    if (revision !== reportRevision) return;
    if (!response.ok || data.error) throw new Error(data.error || response.statusText);
    if (action === 'draft') {
      c.body.value = data.body;
      const prefilled = issueUrl(c.body.value) !== newIssue;
      c.destination.textContent = prefilled
        ? 'Opening GitHub sends this draft to GitHub. You can edit it there before posting.'
        : 'This draft is too long for a link. Copy it above and paste it into the blank GitHub issue.';
      c.preview.hidden = false;
      c.review.textContent = prefilled ? 'Open on GitHub' : 'Open blank issue';
      c.body.focus();
      if (!prefilled) c.body.select();
    } else {
      // Keep the API field compatible and use the Library label in the downloaded file.
      const appState = data.diagnostics.app_state;
      if (appState && 'workspace' in appState) {
        appState.library = appState.workspace;
        delete appState.workspace;
      }
      const blob = new Blob([JSON.stringify(data.diagnostics, null, 2)], {type: 'application/json'});
      const url = URL.createObjectURL(blob);
      const a = document.createElement('a');
      a.href = url;
      a.download = 'vireo-diagnostics.json';
      a.click();
      setTimeout(() => URL.revokeObjectURL(url), 1000);
    }
  } catch (err) {
    if (revision !== reportRevision) return;
    c.status.className = 'report-status error';
    c.status.textContent = err instanceof Error ? err.message : 'Could not prepare the report.';
  } finally {
    if (revision === reportRevision) c.review.disabled = c.download.disabled = false;
  }
}

/* Shared right-click context menu component. */
/** @type {HTMLElement | null} */ let _ctxEl = null;
/** @type {(() => void) | null} */ let _ctxDismiss = null;
/** @type {number | null} */ let _ctxEscToken = null;
/** @type {HTMLElement | null} */ let _ctxReturnFocus = null;

export function closeContextMenu(){
  if (_ctxEscToken !== null) { Keymap.popEsc(_ctxEscToken); _ctxEscToken = null; }
  const restoreFocus = _ctxEl?.contains(document.activeElement) ? _ctxReturnFocus : null;
  if (_ctxEl) {
    const dialog = _ctxEl.closest('dialog');
    dialog?.removeEventListener('cancel', cancelDialogMenu);
    dialog?.removeEventListener('close', closeContextMenu);
    _ctxEl.remove();
    _ctxEl = null;
  }
  _ctxReturnFocus = null;
  if (restoreFocus?.isConnected) restoreFocus.focus();
  document.removeEventListener('mousedown', _outside, true);
  window.removeEventListener('blur', closeContextMenu);
  window.removeEventListener('resize', closeContextMenu);
  if (_ctxDismiss) { const f = _ctxDismiss; _ctxDismiss = null; f(); }
}

/** @param {Event} e */
function cancelDialogMenu(e) {
  e.preventDefault();
  closeContextMenu();
}

/** @param {Event} e */
function _outside(e){
  if (_ctxEl && !_ctxEl.contains(e.target instanceof Node ? e.target : null)) {
    // Swallow the click that will follow this mousedown so that outside-
    // click dismissal does not also trigger underlying handlers (e.g. the
    // lightbox overlay's onclick=closeLightbox). Only applies when
    // dismissal was triggered by mousedown — Escape / item selection paths
    // don't install the swallow because no click follows.
    const swallow = (/** @type {MouseEvent} */ ev) => {
      ev.stopPropagation();
      ev.preventDefault();
      window.removeEventListener('click', swallow, true);
    };
    window.addEventListener('click', swallow, true);
    // Safety net: if no click follows (e.g. user released outside the
    // window), remove the swallow listener after a short delay so we
    // don't eat an unrelated later click.
    setTimeout(() => window.removeEventListener('click', swallow, true), 200);
    closeContextMenu();
  }
}

/** @param {HTMLElement} element @param {boolean | undefined} disabled */
function prepareContextMenuItem(element, disabled) {
  element.setAttribute('role', 'menuitem');
  element.setAttribute('aria-disabled', String(!!disabled));
  element.tabIndex = disabled ? -1 : 0;
  element.addEventListener('keydown', e => {
    if (disabled || (e.key !== 'Enter' && e.key !== ' ')) return;
    e.preventDefault();
    e.stopPropagation();
    element.click();
  });
}

/** @param {KeyboardEvent} e */
function navigateContextMenu(e) {
  if (!_ctxEl) return;
  if (e.key === 'Tab' && !e.ctrlKey && !e.metaKey && !e.altKey) {
    closeContextMenu();
    return;
  }
  if (!['ArrowDown', 'ArrowUp', 'Home', 'End'].includes(e.key)) return;
  const panel = e.target instanceof Element ? e.target.closest('[role="menu"]') : _ctxEl;
  if (!panel) return;
  const items = Array.from(/** @type {NodeListOf<HTMLElement>} */ (
    panel.querySelectorAll('[role="menuitem"]:not([aria-disabled="true"])')))
    .filter(item => item.closest('[role="menu"]') === panel);
  if (!items.length) return;
  const current = items.findIndex(item => item === document.activeElement);
  let next = e.key === 'ArrowUp' ? (current < 0 ? items.length - 1 : current - 1)
    : current + 1;
  if (e.key === 'Home') next = 0;
  if (e.key === 'End') next = items.length - 1;
  e.preventDefault();
  e.stopPropagation();
  items[(next + items.length) % items.length]?.focus();
}

// A fixed descendant can extend past the scrolling menu while remaining
// inside it for outside clicks, focus restoration, dialogs and fullscreen.
/** @typedef {{trigger: HTMLElement, flyout: HTMLElement}} Submenu */

/** @param {HTMLElement} menu @param {Submenu} submenu */
function positionFlyout(menu, {trigger, flyout}) {
  const parent = menu.getBoundingClientRect();
  const row = trigger.getBoundingClientRect();
  const edge = 4;
  const right = window.innerWidth - parent.right - edge;
  const left = parent.left - edge;
  flyout.style.maxWidth = '';
  const flip = flyout.offsetWidth > right && left > right;
  // Wrap long commands before covering the parent on smaller windows.
  flyout.style.maxWidth = Math.max(left, right) + 'px';
  const x = flip ? parent.left - flyout.offsetWidth : parent.right;
  const y = row.top - flyout.clientTop - parseFloat(getComputedStyle(flyout).paddingTop);
  flyout.style.left = Math.max(edge, Math.min(x, window.innerWidth - flyout.offsetWidth - edge)) + 'px';
  flyout.style.top = Math.max(edge, Math.min(y, window.innerHeight - flyout.offsetHeight - edge)) + 'px';
  trigger.classList.toggle('opens-left', flip);
}

/** @param {HTMLElement} menu */
function bindSubmenus(menu) {
  /** @type {Map<Element, Submenu>} */ const submenus = new Map();
  /** @type {Submenu | null} */ let active = null;
  /** @type {Submenu | null} */ let pending = null;
  let timer = 0;
  let lastX = 0;

  function cancelHover() {
    clearTimeout(timer);
    timer = 0;
    pending = null;
  }

  /** @param {Submenu | null} next */
  function show(next) {
    cancelHover();
    if (active === next) return;
    if (active) {
      const {trigger, flyout} = active;
      if (flyout.contains(document.activeElement)) trigger.focus({preventScroll: true});
      flyout.hidden = true;
      trigger.setAttribute('aria-expanded', 'false');
      trigger.classList.remove('opens-left');
    }
    active = next;
    if (!next) return;
    next.flyout.hidden = false;
    next.trigger.setAttribute('aria-expanded', 'true');
    positionFlyout(menu, next);
  }

  /** @param {Submenu | null} next @param {boolean} approaching */
  function hover(next, approaching) {
    if (next === active) return cancelHover();
    if (timer && pending === next && !approaching) return;
    cancelHover();
    pending = next;
    timer = window.setTimeout(() => {
      if (menu.isConnected && !menu.closest('[hidden]')) show(next);
    }, 200);
  }

  menu.addEventListener('pointermove', event => {
    if (event.pointerType === 'touch' || !(event.target instanceof Element)) return;
    const dx = event.clientX - lastX;
    lastX = event.clientX;
    if (event.target.closest('[role="menu"]') !== menu) return cancelHover();
    // Renew the grace period while crossing siblings diagonally toward the flyout.
    const approaching = !!active && (active.trigger.classList.contains('opens-left') ? dx < 0 : dx > 0);
    hover(submenus.get(event.target) || null, approaching);
  });
  menu.addEventListener('pointerleave', event => {
    if (event.pointerType !== 'touch') hover(null, false);
  });
  menu.addEventListener('scroll', () => {
    cancelHover();
    if (!active) return;
    const row = active.trigger.getBoundingClientRect();
    const parent = menu.getBoundingClientRect();
    if (row.bottom <= parent.top || row.top >= parent.bottom) show(null);
    else positionFlyout(menu, active);
  });
  menu.addEventListener('keydown', cancelHover, true);
  menu.addEventListener('focusin', event => {
    if (active && event.target instanceof Node && !active.trigger.parentElement?.contains(event.target)) show(null);
  });
  menu.querySelectorAll(':scope > .vireo-ctx-section').forEach(section => {
    if (!(section instanceof HTMLElement)) return;
    const trigger = /** @type {HTMLElement} */ (section.firstElementChild);
    const flyout = /** @type {HTMLElement} */ (section.lastElementChild);
    const submenu = {trigger, flyout};
    submenus.set(trigger, submenu);
    function enter() {
      show(submenu);
      const first = flyout.querySelector('[role="menuitem"]:not([aria-disabled="true"])');
      if (first instanceof HTMLElement) first.focus();
    }
    trigger.addEventListener('click', enter);
    trigger.addEventListener('keydown', event => {
      if (event.key !== 'ArrowRight') return;
      event.preventDefault();
      event.stopPropagation();
      enter();
    });
    section.addEventListener('keydown', event => {
      if (event.key !== 'ArrowLeft' || active !== submenu) return;
      event.preventDefault();
      event.stopPropagation();
      show(null);
    });
  });
}

/** @param {string} label @param {NavMenuItem[]} children */
function renderSection(label, children) {
  const section = document.createElement('div');
  section.className = 'vireo-ctx-section';
  const trigger = document.createElement('div');
  trigger.className = 'vireo-ctx-item';
  trigger.textContent = label;
  prepareContextMenuItem(trigger, false);
  trigger.setAttribute('aria-haspopup', 'menu');
  trigger.setAttribute('aria-expanded', 'false');
  const flyout = document.createElement('div');
  flyout.className = 'vireo-ctx-submenu';
  flyout.setAttribute('role', 'menu');
  flyout.setAttribute('aria-label', label);
  flyout.hidden = true;
  children.forEach(child => flyout.appendChild(_renderItem(child)));
  if (children.some(child => child.children)) bindSubmenus(flyout);
  section.append(trigger, flyout);
  return section;
}

/** @param {NavMenuItem} item @returns {HTMLElement} */
function _renderItem(item){
  if (item.heading) {
    const heading = document.createElement('div');
    heading.className = 'vireo-ctx-heading';
    heading.textContent = item.heading;
    return heading;
  }
  if (item.children) return renderSection(item.label || '', item.children);
  if (item.separator) {
    const s = document.createElement('div');
    s.className = 'vireo-ctx-sep';
    s.setAttribute('role', 'separator');
    return s;
  }
  if (item.chips) {
    const row = document.createElement('div');
    row.className = 'vireo-ctx-chips';
    // A labeled row says what its glyphs set ("Rating", "Flag").
    if (item.label) {
      const name = document.createElement('span');
      name.className = 'vireo-ctx-chips-label';
      name.textContent = item.label;
      row.setAttribute('role', 'group');
      row.setAttribute('aria-label', item.label);
      row.appendChild(name);
    }
    item.chips.forEach(c => {
      const b = document.createElement('span');
      b.className = 'vireo-ctx-chip' + (c.active ? ' is-active' : '') +
        (c.disabled ? ' vireo-ctx-disabled' : '');
      b.textContent = c.label ?? '';
      prepareContextMenuItem(b, c.disabled);
      if (c.title) b.setAttribute('aria-label', c.title);
      if (c.disabled && c.disabledHint) b.title = c.disabledHint;
      else if (c.title) b.title = c.title;
      if (c.color) {
        b.dataset.color = c.color;
        if (!c.disabled) b.setAttribute('data-color-label-control', '');
        // The base names the action a click takes, e.g. "Set red label".
        b.dataset.colorLabelBaseTitle = b.dataset.colorLabelBaseAria =
          c.colorBaseTitle || c.color + ' label';
        b.setAttribute('aria-label', b.dataset.colorLabelBaseAria);
      }
      if (!c.disabled) {
        b.addEventListener('click', ev => {
          ev.stopPropagation();
          closeContextMenu();
          try { c.onClick && c.onClick(); } catch(err){ console.error(err); }
        });
      }
      row.appendChild(b);
    });
    // Fold any already-loaded library descriptions into these freshly
    // built chips so their titles and aria-labels stay in sync with the
    // rest of the color-label controls even when the menu opens after
    // descriptions load (no later refreshControls() pass revisits them).
    if (window.VireoColorLabels && typeof window.VireoColorLabels.refreshControls === 'function') {
      window.VireoColorLabels.refreshControls(row);
    }
    return row;
  }
  const d = document.createElement('div');
  d.className = 'vireo-ctx-item' + (item.disabled ? ' vireo-ctx-disabled' : '') +
    (item.danger ? ' vireo-ctx-danger' : '');
  d.textContent = item.label ?? '';
  prepareContextMenuItem(d, item.disabled);
  if (item.disabled && item.disabledHint) d.title = item.disabledHint;
  if (!item.disabled) {
    d.addEventListener('click', ev => {
      ev.stopPropagation();
      closeContextMenu();
      try { item.onClick && item.onClick(); } catch(err){ console.error(err); }
    });
  }
  return d;
}

/** @type {NavbarApi['openContextMenu']} */ export function openContextMenu(event, items, opts){
  closeContextMenu();
  const menu = document.createElement('div');
  menu.className = 'vireo-ctx-menu';
  menu.setAttribute('role', 'menu');
  menu.setAttribute('aria-label', 'Actions');
  menu.addEventListener('keydown', navigateContextMenu);
  menu.style.visibility = 'hidden';
  items.forEach(it => {
    const row = _renderItem(it);
    menu.appendChild(row);
    // Optional file actions resolve after the menu opens. A second right-click
    // must never add the first photo's commands to the replacement menu.
    it.relatedItems?.().then(related => {
      if (menu === _ctxEl && menu.isConnected) row.after(...related.map(_renderItem));
    });
  });
  if (items.some(item => item.children)) bindSubmenus(menu);
  // Only descendants of a native modal can receive clicks while it is open.
  const dialog = event.target instanceof Element ? event.target.closest('dialog[open]') : null;
  // A fullscreen lightbox covers siblings of the fullscreen element.
  const fullscreen = document.fullscreenElement || document.webkitFullscreenElement;
  (dialog || fullscreen || document.body).appendChild(menu);
  menu.addEventListener('click', event => event.stopPropagation());
  dialog?.addEventListener('cancel', cancelDialogMenu);
  dialog?.addEventListener('close', closeContextMenu);
  // Clamp to viewport.
  const vw = window.innerWidth, vh = window.innerHeight;
  const rect = menu.getBoundingClientRect();
  let x = event.clientX, y = event.clientY;
  if (x + rect.width  > vw) x = Math.max(0, vw - rect.width  - 4);
  if (y + rect.height > vh) y = Math.max(0, vh - rect.height - 4);
  // A menu opened from a button that has scrolled away still has to be seen.
  x = Math.max(0, x);
  y = Math.max(0, y);
  menu.style.left = x + 'px';
  menu.style.top  = y + 'px';
  // Optional file actions can arrive after measuring the menu.
  if (items.some(item => item.relatedItems)) {
    menu.style.maxHeight = 'calc(100vh - ' + (y + 4) + 'px)';
    menu.style.maxWidth = 'calc(100vw - ' + (x + 4) + 'px)';
  }
  menu.style.visibility = 'visible';
  _ctxEl = menu;
  _ctxReturnFocus = opts?.returnFocus || (document.activeElement instanceof HTMLElement ? document.activeElement : null);
  if (opts?.returnFocus) {
    menu.tabIndex = -1;
    menu.focus({preventScroll: true});
  }
  _ctxDismiss = (opts && opts.onDismiss) || null;
  document.addEventListener('mousedown', _outside, true);
  // Esc handling: push onto the Keymap stack so a single Esc closes only the
  // context menu (the user dismissed the menu, not the underlying surface).
  _ctxEscToken = Keymap.pushEsc(function() { closeContextMenu(); });
  window.addEventListener('blur', closeContextMenu);
  window.addEventListener('resize', closeContextMenu);
  return menu;
}

/** @param {Set<number>} selectionSet @param {number | null} clickedId @returns {number[]} */
export function coerceSelectionOnContext(selectionSet, clickedId){
  if (clickedId == null) return Array.from(selectionSet);
  if (!selectionSet.has(clickedId)) {
    selectionSet.clear();
    selectionSet.add(clickedId);
  }
  return Array.from(selectionSet);
}

// Open Browse mode focused on a photo. In a real browser we open a new tab so
// the caller (pipeline review, group review, etc.) keeps its state. Inside the
// Tauri app window there are no tabs and the webview ignores
// window.open(_, '_blank'), so navigate the single window in place instead —
// matching how the native View menu switches pages.
/** @param {number} photoId @param {PhotoDialog} [dialog] */
export function openInBrowse(photoId, dialog) {
  return openPhotoDestination(photoId, '/library?photo_id=' + photoId +
    (dialog ? '&photo_action=' + dialog : ''));
}

/** @param {number} photoId @param {string} url */
export function openPhotoDestination(photoId, url) {
  var browseDisabledHint = Vireo.pageHook('getLightboxBrowseDisabledHint');
  if (typeof isVireoDesktop === 'function' && isVireoDesktop()) {
    var tauriBlockedHint = browseDisabledHint ? browseDisabledHint(photoId, true) : null;
    if (tauriBlockedHint) {
      if (typeof showToast === 'function') showToast(tauriBlockedHint, 'warning');
      return false;
    }
    window.location.href = url;
    return true;
  } else {
    var opened = window.open('about:blank', '_blank');
    if (!opened) {
      var blockedHint = browseDisabledHint ? browseDisabledHint(photoId, true) : null;
      if (blockedHint) {
        if (typeof showToast === 'function') showToast(blockedHint, 'warning');
        return false;
      }
      window.location.href = url;
      return true;
    }
    try { opened.opener = null; } catch (e) { /* The link still opens. */ }
    opened.location = url;
    return true;
  }
}
