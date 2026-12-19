// The Claude Desktop row of the AI assistants section: what Claude Desktop's
// settings file says about Vireo, and the Add / Remove buttons that change it.
// ES module.
//
// The status line reports the file, which is all Vireo can see. "Added" means
// the file starts this Vireo installation; a running Claude Desktop loads it
// only after it is reopened, so the line says so.

import { safeFetch, showToast } from './shared.js';

var URL_PATH = '/api/system/claude-desktop';
var busy = false;

/** @param {string} id */
function byId(id) { return document.getElementById(id); }

/** @param {HTMLElement | null} el @param {boolean} shown */
function show(el, shown) { if (el) el.hidden = !shown; }

/**
 * The sentence for a state of Claude Desktop's settings file.
 * @param {SettingsClaudeDesktopStatus} data
 */
export function claudeDesktopStatusText(data) {
  switch (data.state) {
    case 'added':
      return 'Claude Desktop is set up to use Vireo. If you just added it, quit and reopen Claude Desktop to load Vireo’s tools.';
    case 'not_added':
      return 'Not added yet. Vireo adds itself to Claude Desktop’s settings file and leaves everything else in it as it is.';
    case 'different': {
      var command = data.entry && typeof data.entry.command === 'string' ? data.entry.command : 'another location';
      return 'Claude Desktop is set up for Vireo at ' + command + ', not this installation. Update it to use this one.';
    }
    case 'not_found':
      return 'Claude Desktop isn’t on this computer. Install it, open it once, then reload this page.';
    case 'unreadable':
      return (data.message || 'Vireo could not read Claude Desktop’s settings file.') +
        ' Fix it in Claude Desktop (Settings → Developer → Edit Config), or add Vireo by hand below.';
    case 'unsupported':
      return 'Claude Desktop isn’t available for this operating system. If you use a build of it here, add Vireo by hand below.';
    default:
      return 'Vireo could not tell whether Claude Desktop is set up.';
  }
}

/** @param {SettingsClaudeDesktopStatus} data @param {string=} note */
function render(data, note) {
  var status = byId('claudeDesktopStatus');
  var add = byId('claudeDesktopAddButton');
  if (status) status.textContent = claudeDesktopStatusText(data) + (note ? ' ' + note : '');
  if (add) add.textContent = data.state === 'different' ? 'Update Claude Desktop' : 'Add to Claude Desktop';
  show(add, data.state === 'not_added' || data.state === 'different');
  show(byId('claudeDesktopRemoveButton'), data.state === 'added' || data.state === 'different');
  show(byId('claudeDesktopDownload'), data.state === 'not_found');
  var manual = /** @type {HTMLDetailsElement | null} */ (byId('claudeDesktopManual'));
  if (manual && (data.state === 'unreadable' || data.state === 'unsupported')) manual.open = true;
}

export async function loadClaudeDesktopStatus() {
  if (!byId('claudeDesktopStatus')) return;
  try {
    render(/** @type {SettingsClaudeDesktopStatus} */ (await safeFetch(URL_PATH, {}, { toast: false })));
  } catch (err) {
    var status = byId('claudeDesktopStatus');
    if (status) status.textContent = 'Vireo could not check Claude Desktop. Reload Settings to try again, or add Vireo by hand below.';
  }
}

/** @param {'POST' | 'DELETE'} method */
async function change(method) {
  if (busy) return;
  busy = true;
  /** @type {(HTMLButtonElement | null)[]} */
  var buttons = [
    /** @type {HTMLButtonElement | null} */ (byId('claudeDesktopAddButton')),
    /** @type {HTMLButtonElement | null} */ (byId('claudeDesktopRemoveButton')),
  ];
  buttons.forEach(function (b) { if (b) b.disabled = true; });
  try {
    var data = /** @type {SettingsClaudeDesktopStatus} */ (await safeFetch(URL_PATH, { method: method }, { toast: false }));
    var backup = data.backed_up && data.backup_path
      ? 'Vireo saved the previous settings file as ' + data.backup_path + '.'
      : '';
    render(data, backup);
    if (data.changed) {
      showToast(method === 'POST'
        ? 'Added Vireo to Claude Desktop. Quit and reopen Claude Desktop to load its tools.'
        : 'Removed Vireo from Claude Desktop. Quit and reopen Claude Desktop to apply it.', 'success');
    }
  } catch (err) {
    var body = /** @type {{body?: SettingsClaudeDesktopStatus}} */ (err).body;
    if (body && body.state) render(body);
    var message = err instanceof Error ? err.message : 'Vireo could not change Claude Desktop’s settings.';
    showToast(message, 'error');
  } finally {
    busy = false;
    buttons.forEach(function (b) { if (b) b.disabled = false; });
  }
}

export function addToClaudeDesktop() { return change('POST'); }
export function removeFromClaudeDesktop() { return change('DELETE'); }
