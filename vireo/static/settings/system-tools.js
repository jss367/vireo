// System information, platform support, metadata tools, and the MCP connection snippets.
// ES module.

import { loadPipelineModels } from './models.js';
import { settingsErrorMessage } from './page.js';
import {
  appendRsyncInstallCommands, checkPendingSync, escapeHtml, safeFetch, showToast,
} from './shared.js';

export async function loadLocationWriteStatus() {
  var el = /** @type {HTMLElement} */ (document.getElementById('locationWriteStatus'));
  if (!el) return;
  try {
    var data = await safeFetch('/api/sync/location-writes', {}, { toast: false });
    var photos = data.photos_with_location || 0;
    var queued = data.already_queued || 0;
    var writes = [];
    if (data.location_sync_enabled) writes.push('GPS coordinates');
    if (data.location_keyword_sync_enabled) writes.push('location keywords');
    var parts = [];
    parts.push(photos.toLocaleString() + (photos === 1 ? ' photo in this library has' : ' photos in this library have') + ' an assigned place.');
    if (queued) {
      parts.push(queued.toLocaleString() + ' of them ' + (queued === 1 ? 'is' : 'are') + ' already waiting in the sync queue.');
    }
    if (writes.length) {
      parts.push('A sync now writes ' + writes.join(' and ') + ' into their sidecars.');
    } else {
      parts.push('Both location writes are turned off, so a sync would only remove location GPS and keywords Vireo wrote earlier.');
    }
    el.textContent = String(parts.join(' '));
  } catch (err) {
    el.textContent = String('Could not read location counts: ' + (err && settingsErrorMessage(err) || String(err)));
  }
}

export async function queueLocationWrites() {
  var btn = /** @type {HTMLButtonElement} */ (document.getElementById('locationWriteQueueBtn'));
  if (btn) { btn.disabled = true; btn.textContent = String('Queueing...'); }
  try {
    var data = await safeFetch('/api/sync/location-writes', { method: 'POST' });
    showToast(
      data.queued
        ? 'Queued ' + data.queued.toLocaleString() + ' location change' + (data.queued === 1 ? '' : 's') +
          '. Open the sync panel to review them.'
        : 'Nothing new to queue \u2014 every located photo already has a location change waiting.',
      data.queued ? 'success' : 'info',
    );
    await loadLocationWriteStatus();
    checkPendingSync();
  } finally {
    if (btn) { btn.disabled = false; btn.textContent = String('Queue location writes'); }
  }
}

export async function loadSystemInfo() {
  try {
    var d = await safeFetch('/api/system/info', {}, { toast: false });
    /** @type {HTMLElement} */ (document.getElementById('deviceName')).textContent = String(d.device);
    /** @type {HTMLElement} */ (document.getElementById('deviceDetail')).textContent = String(d.device_detail);
    /** @type {HTMLElement} */ (document.getElementById('onnxrtVersion')).textContent = String(d.onnxruntime_version || 'Not installed');
    /** @type {HTMLElement} */ (document.getElementById('onnxrtProviders')).textContent = String((d.onnxruntime_providers || []).join(', '));
    var mdStatus = /** @type {HTMLElement} */ (document.getElementById('megadetectorStatus'));
    var mdDetail = /** @type {HTMLElement} */ (document.getElementById('megadetectorDetail'));
    if (d.megadetector === 'installed') {
      mdStatus.textContent = String('Installed');
      mdStatus.style.color = 'var(--accent)';
      mdDetail.textContent = String(d.megadetector_detail);
    } else if (d.megadetector === 'weights_missing') {
      mdStatus.textContent = String('Not ready');
      mdStatus.style.color = 'var(--warning)';
      mdDetail.textContent = String(d.megadetector_detail);
    } else if (d.megadetector === 'unavailable' || d.megadetector === 'not installed') {
      mdStatus.textContent = String('Not installed');
      mdStatus.style.color = 'var(--warning)';
      mdDetail.textContent = String('Subject detection disabled — ' + d.megadetector_detail);
    } else {
      mdStatus.textContent = String('Error');
      mdStatus.style.color = 'var(--danger)';
      mdDetail.textContent = String(d.megadetector_detail);
    }
    renderPlatformReadiness(d.platform_support || null);
  } catch(e) {
    ['deviceDetail', 'megadetectorDetail'].forEach(function(id) {
      /** @type {HTMLElement} */ (document.getElementById(id)).textContent = 'Could not check: ' + settingsErrorMessage(e);
    });
  }
  loadExiftoolStatus();
  loadPipelineModels();
}

/** @param {SettingsPlatformReadiness} support */ function renderPlatformReadiness(support) {
  if (!support) return;
  var row = /** @type {HTMLElement} */ (document.getElementById('windowsSupportRow'));
  if (support.platform === 'win32') {
    row.style.display = '';
    var status = /** @type {HTMLElement} */ (document.getElementById('windowsSupportStatus'));
    var detail = /** @type {HTMLElement} */ (document.getElementById('windowsSupportDetail'));
    var supported = support.support_tier === 'supported';
    status.textContent = String(supported ? 'Supported' : 'Unsupported Windows version');
    status.style.color = supported ? 'var(--accent)' : 'var(--danger)';
    var bits = ['Windows ' + (support.windows_release || '11'), support.architecture || 'x64', 'CPU inference supported'];
    if (support.webview2_version) bits.push('WebView2 ' + support.webview2_version);
    if (support.long_paths && !support.long_paths.enabled) {
      bits.push('Long paths need Windows policy');
      status.textContent = String('Action needed');
      status.style.color = 'var(--danger)';
    }
    detail.textContent = String(bits.join(' · '));
  }

  var deps = support.dependencies || {};
  /** @type {Record<string,string>} */ var names = {
    exiftool: 'ExifTool',
    lightroom: 'Lightroom Classic', openssh: 'OpenSSH Client', rsync: 'GNU rsync',
    remote_transfer: 'Remote transfers'
  };
  var keys = Object.keys(names).filter(function(key) { return deps[key]; });
  if (!keys.length) return;
  /** @type {HTMLElement} */ (document.getElementById('dependencyReadiness')).style.display = '';
  /** @type {HTMLElement} */ (document.getElementById('dependencyReadinessRows')).innerHTML = keys.map(function(key) {
    var dep = deps[key]; if (!dep) return '';
    var ready = dep.state === 'ready';
    var color = ready ? 'var(--accent)' : (dep.required ? 'var(--danger)' : 'var(--warning)');
    var label = ready ? 'Ready' : (dep.state === 'misconfigured' ? 'Needs repair' : 'Unavailable');
    var detail = ready ? (dep.path || dep.hint || '') : (dep.hint || dep.path || '');
    return '<div class="setting-row"><div class="setting-label">' + escapeHtml(names[key]) +
      '<small data-dependency="' + key + '">' + escapeHtml(detail) + '</small></div><span class="setting-value" style="color:' +
      color + ';">' + label + '</span></div>';
  }).join('');
  keys.forEach(function(key) {
    var dep = deps[key]; if (dep && dep.state !== 'ready') {
      appendRsyncInstallCommands(
        document.querySelector(/** @type {'div'} */ ('[data-dependency="' + key + '"]')), dep.install_commands);
    }
  });
}

// exiftool is the metadata backbone for every scan; a missing binary
// degrades scans silently, so report its presence next to the other
// external dependencies.
async function loadExiftoolStatus() {
  var statusEl = /** @type {HTMLElement} */ (document.getElementById('exiftoolStatus'));
  var detailEl = /** @type {HTMLElement} */ (document.getElementById('exiftoolDetail'));
  if (!statusEl) return;
  try {
    var d = await safeFetch('/api/exiftool/status', {}, { toast: false });
    if (d && d.available) {
      statusEl.textContent = String(d.version ? 'Installed (v' + d.version + ')' : 'Installed');
      statusEl.style.color = 'var(--accent)';
      detailEl.textContent = String(d.path || 'Reads capture date, GPS, and camera info during scans.');
    } else {
      /* A populated path with available=false means the binary resolved
         on PATH but the -ver probe failed — a broken install, not a
         missing one. Surface that distinction so the user knows whether
         to install or to repair. */
      var broken = !!(d && d.path);
      statusEl.textContent = String(broken ? 'Installed but broken' : 'Not installed');
      statusEl.style.color = 'var(--danger)';
      detailEl.textContent = String('Scans won’t record dates, GPS, or camera info — ' +
        ((d && d.hint) ||
         (broken ? 'reinstall ExifTool' : 'install ExifTool')) +
        ', then restart Vireo.');
    }
  } catch(e) {
    statusEl.textContent = 'Could not check';
    detailEl.textContent = settingsErrorMessage(e);
  }
}

export async function loadMcpConnectInfo() {
  var commandEl = document.getElementById('mcpClaudeCodeCommand');
  var jsonEl = document.getElementById('mcpClaudeDesktopJson');
  if (!commandEl || !jsonEl) return;
  try {
    var data = await safeFetch('/api/system/mcp-config', {}, { toast: false });
    commandEl.textContent = data.claude_code;
    var codexCommand = document.getElementById('mcpCodexCommand');
    var codexToml = document.getElementById('mcpCodexToml');
    var shell = document.getElementById('mcpCommandShell');
    if (codexCommand) codexCommand.textContent = data.codex.command;
    if (codexToml) codexToml.textContent = data.codex.config_toml;
    if (shell) shell.textContent = data.shell;
    // Flask sorts keys; show the file the way people write it, command first.
    var servers = data.claude_desktop.mcpServers || {};
    /** @type {Record<string, {command: string, args: string[]}>} */ var ordered = {};
    Object.keys(servers).forEach(function (name) {
      ordered[name] = { command: servers[name].command, args: servers[name].args };
    });
    jsonEl.textContent = JSON.stringify({ mcpServers: ordered }, null, 2);
  } catch (err) {
    // A failed response can contain sensitive diagnostics; do not echo it.
    ['mcpClaudeCodeCommand', 'mcpClaudeDesktopJson', 'mcpCodexCommand', 'mcpCodexToml'].forEach(function (id) {
      var el = document.getElementById(id);
      if (el) el.textContent = 'Could not load setup instructions. Reload Settings and check the Vireo log panel.';
    });
  }
}

export async function checkMcpConnection() {
  var button = /** @type {HTMLButtonElement|null} */ (document.getElementById('mcpCheckButton'));
  var result = document.getElementById('mcpCheckResult');
  if (!button || !result || button.disabled) return;
  button.disabled = true;
  result.textContent = 'Starting Vireo’s assistant connection and reading this catalog…';
  try {
    var data = await safeFetch('/api/system/mcp-check', { method: 'POST' }, { toast: false });
    if (!data.ok) {
      result.textContent = 'Test failed: ' + data.message;
      return;
    }
    var folders = (data.folders || []).map(/** @param {{path: string}} folder */ function (folder) { return folder.path; });
    result.textContent = 'Vireo’s side works: the assistant connection started and read this catalog.\n' +
      'Photos: ' + data.status.photo_count + '\n' +
      'Folders: ' + (folders.join('\n') || 'None') + '\n' +
      'Check that this is the catalog you expect. To check the assistant’s side, ask it to call Vireo’s vireo_status tool.';
  } catch (err) {
    result.textContent = 'Could not complete the test. Check Vireo’s log panel, reload Settings and retry.';
  } finally {
    button.disabled = false;
  }
}

/** @param {string} id */
export function copyMcpSnippet(id) {
  var el = document.getElementById(id);
  if (!el) return;
  var text = el.textContent || '';
  if (!navigator.clipboard || !navigator.clipboard.writeText) {
    showToast('Clipboard unavailable: select the text and copy it by hand', 'error');
    return;
  }
  navigator.clipboard.writeText(text).then(function () {
    showToast('Copied', 'success');
  }, function () {
    showToast('Copy failed: select the text and copy it by hand', 'error');
  });
}
