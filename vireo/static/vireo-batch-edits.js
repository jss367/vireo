/* Shared field picker and live selection editor. Requests are serialized by
 * disabling the controls while saving; each committed gesture is undoable. */
window.VireoBatchEdits = (function() {
  'use strict';
  /** @type {Promise<BatchEditField[]> | null} */
  var definitions = null;
  var opening = false;
  /** @type {HTMLDialogElement | null} */
  var activeDialog = null;
  function fields() {
    if (!definitions) definitions = (/** @type {Promise<{fields: BatchEditField[]}>} */ (safeFetch('/api/edit-fields', {}, {toast: false})))
      .then(function(data) { return data.fields; })
      .catch(function(error) { definitions = null; throw error; });
    return definitions;
  }
  /** @template {keyof HTMLElementTagNameMap} K @param {K} tag @param {string | null} [text] @param {Node} [parent] @returns {HTMLElementTagNameMap[K]} */
  function element(tag, text, parent) {
    var el = document.createElement(tag);
    if (text != null) el.textContent = text;
    if (parent) parent.appendChild(el);
    return el;
  }
  /** @param {string} text @param {Node} parent @param {(event: MouseEvent) => unknown} action */
  function button(text, parent, action) {
    var el = element('button', text, parent);
    el.type = 'button';
    el.addEventListener('click', action);
    return el;
  }
  /** @param {string} title */
  function dialog(title) {
    var el = element('dialog', null, document.body);
    el.className = 'development-dialog';
    var heading = element('h2', title, el);
    heading.id = 'developmentTitle' + Math.random().toString(36).slice(2);
    el.setAttribute('aria-labelledby', heading.id);
    // Do not let Browse/editor shortcuts act behind the modal.
    el.addEventListener('keydown', function(event) { event.stopPropagation(); });
    return el;
  }
  /** @param {BatchEditSelectionOptions} options @returns {Promise<string[] | null>} */
  async function selectFields(options) {
    var defs = await fields();
    return new Promise(function(resolve) {
      var modal = dialog(options.title || 'Choose edit settings');
      if (options.source) element('p', options.source, modal);
      element('p', options.hint || 'Only checked settings change. Unchecked settings keep each photo’s existing values. Checked settings that are neutral in the source reset that setting. Painted ranges stay with their original photo.', modal);
      var chosen = new Set(options.fields || defs.filter(function(f) {
        return f.group !== 'Geometry' && f.path !== 'local';
      }).map(function(f) { return f.path; }));
      /** @type {HTMLInputElement[]} */
      var inputs = [];
      /** @type {Record<string, {container: HTMLDivElement, toggle: HTMLInputElement, inputs: HTMLInputElement[]}>} */
      var groups = {};
      defs.forEach(function(def) {
        if (options.available && options.available.indexOf(def.path) === -1) return;
        var category = groups[def.group];
        if (!category) {
          var group = element('fieldset', null, modal);
          var legend = element('legend', null, group);
          var groupLabel = element('label', null, legend);
          groupLabel.className = 'development-category';
          var toggle = element('input', null, groupLabel);
          toggle.type = 'checkbox';
          element('span', def.group, groupLabel);
          var fieldsGroup = element('div', null, group);
          fieldsGroup.className = 'development-fields';
          category = {container: fieldsGroup, toggle: toggle, inputs: []};
          groups[def.group] = category;
          toggle.addEventListener('change', function() {
            groups[def.group]?.inputs.forEach(function(input) { input.checked = toggle.checked; });
            update();
          });
        }
        var label = element('label', null, category.container);
        var input = element('input', null, label);
        input.type = 'checkbox'; input.value = def.path; input.checked = chosen.has(def.path);
        element('span', def.label, label);
        inputs.push(input);
        category.inputs.push(input);
      });
      var actions = element('div', null, modal); actions.className = 'development-actions';
      button('Select all', actions, function() { inputs.forEach(function(i) { i.checked = true; }); update(); });
      button('Select none', actions, function() { inputs.forEach(function(i) { i.checked = false; }); update(); });
      button('Cancel', actions, function() { modal.close(); });
      /** @type {string[] | null} */
      var result = null;
      var apply = button(options.action || 'Apply selected settings', actions, function() {
        result = inputs.filter(function(i) { return i.checked; }).map(function(i) { return i.value; });
        modal.close();
      });
      apply.className = 'primary';
      function update() {
        Object.values(groups).forEach(function(category) {
          var count = category.inputs.filter(function(i) { return i.checked; }).length;
          category.toggle.checked = count === category.inputs.length;
          category.toggle.indeterminate = count > 0 && count < category.inputs.length;
        });
        apply.disabled = !inputs.some(function(i) { return i.checked; });
      }
      inputs.forEach(function(i) { i.addEventListener('change', update); }); update();
      modal.addEventListener('close', function() { modal.remove(); resolve(result); }, {once: true});
      modal.showModal();
    });
  }
  /** @param {BatchEditResult} data */
  function refresh(data) {
    if (typeof window.vireoRefreshEditRecipeCache === 'function') {
      window.vireoRefreshEditRecipeCache(data.recipes || {});
    }
  }
  /** @param {BatchEditResult} data */
  function resultMessage(data) {
    var message = 'Updated ' + data.count.toLocaleString() + ' photo' + (data.count === 1 ? '' : 's') + '.';
    if (data.skipped && data.skipped.length) {
      message += ' Skipped ' + data.skipped.length + ' photo(s).';
      var reasons = Object.values(data.local_errors || {});
      if (reasons.length) message += ' ' + Array.from(new Set(reasons)).join('; ');
    }
    return message;
  }
  /** @param {number[]} ids @param {BatchRecipe} recipe @param {string[]} selectedFields @param {string} [mode] @param {string} [description] @param {BatchEditOptions} [options] */
  async function apply(ids, recipe, selectedFields, mode, description, options) {
    var status = activeDialog && activeDialog.querySelector('.development-status');
    if (status) status.textContent = 'Applying…';
    /** @type {BatchEditResult} */
    var data = await safeFetch('/api/photos/edit-recipe/apply', {
      method: 'POST', headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({photo_ids: ids, recipe: recipe, fields: selectedFields, mode: mode || 'merge',
        description: description, require_editable: options?.requireEditable}),
    }, {toast: false});
    refresh(data);
    return data;
  }
  /** @param {number[]} ids @param {BatchEditOptions} [options] */
  async function paste(ids, options) {
    var copied = window.vireoEditNav && window.vireoEditNav.getCopiedRecipe();
    if (!copied || !copied.recipe) throw new Error('Copy edit settings from a photo first.');
    const source = copied.source ? 'Copied from ' + copied.source +
      (copied.unsaved == null ? '' : copied.unsaved ? ' (unsaved changes)' : ' (saved edits)') : '';
    var selectedFields = await selectFields({
      title: 'Paste edit settings to ' + ids.length + (ids.length === 1 ? ' photo' : ' photos'), source,
    });
    if (!selectedFields) return null;
    return apply(ids.slice(), copied.recipe, selectedFields, 'merge', 'Pasted selected edit settings', options);
  }
  /** @param {BatchRecipe} recipe @param {string} path @param {number} value */
  function put(recipe, path, value) {
    var parts = path.split('.'); var node = recipe;
    parts.slice(0, -1).forEach(function(part) {
      var child = node[part];
      node = child && typeof child === 'object' && !Array.isArray(child)
        ? /** @type {BatchRecipe} */ (child) : (node[part] = {});
    });
    var leaf = parts[parts.length - 1];
    if (leaf) node[leaf] = value;
  }
  /** @param {number[]} ids @param {HTMLDialogElement} modal */
  function selectionPreview(ids, modal) {
    var preview = element('div', null, modal); preview.className = 'development-preview';
    ids.slice(0, 6).forEach(function(id) {
      var img = element('img', null, preview); img.dataset.photoId = String(id); img.alt = 'Selected photo ' + id;
      img.src = '/thumbnails/' + id + '.jpg';
    });
    if (ids.length > 6) element('p', 'Showing 6 of ' + ids.length.toLocaleString() + ' selected photos.', modal);
    return preview;
  }

  /** @param {NumericBatchEditField} def @param {boolean} relative @param {Record<string, number | null>} summary
   * @param {HTMLInputElement} slider @param {HTMLInputElement} number @param {HTMLElement} note */
  function configureAdjustment(def, relative, summary, slider, number, note) {
    var span = def.max - def.min;
    [slider, number].forEach(function(input) {
      input.min = String(relative ? -span : def.min); input.max = String(relative ? span : def.max); input.step = String(def.step);
    });
    var current = summary[def.path];
    slider.value = String(relative ? 0 : (typeof current === 'number' ? current : def.default));
    number.value = !relative && current === null ? '' : slider.value;
    number.placeholder = current === null ? 'Mixed' : '';
    note.textContent = relative
      ? 'Adds this amount to each existing value, limited to the supported range. The amount resets after each change.'
      : (current === null ? 'Current values differ. Changing this control sets the same value on every selected photo.' : 'Sets this setting on every selected photo.');
  }

  // The setting and mode pickers and the slider/number pair they configure.
  /** @param {HTMLDialogElement} modal @param {BatchEditField[]} defs */
  function adjustmentControls(modal, defs) {
    var controls = element('fieldset', null, modal);
    element('legend', 'Adjust the selection', controls);
    var row = element('div', null, controls); row.className = 'development-control';
    var setting = element('select', null, row); setting.setAttribute('aria-label', 'Adjustment');
    defs.filter(function(f) { return f.min != null; }).forEach(function(def) {
      var option = element('option', def.label, setting); option.value = def.path;
    });
    var mode = element('select', null, row); mode.setAttribute('aria-label', 'Adjustment mode');
    [['merge', 'Set every photo to'], ['relative', 'Add to each photo']].forEach(function(pair) {
      var option = element('option', pair[1], mode); option.value = pair[0] || '';
    });
    var note = element('p', '', controls);
    var sliderRow = element('div', null, controls); sliderRow.className = 'development-control';
    var slider = element('input', null, sliderRow); slider.type = 'range'; slider.setAttribute('aria-label', 'Adjustment value');
    var number = element('input', null, sliderRow); number.type = 'number'; number.style.width = '90px'; number.setAttribute('aria-label', 'Numeric adjustment value');
    return {controls: controls, setting: setting, mode: mode, note: note, slider: slider, number: number};
  }

  // The "Reusable settings" group with its preset picker, disabled until
  // loadPresetOptions fills it. The caller adds the group's buttons.
  /** @param {HTMLDialogElement} modal */
  function presetControls(modal) {
    var more = element('fieldset', null, modal); element('legend', 'Reusable settings', more);
    var select = element('select', null, more); select.setAttribute('aria-label', 'Batch preset');
    var placeholder = element('option', 'Loading presets…', select); placeholder.value = '';
    select.disabled = true;
    var note = element('p', '', more); note.setAttribute('aria-live', 'polite');
    return {more: more, select: select, placeholder: placeholder, note: note};
  }

  // Presets are optional: a slow or failed request must not prevent
  // adjustments and clipboard paste once the selection summary is ready.
  /** @param {HTMLDialogElement} modal @param {ReturnType<typeof presetControls>} ui @param {(presets: BatchEditPreset[]) => void} onLoaded */
  function loadPresetOptions(modal, ui, onLoaded) {
    (/** @type {Promise<{presets?: BatchEditPreset[]}>} */ (safeFetch('/api/edit-presets', {}, {toast: false}))).then(function(data) {
      if (!modal.isConnected) return;
      var presets = data.presets || [];
      onLoaded(presets);
      presets.forEach(function(preset) { element('option', preset.name, ui.select).value = String(preset.id); });
      ui.placeholder.textContent = presets.length ? 'Select a preset…' : 'No presets saved';
      ui.select.disabled = !presets.length;
    }).catch(function() {
      if (!modal.isConnected) return;
      ui.placeholder.textContent = 'Presets unavailable';
      ui.note.textContent = 'Presets could not load. You can still adjust photos or paste edit settings.';
    });
  }

  /** @param {BatchEditField[]} defs @param {string} path */
  function numericField(defs, path) {
    var def = defs.find(function(f) { return f.path === path; });
    if (!def || def.min == null || def.max == null || def.step == null || def.default == null) {
      throw new Error('No numeric adjustment selected');
    }
    return /** @type {NumericBatchEditField} */ (def);
  }

  /** @param {number[]} ids @param {BatchEditOptions} [options] */
  async function open(ids, options) {
    ids = Array.from(new Set(ids));
    if (!ids.length) return;
    if (opening || activeDialog) return;
    opening = true;
    /** @type {BatchEditField[]} */
    var defs;
    try { defs = await fields(); } finally { opening = false; }
    var modal = dialog('Edit ' + ids.length.toLocaleString() + ' selected photos');
    activeDialog = modal;
    element('p', 'Changes save to this selection when you release a slider or finish entering a value. Each change can be undone from Edit History. Other settings stay unchanged.', modal);
    var preview = selectionPreview(ids, modal);
    var {controls, setting, mode, note, slider, number} = adjustmentControls(modal, defs);
    var presetUi = presetControls(modal);
    var more = presetUi.more, presetSelect = presetUi.select;
    var presetButton = button('Apply preset…', more, applyPreset); presetButton.disabled = true;
    button('Paste edit settings…', more, function() { perform(function() { return paste(ids, options); }); });
    var status = element('div', null, modal); status.className = 'development-status'; status.setAttribute('role', 'status');
    var actions = element('div', null, modal); actions.className = 'development-actions';
    var changed = false;
    var done = button('Done', actions, function() { modal.close(); });
    var busy = false;
    /** @type {Record<string, number | null>} */
    var summary = {};
    /** @type {BatchEditPreset[]} */
    var presets = [];
    function selectedDef() { return numericField(defs, setting.value); }
    function configure() { configureAdjustment(selectedDef(), mode.value === 'relative', summary, slider, number, note); }

    async function reloadSummary() {
      /** @type {{values: Record<string, number | null>}} */
      var data = await safeFetch('/api/photos/edit-recipe/summary', {
        method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify({photo_ids: ids}),
      }, {toast: false});
      summary = data.values;
      configure();
    }
    /** @param {boolean} value */
    function setBusy(value) { busy = value; controls.disabled = value; more.disabled = value; done.disabled = value; }
    /** @param {() => Promise<BatchEditResult | null>} action */
    async function perform(action) {
      if (busy) return;
      setBusy(true); status.classList.remove('error'); status.textContent = '';
      try {
        var data = await action();
        if (data) {
          changed ||= data.count > 0;
          status.textContent = resultMessage(data);
          preview.querySelectorAll('img').forEach(function(img) { img.src = '/thumbnails/' + img.dataset.photoId + '.jpg?v=' + Date.now(); });
          try { await reloadSummary(); } catch (_) { status.textContent += ' Reopen the editor to refresh current values.'; }
        } else status.textContent = '';
      } catch (error) {
        status.textContent = (error instanceof Error ? error.message : '') || 'Could not apply settings. Reopen the editor to check current values before retrying.';
        status.classList.add('error');
        // Never automatically retry a relative edit: a lost response can
        // arrive after the server committed the delta.
        try { await reloadSummary(); } catch (_) { /* Keep the original error. */ }
      } finally { setBusy(false); }
    }
    async function commit() {
      if (!number.value || !number.checkValidity()) { number.reportValidity(); return; }
      var value = Number(number.value); var path = setting.value; var operation = mode.value;
      if (operation === 'relative' && value === 0) return;
      var recipe = {}; put(recipe, path, value);
      await perform(function() { return apply(ids, recipe, [path], operation, (operation === 'relative' ? 'Adjusted ' : 'Set ') + selectedDef().label.toLowerCase() + ' on selection', options); });
    }
    async function applyPreset() {
      const preset = presets.find(function(p) { return String(p.id) === presetSelect.value; });
      if (!preset) return;
      await perform(async function() {
        var available = preset.fields || defs.filter(function(f) { return f.path.indexOf('adjustments.') === 0; }).map(function(f) { return f.path; });
        var selected = await selectFields({title: 'Apply preset “' + preset.name + '”', fields: available, available: available});
        if (!selected) return null;
        return apply(ids, preset.recipe || {}, selected, 'merge', 'Applied preset ' + preset.name, options);
      });
    }
    slider.addEventListener('input', function() { number.value = slider.value; });
    slider.addEventListener('change', commit);
    number.addEventListener('change', function() { slider.value = number.value; commit(); });
    number.addEventListener('keydown', function(event) { if (event.key === 'Enter') { event.preventDefault(); number.blur(); } });
    setting.addEventListener('change', configure); mode.addEventListener('change', configure);
    presetSelect.addEventListener('change', function() { presetButton.disabled = !presetSelect.value; });
    modal.addEventListener('cancel', function(event) { if (busy) event.preventDefault(); });
    modal.addEventListener('close', function() {
      activeDialog = null;
      modal.remove();
      if (changed) options?.onApplied?.();
    }, {once: true});
    modal.showModal(); setBusy(true);
    loadPresetOptions(modal, presetUi, function(loaded) { presets = loaded; });
    try {
      await reloadSummary();
      setBusy(false);
    } catch (error) {
      status.textContent = (error instanceof Error ? error.message : '') || 'Could not load selection settings.'; status.classList.add('error');
      busy = false; done.disabled = false;
    }
  }
  return {fields: fields, selectFields: selectFields, apply: apply, paste: paste, open: open, resultMessage: resultMessage};
})();
