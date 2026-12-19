// The desktop owns confirmation and cleanup. Never send paths from the webview.
import { applyUninstall, formatBytes, isTauri, previewUninstall } from './shared.js';
import { settingsElement } from './page.js';

export function setupUninstall() {
  if (!isTauri()) return;
  const dialog = /** @type {HTMLDialogElement} */ (settingsElement('uninstallDialog'));
  const choices = /** @type {HTMLFieldSetElement} */ (settingsElement('uninstallChoices'));
  const inputs = Array.from(choices.querySelectorAll('input'));
  const status = settingsElement('uninstallStatus');
  const apply = /** @type {HTMLButtonElement} */ (settingsElement('applyUninstall'));
  const cancel = /** @type {HTMLButtonElement} */ (settingsElement('cancelUninstall'));
  /** @type {UninstallPlan | null} */
  let plan = null;
  let generation = 0;

  function selection() {
    return inputs.filter(input => input.checked && !input.disabled).map(input => input.value);
  }

  function refresh() {
    if (!plan) return;
    const selected = selection();
    const sizes = plan.sizes;
    const bytes = selected.reduce((sum, key) => sum + (sizes[key] || 0), 0);
    const missingCaches = selected.includes('catalog') && sizes.caches && !selected.includes('caches');
    status.toggleAttribute('data-error', !!missingCaches);
    status.textContent = missingCaches ? 'Also select image caches to prevent old previews from appearing in a new catalog.'
      : formatBytes(bytes) + ' selected. Only the catalog and settings go to the Trash. Other selected files are deleted permanently.';
    apply.disabled = !selected.length || !!missingCaches;
  }

  async function open() {
    const current = ++generation;
    plan = null;
    choices.disabled = apply.disabled = true;
    choices.hidden = true;
    status.removeAttribute('data-error');
    status.textContent = 'Measuring files on disk…';
    dialog.showModal();
    try {
      const result = await previewUninstall();
      if (current !== generation || !dialog.open) return;
      plan = result;
      settingsElement('uninstallCatalog').textContent = result.catalog;
      for (const input of inputs) {
        const key = input.value;
        const size = result.sizes[key] || 0;
        const reason = result.blocked[key];
        const row = /** @type {HTMLLabelElement} */ (input.closest('label'));
        row.querySelector('.review')?.remove();
        if (reason) {
          const note = document.createElement('small');
          note.className = 'review';
          note.textContent = reason;
          row.querySelector('span')?.append(note);
        }
        const amount = row.querySelector('strong');
        if (amount) amount.textContent = formatBytes(size);
        input.disabled = !size || !!reason;
        input.checked = !input.disabled && ['models', 'caches', 'logs'].includes(key);
      }
      choices.hidden = choices.disabled = false;
      refresh();
    } catch (error) {
      if (current !== generation) return;
      status.toggleAttribute('data-error', true);
      status.textContent = String(error);
    }
  }

  apply.addEventListener('click', async () => {
    if (!plan || apply.disabled) return;
    const selected = selection();
    cancel.disabled = choices.disabled = apply.disabled = true;
    status.textContent = 'Confirm in the desktop dialog, then wait for cleanup to finish…';
    try {
      await applyUninstall(selected, plan.stamp);
      refresh();
    } catch (error) {
      status.toggleAttribute('data-error', true);
      status.textContent = String(error);
      apply.disabled = false;
    } finally {
      choices.disabled = cancel.disabled = false;
    }
  });
  choices.addEventListener('change', refresh);
  dialog.addEventListener('cancel', event => { if (cancel.disabled) event.preventDefault(); });
  cancel.addEventListener('click', () => dialog.close());
  settingsElement('openUninstall').addEventListener('click', open);
  if (new URL(location.href).searchParams.get('uninstall') === '1') void open();
}
