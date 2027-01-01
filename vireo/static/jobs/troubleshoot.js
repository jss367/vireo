// Keep the review dialog outside the polling pane so refreshes cannot switch cases.
import { jobsElement } from './state.js';
import { safeFetch } from './shared.js';

/** @typedef {{case_id:string, summary:string, context:{version:string, os:string}}} CasePreview */

/** @param {CasePreview} preview */
export function chatPrompt(preview) {
  return 'Help me troubleshoot this Vireo job. Separate evidence from guesses, ask about missing details ' +
    'and suggest safe next steps. Do not assume my photos are safe. For a likely bug, draft an issue for review.\n\n' +
    preview.summary + '\nVireo ' + preview.context.version + ' on ' + preview.context.os;
}

/** @param {string} id */
export function connectedPrompt(id) {
  return 'Investigate Vireo case ' + id + ' with Vireo MCP. Start with get_error_context. ' +
    'Use only get_recent_errors, get_job_logs and get_system_health for further checks. ' +
    'Separate evidence from guesses. Never assume photos are safe. Suggest safe next steps. ' +
    'For a likely bug, use prepare_issue_report for my review. Do not change or submit anything.';
}

/** @param {string} summary */
function reviewReport(summary) {
  jobsElement('reportToggle', HTMLButtonElement).click();
  const description = jobsElement('reportDescription', HTMLTextAreaElement);
  description.value = summary + '\n\n';
  description.focus();
  description.setSelectionRange(description.value.length, description.value.length);
}

export function bindTroubleshooting() {
  const dialog = jobsElement('troubleshoot', HTMLDialogElement);
  const options = jobsElement('troubleOptions', HTMLElement);
  const text = jobsElement('troubleText', HTMLTextAreaElement);
  const status = jobsElement('troubleStatus', HTMLElement);
  /** @type {CasePreview | null} */
  let current = null;
  let revision = 0;

  jobsElement('jobDetailPane', HTMLElement).addEventListener('click', async event => {
    if (!(event.target instanceof Element)) return;
    const id = event.target.closest('[data-troubleshoot]')?.getAttribute('data-troubleshoot');
    if (!id || dialog.open) return;
    const request = ++revision;
    current = null;
    options.hidden = true;
    text.value = '';
    status.textContent = 'Preparing a local summary…';
    dialog.showModal();
    try {
      /** @type {CasePreview} */
      const data = await safeFetch('/api/jobs/' + encodeURIComponent(id) + '/troubleshoot', {method: 'POST'});
      if (request !== revision || !dialog.open) return;
      current = data;
      text.value = chatPrompt(data);
      status.textContent = 'Nothing has been sent.';
      options.hidden = false;
    } catch {
      if (request === revision) status.textContent = 'Unable to load this job. Retry or use Help → Report an issue.';
    }
  });

  /** @param {boolean} connected */
  async function copy(connected) {
    if (!current) return;
    const preview = current;
    const prompt = connected ? connectedPrompt(preview.case_id) : chatPrompt(preview);
    text.value = prompt;
    try {
      await navigator.clipboard.writeText(prompt);
      if (preview === current) status.textContent = 'Prompt copied. Paste it into your chat.';
    } catch {
      if (preview !== current) return;
      text.select();
      status.textContent = 'Use your device’s Copy command on the selected prompt.';
    }
  }
  jobsElement('copyTrouble', HTMLButtonElement).addEventListener('click', () => copy(false));
  jobsElement('copyCase', HTMLButtonElement).addEventListener('click', () => copy(true));
  jobsElement('reportTrouble', HTMLButtonElement).addEventListener('click', () => {
    if (!current) return;
    dialog.close();
    reviewReport(current.summary);
  });
  dialog.querySelectorAll('button[data-assistant]').forEach(button => {
    if (!(button instanceof HTMLButtonElement)) return;
    button.hidden = !window.__TAURI_INTERNALS__;
    button.addEventListener('click', async () => {
      if (!current || !window.__TAURI_INTERNALS__) return;
      const preview = current;
      try {
        await window.__TAURI_INTERNALS__.invoke('open_troubleshooting_chat',
          {assistant: button.dataset.assistant, caseId: preview.case_id});
        if (preview === current) status.textContent = 'If no chat opens, copy the connected prompt.';
      } catch {
        if (preview === current) status.textContent = 'Could not open the app. Copy the connected prompt instead.';
      }
    });
  });
}
