// The OS browser receives the authorization request. Only the Settings page
// that started it can finish the exchange through Vireo's authenticated API.
import { openExternalWithRecovery, safeFetch } from './shared.js';

/** @template T @param {string} action @param {object} body @returns {Promise<T>} */
function post(action, body) {
  return safeFetch('/api/inat/oauth/' + action, {
    method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify(body),
  }, {toast: false});
}

/** @param {string} id @param {() => boolean} active */
async function waitForAuthorization(id, active) {
  while (active()) {
    await new Promise(resolve => setTimeout(resolve, 1000));
    if (!active()) return false;
    /** @type {{ready: boolean}} */
    const check = await safeFetch('/api/inat/oauth?attempt=' + encodeURIComponent(id), {}, {toast: false});
    if (check.ready) return active();
  }
  return false;
}

export async function setupInatAccount() {
  const setup = /** @type {HTMLDetailsElement} */ (document.getElementById('inatAppSetup'));
  const client = /** @type {HTMLInputElement} */ (document.getElementById('inatClientId'));
  const status = /** @type {HTMLElement} */ (document.getElementById('inatAccountStatus'));
  const manual = /** @type {HTMLElement} */ (document.getElementById('inatManual'));
  const connect = /** @type {HTMLButtonElement} */ (document.getElementById('inatConnect'));
  const cancel = /** @type {HTMLButtonElement} */ (document.getElementById('inatCancel'));
  const disconnect = /** @type {HTMLButtonElement} */ (document.getElementById('inatDisconnect'));
  let pending = '';

  /** @param {string} login */
  function showAccount(login) {
    status.classList.remove('error');
    status.textContent = login ? 'Connected as ' + login : '';
    setup.hidden = manual.hidden = connect.hidden = !!login;
    setup.open = !client.value;
    disconnect.hidden = !login;
    client.disabled = connect.disabled = disconnect.disabled = false;
    cancel.hidden = true;
  }

  /** @param {unknown} error */
  function failed(error) {
    status.classList.add('error');
    status.textContent = error instanceof Error ? error.message : 'Could not connect to iNaturalist.';
  }

  try {
    /** @type {{login: string, client_id: string, redirect_uri: string}} */
    const data = await safeFetch('/api/inat/oauth', {}, {toast: false});
    client.value = data.client_id;
    /** @type {HTMLElement} */ (document.getElementById('inatRedirect')).textContent = data.redirect_uri;
    showAccount(data.login);
  } catch (error) {
    failed(error);
    return;
  }

  connect.addEventListener('click', async () => {
    if (!client.value.trim()) {
      setup.open = true;
      failed(new Error('Enter the public application ID from iNaturalist.'));
      client.focus();
      return;
    }
    client.disabled = connect.disabled = true;
    status.classList.remove('error');
    status.textContent = 'Opening iNaturalist…';
    let id = '';
    try {
      /** @type {{attempt: string, authorize_url: string}} */
      const start = await post('start', {client_id: client.value.trim()});
      pending = id = start.attempt;
      await openExternalWithRecovery(start.authorize_url);
      status.textContent = 'Approve access in your browser, then return here within five minutes.';
      cancel.hidden = false;
      if (!await waitForAuthorization(id, () => pending === id)) return;
      cancel.hidden = true;
      status.textContent = 'Connecting to iNaturalist…';
      /** @type {{login: string}} */
      const result = await post('finish', {attempt: id});
      pending = '';
      showAccount(result.login);
    } catch (error) {
      if (pending !== id) return;
      pending = '';
      showAccount('');
      failed(error);
    }
  });

  cancel.addEventListener('click', async () => {
    const attempt = pending;
    pending = '';
    cancel.hidden = true;
    try {
      await post('finish', {attempt, cancel: true});
      showAccount('');
    } catch (error) {
      showAccount('');
      failed(error);
    }
  });

  disconnect.addEventListener('click', async () => {
    disconnect.disabled = true;
    try {
      await post('disconnect', {});
      showAccount('');
      status.textContent = 'Disconnected. Any saved manual token can still be used.';
    } catch (error) {
      disconnect.disabled = false;
      failed(error);
    }
  });
}
