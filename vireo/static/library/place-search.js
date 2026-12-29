import {button, node} from './controls.js';
import {googlePlaces} from './shared.js';

/** @typedef {import('./inspector-tags.js').Choice} Choice */

/**
 * Offer Google Maps places for the text in a location field. Text is sent to
 * Google only when the user presses the button.
 * @param {HTMLInputElement} input @param {(choice:Promise<Choice>) => void} choose @param {AbortSignal} signal
 */
export function placeSearch(input, choose, signal) {
  const panel = node('div','','li-choices');
  const status = node('small');
  status.setAttribute('role','status');
  const list = node('div');
  const search = button('Search Google Maps', find);
  // Editing the text, or picking a place, drops the answer to an older search.
  let current = 0;
  function reset() {
    current++;
    status.replaceChildren();
    list.replaceChildren();
    panel.replaceChildren();
  }
  function offer() {
    reset();
    panel.append(search,status,list);
  }
  /** @param {unknown} error */
  function report(error) {
    status.textContent = error instanceof Error ? error.message : 'Google Maps search failed. Try again.';
    if (!(error instanceof Error) || error.cause !== 'key') return;
    const settings = node('a','Open Settings');
    settings.href = '/settings#google-maps';
    status.append(' ',settings);
  }
  async function find() {
    const run = ++current;
    const text = input.value.trim();
    const stale = () => signal.aborted || run !== current;
    list.replaceChildren();
    status.textContent = 'Searching Google Maps…';
    try {
      const places = await (await googlePlaces()).searchPlaces(text);
      if (stale()) return;
      status.textContent = places.length ? 'Results from Google Maps' : 'No places found on Google Maps.';
      for (const place of places) {
        const label = [place.name,place.area].filter(Boolean).join(' · ');
        list.append(button(label, () => pick(place,label)));
      }
      if (document.activeElement === search) list.querySelector('button')?.focus();
    } catch (error) {
      if (!stale()) report(error);
    }
  }
  /** @param {{name:string, load:() => Promise<KeywordPlaceSubmission>}} place @param {string} label */
  function pick(place, label) {
    offer();
    const run = current;
    search.remove();
    status.textContent = 'From Google Maps: ' + label;
    input.value = place.name;
    input.focus();
    const choice = place.load().then(found => ({name:found.name, change:{place_id:found.place_id, place:found}}));
    choose(choice);
    choice.catch(error => {
      if (signal.aborted || run !== current) return;
      offer();
      report(error);
    });
  }
  return {panel, offer, reset};
}
