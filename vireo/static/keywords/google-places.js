// Google Maps places for anything that names a location: the link-to-place
// dialog here and the Library's location field. Both can be open on one page
// and Google's script must be added once, so they share this loader.

import { googleMaps, setGoogleMapsCallback } from './shared.js';

const FIELDS = ['place_id', 'name', 'types', 'formatted_address', 'geometry', 'address_components'];
// Google may never answer a request made with a rejected key.
const ANSWER_MS = 15000;

/** @type {Promise<{key:string, preferEnglish:boolean}> | null} */ let config = null;

/** The Maps key and language from Settings. A failed read is tried again next time. */
export function mapsConfig() {
  return config ??= readConfig().catch(error => {
    config = null;
    throw error;
  });
}

async function readConfig() {
  const response = await fetch('/api/config');
  if (!response.ok) throw new Error('Could not read the Google Maps settings. Try again.');
  /** @type {{google_maps_api_key?:string, google_maps_prefer_english?:boolean}} */
  const saved = await response.json();
  return {key:(saved.google_maps_api_key || '').trim(), preferEnglish:saved.google_maps_prefer_english !== false};
}

/** @type {Promise<KeywordGoogle | undefined> | null} */ let loading = null;

/** Google's script, requested once. A failed load is tried again next time. */
export async function loadGoogleMaps() {
  const {key, preferEnglish} = await mapsConfig();
  if (!key) throw new Error('Add a Google Maps API key in Settings to search for places.', {cause:'key'});
  return loading ??= addScript(key, preferEnglish).catch(error => {
    loading = null;
    throw error;
  });
}

/** @param {string} key @param {boolean} preferEnglish @returns {Promise<KeywordGoogle | undefined>} */
function addScript(key, preferEnglish) {
  return new Promise((resolve, reject) => {
    setGoogleMapsCallback(() => resolve(googleMaps()));
    const script = document.createElement('script');
    script.src = 'https://maps.googleapis.com/maps/api/js?key=' + encodeURIComponent(key) +
      '&libraries=places' + (preferEnglish ? '&language=en' : '') + '&loading=async&callback=_gmapsCallback';
    script.async = true;
    script.addEventListener('error', () => {
      script.remove();
      reject(new Error('Google Maps could not be loaded. Check your connection and try again.'));
    });
    document.head.appendChild(script);
  });
}

/** The place as the server stores it, or null without an id and a point.
 * @param {KeywordGooglePlace | null | undefined} place @returns {KeywordPlaceSubmission | null} */
export function normalizeGooglePlaceForSubmit(place) {
  if (!place || !place.place_id) return null;
  const point = place.geometry && place.geometry.location;
  const lat = point && (typeof point.lat === 'function' ? point.lat() : point.lat);
  const lng = point && (typeof point.lng === 'function' ? point.lng() : point.lng);
  if (lat == null || lng == null) return null;
  return {
    place_id: place.place_id,
    name: place.name || place.formatted_address || '',
    types: Array.isArray(place.types) ? place.types : [],
    lat, lng,
    address_components: (place.address_components || []).map(part => ({
      name: part.long_name || part.name || '',
      short_name: part.short_name || '',
      types: part.types || [],
    })),
  };
}

/** Attach Google's own suggestion menu to a field.
 * @param {HTMLInputElement} input @returns {Promise<KeywordAutocomplete>} */
export async function placeAutocomplete(input) {
  const {Autocomplete} = await placesLibrary();
  return new Autocomplete(input, {types:['geocode', 'establishment'], fields:FIELDS});
}

async function placesLibrary() {
  const places = (await loadGoogleMaps())?.maps?.places;
  if (!places) throw new Error('Google Maps did not provide place search. Check the key.', {cause:'key'});
  return places;
}

/** One Google request as a promise. @template T
 * @param {(done:(value:T | null, status:string) => void) => void} send @returns {Promise<T | null>} */
function answer(send) {
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error('Google Maps did not answer. Check the key.', {cause:'key'})), ANSWER_MS);
    send((value, status) => {
      clearTimeout(timer);
      if (status === 'OK') resolve(value);
      else if (status === 'ZERO_RESULTS') resolve(null);
      else if (status === 'REQUEST_DENIED') reject(new Error('Google Maps refused the search. Check the key.', {cause:'key'}));
      else reject(new Error('Google Maps search failed (' + status + '). Try again.'));
    });
  });
}

/**
 * Places matching `text`. `load` fetches the point and address of the one the
 * user picks; the shared token lets Google bill the search and pick together.
 * @param {string} text
 * @returns {Promise<{name:string, area:string, load:() => Promise<KeywordPlaceSubmission>}[]>}
 */
export async function searchPlaces(text) {
  const places = await placesLibrary();
  const sessionToken = new places.AutocompleteSessionToken();
  const matches = await answer(/** @param {(value:KeywordPrediction[] | null, status:string) => void} done */ done =>
    new places.AutocompleteService().getPlacePredictions({input:text, sessionToken}, done));
  return (matches || []).map(match => ({
    name: match.structured_formatting.main_text,
    area: match.structured_formatting.secondary_text || '',
    async load() {
      const found = await answer(/** @param {(value:KeywordGooglePlace | null, status:string) => void} done */ done =>
        new places.PlacesService(document.createElement('div')).getDetails(
          {placeId:match.place_id, sessionToken, fields:FIELDS}, done));
      const place = normalizeGooglePlaceForSubmit(found);
      if (!place) throw new Error('Google Maps has no position for this place. Choose another.');
      return place;
    },
  }));
}
