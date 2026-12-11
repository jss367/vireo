/* Species colors: the photos' most common species each get a palette color,
   which their markers, sidebar dots and the legend share. */

import { leaflet } from './shared.js';
import { state } from './state.js';

var SPECIES_COLORS = [
  '#e6194b', '#3cb44b', '#ffe119', '#4363d8',
  '#f58231', '#911eb4', '#42d4f4', '#f032e6'
];
export var NO_SPECIES_COLOR = '#5b8fa8';
export var OTHER_SPECIES_COLOR = '#888888';

/** @param {MapPhoto[]} photos */
export function assignSpeciesColors(photos) {
  /** @type {Record<string, number>} */
  var counts = {};
  photos.forEach(function(p) {
    if (p.species) counts[p.species] = (counts[p.species] || 0) + 1;
  });
  var sorted = Object.keys(counts).sort(function(a, b) { return (counts[b] || 0) - (counts[a] || 0); });
  /** @type {Record<string, string>} */
  var colorMap = {};
  sorted.slice(0, SPECIES_COLORS.length).forEach(function(sp, i) {
    colorMap[sp] = SPECIES_COLORS[i] || OTHER_SPECIES_COLOR;
  });
  state.speciesColorMap = colorMap;
}

/** @param {string | null | undefined} species */
export function getSpeciesColor(species) {
  if (!species) return NO_SPECIES_COLOR;
  return state.speciesColorMap[species] || OTHER_SPECIES_COLOR;
}

/** @param {string} color */
export function makeCircleIcon(color) {
  return leaflet().divIcon({
    className: '',
    html: '<div style="width:14px;height:14px;border-radius:50%;background:' + color
      + ';border:2px solid var(--text-primary);box-shadow:0 1px 3px rgba(0,0,0,.4);"></div>',
    iconSize: [14, 14],
    iconAnchor: [7, 7],
    popupAnchor: [0, -8],
  });
}
