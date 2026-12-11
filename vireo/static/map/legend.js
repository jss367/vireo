/* The species legend, a Leaflet control in the map's bottom-left corner.
   Clicking its title collapses it. */

import { mapView } from './leaflet-map.js';
import { escapeHtml, leaflet } from './shared.js';
import { NO_SPECIES_COLOR, OTHER_SPECIES_COLOR } from './species.js';
import { state } from './state.js';

/* Add the legend to the map. Leaflet builds the control's element here, and
 * updateLegend() fills it. */
export function addLegend() {
  var L = leaflet();
  var LegendControl = L.Control.extend({
    options: { position: 'bottomleft' },
    onAdd: function() {
      var div = L.DomUtil.create('div', 'species-legend');
      state.legendDiv = div;
      div.innerHTML = '<div class="legend-title">Species</div><div class="legend-items"></div>';
      /** @type {HTMLElement} */ (div.querySelector('.legend-title')).addEventListener('click', function() {
        div.classList.toggle('collapsed');
      });
      L.DomEvent.disableClickPropagation(div);
      L.DomEvent.disableScrollPropagation(div);
      return div;
    },
  });
  new LegendControl().addTo(mapView());
}

/* List the species in `colorMap`, then "Other" when there are any, then "No
 * species". */
/** @param {Record<string, string>} colorMap */
export function updateLegend(colorMap) {
  var legendDiv = state.legendDiv;
  if (!legendDiv) return;
  var items = /** @type {HTMLElement} */ (legendDiv.querySelector('.legend-items'));
  var html = '';
  var entries = Object.keys(colorMap).sort();
  entries.forEach(function(sp) {
    html += '<div class="legend-item"><span class="species-dot" style="background:'
      + colorMap[sp] + '"></span>' + escapeHtml(sp) + '</div>';
  });
  if (entries.length > 0) {
    html += '<div class="legend-item"><span class="species-dot" style="background:'
      + OTHER_SPECIES_COLOR + '"></span>Other</div>';
  }
  html += '<div class="legend-item"><span class="species-dot" style="background:'
    + NO_SPECIES_COLOR + '"></span>No species</div>';
  items.innerHTML = html;
  legendDiv.style.display = '';
}
