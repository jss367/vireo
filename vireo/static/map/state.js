// Map page state. ES module: the page's other modules import `state` and read
// and write its fields; nothing here is a global.

/** @type {MapState} */
export const state = {
  /* The Leaflet map and its marker cluster group. createMap() (leaflet-map.js)
   * sets both from boot.js before anything draws; read them through mapView()
   * and markerGroup(). */
  map: null,
  markers: null,
  /* The species legend's element, set when Leaflet adds the control. The page
   * has one legend. */
  legendDiv: null,
  /* species name -> marker color, for the species the photos on the map show
   * most. */
  speciesColorMap: {},
  /* photo id -> marker, for the photos on the map. */
  photoMarkers: {},
  /* The photo whose sidebar card is highlighted and whose popup is open. */
  activePhotoId: null,
  /* The photos the sidebar lists, each photo's index among them, the element
   * that gives the list its full scroll height, and the pending animation
   * frame of a scroll-driven render. */
  sidebarPhotos: [],
  sidebarPhotoIndexes: {},
  sidebarSpacer: null,
  sidebarRenderFrame: null,
  /* The photo a `?photo_id=` deep link asks for. loadPhotos() takes it and
   * clears it, so only the first load is focused on it. */
  requestedPhotoId: null,
  /* The photo ids of a Browse selection opened with View on Map
   * (`?source=selection`), or null when the map shows the library. */
  selectionIds: null,
  /* Bumped by every loadPhotos() call. A response or a marker batch whose
   * epoch is no longer current is dropped. */
  loadPhotosEpoch: 0,
};
