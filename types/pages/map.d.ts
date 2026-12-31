/// <reference path="../gps-jumps.d.ts" />
/// <reference path="../time.d.ts" />
// The Map page (vireo/static/map/): the photos and counts /api/photos/geo
// returns, the page's state object, the parts of Leaflet and
// Leaflet.markercluster the page uses, and the shared globals its shared.js
// reads.

interface MapPhoto {
  id: number;
  latitude: number;
  longitude: number;
  filename?: string;
  species?: string | null;
  timestamp?: string | null;
  rating?: number | null;
  coord_source?: string | null;
  review_source?: string | null;
  keyword_location_name?: string | null;
}
interface MapUnplottableFocus {
  id?: number; filename?: string; reason?: string;
  location_keywords?: {id: number; name: string}[];
}
interface MapSelectionSummary {
  selected: number; hidden_by_filters: number; without_location: number;
  folder_unavailable: number; not_in_workspace: number; shown: number;
}
interface MapGeoResponse {
  photos: MapPhoto[];
  selection?: MapSelectionSummary;
  total_without_coordinates: number; total_photos: number; total_geolocated: number;
  truncated: boolean; total_filtered: number; render_limit: number;
  visual?: unknown;
  unplottable_focus?: MapUnplottableFocus | null;
}

interface MapState {
  map: L.Map | null;
  markers: L.MarkerClusterGroup | null;
  legendDiv: HTMLElement | null;
  speciesColorMap: Record<string, string>;
  photoMarkers: Record<string, L.Marker>;
  activePhotoId: number | null;
  sidebarPhotos: MapPhoto[];
  sidebarPhotoIndexes: Record<string, number>;
  sidebarSpacer: HTMLElement | null;
  sidebarRenderFrame: number | null;
  requestedPhotoId: number | null;
  selectionIds: number[] | null;
  loadPhotosEpoch: number;
}

declare namespace L {
  type LatLngTuple = [number, number];
  interface LatLng { lat: number; lng: number; wrap(): LatLng }
  interface Point { x: number; y: number }
  interface LatLngBounds {}
  interface Layer {}
  interface TileLayer extends Layer {}
  interface Icon {}
  interface Marker extends Layer {
    addTo(map: Map): this;
    bindPopup(html: string): this;
    openPopup(): this;
    getLatLng(): LatLng;
    on(event: string, handler: () => void): this;
    _photoData?: MapPhoto;
  }
  interface MarkerCluster extends Layer {
    getAllChildMarkers(): Marker[];
    getLatLng(): LatLng;
  }
  interface MarkerClusterEvent { layer: MarkerCluster }
  interface MarkerClusterGroup extends Layer {
    addLayer(marker: Marker): this;
    addLayers?(markers: Marker[]): this;
    clearLayers(): this;
    getBounds(): LatLngBounds;
    zoomToShowLayer(marker: Marker, callback: () => void): void;
    on(event: string, handler: (event: MarkerClusterEvent) => void): this;
  }
  interface Map {
    setView(center: LatLngTuple | LatLng, zoom: number): this;
    addLayer(layer: Layer): this;
    getZoom(): number;
    latLngToContainerPoint(point: LatLng): Point;
    fitBounds(bounds: LatLngBounds, options: {padding: LatLngTuple; maxZoom?: number}): this;
    removeLayer(layer: Layer): this;
    on(event: 'click', handler: (event: {latlng: LatLng}) => void): this;
    invalidateSize(options: {pan: boolean; debounceMoveend: boolean}): this;
  }
  interface Control { addTo(map: Map): this }
  interface ControlOptions { position: string }
  function map(containerId: string, options: Record<string, unknown>): Map;
  function tileLayer(url: string, options: {attribution: string; maxZoom: number}): TileLayer;
  interface Polyline extends Layer {
    bindTooltip(html: string, options: {permanent:boolean; direction:string; className:string}): this;
  }
  function polyline(points: LatLngTuple[][], options: {color:string; weight:number; dashArray:string}): Polyline;
  function markerClusterGroup(): MarkerClusterGroup;
  function marker(point: LatLngTuple, options: {icon: Icon}): Marker;
  function divIcon(options: {className: string; html: string; iconSize: LatLngTuple;
    iconAnchor: LatLngTuple; popupAnchor: LatLngTuple}): Icon;
  const control: {layers(layers: Record<string, TileLayer>): Control};
  const Control: {
    extend<T extends object>(members: T & {options: ControlOptions; onAdd(): HTMLElement}): new() => T & Control;
  };
  const DomUtil: {create(tag: string, className: string): HTMLElement};
  const DomEvent: {
    disableClickPropagation(element: HTMLElement): void;
    disableScrollPropagation(element: HTMLElement): void;
  };
}

interface MapFilterController {
  init(options: {page: string; root: HTMLElement | null; scopeLabel: string; onChange: () => void}): Promise<unknown>;
  getRules?(): unknown[] | {rules?: unknown[]};
  getVisual?(): unknown;
  setResultTotal?(total: number): void;
  setVisualInfo?(info: unknown): void;
}
// What shared.js reads: Leaflet, the filter bar (vireo-filter.js),
// vireo-utils.js and the navbar's bridge (navbar-globals.js).
interface Window {
  L?: typeof L;
  VireoFilter?: MapFilterController;
  escapeHtml(value: unknown): string;
  escapeAttr(value: unknown): string;
  photoThumbnailUrl(photo: {id: number} | null | undefined): string;
  safeFetch<T>(url: string, init?: RequestInit, options?: {toast?: boolean}): Promise<T>;
  showToast?(message: string, kind?: string): void;
}
