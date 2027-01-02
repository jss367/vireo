// Manual photo pins and the Leaflet objects loaded only for the map editor.
interface BrowsePinPoint {latitude: number; longitude: number}
interface BrowsePinPhoto {
  id: number;
  filename: string;
  source: 'camera' | 'gpx' | 'reviewed' | 'none' | 'assigned' | 'pin';
  pin: BrowsePinPoint | null;
  place: string | null;
  center: BrowsePinPoint | null;
  /** The camera recorded a position, which a pin overrides until it is removed. */
  camera_gps: boolean;
  can_pin: boolean;
}
interface BrowsePinPreview {photos: BrowsePinPhoto[]; token: string}
type PinPair = [number, number];
interface PinLatLng {lat: number; lng: number; wrap(): PinLatLng}
interface PinMap {
  setView(point: PinPair, zoom: number, options?: {animate: boolean}): this;
  getZoom(): number;
  on(event: 'click', listener: (event: {latlng: PinLatLng}) => void): this;
  remove(): void;
}
interface PinMarker {
  addTo(map: PinMap): this;
  remove(): void;
  setLatLng(point: PinPair): this;
  getLatLng(): PinLatLng;
  on(event: 'dragend', listener: () => void): this;
}
interface PinLayer {addTo(map: PinMap): this; remove(): void}
interface PinTileLayer extends PinLayer {
  on(event: 'tileerror' | 'tileload', listener: () => void): this;
}
interface PinLeaflet {
  map(element: HTMLElement, options: {worldCopyJump: boolean; zoomAnimation: boolean}): PinMap;
  tileLayer(url: string, options: {attribution: string; maxZoom: number}): PinTileLayer;
  circleMarker(point: PinPair, options: {color: string; fillColor: string; fillOpacity: number; weight: number; radius: number; interactive: boolean}): PinLayer;
  divIcon(options: {className: string; iconSize: PinPair; iconAnchor: PinPair}): object;
  marker(point: PinPair, options: {draggable: boolean; icon: object; title: string}): PinMarker;
}
