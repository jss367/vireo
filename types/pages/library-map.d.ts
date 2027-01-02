// The Library API shares one coordinate source between the map and Inspector.
interface LibraryGps {
  id: number;
  lat: number;
  lng: number;
  source: 'pin' | 'reviewed' | 'gpx' | 'camera' | 'assigned';
  place: string | null;
  accuracy_m: number | null;
}
interface LibraryMapPhoto extends LibraryGps {
  filename: string;
  species: string[];
  species_labels?: string[];
  timestamp: string | null;
  rating: number | null;
}
type LibraryMapMedia = (id:number) => string;
type LibraryMapDetail = (id:number) => Promise<void>;
interface LibraryMapResult { points: LibraryMapPhoto[]; located: number; limit: number }

// Only the Leaflet and MarkerCluster methods used on the Library page.
interface LibraryPoint {lat:number; lng:number}
interface LibraryMap {
  setView(center: PinPair | LibraryPoint, zoom: number, options?: {animate:boolean}): this;
  getZoom(): number;
  openPopup(content:HTMLElement, point:PinPair, options:{offset: PinPair}): this;
  closePopup(): this;
  fitBounds(points: unknown, options: {padding: PinPair; maxZoom: number}): this;
  invalidateSize(options: {pan:boolean}): void;
  on(event: string, handler: () => void): this;
  remove(): void;
}
interface LibraryLayer {addTo(map: LibraryMap): this; remove(): this}
interface LibraryTiles extends LibraryLayer {
  on(event:'tileerror'|'tileload', handler:()=>void): this;
}
interface LibraryMarker {
  bindPopup(content: () => HTMLElement): this;
  on(event: 'click', handler: () => void): this;
}
interface LibraryCluster {
  getAllChildMarkers(): LibraryMarker[];
  getChildCount(): number;
  getLatLng(): LibraryPoint;
}
interface LibraryClusters extends LibraryLayer {
  addLayers(markers: LibraryMarker[]): this;
  on(event:string, handler:(event:{layer:LibraryCluster})=>void): this;
}
interface LibraryTooltip extends LibraryLayer {
  setContent(content:HTMLElement):this;
  setLatLng(point:LibraryPoint):this;
}
interface LibraryLeaflet {
  map(container:HTMLElement, options?:Record<string,unknown>): LibraryMap;
  tileLayer(url:string, options:{attribution:string;maxZoom:number;maxNativeZoom:number}): LibraryTiles;
  marker(point:PinPair, options:{icon:object; title:string; alt:string}):LibraryMarker;
  circle(point:PinPair, options:Record<string, unknown>):LibraryLayer & {getBounds():unknown};
  circleMarker(point:PinPair, options:Record<string,unknown>):LibraryLayer;
  divIcon(options:{className:string;html:string|HTMLElement;iconSize:PinPair;popupAnchor?:PinPair}):object;
  markerClusterGroup(options:{
    iconCreateFunction:(cluster:LibraryCluster)=>object;
    showCoverageOnHover:boolean;
    zoomToBoundsOnClick:boolean;
    spiderfyOnMaxZoom:boolean;
  }):LibraryClusters;
  tooltip(options:Record<string,unknown>):LibraryTooltip;
}
