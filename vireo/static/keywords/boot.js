import { bindManager } from './manager.js';
import { state } from './state.js';
import { loadKeywords } from './loading.js';
import { openLinkPlaceModal } from './link-place.js';
import { openLinkPlaceFromUrl } from './shared.js';

bindManager();
loadKeywords().then(() => openLinkPlaceFromUrl(state.allKeywords, openLinkPlaceModal));
