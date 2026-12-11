/* Thumbnails that fail to load. The sidebar cards, the cluster preview and the
   marker popups render their images as markup with a `data-if-broken`
   attribute instead of a handler: "hide" keeps the image's space and makes it
   invisible, "collapse" takes it out of the layout. */

/* An image's error event does not bubble, so the document catches it in the
 * capture phase, wherever Leaflet or the page put the image. */
export function bindBrokenImages() {
  document.addEventListener('error', function(event) {
    var image = event.target;
    if (!(image instanceof HTMLImageElement)) return;
    if (image.dataset.ifBroken === 'hide') image.style.visibility = 'hidden';
    else if (image.dataset.ifBroken === 'collapse') image.style.display = 'none';
  }, true);
}
