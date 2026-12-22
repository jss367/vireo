"""Progressively enhance the published site's local photo links."""

VIEWER = r"""
(() => {
  const viewer = document.querySelector('.viewer');
  if (!viewer.showModal) return;
  // Fullscreen puts its target above other top-layer elements, including
  // modal dialogs. Use the dialog's contents so the photo stays on top.
  const stage = viewer.querySelector('.stage');
  const image = viewer.querySelector('img');
  const name = viewer.querySelector('.viewer-caption a');
  const details = viewer.querySelector('.viewer-caption span');
  const tools = document.querySelector('.photo-tools');
  const tiles = Array.from(document.querySelectorAll('.tile'));
  let photos = [];
  let index = 0;
  let timer;

  function photoFor(tile) {
    const box = document.getElementById(tile.hash.slice(1));
    const img = box.querySelector('img');
    return {
      image: img.getAttribute('src'), name: img.alt, date: box.dataset.date,
      href: box.querySelector('figcaption a')?.getAttribute('href')
    };
  }

  function select(tile) {
    // Keep the selected map location separate. Highlights span all sections.
    const place = tile.closest('.place');
    const group = place ? Array.from(place.querySelectorAll('.tile')) : tiles;
    if (typeof familyPhotos !== 'undefined') {
      const current = photoFor(tile);
      index = familyPhotos.findIndex(p => p.href === current.href && p.image === current.image);
      if (index >= 0) {
        photos = familyPhotos;
        return;
      }
    }
    photos = group.map(photoFor);
    index = group.indexOf(tile);
  }

  function reveal() {
    viewer.classList.remove('quiet');
    clearTimeout(timer);
    if (viewer.classList.contains('immersive')) {
      timer = setTimeout(() => viewer.classList.add('quiet'), 1800);
    }
  }

  function setImmersive(active) {
    viewer.classList.toggle('immersive', active);
    const button = viewer.querySelector('.expand');
    const label = active ? 'Exit full screen' : 'Full screen';
    button.setAttribute('aria-label', label);
    button.title = label + ' (F)';
    if (active) viewer.focus({preventScroll: true});
    reveal();
  }

  async function toggleFullscreen() {
    if (viewer.classList.contains('immersive')) {
      if (document.fullscreenElement === stage) await document.exitFullscreen();
      setImmersive(false);
      return;
    }
    // Keep an edge-to-edge view even if the browser denies native fullscreen.
    setImmersive(true);
    try {
      await stage.requestFullscreen?.();
    } catch {
      // An embedded host may disallow fullscreen.
    }
  }

  function updateControls(container) {
    container.querySelector('.prev').disabled = index === 0;
    container.querySelector('.next').disabled = index === photos.length - 1;
  }

  function show(position) {
    if (!photos[position]) return;
    index = position;
    const photo = photos[index];
    image.src = photo.image;
    image.alt = name.textContent = photo.name;
    if (photo.href) name.href = photo.href;
    else name.removeAttribute('href');
    details.textContent = (photo.date ? ' · ' + photo.date : '') + ' · ' + (index + 1) + ' / ' + photos.length;
    updateControls(viewer);
    if (!viewer.open) viewer.showModal();
    reveal();
  }

  function selectedTile() {
    return document.activeElement.closest('.tile') || tiles[0];
  }

  function step(delta) {
    if (!viewer.open) select(selectedTile());
    show(index + delta);
  }

  function expand() {
    if (!viewer.open) {
      select(selectedTile());
      show(index);
    }
    toggleFullscreen();
  }

  for (const container of [viewer, tools].filter(Boolean)) {
    container.querySelector('.prev').addEventListener('click', () => step(-1));
    container.querySelector('.next').addEventListener('click', () => step(1));
    container.querySelector('.expand').addEventListener('click', expand);
  }
  if (tools) {
    select(tiles[0]);
    updateControls(tools);
    tools.querySelector('.position').textContent = (index + 1) + ' / ' + photos.length;
    tools.hidden = false;
  }

  for (const tile of tiles) {
    tile.addEventListener('click', event => {
      if (event.ctrlKey || event.metaKey || event.shiftKey || event.altKey) return;
      event.preventDefault();
      select(tile);
      show(index);
      if (tools) toggleFullscreen();
    });
  }

  document.addEventListener('keydown', event => {
    if (event.defaultPrevented || event.ctrlKey || event.metaKey || event.altKey ||
        event.target.closest('input,select,textarea,[contenteditable]') || (!viewer.open && !tools)) return;
    if (event.key === 'ArrowLeft') step(-1);
    else if (event.key === 'ArrowRight') step(1);
    else if (event.key.toLowerCase() === 'f') {
      if (!event.repeat) expand();
    } else return;
    event.preventDefault();
  });
  document.addEventListener('fullscreenchange', () => {
    if (!document.fullscreenElement) setImmersive(false);
  });
  viewer.addEventListener('cancel', event => {
    if (viewer.classList.contains('immersive')) {
      event.preventDefault();
      toggleFullscreen();
    }
  });
  viewer.addEventListener('close', () => {
    if (document.fullscreenElement === stage) document.exitFullscreen();
    setImmersive(false);
  });
  viewer.querySelector('.lightbox-close').addEventListener('click', () => viewer.close());
  image.addEventListener('click', toggleFullscreen);
  viewer.addEventListener('pointermove', reveal);
  viewer.addEventListener('focusin', reveal);
  let start;
  image.addEventListener('touchstart', event => {
    start = event.touches.length === 1 ? event.touches[0] : null;
  });
  image.addEventListener('touchend', event => {
    if (!start || event.touches.length) return;
    const dx = event.changedTouches[0].clientX - start.clientX;
    const dy = event.changedTouches[0].clientY - start.clientY;
    if (Math.abs(dx) > Math.max(50, Math.abs(dy) * 1.5)) {
      event.preventDefault();
      step(dx < 0 ? 1 : -1);
    }
  });
})();
"""
