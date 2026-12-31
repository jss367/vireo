// CSS, scripts and the catalog travel with the photographs, even on file://.
(() => {
'use strict';

const root = document.body.dataset.root;
function withArrow(button, label) {
  button.replaceChildren(label, document.querySelector('#arrow').content.cloneNode(true));
}

function photoViewer() {
  const dialog = document.querySelector('dialog');
  const find = selector => dialog.querySelector(selector);
  const stage = find('.stage');
  const image = find('.picture img');
  const strip = find('.strip');
  const copy = find('.share button');
  const link = find('.share input');
  const visited = new Set();
  const local = location.protocol === 'file:';
  if (local) copy.textContent = 'Photo link';
  const storageKey = 'vireo-viewed:' + new URL(root + './', location.href).pathname;
  let photos = [];
  let index = 0;
  let last;
  function refresh() {
    try {
      const ids = JSON.parse(window.sessionStorage.getItem(storageKey) || '[]');
      for (const id of ids) visited.add(id);
      last = ids.at(-1);
    } catch {
      // Storage may be disabled. Progress still works within this page.
    }
  }
  refresh();
  let touch;

  function nextUnseen(sequence) {
    const start = sequence.findIndex(item => item.id === last) + 1;
    return sequence.slice(start).concat(sequence.slice(0, start))
      .find(item => !visited.has(item.id)) ?? sequence[0];
  }

  function show(position, featured = false) {
    const photo = photos[position];
    if (!photo) return;
    index = position;
    last = photo.id;
    visited.delete(last);
    visited.add(last);
    try {
      window.sessionStorage.setItem(storageKey, JSON.stringify([...visited]));
    } catch {
      // Private browsing may disallow writes.
    }
    const { species, genus, family } = photo;
    // Give Back one entry per viewing session, regardless of how many photos
    // the visitor traverses. A direct link has no previous gallery entry.
    const hash = /^\d+$/.test(last) ? '#photo-' + last : '';
    if (hash && location.hash !== hash) {
      try {
        if (dialog.open) history.replaceState(history.state, '', hash);
        else history.pushState({ fragment: location.hash, viewing: true, featured }, '', hash);
      } catch {
        // Safari can throttle history writes during fast arrow-key repeats.
      }
    }
    copy.textContent = local ? 'Photo link' : 'Copy link';
    copy.hidden = !hash;
    link.hidden = true;
    image.src = root + photo.image;
    image.alt = species.name;
    find('.position').textContent = `${index + 1} of ${photos.length}`;
    find('progress').max = photos.length;
    find('progress').value = index + 1;
    find('.family').hidden = !family;
    if (family) {
      find('.family').href = root + family.href;
      find('.family').textContent = family.name + ' ↗';
    }
    find('.species-link').href = root + species.href + hash;
    find('.species-link').textContent = species.name;
    find('.caption i').textContent = species.scientific;
    find('.genus-caption').hidden = !genus?.name;
    if (genus) {
      find('.genus-caption i').textContent = genus.name;
      find('.genus-caption span').textContent = genus.species.length + ' species';
    }
    find('.prev').disabled = index === 0;
    find('.next').disabled = index === photos.length - 1;

    const start = Math.max(0, Math.min(photos.length - 9, index - 4));
    const focusStrip = strip.contains(document.activeElement);
    strip.replaceChildren(...photos.slice(start, start + 9).map((item, offset) => {
      const button = document.createElement('button');
      button.dataset.position = start + offset;
      button.setAttribute('aria-current', photo === item);
      const thumb = new Image();
      thumb.src = root + item.thumb;
      thumb.alt = item.species.name;
      button.append(thumb);
      return button;
    }));
    if (focusStrip) strip.querySelector('[aria-current=true]').focus({ preventScroll: true });
    const count = photos.filter(p => visited.has(p.id)).length;
    const next = photos[index + 1];
    find('.viewer-end span').textContent = `${count} of ${photos.length} viewed`;
    const ahead = next
      ? (!next.family || next.family === family ? 'Next · ' + next.species.name : 'Next family · ' + next.family.name)
      : (count === photos.length ? 'View again' : 'Continue with unviewed photos');
    withArrow(find('.ahead'), ahead);
    if (!dialog.open) dialog.showModal();
  }

  function open(sequence, id, featured = false) {
    photos = sequence;
    const target = id ?? nextUnseen(photos)?.id;
    const position = photos.findIndex(item => item.id === target);
    if (position < 0) return false;
    show(position, featured);
    return true;
  }

  function close() {
    if (document.fullscreenElement === stage) document.exitFullscreen();
    stage.classList.remove('immersive');
    dialog.close();
  }

  function back() {
    if (history.state?.viewing) history.back();
    else {
      if (location.hash.startsWith('#photo-')) history.replaceState(history.state, '', location.href.split('#')[0]);
      close();
    }
  }

  async function expand() {
    const active = stage.classList.toggle('immersive');
    if (active) {
      find('.picture').focus();
      try {
        await stage.requestFullscreen?.();
      } catch {
        // The edge-to-edge layout also works without native fullscreen.
      }
    } else if (document.fullscreenElement === stage) await document.exitFullscreen();
  }

  find('.prev').onclick = () => show(index - 1);
  find('.next').onclick = () => show(index + 1);
  find('.ahead').onclick = () => {
    if (index + 1 < photos.length) show(index + 1);
    else open(photos);
  };
  strip.onclick = event => {
    const button = event.target.closest('button');
    if (!button) return;
    show(Number(button.dataset.position));
  };
  // Share the permanent species URL, independent of the current filters.
  copy.onclick = async () => {
    if (local) {
      link.value = find('.species-link').getAttribute('href').replace(/^\.\.\//, '');
      link.hidden = false;
      link.select();
      return;
    }
    const url = find('.species-link').href;
    try {
      await window.navigator.clipboard.writeText(url);
      if (url === find('.species-link').href) copy.textContent = 'Copied';
    } catch {
      if (!dialog.open || url !== find('.species-link').href) return;
      link.value = url;
      link.hidden = false;
      link.select();
    }
  };
  link.onblur = () => { link.hidden = true; };
  find('.close').onclick = back;
  find('.picture').onclick = find('.expand').onclick = expand;
  document.addEventListener('fullscreenchange', () => {
    if (!document.fullscreenElement) stage.classList.remove('immersive');
  });
  dialog.addEventListener('cancel', event => {
    event.preventDefault();
    if (!link.hidden) copy.focus();
    else if (stage.classList.contains('immersive')) expand();
    else back();
  });
  dialog.addEventListener('keydown', event => {
    if (event.metaKey || event.ctrlKey || event.altKey || event.target === link) return;
    if (event.key === 'ArrowLeft') show(index - 1);
    else if (event.key === 'ArrowRight') show(index + 1);
    else if (event.key.toLowerCase() === 'f' && !event.repeat) expand();
    else return;
    event.preventDefault();
  });
  stage.addEventListener('touchstart', event => {
    touch = event.touches.length === 1 ? event.touches[0] : null;
  }, { passive: true });
  stage.addEventListener('touchend', event => {
    if (!touch || event.touches.length) return;
    const dx = event.changedTouches[0].clientX - touch.clientX;
    const dy = event.changedTouches[0].clientY - touch.clientY;
    if (Math.abs(dx) > 50 && Math.abs(dx) > Math.abs(dy) * 1.5) show(index + (dx < 0 ? 1 : -1));
    touch = null;
  }, { passive: true });
  return { open, close, visited, dialog, refresh };
}

function normalize(text) {
  return text.toLowerCase().normalize('NFD').replace(/\p{M}/gu, '')
    .replace(/['‘’ʻ]/g, '').replace(/[^\p{L}\d]+/gu, ' ').trim();
}

// On a family page, build just the sidebar from the shared catalog. Each
// chapter and its species links are already in the HTML, even without JS.
function sidebarCard(family) {
  const card = document.createElement('a');
  card.className = 'card';
  card.dataset.family = family.scientific;
  card.innerHTML = '<span class="cover"><span class="badge" hidden></span></span>' +
    '<span class="label"><span class="common"></span><i></i><span class="count"></span></span>';
  if (family.cover) {
    const img = new Image();
    img.loading = 'lazy';
    img.alt = '';
    img.src = root + family.cover;
    card.querySelector('.cover').prepend(img);
  }
  card.querySelector('.common').textContent = family.name;
  if (family.name !== family.scientific) card.querySelector('i').textContent = family.scientific;
  card.querySelector('.count').textContent = family.count + ' species';
  return card;
}

function initGuide(catalog) {
  const find = selector => document.querySelector(selector);
  const search = find('#find');
  const group = find('#group');
  const sort = find('#sort');
  const rail = find('.families');
  const article = find('article');
  const selected = catalog.families.find(f => f.href === article?.dataset.familyPath);
  const viewer = photoViewer();
  const names = new Map();
  const cards = new Map();
  const photos = new Map();
  const all = new Map();

  function addSpecies(species, family, genus) {
    names.set(species, normalize([family?.name, family?.scientific, family?.ancestors,
      genus?.name, species.name, species.scientific].join(' ')));
    for (const photo of species.photos) {
      if (all.has(photo.id)) continue;
      const item = { ...photo, species, genus, family };
      all.set(photo.id, item);
      if (family) photos.get(family).push(item);
    }
  }

  catalog.families.forEach((family, index) => {
    const card = article ? sidebarCard(family) : rail.children[index];
    if (selected === family) card.setAttribute('aria-current', 'page');
    cards.set(family, card);
    photos.set(family, []);
    for (const genus of family.genera) {
      for (const species of genus.species) addSpecies(species, family, genus);
    }
  });
  for (const species of catalog.others) addSpecies(species, null, null);
  const otherPhotos = [...all.values()].filter(item => !item.family);
  const featured = Array.from(document.querySelectorAll('#featured .tile'),
    tile => all.get(tile.dataset.photoId)).filter(Boolean);
  let sequence, families;

  function updateProgress() {
    const count = sequence.filter(p => viewer.visited.has(p.id)).length;
    const total = sequence.length;
    find('.tour').hidden = total === 0;
    find('.tour span').textContent = count ? `${count} of ${total} viewed` : '';
    const action = count ? (count === total ? 'View again' : 'Continue') :
      `View ${total === all.size ? 'all ' : ''}${total} photo${total === 1 ? '' : 's'}`;
    withArrow(find('#start'), action);
    if (!viewer.visited.size) return;
    for (const family of families) {
      const badge = cards.get(family).querySelector('.badge');
      const items = photos.get(family);
      const n = items.filter(photo => viewer.visited.has(photo.id)).length;
      badge.hidden = !n;
      badge.textContent = n === items.length ? '✓' : `${n} / ${items.length}`;
    }
    for (const tile of document.querySelectorAll('.tile')) {
      tile.querySelector('.badge').hidden = !viewer.visited.has(tile.dataset.photoId);
    }
  }

  // Keep filter state in the fragment so a search never needs a server.
  function filters() {
    const params = new URLSearchParams();
    if (search.value) params.set('q', search.value);
    if (sort.value !== 'guide') params.set('sort', sort.value);
    if (group.value && !params.size) return '#' + group.value;
    if (group.value) params.set('group', group.value);
    return params.size ? '#' + params : '';
  }

  function showChapter(index, fragment, matches) {
    const prev = families[index - 1];
    const next = families[index + 1];
    const directory = root + 'families.html' + fragment;
    find('.sequence a').href = directory;
    find('.sequence span').textContent = `${index + 1} / ${families.length}`;
    const onward = find('.onward > a');
    onward.href = next ? root + next.href + fragment : directory;
    onward.querySelector('span').replaceChildren(next?.name ?? 'All families');
    if (next) {
      const small = document.createElement('small');
      small.textContent = 'Next family';
      onward.querySelector('span').prepend(small);
    }
    for (const [position, button] of article.querySelectorAll('.round').entries()) {
      const target = position ? next : prev;
      const link = document.createElement(target ? 'a' : 'button');
      link.className = 'round';
      link.setAttribute('aria-label', (position ? 'Next' : 'Previous') + ' family' + (target ? ', ' + target.name : ''));
      if (target) link.href = root + target.href + fragment;
      else link.disabled = true;
      link.append(...button.childNodes);
      button.replaceWith(link);
    }
    find('#play-family').hidden = !photos.get(selected).length;
    for (const tile of article.querySelectorAll('.tile')) {
      const item = all.get(tile.dataset.photoId);
      tile.classList.toggle('match', Boolean(item && search.value && matches(item.species)));
    }
    const current = cards.get(selected);
    const box = rail.getBoundingClientRect();
    const rect = current.getBoundingClientRect();
    if (rect.top < box.top || rect.bottom > box.bottom) {
      rail.scrollTop += rect.top - box.top - (box.height - rect.height) / 2;
    }
    if (rect.left < box.left || rect.right > box.right) {
      rail.scrollLeft += rect.left - box.left - (box.width - rect.width) / 2;
    }
  }

  function render() {
    const words = normalize(search.value).split(' ').filter(Boolean);
    const matches = species => words.every(word => names.get(species).includes(word));
    families = catalog.families.filter(f =>
      (!group.value || [f.group, f.order].includes(group.value)) &&
      f.genera.some(genus => genus.species.some(matches)));
    const alpha = (a, b) => a.name.localeCompare(b.name);
    if (sort.value === 'name') families.sort(alpha);
    if (sort.value === 'size') families.sort((a, b) => b.count - a.count || alpha(a, b));
    if (sort.value === 'taxonomy') families.sort((a, b) => a.rank - b.rank);
    sequence = families.flatMap(family => photos.get(family));
    const filtered = Boolean(search.value || group.value);
    if (!filtered) sequence.push(...otherPhotos);
    const fragment = filters();
    const index = families.indexOf(selected);
    const split = index >= 0;
    find('#browser').classList.toggle('split', split);
    find('.tools [data-covers]').setAttribute('aria-pressed', !split);
    find('#split').setAttribute('aria-pressed', split);
    find('#split').disabled = !families.length;
    find('h1 sup').textContent = families.length;
    find('.results').hidden = !filtered;
    const label = families.length === 1 ? '1 family' : families.length + ' families';
    find('.results span').textContent = `${label} · ${sequence.length} photo${sequence.length === 1 ? '' : 's'}`
      + (search.value ? ' · Showing complete families' : '');
    find('.empty').hidden = !!families.length;
    if (find('#collections')) find('#collections').hidden = filtered;
    rail.hidden = false;
    rail.replaceChildren(...families.map(f => {
      const card = cards.get(f);
      card.href = root + f.href + fragment;
      return card;
    }));
    if (article) article.hidden = !split;
    if (split) showChapter(index, fragment, matches);
    updateProgress();
  }

  function changeFilter() {
    const fragment = filters();
    history.replaceState({ fragment }, '', location.href.split('#')[0] + fragment);
    render();
  }

  function restore() {
    const hash = location.hash;
    const photo = hash.startsWith('#photo-');
    find('#missing').hidden = true;
    if (viewer.dialog.open && !photo) {
      viewer.close();
      return;
    }
    const fragment = photo ? history.state?.fragment || '' : hash;
    const params = new URLSearchParams(fragment.slice(1));
    search.value = params.get('q') || '';
    group.value = /^#(class|order)-\d+$/.test(fragment) ? fragment.slice(1) : params.get('group') || '';
    sort.value = params.get('sort') || 'guide';
    render();
    if (photo) {
      const id = hash.slice(7);
      const items = history.state?.featured ? featured : sequence;
      find('#missing').hidden = !viewer.open(items, id);
    }
  }

  document.addEventListener('click', event => {
    if (event.metaKey || event.ctrlKey || event.altKey || event.shiftKey || event.button !== 0) return;
    const tile = event.target.closest('.tile[data-photo-id]');
    if (!tile) return;
    const inFeatured = Boolean(tile.closest('#featured'));
    if (viewer.open(inFeatured ? featured : sequence, tile.dataset.photoId, inFeatured)) event.preventDefault();
  });
  find('#start').onclick = () => viewer.open(sequence);
  if (article) {
    find('#play-family').onclick = () => viewer.open(sequence, photos.get(selected)[0].id);
    find('.tools [data-covers]').onclick = () => find('.sequence a').click();
  }
  find('#split').onclick = () => {
    if (!selected || article.hidden) cards.get(families[0]).click();
  };
  find('#clear').onclick = () => {
    search.value = group.value = '';
    changeFilter();
    search.focus();
  };
  search.oninput = group.onchange = sort.onchange = changeFilter;
  document.addEventListener('keydown', event => {
    if (event.defaultPrevented || viewer.dialog.open || event.metaKey || event.ctrlKey || event.altKey ||
        event.target.closest('input, select, textarea, [contenteditable]')) return;
    if (event.key === '/') {
      event.preventDefault();
      search.focus();
    } else if (article && !article.hidden) {
      if (event.key === 'Escape') find('.sequence a').click();
      if (event.key === 'ArrowLeft') find('.sequence .round').click();
      if (event.key === 'ArrowRight') find('.sequence .round:last-child').click();
    }
  });
  find('.filters').hidden = false;
  viewer.dialog.addEventListener('close', updateProgress);
  window.addEventListener('popstate', restore);
  window.addEventListener('pageshow', event => {
    if (event.persisted) {
      viewer.refresh();
      updateProgress();
    }
  });
  restore();
}

if (typeof vireoGuide !== 'undefined' && document.querySelector('dialog').showModal) initGuide(vireoGuide);
})();
