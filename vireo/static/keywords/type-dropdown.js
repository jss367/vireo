// Inline type change: the badge-click dropdown and closeDropdown.

import { state, TYPE_ICONS, TYPES } from './state.js';
import { applyKeywordType } from './bulk.js';

// -- Inline type change via badge click --
export function bindKeywordTypeBadges() {
  /** @type {HTMLElement} */ (document.getElementById('kwBody')).addEventListener('click', function(e) {
    if (!(e.target instanceof Element)) return; const badge = e.target.closest(/** @type {'span'} */ ('.kw-type-badge'));
    if (!badge || !badge.dataset.id) return;
    e.stopPropagation();
    closeDropdown();

    const kwId = parseInt(badge.dataset.id);
    const currentType = badge.dataset.type;
    const rect = badge.getBoundingClientRect();

    const dd = document.createElement('div');
    dd.className = 'kw-type-dropdown';
    dd.style.top = (rect.bottom + window.scrollY + 2) + 'px';
    dd.style.left = (rect.left + window.scrollX) + 'px';

    TYPES.forEach(t => {
      const item = document.createElement('div');
      item.className = 'kw-type-dropdown-item';
      item.innerHTML = '<span class="kw-type-badge type-' + t + '" style="cursor:inherit;pointer-events:none;">' + TYPE_ICONS[t] + ' ' + t + '</span>';
      if (t === currentType) { item.style.fontWeight = '700'; }
      item.addEventListener('click', function(ev) {
        ev.stopPropagation();
        closeDropdown();
        if (t !== currentType) { applyKeywordType([kwId], t); }
      });
      dd.appendChild(item);
    });

    document.body.appendChild(dd);
    state.activeDropdown = dd;
  });
}

export function closeDropdown() {
  if (state.activeDropdown) { state.activeDropdown.remove(); state.activeDropdown = null; }
}
