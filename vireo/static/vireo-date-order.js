/* exported createDateOrder */
// One display preference for the Dates sidebar in Browse, Highlights and Library.
// Changing it never changes a photo query or the grid's sort order.
/** @param {() => void} onChange */
function createDateOrder(onChange) {
  const key = 'vireo.dates.order';
  const prefs = window.VireoViewPreferences;
  let oldest = prefs.read(key) === 'oldest';
  const button = document.createElement('button');
  button.type = 'button';
  button.id = 'datesOrder';

  function label() {
    button.textContent = oldest ? '↑ Oldest' : '↓ Newest';
    button.setAttribute('aria-label', oldest ? 'Oldest first' : 'Newest first');
    button.title = oldest ? 'Show newest dates first' : 'Show oldest dates first';
  }

  button.addEventListener('click', () => {
    oldest = !oldest;
    prefs.write(key, oldest ? 'oldest' : 'newest');
    label();
    onChange();
  });
  label();

  // Year, month and day IDs use ISO order, including in compact trees.
  /** @param {string} a @param {string} b */
  function compare(a, b) {
    if (a === b) return 0;
    if (a === 'none') return 1;
    if (b === 'none') return -1;
    return oldest ? a.localeCompare(b) : b.localeCompare(a);
  }
  return {button, compare};
}
