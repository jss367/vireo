// Keep the pointer and temporary controls scoped to one fullscreen session.
// Replacing the photo with the arrow keys must not reset either one.
/** @param {HTMLElement} surface @param {string} photo @param {(visible:boolean)=>void} render */
export function photoFullscreen(surface, photo, render) {
  const controller = new AbortController();
  const {signal} = controller;
  let visible = false;
  let temporary = false;
  let timer = 0;

  function wake() {
    clearTimeout(timer);
    surface.classList.remove('photo-idle');
    if (!visible) timer = window.setTimeout(() => surface.classList.add('photo-idle'), 2000);
  }
  /** @param {boolean} show @param {boolean} [peek] */
  function controls(show, peek = false) {
    temporary = peek;
    visible = show;
    surface.classList.toggle('photo-peek', peek);
    render(show);
    wake();
  }
  surface.addEventListener('pointermove', event => {
    wake();
    if (event.buttons || event.pointerType === 'touch') return;
    const {clientX:x, clientY:y} = event;
    const edge = Math.min(x, y, innerWidth - x, innerHeight - y) <= 16;
    if (edge && !visible) controls(true, true);
    else if (!edge && temporary && event.target instanceof Element && event.target.closest(photo)) controls(false);
  }, {signal});
  // Keep controls available while interacting with a menu, slider or text field.
  surface.addEventListener('click', event => {
    if (temporary && event.target instanceof Element && !event.target.closest(photo)) controls(true);
  }, {capture:true, signal});
  surface.addEventListener('keydown', event => {
    if (event.key === 'Tab' && (!visible || temporary)) controls(true);
  }, {signal});

  controls(false);
  return {
    toggle() { controls(!visible); },
    stop() {
      controller.abort();
      clearTimeout(timer);
      surface.classList.remove('photo-idle', 'photo-peek');
    },
  };
}
