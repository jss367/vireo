/** @param {number} number */
export function decisionButtons(number) {
  return '<div class="grm-votes">' +
    '<button type="button" data-vote="keep" title="Stage photo as pick" aria-label="Keep frame ' + number + '"><b>✓</b> <span>Keep</span></button>' +
    '<button type="button" data-vote="clear" title="Clear staged decision" aria-label="Clear staged decision on frame ' + number + '">—</button>' +
    '<button type="button" data-vote="reject" title="Stage photo rejection" aria-label="Reject frame ' + number + '"><b>×</b> <span>Reject</span></button>' +
    '</div>';
}

/** @param {HTMLElement} scroll @param {number} count */
export function gridWidth(scroll, count) {
  // Find the largest 3:2 image that fits all rows. Reserve space for borders,
  // metadata, votes, gaps and outer padding. Very large sets scroll vertically.
  // clientWidth rounds fractional side panels up. Leave a pixel so the
  // final column still fits within the true content width.
  const width = scroll.clientWidth - 15;
  const height = scroll.clientHeight - 15;
  const maxColumns = Math.min(count, Math.max(1, Math.floor(width / 114)));
  let size = 100;
  for (let columns = 1; columns <= maxColumns; columns++) {
    const rows = Math.ceil(count / columns);
    const available = height / rows;
    const regular = (available - 66) * 1.5;
    // Compact cards drop the 20px metadata line to keep votes visible.
    const compact = Math.min(128, (available - 46) * 1.5);
    const tile = Math.min(width / columns - 14, Math.max(regular, compact));
    size = Math.max(size, Math.floor(tile));
  }
  size = Math.min(480, size);
  return size;
}

/**
 * @param {{eye_x?:number|null, eye_y?:number|null, edit_recipe?:unknown} | null | undefined} photo
 * @param {(recipe:unknown) => boolean} hasGeometry
 */
export function usableEye(photo, hasGeometry) {
  if (!photo || photo.eye_x == null || photo.eye_y == null) return null;
  if (hasGeometry(photo.edit_recipe)) return null;
  var x = Number(photo.eye_x);
  var y = Number(photo.eye_y);
  if (!isFinite(x) || !isFinite(y) || x < 0 || x > 1 || y < 0 || y > 1) return null;
  return { x: x, y: y };
}

// Translate source pixels into a tile. A missing eye always produces a fitted
// frame, even when its neighbors have their own zoomed crops.
/**
 * @param {number} w @param {number} h @param {number} width @param {number} height
 * @param {{x:number,y:number}|null} eye
 * @param {{tx:number,ty:number}|undefined} offset
 * @param {{x:number,y:number,zoom:number}|null} anchor
 * @param {boolean} align
 */
export function frameTransform(w, h, width, height, eye, offset, anchor, align) {
  const fallback = align && !eye;
  const target = fallback ? null : anchor;
  const scale = target ? Math.max(width / w, height / h, target.zoom) : Math.min(width / w, height / h);
  const dx = fallback ? 0 : (offset?.tx ?? 0) + (align && eye ? (0.5 - eye.x) * w : 0);
  const dy = fallback ? 0 : (offset?.ty ?? 0) + (align && eye ? (0.5 - eye.y) * h : 0);
  const tx = (target?.x ?? 0.5) * (width - w * scale) + dx * scale;
  const ty = (target?.y ?? 0.5) * (height - h * scale) + dy * scale;
  return {
    transform: 'translate(' + tx + 'px, ' + ty + 'px) scale(' + scale + ')',
    scale, tx, ty, w, h, zoomed: !!target,
  };
}
