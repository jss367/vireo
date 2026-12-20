// Connect the shared comparison controls to the Process Review session.
// Browse selections and Process Review share the same burst session. Layout
// and shortlist are only views of that session. Apply still sees every member.
import { grmMoveCandidate, grmMovePick, grmMoveReject } from './group-changes.js';
import { _grmVisibleItems, grmSelect } from './group-render.js';
import { grmState } from './group-session.js';
import {
  grmApplyCardTransforms, grmFitFrames, grmFitGrid, grmSetComparisonSize, grmSetThumbSize,
  grmToggleEyeAlign, grmUseAutoSize, grmZoomFrames,
} from './group-viewport.js';
import { bindBurstComparison, escapeAttr, thumbnailUrl } from './shared.js';

export function bindGroupComparison() {
  bindBurstComparison({
    available: _grmVisibleItems,
    all: () => grmState.items,
    selected: () => grmState.selected,
    isSelected: id => grmState.selectedIds.has(id),
    picks: () => grmState.picks,
    rejects: () => grmState.rejects,
    busy: () => !!grmState.applying,
    select: id => grmSelect(id, 'focus'),
    decide(id, action) {
      grmSelect(id, 'focus');
      if (action === 'keep') grmMovePick([id]);
      else if (action === 'reject') grmMoveReject([id]);
      else if (action === 'clear') grmMoveCandidate([id]);
    },
    thumbnail: photo => thumbnailUrl(/** @type {ReviewPhoto} */ (photo)),
    escape: escapeAttr,
    transform: grmApplyCardTransforms,
    setSize: grmSetComparisonSize,
    fitGrid: grmFitGrid,
    autoSize: grmUseAutoSize,
    tileSize: width => grmSetThumbSize(width),
    fit: grmFitFrames,
    eyes: grmToggleEyeAlign,
    zoom: grmZoomFrames,
  });
}
