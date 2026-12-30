// The shared photo menu runs in the navbar. Page adapters supply only the
// actions that need their own selection, dialog or staged decision model.
interface PhotoMenuItem {
  relatedItems?: () => Promise<PhotoMenuItem[]>;
  label?: string;
  title?: string;
  separator?: boolean;
  disabled?: boolean;
  disabledHint?: string;
  chips?: PhotoMenuItem[];
  color?: string | null;
  colorBaseTitle?: string;
  /** A destructive command, drawn in the danger color. */
  danger?: boolean;
  onClick?: () => unknown;
}

type PhotoDialog = 'keyword' | 'collection' | 'export';

interface PhotoMenuOptions {
  here?: 'browse' | 'lightbox' | 'editor';
  /** The lightbox toolbar already offers rating, flag and Edit. */
  hasToolbarActions?: boolean;
  filename?: string;
  closePreview?: () => void;
  readOnlyHint?: string | (() => string | undefined);
  /** A read-only photo that still takes a rating, flag or color label. */
  marksEditable?: boolean | (() => boolean);
  unavailableHint?: string;
  editHint?: string;
  lightboxHint?: string;
  sendHint?: string;
  exportHint?: string;
  exportLabel?: string;
  currentId?: () => number | null;
  rate?: (rating: number) => unknown;
  stagesFlags?: boolean;
  flag?: (flag: 'flagged' | 'rejected' | 'none') => unknown;
  color?: (color: string | null) => unknown;
  browse?: () => unknown;
  lightbox?: () => unknown;
  /** A grid can explicitly offer a preview of the clicked frame in a selection. */
  previewClickedPhoto?: boolean;
  edit?: () => unknown;
  editBatch?: () => unknown;
  editList?: () => number[];
  similar?: () => unknown;
  reveal?: () => unknown;
  copy?: () => unknown;
  keyword?: () => unknown;
  collection?: () => unknown;
  exportPhotos?: () => unknown;
  send?: () => unknown;
}

interface Window {
  buildPhotoMenu(ids: number[], options?: PhotoMenuOptions): PhotoMenuItem[];
}

// Published only after a shared writer has confirmed the entire batch.
interface DocumentEventMap {
  'photo:metadatachanged': CustomEvent<{
    photoIds: number[];
    field: 'rating' | 'color_label';
    value: number | string | null;
  }>;
}
