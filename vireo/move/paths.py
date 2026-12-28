"""Destination naming and tracked-folder overlap for moves.

``normalize_destination_name`` and ``resolve_folder_dest`` turn a move's
destination parent and optional new name into the landing path. The rest
finds tracked folders at, below or above a destination. ``path_aliases``
decides whether two spellings are the same directory.
"""

import os
import stat

from path_aliases import _case_insensitive_root, _path_equal_or_descends, _samefile_or_false


def _unsafe_destination_directory(destination_root, directory, *, allow_missing=False):
    """Find a missing, linked, or non-directory component inside a transfer.

    Check lexical parents without following links or Windows junctions.
    Explicitly configured aliases above the destination root remain valid;
    links inside the tree cannot redirect writes or verification elsewhere.
    """
    root = os.path.abspath(destination_root)
    current = os.path.abspath(directory)
    try:
        if os.path.normcase(os.path.commonpath([root, current])) != os.path.normcase(root):
            return current
    except ValueError:
        return current
    is_junction = getattr(os.path, "isjunction", None)
    while True:
        try:
            mode = os.lstat(current).st_mode
        except FileNotFoundError:
            if not allow_missing:
                return current
        except OSError:
            return current
        else:
            if not stat.S_ISDIR(mode) or (is_junction and is_junction(current)):
                return current
        if os.path.normcase(current) == os.path.normcase(root):
            return None
        current = os.path.dirname(current)


def normalize_destination_name(destination_name):
    """Return a safe, single-component folder name for a move destination.

    Folder moves accept a destination *parent* separately from the name of the
    folder that lands inside it.  Keeping the leaf name separate makes rename-
    while-moving explicit and prevents an entered name from escaping the
    selected parent.  Both slash styles are rejected because moves can target
    a POSIX NAS from a Windows client (and vice versa).  Colons are rejected
    too: on Windows ``os.path.join(r"D:\\archive", "C:shoot")`` returns the
    drive-relative ``"C:shoot"``, so accepting a drive-qualified leaf would
    let the entered name escape the selected parent and land the copy — and
    the repointed ``catalog_path`` — outside the chosen destination.

    An empty value means "keep the source folder name" and is returned as an
    empty string for backwards-compatible callers.
    """
    if destination_name is None:
        return ""
    if not isinstance(destination_name, str):
        raise ValueError("Folder name must be a string")
    name = destination_name.strip()
    if not name:
        return ""
    if (
        name in (".", "..")
        or "/" in name
        or "\\" in name
        or ":" in name
        or "\0" in name
    ):
        raise ValueError(
            "Folder name must be a single name without slashes or colons"
        )
    return name


def resolve_folder_dest(folder_path, folder_name, destination,
                        destination_name=""):
    """Compute the final landing path for a folder move.

    The source folder is placed *inside* destination. By default it keeps its
    name (moving /local/birds to /nas/photos yields /nas/photos/birds), while
    ``destination_name`` allows an explicit rename during the move.
    Shared by move_folder() and the preflight route so the resolved path
    is computed in exactly one place.
    """
    name = normalize_destination_name(destination_name) or folder_name \
        or os.path.basename(folder_path.rstrip("/\\"))
    return os.path.join(destination, name)


def _destination_overlaps_source(src_path, dest_path):
    """True if dest_path equals src_path or one is a descendant of the other.

    The post-copy source cleanup would delete the only copy of the files if
    dest and src refer to the same on-disk directory, so this is checked
    before any copy. See `_path_equal_or_descends` for the alias surface.
    """
    return (_path_equal_or_descends(dest_path, src_path)
            or _path_equal_or_descends(src_path, dest_path))


def _tracked_destination_overlap(db, folder_id, dest_path):
    """Return another tracked folder at or below dest_path, if one exists.

    When both an exact-match row (a tracked folder alias-equal to
    ``dest_path``) AND a strict-descendant row exist, the exact-match row
    is returned. Otherwise the caller's exact-vs-descendant branch would
    fire non-deterministically based on the arbitrary order SQLite happened
    to return the rows in (e.g. ``/Photos/USA`` inserted before its later-
    scanned parent ``/Photos``): selecting the exact tracked parent would
    get rejected as the unsupported "wrap around a tracked subfolder" case
    just because the child row was seen first.

    The case-insensitive root of `dest_path` is probed once and reused for
    every row — otherwise the probe (an os.listdir of the deepest existing
    ancestor, plus samefile of two child paths) re-runs per non-matching row,
    making this O(tracked_folders × destination_entries) before any copy on
    large catalogs or network-backed destinations.
    """
    dest_ci_root = _case_insensitive_root(dest_path)
    descendant = None
    for row in db.moves_merge.folders_except(folder_id):
        if _path_equal_or_descends(
            row["path"], dest_path,
            case_insensitive_root=dest_ci_root,
        ):
            # Prefer an exact (alias-folded) match: ``row["path"]`` is
            # at-or-below ``dest_path``, so if ``dest_path`` is ALSO
            # at-or-below ``row["path"]`` the two paths alias-fold to the
            # same directory and this row IS the destination the caller
            # can accept as a merge. Otherwise the row is a strict
            # descendant (the "wrap around" case); remember it as a
            # fallback in case no exact-match row turns up later.
            if _path_equal_or_descends(dest_path, row["path"]):
                return row
            if descendant is None:
                descendant = row
    return descendant


def _rebase_under_stored_ancestor(catalog_path, ancestor_path):
    """Return ``catalog_path`` with any alias-prefix folded to STORED
    ``ancestor_path``.

    ``catalog_path`` is at or below ``ancestor_path`` per
    ``_tracked_destination_ancestor``, but the match may have been via
    ``_path_equal_or_descends``' alias surface (symlink resolution, Windows
    case-fold via ``normcase``, POSIX case-insensitive ``samefile``). In those
    cases ``catalog_path``'s leading components differ character-for-character
    from ``ancestor_path`` even though they resolve to the same on-disk
    directory. ``merge_staged_tree_into_archive`` reads parent rows by exact
    ``WHERE path = ?`` — an alias-prefixed base would miss the tracked rows and
    create a parallel alias-path row set outside the managed archive tree
    (with ``parent_id=NULL``), so re-root the base on the stored form here.

    The exact-overlap branch of ``move_folder`` passes ``tracked["path"]`` as
    the reconcile base directly (there IS no suffix — the destination IS the
    tracked folder); this helper is for the ancestor case where a real
    relative suffix has to be reattached below the stored ancestor.
    """
    if catalog_path == ancestor_path:
        return ancestor_path
    prefix = ancestor_path + os.sep
    if catalog_path.startswith(prefix):
        return catalog_path
    # Symlink alias: realpath collapses the link. On POSIX ``normcase`` is a
    # no-op so the raw realpath is enough; on Windows ``normcase`` also
    # folds case so the ``normcase(realpath(...))`` compare handles both.
    real_ancestor = os.path.realpath(ancestor_path)
    real_catalog = os.path.realpath(catalog_path)
    if real_catalog == real_ancestor:
        return ancestor_path
    real_prefix = real_ancestor + os.sep
    if real_catalog.startswith(real_prefix):
        return ancestor_path + real_catalog[len(real_ancestor):]
    norm_ancestor = os.path.normcase(real_ancestor)
    norm_catalog = os.path.normcase(real_catalog)
    if norm_catalog == norm_ancestor:
        return ancestor_path
    if norm_catalog.startswith(os.path.normcase(real_prefix)):
        return ancestor_path + real_catalog[len(real_ancestor):]
    # Case-only POSIX alias: neither ``realpath`` nor ``normcase`` folds it,
    # so walk up ``catalog_path`` looking for an existing ancestor whose inode
    # matches ``ancestor_path`` — the same samefile fallback
    # ``_path_equal_or_descends`` uses to accept the destination in the first
    # place. Then join the remaining components onto ``ancestor_path``.
    parts = []
    cur = catalog_path
    while cur:
        parent = os.path.dirname(cur)
        if parent == cur:
            break
        if os.path.exists(cur) and _samefile_or_false(cur, ancestor_path):
            if not parts:
                return ancestor_path
            return os.path.join(ancestor_path, *parts)
        parts.insert(0, os.path.basename(cur))
        cur = parent
    # No alias match after all. ``_tracked_destination_ancestor`` already
    # matched via one of the surfaces above, so this shouldn't happen — if
    # something in the alias surface changes and the walk falls through,
    # keep today's behaviour (catalog_path unchanged) rather than silently
    # corrupting the reconcile base.
    return catalog_path


def _tracked_destination_ancestor(db, folder_id, dest_path):
    """Return a tracked folder that is an ancestor of dest_path, if any.

    The complement of ``_tracked_destination_overlap``: that one catches
    tracked folders AT or BELOW ``dest_path``; this one catches tracked
    folders ABOVE it on the path tree.

    The pipeline's local-processing archive step uses ``db.move_folder_path``
    to repoint the catalog after rsync, but ``move_folder_path`` only rewrites
    the moved folder's own path (and cascades to its tracked children). It
    does NOT reparent the moved row under a tracked ancestor of the new path.
    If the user picks an archive destination inside an already-tracked root
    (catalog manages ``/Photos`` and they pick ``/Photos/NewShoot``), the
    archive move succeeds on disk but leaves the catalog with two unrelated
    library roots whose path strings overlap — a permanently confusing
    folder tree that breaks future scans of the ancestor root. Reject
    upfront so the user picks a different archive folder before the pipeline
    spends time staging and processing.

    Passes ``case_insensitive_root=None`` to skip the per-row case-fold
    probe; the realpath/normcase comparison at the top of
    ``_path_equal_or_descends`` already catches every same-case ancestor,
    which is the only practical case for archive destinations (the user is
    typing a fresh subfolder name into a UI, not chasing a stale catalog row
    that differs only by case).
    """
    for row in db.moves_merge.folders_except(folder_id):
        if _path_equal_or_descends(
            dest_path, row["path"],
            case_insensitive_root=None,
        ):
            return row
    return None
