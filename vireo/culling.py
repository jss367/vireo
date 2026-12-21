"""Culling engine: find similar photos and rank candidates for review.

The culling pipeline:
1. Group photos by species (from predictions)
2. Within each species, group by scene (timestamp proximity + perceptual hash similarity)
3. Within each scene, cluster by embedding redundancy (~0.88)
4. For each redundancy cluster, rank the best quality photo for inspection
5. Apply the shared usability safeguard and preserve photographer decisions
"""

import logging
import os
from datetime import datetime

import imagehash
import numpy as np
from config import config_value
from image_loader import load_image, load_working_image
from job_contract import counted_items
from keep_safety import review_culling_suggestions

log = logging.getLogger(__name__)

# How many photos the cull result names when some could not be fingerprinted
# for scene grouping; ``photos_missing_phash`` keeps the full count.
UNFINGERPRINTED_PHOTOS_LISTED = 20

_warned_dim_mismatch = False


def _embedding_sim(a, b):
    """Dot-product similarity, 0 if dims don't match.

    Two photos in one species group can carry top predictions from
    different classifier models (or stale DINOv2 variants), so their
    embeddings can have different dimensions. Treat that as "no
    similarity signal" instead of crashing the cull job — same
    convention as bursts/encounters/selection._cosine_sim.
    """
    if a.shape != b.shape:
        global _warned_dim_mismatch
        if not _warned_dim_mismatch:
            log.warning(
                "Embedding dim mismatch in culling (%s vs %s) — embeddings "
                "from different models can't be compared; treating as not "
                "redundant",
                a.shape, b.shape,
            )
            _warned_dim_mismatch = True
        return 0.0
    return float(np.dot(a, b))


def analyze_for_culling(
    db,
    collection_id=None,
    redundancy_threshold=None,
    separate_file_types=True,
    time_window=None,
    phash_threshold=None,
    cross_bucket_merge=False,
    progress_callback=None,
    vireo_dir=None,
    pause_callback=None,
    report=None,
):
    """Run full culling analysis on a set of photos.

    Args:
        db: Database instance
        report: optional progress event callback for each measured pass
        collection_id: optional collection to scope to (None = all photos)
        redundancy_threshold: similarity threshold for redundancy (higher = stricter)
        separate_file_types: whether to separate RAW from non-RAW
        time_window: max seconds gap for time bucketing (None = read from config)
        phash_threshold: max Hamming distance for "same scene" (None = read from config)
        cross_bucket_merge: whether to merge time buckets by pHash similarity
        progress_callback: optional callable(message) for status updates
        vireo_dir: path to ~/.vireo/ — when provided, missing pHashes are
            backfilled from the working-copy JPEG (required for RAW formats
            PIL can't open directly). When None, the source file is used.

    Returns:
        dict with:
            species_groups: list of species group dicts
            total_photos: int
            suggested_keepers: int
            suggested_reviews: int
            suggested_rejects: int
            photos_missing_phash: count of photos that couldn't be hashed
            unfingerprinted_photos: the first ``UNFINGERPRINTED_PHOTOS_LISTED``
                of them, each ``{"photo_id", "path", "reason"}``
    """
    import config as cfg
    user_cfg = cfg.load()
    if redundancy_threshold is None:
        redundancy_threshold = config_value(user_cfg, "redundancy_threshold")
    if time_window is None:
        time_window = config_value(user_cfg, "cull_time_window")
    if phash_threshold is None:
        phash_threshold = config_value(user_cfg, "cull_phash_threshold")

    photos = (db.collections.get_photos(collection_id, per_page=999999) if collection_id
              else db.photos.list_page(per_page=999999))
    photo_ids = [p["id"] for p in photos]
    if not photo_ids:
        return review_culling_suggestions({
            "species_groups": [],
            "total_photos": 0,
            "suggested_keepers": 0,
            "suggested_rejects": 0,
            "photos_missing_phash": 0,
            "unfingerprinted_photos": [],
        }, {})

    predictions = _load_top_predictions(db, counted_items(photo_ids, "Reading predictions", report), pause_callback)

    signals = _load_photo_signals(db, counted_items(photo_ids, "Reading photo scores", report),
                                  predictions, pause_callback)
    embeddings, quality, extensions, timestamps, phashes, filenames, missing_phash = signals

    # Backfill missing pHashes on the fly
    unhashed = _backfill_missing_phashes(
        db, counted_items(missing_phash, "Computing scene hashes", report), phashes, vireo_dir,
        progress_callback, pause_callback,
    ) if missing_phash else {}

    species_map = _group_by_species(counted_items(photo_ids, "Grouping by species", report),
                                    predictions, extensions, separate_file_types, pause_callback)

    # Analyze each species group
    species_groups = []
    groups = sorted(species_map.items(), key=lambda x: -len(x[1]["pids"]))
    for group_key, group_data in counted_items(groups, "Comparing species groups", report):
        if pause_callback:
            pause_callback()
        group = _analyze_species_group(
            group_key, group_data, embeddings, quality, timestamps, phashes,
            filenames, redundancy_threshold, time_window, phash_threshold,
            cross_bucket_merge,
        )
        species_groups.append(group)

    unfingerprinted = [pid for pid in photo_ids if pid not in phashes]

    return review_culling_suggestions({
        "species_groups": species_groups,
        "total_photos": len(photo_ids),
        "photos_missing_phash": len(unfingerprinted),
        "unfingerprinted_photos": _name_unfingerprinted(unfingerprinted, unhashed, filenames),
    }, _current_photo_flags(db, photo_ids))


def _name_unfingerprinted(unfingerprinted, unhashed, filenames):
    """The first ``UNFINGERPRINTED_PHOTOS_LISTED`` photos without a pHash, named.

    ``unhashed`` holds the path and reason for each photo the backfill tried;
    any other photo had no catalog record to hash from.
    """
    return [
        {"photo_id": pid, **unhashed.get(pid, {
            "path": filenames.get(pid) or f"photo {pid}",
            "reason": "its catalog record was not found",
        })}
        for pid in unfingerprinted[:UNFINGERPRINTED_PHOTOS_LISTED]
    ]


def _current_photo_flags(db, photo_ids):
    """Return a fresh ``{photo_id: flag}`` map read at analysis completion.

    The initial ``photos`` snapshot is taken before clustering and pHash
    backfill, which can take minutes on a fresh import. A flag the
    photographer changes during that work must land in the persisted job
    result and the job-history summary, otherwise "kept/rejected by you"
    claims a decision that is no longer the catalog's.
    """
    return db.photo_review.culling_flag_states(photo_ids)


def _load_top_predictions(db, photo_ids, pause_callback):
    """Return each photo's highest-confidence prediction, keyed by photo id."""
    # Load predictions (highest confidence per photo via detections). The
    # prediction's classifier_model also drives which row in
    # photo_embeddings we read for that photo — clustering vectors across
    # model spaces is meaningless, so the photo's embedding must come from
    # the same model that named its species.
    import config as cfg
    detector_floor = config_value(db.get_effective_config(cfg.load()), "detector_confidence")
    predictions = {}
    from species_identity import SpeciesResolver
    species_resolver = SpeciesResolver(db=db)
    for pid in photo_ids:
        if pause_callback:
            pause_callback()
        pred = db.culling.top_prediction(pid, detector_floor)
        if pred:
            identity = species_resolver.prediction(pred)
            predictions[pid] = {
                "species": identity.display_name,
                "species_key": identity.key,
                "confidence": pred["confidence"],
                "classifier_model": pred["classifier_model"],
            }
    return predictions


def _load_photo_signals(db, photo_ids, predictions, pause_callback):
    """Load the per-photo inputs the culling analysis groups and ranks on.

    Returns ``(embeddings, quality, extensions, timestamps, phashes,
    filenames, missing_phash)``.
    """
    # Load embeddings, quality scores, file extensions, timestamps, phashes, and filenames
    embeddings = {}
    quality = {}
    extensions = {}
    timestamps = {}
    phashes = {}
    filenames = {}
    missing_phash = []
    for pid in photo_ids:
        if pause_callback:
            pause_callback()
        row = db.culling.photo_signals(pid)
        cm = predictions.get(pid, {}).get("classifier_model")
        if cm:
            emb_blob = db.masks_features.get_embedding(pid, cm)
            if emb_blob:
                embeddings[pid] = np.frombuffer(emb_blob, dtype=np.float32)
        # A photo whose subject mask is empty has no subject score: it is
        # ranked like an unscored photo, on whole-frame sharpness.
        scored = row and not row["empty_subject_mask"]
        q = row["quality_score"] or 0 if scored else 0
        if q == 0 and row and row["sharpness"]:
            q = row["sharpness"] / 1000.0
        quality[pid] = q
        extensions[pid] = (row["extension"] or "").lower() if row else ""
        filenames[pid] = row["filename"] if row else ""
        if row and row["timestamp"]:
            try:
                timestamps[pid] = datetime.fromisoformat(row["timestamp"])
            except (ValueError, TypeError):
                pass
        if row and row["phash"]:
            phashes[pid] = imagehash.hex_to_hash(row["phash"])
        elif row:
            missing_phash.append(pid)
    return embeddings, quality, extensions, timestamps, phashes, filenames, missing_phash


def _backfill_missing_phashes(db, missing_phash, phashes, vireo_dir, progress_callback, pause_callback):
    """Compute and store pHashes for ``missing_phash``, adding each to ``phashes``.

    Returns ``{photo_id: {"path", "reason"}}`` for each photo it could not
    hash, so the job can name them; each is also logged at warning level.
    """
    if progress_callback:
        progress_callback("Computing scene hashes...")
    folders_map = {
        r["id"]: r["path"]
        for r in db.folders.all_rows()
    }
    unhashed = {}
    for pid in missing_phash:
        if pause_callback:
            pause_callback()
        row = db.culling.phash_source(pid)
        if not row:
            continue
        path = os.path.join(folders_map.get(row["folder_id"], ""), row["filename"])
        # Scope the broad except narrowly to the image-loading + hash step:
        # those have a legitimate "skip this photo" failure mode
        # (corrupt RAW, missing working copy, decode error). DB errors on
        # the UPDATE/commit below must propagate — masking them would
        # silently drop pHash writes AND leave the writer transaction
        # open, defeating the per-photo commit's lock-release purpose.
        try:
            img = None
            if vireo_dir:
                img = load_working_image(
                    dict(row), vireo_dir, max_size=None, folders=folders_map
                )
            if img is None:
                # Working copy absent/corrupt, or vireo_dir not provided —
                # try the original source (handles RAW via rawpy).
                img = load_image(path)
            if img is None:
                log.warning(
                    "Could not compute pHash for photo %d (%s): no working "
                    "copy or original could be opened", pid, path,
                )
                unhashed[pid] = {"path": path, "reason": "Vireo could not open the image"}
                continue
            h = imagehash.phash(img)
        except Exception as exc:  # broad: per-photo boundary; decoders raise a wide set and a missing pHash only skips this photo
            log.warning("Could not compute pHash for photo %d (%s)", pid, path, exc_info=True)
            unhashed[pid] = {"path": path, "reason": str(exc) or type(exc).__name__}
            continue
        phashes[pid] = h
        db.culling.set_phash(pid, str(h))
        # Commit per photo so the writer lock is released between
        # iterations. Otherwise this loop holds the lock for the entire
        # backfill (potentially many minutes on a fresh import where
        # thousands of photos still need pHashes), starving any
        # concurrent writer (e.g. a pipeline scan whose next
        # ``add_photo`` INSERT will time out past the 30s busy_timeout).
        db.commit()
    return unhashed


def _group_by_species(photo_ids, predictions, extensions, separate_file_types, pause_callback):
    """Group predicted photos by species key (and optionally RAW/other file type)."""
    # Classify extensions as RAW or non-RAW
    from image_loader import RAW_EXTENSIONS

    def _file_type(pid):
        ext = extensions.get(pid, "")
        return "raw" if ext in RAW_EXTENSIONS else "other"

    # Group by species (and optionally file type)
    species_map = {}
    for pid in photo_ids:
        if pause_callback:
            pause_callback()
        if pid not in predictions:
            continue
        sp = predictions[pid]["species"]
        suffix = " [" + _file_type(pid) + "]" if separate_file_types else ""
        key = predictions[pid]["species_key"] + suffix
        if key not in species_map:
            species_map[key] = {"species": sp + suffix, "pids": []}
        species_map[key]["pids"].append(pid)
    return species_map


def _analyze_species_group(
    group_key, group_data, embeddings, quality, timestamps, phashes, filenames,
    redundancy_threshold, time_window, phash_threshold, cross_bucket_merge,
):
    """Cluster one species group into scenes and keeper/reject suggestions."""
    species = group_data["species"]
    pids = group_data["pids"]
    sp_embeddings = {pid: embeddings[pid] for pid in pids if pid in embeddings}

    # Build per-photo metadata for client-side regrouping
    photo_data = []
    for pid in pids:
        ts = timestamps.get(pid)
        photo_data.append({
            "photo_id": pid,
            "quality": quality.get(pid, 0),
            "filename": filenames.get(pid, ""),
            "timestamp": ts.isoformat() if ts else None,
            "phash": str(phashes[pid]) if pid in phashes else None,
        })

    # Pre-compute redundancy clusters from embeddings (expensive — stays server-side)
    if len(sp_embeddings) >= 2:
        redundancy_clusters = _cluster_photos(sp_embeddings, redundancy_threshold)
    else:
        redundancy_clusters = [[pid] for pid in pids]

    # Compute initial scene grouping for the default render
    scene_clusters = _group_into_scenes(
        pids, timestamps, phashes, time_window, phash_threshold, cross_bucket_merge
    )

    scene_groups, sp_keepers, sp_rejects = _build_scene_groups(
        scene_clusters, redundancy_clusters, photo_data, timestamps, filenames
    )

    return {
        "species": species,
        "species_key": group_key,
        "photo_count": len(pids),
        "scene_groups": scene_groups,
        "keepers": sp_keepers,
        "rejects": sp_rejects,
        # Raw data for client-side regrouping
        "photos_data": photo_data,
        "redundancy_clusters": [[pid for pid in c] for c in redundancy_clusters],
    }


def _build_scene_groups(scene_clusters, redundancy_clusters, photo_data, timestamps, filenames):
    """Build scene group dicts with keep/reject decisions from scene clusters + redundancy clusters.

    Returns (scene_groups, keepers_count, rejects_count).
    """
    # Build quality lookup from photo_data
    quality_map = {p["photo_id"]: p["quality"] for p in photo_data}

    # Build a set-based lookup: photo_id -> which redundancy cluster index it belongs to
    pid_to_rc = {}
    for ci, cluster in enumerate(redundancy_clusters):
        for pid in cluster:
            pid_to_rc[pid] = ci

    scene_groups = []
    total_keepers = 0
    total_rejects = 0

    for scene_id, scene_pids in enumerate(scene_clusters):
        scene_pid_set = set(scene_pids)

        # Find which redundancy clusters overlap with this scene
        # For each overlapping cluster, pick best quality within this scene as keeper
        seen_pids = set()
        photos_in_scene = []

        # Group scene pids by their redundancy cluster
        rc_groups = {}
        for pid in scene_pids:
            # Fallback to a solo group when not in any cluster. The key must
            # not collide with cluster indices (small ints, like photo ids).
            rc_idx = pid_to_rc.get(pid, ("solo", pid))
            if rc_idx not in rc_groups:
                rc_groups[rc_idx] = []
            rc_groups[rc_idx].append(pid)

        for rc_idx, rc_pids in rc_groups.items():
            ranked = sorted(rc_pids, key=lambda pid: -quality_map.get(pid, 0))
            for i, pid in enumerate(ranked):
                photos_in_scene.append({
                    "photo_id": pid,
                    "quality": quality_map.get(pid, 0),
                    "action": "keep" if i == 0 else "reject",
                    "redundant_with": ranked[0] if i > 0 else None,
                })

        # Sort by filename for burst display order
        photos_in_scene.sort(key=lambda x: x.get("filename", "") or filenames.get(x["photo_id"], ""))

        scene_groups.append({
            "scene_id": scene_id,
            "label": _scene_label(scene_id, scene_pids, timestamps, filenames),
            "photos": photos_in_scene,
        })

        total_keepers += sum(1 for p in photos_in_scene if p["action"] == "keep")
        total_rejects += sum(1 for p in photos_in_scene if p["action"] == "reject")

    return scene_groups, total_keepers, total_rejects


def _scene_label(scene_id, pids, timestamps, filenames):
    """Generate a human-readable label for a scene group."""
    scene_times = sorted(timestamps[pid] for pid in pids if pid in timestamps)
    num = scene_id + 1
    count = len(pids)
    if scene_times:
        start = scene_times[0].strftime("%H:%M:%S")
        end = scene_times[-1].strftime("%H:%M:%S")
        if start == end:
            return f"Scene {num} \u2014 {start} ({count} photos)"
        return f"Scene {num} \u2014 {start} to {end} ({count} photos)"
    return f"Scene {num} ({count} photos)"


def _group_into_scenes(pids, timestamps, phashes, time_window, phash_threshold, cross_bucket_merge):
    """Group photos into scenes using time bucketing and pHash similarity.

    1. Sort by timestamp, bucket by time proximity (single-linkage on time).
    2. Within each time bucket, merge photos with similar pHash.
    3. Optionally merge across time buckets by pHash similarity.

    Returns list of lists of photo_ids.
    """
    # Step 1: Time bucketing
    # Separate photos with and without timestamps
    with_ts = [(pid, timestamps[pid]) for pid in pids if pid in timestamps]
    without_ts = [pid for pid in pids if pid not in timestamps]

    # Sort by timestamp
    with_ts.sort(key=lambda x: x[1])

    # Single-linkage time bucketing
    time_buckets = []
    if with_ts:
        current_bucket = [with_ts[0][0]]
        current_times = [with_ts[0][1]]
        for pid, ts in with_ts[1:]:
            # Check if this photo is within time_window of any photo in the bucket
            min_gap = min(abs((ts - t).total_seconds()) for t in current_times)
            if min_gap <= time_window:
                current_bucket.append(pid)
                current_times.append(ts)
            else:
                time_buckets.append(current_bucket)
                current_bucket = [pid]
                current_times = [ts]
        time_buckets.append(current_bucket)

    # Each no-timestamp photo gets its own bucket
    for pid in without_ts:
        time_buckets.append([pid])

    # Step 2: pHash merging within each time bucket
    merged_buckets = []
    for bucket in time_buckets:
        merged_buckets.extend(_phash_merge(bucket, phashes, phash_threshold))

    # Step 3: Cross-bucket merging by pHash similarity
    if cross_bucket_merge and len(merged_buckets) > 1:
        merged_buckets = _merge_buckets_by_phash(merged_buckets, phashes, phash_threshold)

    return merged_buckets


def _phash_merge(pids, phashes, threshold):
    """Merge photos within a group by pHash Hamming distance (single-linkage).

    Returns list of lists of photo_ids.
    """
    if len(pids) <= 1:
        return [pids]

    clusters = [[pids[0]]]

    for pid in pids[1:]:
        if pid not in phashes:
            clusters.append([pid])
            continue
        placed = False
        for cluster in clusters:
            for member in cluster:
                if member not in phashes:
                    continue
                dist = phashes[pid] - phashes[member]
                if dist <= threshold:
                    cluster.append(pid)
                    placed = True
                    break
            if placed:
                break
        if not placed:
            clusters.append([pid])

    return clusters


def _merge_buckets_by_phash(buckets, phashes, threshold):
    """Merge scene buckets that share similar pHashes across time boundaries.

    If any photo in bucket A has pHash distance <= threshold to any photo in
    bucket B, merge them.
    """
    # Use union-find for efficient merging
    parent = list(range(len(buckets)))

    def find(x):
        while parent[x] != x:
            parent[x] = parent[parent[x]]
            x = parent[x]
        return x

    def union(a, b):
        ra, rb = find(a), find(b)
        if ra != rb:
            parent[rb] = ra

    # Build per-bucket phash sets for fast lookup
    bucket_hashes = []
    for bucket in buckets:
        hashes = [(pid, phashes[pid]) for pid in bucket if pid in phashes]
        bucket_hashes.append(hashes)

    # Compare adjacent/nearby buckets (not all-pairs — compare each pair)
    for i in range(len(buckets)):
        for j in range(i + 1, len(buckets)):
            if find(i) == find(j):
                continue
            matched = False
            for _, hi in bucket_hashes[i]:
                for _, hj in bucket_hashes[j]:
                    if hi - hj <= threshold:
                        union(i, j)
                        matched = True
                        break
                if matched:
                    break

    # Collect merged buckets
    groups = {}
    for i in range(len(buckets)):
        root = find(i)
        if root not in groups:
            groups[root] = []
        groups[root].extend(buckets[i])

    return list(groups.values())


def _cluster_photos(embeddings_map, threshold):
    """Cluster photos by embedding similarity.

    Uses single-linkage: a photo joins a cluster if it's similar to ANY member.

    Args:
        embeddings_map: dict of photo_id -> numpy embedding
        threshold: minimum cosine similarity to be in the same cluster

    Returns:
        list of lists of photo_ids
    """
    pids = list(embeddings_map.keys())
    if len(pids) <= 1:
        return [pids]

    clusters = [[pids[0]]]

    for i in range(1, len(pids)):
        pid = pids[i]
        emb = embeddings_map[pid]
        placed = False

        for cluster in clusters:
            for member_pid in cluster:
                mem_emb = embeddings_map[member_pid]
                sim = _embedding_sim(emb, mem_emb)
                if sim >= threshold:
                    cluster.append(pid)
                    placed = True
                    break
            if placed:
                break

        if not placed:
            clusters.append([pid])

    return clusters
