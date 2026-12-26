"""Persistence for place/location keywords, photo locations and geo queries.

Keyword upserts, place links and keyword merges are the keyword-provenance
repository's (``upsert_one_keyword``, ``upsert_location_parent_chain``,
``link_keyword_to_place``, ``merge_duplicate_location_roots``), and photo
tagging goes through ``services.keyword_tagging``. Where a method here needs
the sync queue mid-query it receives the queue method per call. Folder
subtrees (``repositories.folder_subtrees``) and the rules engine (a
``CollectionRepository``) are read on this connection.

Photos and keywords are catalog-wide, so most methods take no workspace.
The ones that are scoped resolve the library through
``workspace_id_fn`` where they need it; building the repository never
resolves it.

The GPS discrepancy decisions (``location_gps_reviews``) the Location Review
page records are written here too, and ``gps_discrepancy_rows`` is the read
``location_review.gps_discrepancies`` compares against the sidecars.
Callers reach the simple reads as ``db.locations`` (a fresh repository per
access, see ``Database.locations``).
"""

import json
import sqlite3
import time
from collections.abc import Iterable, Sequence

from repositories.collections import CollectionRepository
from repositories.folder_subtrees import folder_subtree_ids
from repositories.photo_sql import keyword_photo_scope


class LocationRepository:
    def __init__(self, conn, workspace_id_fn, *, chunk_size=800,
                 photo_date_asc_order=None):
        self.conn = conn
        self.workspace_id_fn = workspace_id_fn
        self.chunk_size = chunk_size
        self.photo_date_asc_order = photo_date_asc_order

    def _chunks(self, values):
        values = list(values)
        for idx in range(0, len(values), self.chunk_size):
            yield values[idx:idx + self.chunk_size]

    # -- location status and map queries -------------------------------------

    def get_photo_statuses(self, photo_ids):
        """Return each photo's coordinate source: reviewed_gps, exif, assigned or none."""
        if not photo_ids:
            return {}
        result = {}
        for chunk in self._chunks(list(dict.fromkeys(photo_ids))):
            placeholders = ",".join("?" for _ in chunk)
            rows = self.conn.execute(
                f"""
                SELECT p.id,
                       CASE
                         WHEN EXISTS (SELECT 1 FROM reviewed_gps g WHERE g.photo_id = p.id)
                           THEN 'reviewed_gps'
                         WHEN p.latitude IS NOT NULL AND p.longitude IS NOT NULL
                           THEN 'exif'
                         WHEN EXISTS (
                           SELECT 1 FROM photo_keywords pk
                           JOIN keywords k ON k.id = pk.keyword_id
                           WHERE pk.photo_id = p.id
                             AND k.type = 'location'
                             AND k.latitude IS NOT NULL
                             AND k.longitude IS NOT NULL
                         ) THEN 'assigned'
                         ELSE 'none'
                       END AS location_status
                FROM photos p
                WHERE p.id IN ({placeholders})
                """,
                list(chunk),
            ).fetchall()
            result.update({row["id"]: row["location_status"] for row in rows})
        return result

    def reviewed_position(self, photo_id):
        """Position and origin for an already workspace-checked photo detail."""
        return self.conn.execute(
            "SELECT latitude, longitude, evidence FROM reviewed_gps WHERE photo_id = ?", (photo_id,),
        ).fetchone()

    def pin_review_rows(self, photo_ids, *, library=False):
        """Read the camera and catalog coordinates of reachable library photos.

        The Library includes independent photo grants beyond the original Browse scope.
        """
        scope, params = keyword_photo_scope(self.workspace_id_fn(), library=library)
        result = {}
        for chunk in self._chunks(photo_ids):
            placeholders = ",".join("?" for _ in chunk)
            rows = self.conn.execute(
                f"""SELECT p.id, p.filename, p.folder_id, p.latitude, p.longitude,
                           g.latitude AS reviewed_latitude, g.longitude AS reviewed_longitude, g.evidence
                    FROM photos p JOIN folders f ON f.id = p.folder_id AND f.status IN ('ok', 'partial')
                    LEFT JOIN reviewed_gps g ON g.photo_id = p.id
                    {scope} AND p.id IN ({placeholders})""",
                [*params, *chunk],
            )
            result.update({row["id"]: row for row in rows})
        return result

    def remove_manual_pins(self, photo_ids):
        self.conn.executemany(
            "DELETE FROM reviewed_gps WHERE photo_id = ? AND evidence GLOB 'pin:*'",
            ((pid,) for pid in photo_ids),
        )

    def get_geolocated_photos(self, folder_id=None, rules=None):
        """Return all geolocated photos, scoped to library.

        ``rules`` (a universal-filter rule tree) restricts the plottable set
        exactly like Browse's grid; it is the Map page's only metadata filter.
        Returns all photos with reviewed, camera, or saved place coordinates.
        Each row includes its species keyword (or NULL), plus
        ``coord_source`` (``reviewed_gps``, ``exif`` or ``keyword``),
        ``review_source`` (``gpx`` for tracks, ``pin`` for manual pins, NULL otherwise) and
        ``keyword_location_name`` (the location keyword's name when EXIF is
        absent, NULL otherwise) so the map can show provenance.
        """
        # Paired fallback: either BOTH EXIF axes win, or BOTH keyword axes win.
        # Per-axis COALESCE would let a photo with partial EXIF (only one axis
        # populated) emit a mixed pair, producing wrong markers.
        conditions = [
            "wf.workspace_id = ?",
            "((p.latitude IS NOT NULL AND p.longitude IS NOT NULL) "
            " OR g.photo_id IS NOT NULL OR (kl.latitude IS NOT NULL AND kl.longitude IS NOT NULL))",
        ]
        params = [self.workspace_id_fn()]

        if folder_id is not None:
            subtree = folder_subtree_ids(self.conn, self.workspace_id_fn(), folder_id)
            placeholders = ",".join("?" for _ in subtree)
            conditions.append(f"p.folder_id IN ({placeholders})")
            params.extend(subtree)
        if rules is not None:
            r_folder_join, r_join_clause, r_where, r_params = (
                CollectionRepository(self.conn, self.workspace_id_fn).build_query_from_rules(rules)
            )
            conditions.append(
                "p.id IN (SELECT DISTINCT p.id FROM photos p "
                f"{r_folder_join} {r_join_clause} {r_where})"
            )
            params.extend(r_params)

        # Match get_photo_leaves: prefer a complete point, then a child,
        # then the most recent ID. A text-only name can accompany a pin.
        location_subquery = """
            LEFT JOIN (
                SELECT pk_loc.photo_id, k_loc.id AS id, k_loc.name AS name,
                       k_loc.latitude AS latitude, k_loc.longitude AS longitude,
                       ROW_NUMBER() OVER (
                         PARTITION BY pk_loc.photo_id
                         ORDER BY (k_loc.latitude IS NULL OR k_loc.longitude IS NULL),
                                  (k_loc.parent_id IS NULL), k_loc.id DESC
                       ) AS rn
                FROM photo_keywords pk_loc
                JOIN keywords k_loc ON k_loc.id = pk_loc.keyword_id
                WHERE k_loc.type = 'location'
            ) kl ON kl.photo_id = p.id AND kl.rn = 1
        """

        join_clause = (
            "JOIN photo_workspace_visibility wf ON wf.photo_id = p.id"
            "\nJOIN folders f ON f.id = p.folder_id AND f.status IN ('ok', 'partial')"
            "\nLEFT JOIN reviewed_gps g ON g.photo_id = p.id"
            f"\n{location_subquery}"
        )
        where = "WHERE " + " AND ".join(conditions)

        # Surface the most-recently-tagged species keyword (highest rowid),
        # which reflects the user's latest confirmed identification when
        # multiple tags exist.
        species_col_sql = (
            "(SELECT k2.name FROM photo_keywords pk2 "
            "JOIN keywords k2 ON k2.id = pk2.keyword_id "
            "WHERE pk2.photo_id = p.id AND k2.is_species = 1 "
            "ORDER BY pk2.rowid DESC LIMIT 1) AS species"
        )
        species_col_params = []

        query = f"""
            SELECT p.id,
                   CASE WHEN g.photo_id IS NOT NULL THEN g.latitude
                        WHEN p.latitude IS NOT NULL AND p.longitude IS NOT NULL
                        THEN p.latitude ELSE kl.latitude END AS latitude,
                   CASE WHEN g.photo_id IS NOT NULL THEN g.longitude
                        WHEN p.latitude IS NOT NULL AND p.longitude IS NOT NULL
                        THEN p.longitude ELSE kl.longitude END AS longitude,
                   CASE WHEN g.photo_id IS NOT NULL THEN 'reviewed_gps'
                        WHEN p.latitude IS NOT NULL AND p.longitude IS NOT NULL
                        THEN 'exif' ELSE 'keyword' END AS coord_source,
                   CASE WHEN g.evidence GLOB 'gpx:*' THEN 'gpx'
                        WHEN g.evidence GLOB 'pin:*' THEN 'pin' END AS review_source,
                   CASE WHEN p.latitude IS NOT NULL AND p.longitude IS NOT NULL
                        THEN NULL ELSE kl.name END AS keyword_location_name,
                   p.thumb_path, p.filename,
                   p.timestamp, p.rating, p.folder_id,
                   {species_col_sql}
            FROM photos p
            {join_clause}
            {where}
            GROUP BY p.id
            ORDER BY {self.photo_date_asc_order}
        """
        return self.conn.execute(query, species_col_params + params).fetchall()

    def get_assigned(self, photo_id):
        """Return linked location-keyword coordinates for one photo, or None.

        The caller has already applied the library membership check.
        """
        row = self.conn.execute(
            """
            SELECT p.id,
                   kl.latitude AS latitude,
                   kl.longitude AS longitude,
                   kl.name AS keyword_location_name,
                   kl.place_id AS place_id
            FROM photos p
            LEFT JOIN (
                SELECT pk_loc.photo_id, k_loc.name, k_loc.place_id,
                       k_loc.latitude, k_loc.longitude,
                       ROW_NUMBER() OVER (
                         PARTITION BY pk_loc.photo_id
                         ORDER BY (k_loc.parent_id IS NULL) ASC, k_loc.id DESC
                       ) AS rn
                FROM photo_keywords pk_loc
                JOIN keywords k_loc ON k_loc.id = pk_loc.keyword_id
                WHERE pk_loc.photo_id = ?
                  AND k_loc.type = 'location'
                  AND k_loc.latitude IS NOT NULL
                  AND k_loc.longitude IS NOT NULL
            ) kl ON kl.photo_id = p.id AND kl.rn = 1
            WHERE p.id = ?
            """,
            (photo_id, photo_id),
        ).fetchone()
        if row is None or row["latitude"] is None or row["longitude"] is None:
            return None
        return {
            "photo_id": row["id"],
            "latitude": row["latitude"],
            "longitude": row["longitude"],
            "source": "keyword",
            "keyword_location_name": row["keyword_location_name"],
            "place_id": row["place_id"],
        }

    def get_photo_leaves(self, photo_ids):
        """Exported location leaves with names, coordinates and parent ids.

        Uses the same choice as sidecar location paths and assigned GPS;
        photos with no linked location keyword are absent.
        """
        if not photo_ids:
            return {}

        leaves = {}
        for chunk in self._chunks(list(dict.fromkeys(photo_ids))):
            placeholders = ",".join("?" for _ in chunk)
            rows = self.conn.execute(
                f"""SELECT photo_id, id, name, parent_id, place_id, latitude, longitude FROM (
                        SELECT pk.photo_id, k.id, k.name, k.parent_id,
                               k.place_id, k.latitude, k.longitude,
                               ROW_NUMBER() OVER (
                                 PARTITION BY pk.photo_id
                                 ORDER BY (k.latitude IS NULL OR k.longitude IS NULL) ASC,
                                          (k.parent_id IS NULL) ASC,
                                          k.id DESC
                               ) AS rn
                        FROM photo_keywords pk
                        JOIN keywords k ON k.id = pk.keyword_id
                        WHERE pk.photo_id IN ({placeholders})
                          AND k.type = 'location'
                    ) WHERE rn = 1""",
                list(chunk),
            ).fetchall()
            for row in rows:
                leaves[row["photo_id"]] = row

        return leaves

    def get_first_linked_leaves(self, photo_ids):
        """``{photo_id: row}``: each photo's first-linked location keyword.

        "First" is the lowest ``photo_keywords`` rowid. Detail and sync
        callers use :meth:`get_photo_leaves` instead. Rows carry the
        photo id and the keyword's ``id``, ``name``, ``place_id``,
        ``latitude``, ``longitude`` and ``parent_id``. Reads 400 photos per
        statement; photos with no location keyword are absent.
        """
        leaves = {}
        for start in range(0, len(photo_ids), 400):
            chunk = photo_ids[start:start + 400]
            placeholders = ",".join("?" for _ in chunk)
            rows = self.conn.execute(
                f"""
                SELECT pk.photo_id, k.id, k.name, k.place_id, k.latitude,
                       k.longitude, k.parent_id
                FROM photo_keywords pk
                JOIN keywords k ON k.id = pk.keyword_id
                WHERE pk.photo_id IN ({placeholders})
                  AND k.type = 'location'
                ORDER BY pk.rowid
                """,
                chunk,
            ).fetchall()
            for row in rows:
                leaves.setdefault(row["photo_id"], row)
        return leaves

    def get_photo_paths(self, leaves):
        """Return ``{photo_id: [broadest, ..., leaf]}`` for chosen leaf rows.

        ``leaves`` is ``LocationRepository.get_photo_leaves``'s result; see
        ``services.photo_locations.get_photo_location_paths``.
        """
        # One cache for the whole batch: a shoot shares a place, so thousands
        # of photos resolve the same handful of chains.
        chains = {}

        def chain_for(keyword_id, name, parent_id):
            if keyword_id in chains:
                return chains[keyword_id]
            parts = [name]
            seen = {keyword_id}
            current = parent_id
            while current is not None and current not in seen:
                seen.add(current)
                parent = self.conn.execute(
                    "SELECT name, parent_id, type FROM keywords WHERE id = ?",
                    (current,),
                ).fetchone()
                # Stop at the first non-location ancestor rather than walking
                # into an unrelated tree: a location chain re-parented under a
                # general keyword would otherwise write that keyword into
                # every sidecar as the root of the place hierarchy.
                if parent is None or parent["type"] != "location":
                    break
                parts.append(parent["name"])
                current = parent["parent_id"]
            chains[keyword_id] = list(reversed(parts))
            return chains[keyword_id]

        return {
            photo_id: chain_for(row["id"], row["name"], row["parent_id"])
            for photo_id, row in leaves.items()
        }

    def has_pending_change(self, photo_id):
        """Return whether a ``location`` change is queued for ``photo_id``.

        Reads across workspaces for the same reason
        ``pending_changes.keyword_removal_keys`` does: photo metadata is
        global even though the sync queue is presented per workspace. Import
        callers use it to decide whether a sidecar's Vireo-written location
        keywords are still current or describe a place the user has already
        changed in Vireo.
        """
        return self.conn.execute(
            "SELECT 1 FROM pending_changes WHERE photo_id = ? "
            "AND change_type = 'location' LIMIT 1",
            (photo_id,),
        ).fetchone() is not None

    def count_photos_with_location(self):
        """Count photos in the library carrying a location keyword."""
        return self.conn.execute(
            """SELECT COUNT(DISTINCT p.id)
               FROM photos p
               JOIN photo_workspace_visibility wf ON wf.photo_id = p.id
               JOIN photo_keywords pk ON pk.photo_id = p.id
               JOIN keywords k ON k.id = pk.keyword_id
               WHERE wf.workspace_id = ? AND k.type = 'location'""",
            (self.workspace_id_fn(),),
        ).fetchone()[0]

    def queue_changes_for_tagged_photos(self, *, queue_change):
        """Queue a ``location`` change for every located photo in the library.

        ``queue_change`` is the façade's ``Database.queue_change``. Does not
        commit: the caller's unit of work covers the batch. Returns
        ``{"photos": n, "queued": k, "already_queued": n - k}``.
        """
        ws_id = self.workspace_id_fn()
        photo_ids = [
            row[0] for row in self.conn.execute(
                """SELECT DISTINCT p.id
                   FROM photos p
                   JOIN photo_workspace_visibility wf ON wf.photo_id = p.id
                   JOIN photo_keywords pk ON pk.photo_id = p.id
                   JOIN keywords k ON k.id = pk.keyword_id
                   WHERE wf.workspace_id = ? AND k.type = 'location'
                   ORDER BY p.id""",
                (ws_id,),
            ).fetchall()
        ]
        queued = 0
        for photo_id in photo_ids:
            if queue_change(
                photo_id, "location", "effective",
                workspace_id=ws_id,
            ):
                queued += 1
        return {
            "photos": len(photo_ids),
            "queued": queued,
            "already_queued": len(photo_ids) - queued,
        }

    def effective_coordinates(self, photo_ids: Iterable[int]) -> dict[int, tuple[float, float]]:
        """``{photo_id: (latitude, longitude)}``: ``get_effective``'s coordinates, for many photos.

        The precedence is ``get_effective``'s: reviewed GPS, then the photo's
        own pair, and when either coordinate is missing the location keyword
        it picks (a child keyword before a top-level one, then the highest
        id, among location keywords with both coordinates). Photos with no
        complete pair are omitted. It reads neither the source nor the
        keyword's name and checks no workspace, so a whole catalog takes two
        statements where ``get_effective`` runs a windowed one per chunk.

        The keyword read names ``photo_keywords`` first with CROSS JOIN,
        which fixes the join order: a catalog without planner statistics
        otherwise starts from ``keywords`` and probes every (keyword, photo)
        pair.
        """
        ids = list(dict.fromkeys(int(photo_id) for photo_id in photo_ids))
        if not ids:
            return {}
        found: dict[int, tuple[float, float]] = {}
        unplaced: list[int] = []
        for photo_id, latitude, longitude in self.conn.execute(
            """SELECT p.id, COALESCE(g.latitude, p.latitude), COALESCE(g.longitude, p.longitude)
               FROM photos p
               LEFT JOIN reviewed_gps g ON g.photo_id = p.id
               WHERE p.id IN (SELECT value FROM json_each(?))""",
            (json.dumps(ids),),
        ):
            if latitude is not None and longitude is not None:
                found[photo_id] = (latitude, longitude)
            else:
                unplaced.append(photo_id)
        if not unplaced:
            return found
        ranks: dict[int, tuple[int, int]] = {}
        for photo_id, top_level, keyword_id, latitude, longitude in self.conn.execute(
            """SELECT pk.photo_id, k.parent_id IS NULL, k.id, k.latitude, k.longitude
               FROM photo_keywords pk
               CROSS JOIN keywords k ON k.id = pk.keyword_id
               WHERE pk.photo_id IN (SELECT value FROM json_each(?))
                 AND k.type = 'location'
                 AND k.latitude IS NOT NULL
                 AND k.longitude IS NOT NULL""",
            (json.dumps(unplaced),),
        ):
            rank = (top_level, -keyword_id)
            if photo_id not in ranks or rank < ranks[photo_id]:
                ranks[photo_id] = rank
                found[photo_id] = (latitude, longitude)
        return found

    def get_effective(self, photo_ids, verify_workspace=True):
        """Return effective locations for many photos keyed by photo ID.

        Each chunk uses one query while preserving the single-photo lookup's
        EXIF-pair preference and linked-location fallback. Photos without a
        complete coordinate pair are omitted from the returned mapping.
        ``effective_coordinates`` returns the same latitude and longitude
        without the source; a change to the precedence here goes there too.
        """
        if not photo_ids:
            return {}

        photo_ids = list(dict.fromkeys(photo_ids))
        result = {}
        seen_ids = set()
        for chunk in self._chunks(photo_ids):
            selected_values = ",".join("(?)" for _ in chunk)
            workspace_join = ""
            params = list(chunk)
            if verify_workspace:
                workspace_join = """
                    JOIN photo_workspace_visibility wf
                      ON wf.photo_id = p.id AND wf.workspace_id = ?
                """
                params.append(self.workspace_id_fn())
            rows = self.conn.execute(
                f"""
                WITH selected(id) AS (VALUES {selected_values}),
                ranked_locations AS (
                    SELECT pk_loc.photo_id, k_loc.name, k_loc.place_id,
                           k_loc.latitude, k_loc.longitude, k_loc.accuracy_m,
                           ROW_NUMBER() OVER (
                             PARTITION BY pk_loc.photo_id
                             ORDER BY (k_loc.parent_id IS NULL) ASC, k_loc.id DESC
                           ) AS rn
                    FROM photo_keywords pk_loc
                    JOIN selected s ON s.id = pk_loc.photo_id
                    JOIN keywords k_loc ON k_loc.id = pk_loc.keyword_id
                    WHERE k_loc.type = 'location'
                      AND k_loc.latitude IS NOT NULL
                      AND k_loc.longitude IS NOT NULL
                )
                SELECT p.id,
                       COALESCE(g.latitude, p.latitude) AS photo_latitude,
                       COALESCE(g.longitude, p.longitude) AS photo_longitude,
                       g.photo_id AS reviewed_id,
                       kl.accuracy_m, kl.latitude AS keyword_latitude,
                       kl.longitude AS keyword_longitude,
                       kl.name AS keyword_location_name,
                       kl.place_id AS place_id
                FROM selected s
                JOIN photos p ON p.id = s.id
                {workspace_join}
                LEFT JOIN reviewed_gps g ON g.photo_id = p.id
                LEFT JOIN ranked_locations kl
                  ON kl.photo_id = p.id AND kl.rn = 1
                """,
                params,
            ).fetchall()
            seen_ids.update(row["id"] for row in rows)
            for row in rows:
                if (
                    row["photo_latitude"] is not None
                    and row["photo_longitude"] is not None
                ):
                    result[row["id"]] = {
                        "photo_id": row["id"],
                        "latitude": row["photo_latitude"],
                        "longitude": row["photo_longitude"],
                        "source": "reviewed_gps" if row["reviewed_id"] else "exif",
                        "keyword_location_name": None,
                        "place_id": None,
                    }
                elif (
                    row["keyword_latitude"] is not None
                    and row["keyword_longitude"] is not None
                ):
                    result[row["id"]] = {
                        "photo_id": row["id"],
                        "latitude": row["keyword_latitude"],
                        "longitude": row["keyword_longitude"],
                        "source": "keyword",
                        **({"accuracy_m": row["accuracy_m"]} if row["accuracy_m"] is not None else {}),
                        "keyword_location_name": row["keyword_location_name"],
                        "place_id": row["place_id"],
                    }

        if verify_workspace:
            missing_id = next(
                (pid for pid in photo_ids if pid not in seen_ids), None
            )
            if missing_id is not None:
                raise ValueError(
                    f"Photo {missing_id} does not belong to the library"
                )
        return result

    def count_photos_without_coordinates(self):
        """Count photos in the library that the map can't plot.

        A photo IS plottable when it has reviewed GPS, a complete EXIF pair,
        OR it carries a ``type='location'`` keyword whose lat/lng are both
        present (matches :meth:`get_geolocated_photos`'s paired-fallback
        semantics). This counter excludes those.

        Used by the ``/api/photos/geo`` response to drive the map's
        "Showing N of M geolocated photos" label — keeping the two
        definitions in lockstep so M is never less than N.
        """
        row = self.conn.execute(
            """
            SELECT COUNT(*) FROM photos p
            JOIN photo_workspace_visibility wf ON wf.photo_id = p.id
            JOIN folders f ON f.id = p.folder_id AND f.status IN ('ok', 'partial')
            WHERE wf.workspace_id = ?
              AND (p.latitude IS NULL OR p.longitude IS NULL)
              AND NOT EXISTS (SELECT 1 FROM reviewed_gps g WHERE g.photo_id = p.id)
              AND NOT EXISTS (
                SELECT 1 FROM photo_keywords pk
                JOIN keywords k ON k.id = pk.keyword_id
                WHERE pk.photo_id = p.id
                  AND k.type = 'location'
                  AND k.latitude IS NOT NULL
                  AND k.longitude IS NOT NULL
              )
            """,
            (self.workspace_id_fn(),),
        ).fetchone()
        return row[0]

    def get_plottable_photo_ids(self, folder_id=None):
        """Return ids of every photo the Map endpoint could render.

        A photo is plottable when it has reviewed GPS or a complete EXIF pair
        OR it carries a ``type='location'`` keyword whose lat/lng are both
        present — the same paired-fallback semantics
        :meth:`get_geolocated_photos` and
        :meth:`count_photos_without_coordinates` use.

        Callers pass this to ``VisualScope.apply_to_rules`` for the Map path so
        the visual candidate set is restricted to plottable photos BEFORE
        the embedding query runs. Without it, a workspace with embeddings
        on non-plottable photos but none on plottable ones returns
        ``status: "ok"`` with non-plottable ids; ``get_geolocated_photos``
        then intersects them away and the map silently renders zero
        markers with no fallback / no-index warning.

        The folder subtree comes from ``repositories.folder_subtrees.folder_subtree_ids``.
        """
        params = [self.workspace_id_fn()]
        folder_clause = ""
        if folder_id is not None:
            subtree = folder_subtree_ids(self.conn, self.workspace_id_fn(), folder_id)
            placeholders = ",".join("?" for _ in subtree)
            folder_clause = f"AND p.folder_id IN ({placeholders})"
            params.extend(subtree)
        rows = self.conn.execute(
            f"""
            SELECT p.id FROM photos p
            JOIN photo_workspace_visibility wf ON wf.photo_id = p.id
            JOIN folders f ON f.id = p.folder_id AND f.status IN ('ok', 'partial')
            WHERE wf.workspace_id = ?
              {folder_clause}
              AND (
                (p.latitude IS NOT NULL AND p.longitude IS NOT NULL)
                OR EXISTS (SELECT 1 FROM reviewed_gps g WHERE g.photo_id = p.id)
                OR EXISTS (
                  SELECT 1 FROM photo_keywords pk
                  JOIN keywords k ON k.id = pk.keyword_id
                  WHERE pk.photo_id = p.id
                    AND k.type = 'location'
                    AND k.latitude IS NOT NULL
                    AND k.longitude IS NOT NULL
                )
              )
            """,
            params,
        ).fetchall()
        return [row[0] for row in rows]

    # -- legacy taxonomy repair ----------------------------------------------

    def restore_misclassified_ancestor(self, keyword_id, allow_leaf=False):
        """Retype one legacy taxonomy row that is structurally a location.

        See ``restore_misclassified_ancestor``. Does not
        commit.
        """
        row = self.conn.execute(
            "WITH RECURSIVE descendants(id, type) AS ("
            "  SELECT child.id, child.type FROM keywords child "
            "  WHERE child.parent_id = ? "
            "  UNION "
            "  SELECT child.id, child.type FROM keywords child "
            "  JOIN descendants parent ON child.parent_id = parent.id "
            "  WHERE parent.type = 'taxonomy'"
            ") "
            "SELECT k.id FROM keywords k "
            "LEFT JOIN keywords parent ON parent.id = k.parent_id "
            "WHERE k.id = ? AND k.type = 'taxonomy' "
            "  AND (k.parent_id IS NULL OR parent.type = 'location') "
            "  AND ("
            "    k.place_id IS NOT NULL "
            "    OR (parent.type = 'location' AND ("
            "      ? OR EXISTS ("
            "        SELECT 1 FROM descendants WHERE type = 'location'"
            "      )"
            "    ))"
            "    OR (? AND EXISTS ("
            "      SELECT 1 FROM descendants WHERE type = 'location'"
            "    ))"
            "  )",
            (keyword_id, keyword_id, allow_leaf, allow_leaf),
        ).fetchone()
        if row is None:
            return False
        self.conn.execute(
            "UPDATE keywords SET type = 'location', is_species = 0, "
            "taxon_id = NULL WHERE id = ?",
            (keyword_id,),
        )
        return True

    def repair_misclassified_ancestors(self):
        """Run the restore passes until none restores a row (no commit).

        Returns the number of rows restored. The duplicate-root merge that
        follows is ``KeywordProvenanceRepository.merge_duplicate_location_roots``.
        """
        repaired = 0
        while True:
            rows = self.conn.execute(
                "SELECT k.id FROM keywords k "
                "LEFT JOIN keywords parent ON parent.id = k.parent_id "
                "WHERE k.type = 'taxonomy' "
                "  AND (k.parent_id IS NULL OR parent.type = 'location')"
            ).fetchall()
            repaired_this_pass = 0
            for row in rows:
                if self.restore_misclassified_ancestor(row["id"]):
                    repaired += 1
                    repaired_this_pass += 1
            if not repaired_this_pass:
                break
        return repaired

    # -- place chains and photo links ----------------------------------------

    def find_place_keyword(self, place_id):
        """Return the keyword row already carrying ``place_id``, or None."""
        return self.conn.execute(
            "SELECT id FROM keywords WHERE place_id = ?",
            (place_id,),
        ).fetchone()

    def require_location_keyword(self, leaf_keyword_id):
        """Raise ``ValueError`` unless ``leaf_keyword_id`` is a location keyword."""
        row = self.conn.execute(
            "SELECT type FROM keywords WHERE id = ?", (leaf_keyword_id,),
        ).fetchone()
        if row is None:
            raise ValueError(f"keyword id {leaf_keyword_id} does not exist")
        if row["type"] != "location":
            raise ValueError(
                f"keyword {leaf_keyword_id} has type={row['type']!r}, "
                f"not 'location'"
            )

    def fill_missing_coordinates(self, keyword_id, latitude, longitude):
        """Give a keyword this map point where it has none, and commit.

        Each of ``latitude`` and ``longitude`` is written only where the
        stored value is NULL, so an established point is kept.
        """
        self.conn.execute(
            "UPDATE keywords SET latitude = COALESCE(latitude, ?), "
            "longitude = COALESCE(longitude, ?) WHERE id = ?",
            (latitude, longitude, keyword_id),
        )

    def keyword_place_row(self, keyword_id):
        """Row (``id``, ``name``, ``place_id``, ``latitude``, ``longitude``,
        ``parent_id``, ``type``) of one keyword of any type, or None."""
        return self.conn.execute(
            "SELECT id, name, place_id, latitude, longitude, parent_id, type "
            "FROM keywords WHERE id = ?",
            (keyword_id,),
        ).fetchone()

    def photo_location_leaf(self, photo_id):
        """A ``type='location'`` keyword row linked to ``photo_id`` (columns as
        ``keyword_place_row``), or None. Matches the exported location.
        """
        # Select the same leaf as get_photo_leaves, with its complete row in
        # one snapshot. A second lookup could lose a concurrently merged or
        # deleted keyword after selecting it.
        return self.conn.execute(
            "SELECT k.id, k.name, k.place_id, k.latitude, k.longitude, k.parent_id, k.type "
            "FROM photo_keywords pk JOIN keywords k ON k.id = pk.keyword_id "
            "WHERE pk.photo_id = ? AND k.type = 'location' "
            "ORDER BY (k.latitude IS NULL OR k.longitude IS NULL) ASC, "
            "(k.parent_id IS NULL) ASC, k.id DESC LIMIT 1",
            (photo_id,),
        ).fetchone()

    def located_keywords_in_workspace(self, *, include_unlocated=False):
        """Location keywords with coordinates tagged on library photos.

        Rows (``id``, ``name``, ``place_id``, ``latitude``, ``longitude``,
        ``parent_id``, ``photo_count``), one per keyword; ``photo_count``
        counts its distinct visible photos.
        """
        return self.conn.execute(
            """SELECT k.id, k.name, k.place_id, k.latitude, k.longitude,
                      k.parent_id, COUNT(DISTINCT pk.photo_id) AS photo_count
               FROM keywords k
               JOIN photo_keywords pk ON pk.keyword_id = k.id
               JOIN photos p ON p.id = pk.photo_id
               JOIN photo_workspace_visibility wf ON wf.photo_id = p.id
               WHERE wf.workspace_id = ? AND k.type = 'location'
                 AND (? OR (k.latitude IS NOT NULL AND k.longitude IS NOT NULL))
               GROUP BY k.id""",
            (self.workspace_id_fn(), include_unlocated),
        ).fetchall()

    def tagged_location_points(self, min_lat, max_lat, min_lng, max_lng):
        """Photos with GPS inside the box, each with its location leaf.

        Rows (``photo_id``, ``latitude``, ``longitude``, ``keyword_id``),
        one per photo that carries a location keyword, catalog-wide. The leaf is the
        deepest-linked, newest location keyword, as in
        :meth:`gps_discrepancy_rows`.
        """
        return self.conn.execute(
            """WITH ranked AS (
                   SELECT p.id AS photo_id, p.latitude, p.longitude, k.id AS keyword_id,
                          ROW_NUMBER() OVER (PARTITION BY p.id
                            ORDER BY (k.parent_id IS NULL) ASC, k.id DESC) AS rn
                   FROM photos p
                   JOIN photo_keywords pk ON pk.photo_id = p.id
                   JOIN keywords k ON k.id = pk.keyword_id
                   WHERE k.type = 'location'
                     AND p.latitude BETWEEN ? AND ?
                     AND p.longitude BETWEEN ? AND ?)
               SELECT photo_id, latitude, longitude, keyword_id FROM ranked WHERE rn = 1""",
            (min_lat, max_lat, min_lng, max_lng),
        ).fetchall()

    def location_keyword_rows(self):
        """Every location keyword: rows (``id``, ``name``, ``parent_id``)."""
        return self.conn.execute(
            "SELECT id, name, parent_id FROM keywords WHERE type = 'location'"
        ).fetchall()

    def location_photo_rows(self, chunk: Sequence[int]) -> list[sqlite3.Row]:
        """Rows (``photo_id``) of the photos in ``chunk`` tagged with any location keyword."""
        placeholders = ",".join("?" for _ in chunk)
        return self.conn.execute(
            "SELECT DISTINCT pk.photo_id "
            "FROM photo_keywords pk "
            "JOIN keywords k ON k.id = pk.keyword_id "
            f"WHERE k.type = 'location' AND pk.photo_id IN ({placeholders})",
            chunk,
        ).fetchall()

    def located_keyword_points(self, min_lat, max_lat, min_lng, max_lng):
        """Location keywords whose own map point lies inside the box.

        Rows (``id``, ``latitude``, ``longitude``), catalog-wide.
        """
        return self.conn.execute(
            """SELECT id, latitude, longitude FROM keywords
               WHERE type = 'location'
                 AND latitude BETWEEN ? AND ?
                 AND longitude BETWEEN ? AND ?""",
            (min_lat, max_lat, min_lng, max_lng),
        ).fetchall()

    # -- GPS discrepancy reviews ----------------------------------------------

    def gps_discrepancy_rows(self, photo_ids):
        """Each photo's GPS beside its assigned place, for the discrepancy check.

        One row per photo in ``photo_ids`` (one statement; callers chunk) that
        carries a location keyword with coordinates, using the same leaf the
        sync writes: the deepest-linked, newest such keyword. Rows carry the
        photo's ``id``, ``filename``, ``companion_path``, ``timestamp``,
        ``latitude``, ``longitude`` and ``folder_path``, the place's
        ``keyword_id``, ``assigned_name``, ``assigned_latitude`` and
        ``assigned_longitude``, and the recorded ``reviewed_fingerprint`` (or
        None), ordered by timestamp then id.
        """
        placeholders = ','.join('?' for _ in photo_ids)
        return self.conn.execute(f"""
            WITH ranked AS (
                SELECT pk.photo_id, k.id keyword_id, k.name, k.latitude, k.longitude,
                       ROW_NUMBER() OVER (PARTITION BY pk.photo_id
                         ORDER BY (k.parent_id IS NULL) ASC, k.id DESC) rn
                FROM photo_keywords pk JOIN keywords k ON k.id = pk.keyword_id
                WHERE pk.photo_id IN ({placeholders}) AND k.type = 'location'
                  AND k.latitude IS NOT NULL AND k.longitude IS NOT NULL
            )
            SELECT p.id, p.filename, p.companion_path, p.timestamp, p.latitude, p.longitude,
                   f.path folder_path, k.keyword_id, k.name assigned_name,
                   k.latitude assigned_latitude, k.longitude assigned_longitude,
                   r.fingerprint reviewed_fingerprint
            FROM ranked k JOIN photos p ON p.id = k.photo_id
            JOIN folders f ON f.id = p.folder_id
            LEFT JOIN location_gps_reviews r ON r.photo_id = p.id
            WHERE k.rn = 1
            ORDER BY p.timestamp, p.id
        """, photo_ids).fetchall()

    def delete_gps_review(self, photo_id):
        """Forget ``photo_id``'s GPS discrepancy decision. Caller owns the transaction."""
        self.conn.execute("DELETE FROM location_gps_reviews WHERE photo_id = ?", (photo_id,))

    def save_gps_reviews(self, reviews):
        """Store ``(photo_id, fingerprint)`` keep decisions, replacing any
        earlier one for the photo. Caller owns the transaction."""
        self.conn.executemany(
            "INSERT OR REPLACE INTO location_gps_reviews(photo_id, fingerprint) VALUES (?, ?)",
            reviews,
        )

    def delete_photo_links(self, photo_id):
        """Delete ``photo_id``'s location-keyword links. Caller owns the transaction."""
        self.conn.execute(
            "DELETE FROM photo_keywords WHERE photo_id = ? "
            "AND keyword_id IN (SELECT id FROM keywords WHERE type='location')",
            (photo_id,),
        )

    def clear_photo(self, photo_id):
        """Remove any ``type='location'`` keyword links for ``photo_id``.

        Does NOT delete the keyword rows themselves — other photos may still
        reference them, and even if they don't, free-text/place-id keywords
        are part of the user's vocabulary. Does not commit.
        """
        self.delete_photo_links(photo_id)

    # -- reverse-geocode cache -----------------------------------------------

    def cached_place_details(self, place_ids):
        """Newest cached response per exact place id, without a network lookup.

        Export uses only typed components that also match the current catalog
        hierarchy; a cache entry's coordinates never replace effective GPS.
        """
        result = {}
        for chunk in self._chunks(list(dict.fromkeys(place_ids))):
            placeholders = ",".join("?" for _ in chunk)
            rows = self.conn.execute(
                f"SELECT place_id, response FROM place_reverse_geocode_cache "
                f"WHERE place_id IN ({placeholders}) ORDER BY fetched_at DESC, rowid DESC",
                chunk,
            ).fetchall()
            for row in rows:
                result.setdefault(row["place_id"], row["response"])
        return result

    def reverse_geocode_cache_get(self, lat_grid, lng_grid):
        """Return ``{"place_id", "response"}`` cached at a grid cell, or None."""
        row = self.conn.execute(
            "SELECT place_id, response FROM place_reverse_geocode_cache "
            "WHERE lat_grid = ? AND lng_grid = ?",
            (lat_grid, lng_grid),
        ).fetchone()
        if row is None:
            return None
        return {"place_id": row["place_id"], "response": row["response"]}

    def reverse_geocode_cache_put(self, lat_grid, lng_grid, place_id, response_json):
        """Upsert a reverse-geocode result at a grid cell (no commit)."""
        fetched_at = int(time.time())
        self.conn.execute(
            "INSERT INTO place_reverse_geocode_cache "
            "  (lat_grid, lng_grid, place_id, response, fetched_at) "
            "VALUES (?, ?, ?, ?, ?) "
            "ON CONFLICT(lat_grid, lng_grid) DO UPDATE SET "
            "  place_id   = excluded.place_id, "
            "  response   = excluded.response, "
            "  fetched_at = excluded.fetched_at",
            (lat_grid, lng_grid, place_id, response_json, fetched_at),
        )
