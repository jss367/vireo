"""Persistence for non-destructive edits: per-photo recipes and global presets.

Neither table is library-scoped (a recipe belongs to its photo, a preset is
a look that is the same in every workspace), so the repository takes no
catalog key. The optional library check on recipe writes stays on
``Database``, which runs it before delegating here.

Callers reach the batch recipe read, the edit-mask sweep's
local-adjustment read and the presets as ``db.edits`` (a fresh
repository per access, see ``Database.edits``); there are no forwarding
wrappers on ``Database``. The single-photo recipe read, write and clear stay
on ``Database`` (``get_photo_edit_recipe``, ``set_photo_edit_recipe``,
``clear_photo_edit_recipe``) because they run that workspace check first.
"""

import logging
import sqlite3
from collections.abc import Collection, Mapping
from typing import Any

log = logging.getLogger(__name__)


class EditsRepository:
    def __init__(
        self, conn: sqlite3.Connection, *, chunk_size: int = 800, preset_name_max: int = 80,
    ) -> None:
        self.conn = conn
        self.chunk_size = chunk_size
        self.preset_name_max = preset_name_max

    def _chunks(self, values):
        values = list(values)
        return (
            values[index:index + self.chunk_size]
            for index in range(0, len(values), self.chunk_size)
        )

    # -- per-photo edit recipes ------------------------------------------------

    def get_photo_recipe(self, photo_id: int) -> dict[str, Any] | None:
        """Return the normalized edit recipe dict for a photo, or None."""
        row = self.conn.execute(
            "SELECT recipe_json FROM photo_edit_recipes WHERE photo_id = ?",
            (photo_id,),
        ).fetchone()
        if not row:
            return None
        try:
            from edit_recipe import copy_recipe
            return copy_recipe(row["recipe_json"])
        except Exception:
            log.warning("Invalid stored edit recipe for photo %s", photo_id, exc_info=True)
            return None

    def edited_photo_ids(self) -> list[int]:
        """The id of every photo with a stored edit recipe (catalog-wide)."""
        rows = self.conn.execute(
            "SELECT photo_id FROM photo_edit_recipes"
        ).fetchall()
        return [row["photo_id"] for row in rows]

    def render_cache_photo_ids(self, raw_extensions: Collection[str]) -> list[int]:
        """Photos whose renders can change with rendering math, including bare RAWs."""
        extensions = sorted(raw_extensions)
        marks = ",".join("?" for _ in extensions)
        rows = self.conn.execute(
            "SELECT photo_id FROM photo_edit_recipes UNION "
            f"SELECT id FROM photos WHERE LOWER(extension) IN ({marks})",
            extensions,
        ).fetchall()
        return [row[0] for row in rows]

    def get_photo_recipes(self, photo_ids: Collection[int]) -> dict[int, dict[str, Any]]:
        """Return {photo_id: normalized recipe dict} for the given photos."""
        if not photo_ids:
            return {}
        out = {}
        from edit_recipe import copy_recipe
        for chunk in self._chunks(photo_ids):
            placeholders = ",".join("?" for _ in chunk)
            rows = self.conn.execute(
                f"SELECT photo_id, recipe_json FROM photo_edit_recipes "
                f"WHERE photo_id IN ({placeholders})",
                list(chunk),
            ).fetchall()
            for row in rows:
                try:
                    recipe = copy_recipe(row["recipe_json"])
                except Exception:
                    log.warning(
                        "Invalid stored edit recipe for photo %s",
                        row["photo_id"], exc_info=True,
                    )
                    continue
                if recipe:
                    out[row["photo_id"]] = recipe
        return out

    def set_photo_recipe(
        self, photo_id: int, recipe: Mapping[str, Any] | str | None,
    ) -> dict[str, Any] | None:
        """Set or clear a photo's edit recipe; see ``Database.set_photo_edit_recipe``."""
        from edit_recipe import copy_recipe, recipe_to_json
        recipe_json = recipe_to_json(recipe)
        if recipe_json is None:
            self.conn.execute(
                "DELETE FROM photo_edit_recipes WHERE photo_id = ?",
                (photo_id,),
            )
            return None
        self.conn.execute(
            """INSERT INTO photo_edit_recipes (photo_id, recipe_json, updated_at)
               VALUES (?, ?, datetime('now'))
               ON CONFLICT(photo_id) DO UPDATE SET
                   recipe_json = excluded.recipe_json,
                   updated_at = excluded.updated_at""",
            (photo_id, recipe_json),
        )
        # A new edit gives a previously evicted photo a fresh chance at backfill.
        self.conn.execute(
            "UPDATE photos SET working_copy_evicted_mtime=NULL WHERE id=? AND working_copy_evicted_mtime IS NOT NULL",
            (photo_id,),
        )
        return copy_recipe(recipe_json)

    def clear_photo_recipe(self, photo_id: int) -> bool:
        """Remove a photo's edit recipe. Returns True if a row was removed."""
        cur = self.conn.execute(
            "DELETE FROM photo_edit_recipes WHERE photo_id = ?",
            (photo_id,),
        )
        return cur.rowcount > 0

    # -- edit presets (global reusable development settings) -------------------

    def recipes_with_local_adjustments(self) -> list[str | None]:
        """``recipe_json`` of every recipe that may hold a local adjustment.

        A ``LIKE '%"local"%'`` prefilter, for the edit-mask snapshot sweep
        (``local_masks.gc_edit_masks``), which parses the mask refs itself.
        """
        return [
            row["v"] for row in self.conn.execute(
                "SELECT recipe_json AS v FROM photo_edit_recipes "
                "WHERE recipe_json LIKE '%\"local\"%'"
            ).fetchall()
        ]

    def list_presets(self) -> list[dict[str, Any]]:
        """Return all edit presets, sorted case-insensitively by name.

        Presets are global (not library-scoped): they capture a look, and a
        look is the same look in every workspace.
        """
        from edit_batch import decode_preset

        rows = self.conn.execute(
            "SELECT id, name, recipe_json, updated_at FROM edit_presets"
        ).fetchall()
        out = []
        for row in rows:
            try:
                recipe, fields = decode_preset(row["recipe_json"])
            except Exception:
                log.warning(
                    "Invalid stored edit preset %s (%r)",
                    row["id"], row["name"], exc_info=True,
                )
                continue
            out.append({
                "id": row["id"],
                "name": row["name"],
                "recipe": recipe,
                **({"fields": fields} if fields is not None else {}),
                "updated_at": row["updated_at"],
            })
        out.sort(key=lambda p: p["name"].casefold())
        return out

    def save_preset(
        self,
        # Validated here: a request body may send any JSON value.
        name: object,
        recipe: Mapping[str, Any] | str,
        fields: Collection[str] | None = None,
    ) -> dict[str, Any]:
        """Create or overwrite (by trimmed name) a global edit preset.

        Explicit fields retain just the selected settings, including neutral
        values. Legacy callers keep adjustments-only preset semantics.
        Raises ValueError (or RecipeError, its subclass) for a blank or
        overlong name or malformed settings. Legacy calls also require an
        effective adjustment; explicit fields may store neutral resets.
        Returns the stored preset dict.
        """
        from edit_recipe import RecipeError, normalize_recipe, recipe_to_json

        if not isinstance(name, str) or not name.strip():
            raise ValueError("preset name must not be blank")
        name = name.strip()
        if len(name) > self.preset_name_max:
            raise ValueError(
                f"preset name must be {self.preset_name_max} "
                "characters or fewer"
            )

        if isinstance(recipe, str):
            recipe = normalize_recipe(recipe) or {}
        if not isinstance(recipe, dict):
            raise RecipeError("recipe must be an object")
        from edit_batch import decode_preset, encode_preset

        if fields is not None:
            recipe_json = encode_preset(recipe, fields)
        else:
            normalized = normalize_recipe(
                {"adjustments": recipe.get("adjustments") or {}}
            )
            if not (normalized or {}).get("adjustments"):
                raise ValueError("preset must include at least one adjustment")
            recipe_json = recipe_to_json(normalized)

        self.conn.execute(
            """INSERT INTO edit_presets (name, recipe_json, updated_at)
               VALUES (?, ?, datetime('now'))
               ON CONFLICT(name) DO UPDATE SET
                   recipe_json = excluded.recipe_json,
                   updated_at = excluded.updated_at""",
            (name, recipe_json),
        )
        row = self.conn.execute(
            "SELECT id, name, recipe_json, updated_at FROM edit_presets "
            "WHERE name = ?",
            (name,),
        ).fetchone()
        saved_recipe, saved_fields = decode_preset(row["recipe_json"])
        return {
            "id": row["id"],
            "name": row["name"],
            "recipe": saved_recipe,
            **({"fields": saved_fields} if saved_fields is not None else {}),
            "updated_at": row["updated_at"],
        }

    def delete_preset(self, preset_id: int) -> bool:
        """Delete an edit preset. Returns True if a row was removed."""
        cur = self.conn.execute(
            "DELETE FROM edit_presets WHERE id = ?", (preset_id,)
        )
        return cur.rowcount > 0
