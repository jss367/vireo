"""The half-degree grid a photo's location is rounded to before it leaves Vireo.

Vireo asks iNaturalist which species are recorded near a photo. It never sends
the photo's coordinates: it sends the center of the grid cell the photo falls
in, with a ``RADIUS_KM`` radius. A cell is ``CELL_DEGREES`` on a side, at most
about 56 km, so every point of a cell lies within 40 km of its center and the
radius covers the whole cell. Photos taken on one outing share a cell, which
is what keeps a trip to a handful of requests.

No I/O: the same functions decide what a Process run asks for and which stored
answer a prediction is read against, so the two cannot disagree.
"""

from __future__ import annotations

import math
from dataclasses import dataclass

CELL_DEGREES = 0.5
RADIUS_KM = 50

_ROWS = round(180 / CELL_DEGREES)
_COLUMNS = round(360 / CELL_DEGREES)


@dataclass(frozen=True, order=True)
class Cell:
    """One grid cell: ``row`` counts north from the south pole, ``column`` east from 180°W."""

    row: int
    column: int

    @property
    def key(self) -> str:
        """The cell's stored name. It carries the grid and the radius, so an
        answer fetched for another grid or radius is never read as this one."""
        return f"{CELL_DEGREES}d{RADIUS_KM}km:{self.row}:{self.column}"

    @property
    def latitude(self) -> float:
        """Latitude of the cell's center, the only latitude a request carries."""
        return -90 + (self.row + 0.5) * CELL_DEGREES

    @property
    def longitude(self) -> float:
        """Longitude of the cell's center, the only longitude a request carries."""
        return -180 + (self.column + 0.5) * CELL_DEGREES


def is_coordinate_pair(latitude: object, longitude: object) -> bool:
    """Whether the two values are a finite latitude and longitude on the globe."""
    for value, limit in ((latitude, 90), (longitude, 180)):
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            return False
        if not math.isfinite(value) or abs(value) > limit:
            return False
    return True


def cell_for(latitude: object, longitude: object) -> Cell | None:
    """The cell holding a position, or None when it is not a usable position.

    The north pole belongs to the northernmost row, and 180°E is the same
    meridian as 180°W, so it falls in the first column.
    """
    if not is_coordinate_pair(latitude, longitude):
        return None
    assert isinstance(latitude, (int, float)) and isinstance(longitude, (int, float))
    row = min(math.floor((latitude + 90) / CELL_DEGREES), _ROWS - 1)
    column = math.floor((longitude + 180) / CELL_DEGREES) % _COLUMNS
    return Cell(row, column)
