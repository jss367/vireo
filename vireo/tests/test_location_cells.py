"""The half-degree grid a photo's location is rounded to before a request."""

import math

import pytest
from location_cells import CELL_DEGREES, RADIUS_KM, Cell, cell_for, is_coordinate_pair


def _km(lat1, lon1, lat2, lon2):
    """Great-circle distance on a 6371 km sphere."""
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dlon = math.radians(lon2 - lon1)
    a = math.sin((p2 - p1) / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dlon / 2) ** 2
    return 2 * 6371 * math.asin(math.sqrt(a))


def test_constants_are_the_documented_grid_and_radius():
    assert (CELL_DEGREES, RADIUS_KM) == (0.5, 50)


def test_a_position_is_rounded_to_its_cell_center():
    cell = cell_for(32.7157, -117.1611)
    assert (cell.latitude, cell.longitude) == (32.75, -117.25)
    # Photos of one outing share a cell, so they share a request.
    assert cell_for(32.51, -117.49) == cell_for(32.99, -117.01) == cell
    assert cell_for(33.0, -117.25) != cell and cell_for(32.75, -117.51) != cell


def test_the_request_never_carries_the_photo_position():
    lat, lon = 32.7157, -117.1611
    cell = cell_for(lat, lon)
    assert (cell.latitude, cell.longitude) != (lat, lon)
    assert str(lat) not in cell.key and str(lon) not in cell.key


@pytest.mark.parametrize("lat", [-90, -89.99, -45.3, 0, 0.25, 61.7, 89.99, 90])
@pytest.mark.parametrize("lon", [-180, -179.99, -0.01, 0, 12.34, 179.99, 180])
def test_the_radius_covers_every_point_of_the_cell(lat, lon):
    cell = cell_for(lat, lon)
    assert -90 < cell.latitude < 90 and -180 < cell.longitude < 180
    assert abs(cell.latitude - lat) <= CELL_DEGREES / 2
    assert _km(lat, lon, cell.latitude, cell.longitude) < 40 < RADIUS_KM


def test_poles_and_antimeridian():
    # The north pole belongs to the top row instead of a row past the grid.
    assert cell_for(90, 0).latitude == 89.75 and cell_for(-90, 0).latitude == -89.75
    # 180°E and 180°W are one meridian, so one cell.
    assert cell_for(10, 180) == cell_for(10, -180)
    assert cell_for(10, 179.99).longitude == 179.75 and cell_for(10, -180).longitude == -179.75


@pytest.mark.parametrize("position", [
    (None, 0), (0, None), ("32.7", "-117.1"), (float("nan"), 0), (0, float("inf")),
    (90.01, 0), (-91, 0), (0, 180.5), (0, -181), (True, False),
])
def test_an_unusable_position_has_no_cell(position):
    assert not is_coordinate_pair(*position)
    assert cell_for(*position) is None


def test_the_key_names_the_grid_and_the_cell():
    cell = cell_for(32.7157, -117.1611)
    assert cell == Cell(245, 125)
    assert cell.key == "0.5d50km:245:125"
    assert cell_for(0, 0).key != cell.key
