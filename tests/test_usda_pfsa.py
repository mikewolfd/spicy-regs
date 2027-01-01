"""Real GDAL overlays, including negative controls for holes and edge touches."""

import json
from pathlib import Path
import shutil

import pytest

from spicy_docs.sources.usda_rd_infrastructure import iter_rd_reconnect_pfsa, iter_rus_service_areas
from spicy_regs.transforms.usda_pfsa import build_overlaps

pytestmark = pytest.mark.skipif(not shutil.which("ogr2ogr"), reason="The optional GDAL overlay tool requires ogr2ogr")


def ring(w, s, e, n):
    return [[w, s], [e, s], [e, n], [w, n], [w, s]]


def feature(properties, *rings):
    return {"type": "Feature", "properties": properties, "geometry": {"type": "Polygon", "coordinates": rings}}


def save(path: Path, *features):
    path.write_text(json.dumps({"type": "FeatureCollection", "features": features}))
    return path


def test_pfsa_uses_polygon_interior_and_preserves_previous_output_on_wrong_count(tmp_path):
    props = {"PROGRAM": "ReConnect", "APPSTATUS": "Approved", "PRIMARYID": "300", "OBJECTID": 42}
    outer = ring(-86, 34, -83, 35)
    hole = ring(-85.5, 34.2, -85, 34.9)[::-1]
    service = save(
        tmp_path / "service.geojson",
        feature(props, outer, hole),
        feature(props | {"OBJECTID": 43, "APPSTATUS": "Submitted"}, outer),
    )
    tracts = save(
        tmp_path / "tracts.geojson",
        feature({"GEOID": "01001000100"}, ring(-85.4, 34.3, -85.1, 34.8)),  # inside the hole
        feature({"GEOID": "01003000100"}, ring(-84, 34, -83, 35)),
        feature({"GEOID": "01005000100"}, ring(-83, 34, -82, 35)),  # shared edge
    )
    output = tmp_path / "out.csv"
    assert (
        build_overlaps(
            kind="reconnect",
            service=service,
            boundaries=tracts,
            vintage=2020,
            service_count=2,
            boundary_count=3,
            output=output,
        )
        == 1
    )
    (row,) = iter_rd_reconnect_pfsa(output)
    assert row["county_fips"] == "01003"
    assert row["pfsa_id"] == "42"
    assert row["project_id"] == "300"
    assert row["overlap_area_m2"] == pytest.approx(10_187_811_966.6, rel=1e-5)
    previous = output.read_bytes()
    with pytest.raises(ValueError, match="incomplete"):
        build_overlaps(
            kind="reconnect",
            service=service,
            boundaries=tracts,
            vintage=2020,
            service_count=3,
            boundary_count=3,
            output=output,
        )
    assert output.read_bytes() == previous


def test_utility_territory_can_cross_counties(tmp_path):
    properties = {"FID": 3, "RUS_Borrow": "AL0002", "ID": "221", "state": "KY", "hq": "21001"}
    service = save(tmp_path / "service.geojson", feature(properties, ring(-86, 34, -83, 35)))
    counties = save(
        tmp_path / "counties.geojson",
        feature({"GEOID": "01001"}, ring(-87, 34, -85, 35)),
        feature({"GEOID": "01003"}, ring(-85, 34, -82, 35)),
    )
    output = tmp_path / "out.csv"
    assert (
        build_overlaps(
            kind="electric",
            service=service,
            boundaries=counties,
            vintage=2020,
            service_count=1,
            boundary_count=2,
            output=output,
        )
        == 2
    )
    assert {row["county_fips"] for row in iter_rus_service_areas(output)} == {"01001", "01003"}
