"""Intersect retained USDA service polygons with Census tract or county boundaries.

Run before the infrastructure build. Requires GDAL's ogr2ogr with SQLite,
SpatiaLite and GEOS support. Inputs are local GeoJSON exports. The independent
feature counts come from the publisher queries with the same selection.
"""

from __future__ import annotations

import argparse
import csv
import io
import os
from pathlib import Path
import subprocess
import tempfile


def _ogr(*args: str | Path, output: Path | None = None) -> bytes:
    env = {**os.environ, "PROJ_NETWORK": "OFF", "OGR_SQLITE_LOAD_EXTENSIONS": ""}
    with output.open("wb") if output else io.BytesIO() as stream:
        result = subprocess.run(
            ["ogr2ogr", *args],
            env=env,
            stdin=subprocess.DEVNULL,
            stdout=stream if output else subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
    if result.returncode or b"ERROR " in result.stderr:
        # GDAL diagnostics can include raw feature values and source paths.
        raise ValueError("GDAL could not process the selected service and boundary files")
    return result.stdout or b""


def _import_layer(db: Path, path: Path, name: str, fields: str, expected: int, key: str) -> None:
    # Global cylindrical equal area includes Alaska and Hawaii. The source
    # polygons must already be split where they cross the antimeridian.
    _ogr(
        "-f",
        "GPKG",
        *(["-update"] if db.exists() else []),
        "-if",
        "GeoJSON",
        "-select",
        fields,
        "-nln",
        name,
        "-lco",
        "GEOMETRY_NAME=geom",
        "-lco",
        "SPATIAL_INDEX=YES",
        "-t_srs",
        "EPSG:6933",
        db,
        path,
    )
    sql = f"""
        SELECT COUNT(*) AS n, COUNT(DISTINCT {key}) AS ids,
               SUM(CASE WHEN ST_GeometryType(geom) IN ('POLYGON','MULTIPOLYGON')
                   AND ST_IsValid(geom) = 1 AND ST_IsEmpty(geom) = 0
                   THEN 0 ELSE 1 END) AS bad
        FROM {name}
    """
    data = _ogr("-f", "CSV", "/vsistdout/", db, "-dialect", "SQLite", "-sql", sql)
    counts = list(csv.DictReader(io.StringIO(data.decode())))
    if expected <= 0 or counts != [{"n": str(expected), "ids": str(expected), "bad": "0"}]:
        raise ValueError(f"Invalid, duplicate or incomplete {name} polygons")


# Use the GeoPackage R-tree to restrict exact intersections to candidate
# bounding boxes. Adjacent tracts often touch along a shared line or corner.
_OVERLAY = """
    SELECT {columns}, {vintage} AS geo_vintage
    FROM service AS s
    JOIN rtree_boundaries_geom AS boxes
      ON boxes.minx <= ST_MaxX(s.geom) AND boxes.maxx >= ST_MinX(s.geom)
     AND boxes.miny <= ST_MaxY(s.geom) AND boxes.maxy >= ST_MinY(s.geom)
    JOIN boundaries AS b ON b.fid = boxes.id
    WHERE {condition} AND ST_Intersects(s.geom, b.geom)
      AND ST_Area(ST_Intersection(s.geom, b.geom)) > 0
    ORDER BY 1, 2, 3
"""


def build_overlaps(
    *,
    kind: str,
    service: Path,
    boundaries: Path,
    vintage: int,
    service_count: int,
    boundary_count: int,
    output: Path,
) -> int:
    """Validate geometry, intersect and re-read a same-volume staged CSV."""
    from spicy_docs.sources.usda_rd_infrastructure import iter_rd_reconnect_pfsa, iter_rus_service_areas

    if type(vintage) is not int or not 1900 <= vintage <= 2099:
        raise ValueError("Invalid Census vintage")
    paths = [service.resolve(strict=True), boundaries.resolve(strict=True)]
    if output.resolve() in paths or paths[0] == paths[1] or not all(p.is_file() for p in paths):
        raise ValueError("Use distinct local input files and a separate output")
    if kind == "reconnect":
        fields = "OBJECTID,PRIMARYID,PROGRAM,APPSTATUS"
        key = "OBJECTID"
        reader = iter_rd_reconnect_pfsa
        columns = """
            s.OBJECTID AS pfsa_id, b.GEOID AS tract_geoid, s.PRIMARYID AS project_id,
            s.PROGRAM AS program, s.APPSTATUS AS status,
            ST_Area(ST_Intersection(s.geom, b.geom)) AS overlap_area_m2
        """
        condition = "s.PROGRAM IN ('ReConnect','ReConnect Program') AND s.APPSTATUS = 'Approved'"
    elif kind == "electric":
        fields = "FID,RUS_Borrow,ID"
        key = "FID"
        reader = iter_rus_service_areas
        columns = "DISTINCT s.RUS_Borrow AS borrower_id, s.ID AS eia_utility_id, b.GEOID AS county_fips"
        condition = "s.RUS_Borrow IS NOT NULL AND TRIM(s.RUS_Borrow) <> ''"
    else:
        raise ValueError("Unknown service layer")
    with tempfile.TemporaryDirectory(dir=output.parent) as tmp:
        directory = Path(tmp)
        db = directory / "areas.gpkg"
        staged = directory / "overlaps.csv"
        _import_layer(db, paths[0], "service", fields, service_count, key)
        _import_layer(db, paths[1], "boundaries", "GEOID", boundary_count, "GEOID")
        sql = _OVERLAY.format(columns=columns, condition=condition, vintage=vintage)
        _ogr("-f", "CSV", "/vsistdout/", db, "-dialect", "SQLite", "-sql", sql, output=staged)
        count = sum(1 for _ in reader(staged))
        if not count:
            raise ValueError("No positive-area USDA intersections")
        staged.replace(output)
    return count


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--kind", choices=("reconnect", "electric"), required=True)
    parser.add_argument("--service", type=Path, required=True)
    parser.add_argument("--boundaries", type=Path, required=True)
    parser.add_argument("--service-count", type=int, required=True)
    parser.add_argument("--boundary-count", type=int, required=True)
    parser.add_argument("--vintage", type=int, required=True)
    parser.add_argument("--output", type=Path, required=True)
    print(build_overlaps(**vars(parser.parse_args())))


if __name__ == "__main__":
    main()
