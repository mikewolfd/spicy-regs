"""Prepare the Census input of ``geo_zip_cd119``: 2020 housing by tract, ZIP area and 119th district.

Reads three Census downloads, all public, and writes one Parquet file with the companion receipt that
``spicy_regs.pipelines.geo_crosswalks`` verifies. It downloads nothing itself:

- the 119th Congress block file (``cd119.zip``), whose national member gives each block's district;
- the block-to-ZIP-area file (``tab20_zcta520_tabblock20_natl.txt``, about 1 GB);
- each state's 2020 redistricting file (``<state>2020.pl.zip``), whose geographic header gives each
  block's population and housing units.
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any
import zipfile

import duckdb

from spicy_regs.transforms.build_geo_crosswalks import _sha256_file

OUTPUT = "census_tract_zcta_cd119_2020.parquet"
_CENSUS = "https://www2.census.gov/"
DISTRICTS_URL = _CENSUS + "programs-surveys/decennial/rdo/mapping-files/2025/119-congressional-district-befs/cd119.zip"
ZIP_AREAS_URL = _CENSUS + "geo/docs/maps-data/data/rel2020/zcta520/tab20_zcta520_tabblock20_natl.txt"
COUNTS_URL = _CENSUS + "programs-surveys/decennial/2020/data/01-Redistricting_File--PL_94-171/"
NATIONAL_MEMBER = "NationalCD119.txt"
#: Blocks in the 50 states, the District of Columbia and Puerto Rico.
EXPECTED_BLOCKS = 8_174_955
#: Fields of the redistricting files' geographic header, counted from 0; it has no header line.
_LEVEL, _BLOCK, _PEOPLE, _HOMES, _FIELDS = 2, 9, 90, 91, 97


def _extract(archive_path: Path, suffix: str, directory: Path) -> Path:
    with zipfile.ZipFile(archive_path) as archive:
        members = [name for name in archive.namelist() if name.endswith(suffix)]
        if len(members) != 1:
            raise ValueError(f"{archive_path.name} must hold exactly one {suffix} member, got {members}")
        return Path(archive.extract(members[0], directory))


def build(
    *,
    districts_zip: Path,
    zip_areas: Path,
    counts_dir: Path,
    output_dir: Path,
    expected_blocks: int = EXPECTED_BLOCKS,
) -> tuple[Path, dict[str, Any]]:
    """Write the parts file and its receipt, refusing any block without a district or 2020 counts."""
    output_dir = Path(output_dir)
    destination = output_dir / OUTPUT
    if destination.exists():
        raise ValueError(f"Use a fresh output directory: {destination.name} already exists")
    output_dir.mkdir(parents=True, exist_ok=True)
    count_files = sorted(Path(counts_dir).glob("*2020.pl.zip"))
    if not count_files:
        raise ValueError("No 2020 redistricting files (<state>2020.pl.zip) found")

    with TemporaryDirectory(dir=output_dir) as scratch, duckdb.connect() as con:
        con.execute("SET temp_directory = ?", [scratch])
        con.execute("SET preserve_insertion_order = false")
        national = _extract(Path(districts_zip), NATIONAL_MEMBER, Path(scratch))
        con.execute(
            """CREATE TABLE districts AS
               SELECT GEOID AS block, left(GEOID, 2) || CDFP AS district
               FROM read_csv(?, header = true, delim = ',', all_varchar = true)""",
            [str(national)],
        )
        con.execute("CREATE TABLE counts (block VARCHAR, population BIGINT, housing_units BIGINT)")
        for path in count_files:
            header = _extract(path, "geo2020.pl", Path(scratch))
            con.execute(
                f"""INSERT INTO counts
                    SELECT f[{_BLOCK + 1}], f[{_PEOPLE + 1}]::BIGINT, f[{_HOMES + 1}]::BIGINT
                    FROM (SELECT string_split(line, '|') AS f
                          FROM read_csv(?, header = false, delim = '\x01', quote = '', escape = '',
                                        encoding = 'latin-1', columns = {{'line': 'VARCHAR'}}))
                    WHERE len(f) = {_FIELDS} AND f[{_LEVEL + 1}] = '750'""",
                [str(header)],
            )
            header.unlink()
        con.execute(
            """CREATE TABLE zip_areas AS
               SELECT GEOID_TABBLOCK_20 AS block, GEOID_ZCTA5_20 AS zcta
               FROM read_csv(?, header = true, delim = '|', quote = '', all_varchar = true)
               WHERE coalesce(GEOID_ZCTA5_20, '') <> ''""",
            [str(zip_areas)],
        )

        def scalar(sql: str) -> int:
            row = con.execute(sql).fetchone()
            assert row is not None
            return row[0]

        for table in ("districts", "counts", "zip_areas"):
            if repeated := scalar(f"SELECT count(*) - count(DISTINCT block) FROM {table}"):
                raise ValueError(f"{repeated:,} blocks appear more than once in {table}")
        if bad := scalar("SELECT count(*) FROM districts WHERE NOT regexp_full_match(block, '[0-9]{15}')"):
            raise ValueError(f"{bad:,} blocks have no 15-digit code")
        blocks = scalar("SELECT count(*) FROM districts")
        if blocks != expected_blocks:
            raise ValueError(f"Expected {expected_blocks:,} blocks, got {blocks:,}")
        if missing := scalar("SELECT count(*) FROM districts ANTI JOIN counts USING (block)"):
            raise ValueError(f"{missing:,} blocks have no 2020 counts; is a state's file missing?")
        if missing := scalar("SELECT count(*) FROM counts ANTI JOIN districts USING (block)"):
            raise ValueError(f"{missing:,} blocks with 2020 counts have no 119th Congress district")
        con.execute(
            """CREATE TABLE parts AS
               SELECT 119::INTEGER AS congress, left(block, 11) AS tract_geoid, zcta AS zcta5,
                      district AS cd_geoid_119, sum(housing_units)::BIGINT AS housing_units,
                      sum(population)::BIGINT AS population, count(*)::BIGINT AS blocks
               FROM districts JOIN counts USING (block) LEFT JOIN zip_areas USING (block)
               GROUP BY ALL"""
        )
        con.execute(
            f"""COPY (SELECT * FROM parts ORDER BY tract_geoid, zcta5 NULLS LAST, cd_geoid_119)
                TO '{str(destination).replace("'", "''")}' (FORMAT PARQUET, COMPRESSION ZSTD)"""
        )
        totals = con.execute(
            "SELECT sum(blocks)::BIGINT, sum(housing_units)::BIGINT, sum(population)::BIGINT, count(*) FROM parts"
        ).fetchone()
        assert totals is not None

    receipt = {
        "artifact": OUTPUT,
        "parquet_sha256": _sha256_file(destination),
        "raw_sha256": {
            "cd119": _sha256_file(Path(districts_zip)),
            "zcta520_tabblock20": _sha256_file(Path(zip_areas)),
            **{path.name.removesuffix(".zip"): _sha256_file(path) for path in count_files},
        },
        "size_bytes": destination.stat().st_size,
        "row_count": totals[3],
        "col_count": 7,
        "source_urls": [DISTRICTS_URL, ZIP_AREAS_URL, COUNTS_URL],
        "totals": {"blocks": totals[0], "housing_units": totals[1], "population": totals[2]},
    }
    Path(f"{destination}.sha256.json").write_text(
        json.dumps(receipt, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )
    return destination, receipt


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--districts-zip", type=Path, required=True, help="cd119.zip")
    parser.add_argument("--zip-areas", type=Path, required=True, help="tab20_zcta520_tabblock20_natl.txt")
    parser.add_argument("--counts-dir", type=Path, required=True, help="Directory of <state>2020.pl.zip files")
    parser.add_argument(
        "--output-dir", type=Path, required=True, help="Where to write the Parquet file and its receipt"
    )
    args = parser.parse_args(argv)
    _, receipt = build(
        districts_zip=args.districts_zip,
        zip_areas=args.zip_areas,
        counts_dir=args.counts_dir,
        output_dir=args.output_dir,
    )
    print(json.dumps({key: receipt[key] for key in ("parquet_sha256", "row_count", "size_bytes", "totals")}, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
