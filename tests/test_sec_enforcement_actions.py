"""The SEC's enforcement lists are read whole, with names, numbers and links as the SEC gives them."""

from __future__ import annotations

import json
from datetime import date
from pathlib import Path
from zipfile import ZipFile

import duckdb
import pyarrow.parquet as pq
import pytest

from spicy_regs.pipelines.sec_enforcement_actions import build

STAMP = "2026-12-27T12:00:00+00:00"


def page(total: int, *rows: str) -> str:
    body = "".join(
        f"<tr><td><time>{day}</time></td><td>{cell}</td></tr>" for day, cell in (r.split("|", 1) for r in rows)
    )
    return f"<html><body><p>1 to {len(rows)} of {total:,} items</p><table><thead><tr><th>Date</th></tr></thead><tbody>{body}</tbody></table></body></html>"


def release(href: str, name: str, number: str, *, file: str = "", also: str = "") -> str:
    parts = [f'<div><a href="{href}">{name}</a></div>', f"<div><span>Release No.</span> <span>{number}</span></div>"]
    if file:
        parts.append(f"<div><span>File Number:</span> <span>{file}</span></div>")
    if also:
        parts.append(f"<div><span>See Also:</span> {also}</div>")
    return "".join(parts)


def pages(folder: Path, **changes: str) -> Path:
    names = {
        "administrative-proceedings-0": page(
            2,
            "Sept. 19, 1995|"
            + release("/files/a.txt", "Doe &amp; Co. and  Jane Doe", "34-36247;3-8818", file="3-8818"),
        ),
        "administrative-proceedings-1": page(2, "Dec. 22, 2026|" + release("/files/b.pdf", "Acme, LLC", "34-1, IA-2")),
        "litigation-releases-0": page(
            1, "May 3, 2026|" + release("/lr-1", "Jane Doe", "LR-1", also='<a href="/c.pdf">SEC Complaint</a>')
        ),
        "trading-suspensions-0": page(1, "March 29, 1996|" + release("/files/s.txt", "Old Corp.", "34-3")),
    }
    path = folder / "pages.zip"
    with ZipFile(path, "w") as archive:
        for name, body in {**names, **{k.replace("_", "-"): v for k, v in changes.items()}}.items():
            archive.writestr(f"{name}.html", body)
    return path


def test_build_keeps_names_numbers_and_links(tmp_path):
    artifact, _, counts = build(pages(tmp_path), tmp_path / "out", observed_at=STAMP, archive_root=tmp_path / "raw")
    rows = pq.read_table(tmp_path / "out/generation/sec_enforcement_actions.parquet").to_pylist()
    assert artifact.pin.artifact_digest
    assert counts == {"administrative_proceeding": 2, "litigation_release": 1, "trading_suspension": 1}
    assert [row["release_date"] for row in rows] == ["2026-12-22", "2026-05-03", "1996-03-29", "1995-09-19"]
    with duckdb.connect() as con:
        values = con.execute(
            "SELECT typeof(release_date), CAST(release_date AS DATE) FROM read_parquet(?) ORDER BY 2 DESC",
            [str(tmp_path / "out/generation/sec_enforcement_actions.parquet")],
        ).fetchall()
    assert values == [("VARCHAR", date.fromisoformat(row["release_date"])) for row in rows]
    acme, case, suspension, old = rows
    assert (acme["release_number"], acme["all_release_numbers"], acme["file_number"]) == ("34-1", "34-1; IA-2", None)
    assert json.loads(case["related_documents_json"]) == [
        {"label": "SEC Complaint", "url": "https://www.sec.gov/c.pdf"}
    ]
    assert suspension["kind"] == "trading_suspension" and suspension["related_documents_json"] is None
    assert (old["respondents"], old["file_number"]) == ("Doe & Co. and Jane Doe", "3-8818")
    assert old["release_url"] == "https://www.sec.gov/files/a.txt"


@pytest.mark.parametrize(
    ("changes", "message"),
    [
        ({"trading_suspensions_0": page(2, "March 29, 1996|" + release("/s", "Old Corp.", "34-3"))}, "the SEC says"),
        (
            {"administrative_proceedings_1": page(2, "Dec. 22, 2026|" + release("/files/a.txt", "A", "1"))},
            "1 different",
        ),
        ({"litigation_releases_0": page(1, "Someday|" + release("/x", "A", "1"))}, "unreadable date"),
        ({"litigation_releases_0": page(1, "Dec. 30, 2026|" + release("/x", "A", "1"))}, "after it was read"),
        ({"trading_suspensions_0": page(0).replace("1 to", "0 to")}, "trading-suspensions is empty"),
        (
            {"litigation_releases_0": page(1, "May 3, 2026|" + release("/x", "A", "1").replace("No.", "Id:"))},
            "without a release number",
        ),
    ],
)
def test_a_short_shifted_or_changed_list_stops_the_build(tmp_path, changes, message):
    with pytest.raises(ValueError, match=message):
        build(pages(tmp_path, **changes), tmp_path / "out", observed_at=STAMP, archive_root=tmp_path / "raw")


def test_only_exact_litigation_repeats_collapse_after_publisher_counts_match(tmp_path):
    first = "May 3, 2026|" + release("/lr-1", "Fixture", "LR-1")
    other = "May 4, 2026|" + release("/lr-1-update", "Fixture", "LR-1")
    source = pages(tmp_path, litigation_releases_0=page(3, first), litigation_releases_1=page(3, first, other))
    _, _, counts = build(source, tmp_path / "out", observed_at=STAMP, archive_root=tmp_path / "raw")
    assert counts["litigation_release"] == 2
    rows = pq.read_table(tmp_path / "out/generation/sec_enforcement_actions.parquet").to_pylist()
    assert [r["release_date"] for r in rows if r["release_number"] == "LR-1"] == ["2026-05-04", "2026-05-03"]
