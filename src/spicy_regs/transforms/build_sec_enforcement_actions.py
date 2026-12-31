"""Enforcement releases that the SEC lists on its site: administrative proceedings, court cases and trading suspensions."""

from __future__ import annotations

import hashlib
import json
import re
from collections import Counter
from collections.abc import Iterator
from datetime import date, datetime
from pathlib import Path
from urllib.parse import urljoin
from zipfile import ZipFile

import lxml.html
import pyarrow as pa

from spicy_regs.parquet_layout import BufferedParquetWriter, table_layout

TABLE = "sec_enforcement_actions"
LIST_ROOT = "https://www.sec.gov/enforcement-litigation/"
#: The SEC's list pages, and the kind of action each one holds.
LISTS = {
    "administrative-proceedings": "administrative_proceeding",
    "litigation-releases": "litigation_release",
    "trading-suspensions": "trading_suspension",
}
SCHEMA = pa.schema(
    [
        ("kind", pa.string()),
        ("release_number", pa.string()),
        ("all_release_numbers", pa.string()),
        ("file_number", pa.string()),
        ("release_date", pa.string()),
        ("respondents", pa.string()),
        ("release_url", pa.string()),
        ("related_documents_json", pa.string()),
        ("source_sha256", pa.string()),
        ("source_url", pa.string()),
        ("observed_at", pa.string()),
    ]
)
SCHEMAS = {TABLE: SCHEMA}

_PAGE = re.compile(r"([a-z-]+)-(\d+)\.html")
_TOTAL = re.compile(r"\d[\d,]*\s+to\s+\d[\d,]*\s+of\s+(\d[\d,]*)\s+items")
_MARKERS = {"release no": "release", "file number": "file", "see also": "related"}
_DATE = re.compile(r"([A-Za-z]{3})[a-z]*\.?\s+(\d{1,2}),\s+(\d{4})")


def _clean(text: str) -> str:
    return " ".join(text.split())


def _iso_date(text: str) -> str:
    match = _DATE.fullmatch(_clean(text))
    if not match:
        raise ValueError(f"SEC list has an unreadable date: {text!r}")
    return datetime.strptime(" ".join(match.groups()), "%b %d %Y").date().isoformat()


def _parts(cell) -> dict[str, str]:
    """The cell's text under each of the SEC's labels. What stands before the first label is the respondents."""
    found: dict[str, list[str]] = {"respondents": []}
    current = "respondents"
    for text in cell.itertext():
        marker = _MARKERS.get(_clean(text).rstrip(".:").lower())
        if marker:
            current = marker
            found.setdefault(marker, [])
        elif _clean(text):
            found[current].append(text)
    return {name: _clean(" ".join(texts)) for name, texts in found.items()}


def read_page(body: bytes, page_url: str) -> tuple[int, list[dict]]:
    """The number of items the SEC says the whole list has, and this page's rows."""
    tree = lxml.html.fromstring(body.decode("utf-8"))
    total = _TOTAL.search(_clean(tree.text_content()))
    if not total:
        raise ValueError(f"{page_url} does not say how many items the list has")
    rows = []
    for line in tree.xpath("//table//tbody/tr"):
        cells = line.xpath("./td")
        if len(cells) < 2:
            raise ValueError(f"{page_url} has a row without a date or respondents")
        links = [
            (_clean(a.text_content()), urljoin(page_url, a.get("href").strip())) for a in cells[1].xpath(".//a[@href]")
        ]
        parts = _parts(cells[1])
        numbers = [number for number in re.split(r"[;,\s]+", parts.get("release", "")) if number]
        if not parts["respondents"] or not links:
            raise ValueError(f"{page_url} has a row without respondents or a link: {_clean(cells[1].text_content())!r}")
        # Every release has a number, so a missing one means that the SEC changed its label.
        if not numbers:
            raise ValueError(f"{page_url} has a row without a release number: {_clean(cells[1].text_content())!r}")
        rows.append(
            {
                "release_number": numbers[0],
                "all_release_numbers": "; ".join(numbers),
                "file_number": parts.get("file") or None,
                "release_date": _iso_date(cells[0].text_content()),
                "respondents": parts["respondents"],
                "release_url": links[0][1],
                "related_documents_json": json.dumps(
                    [{"label": label, "url": url} for label, url in links[1:]], ensure_ascii=False
                )
                if links[1:]
                else None,
            }
        )
    return int(total[1].replace(",", "")), rows


def _pages(archive: ZipFile) -> Iterator[tuple[str, int, bytes]]:
    names = [match for name in archive.namelist() if (match := _PAGE.fullmatch(name))]
    for match in sorted(names, key=lambda m: (m[1], int(m[2]))):
        yield match[1], int(match[2]), archive.read(match[0])


def read_lists(pages_zip: Path, *, observed_at: str) -> list[dict]:
    """Every row of the downloaded pages. A list that is short, or that moved while it was read, stops the build."""
    rows: list[dict] = []
    totals: dict[str, set[int]] = {name: set() for name in LISTS}
    with ZipFile(pages_zip) as archive:
        for name, number, body in _pages(archive):
            if name not in LISTS:
                raise ValueError(f"Unknown SEC list {name}")
            url = f"{LIST_ROOT}{name}?page={number}"
            total, found = read_page(body, url)
            totals[name].add(total)
            origin = {"source_sha256": hashlib.sha256(body).hexdigest(), "source_url": url, "observed_at": observed_at}
            rows += [{"kind": LISTS[name], **row, **origin} for row in found]
    counts = Counter(row["kind"] for row in rows)
    # Validate publisher totals against the pages before collapsing exact
    # litigation repeats. Different dates, links or related documents matter.
    unique = []
    seen = set()
    for row in rows:
        if row["kind"] == "litigation_release":
            key = tuple(v for k, v in row.items() if k not in {"source_url", "source_sha256", "observed_at"})
            if key in seen:
                continue
            seen.add(key)
        unique.append(row)
    retained = Counter(row["kind"] for row in unique)
    distinct = Counter(kind for kind, _ in {(row["kind"], row["release_url"]) for row in unique})
    for name, kind in LISTS.items():
        if not counts[kind]:
            raise ValueError(f"SEC list {name} is empty")
        if totals[name] != {counts[kind]} or distinct[kind] != retained[kind]:
            raise ValueError(
                f"SEC list {name}: read {counts[kind]} rows, {distinct[kind]} different; the SEC says {sorted(totals[name])}"
            )
    newest = max(row["release_date"] for row in rows)
    if newest > date.fromisoformat(observed_at[:10]).isoformat():
        raise ValueError(f"SEC list has a release dated {newest}, after it was read")
    return unique


def build_table(pages_zip: Path, output_dir: Path, *, observed_at: str) -> tuple[Path, dict[str, int]]:
    """Write every listed release, one row each, with the names as the SEC lists them."""
    rows = read_lists(pages_zip, observed_at=observed_at)
    rows.sort(key=lambda row: (row["kind"], row["release_url"]))
    rows.sort(key=lambda row: row["release_date"], reverse=True)
    output_dir.mkdir(parents=True, exist_ok=False)
    destination = output_dir / f"{TABLE}.parquet"
    with BufferedParquetWriter(destination, SCHEMA, compression="zstd", layout=table_layout(TABLE)) as writer:
        writer.write_table(pa.Table.from_pylist(rows, schema=SCHEMA))
    return destination, dict(sorted(Counter(row["kind"] for row in rows).items()))
