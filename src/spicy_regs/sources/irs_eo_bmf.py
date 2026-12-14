"""Read the IRS Exempt Organizations Business Master File (EO BMF) directory page and its regional CSV extracts.

The IRS publishes the roster of recognized tax-exempt organizations as four regional files that together cover
every record once. The directory page states the posting date and the record count of the snapshot. This reader
names the complete expected region list, refuses a page that states a different one, and yields each regional
row with its line number. It does not acquire, select or publish.
"""

from __future__ import annotations

import csv
import html
import io
import re
from collections.abc import Iterator
from datetime import datetime
from typing import IO
from urllib.parse import urljoin, urlsplit

DIRECTORY_URL = "https://www.irs.gov/charities-non-profits/exempt-organizations-business-master-file-extract-eo-bmf"
FILE_ROOT = "https://www.irs.gov/pub/irs-soi/"
MAX_DIRECTORY_BYTES = 4 * 1024 * 1024
MAX_REGION_BYTES = 1024 * 1024 * 1024

_STATES = {
    name: abbr
    for pair in (
        "Alabama=AL,Alaska=AK,Arizona=AZ,Arkansas=AR,California=CA,Colorado=CO,Connecticut=CT,Delaware=DE,"
        "District of Columbia=DC,Florida=FL,Georgia=GA,Hawaii=HI,Idaho=ID,Illinois=IL,Indiana=IN,Iowa=IA,Kansas=KS,"
        "Kentucky=KY,Louisiana=LA,Maine=ME,Maryland=MD,Massachusetts=MA,Michigan=MI,Minnesota=MN,Mississippi=MS,"
        "Missouri=MO,Montana=MT,Nebraska=NE,Nevada=NV,New Hampshire=NH,New Jersey=NJ,New Mexico=NM,New York=NY,"
        "North Carolina=NC,North Dakota=ND,Ohio=OH,Oklahoma=OK,Oregon=OR,Pennsylvania=PA,Rhode Island=RI,"
        "South Carolina=SC,South Dakota=SD,Tennessee=TN,Texas=TX,Utah=UT,Vermont=VT,Virginia=VA,Washington=WA,"
        "West Virginia=WV,Wisconsin=WI,Wyoming=WY"
    ).split(",")
    for name, abbr in [pair.split("=")]
}
#: The complete expected region list: file stem to the states the IRS says it includes. ``None`` is the
#: residual file ("International and all others"), which holds every record outside the three stated lists.
REGIONS: dict[str, tuple[str, ...] | None] = {
    "eo1": tuple("CT MA ME NH NJ NY RI VT".split()),
    "eo2": tuple("DC DE IA IL IN KY MD MI MN NC ND NE OH PA SC SD VA WI WV".split()),
    "eo3": tuple("AK AL AR AZ CA CO FL GA HI ID KS LA MO MS MT NM NV OK OR TN TX UT WA WY".split()),
    "eo4": None,
}
#: The header every regional file must carry, in order. A changed layout refuses instead of shifting columns.
HEADER = tuple(
    (
        "EIN NAME ICO STREET CITY STATE ZIP GROUP SUBSECTION AFFILIATION CLASSIFICATION RULING DEDUCTIBILITY "
        "FOUNDATION ACTIVITY ORGANIZATION STATUS TAX_PERIOD ASSET_CD INCOME_CD FILING_REQ_CD PF_FILING_REQ_CD "
        "ACCT_PD ASSET_AMT INCOME_AMT REVENUE_AMT NTEE_CD SORT_NAME"
    ).split()
)

_REGION_LINK = re.compile(r'href="([^"]*?/(eo\d+)\.csv)"', re.IGNORECASE)
_REGION_TEXT = re.compile(r"Region\s+(\d+)\s*:\s*(.*?)\(CSV\)\s*:\s*Includes\s+([^.]*?)(?=\.|Region\s+\d+\s*:|$)")
_POSTING = re.compile(r"data posting date:\s*(\d{1,2}/\d{1,2}/\d{4})", re.IGNORECASE)
_COUNT = re.compile(r"Record Count:\s*([\d,]+)", re.IGNORECASE)


class RosterError(ValueError):
    """The directory page or a regional file does not match the reviewed EO BMF shape."""


class EmptyRegion(RosterError):
    """A regional file has no bytes (cannot supply even the header)."""


def official_url(url: str) -> str:
    """Admit only the directory page and the expected regional files on www.irs.gov."""
    if url == DIRECTORY_URL or url in {region_url(name) for name in REGIONS}:
        return url
    raise RosterError(f"Not an official EO BMF regional locator: {urlsplit(url).path}")


def region_url(name: str) -> str:
    return f"{FILE_ROOT}{name}.csv"


def read_directory(body: bytes) -> dict:
    """Return the page's declared posting date, record count and region list, refusing any other region set.

    The stated states of each region must equal ``REGIONS``; a regrouping, a fifth regional file or a missing
    link is a different inventory and needs review before any row is read.
    """
    page = body.decode("utf-8", "replace")
    links = {stem.lower(): urljoin(DIRECTORY_URL, href) for href, stem in _REGION_LINK.findall(page)}
    if set(links) != set(REGIONS):
        raise RosterError(f"EO BMF page lists regional files {sorted(links)}; expected {sorted(REGIONS)}")
    for name, url in links.items():
        if url != region_url(name):
            raise RosterError(f"EO BMF page links {name} outside the official file root")
    text = re.sub(
        r"\s+", " ", html.unescape(re.sub(r"<[^>]+>", " ", re.sub(r"(?s)<(script|style).*?</\1>", " ", page)))
    )
    posting, count = _POSTING.search(text), _COUNT.search(text)
    if posting is None or count is None:
        raise RosterError("EO BMF page states no posting date or record count")
    start = text.find("CSV files by region")
    stated = {
        f"eo{number}": (label.strip(), includes) for number, label, includes in _REGION_TEXT.findall(text[start:])
    }
    if set(stated) != set(REGIONS):
        raise RosterError(f"EO BMF page describes regions {sorted(stated)}; expected {sorted(REGIONS)}")
    regions = {}
    for name, expected in REGIONS.items():
        label, includes = stated[name]
        stated_names = [part.strip() for part in includes.split(",")]
        if expected is None:
            if stated_names != ["International and all others"]:
                raise RosterError(f"EO BMF page no longer describes {name} as the international and residual file")
        elif (
            any(part not in _STATES for part in stated_names)
            or tuple(sorted(_STATES[part] for part in stated_names)) != expected
        ):
            raise RosterError(f"EO BMF page states {name} as {stated_names}; expected {expected}")
        regions[name] = {"url": links[name], "label": label, "states": None if expected is None else list(expected)}
    return {
        "posting_date": datetime.strptime(posting.group(1), "%m/%d/%Y").date().isoformat(),
        "record_count": int(count.group(1).replace(",", "")),
        "regions": regions,
    }


def read_region(stream: IO[bytes]) -> Iterator[tuple[int, dict[str, str]]]:
    """Yield ``(line_number, fields)`` for each record of one regional file; the header is line 1.

    The literal values are returned unchanged, empty strings included. A different header or a record with
    another field count refuses: the columns are positional, so a shifted row would carry wrong values.
    """
    rows = csv.reader(io.TextIOWrapper(stream, encoding="utf-8", newline=""))
    header = next(rows, None)
    if header is None:
        raise EmptyRegion("EO BMF regional file is empty")
    if tuple(header) != HEADER:
        raise RosterError("EO BMF regional file header differs from the reviewed layout")
    for record in rows:
        if len(record) != len(HEADER):
            raise RosterError(f"EO BMF line {rows.line_num} has {len(record)} fields; expected {len(HEADER)}")
        yield rows.line_num, dict(zip(HEADER, record))
