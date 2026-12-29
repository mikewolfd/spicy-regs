"""Plan keyless Congressional Record acquisition from GovInfo sitemaps and package MODS.

For each daily issue, pass the verified package MODS to record_speeches.read_record_issue
once. For each candidate, fetch only its advertised HTML and pass the bytes and
granule_id to RecordIssue.speeches. Candidates may contain material other than speeches.
"""

from __future__ import annotations

import hashlib
from collections.abc import Callable
from datetime import date
from pathlib import Path
from tempfile import TemporaryDirectory

import httpx
from spicy_docs.schemas.tables import json_column
from spicy_docs.sources.congress.record_speeches import PARSER_PIN
from spicy_docs.sources.govinfo.sitemaps import GovInfoSitemapReader, SitemapError, sitemap_index_url
from spicy_docs.transport.captured import CapturedBodyResponse


def build_crec_sitemap_plan(
    output_dir: Path,
    *,
    first: date,
    last: date,
    max_requests: int,
    collection: str = "CREC",
    retain: Callable[[CapturedBodyResponse], None] | None = None,
    transport: httpx.BaseTransport | None = None,
) -> tuple[Path, Path]:
    """Write an issue manifest and a streamed granule list for one inclusive selection.

    CRECB (bound volumes) requires whole years. The request limit covers the
    index, annual maps and one package MODS per selected issue. No body or
    granule metadata requests are made. An empty selection keeps its map digests.
    """
    if collection not in ("CREC", "CRECB"):
        raise SitemapError("Expected CREC or CRECB")
    output_dir.mkdir(parents=True, exist_ok=True)
    issues_path = output_dir / f"{collection.lower()}_issues.json"
    index_url = sitemap_index_url(collection)
    digests: dict[str, str] = {}

    def capture(response: CapturedBodyResponse) -> None:
        digests[response.requested_url] = response.sha256
        if retain is not None:
            retain(response)

    issues = []
    granules_digest = hashlib.sha256()
    with TemporaryDirectory(dir=output_dir) as scratch:
        staged = Path(scratch)
        with (
            GovInfoSitemapReader(max_requests=max_requests, retain=capture, transport=transport) as reader,
            (staged / "granules.jsonl").open("wb") as stream,
        ):
            packages = sorted(
                reader.packages(collection, first=first, last=last),
                key=lambda p: (p.sitemap.year, p.package_id),
            )
            for package in packages:
                count = candidates = 0
                for granule in reader.granules(package.package_id):
                    # Same-day issues can share a granule ID. Keep the package and MODS ordinal.
                    if collection == "CRECB":
                        speech_input = "bound_edition"
                    elif granule.html_url is None:
                        speech_input = "no_html"
                    else:
                        speech_input = "candidate"
                        candidates += 1
                    row = {
                        "package_id": package.package_id,
                        "granule_id": granule.granule_id,
                        "ordinal": granule.ordinal,
                        "package_mods_url": package.mods_url,
                        "package_mods_sha256": granule.mods_sha256,
                        "granule_mods_url": granule.mods_url,
                        "html_url": granule.html_url,
                        "pdf_url": granule.pdf_url,
                        "speech_input": speech_input,
                    }
                    line = (json_column(row) + "\n").encode()
                    stream.write(line)
                    granules_digest.update(line)
                    count += 1
                issues.append(
                    {
                        "package_id": package.package_id,
                        "issue_date": package.issue_date.isoformat() if package.issue_date else None,
                        "details_url": package.details_url,
                        "sitemap_year": package.sitemap.year,
                        "sitemap_url": package.sitemap.url,
                        "package_mods_url": package.mods_url,
                        "package_mods_sha256": digests.pop(package.mods_url),
                        "granule_count": count,
                        "speech_candidate_count": candidates,
                    }
                )

        # Switch the issue manifest last. Even a failed switch leaves the prior granule file usable.
        granules_path = output_dir / f"{collection.lower()}_granules-{granules_digest.hexdigest()}.jsonl"
        manifest = {
            "collection": collection,
            "first": first.isoformat(),
            "last": last.isoformat(),
            "index_url": index_url,
            "index_sha256": digests.pop(index_url),
            "annual_sitemaps": digests,
            "issues": issues,
            "granules_file": granules_path.name,
            "granules_sha256": "sha256:" + granules_digest.hexdigest(),
            "record_speeches_parser_pin": PARSER_PIN,
        }
        (staged / issues_path.name).write_text(json_column(manifest) + "\n", encoding="utf-8")
        (staged / "granules.jsonl").replace(granules_path)
        (staged / issues_path.name).replace(issues_path)
    return issues_path, granules_path
