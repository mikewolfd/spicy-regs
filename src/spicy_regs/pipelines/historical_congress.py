"""Build a local Senate treaty snapshot or plan Congressional Record downloads without publishing."""

from __future__ import annotations

import argparse
import json
from datetime import date
from pathlib import Path

import httpx
from spicy_docs.reading.paged_json import DEFAULT_MAX_PAGES
from spicy_docs.sources.congress.listing import MAX_LIMIT

from spicy_regs.transforms.build_congress_treaties import build_congress_treaties
from spicy_regs.transforms.build_crec_sitemap_plan import build_crec_sitemap_plan


def main(argv: list[str] | None = None, *, transport: httpx.BaseTransport | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    treaties = commands.add_parser("treaties", help="Read Congress.gov using CONGRESS_API_KEY")
    treaties.add_argument("--congress", type=int, help="Congress received. Omit for all Congresses.")
    treaties.add_argument("--limit", type=int, default=MAX_LIMIT, help="Rows per page")
    treaties.add_argument("--max-pages", type=int, default=DEFAULT_MAX_PAGES, help="Pages per list or action history")
    record = commands.add_parser("record-plan", help="Read only GovInfo sitemaps and package metadata")
    record.add_argument("--collection", choices=("CREC", "CRECB"), default="CREC", help="Use full years for CRECB")
    record.add_argument("--first", type=date.fromisoformat, required=True, help="Inclusive start date (YYYY-MM-DD)")
    record.add_argument("--last", type=date.fromisoformat, required=True, help="Inclusive end date (YYYY-MM-DD)")
    record.add_argument("--max-requests", type=int, required=True, help="Total index, annual map and issue requests")
    for command in (treaties, record):
        command.add_argument("--output-dir", type=Path, required=True)

    args = parser.parse_args(argv)
    if args.command == "treaties":
        paths = build_congress_treaties(
            args.output_dir, congress=args.congress, limit=args.limit, max_pages=args.max_pages, transport=transport
        )
    else:
        paths = build_crec_sitemap_plan(
            args.output_dir,
            collection=args.collection,
            first=args.first,
            last=args.last,
            max_requests=args.max_requests,
            transport=transport,
        )
    print(json.dumps({"files": [path.name for path in paths]}))


if __name__ == "__main__":
    main()
