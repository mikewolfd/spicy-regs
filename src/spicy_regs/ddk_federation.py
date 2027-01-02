"""Run the DDK federation refresh against the published federation profile."""

import argparse
from collections.abc import Sequence
from importlib import import_module
import json
from pathlib import Path
import sys

from spicy_regs.ddk_bridge import Boto3BridgeStorageAdapter, FEDERATION_PREFIX, FEDERATION_URL
from spicy_regs.table_joins import (
    NOT_IN_CATALOG,
    REISSUED_JOINS,
    REISSUED_LINK_IDS,
    REMOVED_JOINS,
    catalog_link_id,
    contract_link_id,
)

#: Cross-catalog derived linksets reviewed for removal after a peer catalog declared explicit relationships.
REVIEWED_DERIVED_JOINS = {
    "urn:ddk:federation:derived:ec40fe78944fe4e2": (
        "Replaced in eavs-clc Wave 4C (release 1ec2addd) by declared relationship "
        "urn:eavs-clc:relationship:irs-990-election-grants-2021-2025-to-spicygov-irs-eo-bmf-funder-ein "
        "(irs-990-election-grants-2021-2025.funder_ein -> spicygov:irs-eo-bmf.ein)."
    ),
    "urn:ddk:federation:derived:99003da5cf133172": (
        "Replaced in eavs-clc Wave 4C (release 1ec2addd) by declared relationship "
        "urn:eavs-clc:relationship:irs-990-funder-filings-summary-to-spicygov-irs-eo-bmf-funder-ein "
        "(irs-990-funder-filings-summary.funder_ein -> spicygov:irs-eo-bmf.ein)."
    ),
}


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--publish", action="store_true", help="Advance the federation after verification")
    parser.add_argument(
        "--allow-origin",
        action="append",
        default=None,
        help="Optional HTTPS origin allowlist entry (repeatable); defaults to the reviewed published profile",
    )
    parser.add_argument(
        "--prior-checks",
        type=Path,
        default=None,
        help="Optional prior checks.json path for reusing unchanged verified pinned federation links",
    )
    args = parser.parse_args(argv)

    refresh_published_federation = import_module("ddk.federation_refresh").refresh_published_federation
    storage = Boto3BridgeStorageAdapter(bridge_prefix=FEDERATION_PREFIX) if args.publish else None
    prior_checks = args.prior_checks if (args.prior_checks is not None and args.prior_checks.is_file()) else None

    def refresh(**options):
        extra = {"prior_checks": prior_checks, **options} if prior_checks is not None else options
        return refresh_published_federation(
            FEDERATION_URL, args.output, storage=storage, allowed_origins=args.allow_origin or None, **extra)

    try:
        receipt = refresh()
    except ValueError as refusal:
        # DDK refuses to drop a published link without review, and refuses a permission it has no use for. So allow
        # a reviewed removal only once DDK names it; any other link it names still refuses on the second attempt.
        reviewed = {
            *map(catalog_link_id, (*REMOVED_JOINS, *REISSUED_JOINS, *NOT_IN_CATALOG)),
            *map(contract_link_id, NOT_IN_CATALOG),
            *REISSUED_LINK_IDS,
            *REVIEWED_DERIVED_JOINS,
        }
        removed = {link for link in reviewed if repr(link) in str(refusal)}
        if not removed:
            raise
        print(f"Dropping reviewed links: {sorted(removed)}", file=sys.stderr)
        receipt = refresh(allow_removed_joins=removed)
    print(json.dumps(receipt, sort_keys=True))


if __name__ == "__main__":
    main()
