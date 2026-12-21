"""Run the DDK federation refresh against the published federation profile."""

import argparse
from collections.abc import Sequence
from importlib import import_module
from importlib.resources import files
import json
from pathlib import Path

from spicy_regs.ddk_bridge import Boto3BridgeStorageAdapter, FEDERATION_PREFIX, FEDERATION_URL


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
    args = parser.parse_args(argv)

    parse_json = import_module("ddk.documents").parse_json
    refresh_published_federation = import_module("ddk.federation_refresh").refresh_published_federation

    # Legacy fallback only for pre-0.3.3 live releases lacking pinned objects/<sha256>/profile.json.
    # Once the live federation pins profile.json, DDK reads the reviewed published profile directly.
    fallback_profile = parse_json(files("ddk").joinpath("resources/deploy/spicygov/federation.json").read_bytes())
    if fallback_profile["id"] + "current.json" != FEDERATION_URL:
        raise ValueError("Unexpected federation destination")
    storage = Boto3BridgeStorageAdapter(bridge_prefix=FEDERATION_PREFIX) if args.publish else None
    receipt = refresh_published_federation(
        FEDERATION_URL,
        args.output,
        storage=storage,
        allowed_origins=args.allow_origin or None,
        fallback_profile=fallback_profile,
    )
    print(json.dumps(receipt, sort_keys=True))


if __name__ == "__main__":
    main()
