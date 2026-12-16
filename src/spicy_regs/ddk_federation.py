"""Run the DDK federation refresh against the registered public catalogs."""

import argparse
from importlib import import_module
from importlib.resources import files
import json
from pathlib import Path

from spicy_regs.ddk_bridge import Boto3BridgeStorageAdapter, FEDERATION_PREFIX, FEDERATION_URL


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--publish", action="store_true", help="Advance the federation after verification")
    args = parser.parse_args()

    parse_json = import_module("ddk.documents").parse_json
    refresh_federation = import_module("ddk.federation_refresh").refresh_federation

    profile = parse_json(files("ddk").joinpath("resources/deploy/spicygov/federation.json").read_bytes())
    if profile["id"] + "current.json" != FEDERATION_URL:
        raise ValueError("Unexpected federation destination")
    storage = Boto3BridgeStorageAdapter(bridge_prefix=FEDERATION_PREFIX) if args.publish else None
    receipt = refresh_federation(profile, args.output, storage=storage)
    print(json.dumps(receipt, sort_keys=True))


if __name__ == "__main__":
    main()
