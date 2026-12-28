"""Build and publish the indexes behind the combined lists of the published DDK federation.

A federation's ``combinedViews`` list records of two catalogs together, such as FCC filings by proceeding. The DDK
site reads them from ``ddk-indexes/<view>/`` and stops offering a list when its index no longer matches the selected
catalogs and live files, so this runs after every federation refresh.
"""

import argparse
from collections.abc import Callable, Sequence
from hashlib import sha256
from importlib import import_module
import json
from pathlib import Path
import re
from tempfile import TemporaryDirectory
from typing import Any

from spicy_regs.ddk_bridge import (
    CACHE_CONTROL_IMMUTABLE,
    CACHE_CONTROL_POINTER,
    DEFAULT_PUBLIC_BASE_URL,
    FEDERATION_URL,
    _http_status_from_client_error,
)
from spicy_regs.sources import r2

# DDK is an optional dependency group, so the type check has no copy to resolve.
combined_view = import_module("ddk.combined_view").combined_view
federation_refresh = import_module("ddk.federation_refresh")
prepare_index = import_module("ddk.indexed_view").prepare_index
read_public = federation_refresh.read_public

INDEX_PREFIX = "ddk-indexes"
MAX_INDEX_BYTES = 1 << 30
#: The largest single source file. DDK's own default of 256 MiB suits a laptop.
MAX_SOURCE_BYTES = 2 << 30


def _public(name: str) -> str:
    return f"{DEFAULT_PUBLIC_BASE_URL}/{INDEX_PREFIX}/{name}"


def _published(name: str, fetch: Callable[..., bytes]) -> bytes | None:
    """The public bytes, or None when nothing is published there yet."""
    try:
        return fetch(_public(name), MAX_INDEX_BYTES)
    except OSError as exc:
        if getattr(exc, "code", None) == 404:
            return None
        raise


def _reuse(view: str, folder: Path, fetch: Callable[..., bytes]) -> bytes | None:
    """Put the published index in ``folder``, so an unchanged one is not built again. Returns its pointer."""
    pointer = _published(f"{view}/current.json", fetch)
    if pointer is None:
        return None
    digest = json.loads(pointer)["index"]["sha256"]
    if not re.fullmatch("[0-9a-f]{64}", digest):
        raise ValueError(f"Invalid published index for {view}")
    data = _published(f"{view}/{digest}.parquet", fetch)
    if data is not None and sha256(data).hexdigest() == digest:
        folder.mkdir(parents=True)
        (folder / f"{digest}.parquet").write_bytes(data)
        (folder / "current.json").write_bytes(pointer)
    return pointer


def publish_index(view: str, folder: Path, client: Any, bucket: str, fetch: Callable[..., bytes] = read_public) -> None:
    """Upload the index file, check its public copy, then select it. Refuses when another run selected one meanwhile."""
    pointer = (folder / "current.json").read_bytes()
    digest = json.loads(pointer)["index"]["sha256"]
    name, key = f"{view}/{digest}.parquet", f"{INDEX_PREFIX}/{view}/current.json"
    try:
        previous = {"IfMatch": client.head_object(Bucket=bucket, Key=key)["ETag"]}
    except Exception as exc:
        if _http_status_from_client_error(exc) != 404:
            raise
        previous = {"IfNoneMatch": "*"}
    try:
        client.put_object(
            Bucket=bucket,
            Key=f"{INDEX_PREFIX}/{name}",
            Body=(folder / f"{digest}.parquet").read_bytes(),
            ContentType="application/vnd.apache.parquet",
            CacheControl=CACHE_CONTROL_IMMUTABLE,
            IfNoneMatch="*",
        )
    except Exception as exc:
        # The name is the content's digest, so a file already there is this one. The next check proves it.
        if _http_status_from_client_error(exc) != 412:
            raise
    if sha256(fetch(_public(name), MAX_INDEX_BYTES)).hexdigest() != digest:
        raise ValueError(f"The public copy of {name} differs from the one built")
    client.put_object(
        Bucket=bucket,
        Key=key,
        Body=pointer,
        ContentType="application/json",
        CacheControl=CACHE_CONTROL_POINTER,
        **previous,
    )
    if fetch(_public(f"{view}/current.json"), MAX_INDEX_BYTES) != pointer:
        raise ValueError(f"The public index of {view} differs from the one selected")


def _from_trial(folder: Path, fetch: Callable[..., bytes]) -> Callable[..., bytes]:
    """Read the federation from a trial refresh's output, and everything else from the public site."""
    base = FEDERATION_URL.removesuffix("current.json")
    if not (folder / "current.json").is_file():
        raise ValueError(f"No federation in {folder}")

    def read(url: str, *limit: int) -> bytes:
        name = url.removeprefix(base)
        if name != url and (folder / name).is_file():
            return (folder / name).read_bytes()
        return fetch(url, *limit)

    return read


def refresh_indexes(
    output: Path,
    *,
    publish: bool = False,
    trial: Path | None = None,
    fetch: Callable[..., bytes] = read_public,
    files: Any = None,
    client: Any = None,
    bucket: str = r2.VERIFIED_BUCKET,
) -> list[dict[str, Any]]:
    """Bring the index of every combined view in the published federation up to date.

    ``trial`` is the output of a refresh that selected nothing. The live federation still names the catalogs from
    before it, so a check against that one would fail as soon as a catalog had published.
    """
    if trial is not None:
        if publish:
            raise ValueError("An index is published only for the published federation")
        fetch = _from_trial(trial, fetch)
    profile = federation_refresh.load_published_profile(FEDERATION_URL, fetch=fetch)
    # The manifest, unlike the profile, leaves out a view whose tables are gone.
    manifest, _ = federation_refresh._previous(
        FEDERATION_URL.removesuffix("current.json"), fetch(FEDERATION_URL), fetch
    )
    if publish and client is None:
        client, bucket = r2.verified_target_client()
    receipts = []
    with TemporaryDirectory() as temp:
        peers, specs = {}, {}
        for name in sorted({s["catalog"] for view in manifest.get("combinedViews", ()) for s in view["sources"]}):
            peers[name] = Path(temp) / name
            spec = profile["catalogs"][name]
            specs[name] = federation_refresh._resolve(spec, fetch(spec["current"]), peers[name], fetch)
            if specs[name]["lockSha256"] != manifest["catalogs"][name]["lockSha256"]:
                raise ValueError(f"{name} published after this federation. Refresh the federation first.")
        for definition in manifest.get("combinedViews", ()):
            view = combined_view(manifest, definition["id"])
            folder = output / view.name
            pointer = _reuse(view.name, folder, fetch)
            sources = {name: peers[name] for name in view.inputs}
            doc, rebuilt = prepare_index(
                {**profile, "catalogs": specs}, sources, view, folder, files=files, max_bytes=MAX_SOURCE_BYTES
            )
            index = doc["index"]
            changed = (folder / "current.json").read_bytes() != pointer
            if publish and changed:
                publish_index(view.name, folder, client, bucket, fetch)
            receipts.append(
                {
                    "view": view.name,
                    "version": doc["version"],
                    "status": "published" if publish and changed else "checked" if changed else "unchanged",
                    "rebuilt": rebuilt,
                    "rows": index["rows"],
                    "bytes": index["byteSize"],
                    "pointerBytes": (folder / "current.json").stat().st_size,
                    "counts": index["counts"],
                }
            )
    return receipts


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--publish", action="store_true", help="Upload and select each index that changed")
    parser.add_argument("--trial", type=Path, help="Check against this unpublished federation refresh's output")
    args = parser.parse_args(argv)
    print(json.dumps(refresh_indexes(args.output, publish=args.publish, trial=args.trial), sort_keys=True))


if __name__ == "__main__":
    main()
