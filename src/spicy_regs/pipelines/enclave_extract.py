"""Opt-in CLI writing strictly private 0o600 SBA and FMCSA enclave Parquet sidecars."""

from __future__ import annotations

import argparse
import json
from collections.abc import Callable, Iterator, Sequence
from pathlib import Path
from typing import Any, BinaryIO

import pyarrow as pa

from spicy_regs.enclave_sidecar import EnclaveParquetWriter, validate_enclave_dir

SBA_DEFAULT_FILENAME = "sba_enclave.parquet"
FMCSA_DEFAULT_FILENAME = "fmcsa_officers_enclave.parquet"


def sba_enclave_schema() -> pa.Schema:
    """Return the exact nullable-string Parquet schema emitted by ``sba_loans.iter_sba_enclave_rows``."""
    from spicy_docs.sources import sba_loans

    return pa.schema([pa.field(name, pa.string()) for name in sba_loans._ENCLAVE_COLUMNS])


def fmcsa_enclave_schema() -> pa.Schema:
    """Return the exact nullable-string Parquet schema emitted by ``dot_epa_filtered.iter_fmcsa_enclave_officers``."""
    from spicy_docs.sources import dot_epa_filtered

    return pa.schema([pa.field(name, pa.string()) for name in dot_epa_filtered._FMCSA_ENCLAVE_FIELDS])


class _SbaEnclaveWorkbookPolicy:
    """Adapter reusing ``sba_loans.workbook_rows`` XML/ZIP checks with ``sba_loans``' enclave allowlist."""

    def bind(self, header: Sequence[Any]) -> Callable[[Sequence[Any]], dict[str, str]]:
        from spicy_docs.sources import sba_loans

        keys = [sba_loans._key(col) for col in header]
        if not keys or len(keys) > 1024 or len(set(keys)) != len(keys):
            raise ValueError("invalid or duplicate SBA header")
        positions = [(i, sba_loans._ENCLAVE_MAP[key]) for i, key in enumerate(keys) if key in sba_loans._ENCLAVE_MAP]
        if not ({name for _, name in positions} & sba_loans._ENCLAVE_REQUIRED_ANY):
            raise ValueError("SBA enclave input missing borrower or loan identifier column")

        def project(values: Sequence[Any]) -> dict[str, str]:
            return {name: ("" if values[i] is None else str(values[i]).strip()) for i, name in positions}

        return project


def _parse_sheet(raw: str | int) -> str | int:
    if isinstance(raw, bool):
        raise ValueError("XLSX sheet selector must be an integer index or worksheet name")
    if isinstance(raw, int):
        return raw
    return int(raw) if raw.isascii() and raw.isdigit() else raw


def _require_input_file(input_path: Path) -> Path:
    path = Path(input_path)
    try:
        is_file = path.is_file()
    except OSError:
        raise ValueError("Could not inspect enclave input file") from None
    if not is_file:
        raise ValueError("Input path does not exist or is not a regular file")
    return path


def _open_input_binary(input_path: Path) -> BinaryIO:
    try:
        return input_path.open("rb")
    except OSError:
        raise ValueError("Could not open enclave input file") from None


def _iter_sba_rows(
    input_path: Path,
    *,
    encoding: str = "utf-8-sig",
    sheet: str | int = 0,
    header_row: int = 5,
) -> Iterator[dict[str, str]]:
    from spicy_docs.sources import sba_loans

    suffix = input_path.suffix.lower()
    if suffix == ".csv":
        with _open_input_binary(input_path) as stream:
            yield from sba_loans.iter_sba_enclave_rows(stream, encoding=encoding)
        return
    if suffix == ".zip":
        with _open_input_binary(input_path) as stream:
            with sba_loans.archive_tables(stream) as (archive, entries):
                if any(not name.endswith(".CSV") for name in entries):
                    raise ValueError("unrecognized SBA archive member")
                for info in entries.values():
                    with sba_loans.member_stream(archive, info) as member:
                        yield from sba_loans.iter_sba_enclave_rows(member, encoding=encoding)
        return
    if suffix == ".xlsx":
        with _open_input_binary(input_path) as stream:
            yield from sba_loans.workbook_rows(
                stream,
                _SbaEnclaveWorkbookPolicy(),
                sheet=_parse_sheet(sheet),
                header_row=header_row,
            )
        return
    raise ValueError("SBA enclave input must be a .csv, .zip, or .xlsx file")


def _iter_fmcsa_rows(input_path: Path, *, encoding: str = "utf-8-sig") -> Iterator[dict[str, str]]:
    from spicy_docs.sources import dot_epa_filtered

    if input_path.suffix.lower() != ".csv":
        raise ValueError("FMCSA enclave input must be a .csv file")
    with _open_input_binary(input_path) as stream:
        yield from dot_epa_filtered.iter_fmcsa_enclave_officers(stream, encoding=encoding)


def extract_sba_enclave(
    input_path: Path,
    enclave_dir: Path,
    *,
    public_dirs: Sequence[Path | str] = (),
    filename: str = SBA_DEFAULT_FILENAME,
    encoding: str = "utf-8-sig",
    sheet: str | int = 0,
    header_row: int = 5,
    batch_size: int = 10_000,
) -> dict[str, Any]:
    """Extract an opt-in SBA enclave Parquet sidecar strictly into a 0o700/0o600 path."""
    validate_enclave_dir(enclave_dir, public_dirs)
    src = _require_input_file(input_path)
    schema = sba_enclave_schema()
    with EnclaveParquetWriter(
        enclave_dir,
        filename,
        schema,
        public_dirs=public_dirs,
        batch_size=batch_size,
    ) as writer:
        for row in _iter_sba_rows(src, encoding=encoding, sheet=sheet, header_row=header_row):
            writer.write_row(row)
    return {
        "dataset": "sba",
        "filename": filename,
        "rowCount": writer.row_count,
        "columnCount": len(schema.names),
        "mode": "0o600",
        "classification": "enclave_private",
    }


def extract_fmcsa_enclave(
    input_path: Path,
    enclave_dir: Path,
    *,
    public_dirs: Sequence[Path | str] = (),
    filename: str = FMCSA_DEFAULT_FILENAME,
    encoding: str = "utf-8-sig",
    batch_size: int = 10_000,
) -> dict[str, Any]:
    """Extract an opt-in FMCSA officer enclave Parquet sidecar strictly into a 0o700/0o600 path."""
    validate_enclave_dir(enclave_dir, public_dirs)
    src = _require_input_file(input_path)
    schema = fmcsa_enclave_schema()
    with EnclaveParquetWriter(
        enclave_dir,
        filename,
        schema,
        public_dirs=public_dirs,
        batch_size=batch_size,
    ) as writer:
        for row in _iter_fmcsa_rows(src, encoding=encoding):
            writer.write_row(row)
    return {
        "dataset": "fmcsa",
        "filename": filename,
        "rowCount": writer.row_count,
        "columnCount": len(schema.names),
        "mode": "0o600",
        "classification": "enclave_private",
    }


def _add_common_args(parser: argparse.ArgumentParser, *, default_filename: str) -> None:
    parser.add_argument("--input", type=Path, required=True, help="Local retained source file.")
    parser.add_argument(
        "--enclave-output",
        type=Path,
        required=True,
        help="Absolute private mode-0700 directory for the mode-0600 Parquet sidecar.",
    )
    parser.add_argument(
        "--public-output",
        type=Path,
        action="append",
        default=[],
        help="Public output directory that must remain disjoint from the enclave output (repeatable).",
    )
    parser.add_argument(
        "--filename",
        default=default_filename,
        help="Output Parquet basename inside the enclave directory.",
    )
    parser.add_argument("--encoding", default="utf-8-sig", help="Input CSV text encoding.")
    parser.add_argument("--batch-size", type=int, default=10_000, help="Arrow row batch size.")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="extract-civic-enclave",
        description="Write opt-in private mode-0600 SBA or FMCSA enclave Parquet sidecars.",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    sba = sub.add_parser("sba", help="Extract SBA borrower/address enclave sidecar from CSV, ZIP, or XLSX.")
    _add_common_args(sba, default_filename=SBA_DEFAULT_FILENAME)
    sba.add_argument("--sheet", default="0", help="XLSX worksheet index (0-based) or exact worksheet name.")
    sba.add_argument("--header-row", type=int, default=5, help="1-based XLSX header row index.")

    fmcsa = sub.add_parser("fmcsa", help="Extract FMCSA officer enclave sidecar from CSV.")
    _add_common_args(fmcsa, default_filename=FMCSA_DEFAULT_FILENAME)
    return parser


def main(argv: Sequence[str] | None = None) -> None:
    args = build_parser().parse_args(argv)
    if args.command == "sba":
        summary = extract_sba_enclave(
            args.input,
            args.enclave_output,
            public_dirs=args.public_output,
            filename=args.filename,
            encoding=args.encoding,
            sheet=args.sheet,
            header_row=args.header_row,
            batch_size=args.batch_size,
        )
    elif args.command == "fmcsa":
        summary = extract_fmcsa_enclave(
            args.input,
            args.enclave_output,
            public_dirs=args.public_output,
            filename=args.filename,
            encoding=args.encoding,
            batch_size=args.batch_size,
        )
    else:
        raise ValueError("Unsupported enclave extract command")
    print(json.dumps(summary, sort_keys=True))


if __name__ == "__main__":
    main()
