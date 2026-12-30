"""Fail-closed private enclave Parquet sidecar writer (0o700 dir / 0o600 file)."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
import os
from pathlib import Path
import stat
import uuid
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

_MACOS_SYSTEM_SYMLINKS = frozenset({Path("/tmp"), Path("/var"), Path("/etc")})


def _is_macos_system_link(path: Path) -> bool:
    if path not in _MACOS_SYSTEM_SYMLINKS or not path.is_symlink():
        return False
    resolved = path.resolve()
    return resolved == Path("/private") / path.name


def _has_user_symlink(path: Path) -> bool:
    for candidate in (path, *path.parents):
        if candidate.is_symlink() and not _is_macos_system_link(candidate):
            return True
    return False


def _paths_overlap(left: Path, right: Path) -> bool:
    return left == right or left.is_relative_to(right) or right.is_relative_to(left)


def validate_enclave_dir(enclave_dir: Path | str, public_dirs: Sequence[Path | str] = ()) -> Path:
    """Validate that an enclave directory is absolute, non-symlinked, and disjoint from public dirs.

    Error messages intentionally omit host filesystem paths.
    """
    target = Path(enclave_dir)
    if not str(enclave_dir).strip() or not target.is_absolute():
        raise ValueError("Enclave output directory must be an absolute path")
    if ".." in target.parts:
        raise ValueError("Enclave output directory must not contain parent traversal")
    if _has_user_symlink(target):
        raise ValueError("Enclave output directory must not be or traverse a symlink")
    resolved_target = target.resolve()
    lexical_target = Path(os.path.abspath(target))
    for pub in public_dirs:
        pub_path = Path(pub)
        resolved_pub = pub_path.resolve()
        lexical_pub = Path(os.path.abspath(pub_path))
        if _paths_overlap(resolved_target, resolved_pub) or _paths_overlap(lexical_target, lexical_pub):
            raise ValueError("Enclave output directory must not overlap public output directory")
    return resolved_target


def open_private_dir_fd(enclave_dir: Path | str, public_dirs: Sequence[Path | str] = ()) -> tuple[Path, int]:
    """Ensure ``enclave_dir`` is a private mode-0o700 directory owned by the current user."""
    resolved = validate_enclave_dir(enclave_dir, public_dirs)
    home_resolved = Path.home().resolve()
    if resolved == home_resolved or resolved == Path("/"):
        raise ValueError("Enclave output directory must not be the home or root directory")
    existed = resolved.exists()
    if not existed:
        resolved.mkdir(parents=True, mode=0o700, exist_ok=True)
    fd = os.open(resolved, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        info = os.fstat(fd)
        if info.st_uid != os.geteuid():
            raise ValueError("Enclave output directory is not owned by the current user")
        mode = stat.S_IMODE(info.st_mode)
        if existed:
            if mode != 0o700:
                raise ValueError("Pre-existing enclave output directory must already have mode 0o700")
        elif mode != 0o700:
            os.fchmod(fd, 0o700)
            info = os.fstat(fd)
            if stat.S_IMODE(info.st_mode) != 0o700:
                raise ValueError("Enclave output directory permissions could not be locked to 0o700")
    except BaseException:
        os.close(fd)
        raise
    return resolved, fd


class EnclaveParquetWriter:
    """Atomically write a strictly 0o600 Zstd Parquet file inside a 0o700 enclave directory."""

    def __init__(
        self,
        enclave_dir: Path | str,
        filename: str,
        schema: pa.Schema,
        *,
        public_dirs: Sequence[Path | str] = (),
        batch_size: int = 10_000,
        compression: str = "zstd",
    ) -> None:
        if (
            not filename
            or not filename.endswith(".parquet")
            or "/" in filename
            or "\\" in filename
            or ".." in filename
        ):
            raise ValueError("Invalid enclave Parquet filename")
        if type(batch_size) is not int or batch_size <= 0:
            raise ValueError("batch_size must be a positive integer")
        self._enclave_dir = enclave_dir
        self._public_dirs = tuple(public_dirs)
        self._filename = filename
        self._schema = schema
        self._batch_size = batch_size
        self._compression = compression
        self._dir_path: Path | None = None
        self._dir_fd: int | None = None
        self._tmp_name: str | None = None
        self._handle: Any = None
        self._writer: pq.ParquetWriter | None = None
        self._rows: list[dict[str, Any]] = []
        self._row_count = 0
        self.output_path: Path | None = None

    @property
    def row_count(self) -> int:
        return self._row_count

    def __enter__(self) -> EnclaveParquetWriter:
        dir_path, dir_fd = open_private_dir_fd(self._enclave_dir, self._public_dirs)
        try:
            target = dir_path / self._filename
            try:
                existing = os.lstat(self._filename, dir_fd=dir_fd)
            except FileNotFoundError:
                existing = None
            if existing is not None:
                raise ValueError("Use a fresh enclave output path")
            tmp_name = f".{self._filename}.{os.getpid()}.{uuid.uuid4().hex}.tmp"
            file_fd = os.open(
                tmp_name,
                os.O_CREAT | os.O_EXCL | os.O_RDWR | os.O_NOFOLLOW,
                0o600,
                dir_fd=dir_fd,
            )
            handle = None
            try:
                os.fchmod(file_fd, 0o600)
                handle = os.fdopen(file_fd, "wb")
                file_fd = -1
                writer = pq.ParquetWriter(handle, self._schema, compression=self._compression)
            except BaseException:
                if handle is not None:
                    handle.close()
                elif file_fd >= 0:
                    os.close(file_fd)
                os.unlink(tmp_name, dir_fd=dir_fd)
                raise
        except BaseException:
            os.close(dir_fd)
            raise
        self._dir_path = dir_path
        self._dir_fd = dir_fd
        self._tmp_name = tmp_name
        self._handle = handle
        self._writer = writer
        self.output_path = target
        return self

    def write_row(self, row: Mapping[str, Any]) -> None:
        if self._writer is None:
            raise RuntimeError("EnclaveParquetWriter must be entered before writing rows")
        self._rows.append({name: row.get(name) for name in self._schema.names})
        self._row_count += 1
        if len(self._rows) >= self._batch_size:
            self.flush()

    def flush(self) -> None:
        if not self._rows or self._writer is None:
            return
        table = pa.Table.from_pylist(self._rows, schema=self._schema)
        self._rows.clear()
        self._writer.write_table(table)

    def _cleanup_tmp(self) -> None:
        if self._writer is not None:
            try:
                self._writer.close()
            except Exception:
                pass
            self._writer = None
        if self._handle is not None:
            try:
                self._handle.close()
            except Exception:
                pass
            self._handle = None
        if self._dir_fd is not None and self._tmp_name is not None:
            try:
                os.unlink(self._tmp_name, dir_fd=self._dir_fd)
            except FileNotFoundError:
                pass
            self._tmp_name = None

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        if self._dir_fd is None or self._dir_path is None:
            return
        try:
            if exc_type is not None:
                self._cleanup_tmp()
                return
            self.flush()
            assert self._writer is not None and self._handle is not None and self._tmp_name is not None
            self._writer.close()
            self._writer = None
            self._handle.flush()
            os.fchmod(self._handle.fileno(), 0o600)
            self._handle.close()
            self._handle = None
            try:
                os.link(self._tmp_name, self._filename, src_dir_fd=self._dir_fd, dst_dir_fd=self._dir_fd)
            except FileExistsError:
                raise ValueError("Use a fresh enclave output path") from None
            os.unlink(self._tmp_name, dir_fd=self._dir_fd)
            self._tmp_name = None
            final_stat = os.lstat(self._filename, dir_fd=self._dir_fd)
            if stat.S_ISLNK(final_stat.st_mode) or stat.S_IMODE(final_stat.st_mode) != 0o600:
                raise ValueError("Enclave Parquet permissions could not be locked to 0o600")
        except BaseException:
            self._cleanup_tmp()
            raise
        finally:
            os.close(self._dir_fd)
            self._dir_fd = None
