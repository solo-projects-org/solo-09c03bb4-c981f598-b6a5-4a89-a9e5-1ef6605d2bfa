"""Disk-spooled, streaming transaction receipts.

A report submission must return the whole water-sample history visible to its
own transaction (the sample verdict, every stored report revision and the
current revision map), while the service's Python peak memory must stay flat
when a single report accumulates many revisions.

The receipt is therefore written through a *spool file* while the write
transaction is still open: each row is streamed out of SQLite and encoded
straight to disk, so only one row and a small JSON fragment live in memory at
a time. The transaction commits only after the complete receipt has been
flushed and fsynced, which keeps "receipt ready" and "data committed" atomic
from the caller's point of view. The database connection is closed before any
byte is sent to the network, so a slow reader or a dropped connection can
never hold the SQLite write lock.

The spool file is deleted once the response has been fully sent or as soon as
the client disconnects. Files left behind by a crashed process are swept when
the application starts.
"""

from __future__ import annotations

import io
import json
import os
import time
from typing import Iterator, Optional

from .domain import ReceiptError

SPOOL_PREFIX = "receipt-"
# Chosen to keep per-write and per-read buffers small regardless of how many
# revisions a report has grown; this is the bounded memory ceiling per receipt.
CHUNK_SIZE = 64 * 1024
# Orphaned spool files older than this are removed at startup.
STALE_AFTER_SECONDS = 60 * 60


def default_spool_dir(db_path: str) -> str:
    """Spool next to the database file unless ``TP_SPOOL_DIR`` overrides it."""
    explicit = os.environ.get("TP_SPOOL_DIR")
    if explicit:
        return explicit
    if db_path == ":memory:":
        return os.path.join(os.getcwd(), "data", "spool")
    return os.path.join(os.path.dirname(os.path.abspath(db_path)), "spool")


def initialize_spool(spool_dir: str) -> None:
    """Create the spool directory and remove files from previous processes.

    Run once at application startup, not per request: sweeping lists the
    directory, and the per-request path only needs the directory to exist.
    """
    os.makedirs(spool_dir, exist_ok=True)
    sweep_spool(spool_dir)


def ensure_spool_dir(spool_dir: str) -> None:
    """Cheap per-request guarantee that the spool directory exists."""
    os.makedirs(spool_dir, exist_ok=True)


def sweep_spool(spool_dir: str) -> None:
    """Delete stale spool files; never raise, a dirty spool must not stop boot."""
    cutoff = time.time() - STALE_AFTER_SECONDS
    try:
        names = os.listdir(spool_dir)
    except FileNotFoundError:
        return
    for name in names:
        if not name.startswith(SPOOL_PREFIX):
            continue
        path = os.path.join(spool_dir, name)
        try:
            if os.path.getmtime(path) < cutoff:
                os.remove(path)
        except OSError:
            # Another process may be sweeping or serving the file concurrently.
            pass


class ReceiptSpool:
    """Incremental JSON writer backed by a temporary file.

    Instances are context managers: if preparation aborts before ``finish``,
    the context exit closes and deletes the spool so no staging resource leaks.
    """

    def __init__(self, spool_dir: str) -> None:
        self.spool_dir = spool_dir
        self.path: Optional[str] = None
        self._file: Optional[io.BufferedRandom] = None
        self._size = 0

    def __enter__(self) -> "ReceiptSpool":
        try:
            fd, self.path = tempfile_in_dir(self.spool_dir)
        except OSError as exc:
            self.path = None
            raise ReceiptError(f"cannot create receipt spool: {exc}") from exc
        self._file = os.fdopen(fd, "w+b", buffering=CHUNK_SIZE)
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        if self._file is not None and not self._file.closed:
            self._file.close()
        if exc_type is not None:
            self.discard()

    @property
    def size(self) -> int:
        return self._size

    def write(self, payload) -> None:
        """Write bytes, or JSON-encode a Python value with compact separators."""
        if self._file is None:
            raise ReceiptError("receipt spool is not open")
        if not isinstance(payload, (bytes, bytearray)):
            payload = json.dumps(
                payload, separators=(",", ":"), ensure_ascii=False
            ).encode("utf-8")
        try:
            self._file.write(payload)
            self._size += len(payload)
        except (OSError, ValueError) as exc:
            # Surface staging failures through one dedicated exception so the
            # API can roll the transaction back and answer with a clean 500.
            # A closed/bad file descriptor surfaces as ValueError.
            raise ReceiptError(f"cannot write receipt spool: {exc}") from exc

    def finish(self) -> None:
        """Flush and fsync the complete receipt; it may then be committed."""
        if self._file is None:
            raise ReceiptError("receipt spool is not open")
        try:
            self._file.flush()
            os.fsync(self._file.fileno())
        except (OSError, ValueError) as exc:
            raise ReceiptError(f"cannot flush receipt spool: {exc}") from exc

    def close_write_handle(self) -> None:
        if self._file is not None and not self._file.closed:
            self._file.close()

    def discard(self) -> None:
        """Best-effort release of the staging resource."""
        self.close_write_handle()
        if self.path is not None:
            try:
                os.remove(self.path)
            except FileNotFoundError:
                pass
            except OSError:
                pass
            self.path = None


def tempfile_in_dir(spool_dir: str) -> tuple[int, str]:
    """Create a uniquely named spool file without third-party tempfile races."""
    flags = os.O_RDWR | os.O_CREAT | os.O_EXCL
    if hasattr(os, "O_NOFOLLOW"):
        flags |= os.O_NOFOLLOW
    for _ in range(100):
        name = f"{SPOOL_PREFIX}{os.getpid()}-{time.time_ns()}-{os.urandom(8).hex()}"
        path = os.path.join(spool_dir, name)
        try:
            fd = os.open(path, flags, 0o600)
        except FileExistsError:
            continue
        return fd, path
    raise ReceiptError("could not allocate a unique receipt spool file")


def stream_spool(path: str) -> Iterator[bytes]:
    """Yield fixed-size chunks; the spool is removed on completion or abort."""
    handle = None
    try:
        handle = open(path, "rb", buffering=CHUNK_SIZE)
        while True:
            chunk = handle.read(CHUNK_SIZE)
            if not chunk:
                break
            yield chunk
    finally:
        if handle is not None and not handle.closed:
            handle.close()
        try:
            os.remove(path)
        except FileNotFoundError:
            pass
        except OSError:
            pass
