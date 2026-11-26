"""End-to-end HTTP behaviour of the streamed submission receipt.

These tests start a real uvicorn server on an ephemeral port so that TCP flow
control and client disconnects are exercised, not just the in-process ASGI
app:

* a slow reader must not hold the SQLite write lock (a parallel correction
  proceeds while the previous response is still being drained);
* a correction committed while a receipt is in flight is not mixed into that
  receipt — every response is its own transaction snapshot;
* disconnecting mid-body releases the spooled staging resource;
* a receipt-preparation failure answers 500 and leaves prior results intact.
"""

import json
import os
import socket
import sys
import threading
import time
from pathlib import Path

import pytest
import uvicorn

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from app import receipts  # noqa: E402
from app.api import create_app  # noqa: E402


class ServerHandle:
    def __init__(self, app, spool_dir: str) -> None:
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.sock.bind(("127.0.0.1", 0))
        self.sock.listen(8)
        self.port = self.sock.getsockname()[1]
        config = uvicorn.Config(
            app, host="127.0.0.1", port=self.port, log_level="warning", lifespan="on"
        )
        self.server = uvicorn.Server(config)
        self.thread = threading.Thread(target=self._run, daemon=True)
        self.spool_dir = spool_dir

    def _run(self) -> None:
        import asyncio

        asyncio.run(self.server.serve(sockets=[self.sock]))

    def __enter__(self) -> "ServerHandle":
        self.thread.start()
        deadline = time.time() + 10
        while time.time() < deadline:
            try:
                with socket.create_connection(("127.0.0.1", self.port), timeout=0.5):
                    break
            except OSError:
                time.sleep(0.05)
        else:
            raise RuntimeError("test server did not start")
        return self

    def __exit__(self, *exc) -> None:
        self.server.should_exit = True
        self.thread.join(timeout=10)
        self.sock.close()


@pytest.fixture()
def server(tmp_path: Path) -> ServerHandle:
    db_path = str(tmp_path / "tp.sqlite3")
    spool_dir = str(tmp_path / "spool")
    app = create_app(db_path)
    with ServerHandle(app, spool_dir) as handle:
        yield handle


def _raw_post(port: int, sample: str, body: bytes) -> socket.socket:
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.settimeout(10)
    sock.connect(("127.0.0.1", port))
    request = (
        f"POST /samples/{sample}/reports HTTP/1.1\r\n"
        f"Host: 127.0.0.1:{port}\r\n"
        "Content-Type: application/json\r\n"
        f"Content-Length: {len(body)}\r\n"
        "Connection: close\r\n\r\n"
    ).encode()
    sock.sendall(request + body)
    return sock


def _read_headers(sock: socket.socket) -> tuple[bytes, bytes]:
    """Return (raw header block, any body bytes already buffered)."""
    data = b""
    while b"\r\n\r\n" not in data:
        chunk = sock.recv(4096)
        if not chunk:
            break
        data += chunk
    head, _, buffered = data.partition(b"\r\n\r\n")
    return head, buffered


def _drain(sock: socket.socket, initial: bytes = b"") -> bytes:
    body = bytes(initial)
    while True:
        chunk = sock.recv(65536)
        if not chunk:
            break
        body += chunk
    return body


def _post_json(port: int, sample: str, payload: dict) -> dict:
    with _raw_post(port, sample, json.dumps(payload).encode()) as sock:
        head, buffered = _read_headers(sock)
        body = _drain(sock, buffered)
    return {"status": head.split(b"\r\n")[0], "json": json.loads(body)}


def _report(report_no: str, revision: int, lower: int, upper: int) -> dict:
    return {
        "report_no": report_no,
        "revision": revision,
        "result": {"kind": "measured", "lower": lower, "upper": upper},
    }


def test_http_201_and_200_keep_original_json_shape(server: ServerHandle):
    port = server.port
    created = _post_json(port, "S1", _report("R1", 1, 10, 20) | {"sampling_month": "2026-11"})
    assert created["status"] == b"HTTP/1.1 201 Created"
    doc = created["json"]
    assert list(doc) == ["accepted", "idempotent", "report_no", "revision", "sample"]
    assert doc["accepted"] is True
    assert doc["sample"]["current_revisions"] == {"R1": 1}

    repost = _post_json(port, "S1", _report("R1", 1, 10, 20))
    assert repost["status"] == b"HTTP/1.1 200 OK"
    assert repost["json"]["accepted"] is False
    assert repost["json"]["idempotent"] is True
    assert repost["json"]["sample"] == doc["sample"]


def test_slow_reader_does_not_block_concurrent_writer(server: ServerHandle):
    port = server.port
    _post_json(port, "S1", _report("R1", 1, 10, 20) | {"sampling_month": "2026-11"})

    # Build a history big enough that the receipt spans several TCP segments.
    for revision in range(2, 40):
        _post_json(port, "S1", _report("R1", revision, revision, revision + 5))

    slow = _raw_post(port, "S1", json.dumps(_report("R1", 40, 40, 90)).encode())
    head, buffered = _read_headers(slow)
    assert b"201 Created" in head
    # Hold the connection and read only a little, simulating a slow client
    # while the response body is still in flight.
    slow.settimeout(5)
    if not buffered:
        buffered = slow.recv(2048)
    assert buffered  # some body bytes are already staged

    start = time.time()
    # A different sample's write must acquire the write lock immediately; the
    # slow reader no longer holds any database connection after commit.
    parallel = _post_json(
        port, "S2", _report("OTHER", 1, 1, 2) | {"sampling_month": "2026-11"}
    )
    elapsed = time.time() - start
    assert parallel["status"] == b"HTTP/1.1 201 Created"
    assert elapsed < 5.0

    # Drain the slow response fully; its snapshot predates the S2 write.
    slow_body = _drain(slow, buffered)
    slow.close()
    slow_receipt = json.loads(slow_body)
    assert slow_receipt["revision"] == 40
    assert [r["revision"] for r in slow_receipt["sample"]["reports"]] == list(
        range(1, 41)
    )
    assert "OTHER" not in slow_receipt["sample"]["current_revisions"]


def test_correction_during_send_never_mixes_into_receipt(server: ServerHandle):
    port = server.port
    _post_json(port, "S1", _report("R1", 1, 10, 20) | {"sampling_month": "2026-11"})

    first = _raw_post(port, "S1", json.dumps(_report("R1", 2, 30, 40)).encode())
    head, buffered = _read_headers(first)
    assert b"201 Created" in head
    first.settimeout(5)
    if not buffered:
        buffered = first.recv(1024)  # response in flight, spool still staged
    assert buffered

    # Commit a newer revision while the previous receipt is only half-read.
    later = _post_json(port, "S1", _report("R1", 3, 50, 60))
    assert later["json"]["sample"]["current_revisions"] == {"R1": 3}

    body = _drain(first, buffered)
    first.close()
    in_flight = json.loads(body)
    # The in-flight receipt is frozen at revision 2 and cannot see revision 3.
    assert in_flight["revision"] == 2
    assert in_flight["sample"]["current_revisions"] == {"R1": 2}
    assert [r["revision"] for r in in_flight["sample"]["reports"]] == [1, 2]


def test_disconnect_mid_body_releases_spool(server: ServerHandle, monkeypatch):
    from app import receipts as receipts_mod

    port = server.port
    _post_json(port, "S1", _report("R1", 1, 10, 20) | {"sampling_month": "2026-11"})
    for revision in range(2, 30):
        _post_json(port, "S1", _report("R1", revision, revision, revision + 5))

    # Deterministic mid-send barrier: the server-side generator yields its first
    # chunk, then waits on this event while the spool must remain on disk. This
    # replaces timing/flow-control guesswork with an explicit synchronization.
    first_chunk = threading.Event()
    release = threading.Event()
    original = receipts_mod.stream_spool

    def gated_stream(path):
        iterator = iter(original(path))
        yield next(iterator)
        first_chunk.set()
        release.wait(timeout=10)
        yield from iterator

    monkeypatch.setattr(receipts_mod, "stream_spool", gated_stream)
    # The API module resolved the name at call time through the module object.
    monkeypatch.setattr("app.api.receipts.stream_spool", gated_stream)

    before = set(os.listdir(server.spool_dir))
    sock = _raw_post(port, "S1", json.dumps(_report("R1", 30, 30, 80)).encode())
    assert first_chunk.wait(timeout=10), "server never started streaming"
    # The generator is parked mid-body; its spool file must still be present.
    staged = set(os.listdir(server.spool_dir)) - before
    assert staged, "a spool file must exist while the body is in flight"

    # Client disappears while the body is only partially sent.
    sock.close()
    release.set()  # let the parked generator unwind through its finally block

    deadline = time.time() + 10
    while time.time() < deadline:
        if not (set(os.listdir(server.spool_dir)) & staged):
            break
        time.sleep(0.05)
    remaining = set(os.listdir(server.spool_dir)) & staged
    assert not remaining, f"spool leaked after disconnect: {remaining}"


def test_receipt_preparation_failure_returns_500_and_keeps_previous_results(
    server: ServerHandle, monkeypatch
):
    from app import service

    port = server.port
    _post_json(port, "S1", _report("R1", 1, 50, 60) | {"sampling_month": "2026-11"})

    def broken_view(conn, sample_no, spool):
        raise RuntimeError("simulated receipt build failure")

    monkeypatch.setattr(service, "_stream_sample_view", broken_view)
    try:
        sock = _raw_post(port, "S1", json.dumps(_report("R1", 2, 10, 20)).encode())
        head, buffered = _read_headers(sock)
        body = _drain(sock, buffered)
        sock.close()
    finally:
        monkeypatch.undo()

    assert b"500 Internal Server Error" in head
    error = json.loads(body)
    assert "previous results remain in effect" in error["detail"]

    sample = _post_json(
        port, "S1", _report("R1", 1, 50, 60)
    )  # idempotent: revision 1 still rules
    assert sample["status"] == b"HTTP/1.1 200 OK"
    assert sample["json"]["sample"]["current_revisions"] == {"R1": 1}
    assert sample["json"]["sample"]["current_interval"]["lower"] == 50
    # The failed attempt left no staging files behind.
    assert [n for n in os.listdir(server.spool_dir) if n.startswith(receipts.SPOOL_PREFIX)] == []
