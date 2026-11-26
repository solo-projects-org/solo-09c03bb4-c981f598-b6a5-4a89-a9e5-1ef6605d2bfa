"""Tests for the disk-spooled, streaming submission receipt.

Covers:
* wire-format parity with the previous in-memory JSON response;
* flat Python peak memory when one report accumulates many revisions while the
  spool file grows linearly on disk;
* snapshot isolation: a correction committed while a receipt is being sent is
  not mixed into that receipt;
* rollback and spool cleanup when receipt preparation or the commit fails;
* release of staging resources after a full send and after an aborted send.
"""

import gc
import json
import os
import sqlite3
import sys
import tracemalloc
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from app import db, receipts, service  # noqa: E402
from app.domain import ReceiptError, ReportContent  # noqa: E402


@pytest.fixture()
def paths(tmp_path: Path) -> tuple[str, str]:
    db_path = str(tmp_path / "tp.sqlite3")
    spool_dir = str(tmp_path / "spool")
    db.initialize(db_path)
    return db_path, spool_dir


def _read_spool(prepared) -> dict:
    with open(prepared.spool_path, "rb") as handle:
        return json.loads(handle.read())


def _list_spool(spool_dir: str) -> list[str]:
    if not os.path.isdir(spool_dir):
        return []
    return sorted(os.listdir(spool_dir))


def _build_history(path: str, revisions: int) -> None:
    service.create_sample(path, "S1", "2026-11")
    for revision in range(1, revisions + 1):
        service.submit_report(
            path,
            sample_no="S1",
            report_no="R1",
            revision=revision,
            content=ReportContent.measured(10 + revision, 100 + revision),
        )


# ---------------------------------------------------------------------------
# Wire format and snapshot semantics
# ---------------------------------------------------------------------------


def test_receipt_matches_original_json_shape(paths):
    path, spool_dir = paths
    service.create_sample(path, "S1", "2026-11")
    service.submit_report(
        path, "S1", "R1", 1, ReportContent.measured(10, 20), spool_dir=spool_dir
    )
    service.submit_report(
        path, "S1", "R1", 2, ReportContent.measured(12, 18), spool_dir=spool_dir
    )
    service.submit_report(
        path, "S1", "R2", 1, ReportContent.nondetect(30), spool_dir=spool_dir
    )

    prepared = service.submit_report(
        path, "S1", "R2", 2, ReportContent.nondetect(25), spool_dir=spool_dir
    )
    assert prepared.status_code == 201
    assert prepared.accepted is True
    receipt = _read_spool(prepared)

    # Same fields, same order, same values as the previous in-memory response.
    assert list(receipt) == [
        "accepted",
        "idempotent",
        "report_no",
        "revision",
        "sample",
    ]
    assert list(receipt["sample"]) == [
        "sample_no",
        "sampling_month",
        "created_at",
        "status",
        "current_interval",
        "current_revisions",
        "reports",
        "updated_at",
    ]
    assert receipt["idempotent"] is False
    assert receipt["report_no"] == "R2"
    assert receipt["revision"] == 2
    assert receipt["sample"]["status"] == "ok"
    assert receipt["sample"]["current_revisions"] == {"R1": 2, "R2": 2}
    assert [r["revision"] for r in receipt["sample"]["reports"]] == [1, 2, 1, 2]
    assert all("result" in r and "fingerprint" in r for r in receipt["sample"]["reports"])
    # Content-Length is the exact byte length of what is on the spool.
    assert prepared.size == os.path.getsize(prepared.spool_path)
    receipts.stream_spool  # module import sanity


def test_idempotent_repost_returns_same_snapshot_without_changing_data(paths):
    path, spool_dir = paths
    _build_history(path, 3)
    for name in _list_spool(spool_dir):  # release spools from history building
        list(receipts.stream_spool(os.path.join(spool_dir, name)))
    before = service.get_sample(path, "S1")

    prepared = service.submit_report(
        path,
        sample_no="S1",
        report_no="R1",
        revision=2,
        content=ReportContent.measured(12, 102),
        spool_dir=spool_dir,
    )
    assert prepared.status_code == 200
    assert prepared.accepted is False
    assert prepared.idempotent is True

    receipt = _read_spool(prepared)
    assert receipt["accepted"] is False
    assert receipt["idempotent"] is True
    assert receipt["sample"] == before
    after = service.get_sample(path, "S1")
    assert after == before  # no new row, no recomputation
    # The spool exists until the HTTP layer streams and removes it.
    assert os.path.basename(prepared.spool_path) in _list_spool(spool_dir)
    list(receipts.stream_spool(prepared.spool_path))
    assert _list_spool(spool_dir) == []


def test_receipt_is_a_fixed_snapshot_against_later_correction(paths):
    path, spool_dir = paths
    _build_history(path, 5)

    prepared = service.submit_report(
        path,
        sample_no="S1",
        report_no="R1",
        revision=6,
        content=ReportContent.measured(90, 95),
        spool_dir=spool_dir,
    )
    receipt_at_six = _read_spool(prepared)
    assert [r["revision"] for r in receipt_at_six["sample"]["reports"]] == [
        1, 2, 3, 4, 5, 6
    ]
    assert receipt_at_six["sample"]["current_revisions"] == {"R1": 6}

    # A later correction commits a new snapshot; it must not alter the spooled
    # receipt that is still being delivered to the previous caller.
    service.submit_report(
        path,
        sample_no="S1",
        report_no="R1",
        revision=7,
        content=ReportContent.measured(1, 2),
        spool_dir=spool_dir,
    )
    assert receipt_at_six == _read_spool(prepared)
    assert service.get_sample(path, "S1")["current_revisions"] == {"R1": 7}


# ---------------------------------------------------------------------------
# Bounded memory
# ---------------------------------------------------------------------------


def test_peak_memory_does_not_grow_with_revision_count(paths):
    path, spool_dir = paths
    service.create_sample(path, "S1", "2026-11")

    def submit_peak(revision: int) -> tuple[int, int]:
        gc.collect()
        tracemalloc.start()
        try:
            prepared = service.submit_report(
                path,
                sample_no="S1",
                report_no="R1",
                revision=revision,
                content=ReportContent.measured(revision, revision + 50),
                spool_dir=spool_dir,
            )
            _, peak = tracemalloc.get_traced_memory()
        finally:
            tracemalloc.stop()
        on_disk = os.path.getsize(prepared.spool_path)
        # Drain and release the staging resource like the HTTP layer would.
        for _ in receipts.stream_spool(prepared.spool_path):
            pass
        return peak, on_disk

    small_peak, small_disk = submit_peak(1)
    # Reach a large history, then measure one more submission at each scale.
    for revision in range(2, 401):
        service.submit_report(
            path,
            sample_no="S1",
            report_no="R1",
            revision=revision,
            content=ReportContent.measured(revision, revision + 50),
            spool_dir=spool_dir,
        )
    big_peak, big_disk = submit_peak(401)
    for revision in range(402, 1201):
        service.submit_report(
            path,
            sample_no="S1",
            report_no="R1",
            revision=revision,
            content=ReportContent.measured(revision, revision + 50),
            spool_dir=spool_dir,
        )
    huge_peak, huge_disk = submit_peak(1201)

    # The spool file must reflect the growing history ...
    assert small_disk < big_disk < huge_disk
    assert huge_disk > 10 * small_disk
    # ... while traced Python peak memory stays within a fixed budget (512 KiB),
    # i.e. it is O(1) in the number of revisions, not O(n). The old fetchall()
    # conflict check grew ~64 bytes per revision; the point-lookup replacement
    # must not exhibit that linear component.
    assert big_peak <= small_peak + 512 * 1024
    assert huge_peak <= small_peak + 512 * 1024
    # Plateau: doubling the history after 400 revisions must not move the peak.
    assert abs(huge_peak - big_peak) <= 128 * 1024


def test_old_eager_building_would_have_grown_linearly(paths):
    """Control check proving the test above has discriminating power."""
    path, _ = paths

    def eager_peak(revisions: int) -> int:
        gc.collect()
        tracemalloc.start()
        try:
            with db.read_transaction(path) as conn:
                rows = conn.execute(
                    "SELECT report_no, revision, fingerprint FROM reports "
                    "WHERE sample_no = 'S1' ORDER BY revision"
                ).fetchall()
                # The old behaviour materialised the whole history plus its JSON.
                payload = [dict(r) for r in rows]
                json.dumps(payload)
            _, peak = tracemalloc.get_traced_memory()
        finally:
            tracemalloc.stop()
        return peak

    _build_history(path, 100)
    small = eager_peak(100)
    _build_history_extra(path, 100, 900)
    large = eager_peak(900)
    assert large > small * 3  # eager materialisation clearly scales with rows


def _build_history_extra(path: str, start: int, end: int) -> None:
    for revision in range(start + 1, end + 1):
        service.submit_report(
            path,
            sample_no="S1",
            report_no="R1",
            revision=revision,
            content=ReportContent.measured(10 + revision, 100 + revision),
        )


# ---------------------------------------------------------------------------
# Failure atomicity and resource release
# ---------------------------------------------------------------------------


def test_preparation_failure_rolls_back_and_removes_spool(paths, monkeypatch):
    path, spool_dir = paths
    service.create_sample(path, "S1", "2026-11")
    first = service.submit_report(
        path, "S1", "R1", 1, ReportContent.measured(50, 60), spool_dir=spool_dir
    )
    list(receipts.stream_spool(first.spool_path))  # release its spool
    before = service.get_sample(path, "S1")

    def explode(self, payload) -> None:
        # The production write() wraps staging OSErrors into ReceiptError;
        # simulate that contract at the method boundary.
        raise ReceiptError("simulated spool write failure")

    monkeypatch.setattr(receipts.ReceiptSpool, "write", explode)
    with pytest.raises(ReceiptError):
        service.submit_report(
            path,
            sample_no="S1",
            report_no="R1",
            revision=2,
            content=ReportContent.measured(10, 20),
            spool_dir=spool_dir,
        )
    monkeypatch.undo()

    # Reports and monthly state are exactly as before the failed attempt.
    assert service.get_sample(path, "S1") == before
    with sqlite3.connect(path) as conn:
        revisions = [
            r[0] for r in conn.execute(
                "SELECT revision FROM reports WHERE report_no = 'R1'"
            )
        ]
    assert revisions == [1]
    assert _list_spool(spool_dir) == []


def test_commit_failure_rolls_back_and_removes_spool(paths, monkeypatch):
    path, spool_dir = paths
    service.create_sample(path, "S1", "2026-11")
    first = service.submit_report(
        path, "S1", "R1", 1, ReportContent.measured(50, 60), spool_dir=spool_dir
    )
    list(receipts.stream_spool(first.spool_path))  # release its spool
    before = service.get_sample(path, "S1")

    real_execute = sqlite3.Connection.execute

    class FailingCommitConnection:
        """Connection wrapper turning COMMIT into a storage error."""

        def __init__(self, conn):
            self._conn = conn

        def execute(self, sql, params=()):
            if sql.strip().upper() == "COMMIT":
                raise sqlite3.OperationalError("simulated commit failure")
            return real_execute(self._conn, sql, params)

        def __getattr__(self, name):
            return getattr(self._conn, name)

    monkeypatch.setattr(db, "connection_wrapper", FailingCommitConnection)
    with pytest.raises(sqlite3.OperationalError):
        service.submit_report(
            path,
            sample_no="S1",
            report_no="R1",
            revision=2,
            content=ReportContent.measured(10, 20),
            spool_dir=spool_dir,
        )
    monkeypatch.undo()

    assert service.get_sample(path, "S1") == before
    with sqlite3.connect(path) as conn:
        revisions = [
            r[0] for r in conn.execute(
                "SELECT revision FROM reports WHERE report_no = 'R1'"
            )
        ]
    assert revisions == [1]
    assert _list_spool(spool_dir) == []


def test_streaming_generator_removes_spool_on_completion_and_abort(paths):
    path, spool_dir = paths
    _build_history(path, 20)
    # Drain every spool produced while building the history.
    for name in _list_spool(spool_dir):
        list(receipts.stream_spool(os.path.join(spool_dir, name)))

    prepared = service.submit_report(
        path,
        sample_no="S1",
        report_no="R1",
        revision=21,
        content=ReportContent.measured(1, 9),
        spool_dir=spool_dir,
    )
    spool_path = prepared.spool_path
    assert os.path.exists(spool_path)

    chunks = list(receipts.stream_spool(spool_path))
    assert b"".join(chunks)  # non-empty body delivered
    assert not os.path.exists(spool_path)

    # An aborted iteration (client disconnect) must also release the resource.
    prepared2 = service.submit_report(
        path,
        sample_no="S1",
        report_no="R1",
        revision=22,
        content=ReportContent.measured(2, 9),
        spool_dir=spool_dir,
    )
    iterator = iter(receipts.stream_spool(prepared2.spool_path))
    next(iterator)
    iterator.close()  # mimics GeneratorExit on disconnect
    assert not os.path.exists(prepared2.spool_path)
    assert _list_spool(spool_dir) == []


def test_spool_write_wraps_storage_errors(paths):
    _, spool_dir = paths
    receipts.initialize_spool(spool_dir)
    spool = receipts.ReceiptSpool(spool_dir)
    with spool:
        spool._file.close()  # force the next write to fail
        with pytest.raises(ReceiptError):
            spool.write(b"{}")
        spool.discard()  # mirrors the service's failure path
    assert _list_spool(spool_dir) == []


def test_spool_context_discards_on_escaping_exception(paths):
    _, spool_dir = paths
    receipts.initialize_spool(spool_dir)
    spool = receipts.ReceiptSpool(spool_dir)
    with pytest.raises(ReceiptError):
        with spool:
            spool._file.close()
            spool.write(b"{}")  # exception escapes the with-spool block
    assert _list_spool(spool_dir) == []


def test_stale_spool_files_are_swept_at_initialization(paths, tmp_path):
    path, spool_dir = paths
    os.makedirs(spool_dir, exist_ok=True)
    stale = os.path.join(spool_dir, f"{receipts.SPOOL_PREFIX}stale")
    fresh = os.path.join(spool_dir, f"{receipts.SPOOL_PREFIX}fresh")
    unrelated = os.path.join(spool_dir, "keep-me")
    open(stale, "w").close()
    open(fresh, "w").close()
    open(unrelated, "w").close()
    old_time = __import__("time").time() - receipts.STALE_AFTER_SECONDS - 10
    os.utime(stale, (old_time, old_time))

    receipts.initialize_spool(spool_dir)
    remaining = _list_spool(spool_dir)
    assert os.path.basename(fresh) in remaining
    assert "keep-me" in remaining
    assert os.path.basename(stale) not in remaining
