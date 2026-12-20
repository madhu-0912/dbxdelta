"""Coarse performance checks. Bounds are generous; they catch regressions in
how the work scales, not small slowdowns."""

from __future__ import annotations

import time

from conftest import FakeDropbox
from dbxdelta import pull


def test_many_small_files_then_a_quiet_incremental_run(tmp_path):
    dbx = FakeDropbox(page_size=500)
    for index in range(3000):
        dbx.put(f"/R/d{index % 30:02}/f{index:05}.csv", b"row,%d\n" % index)

    started = time.perf_counter()
    first = pull(dbx, "/R", tmp_path)
    first_seconds = time.perf_counter() - started

    dbx.downloads.clear()
    started = time.perf_counter()
    second = pull(dbx, "/R", tmp_path)
    second_seconds = time.perf_counter() - started

    assert first.counts["added"] == 3000
    assert first_seconds < 30
    assert second.entries == []
    assert dbx.downloads == []
    assert second_seconds < 2


def test_one_change_among_many_files_costs_one_download(tmp_path):
    dbx = FakeDropbox(page_size=500)
    for index in range(2000):
        dbx.put(f"/R/f{index:05}.csv", b"x")
    pull(dbx, "/R", tmp_path)
    dbx.downloads.clear()
    dbx.put("/R/f00042.csv", b"changed")

    started = time.perf_counter()
    result = pull(dbx, "/R", tmp_path)

    assert dbx.downloads == ["/r/f00042.csv"]
    assert result.counts["modified"] == 1
    assert time.perf_counter() - started < 2


def test_deleting_many_files_does_not_rescan_the_index_each_time(tmp_path):
    dbx = FakeDropbox(page_size=2000)
    for index in range(4000):
        dbx.put(f"/R/f{index:05}.csv", b"x")
    pull(dbx, "/R", tmp_path)
    for index in range(4000):
        dbx.remove(f"/R/f{index:05}.csv")

    started = time.perf_counter()
    result = pull(dbx, "/R", tmp_path)

    assert result.counts["deleted"] == 4000
    assert time.perf_counter() - started < 5


def test_parallel_transfers_beat_sequential_on_slow_links(tmp_path):
    def timed(workers: int) -> float:
        dbx = FakeDropbox()
        dbx.latency = 0.02
        for index in range(40):
            dbx.put(f"/R/f{index:02}.csv", b"x" * 64)
        started = time.perf_counter()
        pull(dbx, "/R", tmp_path / f"w{workers}", workers=workers)
        return time.perf_counter() - started

    sequential, parallel = timed(1), timed(8)

    assert parallel < sequential * 0.6
