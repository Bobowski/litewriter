import asyncio
import logging
import threading
import time
from collections.abc import Callable
from itertools import pairwise
from pathlib import Path
from typing import cast

import apsw
import pytest

from conftest import SCHEMA, boom, insert, one_batch
from litewriter import LiteWriter, QueryError, StateError, Tx
from litewriter.watch import Tracker


def test_hz(tmp_path: Path) -> None:
    paced = LiteWriter(tmp_path / "a.sqlite3", hz=50)
    assert paced.hz == 50
    paced.hz = 0
    assert paced.hz == 0
    with pytest.raises(QueryError, match="hz"):
        paced.hz = -1
    with pytest.raises(QueryError, match="hz"):
        LiteWriter(tmp_path / "b.sqlite3", hz=-5)


async def test_awaited_writes_skip_the_pace(tmp_path: Path) -> None:
    async with LiteWriter(tmp_path / "t.sqlite3", hz=10, schema=SCHEMA) as db:
        start = time.monotonic()
        for i in range(5):
            await db.write(insert, f"row {i}")
        # Paced, five writes would take four periods: 0.4 s.
        assert time.monotonic() - start < 0.2


def test_a_waiting_write_keeps_the_pace(tmp_path: Path) -> None:
    holding = threading.Event()
    release = threading.Event()

    def hold(_tx: object) -> None:
        holding.set()
        release.wait(timeout=2)

    with LiteWriter(tmp_path / "t.sqlite3", hz=10, schema=SCHEMA) as db:
        db.push(hold)
        assert holding.wait(2)
        held = time.monotonic()
        waiting = db.submit(insert, "after")
        release.set()
        waiting.result(timeout=2)
        # The write waited behind a commit, so it waits out the period.
        assert time.monotonic() - held >= 0.08


def test_start_required(tmp_path: Path) -> None:
    writer = LiteWriter(tmp_path / "t.sqlite3", hz=0)
    with pytest.raises(StateError, match="start"):
        writer.submit(insert, "x")
    with pytest.raises(StateError, match="start"):
        writer.push(insert, "x")
    writer.close()


async def test_write_needs_start(tmp_path: Path) -> None:
    writer = LiteWriter(tmp_path / "t.sqlite3", hz=0)
    with pytest.raises(StateError, match="start"):
        await writer.write(insert, "x")
    await asyncio.to_thread(writer.close)


async def test_write_returns_after_commit(db: LiteWriter) -> None:
    row_id = await db.write(insert, "hi")
    assert db.query("SELECT body FROM t WHERE id = :id", id=row_id) == [("hi",)]


async def test_a_failing_job_rolls_back_and_siblings_commit(db: LiteWriter) -> None:
    """B fails; A and C are on disk before B's await raises."""
    async with one_batch(db):
        fa = asyncio.create_task(db.write(insert, "A"))
        fb = asyncio.create_task(db.write(boom, "nope"))
        fc = asyncio.create_task(db.write(insert, "C"))

    a = await fa
    c = await fc
    with pytest.raises(ValueError, match="nope"):
        await fb

    bodies = [row[0] for row in db.query("SELECT body FROM t ORDER BY id")]
    assert bodies == ["A", "C"]
    assert a != c


async def test_a_failure_inside_a_job_keeps_its_own_writes_out(
    db: LiteWriter,
) -> None:
    def bad(tx: Tx) -> None:
        tx.execute("INSERT INTO t(body) VALUES ('gone')")
        raise ValueError("halfway")

    async with one_batch(db):
        fa = asyncio.create_task(db.write(insert, "kept"))
        fb = asyncio.create_task(db.write(bad))

    await fa
    with pytest.raises(ValueError, match="halfway"):
        await fb
    assert db.query("SELECT body FROM t") == [("kept",)]


def test_push_errors_after_commit(tmp_path: Path) -> None:
    errors: list[BaseException] = []

    def on_error(exc: BaseException) -> None:
        errors.append(exc)

    writer = LiteWriter(tmp_path / "p.sqlite3", hz=0, schema=SCHEMA, on_error=on_error)
    writer.start()
    writer.push(insert, "ok")
    writer.push(boom, "late")
    # A submit after the pushes commits no earlier than them.
    writer.submit(insert, "fine").result(timeout=2)
    count = writer.value("SELECT count(*) FROM t")
    writer.close()
    assert count == 2
    assert len(errors) == 1
    assert isinstance(errors[0], ValueError)
    assert "late" in str(errors[0])


def test_push_failure_logs_by_default(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    writer = LiteWriter(tmp_path / "p.sqlite3", hz=0, schema=SCHEMA)
    writer.start()
    with caplog.at_level(logging.ERROR, logger="litewriter"):
        writer.push(boom, "kaput")
        writer.submit(insert, "done").result(timeout=2)
    writer.close()
    assert any(
        record.name == "litewriter"
        and record.message == "push failed"
        and record.exc_info
        and isinstance(record.exc_info[1], ValueError)
        for record in caplog.records
    )


def test_submit_from_two_threads(db: LiteWriter) -> None:
    ids: list[int] = []
    lock = threading.Lock()

    def worker(label: str) -> None:
        row_id = db.submit(insert, label).result(timeout=1.0)
        with lock:
            ids.append(row_id)

    threads = [
        threading.Thread(target=worker, args=("t1",)),
        threading.Thread(target=worker, args=("t2",)),
    ]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=1.0)
    assert len(ids) == 2
    assert db.value("SELECT count(*) FROM t") == 2


async def test_submit_result_refuses_to_block_the_loop(db: LiteWriter) -> None:
    async with one_batch(db):
        future = db.submit(insert, "held")
        with pytest.raises(StateError, match="event loop"):
            future.result()
    assert await asyncio.to_thread(future.result, 2) > 0


async def test_a_done_future_returns_on_the_loop(db: LiteWriter) -> None:
    future = db.submit(insert, "settled")
    await asyncio.to_thread(future.result, 2)
    assert future.result() > 0


def test_result_blocks_a_plain_thread(db: LiteWriter) -> None:
    box: list[int] = []

    def wait() -> None:
        box.append(db.submit(insert, "x").result(timeout=2))

    thread = threading.Thread(target=wait)
    thread.start()
    thread.join(timeout=2)
    assert not thread.is_alive()
    assert len(box) == 1


async def test_two_loops(db: LiteWriter) -> None:
    results: list[int] = []

    def run_other() -> None:
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        try:
            results.append(loop.run_until_complete(db.write(insert, "loop-b")))
        finally:
            loop.close()

    thread = threading.Thread(target=run_other)
    thread.start()
    here = await db.write(insert, "loop-a")
    thread.join(timeout=1.0)
    assert here > 0
    assert len(results) == 1
    assert db.value("SELECT count(*) FROM t") == 2


def test_reads_on_other_threads_see_commits(db: LiteWriter) -> None:
    db.submit(insert, "a").result(timeout=1.0)
    barrier = threading.Barrier(2)
    errors: list[BaseException] = []

    def work() -> None:
        try:
            barrier.wait(timeout=2)
            for _ in range(20):
                assert db.query("SELECT body FROM t ORDER BY id")[0] == ("a",)
        except BaseException as exc:
            errors.append(exc)

    threads = [threading.Thread(target=work) for _ in range(2)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert errors == []


def test_reads_and_writes_from_many_threads(db: LiteWriter) -> None:
    errors: list[BaseException] = []

    def write_rows(label: str) -> None:
        try:
            for i in range(40):
                db.submit(insert, f"{label}-{i}").result()
        except BaseException as exc:
            errors.append(exc)

    def read_rows() -> None:
        try:
            for _ in range(40):
                assert db.value("SELECT count(*) FROM t") >= 0
        except BaseException as exc:
            errors.append(exc)

    threads = [threading.Thread(target=write_rows, args=(str(n),)) for n in range(4)]
    threads.extend(threading.Thread(target=read_rows) for _ in range(4))
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert errors == []
    assert db.value("SELECT count(*) FROM t") == 160


def test_other_thread_read_after_seal(db: LiteWriter) -> None:
    started = threading.Event()
    release = threading.Event()
    errors: list[BaseException] = []

    def work() -> None:
        try:
            assert db.value("SELECT 1") == 1
            started.set()
            assert release.wait(timeout=2)
            db.value("SELECT 1")
        except BaseException as exc:
            errors.append(exc)

    thread = threading.Thread(target=work)
    thread.start()
    assert started.wait(timeout=2)
    db.close()
    release.set()
    thread.join(timeout=2)
    assert not thread.is_alive()
    assert len(errors) == 1
    assert isinstance(errors[0], StateError)
    assert "closed" in str(errors[0])


def test_reads_fail_after_close(db: LiteWriter) -> None:
    db.close()
    with pytest.raises(StateError, match="closed"):
        db.query("SELECT 1")


def test_writes_fail_after_close(db: LiteWriter) -> None:
    db.close()
    with pytest.raises(StateError, match="closed"):
        db.submit(insert, "x")


def test_busy_timeout_is_seconds(tmp_path: Path) -> None:
    db = LiteWriter(tmp_path / "busy.sqlite3", busy_timeout=2)
    db.start()
    assert db.value("PRAGMA busy_timeout") == 2000
    db.close()


def test_busy_timeout_rejects_a_negative(tmp_path: Path) -> None:
    with pytest.raises(QueryError, match="busy_timeout"):
        LiteWriter(tmp_path / "busy.sqlite3", busy_timeout=-1)


def test_close_folds_the_wal(tmp_path: Path) -> None:
    path = tmp_path / "fold.sqlite3"
    db = LiteWriter(path, schema=SCHEMA)
    db.start()
    db.submit(insert, "kept").result(timeout=2)
    db.close()
    wal = path.with_name(path.name + "-wal")
    assert not wal.exists() or wal.stat().st_size == 0
    reader = LiteWriter(path)
    assert reader.value("SELECT body FROM t") == "kept"
    reader.close()


def test_the_wal_shrinks_after_a_large_batch(db: LiteWriter) -> None:
    """One large batch must not leave a WAL of its size until close.

    A long-running app commits a large batch now and then. After the next
    checkpoint the WAL starts over, and its file shrinks back.
    """
    limit = 16 * 1024 * 1024  # litewriter.connect.WAL_LIMIT_BYTES

    def big(tx: Tx) -> None:
        for _ in range(3000):
            tx.execute("INSERT INTO t(body) VALUES (hex(randomblob(10000)))")

    db.submit(big).result(timeout=30)
    wal = db.path.with_name(db.path.name + "-wal")
    assert wal.stat().st_size > 2 * limit
    for index in range(2000):
        db.submit(insert, str(index)).result(timeout=2)
    assert wal.stat().st_size <= limit


def test_close_folds_a_wal_written_before_start(tmp_path: Path) -> None:
    path = tmp_path / "early.sqlite3"
    db = LiteWriter(path, schema=SCHEMA)
    db.close()
    wal = path.with_name(path.name + "-wal")
    assert not wal.exists() or wal.stat().st_size == 0


def test_schema_string_creates_the_tables(tmp_path: Path) -> None:
    path = tmp_path / "s.sqlite3"
    db = LiteWriter(
        path,
        schema="CREATE TABLE a(id INTEGER); CREATE TABLE b(id INTEGER);",
    )
    db.start()
    names = [
        row[0]
        for row in db.query(
            "SELECT name FROM sqlite_master WHERE type = 'table' ORDER BY name"
        )
    ]
    db.close()
    assert names == ["a", "b"]
    assert path.exists()


def test_schema_callable_gets_a_tx(tmp_path: Path) -> None:
    def make(tx: Tx) -> None:
        tx.execute("CREATE TABLE w(id INTEGER PRIMARY KEY, x TEXT)")
        tx.execute("INSERT INTO w(x) VALUES ('seed')")

    db = LiteWriter(tmp_path / "s.sqlite3", schema=make)
    db.start()
    assert db.value("SELECT x FROM w") == "seed"
    db.close()


def test_a_failing_schema_stays_stopped(tmp_path: Path) -> None:
    path = tmp_path / "s.sqlite3"
    db = LiteWriter(path, schema="CREATE TABLE broken(", claim=1)
    with pytest.raises(StateError, match="schema failed"):
        db.start()
    with pytest.raises(StateError, match="start"):
        db.submit(insert, "x")
    # The claim was released: another writer can take it.
    other = LiteWriter(path, claim=0, schema=SCHEMA)
    other.start()
    other.close()


def test_hz_caps_commit_rate_under_load(tmp_path: Path) -> None:
    writer = LiteWriter(tmp_path / "hz.sqlite3", hz=50, schema=SCHEMA)
    writer.start()
    # The first commit opens the file. Later commits show the floor.
    writer.submit(insert, "warm").result(timeout=2.0)
    ticks: list[float] = []
    done = threading.Event()

    def ticked(tx: Tx, n: int) -> int:
        # Each write queues the next one, so a write always waits when
        # its batch commits.
        ticks.append(time.monotonic())
        if n < 4:
            writer.push(ticked, n + 1)
        else:
            done.set()
        return insert(tx, str(n))

    writer.push(ticked, 0)
    assert done.wait(2.0)
    writer.close()
    gaps = [b - a for a, b in pairwise(ticks)]
    # 50 Hz leaves about 20 ms between batch starts while a write waits.
    # A slow file system adds time, so assert the lower bound only.
    assert len(gaps) == 4
    assert min(gaps) >= 0.015


def test_the_writer_thread_is_named(tmp_path: Path) -> None:
    db = LiteWriter(tmp_path / "n.sqlite3", schema=SCHEMA)
    db.start()
    try:
        names = [t.name for t in threading.enumerate()]
        assert "litewriter" in names
    finally:
        db.close()


def test_underscore_kwargs_reach_the_write_function(db: LiteWriter) -> None:
    def flag(_tx: Tx, _flag: bool = False) -> bool:
        return _flag

    assert db.submit(flag, _flag=True).result(timeout=1.0) is True


async def test_underscore_kwargs_reach_an_async_write(db: LiteWriter) -> None:
    def flag(_tx: Tx, _flag: bool = False) -> bool:
        return _flag

    assert await db.write(flag, _flag=True) is True


async def test_gather_many_writes(db: LiteWriter) -> None:
    ids = await asyncio.gather(*(db.write(insert, str(i)) for i in range(16)))
    assert len(set(ids)) == 16
    assert db.value("SELECT count(*) FROM t") == 16


def commit_now(tx: Tx) -> None:
    tx.execute("COMMIT")


def end_now(tx: Tx) -> None:
    tx.execute("END")


def rollback_then_write(tx: Tx) -> None:
    tx.execute("ROLLBACK")
    tx.execute("INSERT INTO t(body) VALUES ('sneak')")


ROLLBACK_SCHEMA = """
CREATE TABLE IF NOT EXISTS u(id INTEGER PRIMARY KEY, v TEXT UNIQUE ON CONFLICT ROLLBACK);
CREATE TABLE IF NOT EXISTS g(x);
CREATE TRIGGER IF NOT EXISTS gr BEFORE INSERT ON g
BEGIN SELECT RAISE(ROLLBACK, 'trigger says no'); END;
"""


def trigger_rollback(tx: Tx) -> None:
    tx.execute(ROLLBACK_SCHEMA)
    tx.execute("INSERT INTO g VALUES (1)")


def unique_rollback(tx: Tx) -> None:
    tx.execute(ROLLBACK_SCHEMA)
    tx.execute("INSERT INTO u(v) VALUES ('a')")
    tx.execute("INSERT INTO u(v) VALUES ('a')")


def insert_or_rollback(tx: Tx) -> None:
    tx.execute("INSERT OR ROLLBACK INTO t(id, body) VALUES (1, 'x'), (1, 'y')")


@pytest.mark.parametrize(
    "job",
    [
        commit_now,
        end_now,
        rollback_then_write,
        trigger_rollback,
        unique_rollback,
        insert_or_rollback,
    ],
)
async def test_a_write_cannot_end_the_transaction(
    db: LiteWriter, job: Callable[[Tx], None]
) -> None:
    async with one_batch(db):
        first = asyncio.create_task(db.write(insert, "a"))
        middle = asyncio.create_task(db.write(job))
        last = asyncio.create_task(db.write(insert, "b"))
    for task in (first, middle, last):
        with pytest.raises(StateError, match="ended the transaction"):
            await task
    assert db.value("SELECT count(*) FROM t") == 0
    await db.write(insert, "after")
    assert db.value("SELECT count(*) FROM t") == 1


def cap_pages(tx: Tx, extra: int) -> None:
    pages = tx.value("PRAGMA page_count")
    tx.execute(f"PRAGMA max_page_count={pages + extra}")


def insert_big(tx: Tx) -> None:
    tx.execute("INSERT INTO t(body) VALUES (hex(randomblob(500000)))")


async def test_a_full_disk_reports_the_sqlite_error(db: LiteWriter) -> None:
    """SQLite rolls back the whole batch on SQLITE_FULL; callers see FullError.

    The write function did not end the transaction, so the callers get
    the SQLite error, not the StateError about BEGIN and COMMIT.
    """
    await db.write(cap_pages, 2)
    async with one_batch(db):
        first = asyncio.create_task(db.write(insert, "a"))
        middle = asyncio.create_task(db.write(insert_big))
        last = asyncio.create_task(db.write(insert, "b"))
    for task in (first, middle, last):
        with pytest.raises(apsw.FullError):
            await task
    assert db.value("SELECT count(*) FROM t") == 0
    await db.write(cap_pages, 100_000)
    await db.write(insert, "after")
    assert db.value("SELECT count(*) FROM t") == 1


async def test_a_schema_version_failure_fails_only_that_batch(
    db: LiteWriter, monkeypatch: pytest.MonkeyPatch
) -> None:
    calls = 0
    real = LiteWriter._schema_version

    def once(self: LiteWriter, write: apsw.Connection) -> tuple[int, int]:
        nonlocal calls
        calls += 1
        if calls == 1:
            raise RuntimeError("schema_version broke")
        return real(self, write)

    monkeypatch.setattr(LiteWriter, "_schema_version", once)
    async with db.watch("SELECT count(*) FROM t"):
        with pytest.raises(RuntimeError, match="schema_version broke"):
            await db.write(insert, "x")
        await db.write(insert, "y")
    assert db.value("SELECT count(*) FROM t") == 1


async def test_an_untraced_batch_skips_the_schema_check(
    db: LiteWriter, monkeypatch: pytest.MonkeyPatch
) -> None:
    calls = 0
    real = LiteWriter._schema_version

    def counted(self: LiteWriter, write: apsw.Connection) -> tuple[int, int]:
        nonlocal calls
        calls += 1
        return real(self, write)

    monkeypatch.setattr(LiteWriter, "_schema_version", counted)
    await db.write(insert, "x")
    assert calls == 0
    async with db.watch("SELECT count(*) FROM t"):
        await db.write(insert, "y")
        assert calls == 2
    await db.write(insert, "z")
    assert calls == 2


async def test_a_watch_notify_failure_still_settles(
    db: LiteWriter,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    def broke(*_args: object, **_kwargs: object) -> None:
        raise RuntimeError("notify broke")

    monkeypatch.setattr(Tracker, "notify", broke)
    with caplog.at_level(logging.ERROR, logger="litewriter"):
        row_id = await db.write(insert, "x")
    assert row_id > 0
    assert any(
        record.name == "litewriter" and "watch" in record.message
        for record in caplog.records
    )


async def test_a_write_cancelled_before_it_runs_is_skipped(
    db: LiteWriter,
) -> None:
    async with one_batch(db):
        task = asyncio.create_task(db.write(insert, "555"))
        await asyncio.sleep(0)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
    assert db.value("SELECT count(*) FROM t WHERE body = '555'") == 0


def test_a_submit_cancelled_while_queued_never_runs(db: LiteWriter) -> None:
    entered = threading.Event()
    release = threading.Event()

    def hold(_tx: Tx) -> None:
        entered.set()
        release.wait(timeout=2.0)

    blocker = db.submit(hold)
    assert entered.wait(timeout=2.0)
    queued = db.submit(insert, "777")
    assert queued.cancel()
    release.set()
    blocker.result(timeout=2.0)
    assert db.value("SELECT count(*) FROM t WHERE body = '777'") == 0
    ran = db.submit(insert, "ok")
    assert ran.result(timeout=2.0) > 0
    assert not ran.cancel()


async def test_submit_exception_refuses_to_block_the_loop(
    db: LiteWriter,
) -> None:
    async with one_batch(db):
        future = db.submit(insert, "held")
        with pytest.raises(StateError, match="event loop"):
            future.exception()
    assert await asyncio.to_thread(future.result, 2.0) > 0


def test_a_schema_string_runs_every_statement(tmp_path: Path) -> None:
    db = LiteWriter(tmp_path / "s.sqlite3", schema="SELECT 1; CREATE TABLE z(a)")
    db.start()
    assert db.value("SELECT count(*) FROM z") == 0
    db.close()


def test_close_closes_idle_reads_on_other_threads(tmp_path: Path) -> None:
    path = tmp_path / "r.sqlite3"
    db = LiteWriter(
        path,
        hz=0,
        schema="CREATE TABLE IF NOT EXISTS t"
        "(id INTEGER PRIMARY KEY, body TEXT NOT NULL) STRICT",
    )
    db.start()
    db.submit(insert, "one").result(timeout=2.0)
    ready = threading.Event()
    hold = threading.Event()
    seen: list[int] = []

    def helper() -> None:
        seen.append(db.value("SELECT count(*) FROM t"))
        ready.set()
        hold.wait(timeout=5.0)
        seen.append(db.value("SELECT count(*) FROM t"))

    thread = threading.Thread(target=helper)
    thread.start()
    assert ready.wait(timeout=2.0)
    db.close()
    wal = path.with_name(path.name + "-wal")
    assert not wal.exists() or wal.stat().st_size == 0
    db.start()
    db.submit(insert, "two").result(timeout=2.0)
    hold.set()
    thread.join(timeout=5.0)
    assert seen == [1, 2]
    db.close()


def test_close_inside_a_write_function_fails(db: LiteWriter) -> None:
    def closer(_tx: Tx) -> None:
        db.close()

    with pytest.raises(StateError, match="inside a write"):
        db.submit(closer).result(timeout=2.0)
    db.submit(insert, "x").result(timeout=2.0)
    assert db.value("SELECT count(*) FROM t") == 1


def test_submit_result_inside_a_write_raises(db: LiteWriter) -> None:
    def inner(_tx: Tx) -> int:
        return 1

    def outer(_tx: Tx) -> int:
        return db.submit(inner).result(timeout=2)

    with pytest.raises(StateError, match="block a writer thread"):
        db.submit(outer).result(timeout=2)
    db.submit(insert, "ok").result(timeout=2)
    assert db.value("SELECT count(*) FROM t") == 1


def test_submit_exception_inside_a_write_raises(db: LiteWriter) -> None:
    def outer(_tx: Tx) -> None:
        db.submit(insert, "x").exception(timeout=2)

    with pytest.raises(StateError, match="block a writer thread"):
        db.submit(outer).result(timeout=2)


async def test_an_async_write_function_raises(db: LiteWriter) -> None:
    async def add(tx: Tx) -> int:
        return tx.value("SELECT 1")

    with pytest.raises(QueryError, match="async def"):
        await db.write(add)  # pyrefly: ignore[unused-coroutine]
    with pytest.raises(QueryError, match="async def"):
        db.submit(add)
    with pytest.raises(QueryError, match="async def"):
        db.push(add)
    await db.write(insert, "x")
    assert db.value("SELECT count(*) FROM t") == 1


async def test_a_write_returning_a_coroutine_fails_only_that_caller(
    db: LiteWriter,
) -> None:
    import gc
    import warnings

    async def coro() -> int:
        return 1

    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        async with one_batch(db):
            good = asyncio.create_task(db.write(insert, "kept"))
            bad = asyncio.create_task(db.write(lambda _tx: coro()))
        await good
        with pytest.raises(QueryError, match="async def"):
            await bad  # pyrefly: ignore[unused-coroutine]
        gc.collect()
    assert db.value("SELECT count(*) FROM t") == 1
    assert not [
        warning for warning in caught if issubclass(warning.category, RuntimeWarning)
    ]


def test_a_slow_schema_still_starts(tmp_path: Path) -> None:
    """A schema slower than the old 5 s deadline still starts once."""

    def slow(tx: Tx) -> None:
        tx.execute("CREATE TABLE IF NOT EXISTS t(id INTEGER PRIMARY KEY)")
        time.sleep(5.5)

    db = LiteWriter(tmp_path / "slow.sqlite3", schema=slow, hz=0)
    db.start()
    assert sum(t.name == "litewriter" for t in threading.enumerate()) == 1

    def add(tx: Tx) -> None:
        tx.execute("INSERT INTO t VALUES (1)")

    db.submit(add).result(timeout=2.0)
    assert db.value("SELECT count(*) FROM t") == 1
    db.close()
    assert not any(t.name == "litewriter" for t in threading.enumerate())


def test_start_fails_when_the_writer_thread_dies(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(LiteWriter, "_run", lambda _self: None)
    db = LiteWriter(tmp_path / "t.sqlite3")
    with pytest.raises(StateError, match="exited before it was ready"):
        db.start()
    assert db._thread is None
    db.close()


def test_db_reads_inside_a_write_raise(db: LiteWriter) -> None:
    def peek(_tx: Tx) -> None:
        db.query("SELECT count(*) FROM t")

    with pytest.raises(StateError, match="read with tx"):
        db.submit(peek).result(timeout=2)


def test_db_value_inside_a_write_raises(db: LiteWriter) -> None:
    def peek(_tx: Tx) -> None:
        db.value("SELECT 1")

    with pytest.raises(StateError, match="read with tx"):
        db.submit(peek).result(timeout=2)


def test_db_snapshot_inside_a_write_raises(db: LiteWriter) -> None:
    def peek(_tx: Tx) -> None:
        with db.snapshot():
            pass

    with pytest.raises(StateError, match="read with tx"):
        db.submit(peek).result(timeout=2)


def test_submit_rejects_a_non_function(db: LiteWriter) -> None:
    with pytest.raises(QueryError, match="a write is a function"):
        db.submit(cast("Callable[[Tx], None]", 42))


def test_into_must_be_callable(db: LiteWriter) -> None:
    with pytest.raises(QueryError, match="into builds a row"):
        db.query("SELECT 1", cast("Callable[..., tuple]", 5))


def test_tx_stays_on_the_writer_thread(db: LiteWriter) -> None:
    kept: list[Tx] = []

    def grab(tx: Tx) -> None:
        kept.append(tx)

    db.submit(grab).result(timeout=2)
    with pytest.raises(StateError, match="writer thread"):
        kept[0].execute("SELECT 1")
    with pytest.raises(StateError, match="writer thread"):
        kept[0].last_insert_rowid()


def test_close_does_not_wait_out_the_pace(tmp_path: Path) -> None:
    slow = LiteWriter(tmp_path / "slow.sqlite3", hz=1, schema=SCHEMA)
    slow.start()
    slow.submit(insert, "x").result(timeout=2)
    started = time.monotonic()
    slow.close()
    assert time.monotonic() - started < 0.5


async def test_close_on_a_loop_raises(db: LiteWriter) -> None:
    with pytest.raises(StateError, match="block the event loop"):
        db.close()


async def test_aclose_closes_on_a_worker_thread(tmp_path: Path) -> None:
    writer = LiteWriter(tmp_path / "t.sqlite3", schema="CREATE TABLE t (v INTEGER);")
    writer.start()
    await writer.aclose()
    with pytest.raises(StateError):
        await writer.write(lambda tx: tx.execute("INSERT INTO t VALUES (1)"))


async def test_start_with_a_claim_wait_refuses_the_loop(tmp_path: Path) -> None:
    writer = LiteWriter(tmp_path / "t.sqlite3", claim=30)
    with pytest.raises(StateError, match="block the event loop"):
        writer.start()


def test_a_closed_caller_loop_does_not_fail_its_batch(tmp_path: Path) -> None:
    """A caller loop that closed before the commit does not touch the batch.

    That task still awaits its write when the loop closes. The writer
    drops that one result. The other writes of the batch committed, so
    their callers get their own results, not the closed loop's error.
    """
    errors: list[BaseException] = []
    db = LiteWriter(tmp_path / "t.sqlite3", hz=0, schema=SCHEMA, on_error=errors.append)
    db.start()
    holding = threading.Event()
    release = threading.Event()

    def hold(_tx: Tx) -> None:
        holding.set()
        release.wait(timeout=2)

    try:
        blocker = db.submit(hold)
        assert holding.wait(2)
        loop = asyncio.new_event_loop()
        task = loop.create_task(db.write(insert, "orphan"))
        loop.run_until_complete(asyncio.sleep(0))
        # Close the loop with the task still pending: no cancel reaches it.
        loop.close()
        sibling = db.submit(insert, "sibling")
        db.push(insert, "pushed")
        release.set()
        blocker.result(timeout=2)
        assert sibling.result(timeout=2) == 2
        assert db.submit(insert, "after").result(timeout=2) == 4
        rows = db.query("SELECT body FROM t ORDER BY id")
    finally:
        release.set()
        db.close()
    assert errors == []
    assert not task.done()
    assert rows == [("orphan",), ("sibling",), ("pushed",), ("after",)]


def test_a_future_settled_by_its_caller_keeps_the_writer(db: LiteWriter) -> None:
    """A caller that sets its own submit future does not stop the writer.

    The writer still runs that write, as it does for an asyncio future
    that is done but not cancelled. Later writes keep working.
    """
    holding = threading.Event()
    release = threading.Event()

    def hold(_tx: Tx) -> None:
        holding.set()
        release.wait(timeout=2)

    blocker = db.submit(hold)
    assert holding.wait(2)
    mine = db.submit(insert, "mine")
    mine.set_result(0)
    release.set()
    blocker.result(timeout=2)
    assert db.submit(insert, "after").result(timeout=2) == 2
    assert mine.result() == 0


def test_a_failed_writer_thread_fails_writes_instead_of_hanging(
    db: LiteWriter, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """An internal error that ends the writer thread fails the waiting writes.

    Before, the thread died, and every later write waited forever.
    """
    from litewriter.inbox import Job

    def broken(_job: Job) -> bool:
        raise RuntimeError("internal")

    monkeypatch.setattr(Job, "claim", broken)
    first = db.submit(insert, "a")
    with pytest.raises(StateError, match="writer thread failed"):
        first.result(timeout=2)
    with pytest.raises(StateError):
        db.submit(insert, "b").result(timeout=2)
    assert "writer thread failed" in caplog.text


def test_a_failing_into_does_not_pin_the_read_view(db: LiteWriter) -> None:
    """An ``into`` that raises mid-rows must not leave a read open.

    The half-read statement held this thread's read transaction while
    the exception lived (a log handler or an error tracker keeps it).
    Every later read on the thread saw the old data.
    """
    for body in ("a", "b", "c"):
        db.submit(insert, body).result(timeout=2)

    def bad(*_row: object) -> object:
        raise ValueError("bad row")

    with pytest.raises(ValueError, match="bad row") as kept:
        db.query("SELECT id, body FROM t", bad)
    db.submit(insert, "d").result(timeout=2)
    assert db.value("SELECT count(*) FROM t") == 4
    assert kept.value is not None


def test_add_column_adds_once(db: LiteWriter) -> None:
    def migrate(tx: Tx) -> list[bool]:
        return [
            tx.add_column("t", "due", "TEXT NOT NULL DEFAULT ''"),
            tx.add_column("t", "DUE", "TEXT"),
            tx.add_column("t", "size", "INTEGER AS (length(body)) VIRTUAL"),
            tx.add_column("t", "size", "INTEGER AS (length(body)) VIRTUAL"),
            tx.add_column("t", "note", "ANY"),
        ]

    db.submit(insert, "abc").result(timeout=2)
    assert db.submit(migrate).result(timeout=2) == [True, False, True, False, True]
    assert db.one("SELECT due, size, note FROM t") == ("", 3, None)


def test_add_column_quotes_the_names(db: LiteWriter) -> None:
    def odd(tx: Tx) -> bool:
        return tx.add_column("t", 'a"b; DROP TABLE t', "TEXT")

    assert db.submit(odd).result(timeout=2) is True
    assert db.value("SELECT count(*) FROM t") == 0
    with pytest.raises(QueryError, match="no such table"):
        db.submit(lambda tx: tx.add_column("nope", "x")).result(timeout=2)


def test_add_column_compares_names_as_sqlite_does(db: LiteWriter) -> None:
    """SQLite folds ASCII letters only: "é" is not "É", "straße" not "STRASSE"."""

    def migrate(tx: Tx) -> list[bool]:
        tx.execute('ALTER TABLE t ADD COLUMN "É" TEXT')
        tx.execute('ALTER TABLE t ADD COLUMN "STRASSE" TEXT')
        return [
            tx.add_column("t", "é", "TEXT"),
            tx.add_column("t", "straße", "TEXT"),
            tx.add_column("t", "BODY", "TEXT"),
        ]

    assert db.submit(migrate).result(timeout=2) == [True, True, False]
    names = db.query("SELECT name FROM pragma_table_xinfo('t')", str)
    assert {"é", "straße"} <= set(names)


def test_add_column_errors_are_query_errors(db: LiteWriter) -> None:
    db.submit(insert, "row").result(timeout=2)
    db.submit(lambda tx: tx.execute("CREATE VIEW v AS SELECT id FROM t")).result(
        timeout=2
    )
    cases = [
        (("v", "x", "TEXT"), "plain table"),
        (("nope", "x", "TEXT"), "no such table"),
        (("t", "nn", "TEXT NOT NULL"), "refused"),
        (("t", "inj", "TEXT; CREATE TABLE pwned(x)"), "one column"),
    ]
    for args, message in cases:
        with pytest.raises(QueryError, match=message):
            db.submit(lambda tx, a=args: tx.add_column(*a)).result(timeout=2)
    tables = db.query("SELECT name FROM sqlite_schema WHERE type = 'table'", str)
    assert "pwned" not in tables
    names = db.query("SELECT name FROM pragma_table_xinfo('t')", str)
    assert "inj" not in names
    assert "nn" not in names


def test_add_column_in_a_schema_function(tmp_path: Path) -> None:
    path = tmp_path / "m.sqlite3"
    first = LiteWriter(path, schema=SCHEMA)
    first.start()
    first.submit(insert, "kept").result(timeout=2)
    first.close()

    def schema(tx: Tx) -> None:
        tx.execute(SCHEMA.replace("CREATE TABLE", "CREATE TABLE IF NOT EXISTS"))
        tx.add_column("t", "done", "INTEGER NOT NULL DEFAULT 0")

    for _ in range(2):
        again = LiteWriter(path, schema=schema)
        again.start()
        assert again.one("SELECT body, done FROM t") == ("kept", 0)
        again.close()


def test_failure_reports_a_dead_writer_and_start_clears_it(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from litewriter.inbox import Job

    schema = SCHEMA.replace("CREATE TABLE", "CREATE TABLE IF NOT EXISTS")
    db = LiteWriter(tmp_path / "t.sqlite3", hz=0, schema=schema)
    db.start()
    assert db.failure is None
    real = Job.claim
    calls = {"n": 0}

    def broken_once(job: Job) -> bool:
        calls["n"] += 1
        if calls["n"] == 1:
            raise MemoryError("simulated")
        return real(job)

    monkeypatch.setattr(Job, "claim", broken_once)
    with pytest.raises(StateError, match="writer thread failed"):
        db.submit(insert, "lost").result(timeout=2)
    assert isinstance(db.failure, MemoryError)
    db.close()
    db.start()
    try:
        assert db.failure is None
        assert db.submit(insert, "back").result(timeout=2) == 1
    finally:
        db.close()


def test_the_guard_does_not_fail_a_settled_batch_again(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """An error after a batch committed must not reach that batch's callers.

    The push committed, so ``on_error`` must not see the guard's error
    for it, and the settled submit keeps its result.
    """
    from litewriter.inbox import Inbox

    errors: list[BaseException] = []
    db = LiteWriter(tmp_path / "t.sqlite3", hz=5, schema=SCHEMA, on_error=errors.append)
    db.start()
    holding = threading.Event()
    release = threading.Event()

    def hold(_tx: Tx) -> None:
        holding.set()
        release.wait(timeout=2)

    real = Inbox.waiting
    calls = {"n": 0}

    def broken(inbox: Inbox) -> bool:
        # The first call follows the blocker's batch; the second follows
        # the batch of the push and the submit, after it committed.
        calls["n"] += 1
        if calls["n"] == 2:
            raise RuntimeError("after the commit")
        return real(inbox)

    try:
        blocker = db.submit(hold)
        assert holding.wait(2)
        db.push(insert, "pushed")
        kept = db.submit(insert, "kept")
        monkeypatch.setattr(Inbox, "waiting", broken)
        release.set()
        blocker.result(timeout=2)
        assert kept.result(timeout=2) == 2
        for _ in range(200):
            if "writer thread failed" in caplog.text:
                break
            time.sleep(0.01)
        assert "writer thread failed" in caplog.text
    finally:
        db.close()
    assert errors == []


# The join with t holds a WAL read lock for the whole read.
LONG_READ = (
    "WITH RECURSIVE c(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM c"
    " WHERE i < 8000000) SELECT count(*) FROM c, t"
)


def test_close_does_not_wait_on_a_read_in_another_thread(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    """close() does not stall for the busy timeout behind a running read.

    The read holds the WAL, so the fold cannot finish. close() returns
    at once and logs that the WAL stays; the read still completes.
    """
    db = LiteWriter(tmp_path / "t.sqlite3", hz=0, schema=SCHEMA, busy_timeout=3)
    db.start()
    db.submit(insert, "a").result(timeout=2)
    out: dict[str, object] = {}
    opened = threading.Event()

    def reader() -> None:
        db.value("SELECT 1")
        opened.set()
        out["count"] = db.value(LONG_READ)

    worker = threading.Thread(target=reader)
    worker.start()
    assert opened.wait(2)
    time.sleep(0.3)
    caplog.set_level(logging.INFO, logger="litewriter")
    started = time.monotonic()
    db.close()
    took = time.monotonic() - started
    alive = worker.is_alive()
    worker.join()
    assert took < 1.0
    assert alive, "the read finished before close; make LONG_READ longer"
    assert "WAL was not folded" in caplog.text
    assert out["count"] == 8000000


def test_add_column_accepts_a_trailing_comment(db: LiteWriter) -> None:
    """SQLite accepts a comment after the definition; so does add_column."""

    def migrate(tx: Tx) -> list[bool]:
        return [
            tx.add_column("t", "a", "TEXT; -- why"),
            tx.add_column("t", "b", "TEXT /* why */ ;"),
        ]

    assert db.submit(migrate).result(timeout=2) == [True, True]


def test_a_busy_fold_connection_does_not_fail_close(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """Opening the fold connection can be busy; close() skips the fold and logs.

    Another object's start or last close on the same file made the
    open's pragmas raise BusyError out of close().
    """
    import litewriter.writer as writer_mod

    path = tmp_path / "t.sqlite3"
    db = LiteWriter(path, hz=0, schema=SCHEMA)
    db.start()
    db.submit(insert, "a").result(timeout=2)
    real = writer_mod.connect

    def busy_open(target: str | Path, *, readonly: bool = False, busy_ms: int = 5000):
        if not readonly:
            raise apsw.BusyError("database is locked")
        return real(target, readonly=readonly, busy_ms=busy_ms)

    caplog.set_level(logging.INFO, logger="litewriter")
    monkeypatch.setattr(writer_mod, "connect", busy_open)
    db.close()
    assert "not folded" in caplog.text
