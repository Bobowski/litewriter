"""One process can claim the database file."""

import asyncio
import os
import subprocess
import sys
import threading
import time
from pathlib import Path
from threading import Thread

import pytest

import litewriter.claim as claim_mod
from litewriter import ClaimBusy, LiteWriter, QueryError, StateError, Tx
from litewriter.claim import Claim

SRC = str(Path(__file__).resolve().parent.parent / "src")
SCHEMA = "CREATE TABLE t(id INTEGER PRIMARY KEY, body TEXT NOT NULL) STRICT"

HOLDER = """
import sys
import time
from litewriter import LiteWriter

db = LiteWriter(sys.argv[1], claim=2)
db.start()
print("ok", flush=True)
time.sleep(30)
"""


def _child_env() -> dict[str, str]:
    env = {"PYTHONPATH": SRC, "PATH": ""}
    if sys.platform == "win32":
        env["PATH"] = os.environ.get("PATH", "")
        root = os.environ.get("SYSTEMROOT", "")
        if root:
            env["SYSTEMROOT"] = root
    return env


def _claim_file(path: Path) -> Path:
    return path.with_name(path.name + "-claim")


def test_claim_is_optional(tmp_path: Path) -> None:
    path = tmp_path / "t.sqlite3"
    db = LiteWriter(path, hz=0)
    db.start()
    db.close()
    assert not _claim_file(path).exists()


def test_claim_reports_the_holder_pid(tmp_path: Path) -> None:
    path = tmp_path / "t.sqlite3"
    holder = LiteWriter(path, claim=0)
    holder.start()
    try:
        other = LiteWriter(path, claim=0)
        with pytest.raises(ClaimBusy, match="holds the claim") as caught:
            other.start()
        assert caught.value.context["holder"] == os.getpid()
    finally:
        holder.close()
    other.start()
    other.close()


def test_timeout_zero_tries_exactly_once(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = tmp_path / "t.sqlite3"
    holder = LiteWriter(path, claim=0)
    holder.start()
    tries = 0
    real = claim_mod._try_lock

    def counting(fd: int) -> bool:
        nonlocal tries
        tries += 1
        return real(fd)

    monkeypatch.setattr(claim_mod, "_try_lock", counting)
    with pytest.raises(ClaimBusy):
        LiteWriter(path, claim=0).start()
    assert tries == 1
    holder.close()


def test_a_timed_out_claim_leaves_no_thread(tmp_path: Path) -> None:
    path = tmp_path / "t.sqlite3"
    holder = LiteWriter(path, claim=0)
    holder.start()
    before = threading.active_count()
    with pytest.raises(ClaimBusy):
        LiteWriter(path, claim=0.05).start()
    time.sleep(0.05)
    assert threading.active_count() == before
    holder.close()


def test_a_waiting_claim_ends_with_state_error_on_close(tmp_path: Path) -> None:
    path = tmp_path / "t.sqlite3"
    holder = LiteWriter(path, claim=0)
    holder.start()
    waiter = LiteWriter(path, claim=30)
    box: list[BaseException] = []

    def wait() -> None:
        try:
            waiter.start()
        except BaseException as exc:
            box.append(exc)

    thread = Thread(target=wait)
    thread.start()
    time.sleep(0.05)
    waiter.close()
    thread.join(timeout=2)
    assert not thread.is_alive()
    assert len(box) == 1
    assert isinstance(box[0], StateError)
    holder.close()


def test_async_claim_cancellation_releases_the_fd(tmp_path: Path) -> None:
    path = tmp_path / "t.sqlite3"
    holder = LiteWriter(path, claim=0)
    holder.start()
    waiter = LiteWriter(path, claim=30)

    async def run() -> None:
        task = asyncio.create_task(waiter.__aenter__())
        await asyncio.sleep(0.05)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

    asyncio.run(run())
    assert waiter._claim._fd is None
    holder.close()
    follower = LiteWriter(path, claim=1, schema=SCHEMA)
    follower.start()
    follower.close()


def test_a_negative_timeout_is_rejected(tmp_path: Path) -> None:
    with pytest.raises(QueryError, match="0 or greater"):
        LiteWriter(tmp_path / "t.sqlite3", claim=-1)


def test_claim_close_then_start_again(tmp_path: Path) -> None:
    path = tmp_path / "t.sqlite3"
    db = LiteWriter(path, claim=0, schema=SCHEMA)
    db.start()
    db.close()
    other = LiteWriter(path, claim=0)
    other.start()
    other.close()


def test_failed_start_releases_the_claim(tmp_path: Path) -> None:
    path = tmp_path / "not-a-file.sqlite3"
    path.mkdir()
    db = LiteWriter(path, claim=1)
    with pytest.raises(StateError, match="open the file"):
        db.start()
    # The claim file lock is free even though start failed.
    probe = Claim(path.with_name(path.name + "-claim"))
    assert probe.acquire(0, threading.Event())
    probe.release()


def test_failed_schema_releases_the_claim(tmp_path: Path) -> None:
    path = tmp_path / "s.sqlite3"
    db = LiteWriter(path, claim=1, schema="CREATE TABLE bad(")
    with pytest.raises(StateError, match="schema failed"):
        db.start()
    other = LiteWriter(path, claim=0, schema=SCHEMA)
    other.start()
    other.close()


def test_readers_work_while_the_claim_is_held(tmp_path: Path) -> None:
    path = tmp_path / "t.sqlite3"

    def add(tx: Tx, body: str) -> None:
        tx.execute("INSERT INTO t(body) VALUES (:body)", body=body)

    with LiteWriter(path, hz=0, claim=1, schema=SCHEMA) as db:
        db.submit(add, "a").result()
        reader = LiteWriter(path, hz=0)
        assert reader.value("SELECT count(*) FROM t") == 1
        with pytest.raises(ClaimBusy):
            LiteWriter(path, claim=0).start()


def test_async_with_claims_and_releases(tmp_path: Path) -> None:
    path = tmp_path / "t.sqlite3"

    async def run() -> None:
        async with LiteWriter(path, hz=0, claim=1, schema=SCHEMA):
            with pytest.raises(ClaimBusy):
                LiteWriter(path, claim=0).start()
        follower = LiteWriter(path, claim=0)
        follower.start()
        await asyncio.to_thread(follower.close)

    asyncio.run(run())


def test_a_killed_holder_drops_the_claim(tmp_path: Path) -> None:
    path = tmp_path / "t.sqlite3"
    proc = subprocess.Popen(
        [sys.executable, "-c", HOLDER, str(path)],
        stdout=subprocess.PIPE,
        text=True,
        env=_child_env(),
    )
    try:
        assert proc.stdout is not None
        assert proc.stdout.readline().strip() == "ok"
        proc.kill()
        proc.wait(timeout=5)
        follower = LiteWriter(path, claim=2)
        follower.start()
        follower.close()
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait(timeout=5)


def test_claim_holds_across_release_and_reacquire(tmp_path: Path) -> None:
    path = tmp_path / "t.sqlite3"
    claim = Claim(path.with_name(path.name + "-claim"))
    cancel = threading.Event()
    assert claim.acquire(0, cancel)
    assert claim.held()
    other = Claim(path.with_name(path.name + "-claim"))
    with pytest.raises(ClaimBusy):
        other.acquire(0, cancel)
    claim.release()
    assert not claim.held()
    assert other.acquire(0, cancel)
    other.release()


def test_an_async_claim_wait_ends_on_close(tmp_path: Path) -> None:
    path = tmp_path / "t.sqlite3"
    holder = LiteWriter(path, claim=0)
    holder.start()
    waiter = LiteWriter(path, claim=30)

    async def run() -> None:
        task = asyncio.create_task(waiter.__aenter__())
        await asyncio.sleep(0.05)
        await asyncio.to_thread(waiter.close)
        with pytest.raises(StateError, match="closed"):
            await asyncio.wait_for(task, 2)

    asyncio.run(run())
    holder.close()


def test_a_second_async_acquire_returns_false(tmp_path: Path) -> None:
    path = tmp_path / "t.sqlite3-claim"
    holder = Claim(path)
    assert holder.acquire(0, threading.Event())
    contender = Claim(path)

    async def run() -> None:
        first = asyncio.create_task(contender.aacquire(0.2, threading.Event()))
        await asyncio.sleep(0)
        assert await contender.aacquire(0, threading.Event()) is False
        with pytest.raises(ClaimBusy):
            await first

    asyncio.run(run())
    holder.release()


def test_a_start_during_close_takes_the_claim_again(tmp_path: Path) -> None:
    """close() on one thread and start() on another never leave a claimless writer.

    start() saw the claim still held and waited for the join. close()
    then dropped the claim, and the new writer ran without it, so a
    second process could start a second writer on the file.
    """
    path = tmp_path / "c.sqlite3"
    db = LiteWriter(path, hz=0, schema="CREATE TABLE IF NOT EXISTS t(x)", claim=1)
    db.start()
    holding = threading.Event()
    release = threading.Event()

    def hold(_tx: object) -> None:
        holding.set()
        release.wait(5)

    db.submit(hold)
    assert holding.wait(2)
    closer = threading.Thread(target=db.close)
    closer.start()
    time.sleep(0.1)
    starter = threading.Thread(target=db.start)
    starter.start()
    time.sleep(0.1)
    release.set()
    closer.join(5)
    starter.join(5)
    other = LiteWriter(path, hz=0, claim=0)
    try:
        with pytest.raises(ClaimBusy):
            other.start()
    finally:
        db.close()


def test_a_second_start_keeps_the_running_writers_claim(tmp_path: Path) -> None:
    path = tmp_path / "c.sqlite3"
    db = LiteWriter(path, hz=0, claim=1)
    db.start()
    try:
        with pytest.raises(StateError, match="already started"):
            db.start()
        other = LiteWriter(path, hz=0, claim=0)
        with pytest.raises(ClaimBusy):
            other.start()
    finally:
        db.close()


def test_a_losing_start_never_drops_the_winners_claim(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Two starts around a close: the one that loses must not drop the claim.

    1. S2 calls start() while close() runs: the claim is held, S2 waits.
    2. close() drops the claim.
    3. S3 calls start(), finds the claim free, and takes it.
    4. S2 boots the writer on that claim.
    5. S3 raises "already started" and, before the fix, released the
       claim that S2's writer runs on.
    """
    path = tmp_path / "c.sqlite3"
    db = LiteWriter(path, hz=0, schema="CREATE TABLE IF NOT EXISTS t(x)", claim=1)
    db.start()
    holding = threading.Event()
    release_hold = threading.Event()
    s3_has_claim = threading.Event()
    go3 = threading.Event()
    errors: dict[str, BaseException] = {}

    def hold(_tx: object) -> None:
        holding.set()
        release_hold.wait(5)

    def run_start(name: str) -> None:
        try:
            db.start()
        except BaseException as exc:
            errors[name] = exc

    real_acquire = Claim.acquire
    real_release = Claim.release

    def acquire(self: Claim, timeout: float, cancelled: threading.Event) -> bool:
        took = real_acquire(self, timeout, cancelled)
        if threading.current_thread().name == "S3":
            s3_has_claim.set()
            go3.wait(5)
        return took

    s3 = Thread(target=run_start, args=("S3",), name="S3")

    def release(self: Claim) -> None:
        real_release(self)
        if threading.current_thread().name == "closer" and not s3.is_alive():
            s3.start()  # step 3, between the release and the boot
            s3_has_claim.wait(0.5)

    monkeypatch.setattr(Claim, "acquire", acquire)
    monkeypatch.setattr(Claim, "release", release)
    db.submit(hold)
    assert holding.wait(2)
    closer = Thread(target=db.close, name="closer")
    closer.start()
    time.sleep(0.1)
    s2 = Thread(target=run_start, args=("S2",), name="S2")
    s2.start()  # step 1
    time.sleep(0.1)
    release_hold.set()
    closer.join(5)
    s2.join(5)  # step 4 (or S2 lost the race to S3)
    go3.set()
    s3.join(5)  # step 5
    monkeypatch.setattr(Claim, "release", real_release)
    try:
        assert len(errors) == 1
        assert "already started" in str(next(iter(errors.values())))
        other = LiteWriter(path, hz=0, claim=0)
        with pytest.raises(ClaimBusy):
            other.start()
    finally:
        db.close()


class _SlowSet(threading.Event):
    """An event whose set() pauses after setting, as a preemption would."""

    def set(self) -> None:
        super().set()
        time.sleep(0.3)


def test_close_is_not_lost_to_a_start_that_takes_the_lock_first(
    tmp_path: Path,
) -> None:
    """close() sets the cancel, then a start() takes the lock before it.

    Before, that start() cleared the cancel and waited out the whole
    claim timeout, and close() waited with it. Now the start() sees the
    pending close and stops with StateError, and close() returns fast.
    """
    path = tmp_path / "c.sqlite3"
    holder = LiteWriter(path, hz=0, schema=SCHEMA, claim=0)
    holder.start()
    db = LiteWriter(path, hz=0, claim=3)
    db._claim_cancel = _SlowSet()
    out: dict[str, object] = {}

    def run_start() -> None:
        try:
            db.start()
            out["start"] = "started"
        except BaseException as exc:
            out["start"] = exc

    try:
        began = time.monotonic()
        closer = Thread(target=db.close)
        closer.start()
        time.sleep(0.02)
        starter = Thread(target=run_start)
        starter.start()
        closer.join(10)
        took = time.monotonic() - began
        starter.join(10)
        assert took < 1.0
        assert isinstance(out["start"], StateError)
        assert "close" in str(out["start"])
    finally:
        if out.get("start") == "started":
            db.close()
        holder.close()


def test_start_after_the_writer_died_says_so(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from litewriter.inbox import Job

    db = LiteWriter(tmp_path / "d.sqlite3", hz=0, schema=SCHEMA)
    db.start()

    def broken(_job: Job) -> bool:
        raise MemoryError("simulated")

    monkeypatch.setattr(Job, "claim", broken)
    with pytest.raises(StateError):
        db.submit(lambda tx: None).result(timeout=2)
    try:
        with pytest.raises(StateError, match=r"writer thread failed") as info:
            db.start()
        assert "db.failure" in str(info.value)
    finally:
        db.close()
