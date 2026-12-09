"""One file, one writer thread, one read connection per calling thread.

Enqueue ``fn(tx, *args)`` from any thread or asyncio loop. The writer
gathers waiting jobs, runs each in its own savepoint, commits once, then
wakes the waiters. A job that raises is rolled back to its savepoint and
its caller gets the exception after the batch commits.

A read uses this thread's own read-only connection. The writer does not
need to be started. The file must exist.

Waiters on an asyncio loop are woken once per batch. A socketpair
mailbox does that when the loop supports ``add_reader``. Otherwise one
``call_soon_threadsafe`` carries the batch. Matching watches on that
loop are set in that same wake.

A connection stays on the thread that opened it. The inbox and the
watch tables sit under a lock. That stays true when the GIL is off.

``claim`` is an optional lock on a sibling file. It does not change
SQLite's locks. ``close`` drops it after the last commit.
"""

import asyncio
import inspect
import logging
import time
from asyncio import AbstractEventLoop
from asyncio import Future as AsyncFuture
from collections.abc import Callable
from concurrent.futures import Future
from contextlib import AbstractContextManager, suppress
from functools import partial
from pathlib import Path
from threading import Condition, Event, Lock, Thread, current_thread, local
from typing import Any, Concatenate, overload

import apsw

from litewriter.build import Statement
from litewriter.claim import Claim, claim_path, validate_timeout
from litewriter.connect import connect
from litewriter.errors import QueryError, StateError, check_seconds
from litewriter.inbox import Inbox, Job, async_write_error, settle
from litewriter.q import as_into, merge, one, rows, run, value
from litewriter.reads import Snapshot, ThreadReads
from litewriter.tx import Tx, ended_error
from litewriter.wake import LoopWakes, running_loop
from litewriter.watch import TableWatch, Tracker, Watch

type OnError = Callable[[BaseException], None]
type _Outcome = tuple[Future[Any] | AsyncFuture[Any], object, BaseException | None]

_local = local()

_SAVEPOINT = "SAVEPOINT litewriter_job"
_ROLLBACK_TO = "ROLLBACK TO litewriter_job"
_RELEASE = "RELEASE litewriter_job"

_ENGINE_ROLLBACK = (
    apsw.FullError,
    apsw.IOError,
    apsw.NoMemError,
    apsw.BusyError,
    apsw.InterruptError,
    apsw.CorruptError,
)
"""Errors after which SQLite may roll back the whole transaction itself.

FULL, IOERR (every extended IOERR_* code maps here), NOMEM, and BUSY
are the codes SQLite documents for an automatic rollback;
INTERRUPT rolls back an interrupted write in a transaction. CORRUPT is
the file, not the write function. A ConstraintError never belongs here:
RAISE(ROLLBACK) and ON CONFLICT ROLLBACK are a write's own choice, and
apps read ConstraintError as "this row already exists".
"""


def _default_error(exc: BaseException) -> None:
    logging.getLogger("litewriter").error("push failed", exc_info=exc)


def _busy_ms(timeout: object) -> int:
    seconds = check_seconds(
        timeout,
        "busy_timeout",
        "LiteWriter(path, busy_timeout=5)",
        help_text="0 returns as soon as the file is busy.",
    )
    millis = round(seconds * 1000)
    if millis > 2_147_483_647:
        raise QueryError(
            "busy_timeout is too large",
            help_text="SQLite stores this timeout in milliseconds.",
            example="LiteWriter(path, busy_timeout=5)",
        )
    return millis


def _no_loop(what: str, example: str = "await db.write(fn, ...)") -> None:
    """Refuse to block a running event loop."""
    if running_loop() is None:
        return
    raise StateError(f"{what} would block the event loop", example=example)


def _finish(work: list[_Outcome]) -> None:
    for future, result, error in work:
        settle(future, result, error)


def _no_wait(what: str) -> None:
    """Refuse to block the writer thread or a running event loop."""
    if getattr(_local, "writer", False):
        raise StateError(
            f"{what} cannot block a writer thread",
            help_text="Inside a write, call the function directly with "
            "this tx. On a loop, await the write.",
            example="def outer(tx: Tx) -> int:\n    return inner(tx)",
        )
    _no_loop(what)


def _write_fn(fn: object) -> None:
    """Refuse a non-function or an async write before it reaches the inbox."""
    if not callable(fn):
        raise QueryError(
            "a write is a function",
            example="def add(tx: Tx) -> int:\n    ...",
        )
    if inspect.iscoroutinefunction(fn):
        raise async_write_error()


class _WriteFuture[R](Future[R]):
    """What ``submit`` returns. ``result()`` refuses to block a loop."""

    def result(self, timeout: float | None = None) -> R:
        if not self.done():
            _no_wait("submit().result()")
        return super().result(timeout)

    def exception(self, timeout: float | None = None) -> BaseException | None:
        if not self.done():
            _no_wait("submit().exception()")
        return super().exception(timeout)


class LiteWriter:
    """Process facade: writer thread + one read connection per OS thread.

    ``schema`` runs once on the write connection inside one transaction
    before ``start`` returns: a string is multi-statement SQL, a callable
    is ``fn(tx)``. ``claim=30`` locks ``{path}-claim`` before starting.
    ``busy_timeout=5`` is the SQLite busy timeout in seconds.

    Bootstrap::

        with LiteWriter(path, schema=SCHEMA, hz=60) as db:
            yield
    """

    __slots__ = (
        "_boot_error",
        "_busy_ms",
        "_claim",
        "_claim_cancel",
        "_claim_timeout",
        "_closes",
        "_closing",
        "_committing",
        "_cycle",
        "_failure",
        "_hz",
        "_inbox",
        "_joining",
        "_life",
        "_on_error",
        "_pace",
        "_reads",
        "_ready",
        "_schema",
        "_schema_error",
        "_thread",
        "_track",
        "_vetoed",
        "_wakes",
        "_write",
        "path",
    )

    def __init__(
        self,
        path: str | Path,
        *,
        schema: str | Callable[[Tx], object] | None = None,
        hz: float = 60.0,
        claim: float | None = None,
        busy_timeout: float = 5,
        on_error: OnError | None = None,
    ) -> None:
        if not str(path) or str(path) == ":memory:":
            raise QueryError(
                "litewriter needs a file",
                help_text="Every thread opens its own read connection, "
                "so :memory: cannot work.",
                example='LiteWriter("app.sqlite3")',
            )
        self.path = Path(path)
        self._schema = schema
        self._busy_ms = _busy_ms(busy_timeout)
        self._claim_timeout = None if claim is None else validate_timeout(claim)
        self._claim = Claim(claim_path(self.path))
        self._claim_cancel = Event()
        self._closes = 0
        self._hz = 60.0
        self.hz = hz
        self._on_error = _default_error if on_error is None else on_error
        self._inbox: Inbox[Job | None] = Inbox()
        self._wakes = LoopWakes()
        self._track = Tracker(self._wakes)
        self._committing = False
        self._vetoed = False
        self._thread: Thread | None = None
        self._write: apsw.Connection | None = None
        self._reads = ThreadReads(self._busy_ms)
        self._life = Condition()
        self._cycle = Lock()
        self._closing = False
        self._joining = False
        self._pace = Event()
        self._ready = Event()
        self._boot_error: BaseException | None = None
        self._failure: BaseException | None = None
        self._schema_error: BaseException | None = None

    @property
    def hz(self) -> float:
        """LiteWriter ticks per second. ``0`` drains as fast as jobs arrive.

        Safe to change while the writer is running; the next tick uses it.
        """
        return self._hz

    @hz.setter
    def hz(self, value: float) -> None:
        self._hz = check_seconds(
            value, "hz", "LiteWriter(path, hz=60)\nLiteWriter(path, hz=0)  # no floor"
        )

    @property
    def failure(self) -> BaseException | None:
        """The error that ended the writer thread, or None while it runs.

        A health check reads it. After a failure, writes raise
        ``StateError``; recover with ``close()`` (or ``await
        db.aclose()``) and then ``start()``, which clears it.
        """
        return self._failure

    def start(self) -> None:
        """Take the claim (if ``claim=`` was given) and start the thread.

        On an event loop use ``async with`` instead — a claim wait blocks.

        The claim belongs to this object, not to a call: it is held from
        the moment a ``start()`` begins to boot until the ``close()``
        after it ends. ``start()`` and ``close()`` run one at a time
        under ``_cycle``, so no call can drop a claim another call's
        writer runs on.
        """
        if getattr(_local, "writer", False):
            # A close() may hold _cycle while it joins this very thread.
            raise StateError(
                "start() cannot run inside a write function",
                help_text="The writer that runs this write is already started.",
            )
        if (
            self._claim_timeout is not None
            and self._claim_timeout > 0
            and not self._claim.held()
        ):
            _no_loop(
                "start() with a claim wait",
                example="async with LiteWriter(path, claim=30) as db:\n    ...",
            )
        with self._cycle:
            with self._life:
                if self._thread is not None:
                    # _failure is set before the waiting writes fail, so
                    # this holds while the dying thread still closes up.
                    if self._failure is not None or not self._thread.is_alive():
                        raise StateError(
                            "the writer thread failed",
                            help_text="db.failure holds the error. Call close(), "
                            "then start() again.",
                        ) from self._failure
                    raise StateError("writer is already started")
            if self._claim_timeout is not None and not self._claim.held():
                self._arm_claim_wait()
                self._claim.acquire(self._claim_timeout, self._claim_cancel)
            try:
                self._boot()
            except BaseException:
                # No writer thread runs: the object gives the claim up.
                self._claim.release()
                raise

    def _arm_claim_wait(self) -> None:
        """Clear the cancel for a new claim wait, unless a close() is pending.

        ``close()`` counts itself in ``_closes`` and sets the cancel under
        ``_life``; this checks the count and clears under the same lock.
        So a close request is never lost: either this wait sees the
        count and stops, or the close sets the cancel after the clear
        and the wait stops on it.
        """
        with self._life:
            if self._closes:
                raise StateError(
                    "close() ran, so this start() stopped",
                    help_text="Call start() again after close() returns.",
                )
            self._claim_cancel.clear()

    def _drop_idle_claim(self) -> None:
        """Release the claim when no writer runs and no start/close is busy.

        A busy ``start()`` or ``close()`` settles the claim itself: the
        start boots on it or releases it, the close releases it.
        """
        if not self._cycle.acquire(blocking=False):
            return
        try:
            with self._life:
                idle = self._thread is None
            if idle:
                self._claim.release()
        finally:
            self._cycle.release()

    def _boot(self) -> None:
        """Start the thread. The caller holds ``_cycle``."""
        with self._life:
            while self._joining:
                self._life.wait()
            if self._thread is not None:
                raise StateError("writer is already started")
            self._closing = False
            self._reads.open()
            self._track.open()
            self.path.parent.mkdir(parents=True, exist_ok=True)
            self._pace.clear()
            self._ready.clear()
            self._boot_error = None
            self._schema_error = None
            self._failure = None
            self._inbox.reopen()
            self._thread = Thread(target=self._run, name="litewriter", daemon=True)
            self._thread.start()
            while not self._ready.wait(0.1):
                if not self._thread.is_alive():
                    break
            if not self._ready.is_set():
                self._thread.join()
                self._thread = None
                raise StateError("the writer thread exited before it was ready")
            if self._schema_error is not None:
                self._thread.join()
                self._thread = None
                raise StateError("the schema failed") from self._schema_error
            if self._boot_error is not None:
                self._thread.join()
                self._thread = None
                raise StateError("writer failed to open the file") from self._boot_error

    def close(self) -> None:
        """Drain the inbox, COMMIT the last batch, then stop the writer.

        The WAL is folded after that commit. The claim drops after the fold.
        On an event loop close would block it — use ``aclose`` or
        ``async with`` instead.
        """
        thread = self._thread
        if thread is not None and current_thread() is thread:
            raise StateError(
                "close() cannot run inside a write function",
                help_text="The write joins the writer it runs on.",
            )
        _no_loop("close()", example="await db.aclose()")
        # Cancel a claim wait first: that start() holds _cycle. The count
        # also stops a start() that takes _cycle before this close does.
        with self._life:
            self._closes += 1
            self._claim_cancel.set()
        try:
            with self._cycle:
                try:
                    self._stop()
                finally:
                    self._claim.release()
        finally:
            with self._life:
                self._closes -= 1

    def _checkpoint(self, busy_reads: int = 0) -> None:
        """Fold the WAL once. This thread's reads are already closed.

        A read still running on another thread of this process holds the
        WAL. A TRUNCATE fold would wait out the whole busy timeout for it
        and then give up, so ``close`` copies what it can without
        waiting (PASSIVE) and logs that the WAL stays. A read in another
        process is waited for up to the busy timeout, as before.
        """
        if not self.path.is_file():
            return
        log = logging.getLogger("litewriter")
        if busy_reads:
            mode, busy_ms = "PASSIVE", 0
        else:
            mode, busy_ms = "TRUNCATE", self._busy_ms
        row: tuple[object, ...] | None = None
        try:
            # Opening runs pragmas; another connection's open or last
            # close (which deletes the WAL) can make that busy too.
            connection = connect(self.path, busy_ms=busy_ms)
        except apsw.BusyError:
            connection = None
        if connection is not None:
            try:
                try:
                    row = connection.execute(
                        f"PRAGMA wal_checkpoint({mode})"
                    ).fetchone()
                except apsw.BusyError:
                    row = None
            finally:
                connection.close()
        if busy_reads:
            log.info(
                "close: %d read(s) still running on other threads; "
                "the WAL was not folded",
                busy_reads,
            )
        elif row is None or row[0]:
            log.info("close: the WAL is busy (another connection); not folded")

    def _stop(self) -> None:
        """Stop the writer and fold the WAL. The caller holds ``_cycle``."""
        with self._life:
            while self._joining:
                self._life.wait()
            thread = self._thread
            self._closing = True
            self._joining = True
        try:
            busy = self._reads.seal() if thread is None else self._join(thread)
            self._checkpoint(busy)
        finally:
            with self._life:
                self._joining = False
                self._life.notify_all()

    def _join(self, thread: Thread) -> int:
        """Drain and join the writer. The count of reads still running."""
        self._track.stop_all()
        self._pace.set()
        with suppress(StateError):
            # A failed writer thread already closed the inbox.
            self._inbox.put(None)
        thread.join()
        with self._life:
            self._thread = None
        late = [job for job in self._inbox.close() if job is not None]
        if late:
            closed = StateError("the writer closed before this write ran")
            self._wake(late, None, closed)
        for loop, wake in self._wakes.close():
            if running_loop() is loop:
                wake()
            else:
                with suppress(RuntimeError):
                    loop.call_soon_threadsafe(wake)
        return self._reads.seal()

    def __enter__(self) -> LiteWriter:
        self.start()
        return self

    async def aclose(self) -> None:
        """``close`` on a worker thread, for a running event loop.

        A cancelled close still finishes: the join moves to a daemon
        thread so the writer drains instead of dying mid-commit.
        """
        try:
            await asyncio.to_thread(self.close)
        except asyncio.CancelledError:
            Thread(target=self.close, daemon=True).start()
            raise

    def __exit__(self, exc_type: object, exc: object, tb: object) -> None:
        self.close()

    async def __aenter__(self) -> LiteWriter:
        """Claim on the loop, then ``start`` off it: starting blocks."""
        if self._claim_timeout is not None and not self._claim.held():
            self._arm_claim_wait()
            await self._claim.aacquire(self._claim_timeout, self._claim_cancel)
        try:
            await asyncio.to_thread(self.start)
        except BaseException:
            # Never block the loop on _cycle, and never drop a claim a
            # writer runs on: release only when the object is idle.
            self._drop_idle_claim()
            raise
        return self

    async def __aexit__(self, exc_type: object, exc: object, tb: object) -> None:
        await self.aclose()

    def _conn(self) -> apsw.Connection:
        """This thread's read-only connection. Another thread gets another."""
        self._require_reader()
        return self._reads.read(self.path)

    def _cursor(self, q: str | Statement, params: dict[str, object]) -> apsw.Cursor:
        conn = self._conn()
        text, bound = merge(q, params)
        return run(conn, text, bound)

    def _require_reader(self) -> None:
        """Reads run off the writer thread. Inside a write, use ``tx``."""
        if self._thread is current_thread():
            raise StateError(
                "inside a write, read with tx",
                help_text="db.query sees committed data from before this "
                "batch. tx.query sees the batch.",
                example="def add(tx: Tx):\n    return tx.query(...)",
            )

    @overload
    def query(
        self, q: str | Statement, /, **params: object
    ) -> list[tuple[Any, ...]]: ...
    @overload
    def query[T](
        self, q: str | Statement, into: Callable[..., T], /, **params: object
    ) -> list[T]: ...
    def query(
        self,
        q: str | Statement,
        into: Callable[..., Any] = tuple,
        /,
        **params: object,
    ) -> list[Any]:
        """All rows, each built as ``into(*row)``. ``params`` fill ``:name``."""
        into = as_into(into)
        return rows(self._cursor(q, params), into)

    @overload
    def one(
        self, q: str | Statement, /, **params: object
    ) -> tuple[Any, ...] | None: ...
    @overload
    def one[T](
        self, q: str | Statement, into: Callable[..., T], /, **params: object
    ) -> T | None: ...
    def one(
        self,
        q: str | Statement,
        into: Callable[..., Any] = tuple,
        /,
        **params: object,
    ) -> Any:
        """The first row as ``into(*row)``, or None when there is none."""
        into = as_into(into)
        return one(self._cursor(q, params), into)

    def value(self, q: str | Statement, /, **params: object) -> Any:
        """The first column of the first row. No row raises QueryError."""
        return value(self._cursor(q, params))

    @overload
    async def aquery(
        self, q: str | Statement, /, **params: object
    ) -> list[tuple[Any, ...]]: ...
    @overload
    async def aquery[T](
        self, q: str | Statement, into: Callable[..., T], /, **params: object
    ) -> list[T]: ...
    async def aquery(
        self,
        q: str | Statement,
        into: Callable[..., Any] = tuple,
        /,
        **params: object,
    ) -> list[Any]:
        """``query`` on a worker thread — for a read too heavy for the loop."""
        return await asyncio.to_thread(self.query, q, into, **params)

    @overload
    async def aone(
        self, q: str | Statement, /, **params: object
    ) -> tuple[Any, ...] | None: ...
    @overload
    async def aone[T](
        self, q: str | Statement, into: Callable[..., T], /, **params: object
    ) -> T | None: ...
    async def aone(
        self,
        q: str | Statement,
        into: Callable[..., Any] = tuple,
        /,
        **params: object,
    ) -> Any:
        """``one`` on a worker thread — for a read too heavy for the loop."""
        return await asyncio.to_thread(self.one, q, into, **params)

    async def avalue(self, q: str | Statement, /, **params: object) -> Any:
        """``value`` on a worker thread — for a read too heavy for the loop."""
        return await asyncio.to_thread(self.value, q, **params)

    def snapshot(self) -> AbstractContextManager[None]:
        """One fixed read view for the block's reads on this thread.

        The block opens a read transaction, so its reads see the data as
        of entry even when the writer commits in between. On an event
        loop the block cannot contain an ``await``: the view ends and
        the block raises ``StateError``. On a plain thread keep the
        block short — an open snapshot holds back the WAL checkpoint.
        """
        self._require_reader()
        return Snapshot(self._reads, self.path, self._require_reader)

    @overload
    def watch(
        self, q: str | Statement, /, **params: object
    ) -> Watch[tuple[Any, ...]]: ...
    @overload
    def watch[T](
        self, q: str | Statement, into: Callable[..., T], /, **params: object
    ) -> Watch[T]: ...
    def watch(
        self,
        q: str | Statement,
        into: Callable[..., Any] = tuple,
        /,
        **params: object,
    ) -> Watch[Any]:
        """The rows now, then again after each commit that changes them."""
        into = as_into(into)
        text, bound = merge(q, params)
        return Watch(
            self._track,
            text,
            bound,
            into,
            prepare=self._watch_deps,
            conn=self._conn,
            pinned=self._reads.pinned,
        )

    def watch_tables(self, *tables: str) -> TableWatch:
        """Wake after each commit that changes one of ``tables``.

        It reads nothing and filters no rows: every write to a watched
        table wakes it, for every tenant. An insert, a delete, or an
        update of any column counts. A view stands for the tables it
        reads. Each item is ``None``; the first comes at once::

            async with db.watch_tables("payments", "categories") as changes:
                async for _ in changes:
                    render()
        """
        if not tables:
            raise QueryError(
                "watch_tables needs a table",
                example='db.watch_tables("messages")',
            )
        for name in tables:
            if not isinstance(name, str) or not name:
                raise QueryError(
                    "a table is a name",
                    context={"table": name},
                    example='db.watch_tables("messages")',
                )
        return TableWatch(self._track, tables, prepare=self._table_deps)

    def _table_deps(self, names: tuple[str, ...]) -> frozenset[str]:
        self._require_started()
        found: set[str] = set()
        for name in names:
            quoted = '"' + name.replace('"', '""') + '"'
            try:
                tables, _ = self._dependencies(f"SELECT * FROM {quoted}")
            except QueryError as exc:
                raise QueryError(
                    "watch_tables: no such table or view",
                    context={"table": name, **exc.context},
                    help_text="A TEMP table lives on the write connection "
                    "only, so no watch can see it.",
                    example='db.watch_tables("messages")',
                ) from exc
            found.update(tables)
        return frozenset(found)

    def _watch_deps(
        self, text: str
    ) -> tuple[frozenset[str], frozenset[tuple[str, str]]]:
        self._require_started()
        return self._dependencies(text)

    def _dependencies(
        self, q: str | Statement
    ) -> tuple[frozenset[str], frozenset[tuple[str, str]]]:
        """Tables and columns ``q`` reads.

        An empty column name means the query cares that rows appear or
        disappear, not which column changed. ``count(*)`` is that shape.
        """
        text = q if isinstance(q, str) else q.sql
        tables: set[str] = set()
        columns: set[tuple[str, str]] = set()

        def note(
            op: int, a: str | None, b: str | None, db: str | None, trigger: str | None
        ) -> int:
            if op != apsw.SQLITE_READ or not a or a.startswith("sqlite_"):
                return apsw.SQLITE_OK
            tables.add(a)
            if b:
                columns.add((a, b))
            return apsw.SQLITE_OK

        conn = self._conn()
        conn.authorizer = note
        try:
            conn.execute(text, can_cache=False, explain=2).fetchall()
        except apsw.BindingsError, KeyError:
            pass
        except apsw.Error as exc:
            raise QueryError(
                "the watch query failed to prepare",
                context={"detail": str(exc)},
                example='db.watch(Select("id", from_="t"))',
            ) from exc
        finally:
            conn.authorizer = None
        return frozenset(tables), frozenset(columns)

    def submit[**P, R](
        self,
        fn: Callable[Concatenate[Tx, P], R],
        *args: P.args,
        **kwargs: P.kwargs,
    ) -> Future[R]:
        """Enqueue from any thread. Completes after the batch COMMIT.

        ``.result()`` waits on this thread — it refuses to block an
        event loop, so on a loop ``await db.write(fn, ...)`` instead.
        """
        self._require_started()
        _write_fn(fn)
        future: _WriteFuture[R] = _WriteFuture()
        self._inbox.put(Job(fn, args, kwargs, future, None))
        return future

    async def write[**P, R](
        self,
        fn: Callable[Concatenate[Tx, P], R],
        *args: P.args,
        **kwargs: P.kwargs,
    ) -> R:
        """Await a write on this loop. Woken with the rest of the batch.

        A job that raises is rolled back to its savepoint. The caller
        gets the exception after the batch commits.
        """
        self._require_started()
        if self._thread is current_thread():
            raise StateError(
                "db.write inside a write function",
                help_text="Call the other write function directly with this tx.",
                example="def outer(tx: Tx) -> int:\n    return inner(tx)",
            )
        _write_fn(fn)
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            raise StateError(
                "db.write needs a running event loop",
                help_text="Inside a write, call the other function "
                "directly with this tx. Elsewhere, run a loop.",
            ) from None
        self._wakes.ensure(loop)
        future: AsyncFuture[R] = loop.create_future()
        self._inbox.put(Job(fn, args, kwargs, future, loop))
        return await future

    def push[**P](
        self,
        fn: Callable[Concatenate[Tx, P], object],
        *args: P.args,
        **kwargs: P.kwargs,
    ) -> None:
        """Fire-and-forget write. Failures go to ``on_error``."""
        self._require_started()
        _write_fn(fn)
        self._inbox.put(Job(fn, args, kwargs, None, None))

    def _require_started(self) -> None:
        with self._life:
            if self._closing:
                raise StateError("the writer is closed")
            if self._thread is None:
                raise StateError(
                    "call start() before writes",
                    example="db = LiteWriter(path)\ndb.start()\nawait db.write(fn, ...)\ndb.close()",
                )
            if not self._thread.is_alive():
                raise StateError(
                    "the writer thread failed",
                    help_text="db.failure holds the error. Close and start again.",
                ) from self._failure

    def _may_commit(self) -> bool:
        """Commit hook: True vetoes. Only the writer may commit a batch."""
        if self._committing:
            return False
        self._vetoed = True
        return True

    def _run(self) -> None:
        _local.writer = True
        try:
            write = connect(self.path, busy_ms=self._busy_ms)
        except BaseException as exc:
            self._boot_error = exc
            self._ready.set()
            return
        write.setcommithook(self._may_commit)
        self._write = write
        try:
            self._run_schema(write)
        except BaseException as exc:
            self._schema_error = exc
            self._ready.set()
            write.close()
            self._write = None
            return
        self._ready.set()
        taken: list[Job | None] = []
        try:
            self._serve(write, taken)
        except BaseException as exc:
            # A bug, not a write: the thread cannot go on. Refuse new
            # writes and fail the waiting ones, so no caller waits forever.
            logging.getLogger("litewriter").error(
                "the writer thread failed", exc_info=exc
            )
            self._failure = exc
            failed = StateError("the writer thread failed")
            failed.__cause__ = exc
            rest = taken + self._inbox.close()
            # A job already settled committed or failed on its own: it
            # must not get this error too (a push would see a false
            # on_error).
            late = [job for job in rest if job is not None and not job.settled]
            if late:
                self._wake(late, None, failed)
        finally:
            write.close()
            self._write = None

    def _serve(self, write: apsw.Connection, taken: list[Job | None]) -> None:
        """Take batches and commit them until the stop marker.

        ``taken`` holds the batch in hand, for ``_run`` to fail when
        this raises.
        """
        while True:
            raw = self._inbox.take_batch()
            taken[:] = raw
            stop = False
            batch: list[Job] = []
            for item in raw:
                if item is None:
                    stop = True
                    continue
                batch.append(item)
            if not batch:
                return
            batch = [job for job in batch if job.claim()]
            if not batch:
                if stop:
                    return
                continue
            started = time.monotonic()
            try:
                self._commit(write, batch)
            except BaseException as exc:
                self._wake(batch, None, exc)
            period = 0.0 if self._hz == 0 else 1.0 / self._hz
            deadline = started + period
            # Pace only under load: a write that arrives on an idle
            # writer commits at once, so awaited writes do not each
            # wait out the floor.
            if period > 0 and deadline > time.monotonic() and self._inbox.waiting():
                # Await the pace, not the clock: ``_stop`` sets the
                # event so ``close`` never waits out the floor.
                self._pace.wait(max(0.0, deadline - time.monotonic()))
            if stop:
                return

    def _run_schema(self, write: apsw.Connection) -> None:
        """Apply ``schema`` in one transaction before the thread is ready."""
        schema = self._schema
        if schema is None:
            return
        write.execute("BEGIN IMMEDIATE")
        try:
            if isinstance(schema, str):
                for _row in write.execute(schema):
                    pass
            else:
                schema(Tx(write))
            self._committing = True
            try:
                write.execute("COMMIT")
            finally:
                self._committing = False
        except BaseException:
            with suppress(apsw.Error):
                write.execute("ROLLBACK")
            raise

    def _commit(self, write: apsw.Connection, batch: list[Job]) -> None:
        """One transaction. Every job gets a savepoint and an outcome."""
        results: list[tuple[object, BaseException | None]] = []
        self._vetoed = False
        self._track.begin()
        write.execute("BEGIN IMMEDIATE")
        try:
            traced = self._track.live()
            before: tuple[int, int] | None = None
            stale = False
            if traced:
                before = self._schema_version(write)
                stale = self._track.check_schema(before)
            tx = Tx(write, self._track if traced else None)
            for job in batch:
                # One fixed name: each savepoint is released before the
                # next opens, and the same text stays in the statement
                # cache. A name per index missed it past the cache size.
                write.execute(_SAVEPOINT)
                mark = self._track.mark() if traced else None
                try:
                    result = job.run(tx)
                except BaseException as exc:
                    if not write.in_transaction:
                        # The engine itself rolled back for a resource
                        # reason: pass that error on. Anything else -- a
                        # vetoed COMMIT, a ROLLBACK, RAISE(ROLLBACK), or
                        # ON CONFLICT ROLLBACK -- is the write ending the
                        # batch, and every job gets the same StateError.
                        if self._vetoed or not isinstance(exc, _ENGINE_ROLLBACK):
                            raise ended_error() from exc
                        raise
                    if mark is not None:
                        self._track.restore(mark)
                    write.execute(_ROLLBACK_TO)
                    write.execute(_RELEASE)
                    results.append((None, exc))
                    continue
                if not write.in_transaction:
                    raise ended_error()
                write.execute(_RELEASE)
                results.append((result, None))
            self._committing = True
            try:
                write.execute("COMMIT")
            finally:
                self._committing = False
        except BaseException as exc:
            with suppress(apsw.Error):
                write.execute("ROLLBACK")
            self._wake(batch, None, exc)
            return
        try:
            changed = False
            if traced and before is not None:
                after = self._schema_version(write)
                self._track.seen(after)
                changed = stale or after != before
            self._track.notify(changed, traced)
        except Exception:
            logging.getLogger("litewriter").exception("watch notify failed")
        self._wake(batch, results, None)

    def _wake(
        self,
        batch: list[Job],
        results: list[tuple[object, BaseException | None]] | None,
        shared_error: BaseException | None,
    ) -> None:
        grouped: dict[AbstractEventLoop, list[_Outcome]] = {}
        posted: dict[AbstractEventLoop, list[Job]] = {}
        for index, job in enumerate(batch):
            if job.settled:
                continue
            if results is not None:
                result, error = results[index]
            else:
                result, error = None, shared_error
            future = job.future
            if future is None:
                job.settled = True
                if error is not None:
                    with suppress(BaseException):
                        self._on_error(error)
                continue
            loop = job.loop
            if loop is None or loop.is_closed():
                job.settled = True
                settle(future, result, error)
                continue
            grouped.setdefault(loop, []).append((future, result, error))
            posted.setdefault(loop, []).append(job)
        for loop, items in grouped.items():
            self._wakes.post(loop, partial(_finish, items))
            for job in posted[loop]:
                job.settled = True

    def _schema_version(self, write: apsw.Connection) -> tuple[int, int]:
        """The main and temp schema versions. DDL bumps one of them."""
        main = write.execute("PRAGMA schema_version").fetchone()
        temp = write.execute("PRAGMA temp.schema_version").fetchone()
        return (
            0 if main is None else int(main[0]),
            0 if temp is None else int(temp[0]),
        )
