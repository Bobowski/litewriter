# Changelog

## 0.4.0

Changed behaviour, in short (each has its entry below):

- When SQLite itself ends a batch for a resource reason (full disk, I/O
  error, out of memory, busy, interrupt, corrupt file), callers get that
  `apsw` error. Before, they got `StateError`.
- After an error ends the writer thread, writes fail with `StateError`
  until `close()` and `start()`. Before, they waited forever.
- `start()` inside a write function raises `StateError`.

New: `db.watch_tables`, `db.failure`, `tx.add_column`.

- A `watch` no longer misses a commit that lands while it reads again.
  The shared re-read stored its rows under the commit counter from
  after the read, so the next wake took those old rows as fresh and
  did not yield the new change until a later commit.
- Two watches on one query share a re-read only when their parameters
  have the same types. Before, `a=1`, `a=1.0`, and `a=True` (equal in
  Python, bound as INTEGER or REAL by SQLite) shared one entry, so a
  watch could yield the rows of the other one. Floats key by `repr`.
- A watch no longer reads through a `db.snapshot()` view held on its
  thread. Before, that read saw the data from before a commit, stored
  it in the shared re-read as the answer to that commit, and every
  watch on the query missed the commit. The watch now waits one loop
  turn, after which the snapshot's view has ended. A snapshot opened
  before the loop ran belongs to no task and never ends while the loop
  runs: a watch then raises `StateError` instead of waiting.
- `close()` no longer stalls for the whole busy timeout when another
  thread of the process is in the middle of a read. That read holds
  the WAL, so the final fold cannot finish: `close()` now copies what
  it can without waiting and logs at INFO that the WAL was not folded.
  Before, it waited the busy timeout (5 s by default), then skipped the
  fold with no trace. A fold that a read in another process blocks is
  logged too, and so is a fold whose connection could not open because
  another connection held the file: before, that open raised
  `apsw.BusyError` out of `close()`.
- The claim no longer drops while a writer runs. The claim belongs to
  the `LiteWriter` object: it is held from the moment `start()` begins
  to boot until the `close()` after it ends, and `start()` and
  `close()` now run one at a time. Before, `start()` and `close()` on
  different threads could interleave so that a writer ran with the
  claim free, and a second process could start a second writer on the
  file; a second `start()` on a running writer also dropped that
  writer's claim. `start()` inside a write function raises
  `StateError`. A `close()` request is never lost to a `start()` that
  takes the lock first: that `start()` stops with `StateError` instead
  of waiting out the claim timeout with `close()` behind it. `start()`
  after the writer thread failed says so and points to `db.failure`.
- A write whose event loop closed while its task still waited no longer
  fails the rest of its batch. Before, the other callers of that batch
  got `RuntimeError: Event loop is closed` and `on_error` saw it for
  each push, although their writes had committed. The closed loop's
  result is now dropped, with a DEBUG line on the `litewriter` logger.
- A compound passed as a member of another compound keeps its own
  grouping. `a.except_(b.union(c))` rendered `a EXCEPT b UNION c`,
  which SQLite reads as `(a EXCEPT b) UNION c` and returns the rows of
  `c` again. The nested compound now renders as
  `SELECT * FROM (b UNION c)`. As a result an inner compound may carry
  its own `.order_by`, `.limit`, and `.offset`, which apply to it alone;
  before, that raised `QueryError`.
- When SQLite itself rolls back the whole batch for a resource reason,
  every caller gets that `apsw` error: `FullError`, `IOError`,
  `NoMemError`, `BusyError`, `InterruptError`, or `CorruptError`.
  Before, each caller got `StateError: a write function ended the
  transaction`, which blamed the write function and hid the cause in
  `__cause__`. A rollback that a write asks for -- `ROLLBACK`,
  `RAISE(ROLLBACK, ...)`, `ON CONFLICT ROLLBACK`, `INSERT OR ROLLBACK`
  -- still gives every caller that `StateError`, never a
  `ConstraintError` that an innocent write would read as a duplicate.
- A read whose `into` raises on a row no longer pins the thread's read
  view. The half-read statement kept the read transaction open while
  the exception lived (a log handler or an error tracker keeps it), so
  every later read on that thread, the event loop included, saw the
  data from before and the WAL could not be checkpointed.
- An error that ends the writer thread no longer leaves every later
  write waiting forever. The writer logs it, fails the waiting writes
  with `StateError("the writer thread failed")`, and refuses new ones.
  One such error was a caller that set the result of its own `submit`
  future: the writer thread died on it. That write now runs, the same
  as a done asyncio future. `db.failure` holds the error that ended
  the thread (`None` while it runs), for a health check; `close()` then
  `start()` recovers and clears it. The guard skips jobs whose outcome
  was already delivered, so a push that committed never gets a false
  `on_error`.
- `db.watch_tables(*tables)` wakes after each commit that inserts,
  deletes, or updates a row of the named tables (a view stands for its
  tables). It reads nothing and filters no rows; each item is `None`.
  It replaces a marker query that folds whole tables into one row (for
  example pecunia's `STAMP`), which reads every row on every commit.
  A marker that filters by tenant, user, or thread stays a `db.watch`:
  `watch_tables` would wake every tenant on any write. `TableWatch` is
  its type. A TEMP table raises a `QueryError` that says why.
- `tx.add_column(table, column, definition)` runs `ALTER TABLE ... ADD
  COLUMN` only when the column is missing and returns whether it did.
  Generated columns count. Names compare as SQLite compares them: ASCII
  letters without case, every other character exactly. `definition` is
  one column definition: a second statement raises `QueryError`. A
  missing table, a view, and a definition SQLite refuses (`NOT NULL`
  with no default on a table with rows) raise `QueryError`. Nine apps
  carry their own copy of this check in their `schema` functions.
- The WAL file shrinks back to 16 MiB (`journal_size_limit`) when it
  starts over after a checkpoint. Before, one large batch left a WAL of
  its size on disk until `close()`: a 100 MB batch kept a 98 MiB WAL
  through 3000 later writes.
- Every job's savepoint uses one name, so its SQL stays in the
  statement cache. With a warm writer, a batch of 50 jobs takes about
  20% less time per job and a batch of 300 about 25%; a batch of 10
  shows no change beyond noise.

## 0.3.3

- The writer paces only under load. A write that arrives when no other
  write waits commits at once. Before, each write awaited in sequence
  waited out the rest of the period: 30 writes at `hz=60` took about
  half a second. Now they take a few milliseconds.

## 0.3.2

- A `watch` that reads a generated column wakes when a commit updates
  the table. Before, an update of `data` did not wake a watch on
  `done GENERATED ALWAYS AS (data->>'done')`.

## 0.3.1

- Internal cleanup, no public API change: the tracker merged into
  `watch.py`, `Watch` and `Snapshot` no longer reach into `LiteWriter`,
  and the internals are fully typed.
- A `join=` item that is not a tuple raises `QueryError` instead of
  `IndexError` or `TypeError`.
- On Windows the claim locks a byte past the pid, so another process
  can read the holder pid from the claim file.

## 0.3.0

Breaking changes:

- `WriterError` is `QueryError`. `WriterRuntime` is `StateError`.
  `WriterBusy` is `ClaimBusy`. `WriterRolledBack` is gone: every job
  always runs in its own savepoint.
- `await db.call(fn, ...)` is `await db.write(fn, ...)`. `db.submit`
  returns a `concurrent.futures.Future`; calling `.result()` on a
  running event loop raises `StateError`. The `Slot` class is gone.
- The `isolated=` kwarg is gone — savepoints are unconditional. The
  `Isolated` marker and `@isolated` decorator are gone.
- `LiteWriter(...)` takes `schema=` (SQL text or `fn(tx)`) and
  `on_error=`. `after_commit`, `on_abort`, `profile`, `name`, and
  `Stats` are gone, and so are `db.stats`, `db.execute_script`,
  `db.claim`, `db.aclaim`, `db.reader`, `db.conn`, `db.offload`, and
  `db.tables`.
- `db.execute` is gone. Reads are `db.query`/`one`/`value`. On a write
  connection `Tx.execute` and `Tx.executemany` return `None` and run
  every statement in the SQL text to completion.
- `db.query`/`one`/`value` and `watch` take an optional positional
  `into` row builder (default `tuple`) and named `**params` only.
  Positional `?` bindings and the `execute(q, params)` dict form are
  gone.
- Statements are immutable objects, not Mappings. `.sql` and `.params`
  replace `sql(q)` and the clause dict; `sql()` and `where()` are gone.
  `Union`, `UnionAll`, `Intersect`, and `Except` are `.union()`,
  `.union_all()`, `.intersect()`, and `.except_()`.
- Every Python value in a value position is auto-bound as `:_1`,
  `:_2`, ... (stored in `.params`) — `str`, `bytes`, `int`, `float`,
  and `bool`; `None` renders `NULL`. `lit()` and `raw()` are the only
  inline text. The tuple-call `("lower", "x")` form is
  `fn("lower", col("x"))`; `"'open'"` and `":room"` magic strings raise
  `QueryError`. `exists()`/`not_exists()` are `inner.exists()` and
  `~inner.exists()`.
- `fn` is a function: `fn("lower", col("x"))`; the attribute form
  `fn.lower(...)` is gone.
- `&`, `|`, and `~` now build `AND`, `OR`, and `NOT`. The bitwise
  operators moved to `expr.op("&", ...)`; unary `+` is gone.
- `inner_join`/`left_join`/`right_join`/`full_join`/`cross_join` are
  `.join(kind, source, on)`.
- `Insert` `values` takes a dict or a list of dicts; list-of-lists
  rows are gone.
- The reserved parameter names are now exactly `_1`, `_2`, ... (`_`
  followed by digits), and only on builder statements. `param("_x")`
  and a `**params` key like `_x` work; `param("_1")`, a `:_1` reference
  inside `raw()`, and a `**params` or `executemany` key like `_1` on a
  builder statement raise `QueryError`. Plain SQL text may name a
  parameter `:_1`. Write-function kwargs are plain Python kwargs and
  are unaffected.
- `into=` passed as a keyword raises `QueryError`: `into` is
  positional. A positional `into` that is not callable raises
  `QueryError` too.
- Reads belong to the reader threads. `db.query`, `db.one`,
  `db.value`, and `db.snapshot` raise `StateError` on the writer
  thread: inside a write, `tx` is the read. `db.write` and
  `submit().result()` raise `StateError` on any writer thread.
- `tx` stays on the writer thread: using a stored `Tx` from another
  thread raises `StateError`, and any `tx` call after the batch ends
  raises `StateError`.
- `tx.executemany` needs named parameters: `columns=[...]` or
  `param()` on a builder, `:name` in SQL text. Every row key must be
  a parameter of the statement. A statement that is all literal
  values raises `QueryError`; run it once with `tx.execute`.
- `Insert("t", values={})` renders `INSERT INTO t DEFAULT VALUES`.
  `.values()` with no rows raises `QueryError`.
- `close()` on a running event loop raises `StateError`: leave with
  `async with` or `await db.aclose()`, which closes on a worker thread.
  `close()` no longer waits out the `hz` floor.
- `start()` on an event loop refuses a `claim` wait (`claim=0` still
  tries once).
- `submit`/`write`/`push` reject a non-callable or an `async def`
  right at the call.
- An `async def` write function raises `QueryError` at `write`,
  `submit`, or `push`. A write function that returns a coroutine rolls
  back to its savepoint and that caller gets `QueryError`.
- `submit().result()` or `.exception()` inside a write function raises
  `StateError`: the writer would wait on itself.
- `where(None)` and `having(None)` raise `QueryError` (also inside a
  condition list).
- `LiteWriter(":memory:")` raises `QueryError`: every thread opens its
  own read connection, and one file is required.
- `Reader` and `Outcome` are no longer public.

Builder:

- A statement compiles its SQL on first use and keeps it; later runs
  only bind parameters. Build once and reuse.
- Name lists shorten the build-once statements: `Insert` `columns=`
  alone renders `VALUES (:name, ...)`; `Update` `set=` accepts column
  names that bind `:name`; `do_update=` accepts column names that
  render `name = excluded.name`. `.set(...)` and `.do_update(...)`
  mix positional names with keyword assigns.
- `fn("name", ...)` suggests SQLite's built-in names in the editor;
  a registered function's name works the same.

Reads:

- `db.aquery`/`aone`/`avalue` are the async twins of the sync reads:
  they run the read on a worker thread, for a read too heavy for the
  loop. Short indexed reads stay on the loop with `db.query`/`one`/`value`.
- `db.snapshot()` opens a `with` block whose reads on this thread share
  one fixed view. On an event loop the block cannot contain an `await`
  (`StateError`); on a plain thread it holds the view across commits.
- The public read path is shorter: `db.query`/`one`/`value` bind
  parameters and fetch rows inline.

Fixes:

- Watch tracking no longer re-prepares every write: the writer
  classifies each statement once with `EXPLAIN` under a temporary
  authorizer and caches the answer by SQL text. A write that cannot be
  classified wakes every watch.

- A read-only connection builds its URI with `Path.as_uri()`, so a
  file named `a%20b.sqlite3`, `a b.sqlite3`, `a#b.sqlite3`, or
  `a?b.sqlite3` reads its own bytes.
- A write function that runs `COMMIT`, `END`, or `ROLLBACK` fails the
  whole batch with `StateError`; nothing from that batch reaches disk.
- A write cancelled before the writer starts it does not run. A write
  cancelled after that still commits.
- `submit().exception()` has the same event-loop guard as
  `submit().result()`.
- The writer survives an internal error during a batch: the batch's
  callers get the error and later writes still work.
- The claim is a polling lock, not a thread: `timeout=0` tries once, a
  wait cancelled by `close()` raises `StateError` (sync and async), and
  `ClaimBusy` reports the holder pid when it is readable (POSIX and
  Windows).
- `submit().result()` from a plain thread and for a done future works
  everywhere, including inside an event loop thread.
- Two watches on one loop no longer crash the writer thread, and a
  close drains the last wakes instead of losing them.
- A watch compares raw rows before building `into` objects, and only
  commits through the same `LiteWriter` wake it.
- The socket pair of a dead event loop closes; `close()` closes the
  idle read connection on every thread.
- `async with` runs `start` and `close` off the event loop.
- A watch opened while `close()` runs raises `StateError` instead of
  waiting forever.
- `start()` waits for the writer without a deadline: a slow schema no
  longer fails `start()` or leaves a second writer thread behind, and
  a writer thread that exits before it is ready makes `start()` raise
  `StateError`.
- A schema change made outside a batch — a trigger created by another
  connection, or a TEMP trigger created by a job — clears the
  write-effect cache and wakes every watch.
- A batch with no watch open skips the schema-version checks, so
  watches cost nothing while none is open.
- `UPDATE t SET rowid = ...` now wakes a watch that reads `rowid`,
  `oid`, or `_rowid_`: the authorizer reports the write as `ROWID`
  but the read as the INTEGER PRIMARY KEY name, so the writer maps
  it back.
- A write that cannot be classified — a missing parameter, or an
  `ATTACH`/`DETACH` — wakes every watch instead of leaking `KeyError`
  or tracking too little.
- `db.watch` on a table that does not exist raises `QueryError`,
  not `apsw.SQLError`.
- Two open watches on the same query and parameters share one
  re-read per commit.
- A second `Claim.aacquire` on one claim returns `False` instead of
  racing the first.
- A `Watch` opens once; a second `async with` on it raises
  `StateError`.

## 0.2.0

- `claim` waits on `{path}-claim` so one process can take the file during a switch.
- `close` folds the WAL once, then drops the claim.
- `busy_timeout` is seconds. The default is 5.
- `Replace` is gone. A comparison with `None` raises `WriterError`.

## 0.1.1

- Windows loops have no `add_reader`. One callback still carries the batch.
- The writer sleeps until the commit floor. One `sleep` can return early.

## 0.1.0

- One SQLite file. One writer thread. Reads stay on the calling thread.
- `isolated=True` is the default. A failed write undoes only that write.
- `Select`, `Insert`, `Update`, and `Delete`. `col`, `lit`, `param`, and `.as_()` build expressions.
- `db.watch` yields again when a commit changes a column the query reads.
