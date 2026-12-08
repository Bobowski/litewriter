import asyncio
import threading

import apsw
import pytest

from conftest import insert
from litewriter import LiteWriter, QueryError, Select, StateError, Tx, col, param
from litewriter.watch import Watch


def insert_u(tx: Tx, body: str) -> None:
    tx.execute("INSERT INTO u(body) VALUES (:body)", body=body)


def rename(tx: Tx, body: str) -> None:
    tx.execute("UPDATE t SET body = :body", body=body)


PAGE = Select("id", "body", from_="t", order_by="id")
IDS = Select("id", from_="t", order_by="id")


async def test_two_watches_wake_from_one_commit(db: LiteWriter) -> None:
    async with db.watch(PAGE) as page, db.watch(IDS) as ids:
        rows = aiter(page)
        keys = aiter(ids)
        assert await anext(rows) == []
        assert await anext(keys) == []
        await db.write(insert, "hi")
        assert await anext(rows) == [(1, "hi")]
        assert await anext(keys) == [(1,)]


async def test_three_watches_on_one_table_wake_together(
    db: LiteWriter,
) -> None:
    q = "SELECT count(*) FROM t"
    async with (
        db.watch(q) as first,
        db.watch(q) as second,
        db.watch(q) as third,
    ):
        streams = [aiter(first), aiter(second), aiter(third)]
        for stream in streams:
            assert await anext(stream) == [(0,)]
        await db.write(insert, "hi")
        for stream in streams:
            assert await anext(stream) == [(1,)]


def setup_extras(tx: Tx) -> None:
    tx.execute(
        "CREATE TABLE parent(id INTEGER PRIMARY KEY);"
        "CREATE TABLE child("
        "id INTEGER PRIMARY KEY,"
        "pid INT REFERENCES parent(id) ON DELETE CASCADE"
        ");"
        "CREATE TABLE u(id INTEGER PRIMARY KEY, email TEXT UNIQUE, n INT);"
        "CREATE TABLE log(msg TEXT);"
        "CREATE TRIGGER tr AFTER UPDATE OF body ON t"
        " BEGIN INSERT INTO log(msg) VALUES ('x'); END;"
        "INSERT INTO parent VALUES (1);"
        "INSERT INTO child VALUES (1, 1);"
        "INSERT INTO u VALUES (1, 'a@x', 0);"
        "INSERT INTO t(body) VALUES ('a')"
    )


async def test_a_trigger_write_wakes_the_touched_table(
    db: LiteWriter,
) -> None:
    await db.write(setup_extras)
    async with db.watch("SELECT count(*) FROM log") as live:
        it = aiter(live)
        assert await anext(it) == [(0,)]

        def touch(tx: Tx) -> None:
            tx.execute("UPDATE t SET body = 'b'")

        await db.write(touch)
        assert await anext(it) == [(1,)]


async def test_a_cascade_delete_wakes_the_child_watch(
    db: LiteWriter,
) -> None:
    await db.write(setup_extras)
    async with db.watch("SELECT count(*) FROM child") as live:
        it = aiter(live)
        assert await anext(it) == [(1,)]

        def touch(tx: Tx) -> None:
            tx.execute("DELETE FROM parent WHERE id = 1")

        await db.write(touch)
        assert await anext(it) == [(0,)]


async def test_an_upsert_wakes_the_updated_column(db: LiteWriter) -> None:
    await db.write(setup_extras)
    async with db.watch("SELECT n FROM u") as live:
        it = aiter(live)
        assert await anext(it) == [(0,)]

        def touch(tx: Tx) -> None:
            tx.execute(
                "INSERT INTO u(email, n) VALUES ('a@x', 3)"
                " ON CONFLICT(email) DO UPDATE SET n = excluded.n"
            )

        await db.write(touch)
        assert await anext(it) == [(3,)]


async def test_an_update_of_the_source_wakes_a_generated_column(
    db: LiteWriter,
) -> None:
    def setup(tx: Tx) -> None:
        tx.execute(
            "CREATE TABLE docs (id INTEGER PRIMARY KEY, data TEXT NOT NULL);"
            "ALTER TABLE docs ADD COLUMN done INTEGER"
            " GENERATED ALWAYS AS (data->>'done') VIRTUAL;"
            "INSERT INTO docs(data) VALUES ('{\"done\": false}')"
        )

    await db.write(setup)
    async with db.watch("SELECT id FROM docs WHERE done = 1") as live:
        it = aiter(live)
        assert await anext(it) == []

        def finish(tx: Tx) -> None:
            tx.execute("UPDATE docs SET data = json_set(data, '$.done', json('true'))")

        await db.write(finish)
        assert await asyncio.wait_for(anext(it), 2) == [(1,)]


async def test_executemany_wakes_the_watch(db: LiteWriter) -> None:
    async with db.watch("SELECT count(*) FROM t") as live:
        it = aiter(live)
        assert await anext(it) == [(0,)]

        def touch(tx: Tx) -> None:
            tx.executemany(
                "INSERT INTO t(body) VALUES (:body)",
                [{"body": "a"}, {"body": "b"}],
            )

        await db.write(touch)
        assert await anext(it) == [(2,)]


async def test_a_multi_statement_write_wakes_every_touched_watch(
    db: LiteWriter,
) -> None:
    await db.write(setup_extras)
    async with (
        db.watch("SELECT n FROM u") as u_live,
        db.watch("SELECT count(*) FROM log") as log_live,
    ):
        u_it = aiter(u_live)
        log_it = aiter(log_live)
        assert await anext(u_it) == [(0,)]
        assert await anext(log_it) == [(0,)]

        def touch(tx: Tx) -> None:
            tx.execute(
                "UPDATE u SET n = :n WHERE id = 1;INSERT INTO log(msg) VALUES (:m)",
                n=7,
                m="x",
            )

        await db.write(touch)
        assert await anext(u_it) == [(7,)]
        assert await anext(log_it) == [(1,)]


async def test_an_unpreparable_write_wakes_every_watch(
    db: LiteWriter,
) -> None:
    await db.write(insert, "a")
    async with db.watch("SELECT count(*) FROM t") as live:
        it = aiter(live)
        assert await anext(it) == [(1,)]

        def create_and_fill(tx: Tx) -> None:
            tx.execute("CREATE TABLE z(a); INSERT INTO z VALUES (1)")

        await db.write(create_and_fill)
        assert db._track._unknown
        assert live._gen == 1

        def other(tx: Tx) -> None:
            tx.execute("INSERT INTO z VALUES (2)")

        await db.write(other)
        assert not db._track._unknown
        assert live._gen == 1


async def test_a_write_through_value_is_tracked(db: LiteWriter) -> None:
    await db.write(insert, "a")
    async with db.watch("SELECT body FROM t") as live:
        it = aiter(live)
        assert await anext(it) == [("a",)]

        def touch(tx: Tx) -> int:
            return tx.value("UPDATE t SET body = 'b' RETURNING id")

        assert await db.write(touch) == 1
        assert await anext(it) == [("b",)]


async def test_the_effect_cache_is_capped(db: LiteWriter) -> None:
    def many(tx: Tx) -> None:
        for i in range(1_100):
            tx.execute(f"INSERT INTO t(body) VALUES ('x{i}')")

    async with db.watch("SELECT count(*) FROM t"):
        await db.write(many)
    assert len(db._track._effects) <= 1024


async def test_a_repeated_insert_wakes_the_watch(db: LiteWriter) -> None:
    await db.write(insert, "hi")
    async with db.watch(PAGE) as live:
        it = aiter(live)
        assert await anext(it) == [(1, "hi")]
        await db.write(insert, "yo")
        assert await anext(it) == [(1, "hi"), (2, "yo")]


async def test_a_repeated_update_wakes_the_watch(db: LiteWriter) -> None:
    await db.write(insert, "hi")
    await db.write(rename, "a")
    async with db.watch("SELECT body FROM t") as live:
        it = aiter(live)
        assert await anext(it) == [("a",)]
        await db.write(rename, "b")
        assert await anext(it) == [("b",)]


async def test_watch_yields_now_then_the_new_rows(db: LiteWriter) -> None:
    async with db.watch(PAGE) as live:
        it = aiter(live)
        assert await anext(it) == []
        await db.write(insert, "hi")
        assert await anext(it) == [(1, "hi")]


async def test_watch_into_builds_rows(db: LiteWriter) -> None:
    async with db.watch(IDS, lambda id_: id_ * 10) as live:
        it = aiter(live)
        assert await anext(it) == []
        await db.write(insert, "hi")
        assert await anext(it) == [10]


async def test_watch_params_and_auto_binds(db: LiteWriter) -> None:
    await db.write(insert, "a")
    q = Select("body", from_="t", where=col("body") == "a")
    async with db.watch(q) as live:
        it = aiter(live)
        assert await anext(it) == [("a",)]
        await db.write(rename, "b")
        assert await anext(it) == []


async def test_a_param_named_into(db: LiteWriter) -> None:
    await db.write(insert, "a")
    async with db.watch("SELECT body FROM t WHERE body = :into", into=9) as live:
        it = aiter(live)
        assert await anext(it) == []


async def test_raw_sql_through_a_view_wakes(db: LiteWriter) -> None:
    def make(tx: Tx) -> None:
        tx.execute(
            "CREATE VIEW longest AS SELECT body FROM t ORDER BY length(body) DESC"
        )

    await db.write(make)
    async with db.watch("SELECT body FROM longest WHERE body LIKE :p", p="%a%") as live:
        it = aiter(live)
        assert await anext(it) == []
        await db.write(insert, "abc")
        assert await anext(it) == [("abc",)]


async def test_other_table_does_not_wake(db: LiteWriter) -> None:
    def make(tx: Tx) -> None:
        tx.execute("CREATE TABLE u(id INTEGER PRIMARY KEY, body TEXT NOT NULL)")

    await db.write(make)
    async with db.watch(PAGE) as live:
        it = aiter(live)
        assert await anext(it) == []
        await db.write(insert_u, "x")
        with pytest.raises(TimeoutError):
            await asyncio.wait_for(anext(it), 0.05)


async def test_two_writes_yield_the_newest_once(db: LiteWriter) -> None:
    async with db.watch(PAGE) as live:
        it = aiter(live)
        assert await anext(it) == []
        await db.write(insert, "a")
        await db.write(insert, "b")
        assert await anext(it) == [(1, "a"), (2, "b")]
        with pytest.raises(TimeoutError):
            await asyncio.wait_for(anext(it), 0.05)


async def test_same_rows_do_not_yield_again(db: LiteWriter) -> None:
    async with db.watch(IDS) as live:
        it = aiter(live)
        assert await anext(it) == []
        await db.write(insert, "a")
        assert await anext(it) == [(1,)]
        await db.write(rename, "b")
        with pytest.raises(TimeoutError):
            await asyncio.wait_for(anext(it), 0.05)


async def test_rolled_back_write_does_not_wake(db: LiteWriter) -> None:
    def boom(tx: Tx) -> None:
        tx.execute("INSERT INTO t(body) VALUES ('no')")
        raise RuntimeError("nope")

    async with db.watch(PAGE) as live:
        it = aiter(live)
        assert await anext(it) == []
        with pytest.raises(RuntimeError, match="nope"):
            await db.write(boom)
        with pytest.raises(TimeoutError):
            await asyncio.wait_for(anext(it), 0.05)
        assert db.value("SELECT count(*) FROM t") == 0


async def test_close_stops_the_watch(db: LiteWriter) -> None:
    async with db.watch(PAGE) as live:
        it = aiter(live)
        assert await anext(it) == []
        waiting = asyncio.create_task(anext(it))
        await asyncio.sleep(0)
        await asyncio.to_thread(db.close)
        with pytest.raises(StopAsyncIteration):
            await waiting


def set_seen(tx: Tx, seen: int) -> None:
    tx.execute("UPDATE t SET seen = :seen WHERE id = 1", seen=seen)


def set_body(tx: Tx, body: str) -> None:
    tx.execute("UPDATE t SET body = :body WHERE id = 1", body=body)


async def test_other_column_does_not_reread(
    db: LiteWriter, monkeypatch: pytest.MonkeyPatch
) -> None:
    def alter(tx: Tx) -> None:
        tx.execute("ALTER TABLE t ADD COLUMN seen INTEGER NOT NULL DEFAULT 0")

    await db.write(alter)
    await db.write(insert, "hi")
    reads = 0
    original = Watch._read

    def counted(self: Watch):
        nonlocal reads
        reads += 1
        return original(self)

    monkeypatch.setattr(Watch, "_read", counted)
    async with db.watch("SELECT body FROM t WHERE id = 1") as live:
        it = aiter(live)
        assert await anext(it) == [("hi",)]
        assert reads == 1
        waiter = asyncio.create_task(anext(it))
        await asyncio.sleep(0)
        await db.write(set_seen, 4)
        await asyncio.sleep(0)
        assert reads == 1
        assert not waiter.done()
        waiter.cancel()
        with pytest.raises(asyncio.CancelledError):
            await waiter


async def test_watched_column_wakes(db: LiteWriter) -> None:
    def alter(tx: Tx) -> None:
        tx.execute("ALTER TABLE t ADD COLUMN seen INTEGER NOT NULL DEFAULT 0")

    await db.write(alter)
    await db.write(insert, "hi")
    async with db.watch("SELECT body FROM t WHERE id = 1") as live:
        it = aiter(live)
        assert await anext(it) == [("hi",)]
        await db.write(set_body, "yo")
        assert await anext(it) == [("yo",)]


async def test_count_ignores_an_update_and_sees_an_insert(
    db: LiteWriter, monkeypatch: pytest.MonkeyPatch
) -> None:
    reads = 0
    original = Watch._read

    def counted(self: Watch):
        nonlocal reads
        reads += 1
        return original(self)

    monkeypatch.setattr(Watch, "_read", counted)
    async with db.watch("SELECT count(*) FROM t") as live:
        it = aiter(live)
        assert await anext(it) == [(0,)]
        assert reads == 1
        waiter = asyncio.create_task(anext(it))
        await asyncio.sleep(0)
        await db.write(rename, "x")
        await asyncio.sleep(0)
        assert reads == 1
        waiter.cancel()
        with pytest.raises(asyncio.CancelledError):
            await waiter
        await db.write(insert, "hi")
        assert await anext(it) == [(1,)]
        assert reads == 2


def test_watch_outside_with_raises(db: LiteWriter) -> None:
    live = db.watch(PAGE)

    async def pull() -> None:
        await anext(live)

    with pytest.raises(StateError, match="async with"):
        asyncio.run(pull())


async def test_watch_reports_tables_and_columns(db: LiteWriter) -> None:
    live = db.watch(Select("id", "body", from_="t", where=col("id") > param("x")), x=0)
    async with live:
        assert live.tables == frozenset({"t"})
        assert ("t", "id") in live.columns


class Plain:
    def __init__(self, *a: object) -> None:
        self.a = a


async def test_watch_compares_raw_rows_not_built_objects(db: LiteWriter) -> None:
    """An equal-update wakes no watch even when into hides __eq__."""
    await db.write(insert, "x")

    def same(tx: Tx) -> None:
        tx.execute("UPDATE t SET body = body")

    async with db.watch("SELECT id, body FROM t", Plain) as live:
        it = aiter(live)
        first = await anext(it)
        assert isinstance(first[0], Plain)
        await db.write(same)
        with pytest.raises(TimeoutError):
            await asyncio.wait_for(anext(it), 0.3)
        await db.write(rename, "y")
        rows = await asyncio.wait_for(anext(it), 1)
        assert isinstance(rows[0], Plain)
        assert rows[0].a == (1, "y")


async def test_a_watch_opened_after_stop_raises(
    db: LiteWriter, monkeypatch: pytest.MonkeyPatch
) -> None:
    real = LiteWriter._dependencies

    def stopped(
        self: LiteWriter, q: str
    ) -> tuple[frozenset[str], frozenset[tuple[str, str]]]:
        found = real(self, q)
        self._track.stop_all()
        return found

    monkeypatch.setattr(LiteWriter, "_dependencies", stopped)
    with pytest.raises(StateError, match="closed"):
        async with db.watch("SELECT count(*) FROM t"):
            pass
    assert not db._track._watches


def test_watch_into_as_a_keyword_raises(db: LiteWriter) -> None:
    with pytest.raises(QueryError, match="into is positional"):
        db.watch("SELECT id FROM t", into=tuple)


def setup_parent_log(tx: Tx) -> None:
    tx.execute(
        "CREATE TABLE parent(id INTEGER PRIMARY KEY, name TEXT);"
        "CREATE TABLE log(id INTEGER PRIMARY KEY, msg TEXT)"
    )


def ins_parent(tx: Tx, name: str) -> None:
    tx.execute("INSERT INTO parent(name) VALUES (:name)", name=name)


async def test_a_temp_trigger_created_in_a_job_wakes_the_watch(
    db: LiteWriter,
) -> None:
    """A TEMP trigger makes the cached effect of an INSERT stale."""
    await db.write(setup_parent_log)
    async with db.watch("SELECT count(*) FROM log") as live:
        it = aiter(live)
        assert await anext(it) == [(0,)]
        await db.write(ins_parent, "a")

        def trigger(tx: Tx) -> None:
            tx.execute(
                "CREATE TEMP TRIGGER tt AFTER INSERT ON parent"
                " BEGIN INSERT INTO log(msg) VALUES ('t'); END"
            )

        await db.write(trigger)
        await db.write(ins_parent, "b")
        assert await asyncio.wait_for(anext(it), 2) == [(1,)]


async def test_a_trigger_from_another_connection_wakes_the_watch(
    db: LiteWriter,
) -> None:
    """A trigger added by another connection bumps the schema version."""
    await db.write(setup_parent_log)
    async with db.watch("SELECT count(*) FROM log") as live:
        it = aiter(live)
        assert await anext(it) == [(0,)]
        await db.write(ins_parent, "a")
        other = apsw.Connection(str(db.path))
        try:
            other.execute(
                "CREATE TRIGGER tt AFTER INSERT ON parent"
                " BEGIN INSERT INTO log(msg) VALUES ('t'); END"
            )
        finally:
            other.close()
        await db.write(ins_parent, "b")
        assert await asyncio.wait_for(anext(it), 2) == [(1,)]


async def test_a_rowid_update_wakes_the_watch(db: LiteWriter) -> None:
    await db.write(insert, "a")

    def bump(tx: Tx) -> None:
        tx.execute("UPDATE t SET rowid = rowid + 1 WHERE id = 1")

    async with db.watch("SELECT rowid FROM t") as live:
        it = aiter(live)
        assert await anext(it) == [(1,)]
        await db.write(bump)
        assert await asyncio.wait_for(anext(it), 2) == [(2,)]


async def test_a_rowid_update_without_an_alias_wakes(db: LiteWriter) -> None:
    def setup(tx: Tx) -> None:
        tx.execute("CREATE TABLE t2(x TEXT)")
        tx.execute("INSERT INTO t2(x) VALUES ('a')")

    await db.write(setup)

    def bump(tx: Tx) -> None:
        tx.execute("UPDATE t2 SET rowid = rowid + 1")

    async with db.watch("SELECT rowid FROM t2") as live:
        it = aiter(live)
        assert await anext(it) == [(1,)]
        await db.write(bump)
        assert await asyncio.wait_for(anext(it), 2) == [(2,)]


async def test_identical_watches_share_the_reread(
    db: LiteWriter, monkeypatch: pytest.MonkeyPatch
) -> None:
    reads = 0
    original = Watch._read

    def counted(self: Watch):
        nonlocal reads
        reads += 1
        return original(self)

    monkeypatch.setattr(Watch, "_read", counted)
    async with db.watch(PAGE) as a, db.watch(PAGE) as b:
        assert await anext(aiter(a)) == []
        assert await anext(aiter(b)) == []
        reads = 0
        await db.write(insert, "x")
        results = await asyncio.gather(anext(aiter(a)), anext(aiter(b)))
        assert results == [[(1, "x")], [(1, "x")]]
        assert reads == 1


async def test_an_attach_in_a_write_keeps_watches_working(db: LiteWriter) -> None:
    def attach(tx: Tx) -> None:
        tx.execute("ATTACH ':memory:' AS scratch")

    async with db.watch(PAGE) as live:
        it = aiter(live)
        assert await anext(it) == []
        await db.write(attach)
        await db.write(insert, "x")
        assert await asyncio.wait_for(anext(it), 2) == [(1, "x")]


async def test_a_watch_on_a_missing_table_is_a_query_error(db: LiteWriter) -> None:
    with pytest.raises(QueryError, match="prepare"):
        async with db.watch("SELECT * FROM nope"):
            pass


async def test_a_watch_opens_once(db: LiteWriter) -> None:
    watch = db.watch(PAGE)
    async with watch:
        with pytest.raises(StateError, match="already open"):
            await watch.__aenter__()


async def test_a_missing_param_with_a_watch_is_a_query_error(
    db: LiteWriter,
) -> None:
    async with db.watch(PAGE):

        def bad(tx: Tx) -> None:
            tx.execute("INSERT INTO t(body) VALUES (:nope)")

        with pytest.raises(QueryError, match="parameters"):
            await db.write(bad)


async def test_a_commit_during_the_reread_is_not_lost(
    db: LiteWriter, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A commit that lands while a shared re-read runs wakes the watch again.

    The re-read saw the rows from before that commit. The shared cache
    must not hand those rows back as the answer for the new commit.
    """
    original = Watch._read
    late = {"armed": False}

    def read_then_commit(self: Watch):
        rows = original(self)
        if late["armed"]:
            late["armed"] = False
            # The writer commits after this read took its rows.
            worker = threading.Thread(
                target=lambda: db.submit(insert, "late").result(timeout=2)
            )
            worker.start()
            worker.join()
        return rows

    monkeypatch.setattr(Watch, "_read", read_then_commit)
    async with db.watch(PAGE) as live:
        it = aiter(live)
        assert await anext(it) == []
        late["armed"] = True
        await db.write(insert, "first")
        rows = await asyncio.wait_for(anext(it), 2)
        if rows == [(1, "first")]:
            rows = await asyncio.wait_for(anext(it), 2)
        assert rows == [(1, "first"), (2, "late")]


async def test_watch_tables_wakes_on_insert_update_and_delete(
    db: LiteWriter,
) -> None:
    def update(tx: Tx) -> None:
        tx.execute("UPDATE t SET body = 'new'")

    def delete(tx: Tx) -> None:
        tx.execute("DELETE FROM t")

    async with db.watch_tables("t") as changes:
        it = aiter(changes)
        assert await anext(it) is None
        await db.write(insert, "a")
        assert await asyncio.wait_for(anext(it), 2) is None
        await db.write(update)
        assert await asyncio.wait_for(anext(it), 2) is None
        await db.write(delete)
        assert await asyncio.wait_for(anext(it), 2) is None


async def test_watch_tables_ignores_other_tables(db: LiteWriter) -> None:
    await db.write(
        lambda tx: tx.execute("CREATE TABLE u(id INTEGER PRIMARY KEY, body)")
    )
    async with db.watch_tables("t") as changes:
        it = aiter(changes)
        assert await anext(it) is None
        await db.write(insert_u, "other")
        with pytest.raises(TimeoutError):
            await asyncio.wait_for(anext(it), 0.2)


async def test_watch_tables_folds_a_burst(db: LiteWriter) -> None:
    async with db.watch_tables("t") as changes:
        it = aiter(changes)
        assert await anext(it) is None
        for body in ("a", "b", "c"):
            await db.write(insert, body)
        assert await asyncio.wait_for(anext(it), 2) is None
        with pytest.raises(TimeoutError):
            await asyncio.wait_for(anext(it), 0.2)


async def test_watch_tables_skips_a_rolled_back_write(db: LiteWriter) -> None:
    def fails(tx: Tx) -> None:
        insert(tx, "gone")
        raise ValueError("no")

    async with db.watch_tables("t") as changes:
        it = aiter(changes)
        assert await anext(it) is None
        with pytest.raises(ValueError, match="no"):
            await db.write(fails)
        with pytest.raises(TimeoutError):
            await asyncio.wait_for(anext(it), 0.2)


async def test_watch_tables_on_a_view_wakes_on_its_table(db: LiteWriter) -> None:
    await db.write(lambda tx: tx.execute("CREATE VIEW bodies AS SELECT body FROM t"))
    async with db.watch_tables("bodies") as changes:
        assert "t" in changes.tables
        it = aiter(changes)
        assert await anext(it) is None
        await db.write(insert, "a")
        assert await asyncio.wait_for(anext(it), 2) is None


async def test_watch_tables_rejects_a_missing_table(db: LiteWriter) -> None:
    with pytest.raises(QueryError, match="no such table"):
        async with db.watch_tables("nope"):
            pass
    with pytest.raises(QueryError, match="needs a table"):
        db.watch_tables()
    with pytest.raises(QueryError, match="no such table"):
        async with db.watch_tables('t"; DROP TABLE t; --'):
            pass
    assert db.value("SELECT count(*) FROM t") == 0


async def test_close_stops_watch_tables(tmp_path) -> None:
    writer = LiteWriter(tmp_path / "w.sqlite3", hz=0, schema="CREATE TABLE t(x)")
    await asyncio.to_thread(writer.start)
    async with writer.watch_tables("t") as changes:
        it = aiter(changes)
        assert await anext(it) is None
        await writer.aclose()
        with pytest.raises(StopAsyncIteration):
            await asyncio.wait_for(anext(it), 2)


async def test_watch_tables_on_a_temp_table_says_why(db: LiteWriter) -> None:
    await db.write(lambda tx: tx.execute("CREATE TEMP TABLE scratch(x)"))
    with pytest.raises(QueryError, match="TEMP table") as info:
        async with db.watch_tables("scratch"):
            pass
    assert info.value.context["table"] == "scratch"


async def test_watches_share_only_when_the_bound_types_match(db: LiteWriter) -> None:
    """``a=1`` and ``a=1.0`` are equal in Python but bind as INTEGER and REAL."""
    await db.write(lambda tx: tx.execute("INSERT INTO t(body) VALUES ('1'), ('1.0')"))
    q = "SELECT body FROM t WHERE body = :a ORDER BY id"
    async with db.watch(q, a=1) as by_int, db.watch(q, a=1.0) as by_float:
        ints, floats = aiter(by_int), aiter(by_float)
        assert await anext(ints) == [("1",)]
        assert await anext(floats) == [("1.0",)]
        await db.write(
            lambda tx: tx.execute("INSERT INTO t(body) VALUES ('1'), ('1.0')")
        )
        assert await asyncio.wait_for(anext(ints), 2) == [("1",), ("1",)]
        assert await asyncio.wait_for(anext(floats), 2) == db.query(q, a=1.0)


async def test_a_watch_inside_a_snapshot_does_not_poison_the_shared_read(
    db: LiteWriter,
) -> None:
    """A watch read on a pinned snapshot view must not count as fresh.

    Before, the read inside the block saw the data from before the
    commit, stored it as the answer to that commit, and both watches
    missed the commit.
    """
    q = "SELECT count(*) FROM t"
    async with db.watch(q) as first, db.watch(q) as second:
        one, two = aiter(first), aiter(second)
        assert await anext(one) == [(0,)]
        assert await anext(two) == [(0,)]

        async def inside() -> None:
            with db.snapshot():
                assert db.value(q) == 0
                worker = threading.Thread(
                    target=lambda: db.submit(insert, "x").result(timeout=2)
                )
                worker.start()
                worker.join()
                await asyncio.wait_for(anext(one), 0.5)

        with pytest.raises(StateError, match="span an await"):
            await inside()
        assert await asyncio.wait_for(anext(one), 2) == [(1,)]
        assert await asyncio.wait_for(anext(two), 2) == [(1,)]


def test_a_watch_under_a_snapshot_opened_before_the_loop_does_not_spin(
    db: LiteWriter,
) -> None:
    """A snapshot opened before asyncio.run belongs to no task and never ends.

    Before, the watch yielded to the loop forever and used the CPU with
    no first item. It now raises StateError at once.
    """
    import time as clock

    async def first_item() -> object:
        async with db.watch("SELECT count(*) FROM t") as live:
            return await asyncio.wait_for(anext(aiter(live)), 1.0)

    with db.snapshot():
        db.query("SELECT 1")
        started = clock.monotonic()
        with pytest.raises(StateError, match=r"holds a db\.snapshot"):
            asyncio.run(first_item())
        assert clock.monotonic() - started < 0.5
