# SPDX-License-Identifier: Apache-2.0
"""asyncio forms of the typed ``Db`` (OliviaDB/oliviadb#105, #104).

``AsyncDb(db)`` wraps a ``Db`` (HTTP or native) so that an ``async`` application does not block
its event loop: each request runs on a worker thread (``asyncio.to_thread``) of the default
executor, and the client under it, which is thread-safe, carries many of them at once. A listing
is read as ``async for node in adb.list_all(path)`` (one page per hop to a thread, not one per
node), a change stream as ``async for change in adb.watch_stream(path)``.

Retry safety is the client's, unchanged: a read is sent again after a lost answer, a write that
was sent and got no answer raises ``OutcomeUnknownError`` and is never sent again. Cancelling the
task that awaits a request (``asyncio.timeout``, ``Task.cancel``) abandons the wait, not the
request: it still runs to its end on its thread, so a cancelled write may have been applied;
read before you write it again. Apply a deadline to a write with the client's own
(``NativeClient.timeout``), which cancels the request on the server as far as it can.

**Typed requests without a thread (OliviaDB/oliviadb#105).** Over an asyncio native client
(``AsyncDb.native(client)``, or ``AsyncDb(client)``) every typed method (``get``, ``list``,
``insert``, ``update``, ``put``, ``delete``, ``lookup``, ``search``, ``get_many``, ``count``, ``sum``, ``min``, ``max``,
``insert_many``, ``list_include``, ``txn``, ``list_all``, ``watch_stream``...) is a coroutine on the
event loop: the typed ``Db`` methods are written once as generators of requests (``dsl._Req``), a
blocking connection answers them on the calling thread and ``AsyncDb`` awaits them on the asyncio
client, so the two cannot differ in what they send, **no thread of any executor is used**, and
cancelling the task cancels the request on the server (``asyncio.CancelledError`` sends CANCEL).
Over a ``Db`` that is not built on an asyncio client (HTTP, the blocking native client) the
transport is blocking, and each call runs on a worker thread (``asyncio.to_thread``) of the default
executor (``min(32, cpu + 4)`` of them): the retry notes below then apply, and a cancelled task only
abandons the wait.

A transaction is ``async with adb.txn() as t``: the operations ``t`` collects are in memory and
do not block, the commit at the end of the block is awaited. Read inside it with
``await t.get_async(p)`` and ``await t.update_checked_async(p, f)`` (over an asyncio client; ``t.get``
and ``t.update_checked`` block the loop), or use ``await adb.run_txn(f)``, where ``f`` is an ``async
def`` taking the transaction (run again on a 412) or a plain function (run on a thread).
"""

from __future__ import annotations

import asyncio
import inspect
from collections.abc import AsyncIterator, Callable, Iterable
from contextlib import asynccontextmanager, suppress
from dataclasses import replace
from typing import Any, TypeVar, cast

from . import OliviaDbError, _Batch, dsl
from .dsl import (
    Batch,
    Change,
    Db,
    DecodeError,
    Deletable,
    Gettable,
    Insertable,
    InsertedMany,
    ItemOutcome,
    M,
    N,
    Node,
    P,
    Page,
    Path,
    Puttable,
    Searchable,
    Txn,
    Updatable,
    Written,
    _AConn,
    _insert_op,
    change_of,
)
from .native_async import AsyncNativeClient, CallToken, ReconnectingAsyncNativeClient, SyncBridge

__all__ = ["AsyncDb"]

_T = TypeVar("_T")
_END: Any = object()


def _no_blocking_next() -> Any:
    raise RuntimeError(
        "Page.following() is blocking: from async code read the next page with "
        "`await adb.list(..., after=page.next)` or `adb.list_all`"
    )


class AsyncDb:
    """The ``Db`` for ``async`` code; see the module's text. Create it over a ``Db`` (or give it a
    client: ``AsyncDb(OliviaDbClient(...))``, ``AsyncDb.native(async_client)``)."""

    def __init__(self, db: Db | Any) -> None:
        self._aconn: _AConn | None = None
        if isinstance(db, (AsyncNativeClient, ReconnectingAsyncNativeClient)):
            # Typed requests are awaited on the asyncio client itself (no thread); the bridge is for
            # blocking code that wants the same connection (``self.db``, ``run_txn`` with a plain function).
            self._aconn = _AConn(db)
            db = SyncBridge(db, asyncio.get_running_loop())
        self.db: Db = db if isinstance(db, Db) else Db(db)

    @classmethod
    def native(cls, client: AsyncNativeClient | ReconnectingAsyncNativeClient) -> AsyncDb:
        """A typed database over an asyncio native client (create it inside the running loop)."""
        return cls(client)

    async def _run(self, f: Callable[..., _T], *a: Any, **k: Any) -> _T:
        token = CallToken()

        def call() -> _T:
            token.install()
            try:
                return f(*a, **k)
            finally:
                CallToken.uninstall()

        try:
            return await asyncio.to_thread(call)
        except asyncio.CancelledError:
            # The requests this call has in flight over an asyncio client are cancelled on the
            # server; over a blocking client the wait is only abandoned (the module's text).
            token.cancel()
            raise

    async def _call(self, name: str, *a: Any, **k: Any) -> Any:
        """The typed method ``name``: awaited on the asyncio client, or on a worker thread."""
        if self._aconn is not None:
            return await self.db._adrive(self.db._g(name, *a, **k), self._aconn)
        return await self._run(getattr(self.db, name), *a, **k)

    # reads
    async def get(self, p: Gettable[M], **kw: Any) -> M:
        return cast(M, await self._call("get", p, **kw))

    async def get_versioned(self, p: Gettable[M], **kw: Any) -> tuple[M, int]:
        return cast("tuple[M, int]", await self._call("get_versioned", p, **kw))

    async def get_many(self, paths: Iterable[Gettable[M]], **kw: Any) -> Batch[M]:
        return cast("Batch[M]", await self._call("get_many", list(paths), **kw))

    async def get_cuts(self, p: Any, **kw: Any) -> Any:
        return await self._call("get_cuts", p, **kw)

    async def list(self, c: Any, **kw: Any) -> Page[Any]:
        page = cast("Page[Any]", await self._call("list", c, **kw))
        if self._aconn is not None and page._more is not None:
            # The page's own continuation is blocking code; this is not.
            page = replace(page, _more=_no_blocking_next)
        return page

    async def list_include(self, c: Any, field: Callable[[Any], Any], of: Callable[[Any], Any], **kw: Any) -> Any:
        return await self._call("list_include", c, field, of, **kw)

    async def lookup(self, k: Any) -> Any:
        return await self._call("lookup", k)

    async def count(self, c: Any, **kw: Any) -> int:
        return cast(int, await self._call("count", c, **kw))

    async def sum(self, c: Any, field: Any, **kw: Any) -> Any:
        return await self._call("sum", c, field, **kw)

    async def min(self, c: Any, field: Any, **kw: Any) -> Any:
        return await self._call("min", c, field, **kw)

    async def max(self, c: Any, field: Any, **kw: Any) -> Any:
        return await self._call("max", c, field, **kw)

    async def lookup_page(self, k: Any, **kw: Any) -> Page[Any]:
        return cast("Page[Any]", await self._call("lookup_page", k, **kw))

    async def lookup_count(self, k: Any, **kw: Any) -> int:
        return cast(int, await self._call("lookup_count", k, **kw))

    async def search(self, s: Searchable[Any], text: str, **kw: Any) -> Any:
        return await self._call("search", s, text, **kw)

    async def get_untyped(self, p: Path, **kw: Any) -> Node:
        return cast(Node, await self._call("get_untyped", p, **kw))

    async def list_untyped(self, p: Path, **kw: Any) -> Page[Node]:
        return cast("Page[Node]", await self._call("list_untyped", p, **kw))

    async def list_all(self, c: Any, **kw: Any) -> AsyncIterator[Any]:
        """``async for node in adb.list_all(path)``: every node of a listing as one snapshot (a page
        is one request; over a blocking client one hop to a thread)."""
        if self._aconn is not None:
            as_of = kw.pop("as_of", None)
            snapshot = kw.pop("snapshot", True)
            pin = snapshot and as_of is None  # the first page's version, unless the profile refuses it
            soft = False
            after = kw.pop("after", None)
            seen = str(after) if after is not None and type(after).__name__ == "_Next" else None
            while True:
                try:
                    page = await self.list(c, after=after, as_of=as_of, **kw)
                except OliviaDbError as e:
                    # A profile without ``as_of allowed`` refuses the pinned continuation (403): read it
                    # again, and the following pages, without (OliviaDB/oliviadb#252).
                    if not (soft and as_of is not None and e.refuses_as_of):
                        raise
                    as_of, pin, soft = None, False, False
                    page = await self.list(c, after=after, as_of=None, **kw)
                if as_of is None and pin:
                    as_of, soft = page.version, True
                for node in page.nodes:
                    yield node
                if page.next is None:
                    return
                if str(page.next) == seen:
                    raise DecodeError(
                        "the listing's next did not advance: stopped instead of reading the same page again"
                    )
                seen = str(page.next)
                after = page.next
        pages = self.db.list_pages(c, **kw)
        while True:
            page = await asyncio.to_thread(next, pages, _END)
            if page is _END:
                return
            for node in page.nodes:
                yield node

    async def watch_stream(self, *paths: Any, from_: str = "now") -> AsyncIterator[Change[Any]]:
        """``async for change in adb.watch_stream(path)``: the changes as they come over the native
        protocol, until the loop leaves the ``async for`` (the stream is then cancelled)."""
        if self._aconn is not None:
            types = {k: m for p in paths for k, m in p.watch_types().items()}
            stream = self._aconn.client.changes([p.path.text for p in paths], from_)
            try:
                async for c in stream:
                    yield change_of(c.to_json(), types, self.db._layout_fields)
            finally:
                await stream.aclose()
            return
        it = self.db.watch_stream(*paths, from_=from_)
        try:
            while True:
                c = await asyncio.to_thread(next, it, _END)
                if c is _END:
                    return
                yield c
        finally:
            # Closing the generator cancels the stream; it may be waiting in a thread for a record
            # (``next`` is then still running): ``close`` raises ValueError for it, and the stream
            # is cancelled by the client's own close at the end of that wait.
            with suppress(ValueError):
                await asyncio.to_thread(it.close)

    # writes
    async def insert(self, c: Insertable[M, N], new: N, **kw: Any) -> Written:
        return cast(Written, await self._call("insert", c, new, **kw))

    async def insert_many(
        self, c: Any, items: Iterable[Any], *, chunk: int = 100, concurrency: int = 1
    ) -> InsertedMany:
        """``Db.insert_many`` as a coroutine: over an asyncio client the chunks are tasks on the
        loop (up to ``concurrency`` in flight, no thread); the rules are the blocking method's."""
        if self._aconn is None:
            return cast(
                InsertedMany, await self._run(self.db.insert_many, c, list(items), chunk=chunk, concurrency=concurrency)
            )
        ops: list[dict[str, Any]] = []
        for new in items:
            path, body = _insert_op(c, new, None)
            ops.append({"op": "insert", "path": path.text, **body})
        size = max(1, min(chunk, 1000))
        paths = [str(o["path"]) for o in ops]
        starts = list(range(0, len(ops), size))
        results: list[ItemOutcome | None] = [None] * len(ops)
        stop = asyncio.Event()
        cursor = [0]
        by_root = [False]
        aconn = self._aconn

        async def work() -> None:
            while True:
                if concurrency <= 1 and stop.is_set():
                    return
                i = cursor[0]
                cursor[0] += 1
                if i >= len(starts):
                    return
                a = starts[i]
                batch = _Batch(paths, a, min(a + size, len(ops)), by_root, concurrency <= 1)
                while (tx := batch.next()) is not None:
                    try:
                        await aconn.txn({"ops": ops[tx[0] : tx[1]]})
                    except Exception as e:
                        batch.done(*tx, e)
                    else:
                        batch.done(*tx, None)
                for s, end, sent, err in batch.out:
                    if not sent:
                        continue
                    if err is not None:
                        stop.set()
                    results[s:end] = [ItemOutcome(err is None, True, err)] * (end - s)

        await asyncio.gather(*(work() for _ in range(max(1, min(concurrency, len(starts))))))
        return InsertedMany([o or ItemOutcome(False, False, None) for o in results])

    async def put(self, c: Puttable[M, N], new: N) -> Written:
        return cast(Written, await self._call("put", c, new))

    async def update(self, p: Updatable[M, P], patch: P) -> Written:
        return cast(Written, await self._call("update", p, patch))

    async def delete(self, p: Deletable[M], **kw: Any) -> Written:
        return cast(Written, await self._call("delete", p, **kw))

    async def run_txn(self, f: Callable[[Txn], Any], *, retries: int | None = None) -> Written:
        """``f``'s operations as one transaction, run again on a 412 (at most ``retries`` times,
        default ``dsl.TXN_RETRIES``, read at each call, like ``Db.run_txn``). ``f`` is an ``async
        def`` taking the transaction (it may ``await t.get_async(..)``), or a plain function, which
        runs on a thread. ``f`` **may run more than once** (``t.attempt`` is the number of the run,
        from 1): keep side effects out of it. A plain function that returns a coroutine (a lambda
        calling an ``async def``) is refused with ``TypeError`` before anything is sent: it used to
        commit a transaction without operations (OliviaDB/oliviadb#347); pass the ``async def``
        itself."""
        if not inspect.iscoroutinefunction(f):
            return await self._run(self.db.run_txn, f, retries=retries)
        n = dsl.TXN_RETRIES if retries is None else retries
        if n < 0:
            raise ValueError("retries must not be negative")
        last: OliviaDbError | None = None
        for attempt in range(1, n + 2):
            t = Txn(self.db)
            t._async = self
            t.attempt = attempt
            try:
                await f(t)
                return cast(Written, await self._call("_commit", t))
            except OliviaDbError as e:
                if e.status != 412 or e.problem.get("field") is not None:
                    raise
                last = e
            finally:
                t._seal()
        assert last is not None
        raise last

    @asynccontextmanager
    async def txn(self) -> AsyncIterator[Txn]:
        """``async with adb.txn() as t``: operations collected in memory, committed (awaited) at the
        end of the block, none when it raises."""
        t = Txn(self.db)
        t._async = self
        try:
            yield t
            t.written = cast(Written, await self._call("_commit", t))
        finally:
            t._seal()
