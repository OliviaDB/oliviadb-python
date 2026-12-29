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
import warnings
from collections.abc import AsyncIterator, Callable, Iterable, Sequence
from contextlib import asynccontextmanager
from dataclasses import replace
from typing import TYPE_CHECKING, Any, Generic, Literal, TypeVar, cast, overload

from . import ConditionFailedError, InvalidRequestError, NotFoundError, OliviaDbError, _Batch, dsl
from .dsl import (
    AsOf,
    Batch,
    Change,
    Db,
    DeclaredCondition,
    DecodeError,
    Deletable,
    Field,
    Filterable,
    Gettable,
    Group,
    H,
    Included,
    Insertable,
    InsertedMany,
    ItemOutcome,
    KeyBound,
    Listable,
    LookupHit,
    M,
    Many,
    N,
    Node,
    Order,
    P,
    Page,
    Path,
    Position,
    Puttable,
    R,
    Ref,
    Scored,
    Searchable,
    Snapshot,
    SumField,
    T,
    Treeable,
    Txn,
    Unique,
    Updatable,
    W,
    Watchable,
    Written,
    _AConn,
    _insert_op,
    change_of,
)
from .native import DEFAULT_CHANGE_CREDIT

if TYPE_CHECKING:
    from . import OliviaDbClient
    from .native import NativeClient, ReconnectingNativeClient
from .native_async import AsyncNativeClient, CallToken, ReconnectingAsyncNativeClient, SyncBridge

__all__ = ["AsyncDb", "AsyncWatchStream"]

_T = TypeVar("_T")
_List = list  # ``list`` is a method of AsyncDb inside the class body


class AsyncWatchStream(Generic[_T]):
    """A change stream of :meth:`AsyncDb.watch_stream` or :meth:`AsyncDb.watch_started`: ``async for
    change in stream``; ``await stream.aclose()`` ends it, and so does leaving ``async with``. It behaves
    as :class:`~oliviadb.dsl.WatchStream` (flow control, ``position``, resumption, ``PositionExpired``)."""

    def __init__(
        self, sync: Any = None, native: Any = None, types: Any = None, layouts: Any = None, renews: bool = False
    ) -> None:
        #: A blocking stream read on a thread, or an asyncio native source (``_AsyncNativeSource``).
        self._sync = sync
        self._native = native
        self._types = types
        self._layouts = layouts
        self.start_position: str | None = (sync if sync is not None else native).start_position
        #: The resumption of the native source (a blocking stream keeps its own).
        self._state = dsl._Resume(self.start_position, renews)
        self._closed = False

    @property
    def start_confirmed(self) -> bool:
        """``True`` when the server confirmed the stream's start position before returning."""
        return self.start_position is not None

    @property
    def position(self) -> str | None:
        """The position after the last change taken (before the first, the start)."""
        if self._sync is not None:
            return cast("str | None", self._sync.position)
        return self._state.position

    def __aiter__(self) -> AsyncWatchStream[_T]:
        return self

    async def __aenter__(self) -> AsyncWatchStream[_T]:
        return self

    async def __aexit__(self, *exc: object) -> None:
        """Leaving ``async with`` ends the stream, as ``aclose()`` does (OliviaDB/oliviadb#354)."""
        await self.aclose()

    async def __anext__(self) -> Change[_T]:
        if self._sync is not None:
            try:
                c = await asyncio.to_thread(next, self._sync, _END)
            except asyncio.CancelledError:
                self._sync.close()  # ends the wait of the thread and the stream
                raise
            if c is _END:
                raise StopAsyncIteration
            return cast("Change[_T]", c)
        while not self._closed:
            try:
                if self._native.ended:
                    await self._native.open(cast(str, self._state.position))
                    self._state.reauthed = False
                record = await self._native.next_record()
            except asyncio.CancelledError:
                await self.aclose()
                raise
            except OliviaDbError as e:
                if self._closed:
                    break
                try:
                    wait = self._state.cut_off(e)
                except OliviaDbError:
                    await self.aclose()
                    raise
                await self._native.drop()
                await asyncio.sleep(wait)
                continue
            self._state.took(record)
            return change_of(record, self._types, self._layouts)
        raise StopAsyncIteration

    async def aclose(self) -> None:
        """Close the underlying stream and release its connection or worker thread."""
        self._closed = True
        if self._sync is not None:
            self._sync.close()
        else:
            await self._native.drop()


class _AsyncNativeSource:
    """A change stream of an asyncio native client, opened again after it is cut off."""

    def __init__(self, client: Any, names: list[str], buffer: int) -> None:
        self._client, self._names, self._buffer = client, names, buffer
        self._changes: Any = None
        self.start_position: str | None = None

    async def open(self, start: str) -> None:
        changes = self._client.changes(self._names, start, self._buffer)
        try:
            self.start_position = await changes.started()
        except OliviaDbError as e:
            raise dsl._named(e, start) from e
        self._changes = changes

    @property
    def ended(self) -> bool:
        """Whether the stream has to be opened (again)."""
        return self._changes is None

    async def next_record(self) -> Any:
        return (await self._changes.__anext__()).to_json()

    async def drop(self) -> None:
        changes, self._changes = self._changes, None
        if changes is not None:
            await changes.aclose()


_END: Any = object()


def _no_blocking_next() -> Any:
    raise RuntimeError(
        "Page.following() is blocking: from async code read the next page with "
        "`await adb.list(..., after=page.next)` or `adb.list_all`"
    )


class AsyncWalk(Generic[M]):
    """The iteration of ``AsyncDb.list_all`` (``async for``): ``one_state`` as ``dsl.Walk``."""

    def __init__(self, items: Callable[[AsyncWalk[M]], AsyncIterator[M]]) -> None:
        self.one_state = True
        self._items = items(self)

    def __aiter__(self) -> AsyncWalk[M]:
        return self

    async def __anext__(self) -> M:
        return await self._items.__anext__()


async def _on_thread(f: Callable[..., _T], /, *a: Any, **k: Any) -> _T:
    """``f`` on a worker thread, as both ``AsyncDb`` classes run blocking code."""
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
        # The requests this call has in flight over an asyncio client are cancelled on the server;
        # over a blocking client the wait is only abandoned (the module's text). Either way a call of
        # several requests sends no further one.
        token.cancel()
        raise


class AsyncDb:
    """The ``Db`` for ``async`` code; see the module's text. Create it over a ``Db`` (or give it a
    client: ``AsyncDb(OliviaDbClient(...))``, ``AsyncDb.native(async_client)``).

    .. deprecated:: 0.7.1
        API 1 is deprecated (keeps working through 0.7); use your classes as the model
        (``oliviadb.model.AsyncEntityDb``) or generate with ``oliviadb codegen --api 2``
        (``oliviadb.v2.AsyncDb``).

    >>> import asyncio, os
    >>> from oliviadb import OliviaDbClient
    >>> from oliviadb.dsl import Path
    >>> async def _demo():
    ...     with OliviaDbClient(os.environ["OLIVIADB_SERVER_URL"], api_key=os.environ["OLIVIADB_API_KEY"]) as c:
    ...         adb = AsyncDb(c)
    ...         page = await adb.list_untyped(Path("Shelf"), limit=1)
    ...         return isinstance(page.nodes, list)
    >>> asyncio.run(_demo())
    True
    """

    def _init_from(
        self,
        db: Db
        | OliviaDbClient
        | NativeClient
        | ReconnectingNativeClient
        | SyncBridge
        | AsyncNativeClient
        | ReconnectingAsyncNativeClient,
    ) -> None:
        self._aconn: _AConn | None = None
        if isinstance(db, (AsyncNativeClient, ReconnectingAsyncNativeClient)):
            # Typed requests are awaited on the asyncio client itself (no thread); the bridge is for
            # blocking code that wants the same connection (``self.db``, ``run_txn`` with a plain function).
            self._aconn = _AConn(db)
            db = SyncBridge(db, asyncio.get_running_loop())
        self.db: Db = db if isinstance(db, Db) else Db._internal(db)

    def __init__(
        self,
        db: Db
        | OliviaDbClient
        | NativeClient
        | ReconnectingNativeClient
        | SyncBridge
        | AsyncNativeClient
        | ReconnectingAsyncNativeClient,
    ) -> None:
        warnings.warn(
            "oliviadb.aio.AsyncDb (API 1) is deprecated (keeps working through 0.7): use your classes "
            "as the model (oliviadb.model.AsyncEntityDb) or oliviadb codegen --api 2 "
            "(oliviadb.v2.AsyncDb)",
            DeprecationWarning,
            stacklevel=2,
        )
        self._init_from(db)

    @classmethod
    def _internal(
        cls,
        db: Db
        | OliviaDbClient
        | NativeClient
        | ReconnectingNativeClient
        | SyncBridge
        | AsyncNativeClient
        | ReconnectingAsyncNativeClient,
    ) -> AsyncDb:
        """Internal constructor used by v2 change streams without emitting an API 1 deprecation warning."""
        inst = cls.__new__(cls)
        inst._init_from(db)
        return inst

    @classmethod
    def native(cls, client: AsyncNativeClient | ReconnectingAsyncNativeClient) -> AsyncDb:
        """A typed database over an asyncio native client (create it inside the running loop)."""
        warnings.warn(
            "oliviadb.aio.AsyncDb (API 1) is deprecated (keeps working through 0.7): use your classes "
            "as the model (oliviadb.model.AsyncEntityDb) or oliviadb codegen --api 2 "
            "(oliviadb.v2.AsyncDb)",
            DeprecationWarning,
            stacklevel=2,
        )
        inst = cls.__new__(cls)
        inst._init_from(client)
        return inst

    async def _run(self, f: Callable[..., _T], *a: Any, **k: Any) -> _T:
        return await _on_thread(f, *a, **k)

    async def _call(self, name: str, *a: Any, **k: Any) -> Any:
        """The typed method ``name``: awaited on the asyncio client, or on a worker thread."""
        if self._aconn is not None:
            return await self.db._adrive(self.db._g(name, *a, **k), self._aconn)
        return await self._run(getattr(self.db, name), *a, **k)

    # reads: the signatures and overloads of ``Db`` (OliviaDB/oliviadb#262), so a type checker
    # sees the same result types on both sides.
    @overload
    async def get(
        self, p: Treeable[M], *, tree: Literal[True], each: int | None = None, as_of: AsOf | None = None
    ) -> M: ...
    @overload
    async def get(self, p: Gettable[M], *, tree: Literal[False] = False, as_of: AsOf | None = None) -> M: ...
    async def get(self, p: Gettable[M], **kw: Any) -> M:
        """Read one typed node (or its subtree with ``tree=True``); async equivalent of :meth:`Db.get`.

        Raises :class:`NotFoundError` (404) when the node does not exist and
        :class:`ForbiddenError` (403) when the access profile refuses the path.
        """
        return cast(M, await self._call("get", p, **kw))

    @overload
    async def get_versioned(
        self, p: Treeable[M], *, tree: Literal[True], each: int | None = None, as_of: AsOf | None = None
    ) -> tuple[M, int]: ...
    @overload
    async def get_versioned(
        self, p: Gettable[M], *, tree: Literal[False] = False, as_of: AsOf | None = None
    ) -> tuple[M, int]: ...
    async def get_versioned(self, p: Gettable[M], **kw: Any) -> tuple[M, int]:
        """Read one typed node and its commit version as ``(node, version)``; async equivalent of
        :meth:`Db.get_versioned`."""
        return cast("tuple[M, int]", await self._call("get_versioned", p, **kw))

    async def get_many(
        self, paths: Iterable[Gettable[M]], *, tree: bool = False, each: int | None = None, as_of: AsOf | None = None
    ) -> Batch[M]:
        """Read several typed paths in one batch; async equivalent of :meth:`Db.get_many`."""
        return cast("Batch[M]", await self._call("get_many", list(paths), tree=tree, each=each, as_of=as_of))

    async def get_cuts(self, p: Any, **kw: Any) -> Any:
        """Read a subtree and report any truncated child lists; async equivalent of :meth:`Db.get_cuts`."""
        return await self._call("get_cuts", p, **kw)

    @overload
    async def list(
        self,
        c: Filterable[M, Any, W],
        *,
        after: KeyBound = None,
        to: KeyBound = None,
        prefix: KeyBound = None,
        limit: int | None = None,
        as_of: AsOf | None = None,
        where: W | None = None,
        order: Order | None = None,
        from_: Any = None,
        snapshot: Snapshot | None = None,
    ) -> Page[M]: ...
    @overload
    async def list(
        self,
        c: Listable[M, Any],
        *,
        after: KeyBound = None,
        to: KeyBound = None,
        prefix: KeyBound = None,
        limit: int | None = None,
        as_of: AsOf | None = None,
        where: None = None,
        order: Order | None = None,
        from_: Any = None,
        snapshot: Snapshot | None = None,
    ) -> Page[M]: ...
    async def list(self, c: Listable[M, Any], **kw: Any) -> Page[M]:
        """Read one page of a typed listing; async equivalent of :meth:`Db.list`.

        Pass ``after=page.next`` to read subsequent pages, or use :meth:`list_all` to stream every
        node. Calling ``page.following()`` on a page read over an asyncio client raises
        ``RuntimeError``.
        """
        page = cast("Page[M]", await self._call("list", c, **kw))
        if self._aconn is not None and page._more is not None:
            # The page's own continuation is blocking code; this is not.
            page = replace(page, _more=_no_blocking_next)
        return page

    async def list_include(
        self,
        c: Listable[M, Any],
        field: Callable[[M], Ref[T]],
        of: Callable[[Ref[T]], Gettable[T]],
        **kw: Any,
    ) -> Included[M, T]:
        """List nodes and batch-fetch the targets referenced by ``field``; async equivalent of
        :meth:`Db.list_include`."""
        return cast("Included[M, T]", await self._call("list_include", c, field, of, **kw))

    @overload
    async def lookup(self, k: Unique[R]) -> LookupHit[R] | None: ...
    @overload
    async def lookup(self, k: Many[R]) -> _List[LookupHit[R]]: ...
    async def lookup(self, k: Unique[R] | Many[R]) -> LookupHit[R] | _List[LookupHit[R]] | None:
        """Look up a secondary index key; async equivalent of :meth:`Db.lookup`.

        Returns ``LookupHit | None`` for a unique index and a list of hits for a non-unique index.
        """
        return cast("LookupHit[R] | _List[LookupHit[R]] | None", await self._call("lookup", k))

    @overload
    async def count(
        self,
        c: Filterable[M, Any, W],
        *,
        where: W | None = None,
        limit: int | None = None,
        as_of: AsOf | None = None,
        after: KeyBound = None,
        to: KeyBound = None,
        prefix: KeyBound = None,
        snapshot: Snapshot | None = None,
    ) -> int: ...
    @overload
    async def count(
        self,
        c: Listable[M, Any],
        *,
        where: None = None,
        limit: int | None = None,
        as_of: AsOf | None = None,
        after: KeyBound = None,
        to: KeyBound = None,
        prefix: KeyBound = None,
        snapshot: Snapshot | None = None,
    ) -> int: ...
    async def count(self, c: Listable[M, Any], **kw: Any) -> int:
        """Count nodes in a listing; async equivalent of :meth:`Db.count`."""
        return cast(int, await self._call("count", c, **kw))

    async def group_by(
        self,
        c: Listable[M, Any],
        fields: Field[M, Any] | str | Sequence[Field[M, Any] | str],
        *,
        sum: SumField[M, Any] | None = None,
        where: Any = None,
        limit: int | None = None,
        as_of: AsOf | None = None,
        after: KeyBound = None,
        to: KeyBound = None,
        prefix: KeyBound = None,
        snapshot: Snapshot | None = None,
    ) -> _List[Group]:
        """``Db.group_by`` as a coroutine."""
        return cast(
            "_List[Group]",
            await self._call(
                "group_by",
                c,
                fields,
                sum=sum,
                where=where,
                limit=limit,
                as_of=as_of,
                after=after,
                to=to,
                prefix=prefix,
                snapshot=snapshot,
            ),
        )

    async def sum(
        self,
        c: Listable[M, Any],
        field: SumField[M, T],
        *,
        where: Any = None,
        limit: int | None = None,
        as_of: AsOf | None = None,
        after: KeyBound = None,
        to: KeyBound = None,
        prefix: KeyBound = None,
        snapshot: Snapshot | None = None,
    ) -> T | None:
        """Sum ``field`` over matching nodes; async equivalent of :meth:`Db.sum`. Returns ``None``
        when no nodes match."""
        return cast(
            "T | None",
            await self._call(
                "sum",
                c,
                field,
                where=where,
                limit=limit,
                as_of=as_of,
                after=after,
                to=to,
                prefix=prefix,
                snapshot=snapshot,
            ),
        )

    async def min(
        self,
        c: Listable[M, Any],
        field: Field[M, T],
        *,
        where: Any = None,
        limit: int | None = None,
        as_of: AsOf | None = None,
        after: KeyBound = None,
        to: KeyBound = None,
        prefix: KeyBound = None,
        snapshot: Snapshot | None = None,
    ) -> T | None:
        """Minimum of ``field`` over matching nodes; async equivalent of :meth:`Db.min`. Returns
        ``None`` when no nodes match."""
        return cast(
            "T | None",
            await self._call(
                "min",
                c,
                field,
                where=where,
                limit=limit,
                as_of=as_of,
                after=after,
                to=to,
                prefix=prefix,
                snapshot=snapshot,
            ),
        )

    async def max(
        self,
        c: Listable[M, Any],
        field: Field[M, T],
        *,
        where: Any = None,
        limit: int | None = None,
        as_of: AsOf | None = None,
        after: KeyBound = None,
        to: KeyBound = None,
        prefix: KeyBound = None,
        snapshot: Snapshot | None = None,
    ) -> T | None:
        """Maximum of ``field`` over matching nodes; async equivalent of :meth:`Db.max`. Returns
        ``None`` when no nodes match."""
        return cast(
            "T | None",
            await self._call(
                "max",
                c,
                field,
                where=where,
                limit=limit,
                as_of=as_of,
                after=after,
                to=to,
                prefix=prefix,
                snapshot=snapshot,
            ),
        )

    async def lookup_page(
        self,
        k: Many[R],
        *,
        from_: Any = None,
        to: KeyBound = None,
        prefix: str | None = None,
        after: KeyBound = None,
        limit: int | None = None,
    ) -> Page[LookupHit[R]]:
        """Read one page of hits from a non-unique secondary index; async equivalent of
        :meth:`Db.lookup_page`."""
        return cast(
            "Page[LookupHit[R]]",
            await self._call("lookup_page", k, from_=from_, to=to, prefix=prefix, after=after, limit=limit),
        )

    async def lookup_count(
        self, k: Many[R], *, from_: Any = None, to: KeyBound = None, prefix: str | None = None, limit: int | None = None
    ) -> int:
        """Count hits of a non-unique secondary index query; async equivalent of
        :meth:`Db.lookup_count`."""
        return cast(int, await self._call("lookup_count", k, from_=from_, to=to, prefix=prefix, limit=limit))

    async def search(
        self, s: Searchable[H], text: str, *, budget: int | None = None, limit: int | None = None
    ) -> _List[Scored[H]]:
        """Full-text search an aggregate; async equivalent of :meth:`Db.search`."""
        return cast("_List[Scored[H]]", await self._call("search", s, text, budget=budget, limit=limit))

    async def get_untyped(self, p: Path, *, tree: bool = False, as_of: AsOf | None = None) -> Node:
        """Read one raw :class:`Node` without a generated model; async equivalent of
        :meth:`Db.get_untyped`."""
        return cast(Node, await self._call("get_untyped", p, tree=tree, as_of=as_of))

    async def list_untyped(
        self, p: Path, *, after: KeyBound = None, limit: int | None = None, as_of: AsOf | None = None
    ) -> Page[Node]:
        """List raw :class:`Node` records without a generated model; async equivalent of
        :meth:`Db.list_untyped`."""
        return cast("Page[Node]", await self._call("list_untyped", p, after=after, limit=limit, as_of=as_of))

    def list_all(
        self,
        c: Listable[M, Any],
        *,
        after: KeyBound = None,
        to: KeyBound = None,
        prefix: KeyBound = None,
        limit: int | None = None,
        as_of: AsOf | None = None,
        snapshot: bool | Snapshot = True,
        order: Order | None = None,
        from_: Any = None,
        where: Any = None,
    ) -> AsyncWalk[M]:
        """``async for node in adb.list_all(path)``; ``one_state`` as ``Db.list_all``."""
        given = {
            "after": after,
            "to": to,
            "prefix": prefix,
            "limit": limit,
            "as_of": as_of,
            "order": order,
            "from_": from_,
            "where": where,
        }
        kw: dict[str, Any] = {k: v for k, v in given.items() if v is not None}
        if snapshot is not True:
            kw["snapshot"] = snapshot
        return AsyncWalk(lambda walk: self._walk(walk, c, kw))

    async def _walk(self, walk: AsyncWalk[M], c: Listable[M, Any], kw: dict[str, Any]) -> AsyncIterator[M]:
        """``async for node in adb.list_all(path)``: every node of a listing as one snapshot (a page
        is one request; over a blocking client one hop to a thread)."""
        if self._aconn is not None:
            as_of = kw.pop("as_of", None)
            snapshot = kw.pop("snapshot", True)
            required = snapshot == "required"
            pin = snapshot is not False and as_of is None  # the first page's version, unless the profile refuses it
            soft = started = False
            after = kw.pop("after", None)
            seen = str(after) if after is not None and type(after).__name__ == "_Next" else None
            while True:
                try:
                    page = await self.list(c, after=after, as_of=as_of, **kw)
                    if started and as_of is None:
                        walk.one_state = False
                except OliviaDbError as e:
                    # A profile without ``as_of allowed`` refuses the pinned continuation (403): read it
                    # again, and the following pages, without (OliviaDB/oliviadb#252).
                    if required or not (soft and as_of is not None and e.refuses_as_of):
                        raise
                    as_of, pin, soft = None, False, False
                    page = await self.list(c, after=after, as_of=None, **kw)
                    walk.one_state = False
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
                started = True
        pages = self.db.list_pages(c, **kw)
        while True:
            page = await asyncio.to_thread(next, pages, _END)
            if page is _END:
                return
            walk.one_state = walk.one_state and page.one_state
            for node in page.nodes:
                yield node

    async def watch_started(
        self,
        *paths: Watchable[_T],
        from_: str = "now",
        buffer: int = DEFAULT_CHANGE_CREDIT,
        poll: float = dsl.DEFAULT_POLL,
    ) -> AsyncWatchStream[_T]:
        """``stream = await adb.watch_started(path)``: ``Db.watch_started`` as a coroutine. It returns
        when the server has fixed the stream's start (a write made after it returns is on the stream);
        ``stream.start_position`` is that position, ``None`` against a server older than 0.6 over the
        native protocol (OliviaDB/oliviadb#379). ``async for change in stream``; ``await
        stream.aclose()`` ends it, and so does leaving ``async with await adb.watch_started(path) as
        stream:``. Over the asyncio native client the stream holds no thread."""
        if self._aconn is not None:
            dsl._watchable(paths)
            types = {k: m for p in paths for k, m in p.watch_types().items()}
            source = _AsyncNativeSource(self._aconn.client, [p.path.text for p in paths], buffer)
            await source.open(from_)
            renews = getattr(self._aconn.client, "_renews_token", False)
            return AsyncWatchStream(native=source, types=types, layouts=self.db._layout_fields, renews=renews)
        stream = await asyncio.to_thread(self.db.watch_started, *paths, from_=from_, buffer=buffer, poll=poll)
        return AsyncWatchStream(sync=stream)

    async def watch_stream(
        self,
        *paths: Watchable[_T],
        from_: str = "now",
        buffer: int = DEFAULT_CHANGE_CREDIT,
        poll: float = dsl.DEFAULT_POLL,
    ) -> AsyncIterator[Change[_T]]:
        """``async for change in adb.watch_stream(path)``: :meth:`watch_started` as an async
        generator; leaving the loop ends the stream."""
        stream = await self.watch_started(*paths, from_=from_, buffer=buffer, poll=poll)
        try:
            async for c in stream:
                yield c
        finally:
            await stream.aclose()

    async def insert(
        self,
        c: Insertable[M, N],
        new: N,
        *,
        position: Position | None = None,
        idempotency_key: str | None = None,
        txn_id: str | None = None,
    ) -> Written:
        """Insert a new node under collection ``c``; async equivalent of :meth:`Db.insert`.

        Raises :class:`DuplicateKeyError` (409) when the key already exists.
        """
        return cast(
            Written,
            await self._call("insert", c, new, position=position, idempotency_key=idempotency_key, txn_id=txn_id),
        )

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

    async def put(
        self, c: Puttable[M, N], new: N, *, idempotency_key: str | None = None, txn_id: str | None = None
    ) -> Written:
        """Insert or replace a node under collection ``c``; async equivalent of :meth:`Db.put`."""
        return cast(Written, await self._call("put", c, new, idempotency_key=idempotency_key, txn_id=txn_id))

    async def update(
        self,
        p: Updatable[M, P],
        patch: P,
        *,
        where: Any = None,
        after: Any = None,
        if_version: Any = None,
        scope: str | None = None,
        returning: Any = None,
        require: Sequence[DeclaredCondition] | None = None,
        idempotency_key: str | None = None,
        txn_id: str | None = None,
    ) -> Written:
        """As ``Db.update``."""
        return cast(
            Written,
            await self._call(
                "update",
                p,
                patch,
                where=where,
                after=after,
                if_version=if_version,
                scope=scope,
                returning=returning,
                require=require,
                idempotency_key=idempotency_key,
                txn_id=txn_id,
            ),
        )

    async def delete(
        self,
        p: Deletable[M],
        *,
        if_exists: bool = False,
        where: Any = None,
        if_version: Any = None,
        scope: str | None = None,
        require: Sequence[DeclaredCondition] | None = None,
        idempotency_key: str | None = None,
        txn_id: str | None = None,
    ) -> Written:
        """Delete the node at ``p`` (and its children); async equivalent of :meth:`Db.delete`.

        Raises :class:`NotFoundError` (404) unless ``if_exists=True``, and
        :class:`PreconditionFailedError` (412) when ``where`` or ``if_version`` does not hold.
        """
        return cast(
            Written,
            await self._call(
                "delete",
                p,
                if_exists=if_exists,
                where=where,
                if_version=if_version,
                scope=scope,
                require=require,
                idempotency_key=idempotency_key,
                txn_id=txn_id,
            ),
        )

    async def run_txn(
        self, f: Callable[[Txn], Any], *, retries: int | None = None, idempotency_key: str | None = None
    ) -> Written:
        """``f``'s operations as one transaction, run again on a 412 (at most ``retries`` times,
        default ``dsl.TXN_RETRIES``, read at each call, like ``Db.run_txn``). ``f`` is an ``async
        def`` taking the transaction (it may ``await t.get_async(..)``), or a plain function, which
        runs on a thread. ``f`` **may run more than once** (``t.attempt`` is the number of the run,
        from 1): keep side effects out of it. A plain function that returns a coroutine (a lambda
        calling an ``async def``) is refused with ``TypeError`` before anything is sent: it used to
        commit a transaction without operations (OliviaDB/oliviadb#347); pass the ``async def``
        itself."""
        if not inspect.iscoroutinefunction(f):
            return await self._run(self.db.run_txn, f, retries=retries, idempotency_key=idempotency_key)
        n = dsl.TXN_RETRIES if retries is None else retries
        if n < 0:
            raise ValueError("retries must not be negative")
        idempotency_key = dsl.check_idempotency_key(idempotency_key)
        last: OliviaDbError | None = None
        failed_ops: _List[dsl.Json] | None = None
        for attempt in range(1, n + 2):
            if attempt > 1:
                await asyncio.sleep(dsl._rerun_pause(attempt - 1))
            t = Txn(self.db)
            t.idempotency_key = idempotency_key
            t._async = self
            t.attempt = attempt
            try:
                await f(t)
                if last is not None and t.ops == failed_ops:
                    raise last  # the refused request again cannot succeed (OliviaDB/oliviadb#262)
                return cast(Written, await self._call("_commit", t))
            except OliviaDbError as e:
                if (
                    e is last
                    or e.status != 412
                    or e.problem.get("field") is not None
                    or isinstance(e, ConditionFailedError)  # the condition would fail again
                    or not t._may_run_again(e)  # a version the caller gave stays stale
                ):
                    raise
                last = e
                failed_ops = t.ops
            finally:
                t._seal()
        assert last is not None
        raise last

    async def txn_result(self, key: str) -> Written | None:
        """As ``Db.txn_result``."""
        if self._aconn is None:
            return await self._run(self.db.txn_result, key)
        if dsl.check_idempotency_key(key) is None:
            raise ValueError("idempotency_key must be a string of 1 to 255 characters")
        try:
            return dsl._written(await self._aconn.txn({"idempotency_key": key, "lookup": True}))
        except NotFoundError:
            return None
        except InvalidRequestError as e:
            try:
                names = await self._aconn.features()
            except OliviaDbError:
                raise e from None
            raise dsl._not_supported_lookup(e, names) from e

    async def outcome(self, txn_id: str) -> Any:
        """``Db.outcome``, awaited."""
        return cast(Any, await self._call("outcome", txn_id))

    @asynccontextmanager
    async def txn(self, *, idempotency_key: str | None = None, txn_id: str | None = None) -> AsyncIterator[Txn]:
        """``async with adb.txn() as t``: operations collected in memory, committed (awaited) at the
        end of the block, none when it raises. ``idempotency_key``: as ``Db.txn``."""
        t = Txn(self.db)
        t.idempotency_key = dsl.check_idempotency_key(idempotency_key)
        t.txn_id = txn_id
        t._async = self
        try:
            yield t
            t.written = cast(Written, await self._call("_commit", t))
        finally:
            t._seal()
