# SPDX-License-Identifier: Apache-2.0
"""The native protocol on asyncio (OliviaDB/oliviadb#105): ``AsyncNativeClient``.

``NativeClient`` blocks its thread; ``AsyncNativeClient`` is the same protocol on
``asyncio.open_connection``: one reader task, requests that are coroutines and share the one
connection, a change stream read with ``async for``, no worker thread::

    async with await AsyncNativeClient.connect_tcp("localhost", 7655, "token", api_key) as db:
        rows = await db.get("Customer/C1", {"tree": "true"})     # the same Rows as NativeClient
        async with db.changes(["Customer/**"], "now") as changes:
            async for change in changes:
                ...

**Cancellation.** A task that is cancelled while it waits for a request (``asyncio.timeout``,
``Task.cancel``, ``asyncio.wait_for``) sends CANCEL for the request's stream (spec
``native-protocol.md`` section 3), so the server stops the work; so does ``AsyncChanges.aclose()``.
A write that was cancelled after it was sent may have been applied: read before you write again.

**Time limits.** The connection and the handshake take at most ``timeout`` seconds
(``NativeConnectError``); the same limit bounds each write after the handshake, and a write that does
not finish closes the connection (the next frame would follow a partial one). A request waits
``REQUEST_TIMEOUT`` seconds for its answer (``timeout()``).

Not here yet: reconnecting (use ``ReconnectingNativeClient`` through ``asyncio.to_thread``, or connect
again yourself), tracing hooks, and the typed ``Db`` over it (``oliviadb.aio.AsyncDb`` runs the typed
requests on threads); see docs/gaps.
"""

from __future__ import annotations

import asyncio
import concurrent.futures
import contextlib
import functools
import json
import random
import ssl
import threading
import time
import weakref
from collections.abc import AsyncIterator, Awaitable, Callable, Iterator, Mapping, Sequence
from typing import Any, TypeVar, cast

from . import (
    RETRY_FOR,
    AuthenticationError,
    OliviaDbError,
    ReconnectEvent,
    RequestEvent,
    RequestHooks,
    TraceparentSource,
    _add_listener,
    _before_tls,
    _call_hooks,
    _closed,
    _emit,
    _logging,
    _outcome_unknown,
    _remove_listener,
    _traceparent_of,
    _unavailable,
    _warn_clear_text,
)
from ._tls import client_context
from ._token import AsyncToken, AsyncTokenSource
from .native import (
    _ALPN,
    _AUTH,
    _AUTH_OK,
    _CANCEL,
    _CATALOG_FEATURE,
    _CHANGE,
    _CREDIT,
    _CREDIT_FEATURE,
    _DESCRIBE,
    _END,
    _ERROR,
    _HEADER,
    _HELLO,
    _JSON,
    _MORE,
    _OVERFLOW,
    _PING,
    _READY,
    _REQUEST,
    _ROUTES,
    _ROWS,
    _STARTED,
    _UNDESCRIBE,
    BUSY_RETRY_FOR,
    CHANGE_BUFFER_WITHOUT_CREDIT,
    CONNECT_TIMEOUT,
    DEFAULT_CHANGE_CREDIT,
    KEEPALIVE,
    REQUEST_TIMEOUT,
    Change,
    Desc,
    NativeConnectError,
    NativeProtocolError,
    Rows,
    _answered,
    _carrying,
    _check_length,
    _Closed,
    _describe,
    _frame,
    _Grant,
    _head,
    _is_busy,
    _lost,
    _lp,
    _mutating,
    _overflow,
    _problem,
    _Rd,
    _require_txn_ids,
    _TlsAlert,
    _txn_params,
    _varint,
    _write_params,
    find_params,
)
from .txnid import CAPABILITY, new_txn_id, op_paths

__all__ = ["AsyncChanges", "AsyncNativeClient", "ReconnectingAsyncNativeClient"]

_T = TypeVar("_T")


def _retry_busy(f: Callable[..., Awaitable[_T]]) -> Callable[..., Awaitable[_T]]:
    """Sends a request again while the server answers 503 ``busy`` (it did not run the request: safe for
    a write too), for at most ``busy_retry`` seconds, pausing 50 ms, 100 ms ... 1 s (OliviaDB/oliviadb#296),
    as the blocking client does."""

    @functools.wraps(f)
    async def run(self: AsyncNativeClient, route: int, path: str, params: Mapping[str, str], body: Any) -> _T:
        deadline = time.monotonic() + self._busy_for
        pause = 0.05
        while True:
            try:
                return await f(self, route, path, params, body)
            except OliviaDbError as e:
                if not _is_busy(e) or time.monotonic() + pause > deadline:
                    raise
            # From the upper half of the pause: callers refused together do not come back together.
            await asyncio.sleep(random.uniform(pause / 2, pause))
            pause = min(pause * 2, 1.0)

    return run


def _observed(f: Callable[..., Awaitable[_T]]) -> Callable[..., Awaitable[_T]]:
    """Gives a request coroutine (``self, route, path, params, body``) the client's tracing, as the
    blocking client does: the ``traceparent`` parameter and the ``on_request`` event
    (OliviaDB/oliviadb#111)."""

    @functools.wraps(f)
    async def run(self: AsyncNativeClient, route: int, path: str, params: Mapping[str, str], body: Any) -> _T:
        if self.on_request is None and self.traceparent is None and not _logging():
            return await f(self, route, path, params, body)
        tp = _traceparent_of(self.traceparent)
        if tp:
            params = {**params, "traceparent": tp}
        t0 = time.monotonic()
        status, err = 0, None
        try:
            r = await f(self, route, path, params, body)
            status = r[0] if isinstance(r, tuple) and r and isinstance(r[0], int) else 200
            return r
        except OliviaDbError as e:
            status, err = e.status, e
            raise
        except asyncio.CancelledError:
            status = 0
            raise
        finally:
            _emit(
                self.on_request,
                RequestEvent(
                    "native", _ROUTES.get(route, f"{route:#04x}"), path, status, time.monotonic() - t0, tp, err
                ),
            )

    return run


class AsyncNativeClient:
    """A native-protocol connection for asyncio; see the module's text. Create it with
    ``await AsyncNativeClient.connect_tcp(...)`` or ``connect_tls(...)``; ``async with`` closes it."""

    def __init__(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter, write_timeout: float | None) -> None:
        self._reader = reader
        self._writer = writer
        self._write_timeout = write_timeout
        self._wlock = asyncio.Lock()
        self._streams: dict[int, asyncio.Queue[Any]] = {}
        self._next = 3
        self._closed: str | None = None
        self._where = ""  # ``host:port: `` of the server, for the text of errors
        self._token = ""  # the credential this connection authenticated with
        self._max_frame = 1 << 20
        self._max_streams = 1024
        self._change_started = False
        self._credit = False
        self._txn_ids = False  # the server has ``txn.id`` (spec 4.15)
        self._catalog = False  # the server has ``catalog.native``
        self._features: frozenset[str] = frozenset()  # READY's ``features``
        self._slots = asyncio.Semaphore(1024)
        self._timeout: float | None = REQUEST_TIMEOUT
        self._busy_for = BUSY_RETRY_FOR
        self._tasks: list[asyncio.Task[None]] = []
        self.layouts: dict[str, tuple[tuple[int, str, str], ...]] = {}
        self.on_request: RequestHooks = None
        self.traceparent: str | TraceparentSource | None = None

    def observe(
        self,
        on_request: RequestHooks = None,
        traceparent: str | TraceparentSource | None = None,
    ) -> AsyncNativeClient:
        """Tracing hooks (OliviaDB/oliviadb#111), as ``NativeClient.observe``: ``traceparent`` is a W3C
        ``traceparent`` string or a function asked for each request (it is sent as the request's
        ``traceparent`` parameter), ``on_request(RequestEvent)`` is called when each request ends (not
        for a cancelled one's answer: its ``status`` is 0). Returns the client."""
        self.on_request, self.traceparent = on_request, traceparent
        return self

    def add_listener(self, fn: Callable[[RequestEvent], None]) -> AsyncNativeClient:
        """Another ``RequestEvent`` hook next to ``on_request``: several listeners each hear every
        request, in the order added (OliviaDB/oliviadb#111). Returns the client."""
        self.on_request = _add_listener(self.on_request, fn)
        return self

    def remove_listener(self, fn: Callable[[RequestEvent], None]) -> AsyncNativeClient:
        """Removes a hook added with ``add_listener``."""
        self.on_request = _remove_listener(self.on_request, fn)
        return self

    # ---- connecting ----

    @classmethod
    async def connect_tcp(
        cls, host: str, port: int, scheme: str, credential: AsyncToken, timeout: float | None = CONNECT_TIMEOUT
    ) -> AsyncNativeClient:
        """Connects over plain TCP and authenticates (as ``NativeClient.connect_tcp``); the connection
        and the handshake take at most ``timeout`` seconds, also the limit of each later write."""
        return await cls._open(host, port, scheme, credential, None, None, timeout)

    @classmethod
    async def connect_tls(
        cls,
        host: str,
        port: int,
        scheme: str,
        credential: AsyncToken,
        context: Any = None,
        *,
        ca_file: str | None = None,
        server_name: str | None = None,
        timeout: float | None = CONNECT_TIMEOUT,
    ) -> AsyncNativeClient:
        """Connects over TLS (as ``NativeClient.connect_tls``): ALPN ``oliviadb/1`` required, the
        chain and the server name verified; a failed handshake is ``NativeConnectError``.

        >>> import asyncio, os
        >>> async def _demo():
        ...     host, port = os.environ["OLIVIADB_NATIVE_ADDR"].rsplit(":", 1)
        ...     async with await AsyncNativeClient.connect_tls(
        ...         host, int(port), "token", os.environ["OLIVIADB_API_KEY"], ca_file=os.environ["OLIVIADB_CA_FILE"]
        ...     ) as nc:
        ...         return "aggregates" in await nc.catalog()
        >>> asyncio.run(_demo())
        True
        """
        ctx = context or client_context(ca_file)
        ctx.set_alpn_protocols([_ALPN])
        return await cls._open(host, port, scheme, credential, ctx, server_name or host, timeout)

    @classmethod
    async def _open(
        cls,
        host: str,
        port: int,
        scheme: str,
        credential: AsyncToken,
        ctx: Any,
        name: str | None,
        timeout: float | None,
    ) -> AsyncNativeClient:
        if callable(credential):  # one connection: asked once
            credential = await AsyncTokenSource(credential).get()
        token = credential
        where = f"{host}:{port}"

        async def connect() -> AsyncNativeClient:
            try:
                reader, writer = await asyncio.open_connection(host, port, ssl=ctx, server_hostname=name)
            except ssl.SSLError as e:
                raise NativeConnectError.failed(f"{where}: TLS handshake: {e}", e) from e
            except OSError as e:
                step = "TLS handshake: " if ctx is not None and not _before_tls(e) else ""
                said = f"connection refused ({e})" if isinstance(e, ConnectionRefusedError) else str(e)
                raise NativeConnectError(f"{where}: {step}{said}") from e
            if ctx is None:
                _warn_clear_text(host)
            c = cls(reader, writer, timeout)
            c._where = f"{where}: "
            c._token = token
            try:
                if ctx is not None:
                    got = writer.get_extra_info("ssl_object").selected_alpn_protocol()
                    if got != _ALPN:
                        raise NativeConnectError(f"{where}: the server selected ALPN {got or 'none'}, not {_ALPN}")
                try:
                    await c._handshake(scheme, token)
                except NativeConnectError as e:
                    raise NativeConnectError(f"{where}: {e.detail}", bool(e.retryable)) from e
                except OSError as e:
                    plain = ctx is None and not isinstance(e, _TlsAlert)
                    hint = " (is this a TLS port? use connect_tls)" if plain else ""
                    raise NativeConnectError.failed(f"{where}: the handshake failed: {e}{hint}", e) from e
            except BaseException:
                writer.close()
                raise
            return c

        try:
            c = await asyncio.wait_for(connect(), timeout or None)
        except asyncio.TimeoutError as e:
            raise NativeConnectError(
                f"{where}: timed out: no connection and handshake within {timeout or 0:g} s"
            ) from e
        c._tasks = [
            asyncio.create_task(c._read(), name="oliviadb-native-reader"),
            asyncio.create_task(c._ping(), name="oliviadb-native-keepalive"),
        ]
        return c

    async def _frame_in(self) -> tuple[int, int, bytes] | None:
        try:
            h = await self._reader.readexactly(4)
        except asyncio.IncompleteReadError as e:
            if not e.partial:
                return None
            raise OSError("the connection ended inside a frame") from None
        if h[:2] == b"\x15\x03":  # no frame is that long: a TLS alert record
            raise _TlsAlert("the peer answered with a TLS alert")
        n = int.from_bytes(h, "big")
        if n < 6:
            raise NativeProtocolError("a frame shorter than its header")
        try:
            head = await self._reader.readexactly(2)
            _check_length(n, head[0], head[1], self._max_frame)
            f = head + await self._reader.readexactly(n - 2)
        except asyncio.IncompleteReadError:
            raise OSError("the connection ended inside a frame") from None
        return f[0], f[1], f[2:]

    async def _handshake(self, scheme: str, credential: str) -> None:
        hello = (
            b"\x00\x01\x00\x01"
            + _varint(2)
            + _lp(b"client")
            + _lp(b"oliviadb-python 0.7.1")
            # STARTED, the acknowledgement of a change stream with its start (OliviaDB/oliviadb#379).
            + _lp(b"change_started")
            + _lp(b"1")
        )
        auth = _lp(scheme.encode()) + _lp(credential.encode())
        self._writer.write(_frame(_HELLO, 1, hello) + _frame(_AUTH, 1, auth))
        await self._writer.drain()
        for want in (_READY, _AUTH_OK):
            f = await self._frame_in()
            if f is None:
                raise NativeConnectError("closed during the handshake")
            o, _, body = f
            if o == _ERROR:
                raise _problem(body[4:])
            if o != want:
                raise NativeProtocolError(f"opcode {o:#04x} in the handshake")
            if o == _READY:
                r = _Rd(body, 4)
                r.u16()
                r.lp()
                self._max_frame = r.u32()
                for _ in range(r.varint()):
                    k, v = r.str(), r.str()
                    if k == "max_streams" and v.isdigit() and int(v) > 0:
                        self._max_streams = int(v)
                    if k == "change_started":
                        self._change_started = v == "1"
                    if k == "features":
                        self._features = frozenset(v.split(","))
                        self._catalog = _CATALOG_FEATURE in v.split(",")
                        self._credit = _CREDIT_FEATURE in v.split(",")
                        self._txn_ids = CAPABILITY in v.split(",")
        self._slots = asyncio.Semaphore(self._max_streams)

    # ---- the connection's tasks ----

    async def _read(self) -> None:
        descs: Mapping[int, Desc] = {}
        why = "the server closed the connection"
        try:
            while True:
                f = await self._frame_in()
                if f is None:
                    break
                o, flags, rest = f
                stream, body = int.from_bytes(rest[:4], "big"), rest[4:]
                if o == _DESCRIBE:
                    i, d = _describe(body)
                    self.layouts.setdefault(d.layout, tuple((x.number, x.name, x.type_text) for x in d.fields))
                    descs = {**descs, i: d}
                elif o == _UNDESCRIBE:
                    i = _Rd(body).varint()
                    descs = {k: v for k, v in descs.items() if k != i}
                else:
                    q = self._streams.get(stream)
                    if q is not None:
                        q.put_nowait((o, flags, body, descs))
        except (OSError, NativeProtocolError, ValueError) as e:
            why = str(e)
        self._shut(why)

    async def _ping(self) -> None:
        ping = _frame(_PING, 0, _lp(b""))
        while self._closed is None and KEEPALIVE > 0:
            await asyncio.sleep(KEEPALIVE)
            if self._closed is not None:
                return
            with contextlib.suppress(OSError, OliviaDbError):
                await self._write(ping, mutating=False)

    def _shut(self, why: str) -> None:
        """Ends the connection: the reason (the first stays), waiting requests told."""
        if self._closed is None:
            self._closed = self._where + why
        for q in list(self._streams.values()):
            q.put_nowait(_Closed(self._closed, True))
        for _ in range(self._max_streams):
            self._slots.release()
        # abort, not close: a close waits to flush what a peer that stopped reading never takes.
        with contextlib.suppress(OSError, RuntimeError):
            self._writer.transport.abort()

    @property
    def closed(self) -> bool:
        """Whether the connection has ended: no request on it can succeed any more."""
        return self._closed is not None

    def timeout(self, seconds: float | None) -> AsyncNativeClient:
        """How long a request waits for its answer (``REQUEST_TIMEOUT`` by default; ``None`` or 0:
        without a limit). When it passes the request is cancelled on the server and raises
        ``OutcomeUnknownError`` for a write, ``UnavailableError`` for a read."""
        self._timeout = seconds or None
        return self

    def busy_retry(self, seconds: float) -> AsyncNativeClient:
        """How long a request is sent again while the server answers 503 ``busy`` (``BUSY_RETRY_FOR``,
        10 s, by default; 0: not at all, the error is raised at once). The server did not run such a
        request, so a write is sent again as well. Returns the client."""
        self._busy_for = max(0.0, seconds)
        return self

    async def aclose(self) -> None:
        """Closes the connection: requests in flight and later ones raise ``OutcomeUnknownError`` /
        ``UnavailableError`` ("closed by the client")."""
        self._shut("closed by the client")
        for t in self._tasks:
            t.cancel()
        for t in self._tasks:
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await t
        with contextlib.suppress(OSError, RuntimeError):
            await self._writer.wait_closed()

    async def __aenter__(self) -> AsyncNativeClient:
        return self

    async def __aexit__(self, *exc: object) -> None:
        await self.aclose()

    # ---- requests ----

    async def _write(self, data: bytes, mutating: bool) -> None:
        """One frame, within the write limit; a write that fails or does not finish ends the
        connection (a partial frame was sent)."""
        try:
            async with self._wlock:
                if self._closed is not None:
                    raise OSError(self._closed)
                self._writer.write(data)
                await asyncio.wait_for(self._writer.drain(), self._write_timeout or None)
        except (OSError, asyncio.TimeoutError) as e:
            why = (
                f"write: no progress within {self._write_timeout or 0:g} s"
                if isinstance(e, asyncio.TimeoutError)
                else f"write: {e}"
            )
            self._shut(why)
            if mutating:
                raise _outcome_unknown(f"{self._where}the request could not be sent: {why}") from e
            raise _unavailable(f"{self._where}the request could not be sent: {why}") from e

    async def _send(
        self, route: int, path: str, params: Mapping[str, str], body: bytes, bound: int | None = None
    ) -> tuple[int, asyncio.Queue[Any]]:
        b = bytes([route]) + _lp(path.encode()) + _varint(len(params))
        for k in sorted(params):
            b += _lp(k.encode()) + _lp(params[k].encode())
        b += _lp(body)
        size = _HEADER + len(b)
        if size > self._max_frame:
            raise OliviaDbError.of(
                413,
                {
                    "type": "https://olivia-db.com/problems/frame-too-large",
                    "title": "frame too large",
                    "detail": f"the request is {size} bytes; the server accepts frames of at most "
                    f"{self._max_frame} bytes (max_frame of READY)",
                    "retryable": False,
                },
            )
        # At most `max_streams` requests in flight: wait for a slot (the wait ends with the
        # connection) rather than have the server answer 429.
        # (asyncio's semaphore hands slots out in the order the requests waited.) The wait is bounded
        # by the request timeout: nothing was sent, so UnavailableError (OliviaDB/oliviadb#296).
        try:
            await asyncio.wait_for(self._slots.acquire(), self._timeout)
        except asyncio.TimeoutError:
            raise _unavailable(
                f"no free stream within {self._timeout:g} s: {self._max_streams} requests are in flight "
                "on this connection (max_streams of READY)"
            ) from None
        if self._closed is not None:
            raise _closed(
                f"the connection is closed: {self._closed}; connect again (or use ReconnectingAsyncNativeClient)"
            )
        s = self._next
        self._next += 2
        q: asyncio.Queue[Any] = asyncio.Queue() if bound is None else _AsyncChangeQueue(bound)
        self._streams[s] = q
        try:
            await self._write(_frame(_REQUEST, s, b), _mutating(route, params))
        except BaseException:
            self._done(s)
            raise
        return s, q

    def _done(self, s: int) -> None:
        if self._streams.pop(s, None) is not None:
            self._slots.release()

    def _cancel(self, s: int) -> None:
        """CANCEL for a stream; synchronous, so it also runs while a task is being cancelled."""
        if self._closed is None:
            with contextlib.suppress(OSError, RuntimeError):
                self._writer.write(_frame(_CANCEL, 0, s.to_bytes(4, "big")))

    def _grant(self, s: int, n: int) -> None:
        """CREDIT for a change stream; synchronous, as ``_cancel``."""
        if self._closed is None:
            with contextlib.suppress(OSError, RuntimeError):
                self._writer.write(_frame(_CREDIT, s, _varint(n)))

    async def _take(self, q: asyncio.Queue[Any], s: int, mutating: bool) -> tuple[int, int, bytes, Mapping[int, Desc]]:
        """The next frame of a request's stream, within the timeout; a task cancelled while it waits
        cancels the stream on the server."""
        try:
            r = await asyncio.wait_for(q.get(), self._timeout)
        except asyncio.TimeoutError:
            self._cancel(s)
            detail = f"{self._where}timed out: no answer within {self._timeout:g} s"
            raise (_outcome_unknown(detail) if mutating else _unavailable(detail)) from None
        except asyncio.CancelledError:
            self._cancel(s)
            raise
        if isinstance(r, _Closed):
            raise _lost(r, mutating)
        return r  # type: ignore[no-any-return]

    @_observed
    @_retry_busy
    async def _rows(self, route: int, path: str, params: Mapping[str, str], body: bytes) -> Rows:
        s, q = await self._send(route, path, params, body)
        try:
            rows = Rows()
            while True:
                o, flags, b, d = await self._take(q, s, False)
                if o == _ROWS:
                    _, v, n, base, a, t, c = _head(b)
                    if base is not None:
                        rows.base = base
                    rows.frames.append((b, d))
                    if flags & _MORE == 0:
                        rows.version, rows.next, rows.applied_through, rows.tokens = v, n, a, t
                        rows.cuts = c
                        return rows
                elif o == _ERROR:
                    raise _problem(b)
                else:
                    raise NativeProtocolError(f"opcode {o:#04x} in a result")
        finally:
            self._done(s)

    @_observed
    @_retry_busy
    async def _json(self, route: int, path: str, params: Mapping[str, str], body: Any) -> tuple[int, Any]:
        s, q = await self._send(route, path, params, b"" if body is None else json.dumps(body).encode())
        try:
            o, _, b, _ = await self._take(q, s, _mutating(route, params))
            if o == _JSON:
                d = _Rd(b)
                st = d.u16()
                v = json.loads(d.lp())
                if not 200 <= st < 300:
                    raise _answered(OliviaDbError.of(st, v if isinstance(v, dict) else {"detail": str(v)}))
                return st, v
            if o == _ERROR:
                raise _problem(b)
            raise NativeProtocolError(f"opcode {o:#04x} for a JSON response")
        finally:
            self._done(s)

    async def get(self, path: str, params: Mapping[str, str] | None = None) -> Rows:
        """``GET /v1/aggregates/{path}`` (a node, ``tree=true`` with ``each``, or a listing page)."""
        return await self._rows(0x01, path, params or {}, b"")

    async def lookup(self, index: str, params: Mapping[str, str] | None = None) -> Rows:
        """``GET /v1/lookup/{index}``."""
        return await self._rows(0x02, index, params or {}, b"")

    async def find(
        self, type: str, by: Sequence[str], key: Sequence[str], params: Mapping[str, str] | None = None
    ) -> tuple[int, Any]:
        """``GET /v1/find/{type}`` as ``NativeClient.find``: the server chooses the index of the
        type that starts with the fields ``by`` (422 ``no-index`` without one, never a scan)."""
        return await self._json(0x15, type, find_params(by, key, params), None)

    async def search(self, aggregate: str, body: Mapping[str, Any]) -> Rows:
        """``POST /v1/search/{aggregate}`` with the HTTP body."""
        return await self._rows(0x03, aggregate, {}, json.dumps(body).encode())

    async def txn(self, body: Mapping[str, Any]) -> tuple[int, Any]:
        """``POST /v1/txn``: the HTTP route's status and answer (an ``idempotency_key`` of the body is
        also the request parameter ``idempotency-key``, and a transaction handle is added, as in
        ``NativeClient.txn``)."""
        handle = body.get("txn_id")
        if handle is not None:
            _require_txn_ids(self._txn_ids)
        elif self._txn_ids and not body.get("idempotency_key") and not body.get("lookup"):
            handle = new_txn_id(*op_paths(body))
            body = {**body, "txn_id": handle}
        with _carrying(handle):
            return await self._json(0x04, "", _txn_params(body), body)

    async def outcome(self, txn_id: str) -> Any:
        """:meth:`oliviadb.OliviaDbClient.outcome` over the native protocol."""
        _require_txn_ids(self._txn_ids)
        return (await self._json(0x04, "", {}, {"lookup": True, "txn_id": txn_id}))[1]

    async def features(self) -> frozenset[str]:
        """:meth:`oliviadb.native.NativeClient.features`."""
        return self._features

    async def catalog(self) -> dict[str, Any]:
        """:meth:`oliviadb.native.NativeClient.catalog`."""
        if not self._catalog:
            raise OliviaDbError(0, {"detail": "the server lacks catalog.native: read the data catalog over HTTP"})
        return cast("dict[str, Any]", (await self._json(0x16, "", {}, None))[1])

    async def batch_get(self, body: Mapping[str, Any]) -> tuple[int, Any]:
        """``POST /v1/aggregates:batchGet``: several nodes in one snapshot."""
        return await self._json(0x12, "", {}, body)

    async def vector_search(self, index: str, body: Mapping[str, Any]) -> tuple[int, Any]:
        """``POST /v1/vector-search/{index}`` (route ``VECTOR_SEARCH``): a read."""
        return await self._json(0x09, index, {}, body)

    async def write(
        self,
        method: str,
        path: str,
        body: Mapping[str, Any],
        idempotency_key: str | None = None,
        txn_id: str | None = None,
    ) -> tuple[int, Any]:
        """``POST``, ``PATCH`` or ``DELETE /v1/aggregates/{path}``: the status and JSON answer.
        ``idempotency_key`` and ``txn_id`` as in ``NativeClient.write``."""
        if txn_id is not None:
            _require_txn_ids(self._txn_ids)
        elif self._txn_ids and idempotency_key is None:
            txn_id = new_txn_id(path)
        params = _write_params(method, idempotency_key)
        if txn_id is not None:
            params["txn-id"] = txn_id
        with _carrying(txn_id):
            return await self._json(0x05, path, params, body)

    async def proposal(
        self, method: str, path: str = "", params: Mapping[str, str] | None = None, body: Any = None
    ) -> tuple[int, Any]:
        """A proposals route (``0x08``), as ``NativeClient.proposal``."""
        return await self._json(0x08, path, {"method": method, **(params or {})}, body)

    def changes(self, paths: list[str], start: str, buffer: int = DEFAULT_CHANGE_CREDIT) -> AsyncChanges:
        """The change stream of native aggregates under ``paths``, from a position (``start``, ``now``
        or a record's): ``async with db.changes(...) as c: async for change in c``."""
        return AsyncChanges(self, paths, start, buffer)

    def layout_fields(self, layout: str) -> tuple[tuple[int, str, str], ...] | None:
        """The fields of a writer layout a descriptor of this connection described."""
        return self.layouts.get(layout)


class _AsyncChangeQueue(asyncio.Queue):  # type: ignore[type-arg]
    """``_ChangeQueue`` for asyncio."""

    def __init__(self, cap: int) -> None:
        super().__init__()
        self.cap = cap
        self.overflowed = False

    def put_nowait(self, item: Any) -> None:
        if isinstance(item, tuple) and item[0] == _CHANGE and self.qsize() >= self.cap:
            if not self.overflowed:
                self.overflowed = True
                super().put_nowait(_OVERFLOW)
            return
        if self.overflowed and isinstance(item, tuple):
            return
        super().put_nowait(item)


class AsyncChanges:
    """A change stream of an ``AsyncNativeClient``: ``async for change in changes``. It starts at the
    first ``async for`` / ``async with``; ``aclose()`` (or leaving the ``async with``) cancels it on the
    server."""

    def __init__(
        self, conn: AsyncNativeClient, paths: list[str], start: str, buffer: int = DEFAULT_CHANGE_CREDIT
    ) -> None:
        self._conn = conn
        self._paths = paths
        self._start = start
        self._window = max(1, min(buffer, 2**32 - 1))
        self._grants: _Grant | None = None
        self._stream: int | None = None
        self._q: asyncio.Queue[Any] | None = None
        self._ended = False
        #: The position the stream starts after, as the server fixed it (known once the stream has
        #: begun: ``async with`` or :meth:`started`); ``None`` when it did not say.
        self.start_position: str | None = None

    @property
    def start_confirmed(self) -> bool:
        """Whether the server acknowledged the start (``start_position`` is not ``None``)."""
        return self.start_position is not None

    async def started(self) -> str | None:
        """Opens the stream and returns when the server has fixed its start (``STARTED``): a write
        made after this returns is on the stream. Returns the start position, or ``None`` against a
        server that does not acknowledge (older than 0.6; the start is then unconfirmed)."""
        await self._begin()
        return self.start_position

    async def _begin(self) -> None:
        if self._stream is None and not self._ended:
            params = {"path": " ".join(self._paths), "from": self._start}
            credit = self._conn._credit
            if credit:
                params["credit"] = str(self._window)
                self._grants = _Grant(self._window)
            self._stream, self._q = await self._conn._send(
                0x06, "", params, b"", self._window + 8 if credit else CHANGE_BUFFER_WITHOUT_CREDIT
            )
            if self._conn._change_started:
                try:
                    o, _, b, _ = await self._conn._take(self._q, self._stream, False)
                    if o == _ERROR:
                        raise _problem(b)
                    if o != _STARTED:
                        raise NativeProtocolError(f"opcode {o:#04x} before STARTED")
                    self.start_position = _Rd(b).str()
                except BaseException:
                    self._finish()
                    raise

    def __aiter__(self) -> AsyncIterator[Change]:
        return self

    async def __anext__(self) -> Change:
        await self._begin()
        if self._ended or self._q is None or self._stream is None:
            raise StopAsyncIteration
        try:
            r = await self._q.get()
        except asyncio.CancelledError:
            await self.aclose()
            raise
        if isinstance(r, _Closed):
            self._finish()
            raise _lost(r, False)
        if r is _OVERFLOW:
            self._conn._cancel(self._stream)
            self._finish()
            raise _overflow(CHANGE_BUFFER_WITHOUT_CREDIT)
        o, _, b, d = r
        if o == _CHANGE:
            if self._grants is not None and (n := self._grants.took()):
                self._conn._grant(self._stream, n)
            return Change(b, d)
        if o == _STARTED:
            return await self.__anext__()
        self._finish()
        if o == _END:
            raise StopAsyncIteration
        if o == _ERROR:
            raise _problem(b)
        raise NativeProtocolError(f"opcode {o:#04x} in a change stream")

    def _finish(self) -> None:
        self._ended = True
        if self._stream is not None:
            self._conn._done(self._stream)

    async def aclose(self) -> None:
        """Cancels the stream on the server. Safe to call more than once."""
        if self._ended:
            return
        if self._stream is not None:
            self._conn._cancel(self._stream)
        self._finish()

    async def __aenter__(self) -> AsyncChanges:
        await self._begin()
        return self

    async def __aexit__(self, *exc: object) -> None:
        await self.aclose()


class ReconnectingAsyncNativeClient:
    """An :class:`AsyncNativeClient` that connects again by itself (server restart, failover,
    network), as ``ReconnectingNativeClient`` does for blocking code (OliviaDB/oliviadb#105). It makes
    a connection when the first request needs one and again whenever the connection has ended, until
    ``aclose()``; after failed connects the next waits a little longer (``asyncio.sleep``: 50 ms,
    doubling, at most 1 s).

    What is sent again after a connection ended is decided by what could have happened to the
    request: one that never left is sent on a new connection, and so is a read that got no answer; a
    write that was sent and got no answer is never sent again and raises ``OutcomeUnknownError``: read
    before you write again. A refusal by the server is not sent again."""

    #: How long, and for how many rounds of the nodes, a request is tried again.
    retry_for: float = RETRY_FOR
    retries: int = 3
    _nodes: int = 1

    def __init__(self, connector: Callable[[], Awaitable[AsyncNativeClient]]) -> None:
        """``connector`` makes a connection: ``lambda: AsyncNativeClient.connect_tcp(host, port,
        "token", key)``, or one that tries the nodes of an HA pair in order."""
        self._connector = connector
        self._observe: tuple[RequestHooks, str | TraceparentSource | None] = (None, None)
        self._connect_lock = asyncio.Lock()  # one connect at a time
        self._failures = 0
        self._on_reconnect: list[Callable[[ReconnectEvent], None]] = []
        self._cur: AsyncNativeClient | None = None
        self._closed = False
        self._timeout: float | bool | None = False  # False: the connection's own default
        self._advance: Callable[[], None] = lambda: None
        #: The token function of ``tcp()``/``tls()``, if the credential is one.
        self._tokens: AsyncTokenSource | None = None
        #: Connections replaced because the token ran out, while a request or a stream holds them.
        self._replaced: weakref.WeakSet[AsyncNativeClient] = weakref.WeakSet()

    @property
    def _renews_token(self) -> bool:
        return self._tokens is not None

    @staticmethod
    def _tries(
        connect: Callable[[str, int], Awaitable[AsyncNativeClient]], nodes: Sequence[str], good: list[int]
    ) -> Callable[[], Awaitable[AsyncNativeClient]]:
        if not nodes:
            raise ValueError("no nodes")

        async def run() -> AsyncNativeClient:
            last: BaseException | None = None
            final: BaseException | None = None  # spec 2.1: stays the answer after one pass
            for k in range(len(nodes)):
                i = (good[0] + k) % len(nodes)
                host, _, port = nodes[i].rpartition(":")
                try:
                    c = await connect(host, int(port))
                except (OSError, OliviaDbError) as e:
                    last = e
                    if getattr(e, "retryable", None) is False:
                        final = e
                    continue
                good[0] = i
                return c
            assert last is not None
            raise final or last

        return run

    @classmethod
    def _over(
        cls,
        credential: AsyncToken,
        connect: Callable[[str, int, str], Awaitable[AsyncNativeClient]],
        nodes: Sequence[str],
        retry_for: float,
        retries: int,
    ) -> ReconnectingAsyncNativeClient:
        good = [0]
        tokens = AsyncTokenSource(credential) if callable(credential) else None

        async def one(host: str, port: int) -> AsyncNativeClient:
            if tokens is None:
                return await connect(host, port, cast(str, credential))
            token = await tokens.get()
            try:
                return await connect(host, port, token)
            except AuthenticationError:
                tokens.rejected(token)
                other = await tokens.get()
                if other == token:
                    raise
                return await connect(host, port, other)

        c = cls(cls._tries(one, nodes, good))
        c._tokens = tokens

        def advance() -> None:
            good[0] = (good[0] + 1) % len(nodes)

        c._advance, c._nodes, c.retry_for, c.retries = advance, len(nodes), retry_for, retries
        return c

    @classmethod
    def tcp(
        cls,
        nodes: Sequence[str],
        scheme: str,
        credential: AsyncToken,
        *,
        timeout: float | None = CONNECT_TIMEOUT,
        retry_for: float = RETRY_FOR,
        retries: int = 3,
    ) -> ReconnectingAsyncNativeClient:
        """``nodes`` (``host:port`` each) tried in order, the one that answered last first."""
        return cls._over(
            credential,
            lambda h, p, k: AsyncNativeClient.connect_tcp(h, p, scheme, k, timeout),
            nodes,
            retry_for,
            retries,
        )

    @classmethod
    def tls(
        cls,
        nodes: Sequence[str],
        scheme: str,
        credential: AsyncToken,
        *,
        context: ssl.SSLContext | None = None,
        ca_file: str | None = None,
        server_name: str | None = None,
        timeout: float | None = CONNECT_TIMEOUT,
        retry_for: float = RETRY_FOR,
        retries: int = 3,
    ) -> ReconnectingAsyncNativeClient:
        """:meth:`tcp` over TLS (:meth:`AsyncNativeClient.connect_tls`)."""
        # A CA file that cannot be read is said now, not as a node that is unavailable.
        ctx = context or client_context(ca_file)
        return cls._over(
            credential,
            lambda h, p, k: AsyncNativeClient.connect_tls(
                h, p, scheme, k, ctx, server_name=server_name, timeout=timeout
            ),
            nodes,
            retry_for,
            retries,
        )

    @property
    def closed(self) -> bool:
        """Whether ``aclose()`` was called: a reconnecting client is otherwise never closed."""
        return self._closed

    def timeout(self, seconds: float | None) -> ReconnectingAsyncNativeClient:
        """``AsyncNativeClient.timeout`` for this connection and every one it makes later."""
        self._timeout = seconds
        if self._cur is not None:
            self._cur.timeout(seconds)
        return self

    def observe(
        self,
        on_request: RequestHooks = None,
        traceparent: str | TraceparentSource | None = None,
    ) -> ReconnectingAsyncNativeClient:
        """``AsyncNativeClient.observe`` for this connection and every one it makes later."""
        self._observe = (on_request, traceparent)
        if self._cur is not None:
            self._cur.observe(on_request, traceparent)
        return self

    def add_reconnect_listener(self, fn: Callable[[ReconnectEvent], None]) -> ReconnectingAsyncNativeClient:
        """``ReconnectingNativeClient.add_reconnect_listener`` (OliviaDB/oliviadb#111)."""
        self._on_reconnect = [*self._on_reconnect, fn]
        return self

    def add_listener(self, fn: Callable[[RequestEvent], None]) -> ReconnectingAsyncNativeClient:
        """``AsyncNativeClient.add_listener`` for this connection and every one it makes later."""
        return self.observe(_add_listener(self._observe[0], fn), self._observe[1])

    def remove_listener(self, fn: Callable[[RequestEvent], None]) -> ReconnectingAsyncNativeClient:
        """Removes a hook added with ``add_listener``."""
        return self.observe(_remove_listener(self._observe[0], fn), self._observe[1])

    async def connection(self) -> AsyncNativeClient:
        """The connection requests go through now, made when there is none or it has ended."""
        if self._closed:
            raise _closed("the client is closed")
        token = None if self._tokens is None else await self._tokens.get()

        def usable(c: AsyncNativeClient | None) -> bool:
            return c is not None and not c.closed and (token is None or c._token == token)

        if usable(self._cur):
            return cast(AsyncNativeClient, self._cur)
        async with self._connect_lock:
            if self._closed:
                raise _closed("the client is closed")
            if usable(self._cur):
                return cast(AsyncNativeClient, self._cur)  # another task connected while this one waited
            if self._failures:
                await asyncio.sleep(min(0.05 * (1 << min(self._failures - 1, 6)), 1.0))
            try:
                c = (await self._connector()).observe(*self._observe)
            except (OSError, OliviaDbError) as e:
                _call_hooks(self._on_reconnect, ReconnectEvent(self._failures, e))
                self._failures += 1
                if isinstance(e, OliviaDbError):
                    raise
                raise _unavailable(f"no connection: {e}") from e
            _call_hooks(self._on_reconnect, ReconnectEvent(self._failures, None))
            self._failures = 0
            if self._timeout is not False:
                c.timeout(self._timeout)
            if self._closed:
                await c.aclose()
                raise _closed("the client is closed")
            if self._cur is not None and not self._cur.closed:
                # Not closed here: the requests and streams on it go on until they end.
                self._replaced.add(self._cur)
            self._cur = c
            return c

    async def _reject(self, c: AsyncNativeClient) -> bool:
        """As ``ReconnectingNativeClient._reject``."""
        if self._tokens is None:
            return False
        self._tokens.rejected(c._token)
        if await self._tokens.get() == c._token:
            return False
        if self._cur is c:
            self._cur = None
        return True

    async def _call(self, f: Callable[[AsyncNativeClient], Awaitable[_T]], keyed: bool = False) -> _T:
        """As ``ReconnectingNativeClient._call``."""
        from . import ConnectionClosedError, OutcomeUnknownError, UnavailableError

        deadline = time.monotonic() + self.retry_for
        budget = self.retries * self._nodes
        attempt = 0
        unknown: OutcomeUnknownError | None = None
        renewed = False

        def _still_unknown(first: OutcomeUnknownError, then: OliviaDbError) -> OutcomeUnknownError:
            if isinstance(then, OutcomeUnknownError):
                return then
            if then.detail == first.detail:
                return first
            err = _outcome_unknown(f"{first.detail}; then {then.detail}")
            if first.txn_id is not None:
                err.problem["txn_id"] = first.txn_id
            return err

        while True:
            c: AsyncNativeClient | None = None
            try:
                c = await self.connection()
                return await f(c)
            except OutcomeUnknownError as e:
                if not keyed or self._closed:
                    raise
                unknown = unknown or e
                last: OliviaDbError = e
            except AuthenticationError as e:
                # As ReconnectingNativeClient: not run, the connection closes; once more with another token.
                if c is not None and not renewed and await self._reject(c):
                    renewed = True
                    continue
                if unknown is not None:
                    raise _still_unknown(unknown, e) from unknown
                raise
            except UnavailableError as e:
                if self._closed or not (e.problem.get("retryable") is True or isinstance(e, ConnectionClosedError)):
                    if unknown is not None:  # a refusal says nothing about the first copy
                        raise _still_unknown(unknown, e) from unknown
                    raise
                last = e
            attempt += 1
            if attempt > budget and time.monotonic() >= deadline:
                if unknown is not None:
                    raise _still_unknown(unknown, last) from unknown
                raise last
            if c is not None:
                if self._cur is c:
                    self._cur = None
                    self._advance()
                await asyncio.sleep(min(0.05 * (1 << min(attempt - 1, 6)), 1.0))

    async def get(self, path: str, params: Mapping[str, str] | None = None) -> Rows:
        """Read a node or listing at ``path`` asynchronously, reconnecting on retryable failures.
        Delegates to :meth:`AsyncNativeClient.get`."""
        return await self._call(lambda c: c.get(path, params))

    async def lookup(self, index: str, params: Mapping[str, str] | None = None) -> Rows:
        """Query secondary index ``index`` asynchronously, reconnecting on retryable failures.
        Delegates to :meth:`AsyncNativeClient.lookup`."""
        return await self._call(lambda c: c.lookup(index, params))

    async def find(
        self, type: str, by: Sequence[str], key: Sequence[str], params: Mapping[str, str] | None = None
    ) -> tuple[int, Any]:
        """Find nodes of ``type`` by indexed fields ``by`` with values ``key`` asynchronously,
        reconnecting on retryable failures. Delegates to :meth:`AsyncNativeClient.find`."""
        return await self._call(lambda c: c.find(type, by, key, params))

    async def search(self, aggregate: str, body: Mapping[str, Any]) -> Rows:
        """Full-text search ``aggregate`` asynchronously, reconnecting on retryable failures.
        Delegates to :meth:`AsyncNativeClient.search`."""
        return await self._call(lambda c: c.search(aggregate, body))

    async def txn(self, body: Mapping[str, Any]) -> tuple[int, Any]:
        """Run a transaction asynchronously over the native protocol. Resends after a lost answer
        only when ``body`` carries an ``idempotency_key``."""
        return await self._call(lambda c: c.txn(body), keyed=bool(body.get("idempotency_key")))

    async def outcome(self, txn_id: str) -> Any:
        """Query the committed or refused outcome of ``txn_id`` asynchronously, reconnecting on
        retryable failures. Delegates to :meth:`AsyncNativeClient.outcome`."""
        return await self._call(lambda c: c.outcome(txn_id), keyed=True)

    async def features(self) -> frozenset[str]:
        """:meth:`AsyncNativeClient.features`."""
        return await self._call(lambda c: c.features())

    async def catalog(self) -> dict[str, Any]:
        """:meth:`AsyncNativeClient.catalog`."""
        return await self._call(lambda c: c.catalog())

    async def batch_get(self, body: Mapping[str, Any]) -> tuple[int, Any]:
        """Batch-read up to 100 paths asynchronously, reconnecting on retryable failures.
        Delegates to :meth:`AsyncNativeClient.batch_get`."""
        return await self._call(lambda c: c.batch_get(body))

    async def vector_search(self, index: str, body: Mapping[str, Any]) -> tuple[int, Any]:
        """Run a vector search against ``index`` asynchronously, reconnecting on retryable failures.
        Delegates to :meth:`AsyncNativeClient.vector_search`."""
        return await self._call(lambda c: c.vector_search(index, body))

    async def write(
        self,
        method: str,
        path: str,
        body: Mapping[str, Any],
        idempotency_key: str | None = None,
        txn_id: str | None = None,
    ) -> tuple[int, Any]:
        """Send a single-node write asynchronously over the native protocol. Resends after a lost
        answer only when ``idempotency_key`` is set."""
        keyed = idempotency_key is not None
        return await self._call(lambda c: c.write(method, path, body, idempotency_key, txn_id), keyed=keyed)

    async def proposal(
        self, method: str, path: str = "", params: Mapping[str, str] | None = None, body: Any = None
    ) -> tuple[int, Any]:
        """Send a proposal route request (create, inspect, approve, or reject) asynchronously,
        reconnecting on retryable failures. Delegates to :meth:`AsyncNativeClient.proposal`."""
        return await self._call(lambda c: c.proposal(method, path, params, body))

    async def _json(self, route: int, path: str, params: Mapping[str, str], body: Any) -> tuple[int, Any]:
        return await self._call(lambda c: c._json(route, path, params, body))

    def changes(self, paths: list[str], start: str = "now", buffer: int = DEFAULT_CHANGE_CREDIT) -> AsyncChanges:
        """The change stream on one connection: it does not resume on another after a restart."""
        return _ReconnectingChanges(self, paths, start, buffer)

    def layout_fields(self, layout: str) -> tuple[tuple[int, str, str], ...] | None:
        """Return cached ``(number, name, type)`` field tuples for ``layout`` on the active
        connection, or ``None`` if not connected or not yet received."""
        c = self._cur
        return c.layout_fields(layout) if c is not None else None

    async def aclose(self) -> None:
        """Closes the connection; later requests raise ``UnavailableError``."""
        self._closed = True
        if self._cur is not None:
            await self._cur.aclose()
        for c in list(self._replaced):
            await c.aclose()

    async def __aenter__(self) -> ReconnectingAsyncNativeClient:
        return self

    async def __aexit__(self, *exc: object) -> None:
        await self.aclose()


class _ReconnectingChanges(AsyncChanges):
    """An :class:`AsyncChanges` whose connection is the reconnecting client's current one."""

    def __init__(
        self, owner: ReconnectingAsyncNativeClient, paths: list[str], start: str, buffer: int = DEFAULT_CHANGE_CREDIT
    ) -> None:
        self._window = max(1, min(buffer, 2**32 - 1))
        self._grants = None
        self._owner = owner
        self._paths = paths
        self._start = start
        self._stream = None
        self._q = None
        self._ended = False

    async def _begin(self) -> None:
        if self._stream is None and not self._ended:
            self._conn = await self._owner.connection()
            try:
                await super()._begin()
            except AuthenticationError:
                # The token ran out under the connection: opened once more with another one.
                if not await self._owner._reject(self._conn):
                    raise
                self._ended = False
                self._stream = None
                self._conn = await self._owner.connection()
                await super()._begin()


class CallToken:
    """What one ``AsyncDb`` call gives the worker thread it runs on: the requests that thread makes
    through a :class:`SyncBridge` are cancelled (CANCEL on the server) when :meth:`cancel` is called,
    and a request made after it fails at once."""

    _local = threading.local()

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._live: set[concurrent.futures.Future[Any]] = set()
        self.cancelled = False

    def install(self) -> None:
        CallToken._local.token = self

    @staticmethod
    def uninstall() -> None:
        CallToken._local.token = None

    @staticmethod
    def current() -> CallToken | None:
        t: CallToken | None = getattr(CallToken._local, "token", None)
        return t

    def cancel(self) -> None:
        with self._lock:
            self.cancelled = True
            live = list(self._live)
        for f in live:
            f.cancel()

    def _add(self, f: concurrent.futures.Future[Any]) -> None:
        with self._lock:
            self._live.add(f)
            if self.cancelled:
                f.cancel()

    def _drop(self, f: concurrent.futures.Future[Any]) -> None:
        with self._lock:
            self._live.discard(f)


class SyncBridge:
    """An async native client as the blocking client the typed ``Db`` is written for
    (OliviaDB/oliviadb#105): ``Db(SyncBridge(client, loop))`` called from a worker thread (what
    ``AsyncDb`` does) runs each request as a coroutine on ``loop``, the loop the client's tasks are
    on, and waits for it. When the task that awaits an ``AsyncDb`` call is cancelled, the requests
    of that call are cancelled too (:class:`CallToken`), which sends CANCEL for them."""

    def __init__(
        self, client: AsyncNativeClient | ReconnectingAsyncNativeClient, loop: asyncio.AbstractEventLoop
    ) -> None:
        self.client = client
        self.loop = loop

    def _run(self, coro: Awaitable[_T]) -> _T:
        try:
            on_loop = asyncio.get_running_loop() is self.loop
        except RuntimeError:
            on_loop = False
        if on_loop:
            # Waiting here would wait for a task of the loop this thread is running: a deadlock
            # (``t.get`` inside ``async with adb.txn()``; OliviaDB/oliviadb#347).
            if asyncio.iscoroutine(coro):
                coro.close()
            raise RuntimeError(
                "a blocking call on the event loop's own thread would never return: in async code use "
                "the awaitable form (`await t.get_async(..)`, `await t.update_checked_async(..)`, "
                "or the AsyncDb methods)"
            )
        tok = CallToken.current()

        async def wait() -> _T:
            return await coro

        fut = asyncio.run_coroutine_threadsafe(wait(), self.loop)
        if tok is not None:
            tok._add(fut)
        try:
            return fut.result()
        except concurrent.futures.CancelledError:
            raise _unavailable("the request was cancelled (the task that awaited it was cancelled)") from None
        finally:
            if tok is not None:
                tok._drop(fut)

    def get(self, path: str, params: Mapping[str, str] | None = None) -> Rows:
        return self._run(self.client.get(path, params))

    def lookup(self, index: str, params: Mapping[str, str] | None = None) -> Rows:
        return self._run(self.client.lookup(index, params))

    def find(
        self, type: str, by: Sequence[str], key: Sequence[str], params: Mapping[str, str] | None = None
    ) -> tuple[int, Any]:
        return self._run(self.client.find(type, by, key, params))

    def search(self, aggregate: str, body: Mapping[str, Any]) -> Rows:
        return self._run(self.client.search(aggregate, body))

    def txn(self, body: Mapping[str, Any]) -> tuple[int, Any]:
        return self._run(self.client.txn(body))

    def features(self) -> frozenset[str]:
        return self._run(self.client.features())

    def catalog(self) -> dict[str, Any]:
        return self._run(self.client.catalog())

    def batch_get(self, body: Mapping[str, Any]) -> tuple[int, Any]:
        return self._run(self.client.batch_get(body))

    def vector_search(self, index: str, body: Mapping[str, Any]) -> tuple[int, Any]:
        return self._run(self.client.vector_search(index, body))

    def outcome(self, txn_id: str) -> Any:
        return self._run(self.client.outcome(txn_id))

    def write(
        self,
        method: str,
        path: str,
        body: Mapping[str, Any],
        idempotency_key: str | None = None,
        txn_id: str | None = None,
    ) -> tuple[int, Any]:
        return self._run(self.client.write(method, path, body, idempotency_key, txn_id))

    def proposal(
        self, method: str, path: str = "", params: Mapping[str, str] | None = None, body: Any = None
    ) -> tuple[int, Any]:
        return self._run(self.client.proposal(method, path, params, body))

    def _json(self, route: int, path: str, params: Mapping[str, str], body: Any) -> tuple[int, Any]:
        return self._run(self.client._json(route, path, params, body))

    def layout_fields(self, layout: str) -> tuple[tuple[int, str, str], ...] | None:
        return self.client.layout_fields(layout)

    @property
    def _renews_token(self) -> bool:
        return bool(getattr(self.client, "_renews_token", False))

    def changes(self, paths: list[str], start: str = "now", buffer: int = DEFAULT_CHANGE_CREDIT) -> _BridgeChanges:
        inner = self.client.changes(paths, start, buffer)
        # Opened here, as the blocking client opens its stream: the call returns after STARTED.
        self._run(inner._begin())
        return _BridgeChanges(self, inner)

    def close(self) -> None:
        asyncio.run_coroutine_threadsafe(self.client.aclose(), self.loop).result()


class _BridgeChanges:
    """The blocking iterator of a change stream of an async client (``Changes``' interface)."""

    def __init__(self, bridge: SyncBridge, inner: AsyncChanges) -> None:
        self._bridge = bridge
        self._inner = inner
        self.start_position = inner.start_position
        self._closed = False
        self._fut: concurrent.futures.Future[Change] | None = None

    def __iter__(self) -> Iterator[Change]:
        return self

    def __next__(self) -> Change:
        if self._closed:
            raise StopIteration
        fut = asyncio.run_coroutine_threadsafe(self._inner.__anext__(), self._bridge.loop)
        self._fut = fut
        try:
            return fut.result()
        except StopAsyncIteration:
            raise StopIteration from None
        except concurrent.futures.CancelledError:
            # close() ended the wait.
            raise StopIteration from None

    def close(self) -> None:
        """Cancels the stream; a ``next()`` waiting in another thread ends."""
        if self._closed:
            return
        self._closed = True
        if self._fut is not None:
            self._fut.cancel()
        self._bridge._run(self._inner.aclose())

    def __enter__(self) -> _BridgeChanges:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()
