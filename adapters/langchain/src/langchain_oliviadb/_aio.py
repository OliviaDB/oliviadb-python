# SPDX-License-Identifier: Apache-2.0
"""The asynchronous side of the package (the same module as in oliviadb-langgraph, kept in step with it until
the SDK carries an asyncio client of the agent state routes): an asyncio client of the agent state API, and the way
the synchronous methods reuse the same code.

``AsyncStateClient`` speaks the ``/v1/state/*`` routes of the network API over ``httpx.AsyncClient``
(no thread per call). ``SyncState`` gives the blocking ``OliviaDbClient`` the same awaitable
interface; the checkpointer and the store are written once, as coroutines over that interface,
and their synchronous methods run the coroutine to its end with ``drive``: over ``SyncState``
nothing ever suspends, so it finishes in one step and no event loop is needed.
"""

from __future__ import annotations

import asyncio
import json
import ssl
import threading
import weakref
from collections.abc import Awaitable, Coroutine, Sequence
from typing import Any, TypeVar, cast

import httpx
from oliviadb import OliviaDbClient, OliviaDbError
from oliviadb._tls import client_context

T = TypeVar("T")


def drive(awaitable: Awaitable[T]) -> T:
    """Runs an awaitable that never really suspends (one over ``SyncState``) to its result."""
    it = awaitable.__await__()
    try:
        it.send(None)  # type: ignore[attr-defined]
    except StopIteration as done:
        return cast("T", done.value)
    cast("Coroutine[Any, Any, Any]", it).close()
    raise RuntimeError("a synchronous call suspended: it reached an asynchronous client")


def _clean(d: dict[str, Any]) -> dict[str, Any]:
    return {k: v for k, v in d.items() if v is not None}


def _unavailable(detail: str, retryable: bool = True) -> OliviaDbError:
    return OliviaDbError.of(
        503, {"type": "about:blank", "title": "unavailable", "detail": detail, "retryable": retryable}
    )


# The server refuses a request body over 1 MiB (413, docs/network-api.md, "Errors"); a batch checks its
# items against it before it writes the first one (OliviaDB/oliviadb#550).
MAX_BODY = 1_048_576
_BODY_MARGIN = 4096  # namespace, key and the other members around the value


def check_body_size(what: str, *parts: Any) -> None:
    """Refuse an item the server would answer 413 for, before anything of its batch is written."""
    n = _BODY_MARGIN + sum(len(json.dumps(p, separators=(",", ":"))) for p in parts)
    if n > MAX_BODY:
        raise ValueError(
            f"{what} is about {n} bytes as a request, over the server's limit of {MAX_BODY}: nothing was written"
        )


_THREAD_LOCKS: dict[tuple[str, ...], threading.Lock] = {}
_THREAD_LOCKS_GUARD = threading.Lock()
_LOOP_LOCKS: weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, dict[tuple[str, ...], asyncio.Lock]] = (
    weakref.WeakKeyDictionary()
)


class _ThreadLock:
    """A per-namespace ``threading.Lock`` as an async context manager that never suspends (the blocking client)."""

    def __init__(self, lock: threading.Lock):
        self._lock = lock

    async def __aenter__(self) -> None:
        self._lock.acquire()

    async def __aexit__(self, *exc: object) -> None:
        self._lock.release()


def namespace_lock(namespace: Sequence[str], is_async: bool) -> Any:
    """Keeps the writes of one namespace that this process makes through a lock one after the other: a batch of
    messages is then stored as one run, not interleaved with another batch of this process. It holds only within one
    process (and, for the asynchronous client, one event loop): another process's writes can still fall between."""
    key = tuple(namespace)
    if not is_async:
        with _THREAD_LOCKS_GUARD:
            return _ThreadLock(_THREAD_LOCKS.setdefault(key, threading.Lock()))
    locks = _LOOP_LOCKS.setdefault(asyncio.get_running_loop(), {})
    return locks.setdefault(key, asyncio.Lock())


def no_batch_write(e: OliviaDbError) -> bool:
    """Whether a refusal of ``items`` is a server of an earlier release (it does not know the argument)."""
    return e.status == 422 and ("unknown argument" in str(e) or "missing argument key" in str(e))


class _StateOps:
    """The state calls, over one ``_post``; the sync and async clients share the argument shapes."""

    async def _post(self, path: str, body: dict[str, Any]) -> dict[str, Any]:
        raise NotImplementedError

    async def state_put(
        self,
        namespace: list[str],
        key: str,
        value: Any,
        ttl_ms: int | None = None,
        expected_revision: int | None = None,
        index: Any = None,
        vector: list[float] | None = None,
        visibility: str | None = None,
    ) -> dict[str, Any]:
        return await self._post(
            "/v1/state/put",
            {
                "namespace": list(namespace),
                "key": key,
                "value": value,
                "ttl_ms": ttl_ms,
                "expected_version": expected_revision,  # the name every server release reads
                "index": index,
                "vector": vector,
                "visibility": visibility,
            },
        )

    async def state_put_many(self, namespace: list[str], items: list[dict[str, Any]]) -> list[dict[str, Any]]:
        """Writes the documents in one transaction (all or nothing; a server of 0.6.4 or later). An item
        without ``key`` is appended under a fresh increasing key. Returns ``[{"key", "version"}, ...]``."""
        r = await self._post("/v1/state/put", {"namespace": list(namespace), "items": items})
        return cast("list[dict[str, Any]]", r["items"])

    async def state_append(self, namespace: list[str], value: Any, ttl_ms: int | None = None) -> dict[str, Any]:
        """Adds a document under a fresh increasing key."""
        return await self._post("/v1/state/append", {"namespace": list(namespace), "value": value, "ttl_ms": ttl_ms})

    async def state_get(self, namespace: list[str], key: str) -> dict[str, Any] | None:
        try:
            return await self._post("/v1/state/get", {"namespace": list(namespace), "key": key})
        except OliviaDbError as e:
            if e.status == 404:
                return None
            raise

    async def state_delete(self, namespace: list[str], key: str | None = None, prefix: bool = False) -> int:
        r = await self._post("/v1/state/delete", {"namespace": list(namespace), "key": key, "prefix": prefix or None})
        return int(r["deleted"])

    async def state_list_page(
        self, namespace: list[str], after: str | None = None, limit: int = 100, reverse: bool = False
    ) -> dict[str, Any]:
        return await self._post(
            "/v1/state/list",
            {"namespace": list(namespace), "after": after, "limit": limit, "reverse": reverse or None},
        )

    async def state_clear(self, namespace: list[str]) -> int:
        """Delete every document of this namespace and of no other (``state_delete(..., prefix=True)``
        also deletes the namespaces below it). One request and all or nothing on a server that takes
        ``all`` (0.6.4 and later), else one request per document. Returns how many were deleted."""
        try:
            return int((await self._post("/v1/state/delete", {"namespace": list(namespace), "all": True}))["deleted"])
        except OliviaDbError as e:
            if not (e.status == 422 and "unknown argument" in str(e)):
                raise
        keys = [i["key"] for i in await self.state_list_all(namespace)]
        n = 0
        for k in keys:
            n += await self.state_delete(namespace, k)
        return n

    async def state_list(
        self, namespace: list[str], after: str | None = None, limit: int = 100, reverse: bool = False
    ) -> list[dict[str, Any]]:
        return cast("list[dict[str, Any]]", (await self.state_list_page(namespace, after, limit, reverse))["items"])

    async def state_list_all(
        self, namespace: list[str], reverse: bool = False, page: int = 1000
    ) -> list[dict[str, Any]]:
        """Every document of a namespace, following the server's cursors."""
        out: list[dict[str, Any]] = []
        after = None
        while True:
            r = await self.state_list_page(namespace, after, page, reverse)
            out.extend(r["items"])
            after = r.get("next")
            if not after or not r["items"]:
                return out

    async def state_namespaces_all(
        self, prefix: list[str] | None = None, max_depth: int | None = None, page: int = 1000
    ) -> list[list[str]]:
        out: list[list[str]] = []
        after = None
        while True:
            r = await self._post(
                "/v1/state/namespaces", {"prefix": prefix, "max_depth": max_depth, "limit": page, "after": after}
            )
            out.extend(r["namespaces"])
            after = r.get("next")
            if not after or not r["namespaces"]:
                return out

    async def state_namespaces(
        self,
        prefix: list[str] | None = None,
        suffix: list[str] | None = None,
        max_depth: int | None = None,
        limit: int = 100,
        offset: int = 0,
    ) -> list[list[str]]:
        r = await self._post(
            "/v1/state/namespaces",
            {"prefix": prefix, "suffix": suffix, "max_depth": max_depth, "limit": limit, "offset": offset or None},
        )
        return cast("list[list[str]]", r["namespaces"])

    async def state_search_all(
        self,
        namespace_prefix: list[str],
        *,
        query: str | None = None,
        vector: list[float] | None = None,
        filter: dict[str, Any] | None = None,
        offset: int = 0,
        limit: int = 10,
        only_matches: bool | None = None,
        exact: bool = False,
    ) -> list[dict[str, Any]]:
        """``limit`` hits after ``offset``: pages are followed by the server's cursors, so any offset
        and limit are read as far as needed (a page is at most 1000). The server searches a namespace
        prefix; with ``exact`` only the documents of ``namespace_prefix`` itself are counted (the ones
        of namespaces below it are dropped from each page, and ``offset`` and ``limit`` count what is
        left)."""
        out: list[dict[str, Any]] = []
        after: str | None = None
        skip = offset
        page = max(1, min(1000, offset + limit))
        while len(out) < limit:
            r = await self._post(
                "/v1/state/search",
                {
                    "namespace_prefix": list(namespace_prefix),
                    "query": query,
                    "vector": vector,
                    "filter": filter,
                    "limit": page,
                    "after": after,
                    "only_matches": only_matches,
                },
            )
            items = r["items"]
            kept = [i for i in items if list(i.get("namespace", [])) == list(namespace_prefix)] if exact else items
            if skip:
                take = kept[skip:]
                skip = max(0, skip - len(kept))
            else:
                take = kept
            out.extend(take[: limit - len(out)])
            after = r.get("next")
            if not after or not items:
                break
        return out

    async def state_search(
        self,
        namespace_prefix: list[str],
        query: str | None = None,
        vector: list[float] | None = None,
        filter: dict[str, Any] | None = None,
        limit: int = 10,
        offset: int = 0,
        semantic: bool | None = None,
    ) -> list[dict[str, Any]]:
        r = await self._post(
            "/v1/state/search",
            {
                "namespace_prefix": list(namespace_prefix),
                "query": query,
                "vector": vector,
                "filter": filter,
                "limit": limit,
                "offset": offset,
                "semantic": semantic,
            },
        )
        return cast("list[dict[str, Any]]", r["items"])


class SyncState(_StateOps):
    """The blocking ``OliviaDbClient`` behind the awaitable interface (it never suspends)."""

    def __init__(self, client: OliviaDbClient):
        self.client = client

    async def _post(self, path: str, body: dict[str, Any]) -> dict[str, Any]:
        return self.client._post(path, body)


class AsyncStateClient(_StateOps):
    """Agent state over ``httpx.AsyncClient``: the routes, authentication, error mapping and retry
    contract of ``OliviaDbClient`` (a request the server marked retryable goes again, to the
    primary a 503 names or the next node; a request that was sent and got no answer is not
    repeated: ``OutcomeUnknownError``). One per event loop (the connection pool belongs to it)."""

    def __init__(
        self,
        base_url: str | list[str],
        *,
        token: str | None = None,
        api_key: str | None = None,
        ca_file: str | None = None,
        timeout: float = 30.0,
        retries: int = 3,
        ctx: ssl.SSLContext | None = None,
    ):
        if (token is None) == (api_key is None):
            raise ValueError("give either token or api_key")
        urls = [base_url] if isinstance(base_url, str) else list(base_url)
        if not urls:
            raise ValueError("no base URL")
        self.bases = [u.rstrip("/") for u in urls]
        self.cur = 0
        self.auth = f"Bearer {token}" if token is not None else f"Token {api_key}"
        self.retries = retries
        verify: ssl.SSLContext | bool = ctx or (client_context(ca_file) if ca_file else True)
        self._http = httpx.AsyncClient(verify=verify, timeout=timeout)

    @classmethod
    def of(cls, c: OliviaDbClient) -> AsyncStateClient:
        """The asynchronous twin of a blocking client: same nodes, credentials and trust."""
        auth = c.auth
        kw: dict[str, Any] = {"token": auth[7:]} if auth.startswith("Bearer ") else {"api_key": auth[6:]}
        return cls(c.bases, timeout=c.timeout, retries=c.retries, ctx=c.ctx, **kw)

    async def aclose(self) -> None:
        await self._http.aclose()

    async def _post(self, path: str, body: dict[str, Any]) -> dict[str, Any]:
        data = json.dumps(_clean(body)).encode()
        h = {"Authorization": self.auth, "Accept": "application/json", "Content-Type": "application/json"}
        budget = self.retries * len(self.bases)
        attempt = 0
        while True:
            try:
                r = await self._http.post(self.bases[self.cur] + path, content=data, headers=h)
            except (httpx.ConnectError, httpx.ConnectTimeout) as e:
                # Nothing was sent: the next node, then again.
                if attempt >= budget:
                    raise _unavailable(f"{self.bases[self.cur]}: {e}") from e
                attempt += 1
                self.cur = (self.cur + 1) % len(self.bases)
                await asyncio.sleep(min(0.05 * attempt, 1.0) if len(self.bases) == 1 else 0)
                continue
            except httpx.TransportError as e:
                raise OliviaDbError.of(
                    504, {"type": "outcome-unknown", "title": "outcome unknown", "detail": str(e), "retryable": False}
                ) from e
            if 200 <= r.status_code < 300:
                v = r.json() if r.content else {}
                if not isinstance(v, dict):
                    raise ValueError(f"the server answered with JSON that is not an object: {r.content[:80]!r}")
                return v
            try:
                problem = r.json()
                if not isinstance(problem, dict):
                    raise ValueError
            except ValueError:
                problem = {"type": "about:blank", "detail": r.text, "retryable": False}
            if 300 <= r.status_code < 400:
                to = r.headers.get("location")
                problem = {
                    "type": "about:blank",
                    "title": "redirect",
                    "detail": f"HTTP {r.status_code}: a redirect to {to} is not followed; "
                    "give the client the server's own address",
                    "retryable": False,
                }
            err = OliviaDbError.of(r.status_code, problem)
            kind = str(problem.get("type", "")).rsplit("/", 1)[-1]
            if r.status_code == 503 and problem.get("retryable") is True and kind in ("unavailable", "shutting-down"):
                # The node does not serve: behind one address for several nodes the kept connection
                # stays with it, so it is closed and the next try opens a new one.
                stream = r.extensions.get("network_stream")
                if stream is not None:
                    await stream.aclose()
            if err.retryable and attempt < budget:
                attempt += 1
                primary = r.headers.get("oliviadb-primary")
                if primary and primary.rstrip("/") in self.bases:
                    self.cur = self.bases.index(primary.rstrip("/"))
                elif len(self.bases) > 1:
                    self.cur = (self.cur + 1) % len(self.bases)
                wait = float(r.headers.get("retry-after-ms", 0) or 0) / 1000 or float(
                    r.headers.get("retry-after", 1) or 1
                )
                await asyncio.sleep(min(wait, 5.0))
                continue
            raise err


class AsyncStates:
    """One ``AsyncStateClient`` per running event loop, made on first use from a blocking client."""

    def __init__(self, client: OliviaDbClient):
        self.client = client
        self._by_loop: weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, AsyncStateClient] = (
            weakref.WeakKeyDictionary()
        )

    def get(self) -> AsyncStateClient:
        loop = asyncio.get_running_loop()
        c = self._by_loop.get(loop)
        if c is None:
            c = self._by_loop[loop] = AsyncStateClient.of(self.client)
        return c

    async def aclose(self) -> None:
        """Closes the client of the running event loop and forgets it."""
        c = self._by_loop.pop(asyncio.get_running_loop(), None)
        if c is not None:
            await c.aclose()
