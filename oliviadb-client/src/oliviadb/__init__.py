# SPDX-License-Identifier: Apache-2.0
"""Client for OliviaDB's network API (spec/oliviadb-api.openapi.json): agent memory and layer-1
reads over HTTPS. Standard library only.

    from oliviadb import OliviaDbClient
    oliviadb = OliviaDbClient("https://oliviadb.example:8443", token="...")       # OAuth access token
    oliviadb = OliviaDbClient("http://127.0.0.1:8080", api_key="dev-key")    # development key
    oliviadb.remember(thread="t1", text="Ann works at Acme.", step_id="s1",
                 facts=[{"entity": "Ann", "attr": "employer", "value": "Acme"}])
    pack = oliviadb.recall("Where does Ann work?", budget=500)
    print(pack["text"])

Request arguments and results are those of the MCP tools of the same name; errors are
raised as OliviaDbError (an RFC 9457 problem document), retried when the server says they are
retryable. Transaction times, fact ids and cursors above 2**53 - 1 arrive as decimal
strings (for clients whose numbers are doubles); ``int(x)`` gives the exact value, and
arguments take either form.
"""

from __future__ import annotations

import errno
import http.client
import json
import socket
import time
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Iterator
from typing import Any, Literal, cast, overload

from ._tls import client_context

__all__ = [
    "ConflictError",
    "Event",
    "ForbiddenError",
    "InvalidRequestError",
    "NotFoundError",
    "OliviaDbClient",
    "OliviaDbError",
    "OutcomeUnknownError",
    "PreconditionFailedError",
    "UnavailableError",
]
__version__ = "0.4.0"


class OliviaDbError(Exception):
    """A problem document returned by the server, or a failure to get an answer.

    ``OliviaDbError.of(status, problem)`` gives the subclass a caller can handle apart:
    ``NotFoundError``, ``ConflictError``, ``PreconditionFailedError``, ``ForbiddenError``,
    ``InvalidRequestError``, ``UnavailableError`` (not done: sending it again is safe) and
    ``OutcomeUnknownError`` (a write that was sent and whose answer did not come: read before you
    write again). The problem's members are ``index``, ``existing``, ``grant``, ``limit``,
    ``field`` and ``target``."""

    def __init__(self, status: int, problem: dict[str, Any]):
        self.status = status
        self.problem = problem
        self.type = problem.get("type", "")
        self.detail = problem.get("detail", "")
        self.retryable = bool(problem.get("retryable", False))
        super().__init__(f"{status} {self.type}: {self.detail}")

    @staticmethod
    def of(status: int, problem: dict[str, Any]) -> OliviaDbError:
        """The error of an answer, of the subclass its status and type say."""
        kind = str(problem.get("type", ""))
        if kind == "outcome-unknown" or kind.endswith("/outcome-unknown") or status == 504:
            # A 504 the server marks retryable (REMEMBER's, idempotent) is not an unknown outcome.
            if problem.get("retryable") is True:
                return UnavailableError(status, problem)
            return OutcomeUnknownError(status, problem)
        cls: type[OliviaDbError]
        if status == 404:
            cls = NotFoundError
        elif status == 409:
            cls = ConflictError
        elif status == 412:
            cls = PreconditionFailedError
        elif status == 403:
            cls = ForbiddenError
        elif status in (400, 422):
            cls = InvalidRequestError
        elif status in (429, 503):
            cls = UnavailableError
        else:
            cls = OliviaDbError
        return cls(status, problem)

    def _text(self, member: str) -> str | None:
        v = self.problem.get(member)
        return v if isinstance(v, str) else None

    @property
    def index(self) -> str | None:
        """The index the problem names (a unique index that holds the key, an unknown index)."""
        return self._text("index")

    @property
    def existing(self) -> str | None:
        """The node that already holds the key (a conflict on insert)."""
        return self._text("existing")

    @property
    def grant(self) -> str | None:
        """The grant that refused the request (403)."""
        return self._text("grant")

    @property
    def limit(self) -> int | None:
        """The limit that was exceeded (a listing above the grant's ``limit``)."""
        v = self.problem.get("limit")
        if isinstance(v, int) and not isinstance(v, bool):
            return v
        return int(v) if isinstance(v, str) and v.isdigit() else None

    @property
    def field(self) -> str | None:
        """The field a validation failure is about."""
        return self._text("field")

    @property
    def target(self) -> str | None:
        """The target a reference points to that does not exist, or that blocks a delete."""
        return self._text("target")


class NotFoundError(OliviaDbError):
    """404: no such node, index entry or route."""


class ConflictError(OliviaDbError):
    """409: the node exists already, a unique index holds the key, a reference blocks the delete."""


class PreconditionFailedError(OliviaDbError):
    """412: the node changed since the version the write named (``expected_version``)."""


class ForbiddenError(OliviaDbError):
    """403: no grant covers the request."""


class InvalidRequestError(OliviaDbError):
    """400 or 422: the request is not valid."""


class UnavailableError(OliviaDbError):
    """429 or 503, or a request that never left (no connection): not done, sending it again is safe."""


class OutcomeUnknownError(OliviaDbError):
    """504, or a write that was sent and whose answer did not come (timeout, connection lost): it may
    or may not have been applied. Read before sending it again."""

    @property
    def version(self) -> int | None:
        """The version the write is in on the node that answered, when the server said."""
        v = self.problem.get("version")
        if isinstance(v, int) and not isinstance(v, bool):
            return v
        return int(v) if isinstance(v, str) and v.isdigit() else None


def _unavailable(detail: str) -> UnavailableError:
    return UnavailableError(503, {"type": "unavailable", "detail": detail, "retryable": True})


def _outcome_unknown(detail: str) -> OutcomeUnknownError:
    return OutcomeUnknownError(
        504,
        {
            "type": "outcome-unknown",
            "detail": f"{detail}; the request may have been applied: read before you write again",
            "retryable": False,
        },
    )


def _not_sent(e: BaseException) -> bool:
    """Whether a failure of ``urlopen`` came before the request was sent: nothing was applied."""
    if isinstance(e, urllib.error.URLError):
        r = e.reason
        return isinstance(r, (ConnectionRefusedError, socket.gaierror, TimeoutError)) or (
            isinstance(r, OSError)
            and r.errno in (errno.ECONNREFUSED, errno.EHOSTUNREACH, errno.ENETUNREACH, errno.ENOENT)
        )
    return False


class Event:
    """One change seen by a watch (server-sent event)."""

    def __init__(self, id: str, data: dict[str, Any]):
        self.id = id
        self.data = data

    def __repr__(self) -> str:
        return f"Event(id={self.id!r}, data={self.data!r})"


def _follow(fetch: Any, field: str, page: int) -> Iterator[Any]:
    """The items of every page, passing each page's ``next`` to ``fetch`` for the following one.
    A full page without ``next`` comes from a server that does not page with cursors: refused,
    since the rest could not be read."""
    after: str | None = None
    while True:
        r = fetch(after)
        items = r[field]
        yield from items
        if "next" not in r:
            if len(items) < page:
                return
            raise OliviaDbError(
                0,
                {
                    "type": "unsupported",
                    "detail": "the server answered a full page without next: "
                    "it does not page with cursors (spec server-limits.md 9)",
                },
            )
        if r["next"] is None:
            return
        after = str(r["next"])


def _clean(d: dict[str, Any]) -> dict[str, Any]:
    return {k: v for k, v in d.items() if v is not None}


def _object(raw: bytes) -> dict[str, Any]:
    """A response body: a JSON object (every answer of the API is one), {} when empty."""
    if not raw:
        return {}
    v = json.loads(raw)
    if not isinstance(v, dict):
        raise ValueError(f"the server answered with JSON that is not an object: {raw[:80]!r}")
    return v


class OliviaDbClient:
    """Client of the network API over HTTPS.

    Thread-safe: create one per process (per installation) and share it across threads. Each
    request opens its own HTTPS connection (``urllib``), so there is nothing to close and nothing to
    pool; the next request after a server restart connects again, and with several nodes a refused
    connection or a retryable 503 moves the client to the primary (failover). Calls block the
    calling thread; from asyncio use ``asyncio.to_thread``."""

    def __init__(
        self,
        base_url: str | list[str],
        *,
        token: str | None = None,
        api_key: str | None = None,
        ca_file: str | None = None,
        timeout: float = 30.0,
        retries: int = 3,
        traceparent: str | None = None,
    ):
        """``base_url``: the server, or the nodes of a high-availability pair (all of them):
        a refused connection or a retryable 503 moves the client to the node the answer
        names as primary (``oliviadb-primary``), else to the next one."""
        if (token is None) == (api_key is None):
            raise ValueError("give either token or api_key")
        urls = [base_url] if isinstance(base_url, str) else list(base_url)
        if not urls:
            raise ValueError("no base URL")
        self.bases = [u.rstrip("/") for u in urls]
        self.cur = 0
        self.auth = f"Bearer {token}" if token is not None else f"Token {api_key}"
        self.timeout = timeout
        self.retries = retries
        self.traceparent = traceparent
        self.ctx = client_context(ca_file) if ca_file else None
        self._closed = False

    # ---- transport ---------------------------------------------------------------

    @overload
    def _request(
        self,
        method: str,
        path: str,
        body: dict[str, Any] | None = None,
        headers: dict[str, str] | None = None,
        stream: Literal[False] = False,
        resend: bool | None = None,
    ) -> tuple[int, dict[str, Any]]: ...

    @overload
    def _request(
        self,
        method: str,
        path: str,
        body: dict[str, Any] | None = None,
        headers: dict[str, str] | None = None,
        *,
        stream: Literal[True],
        resend: bool | None = None,
    ) -> http.client.HTTPResponse: ...

    def _request(
        self,
        method: str,
        path: str,
        body: dict[str, Any] | None = None,
        headers: dict[str, str] | None = None,
        stream: bool = False,
        resend: bool | None = None,
    ) -> tuple[int, dict[str, Any]] | http.client.HTTPResponse:
        """One request with the retry contract of the network API: an answer with ``retryable``
        was not done and goes again (at once to the node a 503 names as primary, else the next
        one, the same node after Retry-After); a request that could not be sent (no connection)
        goes to the next node; a request that was sent and got no answer (timeout, connection
        reset) goes again only when ``resend`` (default: a GET, or a write that carries an
        idempotency key: ``remember`` with a ``step_id``); any other write ends as
        ``OutcomeUnknownError``. Transport failures are ``OliviaDbError``s, not ``OSError``s."""
        if self._closed:
            raise _unavailable("the client is closed")
        again = method == "GET" if resend is None else resend
        data = json.dumps(body).encode() if body is not None else None
        h = {"Authorization": self.auth, "Accept": "application/json"}
        if data is not None:
            h["Content-Type"] = "application/json"
        if self.traceparent:
            h["traceparent"] = self.traceparent
        h.update(headers or {})
        attempt = 0
        # With several nodes every one gets its turn before the retries run out.
        budget = self.retries * len(self.bases)
        while True:
            req = urllib.request.Request(self.bases[self.cur] + path, data=data, method=method, headers=h)
            try:
                resp = cast(
                    http.client.HTTPResponse,
                    urllib.request.urlopen(req, timeout=None if stream else self.timeout, context=self.ctx),
                )
                if stream:
                    return resp
                with resp:
                    return resp.status, _object(resp.read())
            except urllib.error.HTTPError as e:
                raw = e.read()
                e.close()
                try:
                    problem = _object(raw)
                except ValueError:
                    problem = {"type": "about:blank", "detail": raw.decode(errors="replace"), "retryable": False}
                err = OliviaDbError.of(e.code, problem)
                if err.retryable and attempt < budget:
                    attempt += 1
                    self._next(e.headers.get("oliviadb-primary"))
                    # A move to another node is tried at once; the same node after its Retry-After.
                    if len(self.bases) == 1 or attempt % len(self.bases) == 0:
                        time.sleep(float(e.headers.get("Retry-After", "1") or 1) * max(1, attempt // len(self.bases)))
                    continue
                raise err from None
            except (urllib.error.URLError, OSError, http.client.HTTPException) as e:
                sent = not _not_sent(e)
                if sent and not again:
                    raise _outcome_unknown(f"{method} {path}: no answer ({e})") from e
                # A node that is down, or a read that got no answer: the next node (only when
                # there is another).
                if len(self.bases) == 1 or attempt >= budget:
                    raise _unavailable(f"{method} {path}: {e}") from e
                attempt += 1
                self._next(None)
                if attempt % len(self.bases) == 0:
                    time.sleep(0.2 * attempt)

    def close(self) -> None:
        """Ends the client: later requests raise ``UnavailableError``. Nothing else needs closing
        (each request has its connection); also ``with OliviaDbClient(..) as c``."""
        self._closed = True

    def __enter__(self) -> OliviaDbClient:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    def request(self, method: str, path: str, body: dict[str, Any] | None = None) -> dict[str, Any]:
        """Any route of the network API: ``path`` from ``/v1``, with its query, already encoded.
        The answer's JSON object; a failure raises OliviaDbError after the client's retries and
        failover. The typed models and queries (``oliviadb.dsl``) send their requests through it."""
        return self._request(method, path, body)[1]

    def _next(self, primary: str | None) -> None:
        if primary and primary.rstrip("/") in self.bases:
            self.cur = self.bases.index(primary.rstrip("/"))
        else:
            self.cur = (self.cur + 1) % len(self.bases)

    def _post(
        self, path: str, body: dict[str, Any], headers: dict[str, str] | None = None, resend: bool | None = None
    ) -> dict[str, Any]:
        return self._request("POST", path, _clean(body), headers, resend=resend)[1]

    # ---- memory ------------------------------------------------------------------

    def remember(
        self,
        thread: str,
        text: str,
        step_id: str | None = None,
        entities: list[str] | None = None,
        facts: list[dict[str, Any]] | None = None,
        durability: str | None = None,
        visibility: str | None = None,
    ) -> dict[str, Any]:
        """Write an episode and its facts; idempotent per step_id (the ``Idempotency-Key``): sent
        again after a lost answer, the server replays the first call's result. Without a step_id
        it would write twice, so it is not sent again."""
        return self._post(
            "/v1/memory/remember",
            {
                "step_id": step_id,
                "thread": thread,
                "text": text,
                "entities": entities,
                "facts": facts,
                "durability": durability,
                "visibility": visibility,
            },
            {"Idempotency-Key": step_id} if step_id else None,
            resend=bool(step_id),
        )

    def recall(
        self,
        query: str,
        budget: int = 1000,
        thread: str | None = None,
        valid_at: int | str | None = None,
        known_at: int | str | None = None,
        min_ts: int | str | None = None,
        already: list[str] | None = None,
    ) -> dict[str, Any]:
        """Context for a query within a token budget: {"text", "pack", "items", "tokens", ...}."""
        return self._post(
            "/v1/memory/recall",
            {
                "query": query,
                "budget": budget,
                "thread": thread,
                "valid_at": valid_at,
                "known_at": known_at,
                "min_ts": min_ts,
                "already": already,
            },
        )

    def expand(self, pack: str, ref: str) -> dict[str, Any]:
        return self._post("/v1/memory/expand", {"pack": pack, "ref": ref})

    def feedback(
        self, pack: str, used_refs: list[str] | None = None, answer: str | None = None, outcome: str | None = None
    ) -> dict[str, Any]:
        return self._post(
            "/v1/memory/feedback", {"pack": pack, "used_refs": used_refs, "answer": answer, "outcome": outcome}
        )

    def assert_fact(
        self, entity: str, attr: str, value: str, evidence: str | None = None, expected_version: int | str | None = None
    ) -> dict[str, Any]:
        return self._post(
            "/v1/memory/facts",
            {
                "entity": entity,
                "attr": attr,
                "value": value,
                "evidence": evidence,
                "expected_version": expected_version,
            },
        )

    def retract(self, fact_id: int | str, reason: str | None = None) -> dict[str, Any]:
        return self._post("/v1/memory/facts/retract", {"fact_id": fact_id, "reason": reason})

    def consolidate(self, cool_after_days: int | None = None) -> dict[str, Any]:
        return self._post("/v1/memory/consolidate", {"cool_after_days": cool_after_days})

    def export_subject(self, entity: str) -> dict[str, Any]:
        return self._post("/v1/admin/subjects/export", {"entity": entity})

    def erase_subject(self, entity: str, request_state: str | None = None) -> dict[str, Any]:
        """First call: {"input_required": {...confirmation URL...}, "request_state": ...};
        after the confirmation, call again with request_state."""
        return self._post("/v1/admin/subjects/erase", {"entity": entity, "request_state": request_state})

    def layout_get(self, layout_id: str) -> dict[str, Any]:
        """The numbered fields of a registered writer layout (read scope)."""
        return self.request("GET", "/v1/layouts/" + urllib.parse.quote(layout_id, safe=""))

    def admin_layouts(self, layout_id: str | None = None) -> dict[str, Any]:
        """List registered layouts, or retrieve one and its sources by id (admin)."""
        suffix = "" if layout_id is None else "/" + urllib.parse.quote(layout_id, safe="")
        return self.request("GET", "/v1/admin/layouts" + suffix)

    def agg_erase_subject(self, aggregate: str, subject: str) -> dict[str, Any]:
        """Irreversibly erase an aggregate subject (admin)."""
        return self._post("/v1/admin/aggregates/erase", {"aggregate": aggregate, "subject": subject})

    def admin_report(self, which: str) -> dict[str, Any]:
        """The operator report (stats or check; admin)."""
        if which not in ("stats", "check"):
            raise ValueError(f"{which}: the reports are stats and check")
        return self.request("GET", f"/v1/admin/{which}")

    def memory_index_purge(self) -> dict[str, Any]:
        """Compact deleted recall-index entries out of the live files (admin)."""
        return self._post("/v1/admin/memory/index/purge", {})

    # ---- paths and layer 1 -----------------------------------------------------------

    def path(self, p: str) -> dict[str, Any]:
        """A path of the path language (ENTITY=Ann, CUSTDB/CUST=C001?as_of=...)."""
        return self._request("GET", "/v1/path?" + urllib.parse.urlencode({"p": p}))[1]

    def catalog(self) -> dict[str, Any]:
        return self._request("GET", "/v1/data/catalog")[1]

    def data_recall(self, query: str, budget: int = 1000, collection: str | None = None) -> dict[str, Any]:
        return self._post("/v1/data/recall", {"query": query, "budget": budget, "collection": collection})

    # ---- agent state (namespaced documents) ------------------------------------------

    def state_put(
        self,
        namespace: list[str],
        key: str,
        value: Any,
        ttl_ms: int | None = None,
        expected_version: int | None = None,
        index: Any = None,
        vector: list[float] | None = None,
        visibility: str | None = None,
    ) -> dict[str, Any]:
        """Write a document; returns {"version"}. expected_version=0: only if absent."""
        return self._post(
            "/v1/state/put",
            {
                "namespace": list(namespace),
                "key": key,
                "value": value,
                "ttl_ms": ttl_ms,
                "expected_version": expected_version,
                "index": index,
                "vector": vector,
                "visibility": visibility,
            },
        )

    def state_update(
        self,
        namespace: list[str],
        key: str,
        ops: list[dict[str, Any]],
        create: bool = True,
        visibility: str | None = None,
    ) -> dict[str, Any]:
        """Change one document atomically (an optimistic transaction on the server).

        ops: {"op": "inc", "path": "/n", "by": 1}, {"op": "set", "path": .., "value": ..},
        {"op": "remove", "path": ..}, {"op": "merge", "value": {..}}. Returns {"value", "version",
        "attempts", "pessimistic"}."""
        return self._post(
            "/v1/state/update",
            {"namespace": list(namespace), "key": key, "ops": ops, "create": create, "visibility": visibility},
        )

    def state_append(self, namespace: list[str], value: Any, ttl_ms: int | None = None) -> dict[str, Any]:
        """Add a document under a fresh increasing key; returns {"key", "version"}."""
        return self._post("/v1/state/append", {"namespace": list(namespace), "value": value, "ttl_ms": ttl_ms})

    def state_get(self, namespace: list[str], key: str) -> dict[str, Any] | None:
        try:
            return self._post("/v1/state/get", {"namespace": list(namespace), "key": key})
        except OliviaDbError as e:
            if e.status == 404:
                return None
            raise

    def state_delete(self, namespace: list[str], key: str | None = None, prefix: bool = False) -> int:
        r = self._post("/v1/state/delete", {"namespace": list(namespace), "key": key, "prefix": prefix or None})
        return int(r["deleted"])

    def state_list(
        self, namespace: list[str], after: str | None = None, limit: int = 100, reverse: bool = False
    ) -> list[dict[str, Any]]:
        """One page of a namespace's documents in key order (``reverse``: newest keys first).
        ``after`` is the ``next`` of the previous page (:meth:`state_list_page`) or a key.
        To read a whole namespace use :meth:`iter_state_list`."""
        return cast("list[dict[str, Any]]", self.state_list_page(namespace, after, limit, reverse)["items"])

    def state_list_page(
        self, namespace: list[str], after: str | None = None, limit: int = 100, reverse: bool = False
    ) -> dict[str, Any]:
        """``{"items": [...], "next": cursor | None}``: pass ``next`` as ``after`` for the next page."""
        return self._post(
            "/v1/state/list",
            {"namespace": list(namespace), "after": after, "limit": limit, "reverse": reverse or None},
        )

    def iter_state_list(
        self, namespace: list[str], reverse: bool = False, page: int = 1000
    ) -> Iterator[dict[str, Any]]:
        """Every document of a namespace, ``page`` at a time (1 to 1000), following the server's
        cursors: each document that stays in place while others write is yielded once."""
        yield from _follow(lambda after: self.state_list_page(namespace, after, page, reverse), "items", page)

    def state_namespaces(
        self,
        prefix: list[str] | None = None,
        suffix: list[str] | None = None,
        max_depth: int | None = None,
        limit: int = 100,
        offset: int = 0,
        after: str | None = None,
    ) -> list[list[str]]:
        """One page of namespaces (``offset`` at most 10,000; deeper with ``after``, the ``next`` of
        :meth:`state_namespaces_page`). To read them all use :meth:`iter_state_namespaces`."""
        r = self.state_namespaces_page(prefix, suffix, max_depth, limit, offset, after)
        return cast("list[list[str]]", r["namespaces"])

    def state_namespaces_page(
        self,
        prefix: list[str] | None = None,
        suffix: list[str] | None = None,
        max_depth: int | None = None,
        limit: int = 100,
        offset: int = 0,
        after: str | None = None,
    ) -> dict[str, Any]:
        """``{"namespaces": [...], "next": cursor | None}``."""
        return self._post(
            "/v1/state/namespaces",
            {
                "prefix": prefix,
                "suffix": suffix,
                "max_depth": max_depth,
                "limit": limit,
                "offset": offset or None,
                "after": after,
            },
        )

    def iter_state_namespaces(
        self,
        prefix: list[str] | None = None,
        suffix: list[str] | None = None,
        max_depth: int | None = None,
        page: int = 1000,
    ) -> Iterator[list[str]]:
        """Every namespace under ``prefix`` (sorted), following the server's cursors."""
        yield from _follow(
            lambda after: self.state_namespaces_page(prefix, suffix, max_depth, page, 0, after), "namespaces", page
        )

    def state_search(
        self,
        namespace_prefix: list[str],
        query: str | None = None,
        vector: list[float] | None = None,
        filter: dict[str, Any] | None = None,
        limit: int = 10,
        offset: int = 0,
        semantic: bool | None = None,
        after: str | None = None,
    ) -> list[dict[str, Any]]:
        """semantic=True ranks a text query by the server embedder's cosine only. One page;
        all hits: :meth:`iter_state_search`."""
        r = self.state_search_page(namespace_prefix, query, vector, filter, limit, offset, semantic, after)
        return cast("list[dict[str, Any]]", r["items"])

    def state_search_page(
        self,
        namespace_prefix: list[str],
        query: str | None = None,
        vector: list[float] | None = None,
        filter: dict[str, Any] | None = None,
        limit: int = 10,
        offset: int = 0,
        semantic: bool | None = None,
        after: str | None = None,
    ) -> dict[str, Any]:
        """``{"items": [...], "next": cursor | None}``."""
        return self._post(
            "/v1/state/search",
            {
                "namespace_prefix": list(namespace_prefix),
                "query": query,
                "vector": vector,
                "filter": filter,
                "limit": limit,
                "offset": offset or None,
                "semantic": semantic,
                "after": after,
            },
        )

    def iter_state_search(
        self,
        namespace_prefix: list[str],
        query: str | None = None,
        vector: list[float] | None = None,
        filter: dict[str, Any] | None = None,
        semantic: bool | None = None,
        page: int = 1000,
    ) -> Iterator[dict[str, Any]]:
        """Every hit of a search, in its order, following the server's cursors."""
        yield from _follow(
            lambda after: self.state_search_page(namespace_prefix, query, vector, filter, page, 0, semantic, after),
            "items",
            page,
        )

    # ---- watches -----------------------------------------------------------------

    def watch(self, entities: list[str] | None = None, paths: list[str] | None = None) -> str:
        """Create a watch on memory entities or layer-1 paths; returns its id."""
        return str(self._post("/v1/watches", {"entities": entities, "paths": paths})["id"])

    def watch_read(self, watch_id: str) -> dict[str, Any]:
        return self._request("GET", f"/v1/watches/{urllib.parse.quote(watch_id)}")[1]

    def events(self, watch_id: str, last_event_id: str | None = None) -> Iterator[Event]:
        """Server-sent events of a watch, as they come (blocking iterator)."""
        h = {"Accept": "text/event-stream"}
        if last_event_id is not None:
            h["Last-Event-ID"] = last_event_id
        resp = self._request("GET", f"/v1/watches/{urllib.parse.quote(watch_id)}/events", headers=h, stream=True)
        with resp:
            eid: str | None = None
            data: list[str] = []
            for raw in resp:
                line = raw.decode().rstrip("\r\n")
                if not line:
                    if data:
                        yield Event(eid or "", json.loads("\n".join(data)))
                    eid, data = None, []
                elif line.startswith("id:"):
                    eid = line[3:].strip()
                elif line.startswith("data:"):
                    data.append(line[5:].strip())
