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

import contextlib
import errno
import http.client
import json
import logging
import os
import queue
import selectors
import socket
import ssl
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import warnings
from collections.abc import Callable, Generator, Iterator, Mapping, Sequence
from dataclasses import dataclass
from typing import Any, Literal, cast, overload

from ._tls import client_context

__all__ = [
    "ChangeEvents",
    "ConditionFailedError",
    "ConflictError",
    "DuplicateKeyError",
    "Event",
    "ForbiddenError",
    "GoneError",
    "IdempotencyConflictError",
    "IntegrityError",
    "InvalidRequestError",
    "NotFoundError",
    "NotYetVisibleError",
    "OliviaDbClient",
    "OliviaDbError",
    "OutcomeUnknownError",
    "PreconditionFailedError",
    "ReconnectEvent",
    "ReferencedError",
    "RequestEvent",
    "RetryEvent",
    "StaleRecordError",
    "TraceparentSource",
    "UnavailableError",
    "UniqueViolationError",
    "new_traceparent",
    "otel_traceparent",
    "path_template",
]
__version__ = "0.6.12"


@dataclass(frozen=True)
class RequestEvent:
    """What a request did, given to the ``on_request`` hook of a client when the request ends
    (OliviaDB/oliviadb#111): for logs, metrics and spans. ``status`` is the HTTP status of the
    answer (200 for a native answer that carried rows), ``error`` the ``OliviaDbError`` it ended
    with, if any (``status`` is then the error's). ``traceparent`` is the W3C Trace Context header
    the request carried, the one the server's own spans are children of. The hook runs on the
    calling thread after the request; an exception it raises is swallowed (a hook cannot fail a
    request). Retries inside one call are one event."""

    protocol: Literal["http", "native"]
    method: str
    path: str
    status: int
    duration: float
    traceparent: str | None
    error: OliviaDbError | None = None
    #: How many times the request was sent (HTTP: 1 plus the retries inside the call; native: 1).
    attempts: int = 1

    @property
    def path_template(self) -> str:
        """The path with every key replaced (``/v1/aggregates/Customer/{key}/Account/{key}``): the
        form a span name or a metric label may carry, since a key can be personal data."""
        return path_template(self.path)

    @property
    def outcome_unknown(self) -> bool:
        """The write was sent and its answer did not come: read before sending it again."""
        return isinstance(self.error, OutcomeUnknownError)


@dataclass(frozen=True)
class RetryEvent:
    """A request that was not done and is sent again (OliviaDB/oliviadb#111), given to the
    ``on_retry`` hook of an ``OliviaDbClient`` before the client waits and goes on. ``attempt`` is
    the attempt that failed, from 1; ``error`` why it is sent again (a retryable answer, or no
    connection to the node); ``wait`` how long the client sleeps first, in seconds (0: another node is
    tried at once). The path names its keys: use ``path_template`` for a label."""

    protocol: Literal["http", "native"]
    method: str
    path: str
    attempt: int
    error: OliviaDbError | OSError | http.client.HTTPException
    wait: float

    @property
    def path_template(self) -> str:
        return path_template(self.path)


@dataclass(frozen=True)
class ReconnectEvent:
    """A native connection made again after the one in use ended, or an attempt to that failed
    (OliviaDB/oliviadb#111): given to ``add_reconnect_listener`` hooks of the reconnecting clients.
    ``failures`` is the number of connects that failed in a row before this one; ``error`` is ``None``
    when it connected, else why this connect failed (the call that wanted it raises it)."""

    failures: int
    error: BaseException | None = None


_FIXED_ROUTES = frozenset(
    {"memory", "state", "txn", "layouts", "lookup", "search", "changes", "watch", "admin", "data"}
)


def path_template(path: str) -> str:
    """A request path without its keys (OliviaDB/oliviadb#111): in an aggregate path
    (``/v1/aggregates/Customer/C1/Account/A2``, or a native request's ``/Customer/C1``) the type
    names stay and each key becomes ``{key}``; of any other route (``/v1/memory/...``) the first two
    segments stay and the rest is ``{...}``. The query string is dropped."""
    base = path.split("?", 1)[0]
    parts = [x for x in base.split("/") if x]
    head: list[str] = []
    if parts[:2] == ["v1", "aggregates"]:
        head, parts = ["v1", "aggregates"], parts[2:]
    elif parts[:1] == ["v1"]:
        keep = parts[:3] if len(parts) > 2 and parts[1] in ("lookup",) else parts[:2]
        rest = parts[len(keep) :]
        return "/" + "/".join([*keep, "{...}"] if rest else keep)
    elif parts and parts[0] in _FIXED_ROUTES:
        return "/" + "/".join(parts[:1] + (["{...}"] if len(parts) > 1 else []))
    out = [x if i % 2 == 0 else "{key}" for i, x in enumerate(parts)]
    return "/" + "/".join(head + out)


def _add_listener(current: Any, fn: Callable[[RequestEvent], None]) -> list[Callable[[RequestEvent], None]]:
    """The hooks of a client with ``fn`` added (several listeners; each is called in order)."""
    cur = [] if current is None else list(current) if isinstance(current, list | tuple) else [current]
    return [*cur, fn]


def _remove_listener(current: Any, fn: Callable[[RequestEvent], None]) -> Any:
    cur = [] if current is None else list(current) if isinstance(current, list | tuple) else [current]
    cur = [h for h in cur if h is not fn]
    return cur or None


#: One ``on_request`` hook, or several (``add_listener``), or none.
RequestHooks = Callable[[RequestEvent], None] | Sequence[Callable[[RequestEvent], None]] | None


#: ``() -> traceparent | None``, asked for each request: the current span's context of an
#: OpenTelemetry-like tracer. ``None`` sends no header for that request.
TraceparentSource = Callable[[], str | None]


def new_traceparent(sampled: bool = False) -> str:
    """A fresh W3C ``traceparent`` (``00-<trace id>-<parent id>-<flags>``, W3C Trace Context 3.2):
    random 16-byte trace id and 8-byte parent id, never all zero. ``sampled`` sets the flag that
    asks the server to record the trace."""
    t, p = os.urandom(16).hex(), os.urandom(8).hex()
    return f"00-{t if int(t, 16) else '1' * 32}-{p if int(p, 16) else '1' * 16}-{'01' if sampled else '00'}"


def _traceparent_of(source: str | TraceparentSource | None) -> str | None:
    if source is None or isinstance(source, str):
        return source
    try:
        return source()
    except Exception:
        return None


#: The ``logging`` logger of the client (OliviaDB/oliviadb#111): every request is one DEBUG record
#: when it ends (an error one WARNING), with the event as ``extra={"oliviadb": event}``. Off unless
#: the logger is enabled for DEBUG. The path of a record names its key: do not keep DEBUG logs
#: where keys are not for the log's readers.
LOG = logging.getLogger("oliviadb")


def _logging() -> bool:
    return LOG.isEnabledFor(logging.DEBUG)


def otel_traceparent() -> str | None:
    """The ``traceparent`` of the current OpenTelemetry context (OliviaDB/oliviadb#111), as a
    ``traceparent=`` source: ``OliviaDbClient(url, token=t, traceparent=otel_traceparent)``. It asks the
    configured propagator of ``opentelemetry-api`` (W3C Trace Context by default) to write the current
    context, so the server's spans are children of the caller's current span. ``None`` (no header)
    when ``opentelemetry-api`` is not installed or there is no valid current span."""
    try:
        from opentelemetry import propagate  # type: ignore[import-not-found,unused-ignore]
    except ImportError:
        return None
    carrier: dict[str, str] = {}
    propagate.inject(carrier)
    return carrier.get("traceparent")


def _call_hooks(hook: Any, ev: Any) -> None:
    """Calls one hook or several in order; one's failure does not keep the others from hearing."""
    if hook is not None:
        for h in hook if isinstance(hook, list | tuple) else (hook,):
            with contextlib.suppress(Exception):
                h(ev)


def _emit(hook: Any, ev: RequestEvent) -> None:
    if _logging() or (ev.error is not None and LOG.isEnabledFor(logging.WARNING)):
        with contextlib.suppress(Exception):
            LOG.log(
                logging.WARNING if ev.error is not None else logging.DEBUG,
                "%s %s %s -> %s in %.1f ms%s",
                ev.protocol,
                ev.method,
                ev.path,
                ev.status,
                ev.duration * 1000,
                f" ({ev.error})" if ev.error is not None else "",
                extra={"oliviadb": ev},
            )
    if hook is not None:
        for h in hook if isinstance(hook, list | tuple) else (hook,):
            # One listener's failure does not keep the others from hearing the event.
            with contextlib.suppress(Exception):
                h(ev)


#: How long, in seconds, a request that was not done is tried again by default: longer than a
#: failover of a high-availability pair takes with the server's defaults (5.7 s measured).
RETRY_FOR = 15.0


def _header(headers: Any, name: str) -> str | None:
    """A response header's value whatever the case of its name; None when absent or empty."""
    for k in (name, name.title()):
        v = headers.get(k)
        if v:
            return str(v)
    return None


class OliviaDbError(Exception):
    """A problem document returned by the server, or a failure to get an answer.

    ``OliviaDbError.of(status, problem)`` gives the subclass a caller can handle apart:
    ``NotFoundError``, ``ConflictError``, ``PreconditionFailedError``, ``ForbiddenError``,
    ``InvalidRequestError``, ``UnavailableError`` (not done: sending it again is safe) and
    ``OutcomeUnknownError`` (a write that was sent and whose answer did not come: read before you
    write again). Refusals that say more are subclasses of those: ``ConditionFailedError`` (a
    ``where`` or ``after`` of the write did not hold), ``StaleRecordError`` (the node changed since
    ``if_version``), ``NotYetVisibleError`` (412), ``DuplicateKeyError``, ``UniqueViolationError``,
    ``ReferencedError`` and ``IdempotencyConflictError`` (409), ``GoneError`` (410);
    ``IntegrityError`` is the base of the ones about the data (``ConditionFailedError``,
    ``DuplicateKeyError``, ``UniqueViolationError``, ``ReferencedError``). The problem's members are
    ``index``, ``existing``, ``grant``, ``limit``, ``field``, ``target``, ``op_index``, ``reason``,
    ``path``, ``phase``, ``condition_name``, ``condition_index``, ``since`` and ``scope``."""

    #: True when the server answered with this error, as against a client error for a connection
    #: that ended (the native client sends a retryable refusal again on a new connection).
    answered = False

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
        reason = problem.get("reason")
        short = kind.rsplit("/", 1)[-1]
        cls: type[OliviaDbError]
        if status == 404:
            cls = NotFoundError
        elif status == 409:
            # The subclasses are of the class the status gave (ConflictError), so `except` clauses
            # written for 0.5 go on working (spec native-protocol.md 4.11, "where a refusal came from").
            if short == "idempotency-conflict":
                cls = IdempotencyConflictError
            elif reason == "exists":
                cls = DuplicateKeyError
            elif reason == "unique-index":
                cls = UniqueViolationError
            elif reason == "referenced":
                cls = ReferencedError
            else:
                cls = ConflictError
        elif status == 412:
            if short == "condition-failed":
                cls = ConditionFailedError
            elif short == "not-yet-visible":
                cls = NotYetVisibleError
            elif reason == "changed":
                cls = StaleRecordError
            else:
                cls = PreconditionFailedError
        elif status == 410:
            cls = GoneError
        elif status == 403:
            cls = ForbiddenError
        elif status in (400, 422):
            cls = InvalidRequestError
        elif status in (429, 503):
            cls = UnavailableError
        else:
            cls = OliviaDbError
        return cls(status, problem)

    @property
    def refuses_as_of(self) -> bool:
        """Whether this is the 403 of a read as of a version (or time) on a profile that does not say
        ``as_of allowed``: the read can be made again without ``as_of`` and sees the current data
        (OliviaDB/oliviadb#252)."""
        return self.status == 403 and "does not allow reads as of a time" in str(self.detail)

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

    @property
    def op_index(self) -> int | None:
        """The place of the refused operation in the transaction's ``ops`` (a single write is operation
        0), or ``None`` when the problem names none. Not the member ``op`` of a failed ``check``, which is
        the comparison (spec ``native-protocol.md`` 4.11)."""
        v = self.problem.get("op_index")
        return v if isinstance(v, int) and not isinstance(v, bool) and v >= 0 else None

    @property
    def reason(self) -> str | None:
        """Why, in the server's stable word (``exists``, ``unique-index``, ``referenced``, ``changed``,
        ...); a word this client does not know is returned as it is. Branch on the type and this, never
        on ``detail``."""
        return self._text("reason")

    @property
    def path(self) -> str | None:
        """The node the problem is about."""
        return self._text("path")

    @property
    def phase(self) -> str | None:
        """``where`` or ``after``: which condition list of the operation failed (``condition-failed``)."""
        return self._text("phase")

    @property
    def condition_name(self) -> str | None:
        """The name the caller gave the condition that failed (``Named``)."""
        return self._text("condition_name")

    @property
    def condition_index(self) -> int | None:
        """The place of the failed condition in its ``where`` or ``after`` list (the problem's ``condition``)."""
        v = self.problem.get("condition")
        return v if isinstance(v, int) and not isinstance(v, bool) and v >= 0 else None

    @property
    def since(self) -> str | None:
        """The version an ``if_version`` guard named (reason ``changed``), as the server wrote it."""
        v = self.problem.get("since")
        return str(v) if isinstance(v, (str, int)) and not isinstance(v, bool) else None

    @property
    def scope(self) -> str | None:
        """``node`` or ``aggregate``: what a version guard covered."""
        return self._text("scope")


class NotFoundError(OliviaDbError):
    """404: no such node, index entry or route."""


class ConflictError(OliviaDbError):
    """409: the node exists already, a unique index holds the key, a reference blocks the delete."""


class PreconditionFailedError(OliviaDbError):
    """412: the node changed since the version the write named (``expected_version``)."""


class StaleRecordError(PreconditionFailedError):
    """412, reason ``changed``: the node (with ``scope`` ``aggregate`` its subtree) changed since the
    version ``if_version`` named (``since``): a lost update; read again and retry."""


class NotYetVisibleError(PreconditionFailedError):
    """412 ``not-yet-visible``: the ``as_of`` is still to come (or a version newer than the transaction
    reads); asking again once it has passed succeeds."""


class IdempotencyConflictError(ConflictError):
    """409 ``idempotency-conflict``: the idempotency key was used with another request."""


class GoneError(OliviaDbError):
    """410: the version asked for is older than the history kept."""


class ForbiddenError(OliviaDbError):
    """403: no grant covers the request."""


class InvalidRequestError(OliviaDbError):
    """400 or 422: the request is not valid."""


class UnavailableError(OliviaDbError):
    """429 or 503, or a request that never left (no connection): not done, sending it again is safe. A
    request that was sent and got no answer is never this: it is ``OutcomeUnknownError``, also a transaction
    under an idempotency key (it is safe to send again under its key, but the first copy may have
    committed, OliviaDB/oliviadb#659)."""


class IntegrityError(OliviaDbError):
    """The base of the refusals about the data: ``ConditionFailedError``, ``DuplicateKeyError``,
    ``UniqueViolationError`` and ``ReferencedError`` (each also the class its status gave)."""


class DuplicateKeyError(IntegrityError, ConflictError):
    """409, reason ``exists``: a node with this key is there already (``existing``, ``path``)."""


class UniqueViolationError(IntegrityError, ConflictError):
    """409, reason ``unique-index``: a unique index holds the key (``index``, ``existing``)."""


class ReferencedError(IntegrityError, ConflictError):
    """409, reason ``referenced``: a reference blocks the delete (``target``)."""


class ConditionFailedError(IntegrityError, PreconditionFailedError):
    """412 ``condition-failed``: a ``where`` or ``after`` condition of the write did not hold. A
    refusal of the data (the condition would fail again), not a lost update: ``Db.run_txn`` does not
    run its function again. ``phase``, ``condition_name``, ``condition_index``, ``op_index``, ``path``;
    ``field``, ``op`` and ``expected`` in ``problem`` when the failed condition is a plain comparison."""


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


def _root_runs(paths: Sequence[str], size: int) -> list[tuple[int, int]]:
    """The ranges ``(start, end)`` of ``paths`` that go into one transaction: runs of at most
    ``size`` consecutive operations on the same aggregate record (its root: the first two levels
    of the path, ``Customer/C1``). The order of the operations is kept."""
    out: list[tuple[int, int]] = []
    start = 0
    for i, p in enumerate(paths):
        if i > start and (i - start >= size or _root_of(p) != _root_of(paths[start])):
            out.append((start, i))
            start = i
    if paths:
        out.append((start, len(paths)))
    return out


def _root_of(path: str) -> str:
    return "/".join(path.lstrip("/").split("/")[:2])


class _Batch:
    """The transactions of one batch of operations (``a`` to ``b``), one after another. The default
    profile's ``txn scope aggregate`` refuses a transaction that writes two aggregate records (403,
    nothing applied; OliviaDB/oliviadb#269): ``done`` then splits it into one transaction for each
    run of the same root and sets ``by_root[0]``, so that later batches are cut that way at once.
    A 413 ``txn-too-large`` splits it in halves.
    Drive it with ``while (tx := b.next()) is not None: b.done(*tx, error)``; ``out`` has
    ``(start, end, sent, error)`` for every transaction, in order. After a failure the rest is not
    sent when ``stop_at_failure``."""

    def __init__(self, paths: Sequence[str], a: int, b: int, by_root: list[bool], stop_at_failure: bool) -> None:
        self.paths = paths
        self.by_root = by_root
        self.stop_at_failure = stop_at_failure
        self.failed = False
        self.out: list[tuple[int, int, bool, Exception | None]] = []
        self.todo = [(a + x, a + y) for x, y in (_root_runs(paths[a:b], b - a) if by_root[0] else [(0, b - a)])]

    def next(self) -> tuple[int, int] | None:
        while self.todo:
            s, e = self.todo.pop(0)
            if self.failed and self.stop_at_failure:
                self.out.append((s, e, False, None))
                continue
            return s, e
        return None

    def done(self, s: int, e: int, err: Exception | None) -> None:
        if isinstance(err, ForbiddenError):
            parts = _root_runs(self.paths[s:e], e - s)
            if len(parts) > 1:
                self.by_root[0] = True
                self.todo[0:0] = [(s + x, s + y) for x, y in parts]
                return
        # A transaction above the profile's bound (413 ``txn-too-large``, nothing applied;
        # OliviaDB/oliviadb#269) is sent again in halves, down to one operation, which then fails.
        if (
            isinstance(err, OliviaDbError)
            and e - s > 1
            and err.status == 413
            and str(err.type).endswith("txn-too-large")
        ):
            mid = s + (e - s + 1) // 2
            self.todo[0:0] = [(s, mid), (mid, e)]
            return
        self.out.append((s, e, True, err))
        if err is not None:
            self.failed = True


def _send_batch(
    paths: Sequence[str],
    a: int,
    b: int,
    send: Callable[[int, int], object],
    by_root: list[bool],
    stop_at_failure: bool,
) -> list[tuple[int, int, bool, Exception | None]]:
    """Sends the operations ``a`` to ``b`` with ``send(start, end)`` (see ``_Batch``)."""
    batch = _Batch(paths, a, b, by_root, stop_at_failure)
    while (tx := batch.next()) is not None:
        try:
            send(*tx)
        except Exception as err:
            batch.done(*tx, err)
        else:
            batch.done(*tx, None)
    return batch.out


def _is_tls_failure(e: BaseException | None) -> bool:
    """A certificate the client does not trust: the server was not reached, and sending again
    cannot help (OliviaDB/oliviadb#400)."""
    while e is not None:
        if isinstance(e, ssl.SSLCertVerificationError):
            return True
        e = e.__cause__ or e.__context__
    return False


def _unavailable(detail: str, tls: bool = False) -> UnavailableError:
    if tls:
        detail = f"{detail} (the request did not reach the server: its certificate is not trusted; pass ca_file=)"
    return UnavailableError(503, {"type": "unavailable", "detail": detail, "retryable": not tls})


def _outcome_unknown(detail: str) -> OutcomeUnknownError:
    return OutcomeUnknownError(
        504,
        {
            "type": "outcome-unknown",
            "detail": f"{detail}; the request may have been applied: read before you write again",
            "retryable": False,
        },
    )


#: The ``POST`` routes of the network API that only read (the API description's other ``POST``
#: routes change something; ``tests/test_lost_read.py`` checks every one of the server's against
#: this list). A recall records only what its pack held, so a repeated one is harmless.
_READ_POSTS = frozenset(
    {
        "/v1/admin/subjects/export",
        "/v1/aggregates:batch-get",
        "/v1/aggregates:batchGet",
        "/v1/data/recall",
        "/v1/memory/episodes/list",
        "/v1/memory/expand",
        "/v1/memory/export",
        "/v1/memory/facts/list",
        "/v1/memory/query",
        "/v1/memory/read",
        "/v1/memory/recall",
        "/v1/memory/search",
        "/v1/state/get",
        "/v1/state/get_many",
        "/v1/state/list",
        "/v1/state/namespaces",
        "/v1/state/search",
    }
)


def _is_read(method: str, path: str) -> bool:
    """Whether a request cannot change anything, so that one whose answer was lost is sent again."""
    if method == "GET":
        return True
    p = path.split("?", 1)[0]
    return method == "POST" and (p in _READ_POSTS or p.startswith(("/v1/search/", "/v1/vector-search/")))


class _ConnectFailed(OSError):
    """A connection could not be made (refused, no route, TLS handshake failed): the request was
    never sent, so nothing was applied."""


class _ResentFailed(OSError):
    """The request was written on a reused connection that then ended without an answer, and sending it
    again on a new connection failed before it was sent: the first copy may have been applied."""


def _not_sent(e: BaseException) -> bool:
    """Whether a failure came before the request was sent: nothing was applied."""
    if isinstance(e, _ConnectFailed):
        return True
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


#: How long :meth:`OliviaDbClient.change_stream` waits for the ``started`` event of a server that may
#: be too old to send one (it sends nothing until the first change), in seconds.
STARTED_WAIT = 3.0


def _stream_error(data: str) -> OliviaDbError:
    """The problem of an ``error`` event, with which the server ends a stream (it shuts down, or the
    credential no longer authenticates)."""
    problem = json.loads(data)
    return OliviaDbError.of(int(problem.get("status") or 503), problem)


class ChangeEvents:
    """The change stream of ``GET /v1/changes`` as server-sent events, opened by
    :meth:`OliviaDbClient.change_stream`: iterate it for the records (``Event``, the id the position).
    ``start_position`` is the position the stream starts after, as the server fixed it (the ``started``
    event, spec native-protocol.md 4); ``None`` when the server did not say. ``close()`` ends it. A
    stream the server ends with an ``error`` event (it shuts down, or the credential no longer
    authenticates) raises that problem; open it again after the last position when it is retryable."""

    def __init__(self, resp: Any, wait: float) -> None:
        self.start_position: str | None = None
        self._resp = resp
        self._q: queue.Queue[tuple[str, str, str] | None] = queue.Queue()
        self._held: tuple[str, str, str] | None = None
        self._closed = False
        threading.Thread(target=self._read, name="oliviadb-sse", daemon=True).start()
        try:
            first = self._q.get(timeout=wait)
        except queue.Empty:
            return
        if first is None:
            self._q.put(None)
        elif first[1] == "started":
            pos = json.loads(first[2]).get("position")
            self.start_position = pos if isinstance(pos, str) else ""
        else:
            self._held = first

    def _read(self) -> None:
        eid, event = "", "message"
        data: list[str] = []
        try:
            for raw in self._resp:
                line = raw.decode().rstrip("\r\n")
                if not line:
                    if data:
                        self._q.put((eid, event, "\n".join(data)))
                    eid, event, data = "", "message", []
                elif line.startswith("id:"):
                    eid = line[3:].strip()
                elif line.startswith("event:"):
                    event = line[6:].strip()
                elif line.startswith("data:"):
                    data.append(line[5:].strip())
        except Exception:  # a closed or dropped connection ends the stream
            pass
        self._q.put(None)

    @property
    def start_confirmed(self) -> bool:
        """Whether the server acknowledged the start (``start_position`` is not ``None``)."""
        return self.start_position is not None

    def __iter__(self) -> Iterator[Event]:
        return self

    def __next__(self) -> Event:
        while not self._closed:
            if self._held is not None:
                item, self._held = self._held, None
            else:
                got = self._q.get()
                if got is None:
                    self._q.put(None)
                    raise StopIteration
                item = got
            if item[1] == "error":
                self.close()
                raise _stream_error(item[2])
            if item[1] != "started":
                return Event(item[0], json.loads(item[2]))
        raise StopIteration

    def close(self) -> None:
        """Ends the stream; a blocked iteration ends when the connection drops."""
        self._closed = True
        with contextlib.suppress(Exception):
            self._resp.close()

    def __enter__(self) -> ChangeEvents:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()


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


#: How many idle connections a client keeps per node (``pool_size``), and for how long: the
#: server closes a connection with no request in flight after its ``idle_timeout_ms`` (60 s by
#: default, spec ``server-limits.md`` 9), so one idle for longer than this is not reused.
POOL_SIZE = 8
POOL_IDLE_SECONDS = 30.0


def _not_serving(status: int, problem: dict[str, Any]) -> bool:
    """A 503 of a node that does not serve at all (a standby, or one shutting down), not of one that
    is busy: its connections are dropped, because behind one address for several nodes a kept
    connection stays with the node that refused."""
    kind = str(problem.get("type", "")).rsplit("/", 1)[-1]
    return status == 503 and problem.get("retryable") is True and kind in ("unavailable", "shutting-down")


def _alive(conn: http.client.HTTPConnection) -> bool:
    """Whether an idle connection is still open: nothing may be waiting on it (an idle connection
    that is readable has been closed by the server, or sent something it should not)."""
    sock = conn.sock
    if sock is None:
        return False
    try:
        with selectors.DefaultSelector() as sel:
            sel.register(sock, selectors.EVENT_READ)
            return not sel.select(0)
    except (OSError, ValueError):
        return False


class _Pool:
    """The idle keep-alive connections to one node, at most ``size`` of them, the most recently
    used first (``http.client`` connections: standard library only)."""

    def __init__(self, base: str, size: int, timeout: float, ctx: Any) -> None:
        u = urllib.parse.urlsplit(base)
        if u.scheme not in ("http", "https") or not u.hostname:
            raise ValueError(f"{base}: not an http(s) URL")
        self.https = u.scheme == "https"
        self.host = u.hostname
        self.port = u.port
        self.prefix = u.path.rstrip("/")
        self.size = size
        self.timeout = timeout
        self.ctx = ctx
        self._idle: list[tuple[http.client.HTTPConnection, float]] = []
        self._lock = threading.Lock()

    def take(self) -> tuple[http.client.HTTPConnection, bool]:
        """An idle connection that is still open (and ``True``), or a new one that is not
        connected yet (``False``)."""
        while True:
            with self._lock:
                if not self._idle:
                    break
                conn, since = self._idle.pop()
            if time.monotonic() - since <= POOL_IDLE_SECONDS and _alive(conn):
                return conn, True
            conn.close()
        if self.https:
            return http.client.HTTPSConnection(self.host, self.port, timeout=self.timeout, context=self.ctx), False
        return http.client.HTTPConnection(self.host, self.port, timeout=self.timeout), False

    def give(self, conn: http.client.HTTPConnection) -> None:
        """Keep a connection whose answer was read to its end, unless the pool is full or the
        server is closing it."""
        if conn.sock is not None:
            with self._lock:
                if len(self._idle) < self.size:
                    self._idle.append((conn, time.monotonic()))
                    return
        conn.close()

    def close(self) -> None:
        with self._lock:
            idle, self._idle = self._idle, []
        for conn, _ in idle:
            conn.close()


class _Stream:
    """The open answer of a request that is read as it comes (the events of a watch): iterate it,
    ``close()`` it or use it in ``with``. It has its own connection, which ``close()`` ends."""

    def __init__(self, resp: Any, conn: http.client.HTTPConnection | None = None) -> None:
        self._resp = resp
        self._conn = conn

    def __iter__(self) -> Iterator[bytes]:
        return cast(Iterator[bytes], iter(self._resp))

    def read(self, n: int = -1) -> bytes:
        return cast(bytes, self._resp.read(n))

    def close(self) -> None:
        self._resp.close()
        if self._conn is not None:
            self._conn.close()

    def __enter__(self) -> _Stream:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()


def _uses_proxy(base: str) -> bool:
    """Whether the environment (``https_proxy``, ``no_proxy``, ...) sends requests to this node
    through a proxy: ``urllib`` honours that, ``http.client`` does not, so such a node is reached
    through ``urllib`` (a connection per request) as before."""
    u = urllib.parse.urlsplit(base)
    return bool(u.scheme in urllib.request.getproxies() and u.hostname and not urllib.request.proxy_bypass(u.hostname))


class OliviaDbClient:
    """Client of the network API over HTTPS.

    Thread-safe: create one per process (per installation) and share it across threads. It keeps
    up to ``pool_size`` idle connections per node open (HTTP keep-alive, ``http.client``), so a
    request does not pay a TCP and TLS handshake each time and the server sees few connections;
    a connection that was idle for more than 30 s or that the server closed is not reused, and a
    request that never left is not counted as sent. ``close()`` (or ``with``) closes them; the
    next request after a server restart connects again, and with several nodes a refused
    connection or a retryable 503 moves the client to the primary (failover). A node that the
    environment's proxy settings (``https_proxy``) route through a proxy is reached through
    ``urllib``, one connection per request, as before. Redirects are not followed. Calls block the
    calling thread; from asyncio use ``asyncio.to_thread``. Under a web framework, one client per
    process is enough; for a service that makes many small requests the native protocol
    (``oliviadb.native``) is still faster, since it multiplexes requests on one connection."""

    def __init__(
        self,
        base_url: str | list[str],
        *,
        token: str | None = None,
        api_key: str | None = None,
        ca_file: str | None = None,
        timeout: float = 30.0,
        retries: int = 3,
        retry_for: float = RETRY_FOR,
        traceparent: str | TraceparentSource | None = None,
        pool_size: int = POOL_SIZE,
        on_request: RequestHooks = None,
        on_retry: Callable[[RetryEvent], None] | Sequence[Callable[[RetryEvent], None]] | None = None,
    ):
        """``base_url``: the server, or the nodes of a high-availability pair (all of them):
        a refused connection or a retryable 503 moves the client to the node the answer
        names as primary (``oliviadb-primary``), else to the next one. ``pool_size``: idle
        connections kept per node (0: a connection per request).

        A request that was not done is tried again for at least ``retry_for`` seconds (default
        15, longer than the 5.7 s a failover takes with the server's defaults: ``oliviadb-spec``
        and the server's ``ha.md``) and for at least ``retries`` rounds of the nodes, whichever
        ends later. ``retry_for=0`` leaves the count alone.

        ``traceparent``: a W3C ``traceparent`` string sent on every request, or a function asked
        for each request (``lambda: current_span_traceparent()``; ``None`` sends none), so that the
        server's spans are children of the caller's. ``on_request(RequestEvent)`` is called when
        each request ends (method, path, status, duration, the traceparent sent, the error).
        ``on_retry(RetryEvent)`` is called each time a request is sent again, before the wait."""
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
        self.retry_for = retry_for
        self.traceparent = traceparent
        self.on_request = on_request
        self.on_retry = on_retry
        self._warned_429 = False  # the first 429 is logged at WARNING, once (OliviaDB/oliviadb#319)
        self._tl = threading.local()
        self.ctx = client_context(ca_file) if ca_file else None
        self._closed = False
        self._pools: list[_Pool | None] = [
            None if pool_size <= 0 or _uses_proxy(b) else _Pool(b, pool_size, timeout, self.ctx) for b in self.bases
        ]

    def add_retry_listener(self, fn: Callable[[RetryEvent], None]) -> OliviaDbClient:
        """Another ``RetryEvent`` hook next to ``on_retry`` (OliviaDB/oliviadb#111)."""
        self.on_retry = _add_listener(self.on_retry, fn)  # type: ignore[arg-type,assignment]
        return self

    def remove_retry_listener(self, fn: Callable[[RetryEvent], None]) -> OliviaDbClient:
        self.on_retry = _remove_listener(self.on_retry, fn)  # type: ignore[arg-type]
        return self

    def add_listener(self, fn: Callable[[RequestEvent], None]) -> OliviaDbClient:
        """Another hook for ``RequestEvent``s next to ``on_request`` (OliviaDB/oliviadb#111): several
        listeners (a logger, a metrics counter, a tracer) each hear every request, in the order
        added; one that raises does not keep the others from hearing it. Returns the client."""
        self.on_request = _add_listener(self.on_request, fn)
        return self

    def remove_listener(self, fn: Callable[[RequestEvent], None]) -> OliviaDbClient:
        """Removes a hook added with ``add_listener`` (or the ``on_request`` one itself)."""
        self.on_request = _remove_listener(self.on_request, fn)
        return self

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
    ) -> _Stream: ...

    def _request(
        self,
        method: str,
        path: str,
        body: dict[str, Any] | None = None,
        headers: dict[str, str] | None = None,
        stream: bool = False,
        resend: bool | None = None,
    ) -> tuple[int, dict[str, Any]] | _Stream:
        """One request (see ``_request_inner``), reported to ``on_request`` when it ends."""
        if self.on_request is None and not _logging():
            return self._request_inner(method, path, body, headers, stream, resend)
        t0 = time.monotonic()
        # The source is asked once per request: the header is the one it gave, passed down.
        sent = headers["traceparent"] if headers and "traceparent" in headers else _traceparent_of(self.traceparent)
        if sent and not (headers and "traceparent" in headers):
            headers = {**(headers or {}), "traceparent": sent}
        status, err = 0, None
        try:
            r = self._request_inner(method, path, body, headers, stream, resend)
            status = 200 if isinstance(r, _Stream) else r[0]
            return r
        except OliviaDbError as e:
            status, err = e.status, e
            raise
        finally:
            _emit(
                self.on_request,
                RequestEvent(
                    "http",
                    method,
                    path,
                    status,
                    time.monotonic() - t0,
                    sent,
                    err,
                    getattr(self._tl, "attempts", 1),
                ),
            )

    def _request_inner(
        self,
        method: str,
        path: str,
        body: dict[str, Any] | None = None,
        headers: dict[str, str] | None = None,
        stream: bool = False,
        resend: bool | None = None,
    ) -> tuple[int, dict[str, Any]] | _Stream:
        """One request with the retry contract of the network API: an answer with ``retryable``
        was not done and goes again (at once to the node a 503 names as primary, else the next
        one, the same node after Retry-After); a request that could not be sent (no connection)
        goes to the next node; a request that was sent and got no answer (timeout, connection
        reset) goes again only when it is a read (a GET, or a ``POST`` route that only reads)
        or ``resend`` (a write that carries an idempotency key: ``remember`` with a
        ``step_id``); any other write ends as
        ``OutcomeUnknownError``. Transport failures are ``OliviaDbError``s, not ``OSError``s."""
        if self._closed:
            raise _unavailable("the client is closed")
        read = _is_read(method, path)
        again = read or bool(resend)
        data = json.dumps(body, ensure_ascii=False).encode() if body is not None else None
        h = {"Authorization": self.auth, "Accept": "application/json"}
        if data is not None:
            h["Content-Type"] = "application/json"
        tp = None if headers and "traceparent" in headers else _traceparent_of(self.traceparent)
        if tp:
            h["traceparent"] = tp
        h.update(headers or {})
        attempt = 0
        self._tl.attempts = 1
        # With several nodes every one gets its turn before the retries run out.
        budget = self.retries * len(self.bases)
        deadline = time.monotonic() + self.retry_for
        # A write that was sent once and got no answer may have been applied (and is sent again under
        # its key): whatever then ends the retries is an unknown outcome, not "not done" (#659).
        maybe_applied = False

        def may_retry() -> bool:
            # Failing over takes seconds: a count of attempts alone gave up before it was done.
            return attempt < budget or time.monotonic() < deadline

        while True:
            try:
                status, rh, raw = self._exchange(self.cur, method, path, data, h, stream, again)
                if stream and status < 400:
                    return cast(_Stream, raw)
                if status < 400:
                    return status, _object(cast(bytes, raw))
                body_bytes = cast(bytes, raw) if not stream else b""
                if stream:
                    body_bytes = cast(_Stream, raw).read()
                    cast(_Stream, raw).close()
                try:
                    problem = _object(body_bytes)
                except ValueError:
                    problem = {"type": "about:blank", "detail": body_bytes.decode(errors="replace"), "retryable": False}
                err = OliviaDbError.of(status, problem)
                pool = self._pools[self.cur]
                if pool is not None and _not_serving(status, problem):
                    # A load balancer picks the node per connection: the next try opens a new one.
                    pool.close()
                if err.retryable and may_retry():
                    attempt += 1
                    self._tl.attempts = attempt + 1
                    self._next(rh.get("oliviadb-primary"))
                    # A move to another node is tried at once; the same node after its Retry-After.
                    wait = 0.0
                    if status == 429 and not self._warned_429:
                        self._warned_429 = True
                        LOG.warning(
                            "%s %s: 429 rate-limited by the server (http_limits); waiting before sending again."
                            " Set http_limits on the server for a benchmark or an internal service.",
                            method,
                            path,
                        )
                    if len(self.bases) == 1 or attempt % len(self.bases) == 0:
                        exact = _header(rh, "retry-after-ms")
                        if exact is not None:
                            # The exact wait: Retry-After is whole seconds, at least 1 (OliviaDB/oliviadb#319).
                            wait = float(exact) / 1000.0
                        else:
                            wait = float(rh.get("Retry-After", "1") or 1) * max(1, attempt // len(self.bases))
                    _call_hooks(self.on_retry, RetryEvent("http", method, path, attempt, err, wait))
                    if wait:
                        time.sleep(wait)
                    continue
                if maybe_applied and isinstance(err, UnavailableError):
                    raise _outcome_unknown(f"{method} {path}: the first copy got no answer, then {err.detail}") from err
                raise err from None
            except (urllib.error.URLError, OSError, http.client.HTTPException) as e:
                sent = not _not_sent(e)
                if sent and not again:
                    raise _outcome_unknown(f"{method} {path}: no answer ({e})") from e
                if sent and not read:
                    maybe_applied = True
                # A node that is down, or a read that got no answer: the next node (only when
                # there is another).
                if len(self.bases) == 1 or not may_retry():
                    if maybe_applied:
                        raise _outcome_unknown(f"{method} {path}: no answer ({e})") from e
                    raise _unavailable(f"{method} {path}: {e}", tls=_is_tls_failure(e)) from e
                attempt += 1
                self._tl.attempts = attempt + 1
                self._next(None)
                wait = 0.2 * attempt if attempt % len(self.bases) == 0 else 0.0
                _call_hooks(self.on_retry, RetryEvent("http", method, path, attempt, e, wait))
                if wait:
                    time.sleep(wait)

    def _exchange(
        self,
        node: int,
        method: str,
        path: str,
        data: bytes | None,
        h: dict[str, str],
        stream: bool,
        again: bool,
    ) -> tuple[int, Any, bytes | _Stream]:
        """One HTTP exchange with node ``node``: the status, the headers and the body (read to its
        end, or for ``stream`` the open answer). A connection that is not new may have been closed
        by the server since it was last used: when that shows before any byte of the answer came
        and the request may be sent again (``again``: a read, or a write with an idempotency key),
        it goes once more on a new connection; any other write is never sent again here (it may
        have been applied: the caller's ``OutcomeUnknownError``)."""
        pool = self._pools[node]
        if pool is None:
            return self._exchange_urllib(self.bases[node], method, path, data, h, stream)
        resent = False
        while True:
            conn, reused = pool.take()
            try:
                if conn.sock is None:
                    try:
                        conn.connect()
                    except (OSError, http.client.HTTPException) as e:
                        raise _ConnectFailed(f"{pool.host}: {e}") from e
                if stream and conn.sock is not None:
                    conn.sock.settimeout(None)
                try:
                    conn.request(method, pool.prefix + path, body=data, headers=h)
                except (BrokenPipeError, ConnectionResetError) as sent_failed:
                    # A server that refuses a large body (413) answers and closes before the
                    # body is sent: the answer is there to read, and it says nothing was
                    # applied. Without one the failure stands (the request may have been applied).
                    if data is None:
                        raise
                    try:
                        resp = conn.getresponse()
                    except (OSError, http.client.HTTPException):
                        raise sent_failed from None
                else:
                    resp = conn.getresponse()
                if stream:
                    return resp.status, resp.headers, _Stream(resp, conn)
                body = resp.read()
            except BaseException as e:
                conn.close()
                stale = reused and isinstance(
                    e, (http.client.RemoteDisconnected, ConnectionResetError, BrokenPipeError)
                )
                if stale and again:
                    resent = True
                    continue
                if resent and method != "GET" and isinstance(e, _ConnectFailed):
                    # The first copy was written before the reset: a failed connect now does not make
                    # it "not sent" (#659).
                    raise _ResentFailed(f"the first copy got no answer and sending it again failed: {e}") from e
                raise
            pool.give(conn)
            return resp.status, resp.headers, body

    def _exchange_urllib(
        self, base: str, method: str, path: str, data: bytes | None, h: dict[str, str], stream: bool
    ) -> tuple[int, Any, bytes | _Stream]:
        """``_exchange`` through ``urllib``: a connection per request, the environment's proxies."""
        req = urllib.request.Request(base + path, data=data, method=method, headers=h)
        try:
            resp = cast(
                http.client.HTTPResponse,
                urllib.request.urlopen(req, timeout=None if stream else self.timeout, context=self.ctx),
            )
        except urllib.error.HTTPError as e:
            raw = e.read()
            e.close()
            return e.code, e.headers, raw
        if stream:
            return resp.status, resp.headers, _Stream(resp)
        with resp:
            return resp.status, resp.headers, resp.read()

    def close(self) -> None:
        """Ends the client: its idle connections are closed and later requests raise
        ``UnavailableError``. Also ``with OliviaDbClient(..) as c``."""
        self._closed = True
        for pool in self._pools:
            if pool is not None:
                pool.close()

    def __enter__(self) -> OliviaDbClient:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    def request(self, method: str, path: str, body: dict[str, Any] | None = None) -> dict[str, Any]:
        """Any route of the network API: ``path`` from ``/v1``, with its query, already encoded.
        The answer's JSON object; a failure raises OliviaDbError after the client's retries and
        failover. The typed models and queries (``oliviadb.dsl``) send their requests through it."""
        return self._request(method, path, body)[1]

    def find(
        self, type: str, by: Sequence[str], key: Sequence[str], params: Mapping[str, str] | None = None
    ) -> dict[str, Any]:
        """``GET /v1/find/{type}``: ask a node type (its path, ``Customer/Card``) by the value of the
        fields ``by``; the server chooses the index (no synchronous index of the type that starts
        with those fields: 422 ``no-index``, never a scan). The answer of a lookup, whose ``index``
        names the index used; ``params`` are those of a lookup (``limit``, ``after``, ``from``,
        ``to``, ``prefix``, ``count``)."""
        if not by or len(by) != len(key):
            raise ValueError("find: one value in key for each field in by")
        # Each key part is percent-encoded to join them (a comma inside one), and the whole value is
        # percent-encoded again as a query value, as the native protocol sends the first form.
        q = {
            **(params or {}),
            "by": ",".join(by),
            "key": ",".join(urllib.parse.quote(str(k), safe="") for k in key),
        }
        path = "/".join(urllib.parse.quote(s, safe="") for s in type.split("/"))
        query = "&".join(f"{k}={urllib.parse.quote(v, safe='')}" for k, v in q.items())
        return self.request("GET", f"/v1/find/{path}?{query}")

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
        thread_only: bool | None = None,
    ) -> dict[str, Any]:
        """Context for a query within a token budget: {"text", "pack", "items", "tokens", ...}.

        ``thread`` favours that thread's recent episodes; with ``thread_only=True`` only its
        episodes enter the pack (facts and digests carry no thread and are left out). A server
        older than 0.6.0 refuses ``thread_only`` (412, ``unknown argument thread_only``)."""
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
                "thread_only": thread_only,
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

    def add_alias(self, entity: str, alias: str) -> dict[str, Any]:
        """Make ``alias`` another name of ``entity`` (``POST /v1/admin/memory/aliases``, admin; the
        entity is created when new). An alias that already names another entity is refused (409)."""
        return self._post("/v1/admin/memory/aliases", {"entity": entity, "alias": alias})

    def remove_alias(self, entity: str, alias: str) -> dict[str, Any]:
        """Take ``alias`` off ``entity`` again (admin): matching never joins it to that entity again,
        facts already written under it stay with the entity, and the entity's own name is refused."""
        return self._post("/v1/admin/memory/aliases/remove", {"entity": entity, "alias": alias})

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
        expected_revision: int | str | None = None,
    ) -> dict[str, Any]:
        """Write a document; returns {"revision", "version"} (the document's counter, under its new
        name and the deprecated one). ``expected_revision=0``: only if absent. ``expected_version`` is
        the deprecated name of ``expected_revision``; giving both is an error."""
        if expected_revision is not None and expected_version is not None:
            raise ValueError("give expected_revision or its deprecated alias expected_version, not both")
        if expected_version is not None:
            warnings.warn(
                "state_put(expected_version=) is deprecated: use expected_revision=", DeprecationWarning, stacklevel=2
            )
        return self._post(
            "/v1/state/put",
            {
                "namespace": list(namespace),
                "key": key,
                "value": value,
                "ttl_ms": ttl_ms,
                "expected_revision": expected_revision if expected_revision is not None else expected_version,
                "index": index,
                "vector": vector,
                "visibility": visibility,
            },
        )

    def state_put_many(
        self, namespace: list[str], items: list[dict[str, Any]], visibility: str | None = None
    ) -> list[dict[str, Any]]:
        """Write up to 1000 documents of one namespace in one transaction: all are stored or none
        (a server of 0.6.4 or later; an earlier one answers 422 ``unknown argument``). Each item is
        ``{"key": ..., "value": ..., "ttl_ms": ..., "index": ..., "vector": ...}``; an item without a
        ``key`` is appended under a fresh increasing key, as :meth:`state_append` does. Returns
        ``[{"key", "version"}, ...]`` in the order given."""
        return cast(
            "list[dict[str, Any]]",
            self._post("/v1/state/put", {"namespace": list(namespace), "items": list(items), "visibility": visibility})[
                "items"
            ],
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

    def state_get_many(self, namespace: list[str], keys: list[str]) -> list[dict[str, Any] | None]:
        """The documents at ``keys`` of one namespace, one entry per key in the order given (``None``
        where there is none): one request per 100 keys (``POST /v1/state/get_many``, 0.6.0 and later;
        the server refuses 0 and more than 100 keys per request, so the client splits). A server
        without the route (404 or 405: the route itself never answers 404) is read key by key, and
        the refusal is paid once per client."""
        if not keys:
            return []
        if not getattr(self, "_no_get_many", False):
            out: list[dict[str, Any] | None] = []
            try:
                for i in range(0, len(keys), 100):
                    r = self._post("/v1/state/get_many", {"namespace": list(namespace), "keys": keys[i : i + 100]})
                    out.extend(r["items"])
                return out
            except OliviaDbError as e:
                if e.status not in (404, 405):
                    raise
                self._no_get_many = True
        return [self.state_get(namespace, k) for k in keys]

    def state_delete(self, namespace: list[str], key: str | None = None, prefix: bool = False) -> int:
        r = self._post("/v1/state/delete", {"namespace": list(namespace), "key": key, "prefix": prefix or None})
        return int(r["deleted"])

    def state_clear(self, namespace: list[str]) -> int:
        """Delete every document of this namespace and of no other: ``state_delete(..., prefix=True)``
        also deletes the namespaces below it (a store whose root is nested in this one). One request
        and all or nothing on a server that takes ``all`` (0.6.4 and later); returns how many were
        deleted. A server that refuses the argument (422, ``unknown argument``) gets one request per
        document instead, which is not atomic."""
        try:
            return int(self._post("/v1/state/delete", {"namespace": list(namespace), "all": True})["deleted"])
        except OliviaDbError as e:
            if not (e.status == 422 and "unknown argument" in str(e)):
                raise
        keys = [i["key"] for i in self.iter_state_list(namespace)]
        return sum(self.state_delete(namespace, k) for k in keys)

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
        min_score: float | None = None,
        only_matches: bool | None = None,
        lexical: bool | None = None,
    ) -> list[dict[str, Any]]:
        """semantic=True ranks a text query by the server embedder's cosine only; ``lexical=True`` by
        the BM25 of its words only (statistics over all of the caller's state, not over
        ``namespace_prefix``: a score changes when other namespaces grow, so tune ``min_score`` with
        that in mind; 0.6.0 and later). ``only_matches``
        leaves out documents that do not match the query (a text query: share no word with it;
        ``semantic`` or a vector: a cosine that is not positive); ``min_score`` leaves out
        documents scoring below it (scale: about 0.01 to 0.05 for a text query, the cosine with
        ``semantic`` or a vector). One page; all hits: :meth:`iter_state_search`."""
        r = self.state_search_page(
            namespace_prefix, query, vector, filter, limit, offset, semantic, after, min_score, only_matches, lexical
        )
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
        min_score: float | None = None,
        only_matches: bool | None = None,
        lexical: bool | None = None,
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
                "min_score": min_score,
                "only_matches": only_matches,
                "lexical": lexical,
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
        min_score: float | None = None,
        only_matches: bool | None = None,
        lexical: bool | None = None,
    ) -> Iterator[dict[str, Any]]:
        """Every hit of a search, in its order, following the server's cursors."""
        yield from _follow(
            lambda after: self.state_search_page(
                namespace_prefix, query, vector, filter, page, 0, semantic, after, min_score, only_matches, lexical
            ),
            "items",
            page,
        )

    # ---- watches -----------------------------------------------------------------

    def watch(self, entities: list[str] | None = None, paths: list[str] | None = None) -> str:
        """Create a watch on memory entities or layer-1 paths; returns its id."""
        return str(self._post("/v1/watches", {"entities": entities, "paths": paths})["id"])

    def watch_read(self, watch_id: str) -> dict[str, Any]:
        return self._request("GET", f"/v1/watches/{urllib.parse.quote(watch_id)}")[1]

    def change_stream(self, paths: list[str], start: str = "now", wait: float = STARTED_WAIT) -> ChangeEvents:
        """The change stream under ``paths`` as server-sent events (``GET /v1/changes``), opened now:
        it returns when the server has fixed the stream's start (its ``started`` event), so a write
        made after this returns is on the stream; ``start_position`` is that start. A server older
        than 0.6 sends no such event and nothing until the first change: after ``wait`` seconds the
        stream is returned with ``start_position`` ``None`` (``start_confirmed`` false) and a write made
        right after may fall before the start."""
        q = urllib.parse.urlencode([("path", p) for p in paths] + [("from", start)])
        resp = self._request("GET", f"/v1/changes?{q}", headers={"Accept": "text/event-stream"}, stream=True)
        return ChangeEvents(resp, wait)

    def events(self, watch_id: str, last_event_id: str | None = None) -> Generator[Event, None, None]:
        """Server-sent events of a watch, as they come (a blocking generator: ``close()`` it to
        end the stream). It waits for the next event without a time limit and does not connect
        again after a dropped connection: call ``events`` again with ``last_event_id`` set to the
        id of the last event you handled."""
        h = {"Accept": "text/event-stream"}
        if last_event_id is not None:
            h["Last-Event-ID"] = last_event_id
        resp = self._request("GET", f"/v1/watches/{urllib.parse.quote(watch_id)}/events", headers=h, stream=True)
        with resp:
            eid: str | None = None
            event = "message"
            data: list[str] = []
            for raw in resp:
                line = raw.decode().rstrip("\r\n")
                if not line:
                    if data:
                        if event == "error":
                            raise _stream_error("\n".join(data))
                        yield Event(eid or "", json.loads("\n".join(data)))
                    eid, event, data = None, "message", []
                elif line.startswith("event:"):
                    event = line[6:].strip()
                elif line.startswith("id:"):
                    eid = line[3:].strip()
                elif line.startswith("data:"):
                    data.append(line[5:].strip())
