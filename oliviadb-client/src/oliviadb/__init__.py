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
import ipaddress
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
from typing import TYPE_CHECKING, Any, Literal, cast, overload

from ._tls import client_context
from ._token import Token, TokenSource
from .txnid import CAPABILITY, is_write, new_txn_id, op_paths, txn_route

__all__ = [
    "UNSET",
    "AuthenticationError",
    "ChangeEvents",
    "ConditionFailedError",
    "ConflictError",
    "ConnectionClosedError",
    "DuplicateKeyError",
    "Event",
    "ForbiddenError",
    "GoneError",
    "IdempotencyConflictError",
    "IntegrityError",
    "InvalidRequestError",
    "NotFoundError",
    "NotSupportedError",
    "NotYetVisibleError",
    "OliviaDbClient",
    "OliviaDbError",
    "OutcomeUnknownError",
    "PreconditionFailedError",
    "RateLimitedError",
    "ReconnectEvent",
    "ReferencedError",
    "RequestEvent",
    "RetryEvent",
    "StaleRecordError",
    "TooLargeError",
    "TraceparentSource",
    "UnavailableError",
    "UniqueViolationError",
    "new_traceparent",
    "new_txn_id",
    "otel_traceparent",
    "path_template",
    "txn_route",
]


if TYPE_CHECKING:
    from .dsl import UNSET


def __getattr__(name: str) -> Any:
    # ``UNSET`` is the generated patches' "leave it" (OliviaDB/oliviadb#329); ``dsl`` imports this module.
    if name == "UNSET":
        from .dsl import UNSET

        return UNSET
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


__version__ = "0.7.1"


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
        """The request path with every key replaced by ``{key}`` (safe for metric labels and span names)."""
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
    segments stay and the rest is ``{...}``. The query string is dropped.

    >>> path_template("/v1/aggregates/Customer/C1/Account/A2?as_of=10")
    '/v1/aggregates/Customer/{key}/Account/{key}'
    """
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


def _refuse_rewritten(path: str) -> None:
    """A path a URL does not carry as written is not sent: a ``#`` starts a fragment, a tab or a line
    break is dropped and a space at the end is cut, so the request would reach another node than the
    one named. A key with such a character is percent-encoded, as the typed calls do."""
    if any(c in path for c in "#\t\r\n") or (path and path[-1] <= " "):
        raise ValueError(
            f"{path_template(path)}: a '#', a tab, a line break or a space at the end cannot be sent "
            "in a URL; percent-encode it"
        )


_CLEAR_WARNED: set[str] = set()


def _warn_clear_text(host: str) -> None:
    """Says once per host that the credential goes unencrypted, unless it stays on this machine."""
    h = host.strip("[]").lower()
    try:
        local = ipaddress.ip_address(h).is_loopback
    except ValueError:
        local = h == "localhost" or h.endswith(".localhost")
    # `.invalid` never resolves (RFC 2606): the host of the in-process client, which sends nothing.
    if local or h in _CLEAR_WARNED or h == "embedded.invalid":
        return
    _CLEAR_WARNED.add(h)
    LOG.warning(
        "the connection to %s is not encrypted: the API key or token and the data can be read "
        "on the way; use https:// (native protocol: connect_tls)",
        host,
    )


def _emit(hook: Any, ev: RequestEvent) -> None:
    if _logging() or (ev.error is not None and LOG.isEnabledFor(logging.WARNING)):
        with contextlib.suppress(Exception):
            LOG.log(
                logging.WARNING if ev.error is not None else logging.DEBUG,
                "%s %s %s -> %s in %.1f ms%s",
                ev.protocol,
                ev.method,
                path_template(ev.path) if ev.error is not None else ev.path,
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
    ``AuthenticationError`` (401), ``InvalidRequestError``, ``UnavailableError`` (not done:
    sending it again is safe) and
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
            # Even when the server marks 504 retryable (REMEMBER with step_id), the write may
            # have committed: it stays OutcomeUnknownError with retryable=True (#1230).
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
            cls = PositionExpired if reason == "position-expired" else GoneError
        elif status == 401:
            cls = AuthenticationError
        elif status == 403:
            cls = ForbiddenError
        elif status in (400, 422):
            cls = InvalidRequestError
        elif status == 413:
            cls = TooLargeError
        elif status == 429:
            cls = RateLimitedError
        elif status == 503:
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
    """404: no such node, index entry or route.

    >>> err = OliviaDbError.of(404, {"type": "not-found", "detail": "no such node"})
    >>> isinstance(err, NotFoundError) and err.status == 404
    True
    """


class ConflictError(OliviaDbError):
    """409: the node exists already, a unique index holds the key, a reference blocks the delete."""

    @property
    def conflicts(self) -> list[dict[str, Any]]:
        """Every ``exists`` and ``unique-index`` conflict of the refused transaction (``op_index``,
        ``reason``, ``path``, ``existing``, ``index``), in the order of its operations, at most 32; empty
        when the server does not send them (spec ``native-protocol.md`` 4.11, ``errors.conflicts``)."""
        v = self.problem.get("conflicts")
        return [x for x in v if isinstance(x, dict)] if isinstance(v, list) else []

    @property
    def expected_revision(self) -> int | None:
        """On a version conflict of a state write: the revision the write named."""
        return self._revision("expected_revision")

    @property
    def actual_revision(self) -> int | None:
        """On a version conflict of a state write: the revision the document has."""
        return self._revision("actual_revision")

    def _revision(self, member: str) -> int | None:
        # The server writes it as a decimal string, like every 64-bit member of a problem.
        v = self.problem.get(member)
        return int(v) if isinstance(v, str) and v.isascii() and v.isdigit() else None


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


class PositionExpired(GoneError):
    """A change stream's position is older than the changes the server keeps (spec ``sdk-dsl.md`` 8):
    the changes after it are gone, so read the current data again and open a new stream.
    ``position`` is the one refused, ``oldest_position`` the oldest the server accepts (``None``
    from a server older than 0.7)."""

    @property
    def position(self) -> str | None:
        p = self.problem.get("position")
        return p if isinstance(p, str) else None

    @property
    def oldest_position(self) -> str | None:
        p = self.problem.get("oldest_position")
        return p if isinstance(p, str) else None


class ForbiddenError(OliviaDbError):
    """403: no grant covers the request."""


class AuthenticationError(OliviaDbError):
    """401: the credential does not authenticate. Sending it again fails again."""


class InvalidRequestError(OliviaDbError):
    """400 or 422: the request is not valid."""


class NotSupportedError(InvalidRequestError):
    """The server is older than the call needs; nothing was written."""


class UnavailableError(OliviaDbError):
    """429 or 503, or a request that never left (no connection): not done, sending it again is safe. A
    request that was sent and got no answer is never this: it is ``OutcomeUnknownError``, also a transaction
    under an idempotency key (it is safe to send again under its key, but the first copy may have
    committed, OliviaDB/oliviadb#659)."""


class ConnectionClosedError(UnavailableError):
    """This client or connection is closed: no later request on it can succeed, so ``retryable`` is
    false. The request was not done. Connect again, or use ``ReconnectingNativeClient`` /
    ``ReconnectingAsyncNativeClient``, which do that themselves."""


class RateLimitedError(UnavailableError):
    """429: the server's rate limit; the request was not done."""


class TooLargeError(OliviaDbError):
    """413: the request or the transaction is larger than allowed (``limit``); nothing was written."""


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

    #: The condition of a version 2 write that did not hold, as sent (set by ``oliviadb.v2.Db``).
    failed_condition: Mapping[str, Any] | None = None

    def failed(self, condition: Any) -> bool:
        """Whether ``condition`` (a ``v2.Condition``) is the one of the version 2 write that did not hold:
        matched by what it says, so the application keeps a condition as a value and writes no name
        (OliviaDB/oliviadb#321)."""
        return self.failed_condition is not None and self.failed_condition == condition.wire()


class OutcomeUnknownError(OliviaDbError):
    """504, or a write that was sent and whose answer did not come (timeout, connection lost): it may
    or may not have been applied. Read before sending it again, or ask with :attr:`txn_id`.

    >>> err = OliviaDbError.of(504, {"type": "timeout", "detail": "timed out"})
    >>> isinstance(err, OutcomeUnknownError)
    True
    """

    @property
    def txn_id(self) -> str | None:
        """The write's transaction handle (capability ``txn.id``): ``outcome(txn_id)`` says what
        became of it."""
        v = self.problem.get("txn_id")
        return v if isinstance(v, str) else None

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


def _committed_unreadable(error: Exception, version: object) -> Exception:
    """What the value of a committed write raises when it cannot be read: the decode error's type,
    with a text that says the write is done."""
    at = f" at version {version}" if version else ""
    text = f"the change is committed{at} and must not be repeated; its returned value cannot be read: {error}"
    try:
        told = type(error)(text)
    except Exception:  # a type that is not made from a message
        told = RuntimeError(text)
    told.__cause__ = error
    return told


class _Batch:
    """The transactions of one batch of operations (``a`` to ``b``), one after another. The default
    profile's ``txn scope aggregate`` refuses a transaction that writes two aggregate records (403,
    nothing applied; OliviaDB/oliviadb#269): ``done`` then splits it into one transaction for each
    run of the same root and sets ``by_root[0]``, so that later batches are cut that way at once.
    A 413 ``txn-too-large`` or ``body-too-large`` splits it in halves.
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
        # A transaction above the profile's bound (413 ``txn-too-large``; OliviaDB/oliviadb#269) or a
        # request above the server's size limit (413 ``body-too-large``; #1122) applied nothing and
        # is sent again in halves, down to one operation, which then fails.
        if (
            isinstance(err, OliviaDbError)
            and e - s > 1
            and err.status == 413
            and str(err.type).endswith(("txn-too-large", "body-too-large"))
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


def _final_failure(e: BaseException | None) -> bool:
    """A failure of the connection that the same request would meet again (spec
    ``transport-errors.md``): a certificate, or a peer that does not speak TLS."""
    while e is not None:
        if isinstance(e, ssl.SSLError):
            return not isinstance(e, (ssl.SSLEOFError, ssl.SSLZeroReturnError, ssl.SSLSyscallError))
        if isinstance(e, ssl.CertificateError):
            return True
        e = getattr(e, "reason", None) if isinstance(e, urllib.error.URLError) else e.__cause__ or e.__context__
        if not isinstance(e, BaseException):
            return False
    return False


def _address(base: str) -> str:
    """``host:port`` of a base URL, for the text of an error."""
    u = urllib.parse.urlsplit(base)
    host = u.hostname or ""
    host = f"[{host}]" if ":" in host else host
    return f"{host}:{u.port or (443 if u.scheme == 'https' else 80)}"


def _unavailable(detail: str, tls: bool = False, retryable: bool = True) -> UnavailableError:
    if tls:
        detail = f"{detail} (the request did not reach the server: its certificate is not trusted; pass ca_file=)"
    return UnavailableError(503, {"type": "unavailable", "detail": detail, "retryable": retryable and not tls})


def _closed(detail: str) -> ConnectionClosedError:
    return ConnectionClosedError(503, {"type": "unavailable", "detail": detail, "retryable": False})


def _outcome_unknown(detail: str) -> OutcomeUnknownError:
    return OutcomeUnknownError(
        504,
        {
            "type": "outcome-unknown",
            "detail": f"{detail}; the request may have been applied: read before you write again",
            "retryable": False,
        },
    )


_TXN_ID_HEADER = "OliviaDB-Txn-Id"
_NO_TXN_ID = {"type": "not-supported", "detail": "the server has no transaction handles (capability txn.id)"}
#: The longest a write waits for the capabilities, and how long no answer is remembered.
_CAPS_TIMEOUT = 2.0
_CAPS_RETRY_AFTER = 30.0


class _Handle:
    """The transaction handle of one call: the caller's, or one made when a node first takes it."""

    def __init__(self, value: str | None, one_node: str | None) -> None:
        self.value, self.given, self.one_node = value, value is not None, one_node
        self.sent = False  # whether the last attempt carried it

    def attach(
        self, body: dict[str, Any] | None, data: bytes | None, h: dict[str, str]
    ) -> tuple[bytes | None, dict[str, str]]:
        if self.value is None:
            self.value = new_txn_id(*(op_paths(body) if self.one_node is None else [self.one_node]))
        if self.one_node is not None:
            return data, {**h, _TXN_ID_HEADER: self.value}
        if self.given:
            return data, h
        return json.dumps({**(body or {}), "txn_id": self.value}, ensure_ascii=False).encode(), h


def _handle_of(method: str, path: str, body: dict[str, Any] | None, headers: dict[str, str] | None) -> _Handle | None:
    """The handle a request takes: the caller's (also for a lookup), a fresh one for a write without an
    idempotency key, else none."""
    write = is_write(method, path)
    one_node = path.split("?")[0][len("/v1/aggregates/") :] if write and path != "/v1/txn" else None
    given = (headers or {}).get(_TXN_ID_HEADER) if one_node is not None else (body or {}).get("txn_id")
    if given is not None:
        return _Handle(given, one_node)
    keyed = (body or {}).get("idempotency_key") or any(k.lower() == "idempotency-key" for k in headers or {})
    if not write or keyed or (body or {}).get("lookup"):
        return None
    return _Handle(None, one_node)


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
        # The Mem0-compatible searches and listings (`POST /v1/memories/` adds: not one of them).
        "/v2/memories/",
        "/v2/memories/search/",
        "/v3/memories/",
        "/v3/memories/search/",
    }
)


def _levels(namespace: list[str], name: str = "namespace") -> list[str]:
    """A copy of a namespace. A plain string is refused: it would become one level per character
    (OliviaDB/oliviadb#1011), a namespace the program never reads again."""
    if isinstance(namespace, (str, bytes)):
        raise TypeError(f"{name} is a list of strings, e.g. [{namespace!r}], not {type(namespace).__name__}")
    return list(namespace)


def _is_read(method: str, path: str) -> bool:
    """Whether a request cannot change anything, so that one whose answer was lost is sent again."""
    if method == "GET":
        return True
    p = path.split("?", 1)[0]
    return method == "POST" and (p in _READ_POSTS or p.startswith(("/v1/search/", "/v1/vector-search/")))


def _before_tls(e: BaseException) -> bool:
    """A connect that failed before TLS began: no such host, refused, no route."""
    return isinstance(e, (socket.gaierror, ConnectionRefusedError)) or (
        isinstance(e, OSError) and e.errno in (errno.EHOSTUNREACH, errno.ENETUNREACH)
    )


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


#: The problem of a change stream whose connection ended without the server's word.
_DROPPED = json.dumps(
    {
        "type": "unavailable",
        "status": 503,
        "retryable": True,
        "detail": "the change stream was dropped: open it again from the last position",
    }
)


def _lines(resp: Any) -> Iterator[bytes]:
    """The lines of a stream as they come. ``read1`` raises for a connection that ended inside the
    answer; iterating the response would take it for the end (OliviaDB/oliviadb#1167)."""
    rest = b""
    while True:
        try:
            chunk = resp.read1(65536)
        except (OSError, http.client.HTTPException) as e:
            raise _stream_error(_DROPPED) from e
        if not chunk:
            return
        *whole, rest = (rest + chunk).split(b"\n")
        yield from whole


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
    authenticates) raises that problem; open it again after the last position when it is retryable.

    A change stream never ends by itself: a connection that is lost, or closed by anything but
    ``close()``, raises a retryable ``UnavailableError``. Iteration ends only after ``close()``, or
    after the problem was raised."""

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
        except Exception:  # a dropped connection: the same as one that ended, below
            pass
        if not self._closed:
            # A change stream never ends by itself (OliviaDB/oliviadb#1167).
            self._q.put(("", "error", _DROPPED))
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


def _redirected(status: int, location: str | None) -> dict[str, Any]:
    """The problem of a redirect: the client does not follow one, so the server did not answer."""
    to = f"to {location}" if location else "without a Location"
    detail = f"HTTP {status}: a redirect {to} is not followed; give the client the server's own address"
    return {"type": "about:blank", "title": "redirect", "status": status, "detail": detail, "retryable": False}


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    """``urllib`` follows a redirect by default, and turns a POST into a GET without its body."""

    def redirect_request(self, *args: Any, **kwargs: Any) -> None:
        return None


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
        # Python 3.10 takes read(-1) as "to the end of the connection", not of the answer.
        return cast(bytes, self._resp.read(None if n < 0 else n))

    def read1(self, n: int) -> bytes:
        return cast(bytes, self._resp.read1(n))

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
        token: Token | None = None,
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
        """``token``: the OAuth token, or a function that gives it (OliviaDB/oliviadb#1153): asked again
        shortly before the token's ``exp`` and after a 401, once for all threads; a refused request is
        sent once more if the function then gives another token. A blocking function: under
        ``AsyncDb`` it runs on the thread of the request.

        ``base_url``: the server, or the nodes of a high-availability pair (all of them):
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
        for u in self.bases:
            parsed = urllib.parse.urlsplit(u)
            if parsed.scheme == "http" and parsed.hostname:
                _warn_clear_text(parsed.hostname)
        self.cur = 0
        self._tokens = TokenSource(token) if callable(token) else None
        self._credential = f"Bearer {token}" if token is not None else f"Token {api_key}"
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
        # Whether each node has ``txn.id``: the answer (None: none came) and until when it holds.
        self._caps: dict[int, tuple[bool | None, float]] = {}
        self._caps_lock = threading.Lock()
        self._pools: list[_Pool | None] = [
            None if pool_size <= 0 or _uses_proxy(b) else _Pool(b, pool_size, timeout, self.ctx) for b in self.bases
        ]

    @property
    def auth(self) -> str:
        """The ``Authorization`` header of the next request."""
        return self._credential if self._tokens is None else f"Bearer {self._tokens.get()}"

    @property
    def _renews_token(self) -> bool:
        return self._tokens is not None

    def add_retry_listener(self, fn: Callable[[RetryEvent], None]) -> OliviaDbClient:
        """Another ``RetryEvent`` hook next to ``on_retry`` (OliviaDB/oliviadb#111)."""
        self.on_retry = _add_listener(self.on_retry, fn)  # type: ignore[arg-type,assignment]
        return self

    def remove_retry_listener(self, fn: Callable[[RetryEvent], None]) -> OliviaDbClient:
        """Remove a retry listener previously added with :meth:`add_retry_listener` (or ``on_retry``).
        Returns the client."""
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
        """One request (see ``_request_inner``), reported to ``on_request`` when it ends. A write gets a
        transaction handle (:mod:`oliviadb.txnid`), which every resend of it carries."""
        _refuse_rewritten(path)
        txn = _handle_of(method, path, body, headers)
        try:
            return self._reported(method, path, body, headers, stream, resend, txn)
        except OutcomeUnknownError as e:
            if txn is not None and txn.sent and txn.value is not None:
                e.problem.setdefault("txn_id", txn.value)
            raise

    def _node_txn_ids(self, node: int) -> bool | None:
        """Whether node ``node`` has ``txn.id`` (``GET /v1/capabilities``, spec 4.15), None when it could
        not be learnt. One request for all the writes that run at once, a short one, never an error: the
        answer is kept until a request to the node fails on the way; a request without one, 30 s."""
        known = self._caps.get(node)
        if known is not None and time.monotonic() < known[1]:
            return known[0]
        with self._caps_lock:
            known = self._caps.get(node)
            if known is not None and time.monotonic() < known[1]:
                return known[0]
            has: bool | None = None
            keep = _CAPS_RETRY_AFTER
            try:
                wait = min(_CAPS_TIMEOUT, self.timeout)
                for last in (False, True):
                    auth = self.auth
                    h = {"Authorization": auth, "Accept": "application/json"}
                    status, _, raw = self._exchange(node, "GET", "/v1/capabilities", None, h, False, True, wait)
                    if status != 401 or last or not self._renewed(auth):
                        break
                if status == 200:
                    features = _object(cast(bytes, raw)).get("features")
                    has = isinstance(features, list) and CAPABILITY in features
                elif 400 <= status < 500 and status != 429 and not (status == 401 and self._tokens):
                    has = False
                if has is not None:
                    keep = float("inf")
            except (urllib.error.URLError, OSError, http.client.HTTPException, ValueError):
                pass
            self._caps[node] = (has, time.monotonic() + keep)
            return has

    def outcome(self, txn_id: str) -> dict[str, Any]:
        """What became of the write with this handle (spec ``native-protocol.md`` 4.15): ``state``
        ``committed`` (with ``results``, ``version``), ``refused`` (with ``problem``) or ``never``.
        ``never`` closes the handle: a first request still on its way is then refused. A ``ConflictError``
        that is retryable (``in-progress``), a 503 or a 504 is no outcome: ask again."""
        return self._request("POST", "/v1/txn", {"lookup": True, "txn_id": txn_id}, resend=True)[1]

    def _reported(
        self,
        method: str,
        path: str,
        body: dict[str, Any] | None,
        headers: dict[str, str] | None,
        stream: bool,
        resend: bool | None,
        txn: _Handle | None,
    ) -> tuple[int, dict[str, Any]] | _Stream:
        if self.on_request is None and not _logging():
            return self._request_inner(method, path, body, headers, stream, resend, txn)
        t0 = time.monotonic()
        # The source is asked once per request: the header is the one it gave, passed down.
        sent = headers["traceparent"] if headers and "traceparent" in headers else _traceparent_of(self.traceparent)
        if sent and not (headers and "traceparent" in headers):
            headers = {**(headers or {}), "traceparent": sent}
        status, err = 0, None
        try:
            r = self._request_inner(method, path, body, headers, stream, resend, txn)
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
        txn: _Handle | None = None,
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
            raise _closed("the client is closed")
        read = _is_read(method, path)
        again = read or bool(resend)
        data = json.dumps(body, ensure_ascii=False).encode() if body is not None else None
        auth = self.auth
        h = {"Authorization": auth, "Accept": "application/json"}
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
        # A write that was sent once and got no answer or 504 outcome-unknown may have been applied
        # (and is sent again under its key): whatever then ends the retries is an unknown outcome,
        # not "not done" (#659, #1230).
        first_unknown: str | None = None
        renewed = False  # a 401 was followed by another token once
        #: The nodes whose connection failed in this request, and the failure that the same request
        #: would meet again (a certificate): after one, each other node is tried once (spec 2.1).
        failed_at: set[int] = set()
        final_error: tuple[str, BaseException] | None = None

        def may_retry() -> bool:
            # Failing over takes seconds: a count of attempts alone gave up before it was done.
            return attempt < budget or time.monotonic() < deadline

        while True:
            if self._tokens is not None and attempt:
                h["Authorization"] = auth = self.auth
            sent_data, sent_h = data, h
            if txn is not None:
                # Per node: a node without the capability never gets the handle (spec 4.15).
                has = self._node_txn_ids(self.cur)
                txn.sent = bool(has)
                if has:
                    sent_data, sent_h = txn.attach(body, data, h)
                elif txn.given and has is None:
                    raise _unavailable(
                        f"{method} {path_template(path)}: not sent: the server's capabilities did not come"
                    )
                elif txn.given:
                    raise NotSupportedError(422, dict(_NO_TXN_ID))
            try:
                status, rh, raw = self._exchange(self.cur, method, path, sent_data, sent_h, stream, again)
                if stream and 200 <= status < 300:
                    return cast(_Stream, raw)
                if 200 <= status < 300:
                    try:
                        return status, _object(cast(bytes, raw))
                    except ValueError as e:
                        if read:
                            raise
                        # The server took the write; what it did cannot be told from this answer.
                        raise _outcome_unknown(
                            f"{method} {path_template(path)}: the answer cannot be read ({e})"
                        ) from e
                body_bytes = cast(bytes, raw) if not stream else b""
                if stream:
                    body_bytes = cast(_Stream, raw).read()
                    cast(_Stream, raw).close()
                try:
                    problem = _object(body_bytes)
                except ValueError:
                    problem = {"type": "about:blank", "detail": body_bytes.decode(errors="replace"), "retryable": False}
                if 300 <= status < 400:
                    problem = _redirected(status, rh.get("Location"))
                err = OliviaDbError.of(status, problem)
                # A 401 is answered before any work: the same request goes again with a new token.
                try:
                    other = status == 401 and not renewed and self._renewed(auth)
                except Exception as e:
                    if first_unknown is not None:  # the first copy may have been applied
                        raise _outcome_unknown(
                            f"{method} {path_template(path)}: {first_unknown}, then no token ({e})"
                        ) from e
                    raise
                if other:
                    renewed = True
                    h["Authorization"] = auth = self.auth
                    _call_hooks(self.on_retry, RetryEvent("http", method, path, attempt + 1, err, 0.0))
                    continue
                if isinstance(err, OutcomeUnknownError) and not read and first_unknown is None:
                    first_unknown = f"the first copy answered {status} ({err.detail})"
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
                if (
                    first_unknown is not None
                    and not isinstance(err, OutcomeUnknownError)
                    and (isinstance(err, (UnavailableError, AuthenticationError)) or err.retryable)
                ):
                    raise _outcome_unknown(
                        f"{method} {path_template(path)}: {first_unknown}, then {err.detail}"
                    ) from err
                raise err from None
            except (urllib.error.URLError, OSError, http.client.HTTPException) as e:
                self._caps.pop(self.cur, None)  # asked again on the next connection
                sent = not _not_sent(e)
                where = f"{method} {path_template(path)}: {_address(self.bases[self.cur])}"
                if sent and not again:
                    raise _outcome_unknown(f"{where}: no answer ({e})") from e
                if sent and not read and first_unknown is None:
                    first_unknown = "the first copy got no answer"
                # A node that is down, or a read that got no answer: the next node, or the same
                # one after a pause (one address may stand for a pair, or a server that restarts).
                final = _final_failure(e)
                failed_at.add(self.cur)
                if final:
                    final_error = where, e
                if len(failed_at) >= len(self.bases) if final_error else not may_retry():
                    if first_unknown is not None:
                        raise _outcome_unknown(f"{where}: {first_unknown}, then {e}") from e
                    at, cause = final_error or (where, e)
                    tls = _is_tls_failure(cause)
                    raise _unavailable(f"{at}: {cause}", tls=tls, retryable=final_error is None) from cause
                attempt += 1
                self._tl.attempts = attempt + 1
                self._next(None)
                wait = min(0.2 * attempt, 1.0) if not final_error and attempt % len(self.bases) == 0 else 0.0
                _call_hooks(self.on_retry, RetryEvent("http", method, path, attempt, e, wait))
                if wait:
                    time.sleep(wait)

    def _renewed(self, refused: str) -> bool:
        """After a 401 to a request that carried ``refused``: whether there is another token now."""
        if self._tokens is None:
            return False
        self._tokens.rejected(refused.removeprefix("Bearer "))
        return self.auth != refused

    def _exchange(
        self,
        node: int,
        method: str,
        path: str,
        data: bytes | None,
        h: dict[str, str],
        stream: bool,
        again: bool,
        timeout: float | None = None,
    ) -> tuple[int, Any, bytes | _Stream]:
        """One HTTP exchange with node ``node``: the status, the headers and the body (read to its
        end, or for ``stream`` the open answer). A connection that is not new may have been closed
        by the server since it was last used: when that shows before any byte of the answer came
        and the request may be sent again (``again``: a read, or a write with an idempotency key),
        it goes once more on a new connection; any other write is never sent again here (it may
        have been applied: the caller's ``OutcomeUnknownError``)."""
        pool = self._pools[node]
        if pool is None:
            return self._exchange_urllib(self.bases[node], method, path, data, h, stream, timeout)
        resent = False
        while True:
            conn, reused = pool.take()
            try:
                if conn.sock is None:
                    try:
                        conn.connect()
                    except (OSError, http.client.HTTPException) as e:
                        step = "TLS handshake: " if pool.https and not _before_tls(e) else ""
                        raise _ConnectFailed(f"{step}{e}") from e
                sock = conn.sock
                if sock is not None:
                    sock.settimeout(self.timeout if timeout is None else timeout)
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
                    # The answer's head has the request's timeout; a stream then waits without one.
                    with contextlib.suppress(OSError):
                        if sock is not None:
                            sock.settimeout(None)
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
            if timeout is not None and conn.sock is not None:
                conn.sock.settimeout(self.timeout)
            pool.give(conn)
            return resp.status, resp.headers, body

    def _exchange_urllib(
        self,
        base: str,
        method: str,
        path: str,
        data: bytes | None,
        h: dict[str, str],
        stream: bool,
        timeout: float | None = None,
    ) -> tuple[int, Any, bytes | _Stream]:
        """``_exchange`` through ``urllib``: a connection per request, the environment's proxies."""
        req = urllib.request.Request(base + path, data=data, method=method, headers=h)
        opener = urllib.request.build_opener(_NoRedirect, urllib.request.HTTPSHandler(context=self.ctx))
        try:
            resp = cast(
                http.client.HTTPResponse,
                opener.open(req, timeout=None if stream else timeout or self.timeout),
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
        it would write twice, so it is not sent again.

        >>> import os
        >>> with OliviaDbClient(
        ...     os.environ["OLIVIADB_SERVER_URL"],
        ...     api_key=os.environ["OLIVIADB_API_KEY"],
        ...     timeout=10.0,
        ...     retries=2,
        ... ) as c:
        ...     w = c.remember("doctest-thread", "Customer prefers email", step_id="doc-mem-1")
        ...     r = c.recall("email preference", thread="doctest-thread")
        ...     isinstance(w, dict) and "text" in r and "items" in r
        True
        """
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
        """Expand one item reference from a previous :meth:`recall` pack (``POST /v1/memory/expand``).

        Returns the full episode or fact behind ``ref``. Raises :class:`NotFoundError` (404) when
        ``pack`` or ``ref`` is unknown.
        """
        return self._post("/v1/memory/expand", {"pack": pack, "ref": ref})

    def feedback(
        self, pack: str, used_refs: list[str] | None = None, answer: str | None = None, outcome: str | None = None
    ) -> dict[str, Any]:
        """Record which recalled items were used and the call's outcome (``POST /v1/memory/feedback``).

        ``pack`` is the pack id returned by :meth:`recall`; ``used_refs``, ``answer`` and ``outcome``
        are optional and omitted when ``None``. Raises :class:`OliviaDbError` when the server refuses
        the request.
        """
        return self._post(
            "/v1/memory/feedback", {"pack": pack, "used_refs": used_refs, "answer": answer, "outcome": outcome}
        )

    def assert_fact(
        self, entity: str, attr: str, value: str, evidence: str | None = None, expected_version: int | str | None = None
    ) -> dict[str, Any]:
        """Assert a fact ``(entity, attr, value)`` in agent memory (``POST /v1/memory/facts``).

        ``evidence`` attaches supporting text. ``expected_version`` guards against concurrent changes
        to the scope's history (412 :class:`PreconditionFailedError` on mismatch). Needs the
        ``memory`` key scope.
        """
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
        """Retract a previously asserted fact by id (``POST /v1/memory/facts/retract``).

        ``fact_id`` accepts an integer or decimal string. Needs the ``memory`` key scope; raises
        :class:`NotFoundError` (404) when the fact does not exist.
        """
        return self._post("/v1/memory/facts/retract", {"fact_id": fact_id, "reason": reason})

    def consolidate(self, cool_after_days: int | None = None) -> dict[str, Any]:
        """Consolidate older episodes into digests (``POST /v1/memory/consolidate``).

        ``cool_after_days`` overrides the server's default age threshold in days when given. Needs
        the ``memory`` key scope.
        """
        return self._post("/v1/memory/consolidate", {"cool_after_days": cool_after_days})

    def export_subject(self, entity: str) -> dict[str, Any]:
        """Export every episode and fact stored for ``entity`` (``POST /v1/admin/subjects/export``).

        Requires the ``admin`` key scope; raises :class:`ForbiddenError` (403) without it.
        """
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
        """Return the server's data catalog (``GET /v1/data/catalog``): collections and node types
        readable by this key."""
        return self._request("GET", "/v1/data/catalog")[1]

    def data_recall(self, query: str, budget: int = 1000, collection: str | None = None) -> dict[str, Any]:
        """Recall ranked snippets from layer-1 data within a token ``budget`` (default ``1000``;
        ``POST /v1/data/recall``). ``collection`` restricts the search to one collection when set."""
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
                "namespace": _levels(namespace),
                "key": key,
                "value": value,
                "ttl_ms": ttl_ms,
                # The wire name every server release reads: an old one ignores the newer name.
                "expected_version": expected_revision if expected_revision is not None else expected_version,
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
            self._post(
                "/v1/state/put", {"namespace": _levels(namespace), "items": list(items), "visibility": visibility}
            )["items"],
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
            {"namespace": _levels(namespace), "key": key, "ops": ops, "create": create, "visibility": visibility},
        )

    def state_append(self, namespace: list[str], value: Any, ttl_ms: int | None = None) -> dict[str, Any]:
        """Add a document under a fresh increasing key; returns {"key", "version"}."""
        return self._post("/v1/state/append", {"namespace": _levels(namespace), "value": value, "ttl_ms": ttl_ms})

    def state_get(self, namespace: list[str], key: str) -> dict[str, Any] | None:
        """Read one agent-state document at ``(namespace, key)`` (``POST /v1/state/get``).

        Returns the document dictionary, or ``None`` when no document exists (404). Other HTTP
        errors are raised as :class:`OliviaDbError`.

        >>> import os
        >>> with OliviaDbClient(os.environ["OLIVIADB_SERVER_URL"], api_key=os.environ["OLIVIADB_API_KEY"]) as c:
        ...     _ = c.state_put(["doctest", "client"], "k1", {"n": 1})
        ...     doc = c.state_get(["doctest", "client"], "k1")
        ...     _ = c.state_delete(["doctest", "client"], "k1")
        ...     doc["value"]["n"]
        1
        """
        try:
            return self._post("/v1/state/get", {"namespace": _levels(namespace), "key": key})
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
                    r = self._post("/v1/state/get_many", {"namespace": _levels(namespace), "keys": keys[i : i + 100]})
                    out.extend(r["items"])
                return out
            except OliviaDbError as e:
                if e.status not in (404, 405):
                    raise
                self._no_get_many = True
        return [self.state_get(namespace, k) for k in keys]

    def state_delete(
        self, namespace: list[str], key: str | None = None, prefix: bool = False, visibility: str | None = None
    ) -> int:
        """Delete one document (``key``), or with ``prefix`` every document under the namespace path;
        returns how many were deleted. ``visibility`` (``"private"`` or ``"tenant"``) says which of
        your two documents of one key to delete; without it the private one goes first. A server
        before 0.7.1 refuses it with a 422 and deletes nothing."""
        body: dict[str, Any] = {"namespace": _levels(namespace), "key": key, "prefix": prefix or None}
        if visibility is not None:
            body["visibility"] = visibility
        return int(self._post("/v1/state/delete", body)["deleted"])

    def state_clear(self, namespace: list[str]) -> int:
        """Delete every document of this namespace and of no other: ``state_delete(..., prefix=True)``
        also deletes the namespaces below it (a store whose root is nested in this one). One request
        and all or nothing on a server that takes ``all`` (0.6.4 and later); returns how many were
        deleted. A server that refuses the argument (422, ``unknown argument``) gets one request per
        document instead, which is not atomic."""
        try:
            return int(self._post("/v1/state/delete", {"namespace": _levels(namespace), "all": True})["deleted"])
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
        To read a whole namespace use :meth:`iter_state_list`.

        >>> import os
        >>> with OliviaDbClient(os.environ["OLIVIADB_SERVER_URL"], api_key=os.environ["OLIVIADB_API_KEY"]) as c:
        ...     _ = c.state_put(["doctest", "list"], "a", {"v": 1})
        ...     items = c.state_list(["doctest", "list"])
        ...     _ = c.state_delete(["doctest", "list"], "a")
        ...     any(item["key"] == "a" for item in items)
        True
        """
        return cast("list[dict[str, Any]]", self.state_list_page(namespace, after, limit, reverse)["items"])

    def state_list_page(
        self, namespace: list[str], after: str | None = None, limit: int = 100, reverse: bool = False
    ) -> dict[str, Any]:
        """``{"items": [...], "next": cursor | None}``: pass ``next`` as ``after`` for the next page."""
        return self._post(
            "/v1/state/list",
            {"namespace": _levels(namespace), "after": after, "limit": limit, "reverse": reverse or None},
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
                "prefix": None if prefix is None else _levels(prefix, "prefix"),
                "suffix": None if suffix is None else _levels(suffix, "suffix"),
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
                "namespace_prefix": _levels(namespace_prefix, "namespace_prefix"),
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
        """Poll pending events of a watch created with :meth:`watch` (``GET /v1/watches/{id}``).

        Raises :class:`NotFoundError` (404) when ``watch_id`` is unknown or expired.
        """
        return self._request("GET", f"/v1/watches/{urllib.parse.quote(watch_id)}")[1]

    def change_stream(self, paths: list[str], start: str = "now", wait: float = STARTED_WAIT) -> ChangeEvents:
        """The change stream under ``paths`` as server-sent events (``GET /v1/changes``), opened now:
        it returns when the server has fixed the stream's start (its ``started`` event), so a write
        made after this returns is on the stream; ``start_position`` is that start. A server older
        than 0.6 sends no such event and nothing until the first change: after ``wait`` seconds the
        stream is returned with ``start_position`` ``None`` (``start_confirmed`` false) and a write made
        right after may fall before the start.

        >>> import os
        >>> with OliviaDbClient(os.environ["OLIVIADB_SERVER_URL"], api_key=os.environ["OLIVIADB_API_KEY"]) as c:
        ...     with c.change_stream(["Shelf/*"]) as stream:
        ...         stream.start_confirmed
        True
        """
        q = urllib.parse.urlencode([("path", p) for p in paths] + [("from", start)])
        resp = self._request("GET", f"/v1/changes?{q}", headers={"Accept": "text/event-stream"}, stream=True)
        return ChangeEvents(resp, wait)

    def events(self, watch_id: str, last_event_id: str | None = None) -> Generator[Event, None, None]:
        """Server-sent events of a watch, as they come (a blocking generator: ``close()`` it to
        end the stream). It waits for the next event without a time limit and does not connect
        again after a dropped connection, which raises a retryable ``UnavailableError``: call
        ``events`` again with ``last_event_id`` set to the id of the last event you handled. The
        iteration ends by itself only when the server no longer has the watch."""
        h = {"Accept": "text/event-stream"}
        if last_event_id is not None:
            h["Last-Event-ID"] = last_event_id
        resp = self._request("GET", f"/v1/watches/{urllib.parse.quote(watch_id)}/events", headers=h, stream=True)
        with resp:
            eid: str | None = None
            event = "message"
            data: list[str] = []
            for raw in _lines(resp):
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
