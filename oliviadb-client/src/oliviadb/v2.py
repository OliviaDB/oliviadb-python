# SPDX-License-Identifier: Apache-2.0
"""The 0.6 typed facade, "v2" (design ``sdk-0.6``, section 17.2): additive, beside the frozen v1
surface of ``oliviadb.dsl``. Code that ``oliviadb codegen --api 2 --lang python`` writes imports
from here. It mirrors the Rust SDK's ``oliviadb::v2``: ``Version``, exact decimals, key text, the
retry controller, ``Reported``, and the wire forms of generated read, draft and patch types.
"""

from __future__ import annotations

import asyncio
import datetime as _dt
import decimal
import enum
import json
import re
import time
import urllib.parse
import warnings
from collections.abc import Awaitable, Callable, Iterator, Mapping, Sequence
from dataclasses import dataclass, replace
from typing import TYPE_CHECKING, Any, Generic, Literal, NoReturn, Protocol, TypeVar, cast

from . import ConditionFailedError, OliviaDbError

if TYPE_CHECKING:
    from typing_extensions import Unpack

    from .dsl import DeclaredCondition, Walk

T = TypeVar("T")
E = TypeVar("E")


class V2Error(Exception):
    """A value did not decode, or may not be encoded; the text names the field and why."""


# ---- Version (6.1) ----

_U64_MAX = (1 << 64) - 1


class Version:
    """A commit's read snapshot: an unsigned 64-bit value, opaque, no default, read losslessly.

    Canonical decimal text, strict equality, unsigned order. It has no ``__int__``: a version is
    not a number to compute with.
    """

    __slots__ = ("_bits",)
    _bits: int

    def __init__(self) -> None:
        raise TypeError("Version.parse(text) or Version.from_json(value) makes a version")

    @classmethod
    def _make(cls, bits: int) -> Version:
        v = object.__new__(cls)
        object.__setattr__(v, "_bits", bits)
        return v

    @classmethod
    def parse(cls, text: str) -> Version:
        """Canonical unsigned decimal text: digits only, no leading zero (except ``0``), at most 2**64 - 1."""
        if not isinstance(text, str) or not re.fullmatch(r"0|[1-9][0-9]*", text):
            raise V2Error(f"version {str(text)[:32]!r} is not canonical unsigned decimal text")
        if len(text) > 20 or int(text) > _U64_MAX:
            raise V2Error(f"version {text[:32]} does not fit in 64 bits")
        return cls._make(int(text))

    @classmethod
    def from_json(cls, v: object) -> Version:
        """A version of a parsed JSON answer: text, or an integer (``json.loads`` keeps integers exact).

        A float, a bool and a negative number are refused: they may have been rounded.
        """
        if isinstance(v, str):
            return cls.parse(v)
        if isinstance(v, bool) or not isinstance(v, int):
            raise V2Error("version is neither a string nor an integer")
        if v < 0 or v > _U64_MAX:
            raise V2Error(f"version {v} does not fit in 64 bits")
        return cls._make(v)

    @classmethod
    def member(cls, obj: Mapping[str, Any], name: str) -> Version:
        """The version member ``name`` of a parsed object; a missing one is an error, never 0."""
        v = obj.get(name)
        if v is None:
            raise V2Error(f"version member {name!r} is missing")
        return cls.from_json(v)

    def __setattr__(self, name: str, value: object) -> None:
        raise AttributeError("a Version is immutable")

    def __eq__(self, other: object) -> bool:
        return isinstance(other, Version) and self._bits == other._bits

    def __hash__(self) -> int:
        return hash(("Version", self._bits))

    def __lt__(self, other: Version) -> bool:
        return self._bits < other._bits

    def __le__(self, other: Version) -> bool:
        return self._bits <= other._bits

    def __gt__(self, other: Version) -> bool:
        return self._bits > other._bits

    def __ge__(self, other: Version) -> bool:
        return self._bits >= other._bits

    def __str__(self) -> str:
        return str(self._bits)

    def __repr__(self) -> str:
        return f"Version({self._bits})"


def loads(text: str) -> Any:
    """``json.loads`` for a v2 call: integers stay exact; ``Version`` refuses a float."""
    return json.loads(text)


# ---- decimals (7.2) ----

MAX_DIGITS = 63
Rounding = Literal["exact", "down", "up", "floor", "ceiling", "half-up", "half-even"]
_MODES = {
    "down": decimal.ROUND_DOWN,
    "up": decimal.ROUND_UP,
    "floor": decimal.ROUND_FLOOR,
    "ceiling": decimal.ROUND_CEILING,
    "half-up": decimal.ROUND_HALF_UP,
    "half-even": decimal.ROUND_HALF_EVEN,
}


def _ctx() -> decimal.Context:
    """A context of its own, so the ambient one never changes a result."""
    return decimal.Context(
        prec=2 * MAX_DIGITS + 4,
        rounding=decimal.ROUND_HALF_EVEN,
        Emax=decimal.MAX_EMAX,
        Emin=decimal.MIN_EMIN,
        traps=[decimal.InvalidOperation, decimal.Inexact, decimal.Overflow],
    )


def _checked(d: decimal.Decimal) -> decimal.Decimal:
    t = d.as_tuple()
    if not isinstance(t.exponent, int) or t.exponent > 0 or -t.exponent > MAX_DIGITS or len(t.digits) > MAX_DIGITS:
        raise V2Error(f"a decimal has at most {MAX_DIGITS} digits")
    return d


def dec_parse(text: str) -> decimal.Decimal:
    """``[-]digits[.digits]``, at most 63 digits; a float is refused, ``-0.00`` is zero."""
    if not isinstance(text, str):
        raise TypeError("dec_parse takes text: a float may already have been rounded")
    if len(text) > 2 * MAX_DIGITS + 4:
        raise V2Error(f"{text[:32]}... has more than {MAX_DIGITS} digits")
    m = re.fullmatch(r"(-?)(\d+)(?:\.(\d+))?", text, re.ASCII)
    if not m:
        raise V2Error(f"{text[:80]!r} is not a decimal number")
    d = decimal.Decimal(text)
    if d.is_zero():
        d = d.copy_abs()
    return _checked(d)


def dec_add(a: decimal.Decimal, b: decimal.Decimal) -> decimal.Decimal:
    return _checked(_ctx().add(a, b))


def dec_sub(a: decimal.Decimal, b: decimal.Decimal) -> decimal.Decimal:
    return _checked(_ctx().subtract(a, b))


def dec_mul(a: decimal.Decimal, b: decimal.Decimal) -> decimal.Decimal:
    return _checked(_ctx().multiply(a, b))


def dec_neg(a: decimal.Decimal) -> decimal.Decimal:
    return _checked(_ctx().minus(a)) if not a.is_zero() else a.copy_abs()


def dec_rescale(a: decimal.Decimal, scale: int, mode: Rounding) -> decimal.Decimal:
    """The same value at ``scale``. Raising it is exact; lowering it needs a mode (``exact`` drops no digit)."""
    if isinstance(scale, bool) or not isinstance(scale, int) or scale < 0 or scale > MAX_DIGITS:
        raise V2Error(f"rescale: scale {scale!r} must be an integer from 0 to {MAX_DIGITS}")
    ctx = _ctx()
    q = decimal.Decimal(1).scaleb(-scale)
    if mode == "exact":
        try:
            return _checked(ctx.quantize(a, q))
        except decimal.Inexact:
            raise V2Error(f"rescaling {a} to {scale} places would drop a non-zero digit") from None
    if mode not in _MODES:
        raise ValueError(f"rescale: unknown rounding mode {mode!r}")
    ctx.traps[decimal.Inexact] = False
    ctx.rounding = _MODES[mode]
    return _checked(ctx.quantize(a, q))


def dec_eq(a: decimal.Decimal, b: decimal.Decimal) -> bool:
    """Numeric equality: ``1.0`` and ``1.00`` are equal (and hash equal)."""
    return a == b


# ---- key text (4.2) ----

_UNRESERVED = frozenset(b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-._")


def encode_key_part(part: str) -> str:
    """UTF-8 percent-encoded once, upper-case hex; everything but the unreserved set (``~`` too)."""
    return "".join(chr(b) if b in _UNRESERVED else f"%{b:02X}" for b in part.encode("utf-8"))


def decode_key_part(text: str) -> str:
    """The inverse of ``encode_key_part``; refuses anything the encoder would not have written."""
    out = bytearray()
    i = 0
    while i < len(text):
        c = text[i]
        if c == "%":
            h = text[i + 1 : i + 3]
            if not re.fullmatch(r"[0-9A-Fa-f]{2}", h):
                raise V2Error(f"key text has a bad percent escape near {text[i : i + 3]!r}")
            v = int(h, 16)
            if h != h.upper() or v in _UNRESERVED:
                raise V2Error(f"key text escape %{h} is not canonical (upper-case hex, only for bytes that need it)")
            out.append(v)
            i += 3
        elif ord(c) < 128 and ord(c) in _UNRESERVED:
            out.append(ord(c))
            i += 1
        else:
            raise V2Error(f"key text has the raw character {c!r}, which must be percent-encoded")
    try:
        return out.decode("utf-8")
    except UnicodeDecodeError:
        raise V2Error("a key part is not UTF-8 after decoding") from None


def encode_key(levels: Sequence[Sequence[str]]) -> str:
    """Levels of parts to text: parts joined by ``,``, levels by ``/``."""
    return "/".join(",".join(encode_key_part(p) for p in level) for level in levels)


def parse_key(text: str) -> list[list[str]]:
    """Text to levels of parts; the inverse of ``encode_key``."""
    if text == "":
        raise V2Error("a key has at least one level")
    return [[decode_key_part(p) for p in level.split(",")] for level in text.split("/")]


# ---- retry controller (9.4) ----

_RETRY_DEPRECATED = (
    "the v2 retry controller is deprecated: no client call uses it "
    "(a v2 call is sent once, a keyed one again under its key); it goes in 0.8"
)


@dataclass(frozen=True)
class RetryBudget:
    """Send budget of one logical call. The default is one send and no wait."""

    deadline_s: float = 0.0
    max_sends: int = 1

    @staticmethod
    def background() -> RetryBudget:
        """The explicit opt-in preset for background work: 15 s, at most 5 sends."""
        return RetryBudget(15.0, 5)


_TOKEN = object()


class Attempt:
    """Permission to send once. Only the controller makes one; a transport takes it before any I/O."""

    __slots__ = ("number",)

    def __init__(self, token: object, number: int) -> None:
        if token is not _TOKEN:
            raise TypeError("an Attempt is made by the retry controller only")
        self.number = number


class AttemptFailed(Exception, Generic[E]):
    """What a transport raises when an attempt fails.

    ``kind``: ``unsent`` (nothing was written), ``refused`` (429 or 503 marked retryable;
    ``retry_after_s`` from the body), ``lost`` (bytes may have reached the server, no reply), or
    ``failed`` (definite, not retried).
    """

    def __init__(
        self, kind: Literal["unsent", "refused", "lost", "failed"], error: E, retry_after_s: float | None = None
    ) -> None:
        super().__init__(f"attempt failed ({kind})")
        self.kind = kind
        self.error = error
        self.retry_after_s = retry_after_s


class RetryError(Exception, Generic[E]):
    """What the controller ends with: ``outcome-unknown``, ``rate-limited``, ``exhausted`` or ``failed``."""

    def __init__(self, reason: str, error: E, retry_after_s: float | None = None) -> None:
        super().__init__(f"{reason}: {error}")
        self.reason = reason
        self.error = error
        self.retry_after_s = retry_after_s


@dataclass
class RetryStats:
    sends: int = 0
    retries: int = 0
    waited_s: float = 0.0


class Clock:
    def now(self) -> float:
        return time.monotonic()

    def sleep(self, s: float) -> None:
        time.sleep(s)

    async def asleep(self, s: float) -> None:
        await asyncio.sleep(s)


def _backoff(after_send: int) -> float:
    return float(min(0.05 * 2 ** min(after_send - 1, 10), 2.0))


def _decide(
    kind: Literal["read", "write"],
    budget: RetryBudget,
    stats: RetryStats,
    start: float,
    now: float,
    e: AttemptFailed[Any],
) -> float:
    """The wait before the next send, or raises what the call ends with."""
    required: float | None = None
    if e.kind == "failed":
        raise RetryError("failed", e.error) from e
    if e.kind == "lost" and kind == "write":
        raise RetryError("outcome-unknown", e.error) from e
    if e.kind == "refused":
        required = e.retry_after_s
    if stats.sends >= budget.max_sends:
        raise RetryError("exhausted", e.error) from e
    left = max(0.0, budget.deadline_s - (now - start))
    wait = max(required or 0.0, _backoff(stats.sends))
    if wait > left:
        if required is not None and required > left:
            raise RetryError("rate-limited", e.error, required) from e
        raise RetryError("exhausted", e.error) from e
    return wait


def run_retry(
    kind: Literal["read", "write"],
    budget: RetryBudget,
    f: Callable[[Attempt], T],
    *,
    clock: Clock | None = None,
    observe: Callable[[int, float], None] | None = None,
    stats: RetryStats | None = None,
) -> T:
    """Runs ``f`` under ``budget``; ``f`` spends the ``Attempt`` on exactly one send and raises ``AttemptFailed``."""
    warnings.warn(_RETRY_DEPRECATED, DeprecationWarning, stacklevel=2)
    clock = clock or Clock()
    stats = stats if stats is not None else RetryStats()
    start = clock.now()
    while True:
        stats.sends += 1
        try:
            return f(Attempt(_TOKEN, stats.sends))
        except AttemptFailed as e:
            wait = _decide(kind, budget, stats, start, clock.now(), e)
        if observe:
            observe(stats.sends, wait)
        clock.sleep(wait)
        stats.retries += 1
        stats.waited_s += wait


async def run_retry_async(
    kind: Literal["read", "write"],
    budget: RetryBudget,
    f: Callable[[Attempt], Awaitable[T]],
    *,
    clock: Clock | None = None,
    observe: Callable[[int, float], None] | None = None,
    stats: RetryStats | None = None,
) -> T:
    """``run_retry`` for coroutines."""
    warnings.warn(_RETRY_DEPRECATED, DeprecationWarning, stacklevel=2)
    clock = clock or Clock()
    stats = stats if stats is not None else RetryStats()
    start = clock.now()
    while True:
        stats.sends += 1
        try:
            return await f(Attempt(_TOKEN, stats.sends))
        except AttemptFailed as e:
            wait = _decide(kind, budget, stats, start, clock.now(), e)
        if observe:
            observe(stats.sends, wait)
        await clock.asleep(wait)
        stats.retries += 1
        stats.waited_s += wait


# ---- Reported (8) ----


@dataclass(frozen=True)
class Value(Generic[T]):
    """The server reported it and it decoded."""

    value: T


@dataclass(frozen=True)
class Omitted:
    """The answer carried no per-operation results (``results_omitted``): the commit is applied."""


@dataclass(frozen=True)
class Undecodable:
    """The server reported it and the SDK could not decode it."""

    reason: str


@dataclass(frozen=True)
class Unreported:
    """The protocol does not report it for this operation."""


Reported = Value[T] | Omitted | Undecodable | Unreported


def reported_value(r: Reported[T]) -> T | None:
    """The value, or ``None`` for the three cases that hold none."""
    return r.value if isinstance(r, Value) else None


# ---- wire forms of generated types (4.1, 12) ----


class Codec(Generic[T]):
    """A decoder reads a JSON value, an encoder makes one."""

    def __init__(self, name: str, decode: Callable[[Any], T], encode: Callable[[T], Any]) -> None:
        self.name = name
        self._decode = decode
        self._encode = encode

    def decode(self, v: Any) -> T:
        return self._decode(v)

    def encode(self, t: T) -> Any:
        return self._encode(t)


def _bad(what: str, v: object) -> NoReturn:
    raise V2Error(f"{what}: cannot read {v!r}")


def _string(v: Any) -> str:
    return v if isinstance(v, str) else _bad("string", v)


def _bool(v: Any) -> bool:
    return v if isinstance(v, bool) else _bad("bool", v)


def _f64(v: Any) -> float:
    return float(v) if isinstance(v, (int, float)) and not isinstance(v, bool) else _bad("f64", v)


def _decimal(v: Any) -> decimal.Decimal:
    # Exact text only: a JSON number may already have been rounded by a reader.
    return dec_parse(v) if isinstance(v, str) else _bad("decimal (a string)", v)


def _date(v: Any) -> _dt.date:
    try:
        return (
            _dt.date.fromisoformat(v)
            if isinstance(v, str) and re.fullmatch(r"\d{4}-\d{2}-\d{2}", v, re.ASCII)
            else _bad("date", v)
        )
    except ValueError:
        return _bad("date", v)


def _timestamp(v: Any) -> _dt.datetime:
    from .dsl import _ts_parse

    if isinstance(v, str):
        try:
            return _ts_parse(v)
        except (ValueError, OverflowError):
            pass
    return _bad("timestamp (RFC 3339 with an offset)", v)


def _encode_timestamp(t: _dt.datetime) -> str:
    if t.tzinfo is None:
        raise V2Error("a naive datetime is refused: give it a time zone")
    return t.astimezone(_dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def _bytes(v: Any) -> bytes:
    if isinstance(v, str) and len(v) % 2 == 0 and re.fullmatch(r"[0-9a-fA-F]*", v):
        return bytes.fromhex(v)
    return _bad("bytes (hex)", v)


def int_codec(bits: int, signed: bool) -> Codec[int]:
    lo, hi = (-(1 << (bits - 1)), (1 << (bits - 1)) - 1) if signed else (0, (1 << bits) - 1)
    name = f"{'i' if signed else 'u'}{bits}"

    def dec(v: Any) -> int:
        if isinstance(v, bool):
            return _bad(name, v)
        n = (
            v
            if isinstance(v, int)
            else int(v)
            if isinstance(v, str) and re.fullmatch(r"-?\d+", v, re.ASCII)
            else _bad(name, v)
        )
        return n if lo <= n <= hi else _bad(name, v)

    def enc(t: int) -> Any:
        if not lo <= t <= hi:
            raise V2Error(f"{name}: {t} is out of range")
        return str(t) if abs(t) >= 1 << 53 else t

    return Codec(name, dec, enc)


def one_of(members: Sequence[str]) -> Codec[Any]:
    """An enum: members by name (generated code annotates the codec with its ``Literal`` type)."""
    ms = tuple(members)
    return Codec(
        f"enum({'|'.join(ms)})",
        lambda v: v if isinstance(v, str) and v in ms else _bad("one of " + ", ".join(ms), v),
        lambda t: t,
    )


STRING: Codec[str] = Codec("string", _string, lambda t: t)
BOOL: Codec[bool] = Codec("bool", _bool, lambda t: t)
F64: Codec[float] = Codec("f64", _f64, lambda t: t)
DECIMAL: Codec[decimal.Decimal] = Codec("decimal", _decimal, lambda t: format(t, "f"))
DATE: Codec[_dt.date] = Codec("date", _date, lambda t: t.isoformat())
TIMESTAMP: Codec[_dt.datetime] = Codec("timestamp", _timestamp, _encode_timestamp)
BYTES: Codec[bytes] = Codec("bytes", _bytes, lambda t: t.hex())


@dataclass(frozen=True)
class Masked:
    """A value the profile shows masked (``pii masked``, ``mask``): display text the server made.

    It is never a value of the plain type and cannot be written back (12).
    """

    text: str

    def display(self) -> str:
        return self.text

    def __str__(self) -> str:
        return self.text

    def to_json(self) -> str:
        """The text the server sent: ``json.dumps(x, default=Masked.to_json)``."""
        return self.text


def _no_write(_: Masked) -> NoReturn:
    raise V2Error("a masked value is display text and is never written back")


MASKED: Codec[Masked] = Codec(
    "masked", lambda v: Masked(v) if isinstance(v, str) else _bad("masked text", v), _no_write
)


@dataclass(frozen=True)
class Ref(Generic[T]):
    """A reference to a node, as the server wrote it (7.1)."""

    text: str

    @property
    def key(self) -> tuple[str, ...]:
        """The key parts of the target, decoded, in order across the levels (OliviaDB/oliviadb#344)."""
        if not self.text:
            return ()
        from .dsl import _ref_parts

        try:
            return _ref_parts(self.text)
        except ValueError as e:
            raise V2Error(f"reference {self.text!r}: {e}") from e


REF: Codec[Ref[Any]] = Codec("ref", lambda v: Ref(v) if isinstance(v, str) else _bad("reference", v), lambda t: t.text)


@dataclass(frozen=True)
class Set(Generic[T]):
    """A patch cell that sets the field."""

    value: T


@dataclass(frozen=True)
class Clear:
    """A patch cell that clears an optional field."""


@dataclass(frozen=True)
class Keep:
    """A patch cell that leaves the field."""


Change = Set[T] | Clear | Keep
KEEP = Keep()
CLEAR = Clear()


def field_of(fields: Mapping[str, Any] | None, name: str, c: Codec[T]) -> T | None:
    """The value of ``name`` in the ``fields`` object of a node, decoded; ``None`` when absent or null."""
    v = (fields or {}).get(name)
    if v is None:
        return None
    try:
        return c.decode(v)
    except V2Error as e:
        raise V2Error(f"{name}: {e}") from None


def required(fields: Mapping[str, Any] | None, name: str, c: Codec[T]) -> T:
    """As ``field_of``, for a field the read must show."""
    v = field_of(fields, name, c)
    if v is None:
        raise V2Error(f"{name}: missing from the answer")
    return v


# ---- find (OliviaDB/oliviadb#114) ----


@dataclass(frozen=True)
class FindHit(Generic[T]):
    """One hit: the node the index leads to and the record's root as the profile shows it."""

    path: str
    """The path of the indexed node (``Customer/C1/Card/1``)."""
    record: str
    """The path of its record (``Customer/C1``)."""
    root: T | None
    """The root of the record; ``None`` where the profile has no ``get`` of the root."""


@dataclass(frozen=True)
class FindAnswer(Generic[T]):
    """The answer of a ``find``: the index the server chose, the hits, and ``next`` (pass it as
    ``after`` for the next page; ``None`` after the last)."""

    index: str
    hits: tuple[FindHit[T], ...]
    next: str | None


@dataclass(frozen=True)
class Find(Generic[T]):
    """One question of a typed ``find``, built by generated v2 code for each index a profile may
    use: the node type, the fields asked by and their values (as the text the request carries).
    The server chooses the index and refuses (422 ``no-index``) a question no synchronous index
    serves. Send ``type_path``, ``by`` and ``key`` with ``NativeClient.find`` (or ``GET
    /v1/find``) and give the answer to :meth:`answer`."""

    type_path: str
    by: tuple[str, ...]
    key: tuple[str, ...]
    root: Callable[[Mapping[str, Any]], T]

    def __post_init__(self) -> None:
        if not self.by or len(self.by) != len(self.key):
            raise V2Error("find: one value in key for each field in by")

    def answer(self, v: Mapping[str, Any]) -> FindAnswer[T]:
        """Reads the JSON answer of the request."""

        def text(x: Any, what: str) -> str:
            if not isinstance(x, str):
                raise V2Error(f"find answer: {what} is missing")
            return x

        results = v.get("results")
        if not isinstance(results, list):
            raise V2Error("find answer: results is missing")
        hits = tuple(
            FindHit(
                text(r.get("path"), "path"),
                text(r.get("record"), "record"),
                self.root(r["root"]) if r.get("root") is not None else None,
            )
            for r in results
        )
        nxt = v.get("next")
        return FindAnswer(text(v.get("index"), "index"), hits, nxt if isinstance(nxt, str) else None)


# ---- the database handle (OliviaDB/oliviadb#565) ----
#
# Generated code builds keys, reads, drafts and patches; ``Db`` sends them. Every write is one operation of
# ``POST /v1/txn`` (spec native-protocol.md 4.11), so conditions, ``returning`` and the idempotency key are the
# same on a single write and in a transaction. A node is named by the keys of its levels, root first:
# ``db.get(Account, CustomerKey(id="C1"), AccountKey(number="A1"))``.


def _level_text(key: Any) -> str:
    wire = dict(key.to_wire())
    twin = wire.pop("~", None)
    text = ",".join(encode_key_part(p if isinstance(p, str) else str(p)) for p in wire.values())
    return text + (f"~{encode_key_part(twin)}" if isinstance(twin, str) else "")


def node_path(*keys: Any) -> str:
    """The path of the node the keys name, root first: ``Customer/C1/Account/A1``. Each key is a generated
    ``...Key`` (its ``TPATH`` ends with the level's type name)."""
    if not keys:
        raise V2Error("a node is named by at least one key")
    out: list[str] = []
    for k in keys:
        tpath = getattr(k, "TPATH", None)
        if not isinstance(tpath, str) or not hasattr(k, "to_wire"):
            raise V2Error(f"{type(k).__name__} is not a generated key")
        out.append(encode_key_part(tpath.rsplit("/", 1)[-1]))
        out.append(_level_text(k))
    return "/".join(x for x in out if x != "")


@dataclass(frozen=True, kw_only=True)
class Cmp(Generic[T]):
    """A comparison in a condition: any of ``eq``, ``ne``, ``gt``, ``ge``, ``lt``, ``le`` (at least one)."""

    eq: T | None = None
    ne: T | None = None
    gt: T | None = None
    ge: T | None = None
    lt: T | None = None
    le: T | None = None


def cond_value(x: Any, c: Codec[Any]) -> Any:
    """A condition member on the wire: a value (equal) or the comparisons of a :class:`Cmp`, encoded."""
    if isinstance(x, Cmp):
        out = {op: c.encode(v) for op in ("eq", "ne", "gt", "ge", "lt", "le") if (v := getattr(x, op)) is not None}
        if not out:
            raise V2Error("a comparison has at least one of eq, ne, gt, ge, lt, le")
        return out
    return c.encode(x)


def cond(obj: Any, name: str | None = None) -> Condition:
    """The condition of a generated ``...Cond`` object (``AccountCond(status="open")``), with a name."""
    c = obj.to_cond()
    if not c:
        raise V2Error("a condition has at least one field")
    return Condition(c, name)


@dataclass(frozen=True)
class Condition:
    """One condition of ``where`` or ``after`` (4.11): the node's field values (a value, or a comparison
    ``{"ge": 0}``, as in a listing's ``where``), with a name a refusal reports as ``condition_name``."""

    cond: Mapping[str, Any]
    name: str | None = None

    def wire(self) -> dict[str, Any]:
        d: dict[str, Any] = {"cond": dict(self.cond)}
        if self.name is not None:
            d = {"name": self.name, **d}
        return d


@dataclass(frozen=True)
class Versioned(Generic[T]):
    """A node and the version it was read at; ``if_version`` of a write takes it."""

    model: T
    version: Version


@dataclass(frozen=True)
class Result:
    """What one operation of a write did."""

    op: str
    path: str | None
    values: Mapping[str, Any] | None = None


@dataclass(frozen=True)
class Written:
    """A write's answer: the version it was committed at, one result per operation, and ``replayed``
    (a transaction sent under an idempotency key that answered the stored result)."""

    version: Version
    results: tuple[Result, ...]
    replayed: bool | None = None

    @staticmethod
    def from_wire(v: Mapping[str, Any]) -> Written:
        rs: tuple[Result, ...] = tuple(
            Result(str(r.get("op", "")), r.get("path") if isinstance(r.get("path"), str) else None, r.get("values"))
            for r in (v.get("results") or [])
        )
        rep = v.get("replayed")
        return Written(Version.member(v, "version"), rs, rep if isinstance(rep, bool) else None)

    def get(self, h: Handle[T]) -> T:
        """The node an operation answered (``returning``), as the generated read class the handle names."""
        return cast("T", _read_returned(self, h.index, h.read, h.keys))


@dataclass(frozen=True)
class Bound:
    """A value ``Txn.update_as`` bound to a name; ``value_in`` reads it from the answer."""

    name: str
    op: int
    field: str

    def value_in(self, w: Written) -> Any:
        """The new value of the field, as the server sent it."""
        values = w.results[self.op].values or {}
        return values.get(self.field)


def _child_path(key: Any, parents: tuple[Any, ...], part: str) -> str:
    """The path of a new node of the key class ``key`` under ``parents``, its last key part ``part``."""
    tpath = getattr(key, "TPATH", None)
    if not isinstance(tpath, str):
        raise V2Error(f"{key!r} is not a generated key class")
    if not parents:
        return f"{encode_key_part(tpath)}/{part}"
    return f"{node_path(*parents)}/{encode_key_part(tpath.rsplit('/', 1)[-1])}/{part}"


@dataclass(frozen=True)
class Handle(Generic[T]):
    """An operation of a transaction whose ``returning`` values are read as ``T`` after the commit:
    ``w.get(handle)``."""

    index: int
    read: Any
    keys: tuple[Any, ...]


def _require(require: Sequence[DeclaredCondition] | None, path: str) -> dict[str, Any]:
    """The ``require`` member of an operation on ``path``: conditions the schema declares on its type."""
    if not require:
        return {}
    from .dsl import DeclaredCondition

    node = "/".join(path.split("/")[::2])
    for c in require:
        if not isinstance(c, DeclaredCondition):
            raise TypeError(f"require: a generated condition, not {type(c).__name__}")
        if c.node_type() != node:
            raise V2Error(f"require: {c} is a condition of {c.node_type()}, not of {node}")
    return {"require": [str(c.value) for c in require]}


def _guards(
    where: Sequence[Condition] | None,
    after: Sequence[Condition] | None,
    if_version: Version | None,
    aggregate: bool,
    returning: bool | Sequence[str] | None,
) -> dict[str, Any]:
    g: dict[str, Any] = {}
    if where:
        g["where"] = [c.wire() for c in where]
    if after:
        g["after"] = [c.wire() for c in after]
    if if_version is not None:
        g["if_version"] = str(if_version)
        if aggregate:
            g["scope"] = "aggregate"
    elif aggregate:
        raise V2Error("aggregate: give if_version too")
    if returning:
        g["returning"] = True if returning is True else list(returning)
    return g


class WrittenReturning(Generic[T]):
    """A write that asked for ``returning``: the answer and the node as typed read."""

    def __init__(self, written: Written, value: T) -> None:
        self.written = written
        self.value = value


def _read_returned(w: Written, index: int, read: Any, keys: tuple[Any, ...]) -> Any:
    if not 0 <= index < len(w.results) or not w.results[index].values:
        raise V2Error(f"operation {index} answered no values (ask for returning)")
    path = w.results[index].path
    key = _key_of_path(keys[-1], path) if path else keys[-1].to_wire()
    return read.from_wire({"key": key, "fields": w.results[index].values})


def _key_of_path(key: Any, path: str) -> dict[str, Any]:
    """The key object of the node an answer's ``path`` names: the last level's parts, in the order of the
    key class's ``NAMES``, and ``~ordinal`` of a twin. An auto-key insert learns its key this way."""
    names = getattr(key, "NAMES", None)
    if names is None:
        names = tuple(k for k in key.to_wire() if k != "~")
    last = path.rsplit("/", 1)[-1]
    text, _, twin = last.partition("~")
    parts = [decode_key_part(p) for p in text.split(",")]
    if len(parts) != len(names):
        raise V2Error(f"the answer's path {path!r} has {len(parts)} key parts, {len(names)} expected")
    out: dict[str, Any] = dict(zip(names, parts, strict=True))
    if twin:
        out["~"] = decode_key_part(twin)
    return out


def idempotency_key(scope: enum.Enum, value: str) -> str:
    """A key of a transaction that is sent again safely (OliviaDB/oliviadb#322): the operation it is for (an enum
    member, ``LedgerOp.POST``) and the value that tells one such operation from another. The wire key is ``post:r1``
    in every SDK: the member's name in lower case without underscores, ``:``, the value."""
    return f"{scope.name.replace('_', '').lower()}:{value}"


class CanInsert:
    """What a profile grants on a node type (``spec/sdk-dsl.md`` 3): the generated key classes derive from these
    and the write calls ask for them on the last key, so a write the profile does not grant does not type-check.
    They are for the type checker only: nothing is sent, and the server decides every write."""

    __slots__ = ()


class CanUpdate:
    """A key of a node type the code may update."""

    __slots__ = ()


class CanDelete:
    """A key of a node type the code may delete, with what is under the node."""

    __slots__ = ()


class CanPut:
    """A key of a node type the code may ``put``: insert it and update every field a new node sets."""

    __slots__ = ()


class _Cond(Protocol):
    """A generated ``...Cond``: field values of one node type."""

    def to_cond(self) -> dict[str, Any]: ...


class Txn:
    """The operations of one transaction. ``insert``, ``update`` and ``delete`` add one each; an update with
    ``returning`` gives a :class:`Handle` that ``Written.get`` turns into the typed read after the commit."""

    def __init__(self, db: Db | None = None) -> None:
        self._db = db
        #: The number of the run of the function in ``Db.run_txn`` (1, 2, ... after each 412).
        self.attempt = 1
        #: The (path, version) pairs this run read itself: only such a version makes a run repeatable.
        self._seen: set[tuple[str, str]] = set()
        self._names: set[str] = set()
        self.ops: list[dict[str, Any]] = []
        self.idempotency_key: str | None = None
        #: The transaction handle the caller gave (``Db.transaction(txn_id=...)``).
        self.txn_id: str | None = None

    def peek(self, read: Any, *keys: Any) -> Versioned[Any]:
        """Read a node now, with its version. The read is **not part of the transaction**: the commit does
        not depend on it unless the version is given to :meth:`unchanged_since` or ``if_version``. For a
        read the commit checks use :meth:`read`."""
        if self._db is None:
            raise V2Error("this Txn has no handle to read with: use Db.transaction or Db.run_txn")
        v = self._db.get_versioned(read, *keys)
        self._seen.add((node_path(*keys), str(v.version)))
        return v

    def read(self, read: Any, *keys: Any) -> Versioned[Any]:
        """:meth:`peek` whose node is part of the transaction: the commit fails with a 412 when the node
        changed after this read (spec ``sdk-dsl.md`` 3), and ``Db.run_txn`` then runs the function again.
        What is under the node is not covered: :meth:`unchanged_since_aggregate` covers it."""
        v = self.peek(read, *keys)
        self.unchanged_since(*keys, version=v.version)
        return v

    def unchanged_since(self, *keys: Any, version: Version) -> None:
        """The transaction applies only if the node is as it was at ``version`` (412 otherwise)."""
        self.ops.append({"op": "unchanged", "path": node_path(*keys), "since": str(version)})

    def unchanged_since_aggregate(self, *keys: Any, version: Version) -> None:
        """The transaction applies only if the node **and everything under it** is as it was at
        ``version``: a child added, changed or removed since is a change (412). The server refuses it
        under a profile with ``rows`` rules in the aggregate and above 100,000 nodes."""
        self.ops.append({"op": "unchanged", "path": node_path(*keys), "since": str(version), "scope": "aggregate"})

    def update_checked(
        self,
        read: Any,
        f: Callable[[Any], Any],
        *keys: Unpack[tuple[Unpack[tuple[Any, ...]], CanUpdate]],
    ) -> None:
        """Read the node, give its model to ``f``, and write the patch ``f`` returns on the condition that
        the node is unchanged since the read (a 412 makes ``Db.run_txn`` run the transaction again).
        ``None`` writes nothing, and the transaction still depends on the read."""
        v = self.peek(read, *keys)
        patch = f(v.model)
        if patch is None:
            self.unchanged_since(*keys, version=v.version)
        else:
            self.update(patch, *keys, if_version=v.version)

    def check(self, *keys: Any, where: _Cond) -> None:
        """A precondition on field values: the transaction fails with 412 (and ``Db.run_txn`` does not run it
        again, it would fail again) when a field differs. Changes of other fields do not count."""
        cond = where.to_cond()
        if not cond:
            raise V2Error("check: the condition names no field, so it would check nothing")
        self.ops.append({"op": "check", "path": node_path(*keys), "where": cond})

    def update_as(
        self,
        patch: Any,
        name: str,
        field: str,
        *keys: Unpack[tuple[Unpack[tuple[Any, ...]], CanUpdate]],
    ) -> Bound:
        """An update whose ``add`` of ``field`` (the wire name) is bound to ``name`` (letters, digits, ``_``):
        a later :meth:`insert_bound` of this transaction uses the new value as its key, without a read."""
        self.update(patch, *keys)
        op = self.ops[-1]
        if field not in (op.get("add") or {}):
            self.ops.pop()
            raise V2Error(f"update_as: the patch has no add of {field}")
        op["as"] = {name: field}
        self._names.add(name)
        return Bound(name, len(self.ops) - 1, field)

    def insert_bound(self, draft: Any, bound: Bound, key: type[CanInsert], *parents: Any) -> None:
        """``draft`` as a new node whose last key part (one integer or decimal) is the value ``bound`` by
        :meth:`update_as` earlier in this transaction. ``key`` and ``parents`` as for :meth:`insert_auto`."""
        if bound.name not in self._names:
            raise V2Error(f"${bound.name} is not bound in this transaction")
        self._write("insert", _child_path(key, parents, f"${bound.name}"), draft, (key,), None)

    def _may_run_again(self, e: OliviaDbError) -> bool:
        """Whether another run can succeed: the version the refused operation states was read by this run.
        A version the caller gave is the same in every run (OliviaDB/oliviadb#351)."""
        guards = [
            None if v is None else (str(op["path"]), str(v))
            for op in self.ops
            for v in (op.get("since", op.get("if_version")),)
        ]
        i = e.problem.get("op_index")
        if isinstance(i, int) and 0 <= i < len(guards):
            return guards[i] is not None and guards[i] in self._seen
        stated = [g for g in guards if g is not None]
        return bool(stated) and all(g in self._seen for g in stated)

    def insert(
        self, draft: Any, *keys: Unpack[tuple[Unpack[tuple[Any, ...]], CanInsert]], returning: Any = None
    ) -> Handle[Any] | None:
        """``draft`` at the node ``keys`` name (the last key is the new node's). ``returning`` is the generated
        read class to get the node back as (see :meth:`update`)."""
        return self._write("insert", node_path(*keys), draft, keys, returning)

    def insert_auto(self, draft: Any, key: type[CanInsert], *parents: Any, returning: Any = None) -> Handle[Any] | None:
        """``draft`` as a new node of the type whose last key part the server assigns (``auto per_parent``):
        ``key`` is the generated key *class* of the type (``AccountKey``), ``parents`` the keys of the levels
        above it, root first. The node's key is in the answer's path: ``returning`` reads it back as the typed
        read, with that key."""
        path = _child_path(key, parents, "+")
        return self._write("insert", path, draft, (key,), returning)

    def put(
        self,
        draft: Any,
        *keys: Unpack[tuple[Unpack[tuple[Any, ...]], CanPut]],
        where: Sequence[Condition] | None = None,
        require: Sequence[DeclaredCondition] | None = None,
        after: Sequence[Condition] | None = None,
        if_version: Version | None = None,
        aggregate: bool = False,
        returning: Any = None,
    ) -> Handle[Any] | None:
        """``draft`` as the node ``keys`` name, updating it when it is there and inserting it when it is not
        (``put``, native-protocol.md 4.11). The answer's op says which."""
        path = node_path(*keys)
        g = {**_guards(where, after, if_version, aggregate, None), **_require(require, path)}
        return self._write("put", path, draft, keys, returning, g)

    def _write(
        self, op: str, path: str, draft: Any, keys: tuple[Any, ...], returning: Any, g: dict[str, Any] | None = None
    ) -> Handle[Any] | None:
        read = returning if isinstance(returning, type) else None
        body: dict[str, Any] = {"op": op, "path": path, "fields": draft.to_fields(), **(g or {})}
        if read is not None:
            body["returning"] = True
        elif returning:
            body["returning"] = True if returning is True else list(returning)
        self.ops.append(body)
        return Handle(len(self.ops) - 1, read, keys) if read is not None else None

    def update(
        self,
        patch: Any,
        *keys: Unpack[tuple[Unpack[tuple[Any, ...]], CanUpdate]],
        where: Sequence[Condition] | None = None,
        require: Sequence[DeclaredCondition] | None = None,
        after: Sequence[Condition] | None = None,
        if_version: Version | None = None,
        aggregate: bool = False,
        returning: Any = None,
    ) -> Handle[Any] | None:
        """``patch`` on the node ``keys`` name. ``returning`` is the generated read class to get the node back
        as (``Customer``) or ``True``/field names for the raw values in ``Written.results``."""
        fields = patch.to_fields()
        add = patch.to_add() if hasattr(patch, "to_add") else {}
        if not fields and not add:
            raise V2Error("the patch sets and adds no field (a member left out stays as it is)")
        read = returning if isinstance(returning, type) else None
        g = _guards(where, after, if_version, aggregate, True if read is not None else returning)
        body: dict[str, Any] = {}
        if fields or not add:
            body["fields"] = fields
        if add:
            body["add"] = add
        path = node_path(*keys)
        self.ops.append({"op": "update", "path": path, **body, **g, **_require(require, path)})
        return Handle(len(self.ops) - 1, read, keys) if read is not None else None

    def delete(
        self,
        *keys: Unpack[tuple[Unpack[tuple[Any, ...]], CanDelete]],
        where: Sequence[Condition] | None = None,
        require: Sequence[DeclaredCondition] | None = None,
        if_version: Version | None = None,
        aggregate: bool = False,
        if_exists: bool = False,
    ) -> None:
        op: dict[str, Any] = {
            "op": "delete",
            "path": node_path(*keys),
            **_guards(where, None, if_version, aggregate, None),
        }
        op.update(_require(require, op["path"]))
        if if_exists:
            op["if_exists"] = True
        self.ops.append(op)


@dataclass(frozen=True)
class BatchItem(Generic[T]):
    """One path of ``Db.get_many``: the node, or this path's own refusal (403 not granted, 404 not there)."""

    path: str
    value: T | None
    error: OliviaDbError | None


@dataclass(frozen=True)
class BatchAnswer(Generic[T]):
    """The answer of ``Db.get_many``: one item per path, in the order asked, read at one version."""

    items: list[BatchItem[T]]
    version: Version


@dataclass(frozen=True)
class Scored(Generic[T]):
    """One hit of a search, the best first."""

    score: float
    value: T


# ---- field handles and totals (sdk-dsl 3.5) ----


R = TypeVar("R")


@dataclass(frozen=True)
class GroupField(Generic[R, T]):
    """A field of the read type ``R`` that the profile shows as stored: ``Db.group_by`` takes it."""

    name: str
    codec: Codec[T]


@dataclass(frozen=True)
class OrderField(GroupField[R, T]):
    """A field with an order: ``Db.min`` and ``Db.max`` take it."""


@dataclass(frozen=True)
class SumField(OrderField[R, T]):
    """An integer or decimal field: ``Db.sum`` and ``Db.avg`` take it."""


def year(f: GroupField[R, _dt.date] | GroupField[R, _dt.datetime]) -> GroupField[R, _dt.date]:
    """The group key ``year(field)``: the value cut to the first day of its year."""
    return GroupField(f"year({f.name})", DATE)


def month(f: GroupField[R, _dt.date] | GroupField[R, _dt.datetime]) -> GroupField[R, _dt.date]:
    """The group key ``month(field)``."""
    return GroupField(f"month({f.name})", DATE)


def day(f: GroupField[R, _dt.date] | GroupField[R, _dt.datetime]) -> GroupField[R, _dt.date]:
    """The group key ``day(field)``."""
    return GroupField(f"day({f.name})", DATE)


@dataclass(frozen=True)
class Group:
    """One group of ``Db.group_by``: the key (field name, or ``month(posted)``, to value; ``None`` for
    no value), the number of items and the exact sum of the field given."""

    key: Mapping[str, Any]
    count: int
    sum: Any = None


def _total(f: GroupField[Any, Any], v: object) -> Any:
    """A sum of the server's answer: text, and it may be wider than the field's type."""
    if isinstance(v, str):
        if f.codec is DECIMAL:
            return dec_parse(v)
        if re.fullmatch(r"-?\d+", v, re.ASCII):
            return int(v)
    raise V2Error(f"sum of {f.name}: {v!r} is not a sum")


def _add(a: Any, b: Any) -> Any:
    if a is None:
        return b
    return dec_add(a, b) if isinstance(a, decimal.Decimal) else a + b


def _quotient(total: Any, n: int, scale: int, mode: Rounding) -> decimal.Decimal:
    """``total / n`` at ``scale`` places, rounded once, from the integers."""
    if isinstance(scale, bool) or not isinstance(scale, int) or not 0 <= scale <= MAX_DIGITS:
        raise V2Error(f"avg: scale {scale!r} must be an integer from 0 to {MAX_DIGITS}")
    if mode != "exact" and mode not in _MODES:
        raise ValueError(f"avg: unknown rounding mode {mode!r}")
    sign, digits, exp = decimal.Decimal(total).as_tuple()
    units = int("".join(map(str, digits)))
    shift = scale + cast(int, exp)
    num, den = units * 10 ** max(shift, 0), n * 10 ** max(-shift, 0)
    q, r = divmod(num, den)
    if r:
        half = 2 * r - den  # below, at or above one half
        if mode == "exact":
            raise V2Error(f"avg: {total} / {n} does not end at {scale} places")
        negative = bool(sign)
        away = {
            "down": False,
            "up": True,
            "floor": negative,
            "ceiling": not negative,
            "half-up": half >= 0,
            "half-even": half > 0 or (half == 0 and q % 2 == 1),
        }[mode]
        q += away
    return _checked(decimal.Decimal((1 if sign and q else 0, tuple(map(int, str(q))), -scale)))


# ---- listings (sdk-dsl 3.2, OliviaDB/oliviadb#353) ----


@dataclass(frozen=True)
class Cursor:
    """Where a listing goes on: opaque text, to be stored and given back to ``after``."""

    text: str

    def __str__(self) -> str:
        return self.text

    @staticmethod
    def _of(listing: str, order: str, version: str, after: str) -> Cursor:
        raw = json.dumps([listing, order, version, after], separators=(",", ":"))
        return Cursor(raw.encode("utf-8").hex())

    def _parts(self) -> tuple[str, str, str, str]:
        try:
            v = json.loads(bytes.fromhex(self.text).decode("utf-8"))
        except ValueError:
            v = None
        if not (isinstance(v, list) and len(v) == 4 and all(isinstance(x, str) for x in v)):
            raise V2Error("this text is not a cursor of a listing")
        return v[0], v[1], v[2], v[3]


def key_bound(wire: Mapping[str, Any], names: Sequence[str]) -> str:
    """The text of a ``from``/``to`` bound: the leading key parts that are given, in the key's order."""
    parts: list[str] = []
    for i, n in enumerate(names):
        x = wire.get(n)
        if x is None:
            later = [m for m in names[i + 1 :] if wire.get(m) is not None]
            if later:
                raise V2Error(f"a bound names the leading parts of the key: {later[0]} is given without {n}")
            break
        parts.append(encode_key_part(x if isinstance(x, str) else str(x)))
    if not parts:
        raise V2Error("a bound names at least the first part of the key")
    return ",".join(parts)


def value_bound(value: Any) -> str:
    """The text of a ``from``/``to`` bound of an index listing: its last part."""
    return encode_key_part(value if isinstance(value, str) else str(value))


B = TypeVar("B")
C = TypeVar("C")


@dataclass(frozen=True)
class Listing(Generic[T, B, C]):
    """One listing a profile grants, made by the generated ``list_...`` function: the options are methods
    that each return a new listing; :meth:`Db.list` reads a page, :meth:`Db.all` every item."""

    path: str
    read: Callable[[Mapping[str, Any]], Any]
    bound: Callable[[B], str] | None
    state_allowed: bool
    #: The most nodes one request may examine: the grant's ``limit``.
    grant_limit: int | None = None
    index: str | None = None
    index_key: str = ""
    _from: str | None = None
    _to: str | None = None
    _after: Cursor | None = None
    _limit: int | None = None
    _desc: bool = False
    _where: str | None = None
    _as_of: str | None = None
    _snapshot: str | None = None

    def _bound_text(self, b: B) -> str:
        if self.bound is None:
            raise V2Error(f"the listing {self.path} has no from or to: its type has no key")
        return self.bound(b)

    def from_(self, bound: B) -> Listing[T, B, C]:
        """Starts at these leading key parts (inclusive): the lower end, in either order."""
        return replace(self, _from=self._bound_text(bound))

    def to(self, bound: B) -> Listing[T, B, C]:
        """Ends at these leading key parts (inclusive)."""
        return replace(self, _to=self._bound_text(bound))

    def after(self, cursor: Cursor) -> Listing[T, B, C]:
        """Goes on behind a page's ``cursor``."""
        return replace(self, _after=cursor)

    def limit(self, n: int) -> Listing[T, B, C]:
        """The most items of one page."""
        return replace(self, _limit=n)

    def descending(self) -> Listing[T, B, C]:
        """Reverse key order."""
        if self.index is not None:
            raise V2Error("an index listing has no descending order")
        return replace(self, _desc=True)

    def where(self, condition: C) -> Listing[T, B, C]:
        """Only the items the condition holds for (the generated ``...Cond``)."""
        c = cast(Any, condition).to_cond()
        return replace(self, _where=json.dumps(c, separators=(",", ":")))

    def as_of(self, version: Version | _dt.datetime) -> Listing[T, B, C]:
        """The state at a version or a moment (the profile must say ``as_of allowed``)."""
        from .dsl import as_of_text

        return replace(self, _as_of=str(version) if isinstance(version, Version) else as_of_text(version))

    def snapshot(self, snapshot: Literal["required", "any"]) -> Listing[T, B, C]:
        """``"required"``: all pages from one state, or the server's ``ForbiddenError`` (the profile does
        not say ``as_of allowed``). ``"any"``: such a profile is read over the data as they change.
        Without it a page read is ``"any"`` and a total (:meth:`Db.sum`, ...) is ``"required"``."""
        if snapshot not in ("required", "any"):
            raise V2Error(f'snapshot is "required" or "any", not {snapshot!r}')
        return replace(self, _snapshot=snapshot)

    @property
    def _id(self) -> str:
        return self.path if self.index is None else f"index:{self.index}:{self.index_key}"


@dataclass(frozen=True)
class Page(Generic[T]):
    """One page of a listing."""

    items: list[T]
    #: Where the listing goes on; None after the last page. A page may hold no item and still have one.
    cursor: Cursor | None
    #: Whether everything this listing read up to and including this page came from one state.
    one_state: bool
    version: Version
    listing: Listing[T, Any, Any]

    @property
    def has_more(self) -> bool:
        return self.cursor is not None


# ---- includes (sdk-dsl 3.7) ----


@dataclass(frozen=True)
class Include(Generic[T, R]):
    """A ``ref`` field of the items of a page, made by the generated ``...Include`` classes:
    :meth:`Db.include` reads the nodes it names."""

    #: The type path of the target (``Account/Txn``).
    target: str
    #: The reference's text of one item; None when unset.
    ref: Callable[[T], str | None]
    read: Callable[[Mapping[str, Any]], R]

    def _path(self, text: str) -> str:
        types, keys = self.target.split("/"), text.split("/")
        if len(types) != len(keys):
            raise V2Error(f"a reference to {self.target} names {len(types)} levels, got {text!r}")
        return "/".join(f"{t}/{k}" for t, k in zip(types, keys, strict=True))


@dataclass(frozen=True)
class Included(Generic[T, R]):
    """A page and the nodes a reference field of its items names."""

    page: Page[T]
    #: The targets that were read, by the reference's text.
    targets: Mapping[str, R]
    #: The targets whose own read failed (forbidden, not found), by the reference's text.
    failed: Mapping[str, OliviaDbError]
    #: Whether the page and the targets are of one state.
    one_state: bool

    def get(self, ref: Ref[Any] | None) -> R | None:
        """The target a reference names; None when it is unset or in ``failed``."""
        return None if ref is None else self.targets.get(ref.text)


# ---- watches (sdk-dsl 3.8) ----


if TYPE_CHECKING:
    from .dsl import ReadWatch

    Watching = ReadWatch


def watching(levels: Sequence[tuple[str, Any]], reads: Mapping[str, Callable[[Mapping[str, Any]], Any]]) -> Any:
    """Used by the generated ``watch_...`` functions: the path of the levels (a level's type name and its key,
    None for any node of the level) and the reads of the types a change may be of."""
    from .dsl import ReadWatch

    path = "/".join(f"{encode_key_part(leaf)}/*" if key is None else node_path(key) for leaf, key in levels)
    return ReadWatch(path, reads)


# ---- subtrees (sdk-dsl 3.6) ----


M = TypeVar("M")
S = TypeVar("S")
T_co = TypeVar("T_co", covariant=True)


class _Readable(Protocol[T_co]):
    """A generated subtree class."""

    def from_wire(self, node: Mapping[str, Any], /) -> T_co: ...


@dataclass(frozen=True)
class Tree(Generic[T]):
    """A node and what is under it, read from one state (:meth:`Db.get_tree`)."""

    value: T
    #: The version of the state the whole tree was read from.
    version: Version
    #: The listings the server cut (``each``, or more than 1000 nodes): the listing's path and where it goes on.
    cuts: Mapping[str, str]

    @property
    def complete(self) -> bool:
        return not self.cuts

    def rest(self, listing: Listing[M, B, C]) -> Listing[M, B, C] | None:
        """What the tree left out of ``listing`` (a generated ``list_...`` under a node of the tree), as a
        listing that starts behind the last node the tree holds; None when the tree holds all of it. It is
        read at the tree's state; without ``as_of allowed`` as the data are now, and its page says so."""
        after = self.cuts.get(listing.path)
        if after is None or listing.index is not None:
            return None
        version = str(self.version) if listing.state_allowed else ""
        return listing.after(Cursor._of(listing._id, "asc", version, after))


_List = list


class Db:
    """Sends version 2 keys, drafts, patches and finds. ``client`` is an ``OliviaDbClient`` (HTTP) or a
    ``NativeClient``; refusals are the client's ``OliviaDbError`` family."""

    def __init__(self, client: Any) -> None:
        from .dsl import _Conn

        self._conn = _Conn(client)

    def get(self, read: Any, *keys: Any) -> Any:
        """The node ``keys`` name, as the generated read class ``read`` shows it (a node the profile's
        ``get`` does not show fields of raises ``V2Error`` naming the field)."""
        from .dsl import Path

        v = self._conn.read(Path.from_text(node_path(*keys)), {}, False)
        return read.from_wire(v)

    def get_versioned(self, read: Any, *keys: Any) -> Versioned[Any]:
        """:meth:`get` and the version the node was read at: ``if_version`` of a later write refuses
        it (412) when the node changed since (spec native-protocol.md 4.11)."""
        from .dsl import Path

        v = self._conn.read(Path.from_text(node_path(*keys)), {}, False)
        return Versioned(read.from_wire(v), Version.member(v, "version"))

    def get_tree(
        self,
        read: _Readable[S],
        *keys: Any,
        each: int | None = None,
        as_of: Version | _dt.datetime | None = None,
    ) -> Tree[S]:
        """The node ``keys`` name with what is under it, as the generated subtree class ``read`` holds it,
        from one state (``?tree=true``; the profile must ``get`` the node's ``**``). ``each`` keeps the first
        children of every listing under the node; what is left out is in ``Tree.cuts`` (:meth:`Tree.rest`)."""
        from .dsl import Path, as_of_text

        q = {"tree": "true"}
        if each is not None:
            q["each"] = str(each)
        if as_of is not None:
            q["as_of"] = str(as_of) if isinstance(as_of, Version) else as_of_text(as_of)
        v = self._conn.read(Path.from_text(node_path(*keys)), q, False)
        cut = v.get("next")
        cuts = {k: n for k, n in cut.items() if isinstance(n, str)} if isinstance(cut, dict) else {}
        return Tree(read.from_wire(v), Version.member(v, "version"), cuts)

    def get_as_of(self, read: Any, as_of: Version | _dt.datetime, *keys: Any) -> Any:
        """:meth:`get` of the state at a version or a moment (``written.version``, a ``datetime`` with a time
        zone): a time reads the newest state at or before it (spec native-protocol.md 4.10; the profile must
        say ``as_of allowed``; OliviaDB/oliviadb#325)."""
        from .dsl import Path, as_of_text

        text = str(as_of) if isinstance(as_of, Version) else as_of_text(as_of)
        return read.from_wire(self._conn.read(Path.from_text(node_path(*keys)), {"as_of": text}, False))

    def list(self, listing: Listing[T, Any, Any]) -> Page[T]:
        """One page of a listing."""
        order = "desc" if listing._desc else "asc"
        after, pinned = None, listing._as_of
        one_state = True
        if listing._after is not None:
            of, o, version, after = listing._after._parts()
            if (of, o) != (listing._id, order):
                raise V2Error(f"the cursor is of another listing or order ({of} {o}), not of {listing._id} {order}")
            pinned = pinned or version or None
            if pinned is None and listing._snapshot == "required":
                raise V2Error("the cursor carries no state: it is of a listing read without one")
            one_state = pinned is not None
        q: dict[str, str] = {}
        for name, value in (
            ("from", listing._from),
            ("to", listing._to),
            ("after", after),
            ("limit", None if listing._limit is None else str(listing._limit)),
            ("order", "desc" if listing._desc else None),
            ("where", listing._where),
            ("as_of", pinned),
        ):
            if value is not None:
                q[name] = value
        if listing.index is None:
            from .dsl import Path

            v = self._conn.read(Path.from_text(listing.path), q, True)
            items = [listing.read(n) for n in v.get("nodes") or []]
            nxt = v.get("next") if isinstance(v.get("next"), str) else None
            shown = Version.from_json(v.get("version"))
        else:
            if listing.index_key:
                q["key"] = listing.index_key
            hits, nxt, number = self._conn.lookup_page(listing.index, q)
            items = [cast(T, FindHit(p, r, None if root is None else listing.read(root))) for p, r, root in hits]
            shown = Version.from_json(number)
        if pinned is None and (listing.state_allowed or listing._snapshot == "required"):
            pinned = str(shown)
        cursor = None if nxt is None else Cursor._of(listing._id, order, pinned or "", nxt)
        return Page(items, cursor, one_state, shown, listing)

    def next(self, page: Page[T]) -> Page[T] | None:
        """The page after ``page``, or None after the last."""
        return None if page.cursor is None else self.list(page.listing.after(page.cursor))

    def all(self, listing: Listing[T, Any, Any]) -> Walk[T]:
        """Every item of the listing, a page at a time; a page that cannot be read raises. ``one_state``
        of the answer says whether everything read came from one state."""

        from .dsl import Walk

        def items(walk: Walk[T]) -> Iterator[T]:
            page: Page[T] | None = self.list(listing)
            while page is not None:
                walk.one_state = walk.one_state and page.one_state
                yield from page.items
                page = self.next(page)

        return Walk(items)

    def _totals(self, listing: Listing[Any, Any, Any], params: Mapping[str, str]) -> Iterator[Mapping[str, Any]]:
        """The answers of an aggregate over a whole listing, a request per page, in one state."""
        if listing.index is not None:
            raise V2Error("the listing of an index has no totals: the server has no aggregate over an index")
        for name, given in (
            ("limit", listing._limit),
            ("after", listing._after),
            ("descending", listing._desc or None),
        ):
            if given is not None:
                raise V2Error(f"a total is of the whole listing: it takes no {name}")
        pinned = listing._as_of
        pin = True
        after: str | None = None
        while True:
            q = {
                "limit": str(min(listing.grant_limit or 1000, 1000)),
                "count": "true",  # over the native protocol the answer is then JSON, not rows
                **params,
            }
            for name, value in (
                ("from", listing._from),
                ("to", listing._to),
                ("where", listing._where),
                ("after", after),
                ("as_of", pinned),
            ):
                if value is not None:
                    q[name] = value
            try:
                v = self._conn.json_read(False, listing.path, q)
            except OliviaDbError as e:
                if listing._snapshot != "any" or not (pin and listing._as_of is None and pinned and e.refuses_as_of):
                    raise
                pinned, pin = None, False
                continue
            yield v
            if pinned is None and pin:
                pinned = str(Version.from_json(v.get("version")))
            nxt = v.get("next")
            if not isinstance(nxt, str):
                return
            if nxt == after:
                raise V2Error("the total's next did not advance: stopped instead of reading the same page again")
            after = nxt

    def count(self, listing: Listing[Any, Any, Any]) -> int:
        """How many items the listing has."""
        return sum(int(v["count"]) for v in self._totals(listing, {}))

    def _aggregate(self, listing: Listing[Any, Any, Any], op: str, f: GroupField[Any, Any]) -> Iterator[Any]:
        for v in self._totals(listing, {"aggregate": f"{op}:{f.name}"}):
            a = v.get("aggregate")
            if not isinstance(a, dict):
                raise V2Error(f"{op} of {f.name}: no aggregate in the answer")
            yield a

    def sum(self, listing: Listing[R, Any, Any], field: SumField[R, T]) -> T | None:
        """The exact sum of an integer or decimal field, ``None`` for no value."""
        total: Any = None
        for a in self._aggregate(listing, "sum", field):
            if a.get("value") is not None:
                total = _add(total, _total(field, a["value"]))
        return cast("T | None", total)

    def avg(
        self, listing: Listing[R, Any, Any], field: SumField[R, Any], scale: int, rounding: Rounding
    ) -> decimal.Decimal | None:
        """The sum divided by the number of values, at ``scale`` places; ``None`` for no value."""
        total: Any = None
        n = 0
        for a in self._aggregate(listing, "sum", field):
            if a.get("value") is not None:
                total = _add(total, _total(field, a["value"]))
                n += int(a["values"])
        return None if total is None else _quotient(total, n, scale, rounding)

    def _extreme(self, listing: Listing[R, Any, Any], op: str, field: OrderField[R, T]) -> T | None:
        best: Any = None
        for a in self._aggregate(listing, op, field):
            if a.get("value") is not None:
                x: Any = field.codec.decode(a["value"])
                if best is None or (x < best if op == "min" else x > best):
                    best = x
        return cast("T | None", best)

    def min(self, listing: Listing[R, Any, Any], field: OrderField[R, T]) -> T | None:
        """The least value of a field, ``None`` for no value."""
        return self._extreme(listing, "min", field)

    def max(self, listing: Listing[R, Any, Any], field: OrderField[R, T]) -> T | None:
        """The greatest value of a field, ``None`` for no value."""
        return self._extreme(listing, "max", field)

    def group_by(
        self,
        listing: Listing[R, Any, Any],
        *keys: GroupField[R, Any],
        sum: SumField[R, Any] | None = None,
    ) -> _List[Group]:
        """One group per distinct value of one to four keys (fields, or :func:`year`, :func:`month`,
        :func:`day` of one), with its count and, with ``sum``, its exact sum. In the order the server
        gave the groups first."""
        names = [k.name for k in keys]
        if not 1 <= len(names) <= 4 or len(set(names)) != len(names):
            raise V2Error(f"group_by takes one to four different keys, not {names}")
        params = {"group_by": ",".join(names)}
        if sum is not None:
            params["aggregate"] = f"sum:{sum.name}"
        merged: dict[str, list[Any]] = {}
        for v in self._totals(listing, params):
            groups = v.get("groups")
            if not isinstance(groups, list):
                raise V2Error("group_by: no groups in the answer")
            for g in groups:
                raw = g["key"]
                at = json.dumps([raw.get(n) for n in names])
                cur = merged.setdefault(at, [raw, 0, None])
                cur[1] += int(g["count"])
                a = g.get("aggregate")
                if sum is not None and isinstance(a, dict) and a.get("value") is not None:
                    cur[2] = _add(cur[2], _total(sum, a["value"]))
        return [
            Group({k.name: None if raw.get(k.name) is None else k.codec.decode(raw[k.name]) for k in keys}, n, x)
            for raw, n, x in merged.values()
        ]

    def send(self, txn: Txn) -> Written:
        """Commit the operations of ``txn`` as one transaction."""
        if not txn.ops:
            raise V2Error("a transaction has no operation to send")
        body: dict[str, Any] = {"ops": txn.ops}
        if txn.idempotency_key is not None:
            body["idempotency_key"] = txn.idempotency_key
        if txn.txn_id is not None:
            body["txn_id"] = txn.txn_id
        try:
            return Written.from_wire(self._conn.txn(body))
        except ConditionFailedError as e:
            p = e.problem
            i, phase, c = p.get("op_index"), p.get("phase"), p.get("condition")
            if isinstance(i, int) and isinstance(phase, str) and isinstance(c, int) and i < len(txn.ops):
                sent = txn.ops[i].get(phase) or []
                if c < len(sent):
                    e.failed_condition = sent[c]
            raise

    def txn_result(self, key: str) -> Written | None:
        """The stored result of the transaction sent under the idempotency key ``key``, without
        writing (spec ``schema.md`` 6.4): ``None`` when no request with the key has committed, so
        sending it is safe; ``ConflictError`` (409 ``in-progress``, retryable) while one is running.
        Ask before building a transaction from data you read. Needs a server of 0.7 or later: an
        older one is ``NotSupportedError``."""
        from . import InvalidRequestError, NotFoundError
        from .dsl import _lookup_refused, check_idempotency_key

        if check_idempotency_key(key) is None:
            raise ValueError("idempotency_key must be a string of 1 to 255 characters")
        try:
            return Written.from_wire(self._conn.txn({"idempotency_key": key, "lookup": True}))
        except NotFoundError:
            return None
        except InvalidRequestError as e:
            raise _lookup_refused(e) from e

    def transaction(
        self, build: Callable[[Txn], Any], *, idempotency_key: str | None = None, txn_id: str | None = None
    ) -> Written:
        """``build`` collects operations on a new :class:`Txn`; they are sent once, as one transaction."""
        t = Txn(self)
        t.idempotency_key = idempotency_key
        t.txn_id = txn_id
        build(t)
        return self.send(t)

    def run_txn(
        self, f: Callable[[Txn], Any], *, retries: int | None = None, idempotency_key: str | None = None
    ) -> Written:
        """:meth:`transaction` that runs ``f`` again after a 412 for a version this run read itself
        (``t.read``, ``t.update_checked``, or ``t.peek`` with its version given to ``t.unchanged_since``),
        at most ``retries`` times (default 3; 0 runs it once). A stale version the caller gave, or one
        read outside ``t``, and a failed ``check`` or condition are raised at once.

        ``f`` **may run more than once**, each time with a new ``Txn`` (``t.attempt`` is the number of the
        run): it must not do anything that cannot be repeated; do that after ``run_txn`` returns."""
        from .dsl import TXN_RETRIES, _rerun_pause

        n = TXN_RETRIES if retries is None else retries
        if n < 0:
            raise ValueError("retries must not be negative")
        last: OliviaDbError | None = None
        failed: list[dict[str, Any]] | None = None
        for attempt in range(1, n + 2):
            if attempt > 1:
                time.sleep(_rerun_pause(attempt - 1))
            t = Txn(self)
            t.idempotency_key = idempotency_key
            t.attempt = attempt
            try:
                f(t)
                if last is not None and t.ops == failed:
                    raise last  # the request that was just refused cannot succeed (OliviaDB/oliviadb#262)
                return self.send(t)
            except OliviaDbError as e:
                if (
                    e is last
                    or e.status != 412
                    or e.problem.get("field") is not None
                    or isinstance(e, ConditionFailedError)
                    or not t._may_run_again(e)
                ):
                    raise
                last, failed = e, t.ops
        assert last is not None
        raise last

    def insert(
        self,
        draft: Any,
        *keys: Unpack[tuple[Unpack[tuple[Any, ...]], CanInsert]],
        idempotency_key: str | None = None,
        txn_id: str | None = None,
        returning: Any = None,
    ) -> WrittenReturning[Any] | Written:
        """One insert; with ``returning`` a read class the answer is a :class:`WrittenReturning`."""
        return self._one(lambda t: t.insert(draft, *keys, returning=returning), idempotency_key, txn_id)

    def insert_auto(
        self,
        draft: Any,
        key: type[CanInsert],
        *parents: Any,
        idempotency_key: str | None = None,
        txn_id: str | None = None,
        returning: Any = None,
    ) -> WrittenReturning[Any] | Written:
        """One insert of a node whose last key part the server assigns (:meth:`Txn.insert_auto`); the new
        node's path is ``written.results[0].path`` and, with ``returning``, its key is in the typed read."""
        return self._one(lambda t: t.insert_auto(draft, key, *parents, returning=returning), idempotency_key, txn_id)

    def put(
        self,
        draft: Any,
        *keys: Unpack[tuple[Unpack[tuple[Any, ...]], CanPut]],
        idempotency_key: str | None = None,
        txn_id: str | None = None,
        **guards: Any,
    ) -> WrittenReturning[Any] | Written:
        """One ``put`` (:meth:`Txn.put`)."""
        return self._one(lambda t: t.put(draft, *keys, **guards), idempotency_key, txn_id)

    def _one(
        self, op: Callable[[Txn], Handle[Any] | None], idempotency_key: str | None, txn_id: str | None = None
    ) -> WrittenReturning[Any] | Written:
        h: _List[Handle[Any] | None] = []
        w = self.transaction(lambda t: h.append(op(t)), idempotency_key=idempotency_key, txn_id=txn_id)
        if h[0] is not None:
            return WrittenReturning(w, w.get(h[0]))
        return w

    def update(
        self,
        patch: Any,
        *keys: Unpack[tuple[Unpack[tuple[Any, ...]], CanUpdate]],
        idempotency_key: str | None = None,
        txn_id: str | None = None,
        **guards: Any,
    ) -> WrittenReturning[Any] | Written:
        """One update with ``where``, ``after``, ``if_version``, ``aggregate`` and ``returning`` (see
        :meth:`Txn.update`); with ``returning`` a read class the answer is a :class:`WrittenReturning`."""
        h: _List[Handle[Any] | None] = []
        w = self.transaction(
            lambda t: h.append(t.update(patch, *keys, **guards)), idempotency_key=idempotency_key, txn_id=txn_id
        )
        if h[0] is not None:
            return WrittenReturning(w, w.get(h[0]))
        return w

    def delete(
        self,
        *keys: Unpack[tuple[Unpack[tuple[Any, ...]], CanDelete]],
        idempotency_key: str | None = None,
        txn_id: str | None = None,
        **guards: Any,
    ) -> Written:
        return self.transaction(lambda t: t.delete(*keys, **guards), idempotency_key=idempotency_key, txn_id=txn_id)

    def outcome(self, txn_id: str) -> Any:
        """What became of the write with this transaction handle (:meth:`oliviadb.OliviaDbClient.outcome`)."""
        return self._conn.outcome(txn_id)

    def get_many(self, read: Any, *nodes: Sequence[Any]) -> BatchAnswer[Any]:
        """Several nodes in one request and one snapshot (``POST /v1/aggregates:batchGet``), at most 100: each node is
        the keys of its levels, and one that is not there or not granted fails alone."""
        paths = [node_path(*keys) for keys in nodes]
        v = self._conn.batch_get({"paths": paths})
        results = v.get("results")
        if not isinstance(results, list) or len(results) != len(paths):
            raise V2Error(f"batchGet: {v!r} for {len(paths)} paths")
        items = [
            BatchItem(p, read.from_wire(r.get("node")), None)
            if r.get("status") == 200
            else BatchItem(p, None, OliviaDbError.of(int(r.get("status") or 0), r.get("error") or {}))
            for p, r in zip(paths, results, strict=True)
        ]
        return BatchAnswer(items, Version.parse(str(v.get("version"))))

    def include(self, page: Page[T], include: Include[T, R]) -> Included[T, R]:
        """The nodes the field of ``include`` names in the items of ``page``, each read once
        (``POST /v1/aggregates:batchGet``, 100 in a request), at the page's version when the profile
        says ``as_of allowed`` (spec sdk-dsl 3.7)."""
        texts = _List(dict.fromkeys(t for t in (include.ref(m) for m in page.items) if t))
        listing = page.listing
        pinned = listing.state_allowed or listing._snapshot == "required"
        targets: dict[str, R] = {}
        failed: dict[str, OliviaDbError] = {}
        for i in range(0, len(texts), 100):
            chunk = texts[i : i + 100]
            body: dict[str, Any] = {"paths": [include._path(t) for t in chunk]}
            if pinned:
                body["as_of"] = str(page.version)
            v = self._conn.batch_get(body)
            results = v.get("results")
            if not isinstance(results, list) or len(results) != len(chunk):
                raise V2Error(f"batchGet: {v!r} for {len(chunk)} paths")
            for text, r in zip(chunk, results, strict=True):
                if r.get("status") == 200:
                    targets[text] = include.read(r.get("node"))
                    continue
                error = OliviaDbError.of(int(r.get("status") or 0), r.get("error") or {})
                if listing._snapshot == "required" and not listing.state_allowed:
                    raise error
                failed[text] = error
        one_state = page.one_state and (listing.state_allowed or not texts)
        return Included(page, targets, failed, one_state)

    def changes(
        self,
        *paths: Any,
        from_: str = "now",
        buffer: int | None = None,
        poll: float | None = None,
    ) -> Any:
        """The changes under the typed paths (``Watchable``) as they come, over HTTP and the native
        protocol (spec ``sdk-dsl.md`` 8): :meth:`oliviadb.dsl.Db.watch_stream`, a ``WatchStream`` with
        ``position``, resumption and ``PositionExpired``."""
        from . import dsl

        options: dict[str, Any] = {"from_": from_}
        if buffer is not None:
            options["buffer"] = buffer
        if poll is not None:
            options["poll"] = poll
        return dsl.Db(self._conn.http or self._conn.native).watch_stream(*paths, **options)

    def lookup(self, read: Any, index: str, *key: str) -> _List[FindHit[Any]]:
        """Every hit of an index's key (``GET /v1/lookup/{index}``; the pages are followed to the end): ``key`` has
        the text of each key value, not encoded. ``find`` asks by the fields and lets the server choose the index."""
        encoded = ",".join(encode_key_part(k) for k in key)
        return [
            FindHit(path, record, None if root is None else read.from_wire(root))
            for path, record, root in self._conn.lookup(index, encoded)
        ]

    def search(
        self, read: Any, aggregate: str, query: str, *, limit: int | None = None, budget: int | None = None
    ) -> _List[Scored[Any]]:
        """Ranked text search over an aggregate (``POST /v1/search/{aggregate}``): at most ``limit`` roots, within
        ``budget`` tokens."""
        body: dict[str, Any] = {"query": query}
        if limit is not None:
            body["limit"] = limit
        if budget is not None:
            body["budget"] = budget
        return [Scored(score, read.from_wire(node)) for node, score in self._conn.search(aggregate, body)]

    def vector_search(
        self, read: Any, index: str, near: str | Sequence[float], *, limit: int | None = None
    ) -> _List[Scored[Any]]:
        """The nodes of a vector index nearest to a text (the server embeds it with the index's model) or to a vector
        (``POST /v1/vector-search/{index}``), at most ``limit`` (the server's default is 10)."""
        body: dict[str, Any] = {"query": near} if isinstance(near, str) else {"vector": list(near)}
        if limit is not None:
            body["limit"] = limit
        results = self._conn.vector_search(index, body).get("results")
        if not isinstance(results, list):
            raise V2Error("vector search: no results")
        return [Scored(float(h.get("score") or 0.0), read.from_wire(h)) for h in results]

    def find(self, f: Find[T], *, limit: int | None = None, after: str | None = None) -> FindAnswer[T]:
        """Sends ``f`` (``GET /v1/find/{type}``) and reads the answer: one page, with ``next``."""
        from .dsl import enc
        from .native import find_params

        params = {
            k: v for k, v in (("limit", None if limit is None else str(limit)), ("after", after)) if v is not None
        }
        if self._conn.http is not None:
            # The key values are percent-encoded to join them (find_params), and every query value again as a
            # query value; the native protocol sends the first form (as the TypeScript client's find does).
            q = find_params(f.by, f.key, params)
            query = "&".join(f"{k}={urllib.parse.quote(v, safe='')}" for k, v in q.items())
            type_path = "/".join(enc(x) for x in f.type_path.split("/"))
            return f.answer(self._conn.http.request("GET", f"/v1/find/{type_path}?{query}"))
        _st, v = self._conn.native.find(f.type_path, f.by, f.key, params)
        return f.answer(v)
