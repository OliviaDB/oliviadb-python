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
import json
import re
import time
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass
from typing import Any, Generic, Literal, NoReturn, TypeVar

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
    m = re.fullmatch(r"(-?)(\d+)(?:\.(\d+))?", text)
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
    ctx = _ctx()
    q = decimal.Decimal(1).scaleb(-scale)
    if mode == "exact":
        try:
            return _checked(ctx.quantize(a, q))
        except decimal.Inexact:
            raise V2Error(f"rescaling {a} to {scale} places would drop a non-zero digit") from None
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
            if isinstance(v, str) and re.fullmatch(r"\d{4}-\d{2}-\d{2}", v)
            else _bad("date", v)
        )
    except ValueError:
        return _bad("date", v)


def _timestamp(v: Any) -> _dt.datetime:
    if isinstance(v, str):
        try:
            t = _dt.datetime.fromisoformat(v.replace("z", "Z"))
        except ValueError:
            t = None
        if t is not None and t.tzinfo is not None:
            return t.astimezone(_dt.timezone.utc)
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
        n = v if isinstance(v, int) else int(v) if isinstance(v, str) and re.fullmatch(r"-?\d+", v) else _bad(name, v)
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
