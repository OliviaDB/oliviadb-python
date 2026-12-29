# SPDX-License-Identifier: Apache-2.0
"""Client of OliviaDB's native protocol (``native-protocol.md`` of the specification repository).

One long-lived connection (TCP, TLS or a Unix socket) carries many requests at once, from
several threads. Reads are answered as rows: each node's stored key component and value
bytes, described by type descriptors the connection receives once; a field is decoded only
when it is read (``node.str(f)``, ``node.int(f)``, ``node.decimal(f)``, ...). Writes are
acknowledged with the HTTP API's JSON answer; agent memory and state stay on HTTP
(``OliviaDbClient``)::

    db = NativeClient.connect_tls("localhost", 7655, "token", api_key, ca_file="oliviadb-ca.pem")
    rows = db.get("Customer/C1", {"tree": "true"})
    for n in rows.nodes():
        f = n.desc.field("amount")
        if f:
            print(n.desc.type_name, n.decimal(f))
    db.close()

``Rows.to_json`` gives a result as the HTTP API's JSON answer (for debugging and the contract
tests, which compare the two). Failures raise ``OliviaDbError`` (an error frame: the HTTP
status and problem document), ``NativeProtocolError`` or ``OSError``.
"""

from __future__ import annotations

import collections
import contextlib
import functools
import json
import queue
import random
import socket
import ssl
import struct
import sys
import threading
import time
import urllib.parse
import weakref
from collections.abc import Callable, Iterator, Mapping, Sequence
from dataclasses import dataclass, field, replace
from decimal import Decimal
from typing import Any, TypeVar, cast

from . import (
    _NO_TXN_ID,
    RETRY_FOR,
    AuthenticationError,
    ConnectionClosedError,
    NotSupportedError,
    OliviaDbError,
    OutcomeUnknownError,
    ReconnectEvent,
    RequestEvent,
    RequestHooks,
    TraceparentSource,
    UnavailableError,
    _add_listener,
    _call_hooks,
    _closed,
    _emit,
    _final_failure,
    _is_tls_failure,
    _logging,
    _outcome_unknown,
    _remove_listener,
    _traceparent_of,
    _unavailable,
    _warn_clear_text,
)
from ._tls import client_context
from ._token import Token, TokenSource
from .txnid import CAPABILITY, new_txn_id, op_paths

_T = TypeVar("_T")

_HEADER = 10
#: The largest offset or length a descriptor gives (spec section 5, "What a client refuses").
_MAX_SIZE = 2**31 - 1
_I128_END = 1 << 127
#: ``max_frame`` where READY has not said another (spec section 2).
_DEFAULT_MAX_FRAME = 1 << 20
_MORE = 0x02
_HELLO, _READY, _AUTH, _AUTH_OK = 0x01, 0x02, 0x03, 0x04
#: The most change records a stream holds that the reader has not taken: the credit granted to the
#: server (spec ``sdk-dsl.md`` 8).
DEFAULT_CHANGE_CREDIT = 256
#: Against a server without credit (older than 0.6), the most frames a change stream keeps before
#: it fails with ``change-buffer-full``.
CHANGE_BUFFER_WITHOUT_CREDIT = 65_536
#: The feature a server lists when it does credit.
_CREDIT_FEATURE = "watch.start-ack"
_CATALOG_FEATURE = "catalog.native"
_CREDIT = 0x23

_REQUEST, _DESCRIBE, _ROWS, _JSON, _ERROR, _CHANGE, _END, _UNDESCRIBE, _STARTED = (
    0x10,
    0x11,
    0x12,
    0x13,
    0x14,
    0x15,
    0x16,
    0x17,
    0x18,
)
_CANCEL = 0x20
_PING = 0x21

#: How often a quiet connection is kept open with a PING by default, in seconds: the server
#: closes a connection with no frame in either direction for ``idle_timeout`` (300 s by
#: default; spec ``native-protocol.md`` section 3, "Clients send PING to keep a quiet
#: connection open").
KEEPALIVE = 60.0


# The builtins, for annotations inside Node (whose str and int methods shadow them).
_Str = str
_Int = int


class NativeProtocolError(OliviaDbError):
    """A frame the server sent that this client cannot read (a protocol error). It is an
    ``OliviaDbError`` (status 0: no HTTP status), so one ``except OliviaDbError`` covers it."""

    def __init__(self, detail: str = "") -> None:
        super().__init__(0, {"type": "native-protocol-error", "detail": detail})

    def __str__(self) -> str:
        return str(self.detail)


class _TlsAlert(OSError):
    """The peer of a plain connection answered with a TLS alert."""


class NativeConnectError(UnavailableError, ConnectionError):
    """The connection could not be made: refused or reset, no answer to the handshake, a TLS handshake
    that failed (a certificate the CA does not vouch for) or a server that did not select ALPN
    ``oliviadb/1``. Nothing was applied. It is retryable, except a certificate that is not trusted.
    It is an ``OliviaDbError`` (``UnavailableError``, status 503) and still a ``ConnectionError``
    (an ``OSError``), so either ``except`` sees it."""

    def __init__(self, detail: str, retryable: bool = True) -> None:
        UnavailableError.__init__(self, 503, {"type": "unavailable", "detail": detail, "retryable": retryable})

    @classmethod
    def failed(cls, detail: str, cause: BaseException) -> NativeConnectError:
        """The error of a connect that failed with ``cause``."""
        if _is_tls_failure(cause):
            return cls(f"{detail} (the server's certificate is not trusted: pass ca_file=)", retryable=False)
        if isinstance(cause, _TlsAlert):
            return cls(f"{detail} (is this a TLS port? use connect_tls)", retryable=False)
        if _final_failure(cause):
            return cls(f"{detail} (does the port speak TLS?)", retryable=False)
        return cls(detail)

    def __str__(self) -> str:
        return str(self.detail)


def _open_socket(host: str, port: int, timeout: float | None) -> socket.socket:
    try:
        return socket.create_connection((host, port), timeout)
    except OSError as e:
        raise NativeConnectError(f"{host}:{port}: {e}") from e


def _text(b: bytes) -> str:
    try:
        return b.decode("utf-8")
    except UnicodeDecodeError:
        raise NativeProtocolError("a string that is not UTF-8") from None


# ---- body fields (spec section 2: big-endian integers, LEB128 varints) ----


class _Rd:
    def __init__(self, b: bytes, p: int = 0) -> None:
        self.b = b
        self.p = p

    def take(self, n: int) -> bytes:
        if n < 0 or self.p + n > len(self.b):
            raise NativeProtocolError("a frame shorter than its fields")
        s = self.b[self.p : self.p + n]
        self.p += n
        return s

    def u8(self) -> int:
        return self.take(1)[0]

    def u16(self) -> int:
        return int.from_bytes(self.take(2), "big")

    def u32(self) -> int:
        return int.from_bytes(self.take(4), "big")

    def u64(self) -> int:
        return int.from_bytes(self.take(8), "big")

    def varint(self) -> int:
        v = 0
        for i in range(10):
            x = self.u8()
            v |= (x & 0x7F) << (7 * i)
            if x & 0x80 == 0:
                return v
        raise NativeProtocolError("a varint longer than 10 bytes")

    def size(self) -> int:
        """A varint that is an offset or a length in a descriptor."""
        v = self.varint()
        if v > _MAX_SIZE:
            raise NativeProtocolError(f"an offset or a length of {v} (at most {_MAX_SIZE})")
        return v

    def lp(self) -> bytes:
        return self.take(self.varint())

    def str(self) -> str:
        return _text(self.lp())

    def done(self) -> bool:
        return self.p == len(self.b)


def _varint(v: int) -> bytes:
    out = bytearray()
    while v >= 0x80:
        out.append((v & 0x7F) | 0x80)
        v >>= 7
    out.append(v)
    return bytes(out)


def _lp(b: bytes) -> bytes:
    return _varint(len(b)) + b


def _check_length(n: int, op: int, flags: int, max_frame: int) -> None:
    """Refuses a frame longer than the connection accepts, at its header (spec section 2, "The
    length a client accepts"): ``n`` is the length field. READY may carry a smaller ``max_frame``
    than the default. A CHANGE (two nodes) and the last ROWS frame of a result (a tree read's cut
    listings) may be four times as long."""
    long = op == _CHANGE or (op == _ROWS and not flags & _MORE)
    most = max(max_frame, _DEFAULT_MAX_FRAME) * (4 if long else 1)
    if n + 4 > most:
        raise NativeProtocolError(f"a frame of {n + 4} bytes, above max_frame (at most {most} here)")


def _frame(op: int, stream: int, body: bytes) -> bytes:
    return struct.pack(">IBBI", _HEADER - 4 + len(body), op, 0, stream) + body


# ---- types ----


@dataclass(frozen=True)
class Type:
    """A logical type of a field or key part (``schema.md`` 4.1): ``kind`` is one of string,
    bytes, int, decimal, date, timestamp, bool, float64, enum, text, ref."""

    kind: str
    length: int = 0
    signed: bool = True
    scale: int = 0
    members: tuple[tuple[str, str], ...] = ()


def _type_number(s: str, most: int) -> int:
    """A type's whole number from 0 to ``most``, in digits only."""
    if not (s.isascii() and s.isdigit() and len(s) <= 10 and int(s) <= most):
        raise ValueError(s)
    return int(s)


def parse_type(t: str) -> Type:
    """Parse a native protocol descriptor type expression (such as ``string(40)``, ``decimal(9,2)``,
    ``int32``, or canonical enum/ref JSON) into a :class:`Type`.

    Raises :class:`NativeProtocolError` on an unrecognized or malformed type string.

    >>> parse_type("decimal(9,2)")
    Type(kind='decimal', length=0, signed=True, scale=2, members=())
    """
    bad = NativeProtocolError(f"type {t}")
    try:
        if t.startswith("string("):
            return Type("string")
        if t.startswith("bytes(") and t.endswith(")"):
            return Type("bytes", length=_type_number(t[6:-1], _MAX_SIZE))
        if t.startswith("decimal(") and t.endswith(")"):
            parts = t[8:-1].split(",")
            return Type("decimal", scale=_type_number(parts[1].strip(), 255) if len(parts) > 1 else 0)
    except ValueError:
        raise bad from None
    if t.startswith("int"):
        return Type("int", signed=True)
    if t.startswith("uint"):
        return Type("int", signed=False)
    if t in ("date", "timestamp", "bool", "float64", "text"):
        return Type(t)
    try:
        v = json.loads(t)
    except ValueError:
        raise bad from None
    if isinstance(v, dict) and isinstance(v.get("enum"), list):
        members = tuple((str(m.get("name", "")), str(m.get("value", ""))) for m in v["enum"] if isinstance(m, dict))
        return Type("enum", members=members)
    if isinstance(v, dict) and "ref" in v:
        return Type("ref")
    raise bad


@dataclass(frozen=True)
class Field:
    """A field of a descriptor: where it lies in a node's data and whether the caller sees it."""

    number: int
    name: str
    type: Type
    #: In the tail (``offset`` is then the index among the tail fields).
    tail: bool
    offset: int
    length: int
    scale: int
    #: 0 hidden, 1 shown, 2 masked (spec section 5).
    shown: int
    #: A variant case's discriminator and values, when the field belongs to one.
    case: tuple[int, tuple[str, ...]] | None = None
    #: The type as the descriptor writes it (``string(80)``, ``decimal(18,2)``, the canonical
    #: JSON of an enum or a reference).
    type_text: str = ""
    #: An optional field: the byte of the presence bytes in the fixed area and the bit in it
    #: (spec section 5, ``presence``); a set bit means the field has a value.
    presence: tuple[int, int] | None = None


@dataclass(frozen=True)
class KeyPart:
    """One key part of a native protocol type descriptor: field ``name``, wire ``type``, and
    whether it is ordered ``descending``."""

    name: str
    type: Type
    descending: bool


@dataclass
class Desc:
    """A type descriptor (spec section 5)."""

    layout: str
    type_path: str
    bucket: int
    ordinal: bool
    key: list[KeyPart]
    fixed: int
    fields: list[Field]
    defaults: list[tuple[Field, bytes]]
    children: dict[int, str]
    #: The fixed string(n) fields outside variant cases, by offset (spec section 6.3).
    strs: list[tuple[int, int]] = field(default_factory=list)

    def __post_init__(self) -> None:
        self.strs = sorted(
            (f.offset, f.length) for f in self.fields if f.case is None and not f.tail and f.type.kind == "string"
        )

    @property
    def type_name(self) -> str:
        """The node type's name (the last segment of its type path)."""
        return self.type_path.rsplit("/", 1)[-1]

    @property
    def aggregate(self) -> str:
        """The aggregate's name."""
        return self.type_path.split("/", 1)[0]

    def field(self, name: str) -> Field | None:
        """A field by name, to read it from nodes of this descriptor."""
        return next((f for f in self.fields if f.name == name), None)


def _read_field(r: _Rd) -> Field:
    number, name, text = r.varint(), r.str(), r.str()
    return Field(
        number=number,
        name=name,
        type_text=text,
        type=parse_type(text),
        tail=r.u8() == 1,
        offset=r.size(),
        length=r.size(),
        scale=r.u8(),
        shown=r.u8(),
    )


def _describe(body: bytes) -> tuple[int, Desc]:
    r = _Rd(body)
    id_ = r.varint()
    layout = "sha256:" + r.take(32).hex()
    r.str()
    type_path = r.str()
    r.u16()
    bucket, ordinal = r.u8(), r.u8() == 1
    key = []
    for _ in range(r.varint()):
        name = r.str()
        t = parse_type(r.str())
        desc = r.u8() == 1
        coll = r.str()
        if coll not in ("", "binary"):
            raise NativeProtocolError(f"key collation {coll}: this client reads binary collations only")
        key.append(KeyPart(name, t, desc))
    fixed = r.size()
    fields = [_read_field(r) for _ in range(r.varint())]
    for _ in range(r.varint()):
        d = r.varint()
        vals = tuple(r.str() for _ in range(r.varint()))
        fields.extend(replace(_read_field(r), case=(d, vals)) for _ in range(r.varint()))
    defaults = []
    for _ in range(r.varint()):
        f = _read_field(r)
        defaults.append((f, r.lp()))
    children = {}
    for _ in range(r.varint()):
        c = r.u16()
        children[c] = r.str()
    # The optional trailing ``presence`` section: a descriptor of a layout without optional fields
    # ends after ``children``.
    if r.p < len(r.b):
        for _ in range(r.varint()):
            number, byte, bit = r.varint(), r.size(), r.u8()
            if bit > 7:
                raise NativeProtocolError(f"presence bit {bit} outside 0..8")
            fields = [replace(f, presence=(byte, bit)) if f.number == number else f for f in fields]
    return id_, Desc(layout, type_path, bucket, ordinal, key, fixed, fields, defaults, children)


# ---- values ----


def _be_int(b: bytes, signed: bool) -> int:
    return int.from_bytes(b, "big", signed=signed)


def _packed(b: bytes) -> int | None:
    v = 0
    for i, x in enumerate(b):
        hi, lo = x >> 4, x & 15
        # More than a 128-bit integer holds: not a decimal.
        if hi > 9 or v >= _I128_END:
            return None
        v = v * 10 + hi
        if i + 1 < len(b):
            if lo > 9:
                return None
            v = v * 10 + lo
        else:
            if lo in (0xC, 0xF, 0xA, 0xE):
                return v
            if lo in (0xD, 0xB):
                return -v
            return None
    return None


def decimal_text(unscaled: int, scale: int) -> str:
    """A decimal's text with ``scale`` digits after the point."""
    digits = str(abs(unscaled))
    if scale == 0:
        body = digits
    else:
        d = digits.rjust(scale + 1, "0")
        body = f"{d[:-scale]}.{d[-scale:]}"
    return f"-{body}" if unscaled < 0 else body


def _civil(z: int) -> tuple[int, int, int]:
    """Year, month and day of the proleptic Gregorian calendar, ``z`` days after 1970-01-01, for
    any ``z`` (H. Hinnant, "chrono-Compatible Low-Level Date Algorithms", civil_from_days; the
    other clients use the same). ``datetime.date`` stops at the years 1 and 9999."""
    z += 719_468
    era = z // 146_097
    doe = z - era * 146_097
    yoe = (doe - doe // 1460 + doe // 36_524 - doe // 146_096) // 365
    doy = doe - (365 * yoe + yoe // 4 - yoe // 100)
    mp = (5 * doy + 2) // 153
    d = doy - (153 * mp + 2) // 5 + 1
    m = mp + 3 if mp < 10 else mp - 9
    return yoe + era * 400 + (1 if m <= 2 else 0), m, d


def date_text(days: int) -> str:
    """``YYYY-MM-DD`` of days since 1970-01-01."""
    y, m, d = _civil(days)
    return f"{y:04}-{m:02}-{d:02}"


def timestamp_text(us: int) -> str:
    """``YYYY-MM-DDTHH:MM:SS.ffffffZ`` of microseconds since the epoch."""
    days, rem = divmod(us, 86_400_000_000)
    return (
        f"{date_text(days)}T{rem // 3_600_000_000:02}:{rem // 60_000_000 % 60:02}:"
        f"{rem // 1_000_000 % 60:02}.{rem % 1_000_000:06}Z"
    )


def _int_json(v: int) -> int | str:
    return v if abs(v) < (1 << 53) else str(v)


def _float_json(x: float) -> float | None:
    return x if x == x and x not in (float("inf"), float("-inf")) else None


# ---- nodes ----


KeyValue = int | float | bool | bytes | str


class Node:
    """One node of a result, read from the frame it came in."""

    def __init__(
        self,
        desc: Desc,
        depth: int,
        key: bytes,
        data: bytes,
        trim: list[tuple[int, int, int, int]],
        masks: list[tuple[int, str]],
        lists: list[str] | None,
        hit: str | None,
        parent: str | None,
        score: float | None,
    ) -> None:
        self.desc = desc
        self.depth = depth
        #: The node's own key component, as stored (``path-keys.md``).
        self.key = key
        self._data = data
        self._trim = trim
        self._masks = masks
        #: The granted child listings (a tree read), by type name.
        self.lists = lists
        #: LOOKUP: the indexed node's path.
        self.hit = hit
        #: SEARCH: the parent path and the score.
        self.parent = parent
        self.score = score

    def _span(self, off: int, n: int) -> bytes | None:
        d = self._data
        if not self._trim:
            return d[off : off + n] if off + n <= len(d) else None
        for lo, ln, wo, k in self._trim:
            if lo == off and ln == n:
                return d[wo : wo + k]
        at = self._wire_at(off)
        return d[at : at + n] if at is not None and at + n <= len(d) else None

    def _wire_at(self, off: int) -> int | None:
        at = off
        for lo, n, wo, k in self._trim:
            if lo + n <= off:
                at = off - (lo + n) + wo + k
            elif lo < off:
                return None
        return at

    def _tails(self) -> list[bytes]:
        out: list[bytes] = []
        p = self._wire_at(self.desc.fixed)
        if p is None:
            return out
        d = self._data
        while p < len(d):
            n = 0
            for i in range(10):
                if p >= len(d):
                    break
                x = d[p]
                p += 1
                n |= (x & 0x7F) << (7 * i)
                if x & 0x80 == 0:
                    break
            out.append(d[p : p + n])
            p += n
        return out

    def _present(self, f: Field) -> bool:
        if f.case is None:
            return True
        disc, vals = f.case
        x = next((y for y in self.desc.fields if y.number == disc), None)
        b = self._span(x.offset, x.length) if x else None
        if b is None:
            return False
        try:
            return b.decode("utf-8").rstrip(" ") in vals
        except UnicodeDecodeError:
            return False

    def _absent(self, f: Field) -> bool:
        """An optional field without a value in this node."""
        if f.presence is None:
            return False
        b = self._span(f.presence[0], 1)
        return b is None or (b[0] >> f.presence[1]) & 1 == 0

    def _bytes_of(self, f: Field) -> bytes | None:
        if f.shown != 1 or not self._present(f) or self._absent(f):
            return None
        if f.tail:
            t = self._tails()
            return t[f.offset] if f.offset < len(t) else None
        return self._span(f.offset, f.length)

    def str(self, f: Field) -> str | None:
        """A string, text, enum member or reference field (fixed strings without their padding);
        a masked field's masked text. None: hidden, or not in this node's variant case."""
        if f.shown == 2:
            return next((t for n, t in self._masks if n == f.number), None)
        b = self._bytes_of(f)
        if b is None:
            return None
        try:
            s = b.decode("utf-8")
        except UnicodeDecodeError:
            return None
        return s if f.tail else s.rstrip(" ")

    def int(self, f: Field) -> int | None:
        """An integer field."""
        if f.type.kind != "int":
            return None
        b = self._bytes_of(f)
        return None if b is None else _be_int(b, f.type.signed)

    def decimal(self, f: Field) -> Decimal | None:
        """A decimal field."""
        if f.type.kind != "decimal":
            return None
        b = self._bytes_of(f)
        v = None if b is None else _packed(b)
        return None if v is None else Decimal(f"{v}E-{f.type.scale}")

    def timestamp(self, f: Field) -> _Int | None:
        """A timestamp field: microseconds since 1970-01-01T00:00:00Z."""
        if f.type.kind != "timestamp":
            return None
        b = self._bytes_of(f)
        return None if b is None else _be_int(b, True)

    def date(self, f: Field) -> _Int | None:
        """A date field: days since 1970-01-01."""
        if f.type.kind != "date":
            return None
        b = self._bytes_of(f)
        return None if b is None else _be_int(b, True)

    def json(self, f: Field) -> Any:
        """A field's value as the HTTP API's JSON shows it (None: not shown)."""
        if f.shown == 2:
            return self.str(f)
        b = self._bytes_of(f)
        if b is None:
            return None
        k = f.type.kind
        if k in ("string", "text", "ref"):
            return self.str(f)
        if k == "bytes":
            return b.hex()
        if k == "int":
            return _int_json(_be_int(b, f.type.signed))
        if k == "decimal":
            v = _packed(b)
            return None if v is None else decimal_text(v, f.type.scale)
        if k == "date":
            return date_text(_be_int(b, True))
        if k == "timestamp":
            return timestamp_text(_be_int(b, True))
        if k == "bool":
            return b[:1] == b"\x01"
        if k == "float64":
            return _float_json(struct.unpack(">d", b)[0]) if len(b) == 8 else None
        if k == "enum":
            try:
                s = b.decode("utf-8").rstrip(" ")
            except UnicodeDecodeError:
                return None
            return next((n for n, v in f.type.members if v == s), s)
        return None

    def key_parts(self) -> list[KeyValue]:
        """The node's key parts, decoded from its component (``path-keys.md``, format 2)."""
        p = [2 + self.desc.bucket]
        return [_key_part(self.key, p, k.type, k.descending) for k in self.desc.key]

    def ordinal(self) -> _Str | None:
        """The ordinal of a twin, as hexadecimal (``~`` in paths)."""
        if not self.desc.ordinal:
            return None
        p = [2 + self.desc.bucket]
        for k in self.desc.key:
            _key_part(self.key, p, k.type, k.descending)
        return self.key[p[0] : max(p[0], len(self.key) - 1)].hex()

    def segment(self) -> _Str:
        """The node's level as a path segment (``key,key~ordinal``, percent-encoded)."""
        parts = self.key_parts()
        s = ",".join(_pct(_key_text(k.type, v)) for k, v in zip(self.desc.key, parts, strict=True))
        o = self.ordinal()
        return s if o is None else f"{s}~{o}"

    def _key_json(self) -> dict[_Str, Any]:
        m: dict[str, Any] = {
            k.name: _key_value_json(k.type, v) for k, v in zip(self.desc.key, self.key_parts(), strict=True)
        }
        o = self.ordinal()
        if o is not None:
            m["~"] = o
        return m

    def to_json(self, parent: _Str, defaults: bool = True) -> dict[_Str, Any]:
        """The node as the HTTP API's JSON shows it, under ``parent`` ("" for a root)."""
        fields: dict[str, Any] = {}
        for f in self.desc.fields:
            v = self.json(f)
            # A float64 that is not finite shows as null; any other None is a field not shown.
            if (
                v is not None
                or (f.type.kind == "float64" and f.shown == 1 and self._bytes_of(f) is not None)
                or (f.shown == 1 and self._present(f) and self._absent(f))
            ):
                fields[f.name] = v
        if defaults:
            for f, b in self.desc.defaults:
                if f.shown == 1:
                    if not b:
                        # An empty default of a shown field: it is optional, and absent.
                        fields[f.name] = None
                    elif f.tail:
                        fields[f.name] = ""
                    else:
                        n = Node(self.desc, 0, b"", b, [], [], None, None, None, None)
                        fields[f.name] = n.json(replace(f, offset=0))
                elif f.shown == 2:
                    fields[f.name] = b.decode("utf-8", "replace")
        seg = self.segment()
        path = f"{self.desc.aggregate}/{seg}" if parent == "" else f"{parent}/{self.desc.type_name}/{seg}"
        return {
            "fields": fields,
            "key": self._key_json(),
            "layout": self.desc.layout,
            "path": path,
            "type": self.desc.type_name,
        }


def _pct(s: str) -> str:
    out = []
    for c in s.encode("utf-8"):
        ch = chr(c)
        if ch.isascii() and (ch.isalnum() or ch in "-._:"):
            out.append(ch)
        else:
            out.append(f"%{c:02X}")
    return "".join(out)


def _key_value_json(t: Type, v: KeyValue) -> Any:
    if t.kind == "enum" and isinstance(v, str):
        return next((n for n, x in t.members if x == v), v)
    if isinstance(v, bool):
        return v
    if isinstance(v, int):
        if t.kind == "decimal":
            return decimal_text(v, t.scale)
        if t.kind == "date":
            return date_text(v)
        if t.kind == "timestamp":
            return timestamp_text(v)
        return _int_json(v)
    if isinstance(v, float):
        return _float_json(v)
    if isinstance(v, bytes):
        return v.hex()
    return v


def _key_text(t: Type, v: KeyValue) -> str:
    j = _key_value_json(t, v)
    return j if isinstance(j, str) else json.dumps(j)


def _key_part(b: bytes, p: list[int], t: Type, desc: bool) -> KeyValue:
    """One key part from a component (``path-keys.md``, format 2, "Part encodings")."""

    def by(i: int) -> int:
        if i >= len(b):
            raise NativeProtocolError("a key part shorter than its encoding")
        return (~b[i] & 0xFF) if desc else b[i]

    k = t.kind
    if k in ("int", "decimal", "date", "timestamp"):
        h = by(p[0])
        n = h - 0x80 if h >= 0x80 else 0x80 - h
        if n > 16:
            raise NativeProtocolError(f"an integer key part of {n} bytes (at most 16)")
        m = 0
        for i in range(n):
            x = by(p[0] + 1 + i)
            m = (m << 8) | (x if h >= 0x80 else ~x & 0xFF)
        p[0] += 1 + n
        number = m if h >= 0x80 else -m
        end = 1 << 63 if k in ("date", "timestamp") else _I128_END
        if not -end <= number < end:
            raise NativeProtocolError(f"a {k} key part out of range")
        return number
    if k == "float64":
        kk = int.from_bytes(bytes(by(p[0] + i) for i in range(8)), "big")
        p[0] += 8
        bits = kk & ~(1 << 63) if kk >> 63 == 1 else ~kk & ((1 << 64) - 1)
        return float(struct.unpack(">d", bits.to_bytes(8, "big"))[0])
    if k == "bool":
        x = by(p[0])
        p[0] += 1
        return x != 0
    if k == "bytes":
        if t.length > len(b) - p[0]:
            raise NativeProtocolError("a key part shorter than its encoding")
        v = bytes(by(p[0] + i) for i in range(t.length))
        p[0] += t.length
        return v
    if k in ("string", "text", "enum"):
        # Escaped (0x00 as 0x00 0xFF), ended by 0x00 0x01.
        out = bytearray()
        while True:
            x = by(p[0])
            if x == 0:
                y = by(p[0] + 1)
                p[0] += 2
                if y == 0x01:
                    break
                out.append(0)
            else:
                out.append(x)
                p[0] += 1
        return _text(bytes(out))
    raise NativeProtocolError("a reference as a key part")


@dataclass
class PathEntry:
    """A LOOKUP entry for a record whose root the caller's profile does not show."""

    path: str
    hit_path: str


def _entry(r: _Rd, descs: Mapping[int, Desc]) -> Node | PathEntry:
    id_ = r.varint()
    if id_ == 0:
        return PathEntry(r.str(), r.str())
    desc = descs.get(id_)
    if desc is None:
        raise NativeProtocolError(f"descriptor {id_} not held (protocol error P10)")
    depth = r.varint()
    key = r.lp()
    data = r.lp()
    trim = trimmed(desc, data)
    nf = r.u8()
    lists = [desc.children.get(r.u16(), "") for _ in range(r.varint())] if nf & 1 else None
    masks = []
    if nf & 2:
        for _ in range(r.varint()):
            n = r.varint()
            masks.append((n, r.str()))
    parent = r.str() if nf & 4 else None
    score = struct.unpack(">f", r.take(4))[0] if nf & 8 else None
    hit = r.str() if nf & 16 else None
    return Node(desc, depth, key, data, trim, masks, lists, hit, parent, score)


def trimmed(desc: Desc, data: bytes) -> list[tuple[int, int, int, int]]:
    """Where a value's trimmed fixed strings are (spec section 6.3): for each, its layout offset
    and n, and the offset and length of its bytes in the value."""

    def bad(m: str) -> NativeProtocolError:
        return NativeProtocolError(f"{m} (protocol error P13)")

    out = []
    p = end = 0
    for off, n in desc.strs:
        # The descriptor's fixed strings are in offset order and do not overlap (spec section
        # 6.3); one that starts before the previous one ends cannot be restored.
        if off < end:
            raise bad("fixed strings that overlap")
        p += off - end
        k = 0
        for i in range(11):
            if i == 10:
                raise bad("a varint longer than 10 bytes")
            if p >= len(data):
                raise bad("a value that ends before a fixed string")
            x = data[p]
            p += 1
            k |= (x & 0x7F) << (7 * i)
            if x & 0x80 == 0:
                break
        if k > n:
            raise bad("a trimmed length above the field's")
        if p + k > len(data):
            raise bad("a value that ends inside a fixed string")
        out.append((off, n, p, k))
        p += k
        end = off + n
    if len(data) < p + max(0, desc.fixed - end):
        raise bad("a value that ends inside the fixed area")
    return out


# ---- results ----


def _head(
    b: bytes,
) -> tuple[int, int | None, str | None, str | None, tuple[int, bool] | None, int | None, dict[str, str]]:
    r = _Rd(b)
    f = r.u8()
    version = r.u64() if f & 1 else None
    nxt = r.str() if f & 2 else None
    base = r.str() if f & 4 else None
    applied = (r.u64(), r.u8() == 1) if f & 8 else None
    tokens = r.u64() if f & 16 else None
    # Bit 5: the listings a tree read's ``each`` cut, each with the ``next`` that continues it
    # (spec native-protocol.md section 6, "cuts").
    cuts: dict[str, str] = {}
    if f & 32:
        for _ in range(r.varint()):
            listing = r.str()
            cuts[listing] = r.str()
    return r.p, version, nxt, base, applied, tokens, cuts


class _ListingAnswer(ValueError):
    """``to_json(False)`` of an answer that is not one node: the caller's mistake."""


@dataclass
class Rows:
    """A read's answer: its frames as received, nodes read from them on demand."""

    frames: list[tuple[bytes, Mapping[int, Desc]]] = field(default_factory=list)
    version: int | None = None
    #: A listing page's ``after`` for the next page.
    next: str | None = None
    #: The path of the depth-0 nodes' parent.
    base: str = ""
    applied_through: tuple[int, bool] | None = None
    tokens: int | None = None
    #: The listings a tree read's ``each`` cut, by canonical path, with the ``next`` that continues
    #: each; empty: nothing was cut.
    cuts: dict[str, str] = field(default_factory=dict)

    def entries(self) -> Iterator[Node | PathEntry]:
        """Every entry (node, or LOOKUP's path-only entry) in order."""
        for b, descs in self.frames:
            r = _Rd(b, _head(b)[0])
            while not r.done():
                yield _entry(r, descs)

    def nodes(self) -> list[Node]:
        """The nodes, in order (pre-order for a tree)."""
        return [e for e in self.entries() if isinstance(e, Node)]

    def to_json(self, listing: bool) -> dict[str, Any]:
        """The answer as the HTTP API's JSON for a GET of a node (``listing`` false) or a listing."""
        paths: list[str] = []
        stack: list[tuple[dict[str, Any], str]] = []
        tops: list[dict[str, Any]] = []

        def attach() -> None:
            done, tn = stack.pop()
            if not stack:
                tops.append(done)
                return
            stack[-1][0].setdefault("children", {}).setdefault(tn, []).append(done)

        for n in self.nodes():
            # A node's parent is the nearest earlier node with depth one less (spec
            # native-protocol.md section 6): a deeper jump has no parent, a malformed body.
            if n.depth > len(paths):
                raise NativeProtocolError(
                    f"a node at depth {n.depth} without a parent at depth {n.depth - 1} (protocol error P01)"
                )
            parent = (n.parent if n.parent is not None else self.base) if n.depth == 0 else paths[n.depth - 1]
            v = n.to_json(parent, True)
            del paths[n.depth :]
            paths.append(v["path"])
            while len(stack) > n.depth:
                attach()
            if n.lists:
                v["children"] = {t: [] for t in n.lists}
            stack.append((v, n.desc.type_name))
        while stack:
            attach()
        version = None if self.version is None else _int_json(self.version)
        if listing:
            return {"next": self.next, "nodes": tops, "version": version}
        # A node read answers with one node and no next page (OliviaDB/oliviadb#952).
        if len(tops) != 1 or self.next is not None:
            raise _ListingAnswer("this answer is a listing, not one node: pass true to to_json")
        v = tops.pop()
        v["version"] = version
        if self.cuts:
            # The HTTP form: "next": {"<listing path>": "<next>"}, one member per cut listing.
            v["next"] = dict(self.cuts)
        return v


def _fuzz_frames(data: bytes) -> int:
    """One fuzz input for the decoders of what a server sends (tests/test_fuzz.py drives it
    with Hypothesis): a sequence of ``[kind][length: u16 big-endian][body]``. An even kind is a
    DESCRIBE body (its layout is kept, as a connection keeps it); an odd kind is a ROWS body,
    decoded with the layouts described so far: every entry, every node's fields, key parts
    and JSON. A malformed body raises ``NativeProtocolError``, which this swallows; any other
    exception is a decoder bug and propagates. Returns how many nodes decoded."""
    descs: dict[int, Desc] = {}
    at, nodes = 0, 0
    while len(data) - at >= 3:
        kind = data[at]
        n = min(int.from_bytes(data[at + 1 : at + 3], "big"), len(data) - at - 3)
        body = bytes(data[at + 3 : at + 3 + n])
        at += 3 + n
        if kind % 2 == 0:
            with contextlib.suppress(NativeProtocolError):
                i, d = _describe(body)
                if len(descs) < 64:
                    descs[i] = d
            continue
        rows = Rows(frames=[(body, dict(descs))])
        with contextlib.suppress(NativeProtocolError):
            for e in rows.entries():
                if not isinstance(e, Node):
                    continue
                nodes += 1
                e.to_json("", True)
                e.key_parts()
                e.segment()
                e.ordinal()
                for f in e.desc.fields:
                    e.str(f), e.int(f), e.decimal(f), e.timestamp(f), e.date(f), e.json(f)
        for listing in (False, True):
            # Arbitrary rows are no node read's answer: that refusal is expected too.
            with contextlib.suppress(NativeProtocolError, _ListingAnswer):
                rows.to_json(listing)
    return nodes


# ---- the connection ----


def _problem(body: bytes) -> OliviaDbError:
    r = _Rd(body)
    st = r.u16()
    try:
        p = json.loads(r.lp())
    except ValueError as e:
        raise NativeProtocolError(str(e)) from None
    s = p.get("status") if isinstance(p, dict) else None
    return _answered(OliviaDbError.of(s if isinstance(s, int) and s != 0 else st, p if isinstance(p, dict) else {}))


def _answered(e: OliviaDbError) -> OliviaDbError:
    """Marks an error the server answered with (as against one the client made for a connection
    that ended): ``ReconnectingNativeClient`` sends a retryable refusal again on another connection."""
    e.answered = True
    return e


class _Closed:
    """The connection ended; ``sent``: the request had left (else it never did: nothing was applied)."""

    __slots__ = ("sent", "why")

    def __init__(self, why: str, sent: bool) -> None:
        self.why = why
        self.sent = sent


_Received = tuple[int, int, bytes, Mapping[int, Desc]] | _Closed

#: Put in a stream's queue by ``Changes.close()`` to wake a reader that is waiting on it.
_STOP: Any = object()

#: The default time a request waits for its answer, in seconds.
REQUEST_TIMEOUT = 30.0
#: How long a request that the server answered 503 ``busy`` (no worker free within ``blocking_wait_ms``;
#: ``retryable``, and the request was not carried out, so a write is safe to send again) is sent
#: again, with a growing pause (spec ``server-limits.md`` section 8); see ``NativeClient.busy_retry``.
BUSY_RETRY_FOR = 10.0

#: How long the connection and the handshake of a native connection may take, in seconds: a node that
#: accepts the connection and never answers fails after this (``NativeConnectError``) instead of hanging,
#: and ``ReconnectingNativeClient.tcp`` goes on to the next node.
CONNECT_TIMEOUT = 30.0


def _lost(r: _Closed, mutating: bool) -> OliviaDbError:
    """What a request fails with when its connection ended: one that never left is
    ``ConnectionClosedError`` (this ``NativeClient`` cannot send it: connect again or use
    ``ReconnectingNativeClient``); a read that was sent is a retryable ``UnavailableError`` (spec
    ``transport-errors.md`` 3); a write that was sent may have been applied:
    ``OutcomeUnknownError``."""
    again = "connect again (or use ReconnectingNativeClient)"
    if not r.sent:
        return _closed(f"the connection is closed: {r.why}; {again}")
    if mutating:
        return _outcome_unknown(f"the connection ended: {r.why}")
    return _unavailable(f"the connection ended: {r.why}; {again}")


def find_params(by: Sequence[str], key: Sequence[str], params: Mapping[str, str] | None = None) -> dict[str, str]:
    """The query of ``GET /v1/find/{type}``: the fields ``by`` and their values ``key`` (each
    percent-encoded, joined by commas) with the parameters of ``lookup``."""
    if not by or len(by) != len(key):
        raise ValueError("find: one value in key for each field in by")
    return {
        **(params or {}),
        "by": ",".join(by),
        "key": ",".join(urllib.parse.quote(str(k), safe="") for k in key),
    }


def _mutating(route: int, params: Mapping[str, str]) -> bool:
    """Whether a request on this route can change data (and so may have been applied when no
    answer came)."""
    if route in (0x01, 0x02, 0x03, 0x06, 0x09, 0x0A, 0x0B, 0x0D, 0x0E, 0x12, 0x15, 0x16):
        return False
    # A transaction under an idempotency key may be sent again (the server answers a repeat with the
    # stored result, OliviaDB/oliviadb#322), but a copy that was sent and got no answer may have been
    # committed: its failure is OutcomeUnknownError, not "not done" (OliviaDB/oliviadb#659). The
    # reconnecting clients send it again under the key themselves.
    if route == 0x08:
        return params.get("method") != "GET"
    return True


def _txn_params(body: Mapping[str, Any]) -> dict[str, str]:
    k = body.get("idempotency_key")
    return {"idempotency-key": k} if isinstance(k, str) and k else {}


def _write_params(method: str, key: str | None) -> dict[str, str]:
    return {"method": method} if key is None else {"method": method, "idempotency-key": key}


def _require_txn_ids(has: bool) -> None:
    if not has:
        raise NotSupportedError(422, _NO_TXN_ID)


@contextlib.contextmanager
def _carrying(handle: str | None) -> Iterator[None]:
    """An unknown outcome of the request inside carries its handle."""
    try:
        yield
    except OutcomeUnknownError as e:
        if handle is not None:
            e.problem.setdefault("txn_id", handle)
        raise


_ALPN = "oliviadb/1"


def _is_busy(e: OliviaDbError) -> bool:
    p = e.problem
    kind = p.get("type")
    return (
        e.status == 503
        and p.get("retryable") is True
        and isinstance(kind, str)
        and (kind == "busy" or kind.endswith("/busy"))
    )


def _retry_busy(f: Callable[..., _T]) -> Callable[..., _T]:
    """Sends a request again while the server answers 503 ``busy`` (it did not run the request:
    safe for a write too), for at most ``busy_retry`` seconds, pausing 50 ms, 100 ms ... 1 s."""

    @functools.wraps(f)
    def run(self: NativeClient, route: int, path: str, params: Mapping[str, str], body: Any) -> _T:
        deadline = time.monotonic() + self._busy_for
        pause = 0.05
        while True:
            try:
                return f(self, route, path, params, body)
            except OliviaDbError as e:
                if not _is_busy(e) or time.monotonic() + pause > deadline:
                    raise
            # From the upper half of the pause: callers refused together do not come back together.
            time.sleep(random.uniform(pause / 2, pause))
            pause = min(pause * 2, 1.0)

    return run


def _observed(f: Callable[..., _T]) -> Callable[..., _T]:
    """Gives a request method (``self, route, path, params, body``) the client's tracing: the
    ``traceparent`` parameter and the ``on_request`` event."""

    @functools.wraps(f)
    def run(self: NativeClient, route: int, path: str, params: Mapping[str, str], body: Any) -> _T:
        if self.on_request is None and self.traceparent is None and not _logging():
            return f(self, route, path, params, body)
        tp = _traceparent_of(self.traceparent)
        if tp:
            params = {**params, "traceparent": tp}
        t0 = time.monotonic()
        status, err = 0, None
        try:
            r = f(self, route, path, params, body)
            status = r[0] if isinstance(r, tuple) and r and isinstance(r[0], int) else 200
            return r
        except OliviaDbError as e:
            status, err = e.status, e
            raise
        finally:
            _emit(
                self.on_request,
                RequestEvent(
                    "native", _ROUTES.get(route, f"{route:#04x}"), path, status, time.monotonic() - t0, tp, err
                ),
            )

    return run


#: The route bytes' names (spec native-protocol.md section 4), for ``RequestEvent.method``.
_ROUTES = {
    0x01: "GET",
    0x02: "LOOKUP",
    0x03: "SEARCH",
    0x04: "TXN",
    0x05: "WRITE",
    0x08: "PROPOSAL",
    0x09: "VECTOR_SEARCH",
    0x0A: "LAYOUT_GET",
    0x12: "BATCH_GET",
    0x16: "CATALOG",
}


class _Link:
    """The parts of a connection its threads use (the reader and the keep-alive): they hold
    this, not the ``NativeClient``, so that a client nobody holds any more is closed by its
    finalizer."""

    def __init__(self, sock: socket.socket) -> None:
        self.sock = sock
        self.wlock = threading.Lock()
        self.slock = threading.Lock()
        self.streams: dict[int, queue.Queue[_Received]] = {}
        self.next = 3
        self.closed: str | None = None
        # The fields of every writer layout a descriptor of this connection described, by layout
        # id: (number, name, type text) each (typed code reads a node of an older layout by them;
        # never dropped, a few hundred bytes per layout).
        self.layouts: dict[str, tuple[tuple[int, str, str], ...]] = {}
        self.rfile = sock.makefile("rb")
        self.keepalive = KEEPALIVE
        self.wake = threading.Event()
        #: ``host:port: `` of the server, for the text of errors.
        self.where = ""
        #: From READY: the largest frame the server accepts, and the requests in flight it
        #: accepts on a connection (defaults of spec ``native-protocol.md`` section 3).
        self.max_frame = 1 << 20
        self.max_streams = 1024
        #: From READY: the server sends STARTED first on a change stream (it repeats ``change_started=1``).
        self.change_started = False
        #: From READY: the server does credit for change streams.
        self.credit = False
        self.txn_ids = False  # the server has ``txn.id`` (spec 4.15)
        self.catalog = False  # the server has ``catalog.native``
        self.features: frozenset[str] = frozenset()  # READY's ``features``: the server's capabilities
        #: Requests waiting for a stream slot, in the order they came: each has its own condition
        #: on ``slock``, so freeing a slot wakes only the next waiter in line.
        self.waiting: collections.deque[threading.Condition] = collections.deque()

    def wake_next(self) -> None:
        """Wakes the waiter at the head of the queue when a slot is free or the connection ended.
        Caller holds ``slock``."""
        if self.waiting and (self.closed is not None or len(self.streams) < self.max_streams):
            self.waiting[0].notify()

    def read_frame(self) -> tuple[int, int, bytes] | None:
        h = self.rfile.read(4)
        if not h:
            return None
        if len(h) < 4:
            raise OSError("the connection ended inside a frame")
        if h[:2] == b"\x15\x03":  # no frame is that long: a TLS alert record
            raise _TlsAlert("the peer answered with a TLS alert")
        n = int.from_bytes(h, "big")
        if n < 6:
            raise NativeProtocolError("a frame shorter than its header")
        head = self.rfile.read(2)
        if len(head) < 2:
            raise OSError("the connection ended inside a frame")
        _check_length(n, head[0], head[1], self.max_frame)
        f = head + self.rfile.read(n - 2)
        if len(f) < n:
            raise OSError("the connection ended inside a frame")
        return f[0], f[1], f[2:]

    def reader(self) -> None:
        """Frames to their streams, descriptors kept in arrival order."""
        descs: Mapping[int, Desc] = {}
        try:
            while True:
                f = self.read_frame()
                if f is None:
                    why = "the server closed the connection"
                    break
                o, flags, rest = f
                stream, body = int.from_bytes(rest[:4], "big"), rest[4:]
                if o == _DESCRIBE:
                    i, d = _describe(body)
                    self.layouts.setdefault(d.layout, tuple((f.number, f.name, f.type_text) for f in d.fields))
                    descs = {**descs, i: d}
                elif o == _UNDESCRIBE:
                    i = _Rd(body).varint()
                    descs = {k: v for k, v in descs.items() if k != i}
                else:
                    with self.slock:
                        q = self.streams.get(stream)
                    if q is not None:
                        q.put((o, flags, body, descs))
        except (OSError, NativeProtocolError, ValueError) as e:
            why = str(e)
        self.shut(self.where + why)

    def shut(self, why: str) -> None:
        """Ends the connection: the reason (the first one stays), waiting requests told, the
        socket shut down, the keep-alive woken."""
        with self.slock:
            if self.closed is None:
                self.closed = why
            why = self.closed
            qs = list(self.streams.values())
            for waiter in self.waiting:
                waiter.notify()
        for q in qs:
            q.put(_Closed(why, True))
        with contextlib.suppress(OSError):
            self.sock.shutdown(socket.SHUT_RDWR)
        self.wake.set()

    def pinger(self) -> None:
        """A PING after each keep-alive interval, until the connection ends."""
        ping = _frame(_PING, 0, _lp(b""))
        while self.closed is None:
            every = self.keepalive
            woken = self.wake.wait(every if every > 0 else None)
            if self.closed is not None:
                return
            if woken:
                self.wake.clear()
                continue
            try:
                with self.wlock:
                    self.sock.sendall(ping)
            except OSError:
                return


def _send_timeout(sock: socket.socket, seconds: float) -> None:
    """Limits each send on a blocking socket (SO_SNDTIMEO) without limiting reads, which a socket's
    ``settimeout`` would."""
    if sys.platform == "win32":
        packed = struct.pack("I", int(seconds * 1000))
    else:
        whole = int(seconds)
        packed = struct.pack("ll", whole, int((seconds - whole) * 1_000_000))
    with contextlib.suppress(OSError):
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_SNDTIMEO, packed)


def _close_link(link: _Link, why: str) -> None:
    link.shut(why)
    with contextlib.suppress(OSError):
        link.sock.close()
    with contextlib.suppress(OSError, ValueError):
        link.rfile.close()


class NativeClient:
    """A native-protocol connection.

    Thread-safe: one connection carries many requests at once. Any number of threads call it
    at the same time; each request travels on a stream of its own and its answer comes back on
    that stream, so answers never cross. Create one per process (per server) and share it; do
    not open one per request and do not pool it. One connection holds up to the server's
    ``max_streams`` requests in flight (default 1024; one more is answered 429). The server
    serves one connection's small reads one after another, so a process with many threads that
    issue small reads in a tight loop may open a few connections and spread its threads over
    them. Calls block the calling thread; from asyncio use ``asyncio.to_thread``.

    Lifecycle: ``close()`` (or ``with``) when the application stops; a client nobody holds any
    more is closed when it is garbage-collected. A quiet connection sends PING every 60 s
    (``keepalive``) so that the server's ``idle_timeout`` (300 s by default) does not close it.
    A connection that ended (server restart, failover, network) is not reconnected by this class:
    requests on it raise ``UnavailableError`` and ``closed`` is true; ``ReconnectingNativeClient``
    connects again by itself. A read can be sent again; for a write whose answer you did not get,
    read before you write again. A ``Changes`` stream is read by one thread at a time."""

    def __init__(self, sock: socket.socket, scheme: str, credential: Token, where: str = "") -> None:
        if callable(credential):  # one connection: asked once
            try:
                credential = TokenSource(credential).get()
            except BaseException:
                sock.close()
                raise
        #: The credential this connection authenticated with.
        self._token = credential
        # The socket's timeout (set by the connect methods) limits the handshake; the connection is
        # blocking afterwards (a request has its own timeout, ``timeout()``).
        link = _Link(sock)
        link.where = f"{where}: " if where else ""
        self._link = link
        self._sock = sock
        self._wlock = link.wlock
        self._slock = link.slock
        self._streams = link.streams
        self._layouts = link.layouts
        # HELLO and AUTH together (spec section 3), then READY and AUTH_OK.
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
        try:
            sock.sendall(_frame(_HELLO, 1, hello) + _frame(_AUTH, 1, auth))
            for want in (_READY, _AUTH_OK):
                f = link.read_frame()
                if f is None:
                    raise OSError("closed during the handshake")
                o, _, body = f
                if o == _ERROR:
                    raise _problem(body[4:])
                if o != want:
                    raise NativeProtocolError(f"opcode {o:#04x} in the handshake")
                if o == _READY:
                    # stream id, then `version u16; server str; max_frame u32; options`.
                    r = _Rd(body, 4)
                    r.u16()
                    r.lp()
                    link.max_frame = r.u32()
                    for _ in range(r.varint()):
                        k, v = r.str(), r.str()
                        if k == "max_streams" and v.isdigit() and int(v) > 0:
                            link.max_streams = int(v)
                        if k == "change_started":
                            link.change_started = v == "1"
                        if k == "features":
                            link.features = frozenset(v.split(","))
                            link.catalog = _CATALOG_FEATURE in v.split(",")
                            link.credit = _CREDIT_FEATURE in v.split(",")
                            link.txn_ids = CAPABILITY in v.split(",")
        except BaseException as e:
            # A failed handshake leaves no open socket behind.
            link.rfile.close()
            sock.close()
            if isinstance(e, TimeoutError):
                raise NativeConnectError(
                    f"{link.where}the handshake timed out after {sock.gettimeout() or 0:g} s"
                ) from e
            if isinstance(e, OSError) and not isinstance(e, NativeConnectError):
                plain = not isinstance(sock, ssl.SSLSocket) and not isinstance(e, _TlsAlert)
                hint = " (is this a TLS port? use connect_tls)" if plain else ""
                raise NativeConnectError.failed(f"{link.where}the handshake failed: {e}{hint}", e) from e
            raise
        limit = sock.gettimeout()
        sock.settimeout(None)
        # Reads wait for frames without a limit, but a write keeps the limit of the connect (OliviaDB/oliviadb#106):
        # a peer that stopped reading cannot hold a request, and the write lock, for ever.
        if limit:
            _send_timeout(sock, limit)
        threading.Thread(target=link.reader, name="oliviadb-native-reader", daemon=True).start()
        threading.Thread(target=link.pinger, name="oliviadb-native-keepalive", daemon=True).start()
        self._finalizer = weakref.finalize(self, _close_link, link, "the client was garbage-collected")

    @property
    def closed(self) -> bool:
        """Whether the connection has ended: no request on it can succeed any more."""
        return self._link.closed is not None

    def keepalive(self, every: float | None) -> NativeClient:
        """The keep-alive interval in seconds: a PING every ``every`` (``None`` or 0: never). The
        default, ``KEEPALIVE``, suits the server's default ``idle_timeout`` of 300 s; set a
        shorter one for a server whose ``idle_timeout_ms`` is below 60 s."""
        self._link.keepalive = every or 0
        self._link.wake.set()
        return self

    @classmethod
    def connect_tcp(
        cls, host: str, port: int, scheme: str, credential: Token, timeout: float | None = CONNECT_TIMEOUT
    ) -> NativeClient:
        """Connects over plain TCP (the server serves plain text on loopback only, unless
        configured otherwise) and authenticates with ``scheme`` (``token`` or ``bearer``) and
        the credential the HTTP ``Authorization`` header would carry. The connection and the
        handshake take at most ``timeout`` seconds (default ``CONNECT_TIMEOUT``, 30; ``None``:
        without a limit): a node that accepts and never answers raises ``NativeConnectError`` (an
        ``OliviaDbError`` and a ``ConnectionError``)."""
        s = _open_socket(host, port, timeout)
        s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        _warn_clear_text(host)
        return cls(s, scheme, credential, f"{host}:{port}")

    @classmethod
    def connect_tls(
        cls,
        host: str,
        port: int,
        scheme: str,
        credential: Token,
        context: ssl.SSLContext | None = None,
        *,
        ca_file: str | None = None,
        server_name: str | None = None,
        timeout: float | None = CONNECT_TIMEOUT,
    ) -> NativeClient:
        """Connects over TLS (spec ``native-protocol.md`` section 1): TLS from the first byte,
        ALPN ``oliviadb/1`` offered and required, the certificate chain verified against the
        platform's roots or ``ca_file``, TLS 1.2 or 1.3 only, and the server name
        (``server_name``, else ``host``) verified against the certificate. A ``context`` of your
        own is used as given, with ALPN set on it. A failed handshake raises
        ``NativeConnectError`` (an ``OliviaDbError`` and a ``ConnectionError``) naming it. The
        connection, the TLS handshake and the native handshake take at most ``timeout`` seconds
        (default ``CONNECT_TIMEOUT``).

        >>> import os
        >>> host, port = os.environ["OLIVIADB_NATIVE_ADDR"].rsplit(":", 1)
        >>> with NativeClient.connect_tls(
        ...     host, int(port), "token", os.environ["OLIVIADB_API_KEY"], ca_file=os.environ["OLIVIADB_CA_FILE"]
        ... ) as nc:
        ...     "aggregates" in nc.catalog()
        True
        """
        ctx = context or client_context(ca_file)
        ctx.set_alpn_protocols([_ALPN])
        name = server_name or host
        raw = _open_socket(host, port, timeout)
        try:
            s = ctx.wrap_socket(raw, server_hostname=name)
        except TimeoutError as e:
            raw.close()
            raise NativeConnectError(f"{host}:{port}: TLS handshake timed out after {timeout or 0:g} s") from e
        except (OSError, ssl.CertificateError) as e:  # ssl.SSLError is an OSError
            raw.close()
            raise NativeConnectError.failed(f"{host}:{port}: TLS handshake: {e}", e) from e
        got = s.selected_alpn_protocol()
        if got != _ALPN:
            s.close()
            raise NativeConnectError(f"{host}:{port}: the server selected ALPN {got or 'none'}, not {_ALPN}")
        s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        return cls(s, scheme, credential, f"{host}:{port}")

    @classmethod
    def connect_unix(cls, path: str, scheme: str, credential: Token) -> NativeClient:
        """Connects over a Unix socket."""
        s = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        try:
            s.connect(path)
        except OSError as e:
            s.close()
            raise NativeConnectError(f"{path}: {e}") from e
        return cls(s, scheme, credential)

    def _send(
        self, route: int, path: str, params: Mapping[str, str], body: bytes, bound: int | None = None
    ) -> tuple[int, queue.Queue[_Received]]:
        b = bytes([route]) + _lp(path.encode()) + _varint(len(params))
        for k in sorted(params):
            b += _lp(k.encode()) + _lp(params[k].encode())
        b += _lp(body)
        # A request the server would refuse as too large is refused here, before anything is
        # sent: nothing was applied and the connection, shared by every thread, is untouched.
        size = _HEADER + len(b)
        if size > self._link.max_frame:
            raise OliviaDbError.of(
                413,
                {
                    "type": "https://olivia-db.com/problems/frame-too-large",
                    "title": "frame too large",
                    "detail": f"the request is {size} bytes; the server accepts frames of at most "
                    f"{self._link.max_frame} bytes (max_frame of READY)",
                    "retryable": False,
                },
            )
        q: queue.Queue[_Received] = queue.Queue() if bound is None else _ChangeQueue(bound)
        with self._slock:
            # At most `max_streams` requests in flight: wait for a slot (the wait ends with the
            # connection) rather than have the server answer 429.
            link = self._link
            if link.closed is None and (link.waiting or len(self._streams) >= link.max_streams):
                # First come, first served: a request that arrives while others wait queues behind
                # them with its own condition and does not take a slot that was freed for the one
                # in front. The wait is bounded by the request timeout (nothing was sent:
                # UnavailableError).
                turn = threading.Condition(self._slock)
                link.waiting.append(turn)
                limit = self._timeout
                deadline = None if limit is None else time.monotonic() + limit
                try:
                    while link.closed is None and not (
                        link.waiting[0] is turn and len(self._streams) < link.max_streams
                    ):
                        left = None if deadline is None else deadline - time.monotonic()
                        if left is not None and left <= 0:
                            raise _unavailable(
                                f"no free stream within {limit:g} s: {link.max_streams} requests are in flight "
                                "on this connection (max_streams of READY)"
                            )
                        turn.wait(left)
                except BaseException:
                    link.waiting.remove(turn)
                    link.wake_next()
                    raise
                link.waiting.remove(turn)
            s = self._link.next
            self._link.next += 2
            self._streams[s] = q
            closed = self._link.closed
            link.wake_next()
        if closed is not None:
            q.put(_Closed(closed, False))
            return s, q
        try:
            with self._wlock:
                self._sock.sendall(_frame(_REQUEST, s, b))
        except OSError as e:
            self._done(s)
            # Part of the frame may have reached the server, and the next frame would follow a
            # partial one (a send that timed out): the connection is no longer usable.
            self._link.shut(f"write: {e}")
            if _mutating(route, params):
                raise _outcome_unknown(f"{self._link.where}the request could not be sent: {e}") from e
            raise _unavailable(f"{self._link.where}the request could not be sent: {e}") from e
        return s, q

    def _done(self, s: int) -> None:
        with self._slock:
            self._streams.pop(s, None)
            self._link.wake_next()

    #: How long a request waits for its answer (``None``: without a limit); see ``timeout``.
    _timeout: float | None = REQUEST_TIMEOUT
    #: See ``busy_retry``.
    _busy_for: float = BUSY_RETRY_FOR
    #: See ``observe``.
    on_request: RequestHooks = None
    traceparent: str | TraceparentSource | None = None

    def observe(
        self,
        on_request: RequestHooks = None,
        traceparent: str | TraceparentSource | None = None,
    ) -> NativeClient:
        """Tracing hooks (OliviaDB/oliviadb#111): ``traceparent`` is a W3C ``traceparent`` string or a
        function asked for each request (``None`` sends none); it travels as the request's
        ``traceparent`` parameter, so the server's spans are children of the caller's.
        ``on_request(RequestEvent)`` is called when each request ends. Returns the client."""
        self.on_request, self.traceparent = on_request, traceparent
        return self

    def add_listener(self, fn: Callable[[RequestEvent], None]) -> NativeClient:
        """Another ``RequestEvent`` hook next to ``on_request``: several listeners each hear every
        request, in the order added (OliviaDB/oliviadb#111). Returns the client."""
        self.on_request = _add_listener(self.on_request, fn)
        return self

    def remove_listener(self, fn: Callable[[RequestEvent], None]) -> NativeClient:
        """Removes a hook added with ``add_listener``."""
        self.on_request = _remove_listener(self.on_request, fn)
        return self

    def timeout(self, seconds: float | None) -> NativeClient:
        """How long a request waits for its answer (``REQUEST_TIMEOUT``, 30 s, by default; ``None``
        or 0: without a limit). When it passes the request is cancelled on the server as far as
        that is possible and raises ``OutcomeUnknownError`` for a request that can change data (it
        may have been applied: read before you write again) and ``UnavailableError`` for a read. A
        change stream waits for its records without limit."""
        self._timeout = seconds or None
        return self

    def busy_retry(self, seconds: float) -> NativeClient:
        """How long a request is sent again while the server answers 503 ``busy`` (``BUSY_RETRY_FOR``,
        10 s, by default; 0: not at all, the error is raised at once). The server did not run such a
        request, so a write is sent again as well. Returns the client."""
        self._busy_for = max(0.0, seconds)
        return self

    def _take(self, q: queue.Queue[_Received], s: int, mutating: bool) -> tuple[int, int, bytes, Mapping[int, Desc]]:
        """The next frame of a request's stream, within the timeout."""
        try:
            r = q.get(timeout=self._timeout)
        except queue.Empty:
            self._cancel(s)
            detail = f"{self._link.where}timed out: no answer within {self._timeout:g} s"
            raise (_outcome_unknown(detail) if mutating else _unavailable(detail)) from None
        if isinstance(r, _Closed):
            raise _lost(r, mutating)
        return r

    @_observed
    @_retry_busy
    def _rows(self, route: int, path: str, params: Mapping[str, str], body: bytes) -> Rows:
        s, q = self._send(route, path, params, body)
        try:
            rows = Rows()
            while True:
                o, flags, b, d = self._take(q, s, False)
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

    def get(self, path: str, params: Mapping[str, str] | None = None) -> Rows:
        """``GET /v1/aggregates/{path}`` (a node, ``tree=true`` with ``each``, or a listing page)."""
        return self._rows(0x01, path, params or {}, b"")

    def lookup(self, index: str, params: Mapping[str, str] | None = None) -> Rows:
        """``GET /v1/lookup/{index}``."""
        return self._rows(0x02, index, params or {}, b"")

    def find(
        self,
        type: str,
        by: Sequence[str],
        key: Sequence[str],
        params: Mapping[str, str] | None = None,
    ) -> tuple[int, Any]:
        """``GET /v1/find/{type}``: ask a node type (its path, ``Customer/Card``) by the value of
        the fields ``by``; the server chooses the index (no synchronous index of the type that
        starts with those fields: 422 ``no-index``, never a scan). The status and the JSON of a
        lookup, whose ``index`` names the index used; ``params`` are those of ``lookup``
        (``limit``, ``after``, ``from``, ``to``, ``prefix``, ``count``)."""
        return self._json(0x15, type, find_params(by, key, params), None)

    def search(self, aggregate: str, body: Mapping[str, Any]) -> Rows:
        """``POST /v1/search/{aggregate}`` with the HTTP body."""
        return self._rows(0x03, aggregate, {}, json.dumps(body).encode())

    @_observed
    @_retry_busy
    def _json(self, route: int, path: str, params: Mapping[str, str], body: Any) -> tuple[int, Any]:
        s, q = self._send(route, path, params, b"" if body is None else json.dumps(body).encode())
        try:
            o, _, b, _ = self._take(q, s, _mutating(route, params))
            if o == _JSON:
                d = _Rd(b)
                st = d.u16()
                v = json.loads(d.lp())
                # A JSON frame with an error status is a refusal like an ERROR frame: one error path.
                if not 200 <= st < 300:
                    raise _answered(OliviaDbError.of(st, v if isinstance(v, dict) else {"detail": str(v)}))
                return st, v
            if o == _ERROR:
                raise _problem(b)
            raise NativeProtocolError(f"opcode {o:#04x} for a JSON response")
        finally:
            self._done(s)

    def txn(self, body: Mapping[str, Any]) -> tuple[int, Any]:
        """``POST /v1/txn``: the HTTP route's status and answer. A body with an ``idempotency_key`` is
        also sent as the request parameter ``idempotency-key``, and may then be sent again after a
        connection was lost (OliviaDB/oliviadb#322). A transaction without a key gets a transaction
        handle when the server has ``txn.id``; its unknown outcome carries it."""
        handle = body.get("txn_id")
        if handle is not None:
            _require_txn_ids(self._link.txn_ids)
        elif self._link.txn_ids and not body.get("idempotency_key") and not body.get("lookup"):
            handle = new_txn_id(*op_paths(body))
            body = {**body, "txn_id": handle}
        with _carrying(handle):
            return self._json(0x04, "", _txn_params(body), body)

    def outcome(self, txn_id: str) -> Any:
        """:meth:`oliviadb.OliviaDbClient.outcome` over the native protocol."""
        _require_txn_ids(self._link.txn_ids)
        return self._json(0x04, "", {}, {"lookup": True, "txn_id": txn_id})[1]

    def features(self) -> frozenset[str]:
        """The server's capabilities, as the handshake listed them (``GET /v1/capabilities``)."""
        return self._link.features

    def catalog(self) -> dict[str, Any]:
        """``GET /v1/data/catalog`` (route ``CATALOG``, capability ``catalog.native``): the same document."""
        if not self._link.catalog:
            raise OliviaDbError(0, {"detail": "the server lacks catalog.native: read the data catalog over HTTP"})
        return cast("dict[str, Any]", self._json(0x16, "", {}, None)[1])

    def batch_get(self, body: Mapping[str, Any]) -> tuple[int, Any]:
        """``POST /v1/aggregates:batchGet`` (route ``BATCH_GET``): several nodes in one snapshot.
        A read: it is sent again after a lost connection."""
        return self._json(0x12, "", {}, body)

    def vector_search(self, index: str, body: Mapping[str, Any]) -> tuple[int, Any]:
        """``POST /v1/vector-search/{index}`` (route ``VECTOR_SEARCH``, spec ``native-protocol.md`` 4.1): a read."""
        return self._json(0x09, index, {}, body)

    def write(
        self,
        method: str,
        path: str,
        body: Mapping[str, Any],
        idempotency_key: str | None = None,
        txn_id: str | None = None,
    ) -> tuple[int, Any]:
        """``POST``, ``PATCH`` or ``DELETE /v1/aggregates/{path}``: the status and JSON answer.
        ``idempotency_key``: the parameter ``idempotency-key``; ``txn_id``: the write's handle
        (parameter ``txn-id``), a fresh one when the server has them and there is no key."""
        if txn_id is not None:
            _require_txn_ids(self._link.txn_ids)
        elif self._link.txn_ids and idempotency_key is None:
            txn_id = new_txn_id(path)
        params = _write_params(method, idempotency_key)
        if txn_id is not None:
            params["txn-id"] = txn_id
        with _carrying(txn_id):
            return self._json(0x05, path, params, body)

    def proposal(
        self, method: str, path: str = "", params: Mapping[str, str] | None = None, body: Any = None
    ) -> tuple[int, Any]:
        """A proposals route (``0x08``, core ``docs/proposals.md``): ``path`` is what follows
        ``/v1/proposals`` (empty, ``{id}`` or ``{id}/approve|reject|withdraw``), ``method`` GET
        or POST, ``params`` the listing's ``status``, ``limit``, ``after``; the status and the
        JSON answer."""
        return self._json(0x08, path, {"method": method, **(params or {})}, body if body is not None else {})

    def proposal_submit(self, reason: str, ops: list[Mapping[str, Any]], expires_in: str | int | None = None) -> Any:
        """Propose a change set (``POST /v1/proposals``): ``ops`` are ``{"op": "insert|update|delete",
        "path", "fields"}``; stored with the versions read, applied only when a profile that approves
        the author's profile says so. Returns the pending proposal."""
        body: dict[str, Any] = {"reason": reason, "ops": list(ops)}
        if expires_in is not None:
            body["expires_in"] = expires_in
        return self.proposal("POST", "", None, body)[1]

    def proposals(self, status: str | None = None, limit: int | None = None, after: str | None = None) -> Any:
        """``GET /v1/proposals``: ``{"proposals", "next"}``, oldest first; ``next`` is the next ``after``."""
        q = {k: str(v) for k, v in (("status", status), ("limit", limit), ("after", after)) if v is not None}
        return self.proposal("GET", "", q)[1]

    def get_proposal(self, id: str) -> Any:
        """``GET /v1/proposals/{id}``: the operations as differences under the caller's profile."""
        return self.proposal("GET", id)[1]

    def approve_proposal(self, id: str, reason: str = "") -> Any:
        """Apply a pending proposal as one transaction; a changed record is 409 ``proposal-stale``."""
        return self.proposal("POST", f"{id}/approve", None, {"reason": reason})[1]

    def reject_proposal(self, id: str, reason: str) -> Any:
        """Reject a pending proposal; the reason is required."""
        return self.proposal("POST", f"{id}/reject", None, {"reason": reason})[1]

    def withdraw_proposal(self, id: str, reason: str = "") -> Any:
        """The author takes a pending proposal back."""
        return self.proposal("POST", f"{id}/withdraw", None, {"reason": reason})[1]

    def layout_get(self, layout_id: str) -> tuple[int, Any]:
        """The numbered fields of a registered writer layout (read scope)."""
        return self._json(0x0A, layout_id, {}, None)

    def admin_layouts(self, layout_id: str | None = None) -> tuple[int, Any]:
        """List registered layouts, or retrieve one and its sources by id (admin)."""
        return self._json(0x0B, layout_id or "", {}, None)

    def agg_erase_subject(self, aggregate: str, subject: str, request_state: str | None = None) -> tuple[int, Any]:
        """Irreversibly erase an aggregate subject (admin). It needs the confirmation of another
        principal with the admin scope: the first call answers ``(202, {"input_required": ...,
        "request_state": ...})``; after the other principal confirmed at the URL in it, call again
        with that ``request_state`` to erase."""
        body: dict[str, Any] = {"aggregate": aggregate, "subject": subject}
        if request_state is not None:
            body["request_state"] = request_state
        return self._json(0x0C, "", {}, body)

    def admin_report(self, which: str) -> tuple[int, Any]:
        """The operator report (stats or check; admin)."""
        route = {"stats": 0x0D, "check": 0x0E}.get(which)
        if route is None:
            raise ValueError(f"{which}: the reports are stats and check")
        return self._json(route, "", {}, None)

    def memory_index_purge(self) -> tuple[int, Any]:
        """Compact deleted recall-index entries out of the live files (admin)."""
        return self._json(0x0F, "", {}, {})

    def changes(self, paths: list[str], start: str, buffer: int = DEFAULT_CHANGE_CREDIT) -> Changes:
        """The change stream of native aggregates under ``paths``, from a position (``start``,
        ``now`` or a record's), until the returned ``Changes`` is closed. It returns when the server
        has fixed the stream's start (``STARTED``): ``Changes.start_position`` is that position, and
        a write made after this returns is on the stream. A server older than 0.6 sends no
        acknowledgement: ``start_position`` is ``None`` and the start was fixed when the server first
        read the log, so a write made right after may fall before it.

        At most ``buffer`` records are sent ahead of the reader (credit): a slow reader slows the
        stream and nothing is dropped. A server without credit (older than 0.6) pushes what it
        finds; the stream then keeps at most ``CHANGE_BUFFER_WITHOUT_CREDIT`` frames and fails with
        ``change-buffer-full``. This raw stream ends with the server's errors (``stream-paused``);
        ``Db.watch_started`` resumes by itself."""
        window = max(1, min(buffer, 2**32 - 1))
        params = {"path": " ".join(paths), "from": start}
        credit = self._link.credit
        if credit:
            params["credit"] = str(window)
        s, q = self._send(0x06, "", params, b"", window + 8 if credit else CHANGE_BUFFER_WITHOUT_CREDIT)
        position: str | None = None
        if self._link.change_started:
            # The server fixes the start before it answers: a write made after this returns is on the
            # stream (spec native-protocol.md 4, "Starting a change stream").
            try:
                o, _, b, _ = self._take(q, s, False)
                if o == _ERROR:
                    raise _problem(b)
                if o != _STARTED:
                    raise NativeProtocolError(f"opcode {o:#04x} before STARTED")
                position = _Rd(b).str()
            except BaseException:
                self._done(s)
                raise
        return Changes(self, s, q, position, window if credit else None)

    def _grant(self, stream: int, n: int) -> None:
        if self._link.closed is None:
            try:
                with self._wlock:
                    self._sock.sendall(_frame(_CREDIT, stream, _varint(n)))
            except OSError:
                pass  # the connection has ended: the next read says so

    def layout_fields(self, layout: str) -> tuple[tuple[int, str, str], ...] | None:
        """The fields of a writer layout a descriptor of this connection described: (number, name,
        type text) each, the fixed, variant-case and tail fields (spec native-protocol.md 5)."""
        return self._layouts.get(layout)

    def _cancel(self, stream: int) -> None:
        if self._link.closed is None:
            try:
                with self._wlock:
                    self._sock.sendall(_frame(_CANCEL, 0, stream.to_bytes(4, "big")))
            except OSError:
                pass

    def close(self) -> None:
        """Closes the connection: requests in flight and later ones raise ``OutcomeUnknownError`` /
        ``UnavailableError`` ("closed by the client")."""
        self._link.shut("closed by the client")
        self._finalizer()

    def __enter__(self) -> NativeClient:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()


class _Grant:
    """The credit of one change stream: given back once half of the window has been taken."""

    def __init__(self, window: int) -> None:
        self.window = window
        self.taken = 0

    def took(self) -> int:
        self.taken += 1
        if self.taken < max(1, self.window // 2):
            return 0
        n, self.taken = self.taken, 0
        return n


class _ChangeQueue(queue.Queue):  # type: ignore[type-arg]
    """A change stream's queue of at most ``cap`` frames: past it the frames are dropped and the
    reader is told after the ones kept (never silently)."""

    def __init__(self, cap: int) -> None:
        super().__init__()
        self.cap = cap
        self.overflowed = False

    def put(self, item: Any, block: bool = True, timeout: float | None = None) -> None:
        if isinstance(item, tuple) and item[0] == _CHANGE and self.qsize() >= self.cap:
            if not self.overflowed:
                self.overflowed = True
                super().put(_OVERFLOW)
            return
        if self.overflowed and isinstance(item, tuple):
            return
        super().put(item)


_OVERFLOW: Any = object()


def _overflow(cap: int) -> OliviaDbError:
    return OliviaDbError.of(
        503,
        {
            "type": "https://olivia-db.com/problems/change-buffer-full",
            "title": "change buffer full",
            "detail": f"change buffer full ({cap} frames not yet read): the stream was cancelled; open it "
            "again from the position of the last change read",
            "retryable": False,
        },
    )


class Change:
    """One change record."""

    def __init__(self, body: bytes, descs: Mapping[int, Desc]) -> None:
        self._body = body
        self._descs = descs

    def to_json(self) -> dict[str, Any]:
        """The record as the HTTP change stream's JSON object."""
        r = _Rd(self._body)
        cflags = r.u8()
        position = r.str()
        version = r.u64()
        op = {1: "insert", 2: "replace", 3: "delete"}.get(r.u8())
        if op is None:
            raise NativeProtocolError("change op")
        id_ = r.take(16).hex()
        parent = r.str()
        if r.p == len(self._body) and not cflags & 3:
            # The frame an erasure had before the server sent its identity (0.5.2 and older): it ends at
            # the parent, no node and no path. It is an erasure whose identity is unknown
            # (OliviaDB/oliviadb#308: a mixed deployment must not fail at it).
            return {
                "key": id_,
                "position": position,
                "collection": "",
                "path": "",
                "type": "",
                "node_key": None,
                "op": op,
                "version": _int_json(version),
                "layout": None,
                "erased": True,
            }
        if cflags & 4:
            # The data subject was erased: no node, so its identity follows the parent (spec
            # native-protocol.md 6.2: path, type, key as JSON text). The record is the HTTP stream's,
            # with "erased": true and neither "before" nor "after".
            path = r.str()
            type_name = r.str()
            return {
                "key": id_,
                "position": position,
                "collection": path.split("/", 1)[0],
                "path": path,
                "type": type_name,
                "node_key": json.loads(r.str()),
                "op": op,
                "version": _int_json(version),
                "layout": None,
                "erased": True,
            }
        sides = []
        for bit in (1, 2):
            if cflags & bit:
                e = _entry(r, self._descs)
                if not isinstance(e, Node):
                    raise NativeProtocolError("an entry in a change")
                sides.append((bit, e.to_json(parent, False), e.desc))
        if not sides:
            raise NativeProtocolError("a change without a node")
        _, last, d = sides[-1]
        rec: dict[str, Any] = {
            "key": id_,
            "position": position,
            "collection": d.aggregate,
            "path": last["path"],
            "type": d.type_name,
            "node_key": last["key"],
            "op": op,
            "version": _int_json(version),
            "layout": last["layout"],
        }
        for bit, v, _ in sides:
            rec["before" if bit == 1 else "after"] = v["fields"]
        return rec


class Changes:
    """A change stream (``CHANGES``): its records as they come. Read by one thread at a time; it
    shares the connection with other requests, and ``close()`` cancels it."""

    def __init__(
        self,
        conn: NativeClient,
        stream: int,
        q: queue.Queue[_Received],
        start: str | None = None,
        credit: int | None = None,
    ) -> None:
        #: The position the stream starts after, as the server fixed it; ``None`` when it did not say.
        self.start_position = start
        self._conn = conn
        self._stream = stream
        self._q = q
        self._ended = False
        self._closed = False
        self._grants = None if credit is None else _Grant(credit)

    @property
    def start_confirmed(self) -> bool:
        """Whether the server acknowledged the start (``start_position`` is not ``None``)."""
        return self.start_position is not None

    def __iter__(self) -> Iterator[Change]:
        return self

    def __next__(self) -> Change:
        while True:
            r = self._next_frame()
            if r is not None:
                return r

    def _next_frame(self) -> Change | None:
        if self._ended or self._closed:
            raise StopIteration
        r = self._q.get()
        if r is _STOP:
            # ``close()`` woke this wait (possibly from another thread): the stream ended.
            self._ended = True
            raise StopIteration
        if isinstance(r, _Closed):
            self._ended = True
            raise _lost(r, False)
        if r is _OVERFLOW:
            self._ended = True
            self._conn._cancel(self._stream)
            self._conn._done(self._stream)
            raise _overflow(CHANGE_BUFFER_WITHOUT_CREDIT)
        o, _, b, d = r
        if o == _CHANGE:
            if self._grants is not None and (n := self._grants.took()):
                self._conn._grant(self._stream, n)
            return Change(b, d)
        if o == _STARTED:
            return None
        self._ended = True
        if o == _END:
            raise StopIteration
        if o == _ERROR:
            raise _problem(b)
        raise NativeProtocolError(f"opcode {o:#04x} in a change stream")

    def close(self) -> None:
        """Cancel the stream. A ``next()`` that is waiting (in another thread) wakes and raises
        ``StopIteration``, and so does every later one. Safe to call more than once."""
        if self._closed:
            return
        self._closed = True
        self._conn._cancel(self._stream)
        self._conn._done(self._stream)
        self._q.put(_STOP)

    def __enter__(self) -> Changes:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()


class ReconnectingNativeClient:
    """A native connection that connects again by itself (server restart, failover, network): the
    typed database (``Db(client)``) lives across restarts. It makes a connection when the first
    request needs one and again whenever the connection has ended, until ``close()``.

    What is sent again after a connection ended is decided by what could have happened to the
    request: one that never left (the connection had ended before) is sent on a new connection, and
    so is a read that got no answer; a write that was sent and got no answer is never sent again
    and raises ``OutcomeUnknownError``: read before you write again. A refusal by the server
    (conflict, not found, ...) is not sent again. Thread-safe."""

    #: How long, and for how many rounds of the nodes, a request is tried again.
    retry_for: float = RETRY_FOR
    retries: int = 3
    _nodes: int = 1
    _request_timeout: float | bool | None = False  # False: the connection's own default
    #: The token function of ``tcp()``/``tls()``, if the credential is one.
    _tokens: TokenSource | None = None

    def __init__(self, connector: Callable[[], NativeClient]) -> None:
        """``connector`` makes a connection: ``lambda: NativeClient.connect_tcp(host, port,
        "token", key)``, or one that tries the nodes of an HA pair in order."""
        self._connector = connector
        self._observe: tuple[RequestHooks, str | TraceparentSource | None] = (None, None)
        self._lock = threading.Lock()  # the state below; never held while connecting
        self._connect_lock = threading.Lock()  # one connect at a time
        self._failures = 0  # consecutive failed connects (back-off)
        self._on_reconnect: list[Callable[[ReconnectEvent], None]] = []
        self._cur: NativeClient | None = None
        self._closed = False
        self._advance: Callable[[], None] = lambda: None
        #: Connections replaced because the token ran out, while a request or a stream holds them.
        self._replaced: weakref.WeakSet[NativeClient] = weakref.WeakSet()

    @property
    def _renews_token(self) -> bool:
        return self._tokens is not None

    @classmethod
    def _with_credential(cls, credential: Token, connect: Callable[[str], NativeClient]) -> ReconnectingNativeClient:
        """A client whose connector is ``connect`` with the credential, or with the token function's
        token, asked again when the server refuses it."""
        if not callable(credential):
            fixed = credential
            return cls(lambda: connect(fixed))
        tokens = TokenSource(credential)

        def renewing() -> NativeClient:
            token = tokens.get()
            try:
                return connect(token)
            except AuthenticationError:
                tokens.rejected(token)
                other = tokens.get()
                if other == token:
                    raise
                return connect(other)

        client = cls(renewing)
        client._tokens = tokens
        return client

    def timeout(self, seconds: float | None) -> ReconnectingNativeClient:
        """``NativeClient.timeout`` for this connection and every one it makes later."""
        with self._lock:
            self._request_timeout = seconds
            if self._cur is not None:
                self._cur.timeout(seconds)
        return self

    def _configure(self, nodes: int, good: list[int], retry_for: float, retries: int) -> ReconnectingNativeClient:
        def advance() -> None:
            good[0] = (good[0] + 1) % nodes

        self._advance, self._nodes, self.retry_for, self.retries = advance, nodes, retry_for, retries
        return self

    @classmethod
    def tls(
        cls,
        nodes: Sequence[str],
        scheme: str,
        credential: Token,
        *,
        context: ssl.SSLContext | None = None,
        ca_file: str | None = None,
        server_name: str | None = None,
        timeout: float | None = CONNECT_TIMEOUT,
        retry_for: float = RETRY_FOR,
        retries: int = 3,
    ) -> ReconnectingNativeClient:
        """:meth:`tcp` over TLS (:meth:`NativeClient.connect_tls`): ``nodes`` (``host:port`` each)
        tried in order, the one that answered last first; a node that does not connect, finish the
        TLS handshake and answer the native handshake within ``timeout`` seconds is given up."""
        if not nodes:
            raise ValueError("no nodes")
        good = [0]
        # A CA file that cannot be read is said now, not as a node that is unavailable.
        context = context or client_context(ca_file)

        def connect(credential: str) -> NativeClient:
            last: BaseException | None = None
            final: BaseException | None = None  # spec 2.1: stays the answer after one pass
            for k in range(len(nodes)):
                i = (good[0] + k) % len(nodes)
                host, _, port = nodes[i].rpartition(":")
                try:
                    c = NativeClient.connect_tls(
                        host,
                        int(port),
                        scheme,
                        credential,
                        context,
                        ca_file=ca_file,
                        server_name=server_name,
                        timeout=timeout,
                    )
                except (OSError, OliviaDbError) as e:
                    last = e
                    if getattr(e, "retryable", None) is False:
                        final = e
                    continue
                good[0] = i
                return c
            assert last is not None
            raise final or last

        return cls._with_credential(credential, connect)._configure(len(nodes), good, retry_for, retries)

    @classmethod
    def tcp(
        cls,
        nodes: Sequence[str],
        scheme: str,
        credential: Token,
        timeout: float | None = CONNECT_TIMEOUT,
        *,
        retry_for: float = RETRY_FOR,
        retries: int = 3,
    ) -> ReconnectingNativeClient:
        """Plain TCP to ``nodes`` (``host:port`` each), tried in order, the one that answered last
        first. A node that does not connect and answer the handshake within ``timeout`` seconds is
        given up and the next one tried."""
        if not nodes:
            raise ValueError("no nodes")
        good = [0]

        def connect(credential: str) -> NativeClient:
            last: BaseException | None = None
            final: BaseException | None = None  # spec 2.1: stays the answer after one pass
            for k in range(len(nodes)):
                i = (good[0] + k) % len(nodes)
                host, _, port = nodes[i].rpartition(":")
                try:
                    c = NativeClient.connect_tcp(host, int(port), scheme, credential, timeout)
                except (OSError, OliviaDbError) as e:
                    last = e
                    if getattr(e, "retryable", None) is False:
                        final = e
                    continue
                good[0] = i
                return c
            assert last is not None
            raise final or last

        return cls._with_credential(credential, connect)._configure(len(nodes), good, retry_for, retries)

    @property
    def closed(self) -> bool:
        """Whether ``close()`` was called: a reconnecting client is otherwise never closed."""
        return self._closed

    def connection(self) -> NativeClient:
        """The connection requests go through now, made when there is none or it has ended. The
        connector runs without the client's lock (callers that need no new connection never wait
        for it), one connect at a time; after failed connects the next waits a little longer each
        time (50 ms, doubling, at most 1 s)."""
        with self._lock:
            if self._closed:
                raise _closed("the client is closed")
        token = None if self._tokens is None else self._tokens.get()  # no lock held: it may take long

        def usable(c: NativeClient | None) -> bool:
            return c is not None and not c.closed and (token is None or c._token == token)

        with self._lock:
            if usable(self._cur):
                return cast(NativeClient, self._cur)
        with self._connect_lock:
            with self._lock:
                if self._closed:
                    raise _closed("the client is closed")
                if usable(self._cur):
                    return cast(NativeClient, self._cur)  # another thread connected while this one waited
                observe = self._observe
                failures = self._failures
            if failures:
                time.sleep(min(0.05 * (1 << min(failures - 1, 6)), 1.0))
            try:
                c = self._connector().observe(*observe)
            except (OSError, OliviaDbError) as e:
                with self._lock:
                    self._failures += 1
                _call_hooks(self._on_reconnect, ReconnectEvent(failures, e))
                if isinstance(e, OliviaDbError):
                    raise
                raise _unavailable(f"no connection: {e}") from e
            _call_hooks(self._on_reconnect, ReconnectEvent(failures, None))
            with self._lock:
                self._failures = 0
                if self._closed:
                    c.close()
                    raise _closed("the client is closed")
                if self._cur is not None and not self._cur.closed:
                    # Not closed here: the requests and streams on it go on until they end.
                    self._replaced.add(self._cur)
                self._cur = c
                if self._request_timeout is not False:
                    c.timeout(self._request_timeout)
                if self._observe != observe:
                    c.observe(*self._observe)
            return c

    def observe(
        self,
        on_request: RequestHooks = None,
        traceparent: str | TraceparentSource | None = None,
    ) -> ReconnectingNativeClient:
        """``NativeClient.observe`` for this connection and every one it makes later."""
        with self._lock:
            self._observe = (on_request, traceparent)
            if self._cur is not None:
                self._cur.observe(on_request, traceparent)
        return self

    def add_reconnect_listener(self, fn: Callable[[ReconnectEvent], None]) -> ReconnectingNativeClient:
        """``fn(ReconnectEvent)`` is called each time this client connects (again) or fails to
        (OliviaDB/oliviadb#111): the first connect, one after the connection ended, one that failed."""
        with self._lock:
            self._on_reconnect = [*self._on_reconnect, fn]
        return self

    def add_listener(self, fn: Callable[[RequestEvent], None]) -> ReconnectingNativeClient:
        """``NativeClient.add_listener`` for this connection and every one it makes later."""
        return self.observe(_add_listener(self._observe[0], fn), self._observe[1])

    def remove_listener(self, fn: Callable[[RequestEvent], None]) -> ReconnectingNativeClient:
        """Removes a hook added with ``add_listener``."""
        return self.observe(_remove_listener(self._observe[0], fn), self._observe[1])

    def _call(self, f: Callable[[NativeClient], _T], keyed: bool = False) -> _T:
        deadline = time.monotonic() + self.retry_for
        budget = self.retries * self._nodes
        attempt = 0
        # A keyed write whose answer was lost or 504 outcome-unknown: it goes again under its key
        # (the server replays the stored result when the first copy committed), and whatever then
        # ends the retries without an answer is an unknown outcome with the last refusal in its text.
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
            c: NativeClient | None = None
            try:
                c = self.connection()
                return f(c)
            except OutcomeUnknownError as e:
                if not keyed or self._closed:
                    raise
                unknown, last = unknown or e, cast(OliviaDbError, e)
            except AuthenticationError as e:
                # The server did not run the request, and closes the connection: once more with
                # another token, if the function gives one.
                if c is not None and not renewed and self._reject(c):
                    renewed = True
                    continue
                if unknown is not None:
                    raise _still_unknown(unknown, e) from unknown
                raise
            except UnavailableError as e:
                # Sent again only where that is safe: a request that never left, a read that got
                # no answer, or a refusal the server marked retryable.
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
                # Another node, if there is one; the requests in flight on this connection stay on it.
                with self._lock:
                    if self._cur is c:
                        self._cur = None
                        self._advance()
                time.sleep(min(0.05 * (1 << min(attempt - 1, 6)), 1.0))

    def get(self, path: str, params: Mapping[str, str] | None = None) -> Rows:
        """Read a node or listing at ``path`` over the native protocol, reconnecting on retryable
        transport failures. Delegates to :meth:`NativeClient.get`."""
        return self._call(lambda c: c.get(path, params))

    def lookup(self, index: str, params: Mapping[str, str] | None = None) -> Rows:
        """Query secondary index ``index`` over the native protocol, reconnecting on retryable
        transport failures. Delegates to :meth:`NativeClient.lookup`."""
        return self._call(lambda c: c.lookup(index, params))

    def search(self, aggregate: str, body: Mapping[str, Any]) -> Rows:
        """Full-text search ``aggregate`` over the native protocol, reconnecting on retryable
        transport failures. Delegates to :meth:`NativeClient.search`."""
        return self._call(lambda c: c.search(aggregate, body))

    def txn(self, body: Mapping[str, Any]) -> tuple[int, Any]:
        """Run a transaction over the native protocol.

        Resends on transport failure only when ``body`` carries an ``idempotency_key``; otherwise
        raises :class:`OutcomeUnknownError` if the connection drops after sending.
        """
        return self._call(lambda c: c.txn(body), keyed=bool(body.get("idempotency_key")))

    def outcome(self, txn_id: str) -> Any:
        """:meth:`oliviadb.OliviaDbClient.outcome` over the native protocol."""
        return self._call(lambda c: c.outcome(txn_id), keyed=True)

    def features(self) -> frozenset[str]:
        """:meth:`NativeClient.features`."""
        return self._call(lambda c: c.features())

    def catalog(self) -> dict[str, Any]:
        """:meth:`NativeClient.catalog`."""
        return self._call(lambda c: c.catalog())

    def batch_get(self, body: Mapping[str, Any]) -> tuple[int, Any]:
        """Batch-read up to 100 paths over the native protocol, reconnecting on retryable failures.
        Delegates to :meth:`NativeClient.batch_get`."""
        return self._call(lambda c: c.batch_get(body))

    def vector_search(self, index: str, body: Mapping[str, Any]) -> tuple[int, Any]:
        """Run a vector search against ``index`` over the native protocol, reconnecting on retryable
        failures. Delegates to :meth:`NativeClient.vector_search`."""
        return self._call(lambda c: c.vector_search(index, body))

    def write(
        self,
        method: str,
        path: str,
        body: Mapping[str, Any],
        idempotency_key: str | None = None,
        txn_id: str | None = None,
    ) -> tuple[int, Any]:
        """Send a single-node write (``POST``, ``PUT``, ``PATCH``, or ``DELETE``) over the native
        protocol. Resends after a lost answer only when ``idempotency_key`` is set."""
        keyed = idempotency_key is not None
        return self._call(lambda c: c.write(method, path, body, idempotency_key, txn_id), keyed=keyed)

    def changes(self, paths: list[str], start: str = "now", buffer: int = DEFAULT_CHANGE_CREDIT) -> Changes:
        """The change stream on one connection: it does not resume on another after a restart
        (``Db.watch_started`` does)."""
        c = self.connection()
        try:
            return c.changes(paths, start, buffer)
        except AuthenticationError:
            # The token ran out under the connection: opened once more with another one.
            if not self._reject(c):
                raise
            return self.connection().changes(paths, start, buffer)

    def _reject(self, c: NativeClient) -> bool:
        """After a 401 on ``c``: whether the token function gives another token; ``c`` is then no
        longer used."""
        if self._tokens is None:
            return False
        self._tokens.rejected(c._token)
        if self._tokens.get() == c._token:
            return False
        with self._lock:
            if self._cur is c:
                self._cur = None
        return True

    def layout_fields(self, layout: str) -> tuple[tuple[int, str, str], ...] | None:
        """Return cached ``(number, name, type)`` field tuples for ``layout`` on the active
        connection, or ``None`` if not connected or not yet received."""
        c = self._cur
        return c.layout_fields(layout) if c is not None else None

    def close(self) -> None:
        """Closes the connection; later requests raise ``UnavailableError``."""
        with self._lock:
            self._closed = True
            if self._cur is not None:
                self._cur.close()
            for c in list(self._replaced):
                c.close()

    def __enter__(self) -> ReconnectingNativeClient:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()
