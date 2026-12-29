# SPDX-License-Identifier: Apache-2.0
"""Typed models and queries: the runtime of the package ``oliviadb codegen --lang python``
generates (``sdk-dsl.md`` of the specification). Generated code holds the schema's models (frozen
dataclasses), keys, paths, patches and new-node types, and tables that describe them; every
request is made here, over HTTP (``OliviaDbClient``) or the native protocol (``NativeClient`` of
``oliviadb.native``).

    db = bank.Db(OliviaDbClient(url, api_key=key))
    c = db.get(Customer.key("42"), tree=True)
    with db.txn() as t:
        t.update(Customer.key("42").account("1001"), Account.Patch(add_balance=-amount))
        t.update(Customer.key("42").account("1002"), Account.Patch(add_balance=amount))

A read's answer is decoded into the model from the node form the network API documents
(``docs/network-api.md``, "Native aggregates"): over HTTP its JSON, over the native protocol the
rows given in that form by the row reader (``Rows.to_json``). A node written with another layout of
its type than the one the generated code was made for (an older version of the schema) is read by
field number from that layout's fields (the connection's type descriptors, or ``GET
/v1/layouts/{id}`` over HTTP), fields it lacks with their declared defaults; a field whose type
conflicts is ``SchemaMismatchError`` naming it, never decoded by guess. A field the model
requires and the answer lacks, or shows masked where it is not text (a number, decimal or date
shows as ``****``), is a ``DecodeError`` naming it, never a default. A masked text field is text like
any other (the answer has no marker for it, for example ``********lace``), so the client cannot tell
it: generate the code with the profile of the key that reads.

A node read without a tree has empty child lists and ``is_tree`` false; a tree read fills them and
sets ``is_tree`` (an empty list after a node read is not data: check ``is_tree``). A tree read that
cut a listing (``each``, or the 1000 nodes of a tree) leaves ``is_tree`` false too: its lists hold
only what was read; ``get_cuts`` returns the cut listings and where each goes on.

Grants are classes: a generated path derives from ``Gettable``, ``Treeable``, ``Updatable``,
``Deletable`` (a node) or ``Listable``, ``Insertable`` (a collection) only when the profile it
was generated for grants the operation, so that a type checker (mypy) rejects an operation the
profile does not grant.
"""

from __future__ import annotations

import asyncio
import builtins
import collections
import dataclasses
import datetime as _dt
import decimal
import enum
import functools
import inspect
import json
import random
import re
import threading
import time
import urllib.parse
import warnings
from collections.abc import Callable, Coroutine, Generator, Iterable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass, field, replace
from decimal import Decimal
from typing import TYPE_CHECKING, Any, ClassVar, Generic, Literal, NamedTuple, Protocol, TypeVar, cast, overload

from . import (
    AuthenticationError,
    ConditionFailedError,
    ConnectionClosedError,
    GoneError,
    InvalidRequestError,
    NotFoundError,
    NotSupportedError,
    OliviaDbClient,
    OliviaDbError,
    OutcomeUnknownError,
    PositionExpired,
    UnavailableError,
    _committed_unreadable,
    _outcome_unknown,
    _send_batch,
)
from .native import DEFAULT_CHANGE_CREDIT, NativeProtocolError

if TYPE_CHECKING:
    from .native import NativeClient, ReconnectingNativeClient
    from .native_async import SyncBridge

__all__ = [
    "UNSET",
    "AsOf",
    "Batch",
    "BatchItem",
    "Change",
    "Changes",
    "Coll",
    "CollPath",
    "Db",
    "DeclaredCondition",
    "DecodeError",
    "Deletable",
    "F",
    "Field",
    "Filterable",
    "Gettable",
    "Group",
    "Included",
    "Insertable",
    "InsertedMany",
    "ItemOutcome",
    "KeyBound",
    "KeyPart",
    "Listable",
    "LookupHit",
    "Many",
    "ModelType",
    "Node",
    "NodePath",
    "Order",
    "Page",
    "Patch",
    "Path",
    "Pattern",
    "Ref",
    "Returning",
    "SchemaMismatchError",
    "Scored",
    "Searchable",
    "Snapshot",
    "SumField",
    "Treeable",
    "Twin",
    "Txn",
    "TxnClosedError",
    "Unique",
    "Updatable",
    "Walk",
    "WatchStream",
    "Watchable",
    "WriteOp",
    "Written",
    "as_of_text",
    "c_bool",
    "c_bytes",
    "c_date",
    "c_dec",
    "c_enum",
    "c_float",
    "c_int",
    "c_ref",
    "c_ref_keyed",
    "c_str",
    "c_ts",
    "change_of",
    "check_idempotency_key",
    "day",
    "enc",
    "key_text",
    "month",
    "year",
]

M = TypeVar("M")
N = TypeVar("N")
P = TypeVar("P", bound="Patch")
R = TypeVar("R")
H = TypeVar("H")
T = TypeVar("T")
T_co = TypeVar("T_co", covariant=True)
K = TypeVar("K")
W = TypeVar("W")
if TYPE_CHECKING:
    from .model import Outcome

Json = dict[str, Any]
_List = list


class RequestRefusedError(OliviaDbError):
    """A request the client refused before sending it (a listing's limit above the profile's, a
    transaction operation that cannot be built): nothing was sent."""

    def __init__(self, message: str) -> None:
        super().__init__(0, {"type": "request-refused", "detail": message})


class DecodeError(OliviaDbError):
    """An answer the generated code cannot read as its model (a field missing or of another type).
    A client-side error (status 0) under ``OliviaDbError``, as the other SDKs' (OliviaDB/oliviadb#262)."""

    def __init__(self, message: str = "") -> None:
        super().__init__(0, {"type": "decode", "detail": message})
        self.args = (message,)


class SchemaMismatchError(OliviaDbError):
    """A node written with a layout that conflicts with the generated code's on a field (another
    type under the same number), or whose fields the connection does not know. A client-side error
    (status 0) under ``OliviaDbError`` (OliviaDB/oliviadb#262)."""

    def __init__(self, message: str = "") -> None:
        super().__init__(0, {"type": "schema-mismatch", "detail": message})
        self.args = (message,)


# ---- values ----


class _Keyed(Protocol[K]):
    """A generated model with a typed key (``Merchant.Key`` is the class of ``Merchant.key(..)``)."""

    Key: ClassVar[type[K]]


class Ref(Generic[T_co]):
    """A reference field (``ref T``): the target's levels below where the reference starts, as the
    network API shows them. An optional reference that is not set is ``None`` (the server writes
    null); a required one is never empty (the server refuses ``""``). An empty text is still
    read, and ``key_parts`` is ``()`` for it."""

    __slots__ = ("_key", "text")

    def __init__(self, text: str, key_of: Callable[[Ref[Any]], Any] | None = None) -> None:
        self.text = text
        self._key = key_of

    @classmethod
    def to(cls, target: NodePath[Any]) -> Ref[Any]:
        """The reference to the node a typed path names: the key part of each of its levels, as
        the server writes them, so a key with a space, ``,`` or ``/`` needs no encoding by the
        caller and the reference equals the one read back (OliviaDB/oliviadb#344). Its ``key()``
        is that path."""
        levels = target.path.text.split("/")
        return cls("/".join(levels[1::2]), lambda _r: target)

    def key(self: Ref[_Keyed[K]]) -> K:
        """The typed key of the target (``MerchantKey``, the typed path ``Merchant.key("M1")``):
        what ``db.get`` takes. Only a type with no parent and no twins has one (mypy refuses
        ``key()`` on any other ``Ref``; at run time it raises ``ValueError``): use ``key_parts``
        there (OliviaDB/oliviadb#344)."""
        if self._key is None:
            raise ValueError(
                f"Ref({self.text!r}): no typed key (the target has a parent or twins, "
                "or the reference was built from text); use key_parts"
            )
        return cast(K, self._key(self))

    @property
    def key_parts(self) -> tuple[str, ...]:
        """The key parts of the target, decoded, in order across the levels (the text holds them
        percent-encoded): ``Ref.to(path of "S 1").key_parts == ("S 1",)``."""
        if not self.text:
            return ()
        try:
            return _ref_parts(self.text)
        except ValueError as e:
            raise DecodeError(f"reference {self.text!r}: {e}") from e

    def __eq__(self, o: object) -> bool:
        return isinstance(o, Ref) and o.text == self.text

    def __hash__(self) -> int:
        return hash(self.text)

    def __repr__(self) -> str:
        return f"Ref({self.text!r})"


# `re.ASCII`: `\d` alone takes every Unicode digit, which `int` and `Decimal` read.
_TS = re.compile(
    r"(\d{4}-\d{2}-\d{2})[Tt](\d{2}):(\d{2}):(\d{2})(?:\.(\d+))?(?:([Zz])|([+-])(\d{2}):(\d{2}))", re.ASCII
)


def _ts_parse(s: str) -> _dt.datetime:
    """RFC 3339 5.6: ``t`` and ``z`` in lower case, any number of fraction digits (past the sixth
    cut off: a microsecond is the finest unit stored) and a numeric offset, which is normalised
    to UTC (OliviaDB/oliviadb#341)."""
    m = _TS.fullmatch(s)
    if not m:
        raise ValueError(s)
    d = _dt.date.fromisoformat(m.group(1))
    us = int((m.group(5) or "")[:6].ljust(6, "0"))
    t = _dt.datetime(d.year, d.month, d.day, int(m.group(2)), int(m.group(3)), int(m.group(4)), us, _dt.timezone.utc)
    if m.group(7):
        hh, mm = int(m.group(8)), int(m.group(9))
        if hh > 23 or mm > 59:
            raise ValueError(s)
        off = _dt.timedelta(hours=hh, minutes=mm)
        t = t - off if m.group(7) == "+" else t + off
    return t


def _ts_text(t: _dt.datetime) -> str:
    if t.tzinfo is None:
        raise ValueError(f"{t}: a timestamp is an instant in UTC (give a datetime with tzinfo)")
    u = t.astimezone(_dt.timezone.utc)
    return f"{u.year:04d}-{u.month:02d}-{u.day:02d}T{u.hour:02d}:{u.minute:02d}:{u.second:02d}.{u.microsecond:06d}Z"


def json_default(o: Any) -> Any:
    """``json.dumps(model, default=json_default)``: a generated model (a dataclass), a page of
    them and their values as the network API's JSON writes them (decimals and timestamps as text,
    enums by their schema name, references by their key text, an ``int64`` above 2^53 as text).
    FastAPI's ``jsonable_encoder`` and Flask's JSON provider need nothing: they know these types
    already; for another framework give this function."""
    if dataclasses.is_dataclass(o) and not isinstance(o, type):
        out = {f.name: getattr(o, f.name) for f in dataclasses.fields(o)}
        for name, v in out.items():
            # A variant's case is a class of its own: its member is the discriminator's value.
            member = getattr(type(v), "MEMBER", None)
            if isinstance(member, str) and dataclasses.is_dataclass(v):
                out[name] = {name: member, **{f.name: getattr(v, f.name) for f in dataclasses.fields(v)}}
        return out
    if isinstance(o, _Next):
        return str(o)
    r = to_json(o)
    if r is o:
        raise TypeError(f"{type(o).__name__} is not JSON serializable")
    return r


def to_json(v: Any) -> Any:
    """A value as the network API's JSON writes it."""
    if isinstance(v, Decimal):
        return format(v, "f")
    if isinstance(v, _dt.datetime):
        return _ts_text(v)
    if isinstance(v, _dt.date):
        return v.isoformat()
    if isinstance(v, Ref):
        return v.text
    if isinstance(v, (bytes, bytearray)):
        return bytes(v).hex()
    if isinstance(v, bool):
        return v
    if isinstance(v, int):
        return v if abs(v) < 1 << 53 else str(v)
    if hasattr(v, "value") and hasattr(type(v), "__members__"):  # an enum member: its name in the schema
        return v.value
    return v


def key_text(v: Any) -> str:
    """A key part's text in a path (before percent-encoding)."""
    j = to_json(v)
    return j if isinstance(j, str) else json.dumps(j)


class Conv(Protocol):
    """How a field's JSON value becomes the model's value (``None``: not of the type)."""

    def __call__(self, v: Any) -> Any: ...


def c_str(v: Any) -> str | None:
    """``string(n)``, ``text`` (and a masked value)."""
    return v if isinstance(v, str) else None


def c_int(v: Any) -> int | None:
    """Every integer type."""
    if isinstance(v, bool):
        return None
    if isinstance(v, int):
        return v
    if isinstance(v, str) and re.fullmatch(r"-?\d+", v, re.ASCII):
        return int(v)
    return None


def c_float(v: Any) -> float | None:
    """Decode a JSON integer or float as ``float``; returns ``None`` for booleans or other types.

    >>> c_float(3.5)
    3.5
    >>> c_float(True) is None
    True
    """
    return float(v) if isinstance(v, (int, float)) and not isinstance(v, bool) else None


def c_bool(v: Any) -> bool | None:
    """Decode a JSON boolean; returns ``None`` for non-boolean values.

    >>> c_bool(True)
    True
    """
    return v if isinstance(v, bool) else None


def c_dec(v: Any) -> Decimal | None:
    """``decimal(p,s)``: exact, from the text the network API writes."""
    if isinstance(v, (int, float)) and not isinstance(v, bool):
        v = str(v)
    if not isinstance(v, str) or not re.fullmatch(r"[+-]?(\d+\.?\d*|\.\d+)", v, re.ASCII):
        return None
    return Decimal(v)


def c_date(v: Any) -> _dt.date | None:
    """``date``: ``YYYY-MM-DD``."""
    try:
        # Python 3.11+ `date.fromisoformat` accepts 10-character ISO week dates (`2026-W01-1`):
        # require `YYYY-MM-DD` explicitly (RFC 3339 5.6; OliviaDB/oliviadb#341).
        return (
            _dt.date.fromisoformat(v)
            if isinstance(v, str) and re.fullmatch(r"\d{4}-\d{2}-\d{2}", v, re.ASCII)
            else None
        )
    except ValueError:
        return None


def c_ts(v: Any) -> _dt.datetime | None:
    """``timestamp``: an aware datetime in UTC."""
    try:
        return _ts_parse(v) if isinstance(v, str) else None
    except (ValueError, OverflowError):  # an offset can carry year 1 or 9999 past what datetime holds
        return None


def c_bytes(v: Any) -> bytes | None:
    """``bytes(n)``: from hexadecimal."""
    try:
        return bytes.fromhex(v) if isinstance(v, str) else None
    except ValueError:
        return None


def c_ref(v: Any) -> Ref[Any] | None:
    """Decode a JSON reference string into a :class:`Ref`; returns ``None`` if ``v`` is not a string.

    >>> c_ref("Customer/C1").text
    'Customer/C1'
    """
    return Ref(v) if isinstance(v, str) else None


def c_ref_keyed(key_of: Callable[[Ref[Any]], Any]) -> Conv:
    """A reference whose ``key()`` is ``key_of(ref)``: the generated code's for a target with a
    typed key (OliviaDB/oliviadb#344)."""

    def conv(v: Any) -> Any:
        return Ref(v, key_of) if isinstance(v, str) else None

    return conv


def c_enum(cls: Callable[[str], Any]) -> Conv:
    """An ``enum.Enum`` whose values are the members' names in the schema."""

    def conv(v: Any) -> Any:
        try:
            return cls(v) if isinstance(v, str) else None
        except ValueError:
            return None

    return conv


@dataclass(frozen=True)
class Field(Generic[M, T]):
    """A field of the model ``M``, of the value type ``T``, that has an order: ``db.min(c, field)``
    and ``db.max(c, field)`` take it (``db.max(Note.all(), Note.Fields.amount)``). The generated code
    has one per field the profile shows as stored (``Note.Fields``); a masked or hidden field has
    none, and nor has a field without an order (bool, enum, bytes, reference): native-protocol.md
    4.7. An integer or decimal field is a ``SumField``, which ``sum`` also takes."""

    name: str
    conv: Conv


@dataclass(frozen=True)
class SumField(Field[M, T]):
    """An integer or decimal field: ``sum`` gives an ``int`` or an exact ``Decimal``."""


# ---- the tables of generated code ----


@dataclass(frozen=True)
class F:
    """A field of a model, under the language's name in the table that holds it."""

    #: The schema's name.
    name: str
    conv: Conv
    #: Every read shows it.
    required: bool = True
    #: A discriminator: per member, the case's class and its fields.
    cases: Mapping[str, tuple[type, Mapping[str, F]]] | None = None
    #: The schema declares it ``optional``: no value is ``None`` (``spec/schema.md`` 3).
    optional: bool = False
    #: The type's constraint as a type descriptor writes it (``string(40)``, ``decimal(18,2)``,
    #: ``int32``, ``uint8``, ``bytes(4)``): ``encode_fields`` refuses a value that breaks it, as the
    #: server would (``check_limit``). ``None``: no limit of this kind.
    limit: str | None = None


@dataclass(frozen=True)
class ModelType(Generic[M]):
    """A node type as generated code describes it."""

    #: The type path (``Customer/Account``).
    tpath: str
    #: The layout id (``sha256:...``) of the type in the schema the code was generated from.
    layout: str
    cls: type[M]
    #: The model's fields as (number, name, type text): how a node written with another layout of
    #: the type is read (``adapt``).
    numbered: tuple[tuple[int, str, str], ...]
    key: Mapping[str, F]
    twin: bool
    #: The fields a read shows (masked ones as strings).
    fields: Mapping[str, F]
    #: Child listings a tree read fills: attribute -> the child type's name and its table.
    children: Mapping[str, tuple[str, Callable[[], ModelType[Any]]]]
    #: Every field of the type as declared: what patches and new nodes are written with.
    decl: Mapping[str, F]
    #: Fields of the model a write may send back (not masked).
    writable: tuple[str, ...]
    #: The fields the profile's update grant lets change (``None``: code generated before 0.6 does
    #: not say, so only the server refuses the rest).
    granted: tuple[str, ...] | None = None
    #: The last key part is ``auto per_parent``: a new node does not give it and the insert goes to
    #: ``.../+`` (the server assigns it; the answer's path has it).
    auto_key: bool = False


def _type_name(tpath: str) -> str:
    return tpath.rsplit("/", 1)[-1]


def _node_name(v: Json) -> str:
    t = v.get("type")
    return t if isinstance(t, str) else "?"


def _read(v: Json, where: Json, f: F, required: bool) -> Any:
    x = where.get(f.name)
    if x is None:
        if required:
            raise DecodeError(
                f"{_node_name(v)}.{f.name}: the answer has no field {f.name} (a profile that does not show it: "
                "generate the code with that profile)"
            )
        return None
    out = f.conv(x)
    if out is None:
        raise DecodeError(
            f"{_node_name(v)}.{f.name}: {json.dumps(x)} is not of the field's type (a masked value: generate the code "
            "with the caller's profile)"
        )
    return out


def _read_fields(v: Json, defs: Mapping[str, F], out: dict[str, Any]) -> None:
    fields = v.get("fields") or {}
    for prop, f in defs.items():
        if f.cases is not None:
            member = _read(v, fields, f, f.required)
            if member is None:
                continue
            m = member.value if hasattr(member, "value") else member
            case = f.cases.get(m)
            if case is None:
                raise DecodeError(f"{_node_name(v)}.{f.name}: {m} is no member")
            kw: dict[str, Any] = {}
            _read_fields(v, case[1], kw)
            out[prop] = case[0](**kw)
        else:
            x = _read(v, fields, f, f.required)
            if x is not None:
                out[prop] = x


#: A writer layout's fields: (number, name, type text) each.
LayoutFields = Sequence[tuple[int, str, str]]
#: Where the fields of writer layouts come from, by layout id (None: not known).
Layouts = Callable[[str], "LayoutFields | None"]


def default_of(ty: str) -> Any:
    """The value a field has in a version written before the field existed (``spec/schema.md``
    4.5), by its type as descriptors write it, in the network API's JSON form: an empty string,
    zero, false, the first member of an enum, 1970-01-01 for a date and 1970-01-01T00:00:00Z for a
    timestamp, bytes of zeros, an empty reference."""

    def inner(p: str) -> str | None:
        return ty[len(p) : -1] if ty.startswith(p) and ty.endswith(")") else None

    if ty.startswith("string(") or ty == "text":
        return ""
    if (b := inner("bytes(")) is not None:
        return "00" * int(b.strip() or 0)
    if (d := inner("decimal(")) is not None:
        parts = d.split(",")
        scale = int(parts[1].strip()) if len(parts) > 1 else 0
        return "0" if scale == 0 else "0." + "0" * scale
    if ty.startswith(("int", "uint")):
        return 0
    fixed: dict[str, Any] = {
        "date": "1970-01-01",
        "timestamp": "1970-01-01T00:00:00.000000Z",
        "bool": False,
        "float64": 0.0,
    }
    if ty in fixed:
        return fixed[ty]
    try:
        v = json.loads(ty)
    except ValueError:
        return ""
    if isinstance(v, dict) and isinstance(v.get("enum"), list) and v["enum"]:
        return v["enum"][0].get("name", "")
    return ""


_STRING = re.compile(r"string\((\d+)( chars)?(,.*)?\)")


def _widens_to_chars(source: str, target: str) -> bool:
    """``string(n)`` or ``string(n chars)`` to ``string(m chars)`` of the same collation, m at least n: the widening
    of ``spec/schema.md`` 4.17, which reads either way (``spec/sdk-dsl.md`` 1)."""
    a, b = _STRING.fullmatch(source), _STRING.fullmatch(target)
    return bool(a and b and b[2] and a[3] == b[3] and int(b[1]) >= int(a[1]))


def compatible(written: str, model: str) -> bool:
    """Whether a value written as type ``written`` reads as type ``model`` under the same field
    number: the same type, an enum one of the two widens (every member of the narrower, name and
    stored value, is in the wider: the model's widens the written one when new code reads an older
    node, the written one widens the model's when code a version behind reads a newer node), or a
    reference (its value is the target's path either way). A node of the second kind is read only
    if it holds none of the members the model lacks (``adapt``)."""
    if written == model or _widens_to_chars(written, model) or _widens_to_chars(model, written):
        return True
    try:
        w, m = json.loads(written), json.loads(model)
    except ValueError:
        return False
    if not isinstance(w, dict) or not isinstance(m, dict):
        return False
    if isinstance(w.get("enum"), list) and isinstance(m.get("enum"), list):

        def within(x: list[Any], y: list[Any]) -> bool:
            return all(any(a.get("name") == b.get("name") and a.get("value") == b.get("value") for b in y) for a in x)

        return within(w["enum"], m["enum"]) or within(m["enum"], w["enum"])
    return "ref" in w and "ref" in m


def _enum_names(ty: str) -> list[str] | None:
    try:
        m = json.loads(ty)
    except ValueError:
        return None
    if isinstance(m, dict) and isinstance(m.get("enum"), list):
        return [str(x.get("name")) for x in m["enum"]]
    return None


def adapt(mt: ModelType[Any], v: Json, layouts: Layouts | None = None) -> Json:
    """The node as the model's layout shows it (``spec/sdk-dsl.md`` 1): as it is when written with
    that layout; else its fields read by field number from the writer layout's fields: a field the
    writer's layout lacks gets the value the server showed for it or its declared default, a field
    the model lacks is left out, a field under another name is renamed. A field whose written type
    conflicts with the model's is a ``SchemaMismatchError`` naming it and both types."""
    got = str(v.get("layout"))
    if got == mt.layout:
        return v
    written = layouts(got) if layouts is not None else None
    if written is None:
        raise SchemaMismatchError(
            f"{mt.tpath}: the node was written with layout {got}, whose fields the connection does not know "
            f"(the generated code has {mt.layout})"
        )
    # A schema may be numbered in two places (spec/sdk-dsl.md 1): a name of the model under another
    # number is read by number only when the server has had the model's layout.
    moved = next(
        ((no, name, x[0]) for no, name, _ in mt.numbered for x in written if x[1] == name and x[0] != no), None
    )
    if moved is not None and (layouts is None or layouts(mt.layout) is None):
        raise SchemaMismatchError(
            f"{mt.tpath}.{moved[1]}: field {moved[0]} in the generated code and field {moved[2]} in layout {got} "
            f"of the server, which does not have the generated code's layout {mt.layout}: the numbers were given "
            "in two places; generate the code from the schema and its lock file"
        )
    had = v.get("fields") or {}
    out: Json = {}
    for no, name, ty in mt.numbered:
        w = next((x for x in written if x[0] == no), None)
        if w is not None:
            if not compatible(w[2], ty):
                raise SchemaMismatchError(
                    f"{mt.tpath}.{name} (field {no}): the node was written with layout {got}, "
                    f"where the field is {w[2]}; the generated code has {ty}"
                )
            if w[1] in had:
                # The written enum widens the model's (the code is a version behind): a member the
                # code lacks is refused, not guessed (spec/sdk-dsl.md 1).
                names = _enum_names(ty)
                if names is not None and isinstance(had[w[1]], str) and had[w[1]] not in names:
                    raise SchemaMismatchError(
                        f"{mt.tpath}.{name} (field {no}): the node, written with layout {got}, holds the enum "
                        f"member {had[w[1]]}, which the generated code (layout {mt.layout}) does not have; "
                        "regenerate it"
                    )
                out[name] = had[w[1]]
        else:
            optional = any(d.name == name and d.optional for d in mt.decl.values())
            out[name] = had[name] if name in had else (None if optional else default_of(ty))
    return {**v, "fields": out, "layout": mt.layout}


def decode(mt: ModelType[M], node: Json, layouts: Layouts | None = None) -> M:
    """The model of a node in the network API's node form: checked to be of the type, and read by
    the layout the generated code knows (a node of another layout through ``adapt``)."""
    got = _node_name(node)
    if got != _type_name(mt.tpath):
        raise DecodeError(f"a {got} node where the generated code reads {mt.tpath}")
    try:
        v = adapt(mt, node, layouts)
    except SchemaMismatchError as e:
        # A listing that fails says which node (OliviaDB/oliviadb#85).
        path = node.get("path")
        if isinstance(path, str):
            raise SchemaMismatchError(f"node {path}: {e}") from e
        raise
    out: dict[str, Any] = {}
    key = v.get("key") or {}
    for prop, f in mt.key.items():
        if f.name not in key:
            raise DecodeError(f"{got}.{f.name}: the answer has no key part {f.name}")
        out[prop] = _read(v, key, f, True)
    if mt.twin and isinstance(key.get("~"), str):
        out["ordinal"] = key["~"]
    # The node's path as the server named it: ``X.node()`` makes the typed path from it. It is a
    # ``ServerPath``, which ``dataclasses.replace(model, balance=..)`` keeps and a path put in by hand is not.
    # ``_origin`` holds it too: ``node()`` refuses a ``path`` that is not the one this model was read with.
    declared = getattr(mt.cls, "__dataclass_fields__", {})
    if isinstance(v.get("path"), str) and "path" in declared:
        out["path"] = ServerPath(v["path"], _mint=_MINT)
        if "_origin" in declared:
            out["_origin"] = out["path"]
    _read_fields(v, mt.fields, out)
    if mt.children:
        kids = v.get("children")
        # A tree read that cut a listing (``each``, or the 1000 nodes of a tree) names it in
        # ``next``: its lists hold only what was read, so the tree is not complete (issue 266).
        # ``get_cuts`` gives the cut listings and where each goes on.
        out["is_tree"] = kids is not None and not v.get("next")
        if kids is not None:
            for prop, (t, m) in mt.children.items():
                out[prop] = [decode(m(), c, layouts) for c in kids.get(t) or []]
    return mt.cls(**out)


class ServerPath(str):
    """The path of a node as the server named it in the answer a model was read from. ``decode`` gives
    every model one; a model's ``node()`` refuses a ``path`` that is not one (a model built by a program, a
    path replaced with ``dataclasses.replace(model, path=...)``, a model made from JSON), at every
    level of the path and also for a type with no key (OliviaDB/oliviadb#557)."""

    __slots__ = ()

    def __new__(cls, text: str = "", *, _mint: object = None) -> ServerPath:
        # Only ``decode`` makes one: a program that calls ``ServerPath("...")`` itself is refused
        # (the class stays public for ``isinstance`` and annotations; #557).
        if _mint is not _MINT:
            raise RequestRefusedError(
                "ServerPath is made by reading a node: read the node (db.get, a listing) instead of naming its path"
            )
        return super().__new__(cls, text)

    def __reduce__(self) -> tuple[Any, tuple[str]]:
        # ``copy.copy`` and ``deepcopy`` of a model keep the path as read.
        return (_remint, (str(self),))


_MINT = object()


def _remint(text: str) -> ServerPath:
    return ServerPath(text, _mint=_MINT)


_UNTRACKED = object()


def require_server_path(
    path: str | None, type_name: str, origin: object = _UNTRACKED, handle: str | None = None
) -> None:
    """What a generated ``X.node()`` calls first: ``path`` is the server's, not one put in afterwards, and
    (code generated by ``oliviadb codegen`` 0.7.0 and later gives ``origin``) the one this very model was
    read with, not the path of another node. ``handle`` names the typed path to use instead."""
    if isinstance(path, ServerPath) and (origin is _UNTRACKED or origin == path):
        return
    instead = f"; or name the node by {handle}" if handle else ""
    raise RequestRefusedError(
        f"{path}: not the path of the {type_name} node this model was read as (the model was built, or its path "
        f"changed after the read); read the node again instead of building the model{instead}"
    )


_LIMIT = re.compile(r"(?:(string|bytes)\((\d+)( chars)?(?:,.*)?\)|decimal\((\d+),(\d+)\)|(u?)int(\d+))")


def check_limit(field: str, limit: str | None, value: Any) -> None:
    """Refuse a value that breaks its type's constraint before it is sent: the UTF-8 bytes of a
    ``string(n)``, the digits and fraction digits of a ``decimal(p,s)``, the range of an integer,
    the length of ``bytes(n)``. The server checks the same on every write (422 ``invalid-request``);
    this raises the same ``InvalidRequestError`` (its ``field`` is the field's name), inside a
    transaction before anything is sent."""
    if limit is None or value is None:
        return
    m = _LIMIT.fullmatch(limit)
    if m is None:
        return
    why: str | None = None
    kind, n1, chars, prec, scale, uns, bits = m.groups()
    if kind == "string" and isinstance(value, str):
        # a ``chars`` limit counts code points (``spec/schema.md`` 4.17)
        size = len(value) if chars else len(value.encode())
        if size > int(n1):
            why = f"{size} {'characters' if chars else 'bytes of UTF-8'}, at most {n1}"
    elif kind == "bytes" and isinstance(value, bytes | bytearray):
        if len(value) != int(n1):
            why = f"{len(value)} bytes, bytes({n1}) wants {n1}"
    elif prec is not None and isinstance(value, Decimal | int | str) and not isinstance(value, bool):
        text = format(value, "f") if isinstance(value, Decimal) else str(value)
        body = text.lstrip("+-")
        ip, _, fp = body.partition(".")
        if len(fp) > int(scale):
            why = f'"{text}" has more than {scale} fraction digits'
        elif len((ip + fp.ljust(int(scale), "0")).lstrip("0")) > int(prec):
            why = f'"{text}" has more than {prec} digits'
    elif bits is not None and isinstance(value, int) and not isinstance(value, bool):
        b = int(bits)
        lo, hi = (0, (1 << b) - 1) if uns else (-(1 << (b - 1)), (1 << (b - 1)) - 1)
        if not lo <= value <= hi:
            why = f"{value} is outside {lo}..={hi}"
    if why is not None:
        raise InvalidRequestError(
            422,
            {
                "type": "https://olivia-db.com/problems/invalid-request",
                "title": "invalid request",
                "status": 422,
                "detail": f"{field}: {why}",
                "field": field,
                **({"limit": int(n1)} if kind == "string" else {}),
                "retryable": False,
            },
        )


def encode_fields(
    defs: Mapping[str, F],
    o: Mapping[str, Any],
    out: Json | None = None,
    *,
    check: bool = True,
    strict: bool = False,
) -> Json:
    """Values under the language's names as the network API's ``fields`` (a variant case with its
    discriminator). A required field given as ``None`` is refused (``TypeError``), never left out
    (OliviaDB/oliviadb#350); ``strict``: a name that is no field of the type is refused too
    (``RequestRefusedError``), as a hand-built patch's misspelled key would be dropped."""
    out = {} if out is None else out
    for prop, x in o.items():
        f = defs.get(prop)
        if f is None and strict:
            raise RequestRefusedError(f"{prop!r} is not a field of this type (a misspelled name? it would be dropped)")
        if x is None and f is not None and f.optional:
            # No value: null leaves an optional field absent (insert) or clears it (update).
            out[f.name] = None
            continue
        if x is None and f is not None:
            raise TypeError(f"{f.name}: the field is required; None is not a value of it (it would be left out)")
        if x is None or f is None:
            continue
        if f.cases is not None:
            for member, (cls, cdefs) in f.cases.items():
                if type(x) is cls:
                    out[f.name] = member
                    encode_fields(cdefs, {k: getattr(x, k) for k in cdefs}, out, check=check)
                    break
            else:
                raise TypeError(f"{f.name}: {x!r} is none of its cases")
        else:
            if check:
                check_limit(f.name, f.limit, x)
            out[f.name] = to_json(x)
    return out


# ---- paths ----

_SAFE = frozenset(b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-._:")


def enc(s: str) -> str:
    """Percent-encoding of a path level or a query value (``spec/path-keys.md``)."""
    return "".join(chr(c) if c in _SAFE else f"%{c:02X}" for c in s.encode())


class Path:
    """A path of the network API, built level by level; key parts are percent-encoded and joined by
    ``,``, a twin's ordinal follows ``~`` (``spec/path-keys.md``).

    >>> str(Path.root("Customer").key("C1").child("Account").key("A1"))
    'Customer/C1/Account/A1'
    """

    __slots__ = ("text",)

    def __init__(self, text: str) -> None:
        self.text = text

    @staticmethod
    def root(aggregate: str) -> Path:
        """Start a path at the root aggregate type ``aggregate`` (percent-encoded)."""
        return Path(enc(aggregate))

    @staticmethod
    def from_text(text: str) -> Path:
        """A path as the server names it (the ``path`` of a node read, or of a write's answer)."""
        return Path(text)

    def require_type(self, type_path: str, node: bool) -> Path:
        """This path, when it names ``type_path`` (``Customer/Account``): a node of it, or with ``node``
        false a listing. Levels alternate a type name and a key. Text read from a refusal (``existing``),
        a lookup hit or a request body must not become a typed path of another type
        (OliviaDB/oliviadb#343, #356): ``RequestRefusedError``."""
        levels = self.text.split("/")
        types = type_path.split("/")
        if levels[0::2] != types or len(levels) != len(types) * 2 - (0 if node else 1):
            raise RequestRefusedError(f"{self.text}: not {'a node' if node else 'a listing'} of {type_path}")
        return self

    def key(self, *parts: Any) -> Path:
        """A node's level: its key parts (each a value of the key part's type)."""
        texts = [key_text(p) for p in parts]
        if "" in texts:
            detail = f"{self.text}: a key part is not empty"
            raise InvalidRequestError(400, {"type": "invalid-request", "detail": detail})
        return self.level(",".join(enc(t) for t in texts))

    def ordinal(self, ord: str) -> Path:
        """A twin by its ordinal, on the level just given (or alone for a type without a key)."""
        return Path(f"{self.text}~{enc(ord)}")

    def child(self, type_: str) -> Path:
        """Append a child node type segment ``type_`` (percent-encoded)."""
        return Path(f"{self.text}/{enc(type_)}")

    def level(self, encoded: str) -> Path:
        """A level given as its encoded text."""
        return Path(f"{self.text}/{encoded}")

    def __str__(self) -> str:
        return self.text

    def __eq__(self, o: object) -> bool:
        return isinstance(o, Path) and o.text == self.text

    def __hash__(self) -> int:
        return hash(self.text)


@dataclass(frozen=True)
class Twin:
    """How a path names a twin: by its ordinal (``ord``, stable).

    ``at`` (the n-th with that key now) is deprecated since 0.7.1: it names another node after a
    concurrent insert or delete."""

    ord: str | None = None
    at: int | None = None

    def __post_init__(self) -> None:
        if self.at is not None:
            warnings.warn("Twin(at=) is deprecated: name the twin by ord", DeprecationWarning, stacklevel=3)

    def suffix(self) -> str:
        """Encode this twin selector as a path suffix (``~<ord>`` or deprecated ``@<at>``).

        Raises ``ValueError`` when neither ``ord`` nor ``at`` is set.

        >>> Twin(ord="02").suffix()
        '~02'
        """
        if self.ord is not None:
            return f"~{enc(self.ord)}"
        if self.at is not None:
            return f"@{self.at}"
        raise ValueError("a twin by ord or at")


def check_path_type(path: Path, type_: ModelType[Any], node: bool) -> None:
    """Refuses a path that does not name ``type_``: its levels must alternate the type names of
    ``type_.tpath`` and a key (a node: one key level per type name; a collection: the last type
    name has none). A typed path is a promise that it addresses that type; a path read from a
    request body or any other text must not name another one (OliviaDB/oliviadb#343)."""
    types = type_.tpath.split("/")
    levels = path.text.split("/")
    names = levels[0::2]
    want = len(types) * 2 - (0 if node else 1)
    if len(levels) != want or [_unescape(n) for n in names] != types:
        raise ValueError(f"{path.text!r} is not the path of a {'node' if node else 'collection'} of {type_.tpath}")


def _ref_parts(text: str) -> tuple[str, ...]:
    """The decoded key parts of a reference text; ``ValueError`` when an escape is bad or its bytes are not
    UTF-8 (replaced, they would be another key, OliviaDB/oliviadb#572)."""
    if _BAD_ESCAPE.search(text):
        raise ValueError("a percent escape is not two hex digits")
    return tuple(urllib.parse.unquote(p, errors="strict") for level in text.split("/") for p in level.split(","))


_BAD_ESCAPE = re.compile(r"%(?![0-9A-Fa-f]{2})")


def _unescape(s: str) -> str:
    return urllib.parse.unquote(s)


class NodePath(Generic[M]):
    """A path to one node of a type. The path must name that type (``ValueError`` otherwise)."""

    def __init__(self, path: Path, type_: ModelType[M]) -> None:
        check_path_type(path, type_, True)
        self.path = path
        self.type = type_

    def __str__(self) -> str:
        return self.path.text

    def __repr__(self) -> str:
        return f"{type(self).__name__}({self.path.text!r})"


class CollPath(Generic[M, N]):
    """The nodes of one type under one parent (or an aggregate's roots); ``N`` is what an insert
    takes."""

    #: The profile's limit for a listing (``list ... limit N``): what a listing without ``limit``
    #: asks for, and the most ``limit`` may ask for. ``None``: the server's default.
    grant_limit: ClassVar[int | None] = None

    def __init__(self, path: Path, type_: ModelType[M]) -> None:
        check_path_type(path, type_, False)
        self.path = path
        self.type = type_

    def __str__(self) -> str:
        return self.path.text


Coll = CollPath


class Gettable(NodePath[M]):
    """A node path whose access profile grants ``get``."""


class Treeable(Gettable[M]):
    """A node path whose access profile grants reading its subtree (``tree=True``)."""


class Deletable(NodePath[M]):
    """A node path whose access profile grants ``delete``."""


class Updatable(NodePath[M], Generic[M, P]):
    """A node path whose access profile grants ``update`` with patch type ``P``."""


class Listable(CollPath[M, N]):
    """A collection path whose access profile grants ``list``."""


class Filterable(Listable[M, N], Generic[M, N, W]):
    """A listing the profile grants and shows at least one stored field of: ``W`` is the type of
    the ``where`` conditions of ``list`` and ``count`` (the fields the profile shows)."""


class Checkable(NodePath[M], Generic[M, W]):
    """A node on which a transaction may ``check`` field values; ``W`` is the type of the
    conditions (the fields the profile shows)."""


class Insertable(CollPath[M, N]):
    """A collection path whose access profile grants ``insert`` of ``N``."""


class Puttable(CollPath[M, N]):
    """Generated where the profile grants both ``insert`` and ``update`` of every field a new node
    sets, and the type has a unique key: ``put`` updates a node that exists and inserts one that
    does not."""


C = TypeVar("C")


class Pattern:
    """A path with ``*`` for the key of one or more levels (``Customer.any().accounts().any()``):
    the nodes a watch matches. A base of the generated pattern classes. It is **not** a node path:
    ``get``, ``update`` and ``delete`` do not take one (a type checker refuses it; at run time
    they raise ``TypeError``), and the key ``"*"`` of a typed path is never turned into a wildcard
    or the other way round (OliviaDB/oliviadb#311, #345)."""

    def __init__(self, path: Path) -> None:
        self.path = path

    def __str__(self) -> str:
        return self.path.text

    def __repr__(self) -> str:
        return f"{type(self).__name__}({self.path.text!r})"


def _concrete(p: Any) -> Path:
    """The path of a node, not of a pattern: a ``*`` level names no node."""
    path = cast(Path, p.path)
    if isinstance(p, Pattern) or any(level == "*" for level in path.text.split("/")):
        raise TypeError(f"{path.text}: a wildcard pattern names no node; only a watch takes it")
    return path


def _stable(p: Any) -> Path:
    """The path of a node a write names: like :func:`_concrete`, and not by position. A twin
    addressed ``Twin(at=n)`` (``@n`` in the path) is whatever is the n-th now, so two concurrent
    "delete the first note" delete two notes; an update or delete names the twin by its
    ``ordinal`` (``Twin(ord=...)``, stable), which a read gives (OliviaDB/oliviadb#352). A read may
    still address by position."""
    path = _concrete(p)
    if any("@" in level for level in path.text.split("/")):
        raise RequestRefusedError(
            f"{path.text}: a write cannot address a twin by position (@n): it is whichever is n-th when the write "
            "arrives, and a concurrent insert or delete makes it another one. Read the twin and give its ordinal "
            "(Twin(ord=node.ordinal))"
        )
    return path


def _watchable(paths: Any) -> None:
    """A level ``%2A`` is the key ``*`` as a literal, which no wildcard grant matches: the server
    accepts the watch and nothing arrives, so it is refused here."""
    for p in paths:
        if any(level == "%2A" for level in p.path.text.split("/")):
            raise ValueError(
                f'watch {p.path.text}: a level %2A is the key "*" as a literal, which matches nothing a wildcard '
                "would; name a wildcard with a pattern (Customer.any().accounts().any(); .any() below the root "
                "needs code generated by oliviadb codegen 0.5.4 or later)"
            )


class Watchable(Generic[C]):
    """A path whose changes the profile lets watch (a base of the generated path classes, per
    ``watch`` grant); ``C`` the union of the models its changes decode into."""

    path: Path

    def watch_types(self) -> Mapping[str, Any]:
        """The types a change may be of, by type name: a ``ModelType``, or for API 2 the read of a node."""
        raise NotImplementedError


class ReadWatch(Watchable[C]):
    """A watch of API 2 (spec ``sdk-dsl.md`` 3.8), made by the generated ``watch_...`` functions
    (``oliviadb.v2.Watching``); ``v2.Db.changes`` takes it."""

    def __init__(self, path: str, reads: Mapping[str, Callable[[Json], Any]]) -> None:
        self.path = Path.from_text(path)
        self._reads = reads

    def watch_types(self) -> Mapping[str, Any]:
        return self._reads


@dataclass(frozen=True)
class Change(Generic[C]):
    """One record of the change stream (``docs/network-api.md``, "Change stream"): the node before
    and after, each as its model."""

    #: The idempotency key: the same for the same change on every copy.
    key: str
    #: Where to resume after this record.
    position: str
    path: str
    type: str
    op: Literal["insert", "replace", "delete"]
    version: int
    before: C | None
    after: C | None
    #: The data subject was erased: no node can be shown (``before`` and ``after`` are ``None``) and
    #: ``op`` is ``"delete"``; ``path`` and ``type`` are empty from a server older than 0.5.4. A plain
    #: delete has ``erased == False``.
    erased: bool = False

    @property
    def outcome(self) -> Outcome:
        """What happened to the node, in the words of a write's result (``sdk-dsl.md`` 3.10)."""
        from .model import outcome_of

        return outcome_of(self.op)

    def node_key(self, key: builtins.type[K]) -> K:
        """The changed node's typed key, ``key`` a generated key class of API 2 (``sdk-dsl.md`` 3.10)."""
        from .v2 import node_key_of

        return node_key_of(key, self.path)


def change_of(v: Json, types: Mapping[str, Any], layouts: Layouts | None = None) -> Change[Any]:
    """A change record in the HTTP JSON form: each side decoded as a node of the record's type, key
    and layout (the layout of the version shown last). ``types`` holds a ``ModelType`` by type name,
    or the read of API 2 (a function of the node)."""
    erased = v.get("erased") is True
    mt = types.get(_node_name(v))
    if mt is None and not erased:
        raise DecodeError(f"a change of type {_node_name(v)}, which the generated code does not know")

    def side(s: str) -> Any:
        f = v.get(s)
        if not isinstance(f, dict) or mt is None:
            return None
        node = {
            "type": v.get("type"),
            "path": v.get("path"),
            "key": v.get("node_key"),
            "fields": f,
            "layout": v.get("layout"),
        }
        return decode(mt, node, layouts) if isinstance(mt, ModelType) else mt(node)

    op = v.get("op")
    if op not in ("insert", "replace", "delete"):
        raise DecodeError(f"change op {op!r}")
    return Change(
        str(v.get("key", "")),
        str(v.get("position", "")),
        str(v.get("path", "")),
        _node_name(v),
        op,
        _version(v),
        side("before"),
        side("after"),
        erased,
    )


@dataclass(frozen=True)
class Changes(Generic[C]):
    """A batch of the change stream and the position after it."""

    changes: list[Change[C]]
    position: str


#: How often a change stream that was cut off tries again without getting a record or an answer.
RESUME_ATTEMPTS = 5
#: How long a change stream over HTTP waits after a batch with no change, in seconds.
DEFAULT_POLL = 0.5


class _Resume:
    """Where a change stream is, and what follows when it is cut off (spec ``sdk-dsl.md`` 8)."""

    def __init__(self, start: str | None, renews: bool = False) -> None:
        #: The position after the last record taken (before the first, the start).
        self.position = start
        self.failures = 0
        #: The client has a token function: a stream that ends with 401 is opened again with its token.
        self.renews = renews
        self.reauthed = False  # since the last time it was opened

    def took(self, record: Json) -> None:
        p = record.get("position")
        if p:
            self.position = str(p)
        self.failures = 0

    def cut_off(self, e: OliviaDbError) -> float:
        """How long to wait before the stream is opened again from ``position``, or raises the error
        it ends with: the server's ``stream-paused``, ``busy``, ``shutting-down`` and a lost
        connection (retryable) are resumed, ``RESUME_ATTEMPTS`` times in a row; with a token function
        also the 401 a stream ends with when its token runs out (once: a refused opening is raised)."""
        if self.renews and not self.reauthed and isinstance(e, AuthenticationError) and self.position is not None:
            self.reauthed = True
            return 0.0
        if (
            isinstance(e, UnavailableError)
            and (e.retryable or isinstance(e, ConnectionClosedError))
            and self.position is not None
            and self.failures < RESUME_ATTEMPTS
        ):
            # ``stream-paused`` names the position after the last record it sent, all of which have
            # been taken: records the caller may not see are passed over.
            at = e.problem.get("position")
            if isinstance(at, str):
                self.position = at
            self.failures += 1
            return float(0.05 * 2**self.failures)
        raise _named(e, self.position) from e


def _named(e: OliviaDbError, position: str | None) -> OliviaDbError:
    """A 410 of a change stream as ``PositionExpired`` with the position (a server older than 0.7
    says only ``gone``)."""
    if not isinstance(e, GoneError):
        return e
    problem = dict(e.problem)
    problem.setdefault("reason", "position-expired")
    if position is not None:
        problem.setdefault("position", position)
    named = PositionExpired(e.status, problem)
    named.answered = e.answered
    return named


def _batch_path(names: Sequence[str], start: str, limit: int) -> str:
    q = [*(f"path={enc(n)}" for n in names), f"from={enc(start)}", f"limit={min(max(limit, 1), 1000)}"]
    return "/v1/changes?" + "&".join(q)


class _PullSource:
    """The stream over HTTP: a paged pull of ``GET /v1/changes``, the next batch read only when the
    one before has been taken. The server holds nothing for it."""

    def __init__(self, http: Any, names: Sequence[str], start: str, buffer: int) -> None:
        self._http, self._names, self._buffer = http, names, buffer
        self._pending: collections.deque[Json] = collections.deque()
        self._next = start
        self._read()
        self.start_position: str | None = self._next if start == "now" else start

    def _read(self) -> bool:
        v = self._http.request("GET", _batch_path(self._names, self._next, self._buffer))
        records, at = v.get("changes"), v.get("position")
        if not isinstance(records, list) or not isinstance(at, str):
            raise NativeProtocolError("a batch of changes without its changes and position")
        self._pending.extend(records)
        self._next = at
        return bool(records)

    def next_record(self, closed: threading.Event, poll: float) -> Json:
        while not self._pending:
            if closed.is_set():
                raise StopIteration
            if not self._read() and closed.wait(poll):
                raise StopIteration
        return self._pending.popleft()

    def close(self) -> None:
        pass


class _NativeSource:
    def __init__(self, native: Any, names: Sequence[str], start: str, buffer: int) -> None:
        self._changes = native.changes(list(names), start, buffer)
        self.start_position: str | None = self._changes.start_position

    def next_record(self, closed: threading.Event, poll: float) -> Json:
        return cast(Json, next(self._changes).to_json())

    def close(self) -> None:
        self._changes.close()


class WatchStream(Generic[C]):
    """A change stream (:meth:`Db.watch_stream`, :meth:`Db.watch_started`; ``v2.Db.changes``), the same
    over HTTP and the native protocol (spec ``sdk-dsl.md`` 8): iterate it for the changes, ``close()``
    (or leave the ``with``) ends it and frees what the server holds for it.

    The program's pace is the flow control: at most ``buffer`` records are held, a slow loop slows the
    stream and nothing is dropped. ``position`` is where to open it again (``from_``). It resumes by
    itself from there after a pause longer than the server waits, a lost connection or a busy or
    stopping server; ``PositionExpired`` says the changes after the position are gone. ``start_position``
    is the position it starts after, fixed before the call that opened it returned
    (OliviaDB/oliviadb#379), so a write made after the call is on the stream; ``None``
    (``start_confirmed`` false) against a server older than 0.6 over the native protocol."""

    def __init__(
        self,
        open_source: Callable[[str], Any],
        start: str,
        types: Mapping[str, Any],
        layouts: Any,
        poll: float = DEFAULT_POLL,
        renews: bool = False,
    ) -> None:
        self._open = open_source
        try:
            self._source: Any = open_source(start)
        except OliviaDbError as e:
            raise _named(e, start) from e
        self._types = types
        self._layouts = layouts
        self._poll = poll
        self.start_position: str | None = self._source.start_position
        self._state = _Resume(self.start_position, renews)
        self._closed = threading.Event()

    @property
    def start_confirmed(self) -> bool:
        """Whether the server acknowledged the start (``start_position`` is not ``None``)."""
        return self.start_position is not None

    @property
    def position(self) -> str | None:
        """The position after the last change taken (before the first, the start)."""
        return self._state.position

    def __iter__(self) -> Iterator[Change[C]]:
        return self

    def __next__(self) -> Change[C]:
        while not self._closed.is_set():
            try:
                if self._source is None:
                    self._source = self._open(cast(str, self._state.position))
                    self._state.reauthed = False
                record = self._source.next_record(self._closed, self._poll)
            except OliviaDbError as e:
                if self._closed.is_set():
                    break
                try:
                    wait = self._state.cut_off(e)
                except OliviaDbError:
                    self.close()
                    raise
                self._drop()
                self._closed.wait(wait)
                continue
            self._state.took(record)
            return cast("Change[C]", change_of(record, self._types, self._layouts))
        raise StopIteration

    def _drop(self) -> None:
        source, self._source = self._source, None
        if source is not None:
            source.close()

    def close(self) -> None:
        """Ends the stream; a ``next()`` waiting in another thread ends. Safe to call twice."""
        self._closed.set()
        self._drop()

    def __enter__(self) -> WatchStream[C]:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()


class _Unset:
    """The type of ``UNSET``."""

    _instance: _Unset | None = None

    def __new__(cls) -> _Unset:
        if cls._instance is None:
            cls._instance = super().__new__(cls)
        return cls._instance

    def __repr__(self) -> str:
        return "UNSET"

    def __bool__(self) -> bool:
        return False


#: "Not given": the default of every field of a generated ``Patch``. A field of a node cannot be null
#: (spec/schema.md 4.5), so ``None`` is not a value either: it is refused (``ValueError``), where it
#: used to be dropped without a word and could leave an update with nothing in it.
UNSET: Any = _Unset()


class Patch:
    """What an update changes: fields set, numbers added (the network API's relative update).
    Generated per node type and profile (``Account.Patch(status=..., add_balance=...)``).

    A field that is not given is ``UNSET`` and left out. ``None`` clears an optional field; for a
    required field it is refused (``ValueError`` naming the field: leave it out to leave it alone); a patch in which
    nothing is given is refused (``ValueError``) when it is used, never sent as an empty update."""

    def __init__(
        self,
        set: Mapping[str, Any] | None = None,
        add: Mapping[str, Any] | None = None,
        clearable: frozenset[str] = frozenset(),
    ) -> None:
        for given in (set, add):
            for k, v in (given or {}).items():
                if v is None and k not in clearable:
                    raise ValueError(
                        f"{type(self).__qualname__}: {k} is None, and a field cannot be null"
                        f" (leave {k} out to leave it as it is)"
                    )
        self.set = {k: v for k, v in (set or {}).items() if v is not UNSET}
        self.add = {k: v for k, v in (add or {}).items() if v is not UNSET}
        both = sorted(self.set.keys() & self.add.keys())
        if both:
            raise ValueError(
                f"{type(self).__qualname__}: {', '.join(both)} is both set and added in one patch;"
                " give one of them (nothing was sent)"
            )

    def __repr__(self) -> str:
        return f"{type(self).__qualname__}(set={self.set!r}, add={self.add!r})"


# ---- the connection ----


def _query(params: Mapping[str, str]) -> str:
    return ("?" + "&".join(f"{k}={enc(v)}" for k, v in params.items())) if params else ""


def _checked(r: tuple[int, Any]) -> Json:
    st, v = r
    if 200 <= st < 300:
        return cast(Json, v)
    raise OliviaDbError.of(st, v if isinstance(v, dict) else {"detail": str(v)})


class _Req(NamedTuple):
    """A request a typed method asks of its connection: the name of a ``_Conn`` method and its
    arguments. The typed methods are generators that ``yield`` these and are given the answers
    (OliviaDB/oliviadb#105): one body, run by ``Db._drive`` on a blocking connection or by
    ``Db._adrive`` on an asyncio one, so the two cannot differ in what they send."""

    op: str
    args: tuple[Any, ...]


def _req(op: str, *args: Any) -> _Req:
    return _Req(op, args)


_F = TypeVar("_F", bound=Callable[..., Any])


def _sansio(g: _F) -> _F:
    """Marks a typed ``Db`` method that is written as a generator of ``_Req`` (its ``return`` is the
    method's result); the method that is called runs it with ``Db._drive``, and ``._g`` is the
    generator function itself, for ``AsyncDb`` and for other generators (``Db._g``). The
    declared return type is the method's, not the generator's: that is what callers see."""

    @functools.wraps(g)
    def run(self: Db, *a: Any, **k: Any) -> Any:
        return self._drive(g(self, *a, **k))

    run._g = g  # type: ignore[attr-defined]
    return cast(_F, run)


def _lookup_rows(rows: Any) -> list[tuple[str, str, Json | None]]:
    out: list[tuple[str, str, Json | None]] = []
    for e in rows.entries():
        if hasattr(e, "to_json"):
            root = cast(Json, e.to_json("", True))
            record = str(root.get("path", ""))
            out.append((e.hit or record, record, root))
        else:
            out.append((e.hit_path, e.path, None))
    return out


def _search_rows(rows: Any) -> list[tuple[Json, float]]:
    return [(cast(Json, n.to_json(n.parent or "", True)), float(n.score or 0.0)) for n in rows.nodes()]


class _AConn:
    """What ``_Conn`` does over the native protocol, with the asyncio clients (``AsyncNativeClient``):
    the same requests, awaited (OliviaDB/oliviadb#105)."""

    def __init__(self, client: Any) -> None:
        self.client = client

    async def features(self) -> Any:
        """As ``_Conn.features``."""
        return await self.client.features()

    async def read(self, path: Path, params: Mapping[str, str], listing: bool) -> Json:
        return cast(Json, (await self.client.get(path.text, dict(params))).to_json(listing))

    async def batch_get(self, body: Json) -> Json:
        return _checked(await self.client.batch_get(body))

    async def outcome(self, txn_id: str) -> Json:
        return cast(Json, await self.client.outcome(txn_id))

    async def write(
        self, method: str, path: Path, body: Json, key: str | None = None, txn_id: str | None = None
    ) -> Json:
        if key is None:
            extra = {} if txn_id is None else {"txn_id": txn_id}
            return _checked(await self.client.write(method, path.text, body, **extra))
        return await self._resending(lambda: self.client.write(method, path.text, body, idempotency_key=key))

    async def txn(self, body: Json) -> Json:
        if not body.get("idempotency_key"):
            return _checked(await self.client.txn(body))
        return await self._resending(lambda: self.client.txn(body))

    async def _resending(self, once: Callable[[], Coroutine[Any, Any, tuple[int, Any]]]) -> Json:
        unknown: OutcomeUnknownError | None = None
        last_refusal: OliviaDbError | None = None
        for sent in range(KEYED_RESENDS + 1):
            try:
                return _checked(await once())
            except OutcomeUnknownError as e:
                unknown, last_refusal = e, None
            except AuthenticationError as e:
                if unknown is None:
                    raise
                last_refusal = e
                break
            except UnavailableError as e:
                if unknown is None:
                    raise
                last_refusal = e
            if sent < KEYED_RESENDS:
                await asyncio.sleep(0.1 * 2**sent)
        assert unknown is not None
        if last_refusal is not None:
            err = _outcome_unknown(f"{unknown.detail}; then {last_refusal.detail}")
            if unknown.txn_id is not None:
                err.problem["txn_id"] = unknown.txn_id
            raise err from unknown
        raise unknown

    async def json_read(self, lookup: bool, name: str, params: Mapping[str, str]) -> Json:
        return _checked(await self.client._json(0x02 if lookup else 0x01, name, dict(params), None))

    async def lookup_page(
        self, index: str, params: Mapping[str, str]
    ) -> tuple[list[tuple[str, str, Json | None]], str | None, int]:
        rows = await self.client.lookup(index, dict(params))
        return _lookup_rows(rows), rows.next, int(rows.version or 0)

    async def lookup(self, index: str, key: str) -> list[tuple[str, str, Json | None]]:
        """Every hit: the server's ``next`` cursor is followed until there is none (OliviaDB/oliviadb#306)."""
        out: list[tuple[str, str, Json | None]] = []
        params: dict[str, str] = {"key": key} if key else {}
        while True:
            hits, nxt, _ = await self.lookup_page(index, params)
            out.extend(hits)
            if not nxt:
                return out
            if params.get("after") == nxt:
                raise DecodeError(f"lookup {index}: the server gave the same next cursor twice")
            params = {**params, "after": nxt}

    async def search(self, aggregate: str, body: Json) -> list[tuple[Json, float]]:
        return _search_rows(await self.client.search(aggregate, body))


#: How often a transaction under an idempotency key is sent again after an unknown outcome.
KEYED_RESENDS = 3


class _Conn:
    def __init__(self, c: Any) -> None:
        self.http: OliviaDbClient | None = c if isinstance(c, OliviaDbClient) else None
        self.native: Any = None if self.http is not None else c

    def features(self) -> Any:
        """The server's capabilities: ``GET /v1/capabilities``, or the list of the handshake."""
        if self.http is not None:
            return self.http._request("GET", "/v1/capabilities", resend=True)[1].get("features")
        return self.native.features()

    def read(self, path: Path, params: Mapping[str, str], listing: bool) -> Json:
        if self.http is not None:
            return self.http.request("GET", f"/v1/aggregates/{path.text}{_query(params)}")
        return cast(Json, self.native.get(path.text, dict(params)).to_json(listing))

    def batch_get(self, body: Json) -> Json:
        if self.http is not None:
            # A read: sent again after a lost answer (resend), unlike other POSTs.
            return self.http._request("POST", "/v1/aggregates:batchGet", body, resend=True)[1]
        return _checked(self.native.batch_get(body))

    def vector_search(self, index: str, body: Json) -> Json:
        if self.http is not None:
            return self.http._request("POST", f"/v1/vector-search/{enc(index)}", body, resend=True)[1]
        return _checked(self.native.vector_search(index, body))

    def outcome(self, txn_id: str) -> Json:
        if self.http is not None:
            return self.http.outcome(txn_id)
        return cast(Json, self.native.outcome(txn_id))

    def write(self, method: str, path: Path, body: Json, key: str | None = None, txn_id: str | None = None) -> Json:
        """A write of one node. Under an idempotency key (header ``Idempotency-Key``, native parameter
        ``idempotency-key``) it is sent again after an unknown outcome, as a keyed transaction is."""
        route = f"/v1/aggregates/{path.text}"
        if key is None:
            if self.http is not None:
                if txn_id is None:
                    return self.http.request(method, route, body)
                return self.http._request(method, route, body, {"OliviaDB-Txn-Id": txn_id})[1]
            extra = {} if txn_id is None else {"txn_id": txn_id}
            return _checked(self.native.write(method, path.text, body, **extra))
        if self.http is None:
            return self._resending(lambda: _checked(self.native.write(method, path.text, body, idempotency_key=key)))
        headers = _key_header(key)
        return self._resending(lambda: self.http._request(method, route, body, headers)[1])  # type: ignore[union-attr]

    def txn(self, body: Json) -> Json:
        """``POST /v1/txn``. A transaction under an idempotency key whose outcome is unknown (504, or no answer
        after sending) is sent again under the key, three times at most: the server answers the stored result or
        applies it once. A later copy that could not be sent or was not done leaves the outcome of the first
        unknown (OliviaDB/oliviadb#322, #659)."""
        if not body.get("idempotency_key"):
            return self._txn_once(body)
        return self._resending(lambda: self._txn_once(body))

    def _resending(self, once: Callable[[], Json]) -> Json:
        """A request under an idempotency key, sent again while its outcome is unknown."""
        unknown: OutcomeUnknownError | None = None
        last_refusal: OliviaDbError | None = None
        for sent in range(KEYED_RESENDS + 1):
            try:
                return once()
            except OutcomeUnknownError as e:
                unknown, last_refusal = e, None
            except AuthenticationError as e:
                if unknown is None:
                    raise
                last_refusal = e
                break
            except UnavailableError as e:
                if unknown is None:
                    raise
                last_refusal = e
            if sent < KEYED_RESENDS:
                time.sleep(0.1 * 2**sent)
        assert unknown is not None
        if last_refusal is not None:
            err = _outcome_unknown(f"{unknown.detail}; then {last_refusal.detail}")
            if unknown.txn_id is not None:
                err.problem["txn_id"] = unknown.txn_id
            raise err from unknown
        raise unknown

    def _txn_once(self, body: Json) -> Json:
        if self.http is not None:
            # Under an idempotency key a request that got no answer may be sent again.
            return self.http._request("POST", "/v1/txn", body, resend=True if body.get("idempotency_key") else None)[1]
        return _checked(self.native.txn(body))

    def json_read(self, lookup: bool, name: str, params: Mapping[str, str]) -> Json:
        """A read whose answer is JSON on both transports (``count=true``)."""
        if self.http is not None:
            head = f"/v1/lookup/{enc(name)}" if lookup else f"/v1/aggregates/{name}"
            return self.http.request("GET", head + _query(params))
        return _checked(self.native._json(0x02 if lookup else 0x01, name, dict(params), None))

    def lookup_page(
        self, index: str, params: Mapping[str, str]
    ) -> tuple[list[tuple[str, str, Json | None]], str | None, int]:
        """A page of an index range: the hits, the ``next`` cursor and the version."""
        if self.http is not None:
            v = self.http.request("GET", f"/v1/lookup/{enc(index)}{_query(params)}")
            hits = [
                (
                    str(h.get("path", "")),
                    str(h.get("record", "")),
                    h["root"] if isinstance(h.get("root"), dict) else None,
                )
                for h in v.get("results") or []
            ]
            return hits, v.get("next") if isinstance(v.get("next"), str) else None, _version(v)
        rows = self.native.lookup(index, dict(params))
        return _lookup_rows(rows), rows.next, int(rows.version or 0)

    def lookup(self, index: str, key: str) -> list[tuple[str, str, Json | None]]:
        """Every hit: the server answers a page (100 hits by default) and a ``next`` cursor, which is
        followed until there is none (OliviaDB/oliviadb#306: 150 hits were 100)."""
        out: list[tuple[str, str, Json | None]] = []
        params: dict[str, str] = {"key": key} if key else {}
        while True:
            hits, nxt, _ = self.lookup_page(index, params)
            out.extend(hits)
            if not nxt:
                return out
            if params.get("after") == nxt:
                raise DecodeError(f"lookup {index}: the server gave the same next cursor twice")
            params = {**params, "after": nxt}

    def search(self, aggregate: str, body: Json) -> list[tuple[Json, float]]:
        if self.http is not None:
            v = self.http.request("POST", f"/v1/search/{enc(aggregate)}", body)
            return [(h, float(h.get("score") or 0.0)) for h in v.get("results") or []]
        return _search_rows(self.native.search(aggregate, body))


#: A point to read at: a version (what an answer's ``version`` gives) or a time (a ``datetime`` with a
#: time zone: the state a reader saw then, OliviaDB/oliviadb#325).
AsOf = int | _dt.datetime
#: ``snapshot="required"`` of a listing or a total: all pages from one state, or the server's
#: ``ForbiddenError`` (the profile does not say ``as_of allowed``); without it such a profile is read
#: over the data as they change, and ``one_state`` says so (OliviaDB/oliviadb#324).
Snapshot = Literal["required"]


def as_of_text(as_of: AsOf) -> str:
    """The ``as_of`` text of a request: a version in digits, a time as RFC 3339 in UTC (a time of day
    with no zone is refused: the server could not tell which instant it is, as for a timestamp field)."""
    if isinstance(as_of, bool):
        raise ValueError("as_of: a bool is neither a version nor a time")
    if isinstance(as_of, int):
        if as_of < 0:
            raise ValueError(f"as_of: version {as_of} is negative")
        return str(as_of)
    if isinstance(as_of, _dt.datetime):
        if as_of.tzinfo is None or as_of.utcoffset() is None:
            raise ValueError("as_of: a datetime without a time zone is refused; give one with tzinfo")
        return as_of.astimezone(_dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")
    raise ValueError(f"as_of: {type(as_of).__name__} is neither a version nor a datetime")


def _version(v: Json) -> int:
    x = v.get("version")
    if isinstance(x, (int, str)) and not isinstance(x, bool):
        return int(x)
    raise DecodeError(f"version: {x!r}")


def _write_body(fields: Json, add: Json) -> Json:
    b: Json = {}
    if fields or not add:
        b["fields"] = fields
    if add:
        b["add"] = add
    return b


def _patch_body(t: ModelType[Any], p: Patch) -> Json:
    if not p.set and not p.add:
        # A patch with nothing given changes nothing:
        # say so, instead of sending an update that looks like it did something.
        raise ValueError(f"{t.tpath}: the patch sets and adds no field (a field that is left out is left as it is)")
    return _write_body(
        encode_fields(t.decl, p.set, strict=True), encode_fields(t.decl, p.add, check=False, strict=True)
    )


Position = Literal["last", "first"] | tuple[Literal["before", "after"], "str | Twin"]


def _insert_op(c: CollPath[Any, Any], new: Any, position: Position | None) -> tuple[Path, Json]:
    o = {f.name: getattr(new, f.name) for f in dataclasses.fields(new)}
    keys = list(c.type.key)
    parts = [enc(key_text(o[k])) for k in (keys[:-1] if c.type.auto_key else keys)]
    if c.type.auto_key:
        parts.append("+")
    level = ",".join(parts) if parts else None
    rest = {k: v for k, v in o.items() if k not in c.type.key}
    body: Json = {"fields": encode_fields(c.type.decl, rest)}
    if position is not None and position != "last":
        if position == "first":
            body["position"] = "first"
        else:
            twin = position[1]
            if isinstance(twin, Twin):
                if twin.ord is None:
                    raise ValueError("a position is given by a twin's ordinal, not by its place (at)")
                twin = twin.ord
            body["position"] = {position[0]: f"{level or ''}~{twin}"}
    return (c.path if level is None else c.path.level(level)), body


@dataclass(frozen=True)
class ItemOutcome:
    """What happened to one node of ``Db.insert_many``: ``inserted``; or ``error`` (its chunk
    failed: nothing of the chunk was applied unless it is ``OutcomeUnknownError``); or not
    ``sent`` (an earlier chunk failed and the insert was ordered)."""

    inserted: bool
    sent: bool
    error: Exception | None


@dataclass(frozen=True)
class InsertedMany:
    """Result of :meth:`Db.insert_many` or :meth:`AsyncDb.insert_many`: one :class:`ItemOutcome` per
    input item, in input order.

    >>> res = InsertedMany([ItemOutcome(True, True, None), ItemOutcome(False, True, ValueError("dup"))])
    >>> (res.inserted, res.all_inserted)
    (1, False)
    """

    items: list[ItemOutcome]

    @property
    def inserted(self) -> int:
        """Number of items successfully inserted."""
        return sum(1 for i in self.items if i.inserted)

    @property
    def all_inserted(self) -> bool:
        """``True`` when every item in the batch was inserted without error."""
        return all(i.inserted for i in self.items)


@dataclass(frozen=True)
class Returning(Generic[M]):
    """The answer of one operation of a transaction, to be read from the transaction's :class:`Written`
    after the commit: ``w.get(handle)`` (``Txn.update(..., returning=True)`` gives the handle)."""

    #: The place of the operation in the transaction.
    op: int
    type: ModelType[M]
    #: The path the operation was sent to.
    path: str


def _key_of_path(mt: ModelType[Any], path: str) -> Json:
    """The key object of a node from the last level of its path (``Account/A1/Posting/7`` -> ``{"seq": "7"}``)."""
    level = path.rsplit("/", 1)[-1]
    parts = [urllib.parse.unquote(x) for x in level.split("~", 1)[0].rstrip(",").split(",")] if level else []
    names = [f.name for f in mt.key.values()]
    return dict(zip(names, parts, strict=False))


class WriteOp(str, enum.Enum):
    """What an operation of a write did, as the server answers it in ``results[].op`` (spec
    native-protocol.md 4.11). A ``str``, so ``w.op == "insert"`` still holds; an op this client does not
    know stays a plain string in ``Written.ops``."""

    INSERT = "insert"
    UPDATE = "update"
    DELETE = "delete"
    MOVE = "move"
    COPY = "copy"
    UNCHANGED = "unchanged"
    CHECK = "check"
    READ = "read"


def _write_op(x: str) -> WriteOp | str:
    try:
        return WriteOp(x)
    except ValueError:
        return x


@dataclass(frozen=True)
class Written:
    """A write's answer."""

    version: int
    #: The written node's path, when the answer names it (an insert: a twin's path carries the
    #: ordinal the server gave it); of a write of one operation (a ``put``) the path of its result;
    #: ``None`` for a transaction of several operations.
    path: str | None = None
    #: The ``values`` each operation answered (an ``update_as``' new value), by operation.
    values: tuple[Json, ...] = ()
    #: What each operation did, as the server answered: ``"insert"`` or ``"update"`` (a ``put``
    #: says which), ``"delete"``, ``"unchanged"``, ``"check"``.
    ops: tuple[WriteOp | str, ...] = ()
    #: The write committed but its answer did not fit a frame of the native protocol, so the
    #: server left the per-operation results out (``results_omitted``; spec native-protocol.md 4):
    #: ``values`` and ``ops`` are then empty. It is applied: do not send it again, read the data back.
    results_omitted: bool = False
    #: A transaction sent under an idempotency key: ``True`` when the server answered with the result it
    #: stored for that key (nothing was written again), ``False`` for the first run; ``None`` for a write
    #: without a key (OliviaDB/oliviadb#322). ``version`` of a replay is the one the request committed at.
    #: It can be ``True`` after one call of the application: the client sends a keyed request again when
    #: the first answer did not come, and the result is then that of this call's own write.
    replayed: bool | None = None
    #: The path each operation answered, by operation (``None`` for one that names none): the key a ``+``
    #: insert took inside a transaction, the ordinal of a twin (OliviaDB/oliviadb#356).
    paths: tuple[str | None, ...] = ()

    def twin_id(self) -> Twin | None:
        """The stable identity of the twin this write inserted (a node of a child without a unique
        key): give it to the path (``note(id)``) or as ``position=("before", id)``. ``None`` when the
        answer names no twin (OliviaDB/oliviadb#352)."""
        _, tilde, ordinal = (self.path or "").rsplit("/", 1)[-1].rpartition("~")
        return Twin(ord=_unescape(ordinal)) if tilde else None

    def get(self, h: Returning[M]) -> M:
        """The model an operation answered, read after the commit: the node as ``returning`` showed it
        (``Txn.update(..., returning=True)``), typed as the generated class. ``returning`` with field
        names answers those fields only: the model then cannot be built and this raises
        :class:`DecodeError` naming what is missing (OliviaDB/oliviadb#320)."""
        if self.results_omitted:
            raise OliviaDbError.of(
                504,
                {"type": "outcome-unknown", "detail": "the write is committed but the server left its results out"},
            )
        if not 0 <= h.op < len(self.values) or not self.values[h.op]:
            raise DecodeError(
                f"{h.type.tpath}: operation {h.op} answered no values (give returning=True to the update)"
            )
        path = self.paths[h.op] if h.op < len(self.paths) else None
        node: Json = {
            "type": _type_name(h.type.tpath),
            "path": path or h.path,
            "key": _key_of_path(h.type, path or h.path),
            "fields": self.values[h.op],
            # `returning` shows the node as the transaction wrote it: in the layout of the generated code.
            "layout": h.type.layout,
        }
        try:
            return decode(h.type, node)
        except Exception as e:  # committed: say so
            raise _committed_unreadable(e, self.version) from e

    @property
    def op(self) -> WriteOp | str | None:
        """What the one operation of this write did (``ops[0]``); ``None`` when it had several."""
        return self.ops[0] if len(self.ops) == 1 and self.ops[0] else None


def _written(v: Json) -> Written:
    p = v.get("path")
    rs = v.get("results")
    if not isinstance(p, str) and isinstance(rs, list) and len(rs) == 1 and isinstance(rs[0], dict):
        # A write of one operation (a ``put``): the path of its result.
        p = rs[0].get("path")
    vals = tuple((r.get("values") or {}) if isinstance(r, dict) else {} for r in rs) if isinstance(rs, list) else ()
    ops = (
        tuple(_write_op(str(r.get("op", ""))) if isinstance(r, dict) else "" for r in rs)
        if isinstance(rs, list)
        else ()
    )
    paths = (
        tuple(r.get("path") if isinstance(r, dict) and isinstance(r.get("path"), str) else None for r in rs)
        if isinstance(rs, list)
        else ()
    )
    rp = v.get("replayed")
    return Written(
        _version(v),
        p if isinstance(p, str) else None,
        vals,
        ops,
        v.get("results_omitted") is True,
        rp if isinstance(rp, bool) else None,
        paths,
    )


def _key_header(key: str) -> dict[str, str]:
    if not (key.isascii() and key.isprintable()):
        raise RequestRefusedError("idempotency_key: printable ASCII over HTTP (it is sent as a header)")
    return {"idempotency-key": key}


def _one_op(op: Json, key: str | None, txn_id: str | None = None) -> Json:
    """The body of a transaction of one operation, under an idempotency key when there is one."""
    body: Json = {"ops": [op]} if key is None else {"ops": [op], "idempotency_key": key}
    if txn_id is not None:
        body["txn_id"] = txn_id
    return body


def check_idempotency_key(key: str | None) -> str | None:
    """An idempotency key of a transaction: 1 to 255 characters (``network-api.md``, ``POST /v1/txn``);
    anything else is refused before a request is made."""
    if key is None:
        return None
    if not isinstance(key, str) or not 1 <= len(key) <= 255:
        raise ValueError("idempotency_key must be a string of 1 to 255 characters")
    return key


@dataclass(frozen=True)
class Cmp(Generic[T]):
    """A comparison of a ``check``: give one or more of ``eq``, ``ne``, ``gt``, ``ge``, ``lt``,
    ``le`` (all of them must hold).

    >>> Cmp(ge=10, lt=20)
    Cmp(eq=None, ne=None, gt=None, ge=10, lt=20, le=None)
    """

    eq: T | None = None
    ne: T | None = None
    gt: T | None = None
    ge: T | None = None
    lt: T | None = None
    le: T | None = None

    def __post_init__(self) -> None:
        if all(v is None for v in (self.eq, self.ne, self.gt, self.ge, self.lt, self.le)):
            # `Cmp()` sent `{}` and checked nothing (OliviaDB/oliviadb#338).
            raise TypeError("Cmp() has no comparison: give one of eq, ne, gt, ge, lt, le")


class Present:
    """The type of :data:`PRESENT`."""

    def __repr__(self) -> str:
        return "PRESENT"


#: In a condition on an optional field: it has a value (``None`` asks that it has none).
PRESENT = Present()


@dataclass(frozen=True)
class Operand:
    """A value of a comparison in a ``where`` or ``after`` that is computed from the node
    (``fld``, ``neg``, ``plus``, ``minus``, ``coalesce``; spec ``native-protocol.md`` 4.11)."""

    wire: Json


def _operand(v: Any) -> Any:
    """The wire form of an operand: a literal as ``to_json`` writes it, or an operand's own."""
    if isinstance(v, Operand):
        return v.wire
    if isinstance(v, Cmp):
        raise TypeError("a Cmp is a condition, not an operand")
    return to_json(v)


def fld(field: str | Field[Any, Any], of: NodePath[Any] | None = None) -> Operand:
    """The value of a field of the same node (``{"field": name}``): ``Cmp(ge=fld("limit"))``. With ``of``,
    the field of that node, read in the same transaction: ``Cmp(eq=fld("currency", of=other))``
    (spec ``native-protocol.md`` 4.11, capability ``txn.condition-of``)."""
    wire: Json = {"field": field.name if isinstance(field, Field) else str(field)}
    if of is not None:
        wire["of"] = of.path.text
    return Operand(wire)


_Cond = TypeVar("_Cond", bound="DeclaredCondition")


class DeclaredCondition(enum.Enum):
    """The base of the generated condition types (``Account.Condition``): the conditions a node type
    declares in the schema (``condition NAME``, spec ``schema.md`` 4.21). Ask for them with ``require=``;
    ``Account.Condition.of(e)`` says which one a refusal is about."""

    @classmethod
    def node_type(cls) -> str:
        """The type path of the node type that declares them."""
        raise NotImplementedError

    @classmethod
    def of(cls: type[_Cond], e: OliviaDbError) -> _Cond | None:
        """The condition of this type that ``e`` refused (412 ``condition-failed``, ``declared``); None
        for another refusal, a condition of another node type, or a name this code does not know."""
        if not e.problem.get("declared") or e.path is None or str(e.type).rsplit("/", 1)[-1] != "condition-failed":
            return None
        if "/".join(e.path.split("/")[0::2]) != cls.node_type():
            return None
        return next((c for c in cls if c.value == e.condition_name), None)


def _require(t: ModelType[Any], require: Sequence[DeclaredCondition]) -> _List[str]:
    for c in require:
        if not isinstance(c, DeclaredCondition):
            raise TypeError(f"require: a generated condition, not {type(c).__name__}")
        if c.node_type() != t.tpath:
            raise RequestRefusedError(f"require: {c} is a condition of {c.node_type()}, not of {t.tpath}")
    return [str(c.value) for c in require]


def neg(x: Any) -> Operand:
    """The negation of an integer, decimal or float64 operand."""
    return Operand({"neg": _operand(x)})


def plus(x: Any, y: Any, *more: Any) -> Operand:
    """The sum of 2 to 8 operands (integers and decimals exact; integers and floats do not mix)."""
    return Operand({"plus": [_operand(v) for v in (x, y, *more)]})


def minus(x: Any, y: Any) -> Operand:
    """``x`` minus ``y``."""
    return Operand({"minus": [_operand(x), _operand(y)]})


def coalesce(x: Any, y: Any, *more: Any) -> Operand:
    """The first of 2 to 8 operands that is not absent: how a rule gives an absent field a value
    (``balance >= -coalesce(overdraft, 0)``).

    >>> neg(coalesce(fld("overdraft"), 0)).wire
    {'neg': {'coalesce': [{'field': 'overdraft'}, 0]}}
    """
    return Operand({"coalesce": [_operand(v) for v in (x, y, *more)]})


@dataclass(frozen=True)
class Named:
    """A condition with a name, which the refusal repeats (``ConditionFailedError.condition_name``):
    ``Named("open", {"status": "open"})``; the condition is a mapping of fields to a value or a
    ``Cmp`` as in ``check``, whose values may be operands."""

    name: str
    cond: Mapping[str, Any]


MAX_CONDITIONS = 16


def _condition(t: ModelType[Any], what: str, where: Mapping[str, Any]) -> Json:
    """One condition object: each field a value or a ``Cmp`` (all must hold); ``and``, ``or`` and
    ``not`` nest conditions. A field the type does not have is refused before any request."""
    w: Json = {}
    for prop, x in where.items():
        if prop in ("and", "or"):
            w[prop] = [_condition(t, what, c) for c in x]
            continue
        if prop == "not":
            w[prop] = _condition(t, what, x)
            continue
        f = t.fields.get(prop)
        if f is None:
            raise RequestRefusedError(f"{what}: {t.tpath} has no field {prop}")
        d = t.decl.get(prop)
        if (x is None or x is PRESENT) and not (d is not None and d.optional):
            raise RequestRefusedError(
                f"{what}: {prop} is not optional, so it always has a value; give a value or a Cmp, or leave it out"
            )
        if x is None:
            w[f.name] = None
        elif x is PRESENT:
            w[f.name] = {"ne": None}
        elif isinstance(x, Cmp):
            w[f.name] = {k: _operand(v) for k, v in vars(x).items() if v is not None}
        elif isinstance(x, Operand) and isinstance(x.wire, dict):
            # A bare object would be read as a comparison map.
            w[f.name] = {"eq": x.wire}
        else:
            w[f.name] = _operand(x)
    return w


def _condition_list(t: ModelType[Any], what: str, conds: Any) -> list[Json]:
    items = [conds] if isinstance(conds, (Named, Mapping)) else list(conds)
    if not items:
        raise RequestRefusedError(f"{what}: no condition given")
    if len(items) > MAX_CONDITIONS:
        raise RequestRefusedError(f"{what}: at most {MAX_CONDITIONS} conditions, not {len(items)}")
    out: list[Json] = []
    for c in items:
        if isinstance(c, Named):
            if not c.name:
                raise RequestRefusedError(f"{what}: a condition's name is not empty")
            out.append({"name": c.name, "cond": _condition(t, what, c.cond)})
        elif isinstance(c, Mapping):
            out.append(_condition(t, what, c))
        else:
            raise TypeError(f"{what}: a condition is a Named or a mapping of fields, not {type(c).__name__}")
    return out


def _guards(
    t: ModelType[Any],
    *,
    where: Any = None,
    after: Any = None,
    if_version: Any = None,
    scope: str | None = None,
    returning: Any = None,
    require: Sequence[DeclaredCondition] | None = None,
) -> Json:
    """The members of an update or delete operation that state what must hold in the same transaction
    (``where``: the node as it is; ``after``: as the update leaves it; ``if_version``: the node has not
    changed since that version, with ``scope`` ``"aggregate"`` nor anything below it; ``returning``: ``True``
    or the names of the fields whose values after the update the answer holds). Spec ``native-protocol.md``
    4.11. Empty when none is given."""
    g: Json = {}
    if require:
        g["require"] = _require(t, require)
    if where is not None:
        g["where"] = _condition_list(t, "where", where)
    if after is not None:
        g["after"] = _condition_list(t, "after", after)
    if if_version is not None:
        g["if_version"] = to_json(if_version)
    if scope is not None:
        if scope not in ("node", "aggregate"):
            raise ValueError("scope is 'node' or 'aggregate'")
        if if_version is None:
            raise ValueError("scope needs if_version")
        g["scope"] = scope
    if returning is not None and returning is not False:
        if returning is True:
            g["returning"] = True
        else:
            names = []
            for n in returning:
                f = t.fields.get(n)
                if f is None:
                    raise RequestRefusedError(f"returning: {t.tpath} has no field {n}")
                names.append(f.name)
            g["returning"] = names
    return g


@dataclass(frozen=True)
class Bound:
    """A value an ``update_as`` bound to a name: usable as the key of a later ``insert_bound`` of
    the same transaction, and read from the answer with ``value_in``."""

    name: str
    op: int
    field: str

    def value_in(self, w: Written) -> Any:
        """The value in a transaction's answer (a number, or a decimal's text)."""
        return w.values[self.op].get(self.field) if self.op < len(w.values) else None


@dataclass(frozen=True)
class Page(Generic[T]):
    """One page of a listing; give ``next`` as ``after=Page.next_of(page)`` for the next one."""

    nodes: list[T]
    #: The next page's start (a cursor as the server gave it); None after the last.
    next: str | None
    version: int
    #: Reads the following page (set by ``Db.list``); None for a page built by hand.
    _more: Callable[[], Page[T]] | None = field(default=None, compare=False, repr=False)
    #: Whether everything this listing read up to and including this page came from one state: False
    #: once a page was read without the version of the first (OliviaDB/oliviadb#324).
    one_state: bool = field(default=True, compare=False)

    def following(self) -> Page[T] | None:
        """The page after this one: the same listing after ``next``, at this page's version, so the
        pages are one snapshot (the profile must allow ``as_of``); None after the last. A page built
        by hand cannot continue: ``ValueError``. ``db.next(page)`` is the same."""
        if self.next is None:
            return None
        if self._more is None:
            raise ValueError("this page was not read by a listing: give list(..., after=page.next)")
        return self._more()


@dataclass(frozen=True)
class Included(Generic[M, T]):
    """A page with the targets of a reference field, read at the page's version
    (``Db.list_include``)."""

    page: Page[M]
    #: The distinct targets that were read, by the reference's text.
    targets: dict[str, T]
    #: The targets whose own read failed (``ForbiddenError``, ``NotFoundError``), by the text.
    failed: dict[str, OliviaDbError]

    def get(self, ref: Ref[T]) -> T | None:
        """The target a reference names; None for an unset reference or one that failed."""
        return self.targets.get(ref.text)


@dataclass(frozen=True)
class BatchItem(Generic[T]):
    """One path of a ``get_many``: the node, or the error of that path's own read."""

    path: str
    node: T | None
    #: ``ForbiddenError``, ``NotFoundError``, ... as the single read would raise; None when read.
    error: OliviaDbError | None = None


@dataclass(frozen=True)
class Batch(Generic[T]):
    """The answer of ``Db.get_many``: one item per path asked, in that order, all read at
    ``version``."""

    items: list[BatchItem[T]]
    version: int

    def found(self) -> list[T]:
        """The nodes that were read, in order; the paths that failed are left out."""
        return [i.node for i in self.items if i.node is not None]


@dataclass(frozen=True)
class Cut:
    """A listing that a tree read cut (by ``each``, or by the 1000 nodes of a tree) and where it
    goes on."""

    #: The listing's path (``Customer/C9/Note``).
    listing: str
    #: What a plain listing gives after the same last child: give it as ``after=cut.next``. Empty:
    #: the listing was not started, read it from its start (an empty ``after`` is no ``after``).
    next: str


def cuts_of(v: Json) -> list[Cut]:
    """The cut listings of a tree read's answer (its ``next`` member)."""
    m = v.get("next")
    if not isinstance(m, dict):
        return []
    return [Cut(k, _Next(n)) for k, n in m.items() if isinstance(n, str)]


class Walk(Generic[T]):
    """The iteration of ``list_all``: an iterator of the nodes. ``one_state`` says, at any point and
    after the end, whether everything read so far came from one state (OliviaDB/oliviadb#324)."""

    def __init__(self, items: Callable[[Walk[T]], Iterator[T]]) -> None:
        self.one_state = True
        self._items = items(self)

    def __iter__(self) -> Walk[T]:
        return self

    def __next__(self) -> T:
        return next(self._items)


class _Next(str):
    """A page's ``next``, given back as it came (not encoded again)."""


#: A key bound of a listing (``after``, ``to``, ``prefix``): one key part, or a tuple or list of the
#: parts of a compound key (OliviaDB/oliviadb#362).
KeyPart = str | int | bool | Decimal | _dt.date | enum.Enum | bytes | Ref[Any]
KeyBound = KeyPart | Sequence[KeyPart] | None


def _cursor(k: Any) -> str:
    if isinstance(k, _Next):
        return str(k)
    parts = k if isinstance(k, (list, tuple)) else [k]
    return ",".join(enc(key_text(p)) for p in parts)


def _where_value(v: Any) -> Any:
    if isinstance(v, (Decimal, _dt.date, _dt.datetime)):
        # One encoding for a value wherever it is sent (``check``, writes, ``Cmp``): a timestamp
        # as ``...000000Z`` UTC (a naive datetime is refused: ValueError), a decimal in plain
        # notation (OliviaDB/oliviadb#342).
        return to_json(v)
    if isinstance(v, Ref):
        return v.text
    if v is PRESENT:
        return {"ne": None}
    if isinstance(v, Cmp):
        ops = (("eq", v.eq), ("ne", v.ne), ("gt", v.gt), ("ge", v.ge), ("lt", v.lt), ("le", v.le))
        return {k: to_json(x) for k, x in ops if x is not None}
    if hasattr(v, "name") and hasattr(v, "value"):  # an enum member
        return v.value
    raise TypeError(f"where: cannot send a {type(v).__name__}")


def where_text(where: Mapping[str, Any]) -> str:
    """The ``where`` parameter of a listing: ``{"pinned": True, "amount": {"lt": Decimal("0")}}``
    (``eq``, ``ne``, ``gt``, ``ge``, ``lt``, ``le``; every condition must hold)."""
    return json.dumps(dict(where), default=_where_value, separators=(",", ":"))


Order = Literal["asc", "desc"]
"""``order`` of a listing: key order (the default) or reverse key order; any other text is a type error."""


def _order_text(order: Order | None) -> str | None:
    """``order`` of a listing: ``asc`` (key order, the default) or ``desc`` (reverse key order); anything
    else is refused before a request."""
    if order is not None and order not in ("asc", "desc"):
        raise ValueError(f"order is 'asc' or 'desc', not {order!r}")
    return order


def _list_params(
    after: KeyBound,
    to: KeyBound,
    prefix: KeyBound,
    limit: int | None,
    as_of: AsOf | None,
    where: Mapping[str, Any] | None = None,
    order: Order | None = None,
    from_: Any = None,
) -> dict[str, str]:
    p: dict[str, str] = {}
    if order is not None:
        p["order"] = _order_text(order) or ""
    if from_ is not None:
        p["from"] = _cursor(from_)
    if where is not None:
        p["where"] = where_text(where)
    # The empty `next` of a listing a cut tree never started is no `after`.
    if after is not None and not (isinstance(after, _Next) and after == ""):
        p["after"] = _cursor(after)
    if to is not None:
        p["to"] = _cursor(to)
    if prefix is not None:
        p["prefix"] = _cursor(prefix)
    if limit is not None:
        p["limit"] = str(limit)
    if as_of is not None:
        p["as_of"] = as_of_text(as_of)
    return p


def _page(v: Json, f: Callable[[Json], T]) -> Page[T]:
    nxt = v.get("next")
    return Page([f(n) for n in v.get("nodes") or []], _Next(nxt) if isinstance(nxt, str) else None, _version(v))


def _range_params(
    k: Any, from_: Any, to: KeyBound, prefix: str | None, after: KeyBound, limit: int | None
) -> dict[str, str]:
    q: dict[str, str] = {}
    if k.key:
        q["key"] = k.key
    if from_ is not None:
        q["from"] = _cursor(from_)
    if to is not None:
        q["to"] = _cursor(to)
    if prefix is not None:
        q["prefix"] = prefix
    if after is not None:
        q["after"] = str(after)
    if limit is not None:
        q["limit"] = str(limit)
    return q


class Unique(Generic[R]):
    """A lookup through a ``unique`` index: the node found (with its path), or None."""

    def __init__(self, index: str, parts: list[Any], root: ModelType[R]) -> None:
        self.index = index
        self.key = ",".join(enc(key_text(p)) for p in parts)
        self.root = root


class Many(Generic[R]):
    """A lookup through an index that is not unique: every node found."""

    def __init__(self, index: str, parts: list[Any], root: ModelType[R]) -> None:
        self.index = index
        self.key = ",".join(enc(key_text(p)) for p in parts)
        self.root = root


@dataclass(frozen=True)
class Group:
    """One group of ``Db.group_by``: the values of the grouped fields, the number of nodes and, when
    asked, the exact sum of a field over them."""

    key: Mapping[str, Any]
    count: int
    sum: Any = None


def year(f: Field[Any, Any]) -> str:
    """The key ``year(field)`` of ``Db.group_by``: the field's value cut to the first day of its year, as a date.

    >>> f = Field("posted", c_ts)
    >>> (year(f), month(f), day(f))
    ('year(posted)', 'month(posted)', 'day(posted)')
    """
    return f"year({f.name})"


def month(f: Field[Any, Any]) -> str:
    """The key ``month(field)`` of ``Db.group_by``."""
    return f"month({f.name})"


def day(f: Field[Any, Any]) -> str:
    """The key ``day(field)`` of ``Db.group_by``."""
    return f"day({f.name})"


def _group_fields(fields: Any) -> tuple[list[str], list[Any]]:
    items = [fields] if isinstance(fields, (str, Field)) else list(fields)
    if not 1 <= len(items) <= 4:
        raise ValueError(f"group_by takes one to four fields, not {len(items)}")
    names = [f if isinstance(f, str) else f.name for f in items]
    if len(set(names)) != len(names):
        raise ValueError("group_by names a field twice")
    return names, [None if isinstance(f, str) else f.conv for f in items]


def _group_key_part(v: Any) -> Any:
    return json.dumps(v, sort_keys=True)


@dataclass(frozen=True)
class LookupHit(Generic[R]):
    """One node found through an index."""

    #: The indexed node's path.
    path: str
    #: Its record's path (the root's).
    record: str
    #: The record's root, when the caller's profile shows it.
    root: R | None


class Searchable(Generic[H]):
    """An aggregate that may be searched; ``H`` the union of its hits' models."""

    def __init__(self, aggregate: str, hits: Mapping[str, ModelType[Any]]) -> None:
        self.aggregate = aggregate
        self.hits = hits


@dataclass(frozen=True)
class Scored(Generic[H]):
    """A ranked search result."""

    hit: H
    path: str
    score: float


@dataclass(frozen=True)
class Node:
    """A node of any type (``get_untyped``, ``list_untyped``)."""

    type: str
    path: str
    key: Json
    fields: Json
    layout: str
    #: Children by type, in a tree read.
    children: dict[str, list[Node]] | None = None

    @staticmethod
    def from_json(v: Json) -> Node:
        """Build an untyped :class:`Node` from a decoded JSON node object returned by the server.

        >>> data = {"type": "Shelf", "path": "Shelf/S1", "key": {"id": "S1"}, "fields": {"label": "A"}, "layout": "L1"}
        >>> n = Node.from_json(data)
        >>> (n.type, n.path, n.fields["label"])
        ('Shelf', 'Shelf/S1', 'A')
        """
        kids = v.get("children")
        return Node(
            str(v.get("type", "")),
            str(v.get("path", "")),
            dict(v.get("key") or {}),
            dict(v.get("fields") or {}),
            str(v.get("layout", "")),
            {t: [Node.from_json(c) for c in a] for t, a in kids.items()} if isinstance(kids, dict) else None,
        )


#: How often ``Db.txn`` runs its function again after a 412.
TXN_RETRIES = 3


def _rerun_pause(k: int) -> float:
    """Seconds to wait before the ``k``-th further run of a transaction function refused with a 412:
    1 ms to min(20 * 2^(k-1), 200) ms, drawn evenly (spec ``sdk-dsl.md`` 3, OliviaDB/oliviadb#351)."""
    return random.randint(1, min(10 << min(k, 5), 200)) / 1000


class Db:
    """A typed database over HTTP (``OliviaDbClient``) or the native protocol (``NativeClient``).

    .. deprecated:: 0.7.1
        API 1 is deprecated (keeps working through 0.7); use your classes as the model
        (``oliviadb.model.EntityDb``) or generate with ``oliviadb codegen --api 2``
        (``oliviadb.v2.Db``).

    Thread-safe: create one per process over a shared client and use it from every thread. The
    ``Txn`` that ``txn``'s function receives collects one transaction on the calling thread and is
    sent when the function returns: use it only inside that function. Its lifecycle is its
    client's."""

    @classmethod
    def _internal(cls, client: OliviaDbClient | NativeClient | ReconnectingNativeClient | SyncBridge) -> Db:
        """Internal constructor used by ``AsyncDb`` and ``v2.Db`` without emitting an API 1 warning."""
        if client is None or isinstance(client, (str, bytes)):
            raise TypeError(
                f"Db takes a client, not {type(client).__name__}: Db(OliviaDbClient(url, api_key=key)) "
                "or Db(NativeClient...)"
            )
        inst = cls.__new__(cls)
        inst._conn = _Conn(client)
        inst._layouts = {}
        return inst

    def __init__(self, client: OliviaDbClient | NativeClient | ReconnectingNativeClient | SyncBridge) -> None:
        if client is None or isinstance(client, (str, bytes)):
            # ``Db("https://host:8443")`` failed later with an AttributeError at the first request
            # (OliviaDB/oliviadb#362).
            raise TypeError(
                f"Db takes a client, not {type(client).__name__}: Db(OliviaDbClient(url, api_key=key)) "
                "or Db(NativeClient...)"
            )
        warnings.warn(
            "oliviadb.dsl.Db (API 1) is deprecated (keeps working through 0.7): use your classes as "
            "the model (oliviadb.model.EntityDb) or oliviadb codegen --api 2 (oliviadb.v2.Db)",
            DeprecationWarning,
            stacklevel=2,
        )
        self._conn = _Conn(client)
        # Writer layouts read over HTTP (``GET /v1/layouts/{id}``), by id (None: not known).
        self._layouts: dict[str, LayoutFields | None] = {}

    def _drive(self, g: Generator[_Req, Any, Any]) -> Any:
        """Runs a typed method's generator on this database's (blocking) connection."""
        try:
            req = next(g)
            while True:
                try:
                    res = getattr(self._conn, req.op)(*req.args)
                except BaseException as e:
                    req = g.throw(e)
                else:
                    req = g.send(res)
        except StopIteration as done:
            return done.value

    async def _adrive(self, g: Generator[_Req, Any, Any], conn: _AConn) -> Any:
        """Runs a typed method's generator on an asyncio connection: every request is awaited, no
        thread is used, and a cancelled task cancels its request on the server."""
        try:
            req = next(g)
            while True:
                try:
                    res = await getattr(conn, req.op)(*req.args)
                except Exception as e:
                    req = g.throw(e)
                else:
                    req = g.send(res)
        except StopIteration as done:
            return done.value
        finally:
            g.close()

    def _g(self, name: str, *a: Any, **k: Any) -> Generator[_Req, Any, Any]:
        """The generator of the typed method ``name`` (to ``yield from`` in another)."""
        return cast("Generator[_Req, Any, Any]", getattr(type(self), name)._g(self, *a, **k))

    def _layout_fields(self, layout: str) -> LayoutFields | None:
        """A writer layout's fields: the connection's descriptors over the native protocol,
        ``GET /v1/layouts/{id}`` over HTTP (once per layout)."""
        if self._conn.http is None:
            known = self._conn.native.layout_fields(layout)
            return cast("LayoutFields | None", known if known is not None else self._asked_layout(layout))
        if layout not in self._layouts:
            try:
                v = self._conn.http.request("GET", f"/v1/layouts/{enc(layout)}")
                self._layouts[layout] = tuple(
                    (int(f["number"]), str(f["name"]), str(f["type"])) for f in v.get("fields") or []
                )
            except OliviaDbError as e:
                if e.status != 404:
                    raise
                self._layouts[layout] = None
        return self._layouts[layout]

    def _asked_layout(self, layout: str) -> LayoutFields | None:
        """A layout no descriptor has described, asked for over the native protocol
        (``LAYOUT_GET``); None when the server does not have it or the connection cannot wait."""
        if layout not in self._layouts:
            ask = getattr(self._conn.native, "layout_get", None)
            if ask is None:
                return None
            answer = ask(layout)
            if inspect.isawaitable(answer):
                cast("Coroutine[Any, Any, Any]", answer).close()
                return None
            status, v = answer
            if status not in (200, 404):
                raise OliviaDbError.of(status, v)
            fields = v.get("fields") or [] if status == 200 else None
            self._layouts[layout] = (
                None if fields is None else tuple((int(f["number"]), str(f["name"]), str(f["type"])) for f in fields)
            )
        return self._layouts[layout]

    @overload
    def get(self, p: Treeable[M], *, tree: Literal[True], each: int | None = None, as_of: AsOf | None = None) -> M: ...
    @overload
    def get(self, p: Gettable[M], *, tree: Literal[False] = False, as_of: AsOf | None = None) -> M: ...
    @_sansio
    def get(self, p: Gettable[M], *, tree: bool = False, each: int | None = None, as_of: AsOf | None = None) -> M:  # type: ignore[misc]
        """Read a node (``tree``: with its subtree, ``as_of``: at a version)."""
        _concrete(p)
        return cast(M, (yield from self._g("_read_one", p, tree, each, as_of))[0])

    @overload
    def get_versioned(
        self, p: Treeable[M], *, tree: Literal[True], each: int | None = None, as_of: AsOf | None = None
    ) -> tuple[M, int]: ...
    @overload
    def get_versioned(
        self, p: Gettable[M], *, tree: Literal[False] = False, as_of: AsOf | None = None
    ) -> tuple[M, int]: ...
    @_sansio
    def get_versioned(  # type: ignore[misc]
        self, p: Gettable[M], *, tree: bool = False, each: int | None = None, as_of: AsOf | None = None
    ) -> tuple[M, int]:
        """The model and the version it was read at."""
        return cast("tuple[M, int]", (yield from self._g("_read_one", p, tree, each, as_of)))

    @_sansio
    def get_many(  # type: ignore[misc]
        self, paths: Iterable[Gettable[M]], *, tree: bool = False, each: int | None = None, as_of: AsOf | None = None
    ) -> Batch[M]:
        """Several nodes in one request and one snapshot (``POST /v1/aggregates:batchGet``):
        one item per path in the order given, so a node the profile does not grant or that is not
        there fails alone (``item.error``, ``item.node`` is None). At most 100 paths (10 with
        ``tree``). Every path must be of one model type."""
        ps = list(paths)
        if not ps:
            return Batch([], 0)
        body: Json = {"paths": [p.path.text for p in ps]}
        if tree:
            body["tree"] = True
        if each is not None:
            body["each"] = each
        if as_of is not None:
            body["as_of"] = as_of_text(as_of)
        v = yield _req("batch_get", body)
        results = v.get("results")
        if not isinstance(results, list) or len(results) != len(ps):
            raise NativeProtocolError(f"batchGet: {results!r} for {len(ps)} paths")
        items: list[BatchItem[M]] = []
        for p, r in zip(ps, results, strict=True):
            if r.get("status") == 200:
                items.append(BatchItem(str(r.get("path", "")), decode(p.type, r["node"], self._layout_fields)))
            else:
                prob = r.get("error")
                items.append(
                    BatchItem(
                        str(r.get("path", "")),
                        None,
                        OliviaDbError.of(int(r.get("status") or 0), prob if isinstance(prob, dict) else {}),
                    )
                )
        return Batch(items, _version(v))

    @_sansio
    def get_cuts(  # type: ignore[misc]
        self, p: Treeable[M], *, each: int | None = None, as_of: AsOf | None = None
    ) -> tuple[M, int, list[Cut]]:
        """A tree read with the listings it cut: ``each`` cuts a listing with more than ``each``
        children, and a tree is cut at 1000 nodes. Continue a cut listing with
        ``list(path, after=cut.next, as_of=version)``."""
        q: dict[str, str] = {"tree": "true"}
        if each is not None:
            q["each"] = str(each)
        if as_of is not None:
            q["as_of"] = as_of_text(as_of)
        v = yield _req("read", p.path, q, False)
        return decode(p.type, v, self._layout_fields), _version(v), cuts_of(v)

    @_sansio
    def _read_one(self, p: NodePath[M], tree: bool, each: int | None, as_of: AsOf | None) -> tuple[M, int]:  # type: ignore[misc]
        q: dict[str, str] = {}
        if tree:
            q["tree"] = "true"
        if each is not None:
            q["each"] = str(each)
        if as_of is not None:
            q["as_of"] = as_of_text(as_of)
        v = yield _req("read", p.path, q, False)
        return decode(p.type, v, self._layout_fields), _version(v)

    @overload
    def list(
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
    def list(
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
    @_sansio
    def list(  # type: ignore[misc]
        self,
        c: Listable[M, Any],
        *,
        after: KeyBound = None,
        to: KeyBound = None,
        prefix: KeyBound = None,
        limit: int | None = None,
        as_of: AsOf | None = None,
        where: Any = None,
        order: Order | None = None,
        from_: Any = None,
        snapshot: Snapshot | None = None,
    ) -> Page[M]:
        """A page of a listing; ``after``/``to``/``prefix``: a key's first parts (a value or a
        list) or a page's ``next``. ``where``: conditions on fields the profile shows
        (``{"pinned": True}``, ``{"amount": {"ge": Decimal("1")}}``); ``limit`` is then the most
        **matches** of a page, which may hold fewer, even none, and still have a ``next``
        (``native-protocol.md`` 4.6), so a loop of your own stops on ``page.next is None``, never
        on an empty ``page.nodes`` (``list_all`` and ``list_pages`` do that for you).
        ``count``/``sum``/``min``/``max`` read the whole listing;
        their ``limit`` is only the size of the pages they read. ``Page.following()`` reads the next
        page at this page's version when the profile allows ``as_of``, and without it (the data as
        they change) when it does not (OliviaDB/oliviadb#252).

        ``order="desc"`` lists in reverse key order, so the newest of a listing keyed by a counter or a
        time comes first (``db.list(Posting.of(account), order="desc", limit=20)``); ``after`` and
        ``next`` continue in that direction. ``from_`` starts the listing at these first key parts
        (inclusive): the lower end of a descending listing. A server lists ``list.desc`` and
        ``list.from`` in ``GET /v1/capabilities``; an older one refuses the parameter
        (OliviaDB/oliviadb#324)."""
        _order_text(order)
        return (
            yield from self._list_walk(c, after, to, prefix, limit, as_of, where, False, True, order, from_, snapshot)
        )

    def _list_walk(
        self,
        c: Any,
        after: KeyBound,
        to: KeyBound,
        prefix: KeyBound,
        limit: Any,
        as_of: Any,
        where: Any,
        soft: bool,
        pin: bool,
        order: Order | None = None,
        from_: Any = None,
        snapshot: Snapshot | None = None,
        continued: bool = False,
    ) -> Any:
        """``list``. ``soft``: the ``as_of`` was pinned by an earlier page, not given by the caller,
        so a profile that does not allow it (403) is read again without it; ``pin``: the next pages
        are read at this page's version (False once a profile has refused)."""
        grant = c.grant_limit
        if grant is not None:
            if limit is None:
                limit = grant
            elif limit > grant:
                raise RequestRefusedError(
                    f"limit {limit} is above the profile's limit {grant} for this listing; nothing was sent"
                )
        try:
            v = yield _req("read", c.path, _list_params(after, to, prefix, limit, as_of, where, order, from_), True)
        except OliviaDbError as e:
            if snapshot == "required" or not (soft and as_of is not None and e.refuses_as_of):
                raise
            as_of, pin = None, False
            v = yield _req("read", c.path, _list_params(after, to, prefix, limit, None, where, order, from_), True)
        page = _page(v, lambda n: decode(c.type, n, self._layout_fields))
        if continued and as_of is None:
            page = replace(page, one_state=False)
        if page.next is not None:
            again = (as_of, soft, pin) if as_of is not None else (page.version if pin else None, True, pin)
            page = replace(
                page,
                _more=lambda: self._drive(
                    self._list_walk(
                        c,
                        page.next,
                        to,
                        prefix,
                        limit,
                        again[0],
                        where,
                        again[1],
                        again[2],
                        order,
                        from_,
                        snapshot,
                        True,
                    )
                ),
            )
        return page

    def next(self, page: Page[M]) -> Page[M] | None:
        """The page after ``page`` (``Page.following``): the same listing after its ``next``, read at
        the page's version; None after the last page (OliviaDB/oliviadb#104)."""
        return page.following()

    @overload
    def count(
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
    def count(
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
    @_sansio
    def count(  # type: ignore[misc]
        self,
        c: Listable[M, Any],
        *,
        where: Any = None,
        limit: int | None = None,
        as_of: AsOf | None = None,
        after: KeyBound = None,
        to: KeyBound = None,
        prefix: KeyBound = None,
        snapshot: Snapshot | None = None,
    ) -> int:
        """How many nodes of a listing the profile shows (matching ``where``): the counts of
        the pages of ``limit`` nodes examined, read at one version. ``to`` and ``prefix`` bound the
        listing as in ``list`` (OliviaDB/oliviadb#114)."""
        grant = c.grant_limit
        total = 0
        pin = as_of is None  # the version of the first answer, unless the profile does not allow as_of
        while True:
            q = _list_params(after, to, prefix, limit if limit is not None else grant, as_of, where)
            q["count"] = "true"
            try:
                v = yield _req("json_read", False, c.path.text, q)
            except OliviaDbError as e:
                if snapshot == "required" or not (pin and as_of is not None and e.refuses_as_of):
                    raise
                as_of, pin = None, False
                continue
            total += int(v["count"])
            if as_of is None and pin:
                as_of = _version(v)
            nxt = v.get("next")
            if not isinstance(nxt, str):
                return total
            if after is not None and str(after) == nxt:
                raise DecodeError("the count's next did not advance: stopped instead of reading the same page again")
            after = _Next(nxt)

    @_sansio
    def sum(  # type: ignore[misc]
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
        """The exact sum of an integer (``int``) or decimal (``Decimal``) field over a listing,
        ``None`` for no value (an empty range, nothing matching): the sum of the pages' sums, each
        ``limit`` nodes examined, read at one version (``native-protocol.md`` 4.7). A total that
        does not fit is an error (422 ``aggregate overflow``), never a wrapped number."""
        total: Any = None
        bad: list[Any] = []  # the first wrong-typed value: raised after the last page, as a read failure would win

        def fold(v: Any) -> None:
            nonlocal total
            x = c_int(v) if field.conv is c_int else c_dec(v)
            if x is None:
                if not bad:
                    bad.append(v)
            elif total is None:
                total = x
            else:
                with decimal.localcontext() as ctx:  # exact: the server's totals have up to 38 digits
                    ctx.prec = 100
                    total = total + x

        yield from self._aggregate("sum", c, field, where, limit, as_of, after, fold, to, prefix, snapshot)
        if bad:
            raise DecodeError(f"sum of {field.name}: {bad[0]!r} is of the wrong type")
        return total

    @_sansio
    def group_by(  # type: ignore[misc]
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
        """The counts (and, with ``sum``, the exact sums) of a listing per distinct value of one to four
        fields, in one read instead of a ``count`` and a ``sum`` per value (OliviaDB/oliviadb#324)::

            for g in db.group_by(Posting.of(account), "kind", sum=Posting.Fields.amount,
                                 where={"posted": {"ge": start, "lt": end}}):
                print(g.key["kind"], g.count, g.sum)

        (An enum field such as ``kind`` is not in ``Fields``: name it as a string, as above.)

        The listing is read in pages of ``limit`` nodes examined, at one version, and the groups of the
        pages are merged, so a group is never cut at a page. The groups come in the order of the
        values; ``Group.key`` maps each field name to its value (a ``Field`` decodes it as the model
        does, a name gives the JSON value); ``Group.sum`` is None without ``sum`` or when no node of
        the group has a value (``native-protocol.md`` 4.7)."""
        names, convs = _group_fields(fields)
        merged: dict[tuple[Any, ...], list[Any]] = {}
        order_seen: list[tuple[Any, ...]] = []

        def fold(groups: list[Any]) -> None:
            for g in groups:
                key = tuple(_group_key_part(g["key"].get(n)) for n in names)
                n_ = int(g["count"])
                a = g.get("aggregate")
                x = None
                if sum is not None and isinstance(a, dict) and a.get("value") is not None:
                    x = c_int(a["value"]) if sum.conv is c_int else c_dec(a["value"])
                    if x is None:
                        raise DecodeError(f"sum of {sum.name}: {a['value']!r} is of the wrong type")
                cur = merged.get(key)
                if cur is None:
                    merged[key] = [n_, x, g["key"]]
                    order_seen.append(key)
                else:
                    cur[0] += n_
                    if x is not None:
                        with decimal.localcontext() as ctx:
                            ctx.prec = 100
                            cur[1] = x if cur[1] is None else cur[1] + x

        grant = c.grant_limit
        pin = as_of is None
        while True:
            q = _list_params(after, to, prefix, limit if limit is not None else grant, as_of, where)
            q["group_by"] = ",".join(names)
            q["count"] = "true"
            if sum is not None:
                q["aggregate"] = f"sum:{sum.name}"
            try:
                v = yield _req("json_read", False, c.path.text, q)
            except OliviaDbError as e:
                if snapshot == "required" or not (pin and as_of is not None and e.refuses_as_of):
                    raise
                as_of, pin = None, False
                continue
            groups = v.get("groups")
            if not isinstance(groups, list):
                raise DecodeError("group_by: no groups in the answer (the server lacks group_by?)")
            fold(groups)
            if as_of is None and pin:
                as_of = _version(v)
            nxt = v.get("next")
            if not isinstance(nxt, str):
                break
            if after is not None and str(after) == nxt:
                raise DecodeError("the count's next did not advance: stopped instead of reading the same page again")
            after = _Next(nxt)
        out: list[Group] = []
        for key in order_seen:
            n_, x, raw = merged[key]
            out.append(
                Group({n: cv(raw.get(n)) if cv else raw.get(n) for n, cv in zip(names, convs, strict=True)}, n_, x)
            )
        return out

    @_sansio
    def min(  # type: ignore[misc]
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
        """The least value of a field over a listing, ``None`` for no value (see ``sum``)."""
        return (yield from self._extreme("min", c, field, where, limit, as_of, after, to, prefix, snapshot))

    @_sansio
    def max(  # type: ignore[misc]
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
        """The greatest value of a field over a listing, ``None`` for no value (see ``sum``)."""
        return (yield from self._extreme("max", c, field, where, limit, as_of, after, to, prefix, snapshot))

    def _extreme(
        self,
        op: str,
        c: Any,
        field: Field[Any, Any],
        where: Any,
        limit: Any,
        as_of: Any,
        after: KeyBound,
        to: KeyBound,
        prefix: KeyBound,
        snapshot: Snapshot | None = None,
    ) -> Any:
        best: Any = None
        bad: list[Any] = []  # the first wrong-typed value: raised after the last page

        def fold(v: Any) -> None:
            nonlocal best
            x = field.conv(v)
            if x is None:
                if not bad:
                    bad.append(v)
            elif best is None or (x < best if op == "min" else x > best):
                best = x

        yield from self._aggregate(op, c, field, where, limit, as_of, after, fold, to, prefix, snapshot)
        if bad:
            raise DecodeError(f"{op} of {field.name}: {bad[0]!r} is of the wrong type")
        return best

    def _aggregate(
        self,
        op: str,
        c: Any,
        field: Field[Any, Any],
        where: Any,
        limit: Any,
        as_of: Any,
        after: KeyBound,
        fold: Any,
        to: KeyBound = None,
        prefix: KeyBound = None,
        snapshot: Snapshot | None = None,
    ) -> Any:
        """Calls ``fold`` with the non-null ``value`` of each page's aggregate as the page arrives
        (one accumulator, no per-page buffer), the pages read at one version."""
        grant = c.grant_limit
        pin = as_of is None  # the version of the first answer, unless the profile does not allow as_of
        while True:
            q = _list_params(after, to, prefix, limit if limit is not None else grant, as_of, where)
            q["aggregate"] = f"{op}:{field.name}"
            q["count"] = "true"  # the answer of a native read is JSON, not rows, with count or aggregate
            try:
                v = yield _req("json_read", False, c.path.text, q)
            except OliviaDbError as e:
                if snapshot == "required" or not (pin and as_of is not None and e.refuses_as_of):
                    raise
                as_of, pin = None, False
                continue
            a = v.get("aggregate")
            if not isinstance(a, dict):
                raise DecodeError(f"{op} of {field.name}: no aggregate in the answer")
            if a.get("value") is not None:
                fold(a["value"])
            if as_of is None and pin:
                as_of = _version(v)
            nxt = v.get("next")
            if not isinstance(nxt, str):
                return
            if after is not None and str(after) == nxt:
                raise DecodeError(
                    "the aggregate's next did not advance: stopped instead of reading the same page again"
                )
            after = _Next(nxt)

    def list_pages(
        self,
        c: Listable[M, Any],
        *,
        after: KeyBound = None,
        to: KeyBound = None,
        prefix: KeyBound = None,
        limit: int | None = None,
        as_of: AsOf | None = None,
        where: Mapping[str, Any] | None = None,
        resume: str | None = None,
        snapshot: bool | Snapshot = True,
        order: Order | None = None,
        from_: Any = None,
    ) -> Iterator[Page[M]]:
        """The pages of a listing one after another, as one snapshot when the profile allows ``as_of``
        (see ``list_all``). With
        ``where`` each page examines ``limit`` nodes and holds the matches among them.

        A backfill that must survive a crash (OliviaDB/oliviadb#118) walks ``snapshot=False``:
        no ``as_of`` is pinned (the profile need not allow it) and a cursor is a key position, so
        nodes written meanwhile that sort after it are read and the ones the loop itself updates are
        not read again. Each page's ``next`` is the checkpoint: when the page's nodes have been
        processed, store ``str(page.next)``; after a crash start again with ``resume=stored`` and
        the walk goes on after the last processed page. A crash between processing a page and
        storing its ``next`` repeats that page: make the work of a page idempotent::

            for page in db.list_pages(Account.all(), limit=100, snapshot=False, resume=load_checkpoint()):
                for account in page.nodes:
                    backfill(account)
                if page.next is not None:
                    store_checkpoint(str(page.next))
        """
        required: Snapshot | None = "required" if snapshot == "required" else None
        if resume:
            after = _Next(resume)
        seen: str | None = str(after) if isinstance(after, _Next) else None
        page = self.list(
            c,
            after=after,
            to=to,
            prefix=prefix,
            limit=limit,
            as_of=as_of,
            where=cast(Any, where),
            order=order,
            from_=from_,
            snapshot=required,
        )
        while True:
            yield page
            if page.next is None:
                return
            if str(page.next) == seen:
                raise DecodeError("the listing's next did not advance: stopped instead of reading the same page again")
            seen = str(page.next)
            if snapshot:
                # At this page's version when the profile allows ``as_of``, else (403) without it.
                nxt = page.following()
                assert nxt is not None
                page = nxt
            else:
                page = self.list(
                    c,
                    after=page.next,
                    to=to,
                    prefix=prefix,
                    limit=limit,
                    as_of=as_of,
                    where=cast(Any, where),
                    order=order,
                    from_=from_,
                )
                if as_of is None:
                    page = replace(page, one_state=False)

    @_sansio
    def list_include(  # type: ignore[misc]
        self,
        c: Listable[M, Any],
        field: Callable[[M], Ref[T]],
        of: Callable[[Ref[T]], Gettable[T]],
        *,
        after: KeyBound = None,
        to: KeyBound = None,
        prefix: KeyBound = None,
        limit: int | None = None,
        as_of: AsOf | None = None,
    ) -> Included[M, T]:
        """A page of a listing and the nodes a reference field of the listed nodes names
        (OliviaDB/oliviadb#116): one listing and one ``get_many`` of the distinct targets at the
        listing's version (at most 100 to a batch), not a ``get`` per node:
        ``db.list_include(Account.all(), lambda a: a.customer, Customer.of)``. ``of`` is the
        generated ``of`` of the target type, a path with ``get`` only where the profile grants a
        read. A target that cannot be read (not granted, gone) is in ``failed`` and does not fail
        the page."""
        page = yield from self._g("list", c, after=after, to=to, prefix=prefix, limit=limit, as_of=as_of)
        asked: dict[str, Gettable[T]] = {}
        for m in page.nodes:
            r = field(m)
            if r is not None and r.text and r.text not in asked:
                asked[r.text] = of(r)
        targets: dict[str, T] = {}
        failed: dict[str, OliviaDbError] = {}
        entries = list(asked.items())
        for i in range(0, len(entries), 100):
            chunk = entries[i : i + 100]
            batch = yield from self._g("get_many", [p for _, p in chunk], as_of=page.version)
            for (text, _), item in zip(chunk, batch.items, strict=True):
                if item.error is not None:
                    failed[text] = item.error
                elif item.node is not None:
                    targets[text] = item.node
        return Included(page, targets, failed)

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
    ) -> Walk[M]:
        """Every node of a listing, page after page, as one snapshot: the first page's version is
        the ``as_of`` of the others (a listing given ``as_of`` keeps it). A profile that does not say
        ``as_of allowed`` answers 403 for it: the pages after the first are then read without
        ``as_of``, over the data as they change (``snapshot=False`` does that from the start, with
        no request wasted; OliviaDB/oliviadb#252). A ``next`` that does not
        advance raises instead of looping. ``limit`` is the page size. It also continues a listing a
        tree read cut: ``list_all(path, after=cut.next, as_of=version)``. From asyncio:
        ``oliviadb.aio.AsyncDb.list_all`` (``async for``)."""

        def nodes(walk: Walk[M]) -> Iterator[M]:
            for page in self.list_pages(
                c,
                after=after,
                to=to,
                prefix=prefix,
                limit=limit,
                as_of=as_of,
                snapshot=snapshot,
                order=order,
                from_=from_,
            ):
                walk.one_state = walk.one_state and page.one_state
                yield from page.nodes

        return Walk(nodes)

    @_sansio
    def lookup_page(  # type: ignore[misc]
        self,
        k: Many[R],
        *,
        from_: Any = None,
        to: KeyBound = None,
        prefix: str | None = None,
        after: KeyBound = None,
        limit: int | None = None,
    ) -> Page[LookupHit[R]]:
        """A page of a range of an index (``native-protocol.md`` 4.4): the entries whose first
        parts equal ``k``'s, then (``from_``, ``to``: the parts that follow, both ends included, a value
        or a list) or (``prefix``: the next part, an ascending string, starts with it); ``next`` continues."""
        hits, nxt, version = yield _req("lookup_page", k.index, _range_params(k, from_, to, prefix, after, limit))
        return Page(
            [LookupHit(p, r, None if v is None else decode(k.root, v, self._layout_fields)) for p, r, v in hits],
            nxt,
            version,
        )

    @_sansio
    def lookup_count(  # type: ignore[misc]
        self, k: Many[R], *, from_: Any = None, to: KeyBound = None, prefix: str | None = None, limit: int | None = None
    ) -> int:
        """The entries of an index range the profile shows, as the sum of pages of ``limit`` entries examined."""
        total, after = 0, None
        while True:
            q = _range_params(k, from_, to, prefix, after, limit)
            q["count"] = "true"
            v = yield _req("json_read", True, k.index, q)
            total += int(v["count"])
            if not isinstance(v.get("next"), str):
                return total
            after = v["next"]

    @overload
    def lookup(self, k: Unique[R]) -> LookupHit[R] | None: ...
    @overload
    def lookup(self, k: Many[R]) -> _List[LookupHit[R]]: ...
    @_sansio
    def lookup(self, k: Unique[R] | Many[R]) -> LookupHit[R] | _List[LookupHit[R]] | None:  # type: ignore[misc]
        """The nodes an index finds: a unique index's hit (its path, record and root) or None,
        another's hits."""
        hits = yield _req("lookup", k.index, k.key)
        if isinstance(k, Many):
            return [LookupHit(p, r, None if v is None else decode(k.root, v, self._layout_fields)) for p, r, v in hits]
        if not hits:
            return None
        path, rec, root = hits[0]
        return LookupHit(path, rec, None if root is None else decode(k.root, root, self._layout_fields))

    @_sansio
    def search(  # type: ignore[misc]
        self, s: Searchable[H], text: str, *, budget: int | None = None, limit: int | None = None
    ) -> _List[Scored[H]]:
        """Ranked text search over an aggregate."""
        body: Json = {"query": text}
        if budget is not None:
            body["budget"] = budget
        if limit is not None:
            body["limit"] = limit
        out: _List[Scored[H]] = []
        for v, score in (yield _req("search", s.aggregate, body)):
            mt = s.hits.get(_node_name(v))
            if mt is None:
                raise DecodeError(f"a search hit of type {_node_name(v)}, which the generated code does not know")
            out.append(Scored(cast(H, decode(mt, v, self._layout_fields)), str(v.get("path", "")), score))
        return out

    @_sansio
    def insert(  # type: ignore[misc]
        self,
        c: Insertable[M, N],
        new: N,
        *,
        position: Position | None = None,
        idempotency_key: str | None = None,
        txn_id: str | None = None,
    ) -> Written:
        """``idempotency_key`` (here and in ``put``, ``update`` and ``delete``; as in ``txn``): a repeat of the
        write under the key answers the stored result (``Written.replayed``) and writes nothing, and a
        request that got no answer is sent again under it (OliviaDB/oliviadb#322). ``txn_id`` (also on
        those three): the write's transaction handle (:func:`oliviadb.new_txn_id`), stored before the call
        so that :meth:`outcome` can be asked after a crash; without one the client makes it."""
        key = check_idempotency_key(idempotency_key)
        path, body = _insert_op(c, new, position)
        return _written((yield _req("write", "POST", path, body, key, txn_id)))

    def insert_many(
        self, c: Insertable[M, N], items: Iterable[N], *, chunk: int = 100, concurrency: int = 1
    ) -> InsertedMany:
        """Insert many nodes: cut into chunks (default 100, at most 1000), each chunk one
        transaction (``POST /v1/txn``), all or none, so a failed chunk fails its nodes together. Under the
        default ``txn scope aggregate`` a transaction may write one aggregate record only: a chunk
        that holds several roots is refused (403, nothing applied) and is then sent again as one
        transaction for each run of nodes of the same root (so give the nodes grouped by root, a root
        with its children, to fill the transactions; the later chunks are cut that way at once). A
        chunk must fit the profile's bound on a transaction (``txn scope ... max N records``): a larger one
        is refused (413 ``txn-too-large``, nothing applied) and is sent again in halves, down to one
        node (one that is too large alone fails); ``chunk`` set to the bound avoids the refusals.
        Returns the outcome of every node, in the order given. By default the chunks go one after
        another and the first failed chunk stops the rest (``ItemOutcome.sent`` is false for the
        nodes not sent); with ``concurrency`` > 1 up to that many chunks are in flight, every chunk
        is attempted, and the nodes are inserted in no fixed order. A write that was sent and got
        no answer is not sent again: its chunk fails with ``OutcomeUnknownError``, read before you
        write again. A busy server (429, 503) is waited for by the client's own retry rules;
        nothing else is retried here, so a bulk load slows itself by lowering ``concurrency``."""
        ops: list[Json] = []
        for new in items:
            path, body = _insert_op(c, new, None)
            ops.append({"op": "insert", "path": path.text, **body})
        size = max(1, min(chunk, 1000))
        paths = [str(o["path"]) for o in ops]
        starts = list(range(0, len(ops), size))
        results: list[ItemOutcome | None] = [None] * len(ops)
        stop = threading.Event()
        lock = threading.Lock()
        cursor = [0]
        by_root = [False]

        def send(a: int, b: int) -> None:
            self._conn.txn({"ops": ops[a:b]})

        def work() -> None:
            while True:
                if concurrency <= 1 and stop.is_set():
                    return
                with lock:
                    i = cursor[0]
                    cursor[0] += 1
                if i >= len(starts):
                    return
                a = starts[i]
                for s, e, sent, err in _send_batch(paths, a, min(a + size, len(ops)), send, by_root, concurrency <= 1):
                    if not sent:
                        continue
                    if err is not None:
                        stop.set()
                    results[s:e] = [ItemOutcome(err is None, True, err)] * (e - s)

        n = max(1, min(concurrency, len(starts)))
        threads = [threading.Thread(target=work, daemon=True) for _ in range(n - 1)]
        for t in threads:
            t.start()
        work()
        for t in threads:
            t.join()
        return InsertedMany([o or ItemOutcome(False, False, None) for o in results])

    @_sansio
    def put(  # type: ignore[misc]
        self, c: Puttable[M, N], new: N, *, idempotency_key: str | None = None, txn_id: str | None = None
    ) -> Written:
        """An update of the node when it exists and an insert when it does not, in one transaction
        (``POST /v1/txn``, op ``put``): ``Written.op`` says which. Only on a type whose profile
        grants both; the node is named by the key in ``new``. A write that was sent and got no
        answer is not sent again (``OutcomeUnknownError``): read the node before writing again."""
        key = check_idempotency_key(idempotency_key)
        path, body = _insert_op(c, new, None)
        return _written((yield _req("txn", _one_op({"op": "put", "path": path.text, **body}, key, txn_id))))

    @_sansio
    def update(  # type: ignore[misc]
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
        """Change fields of a node. Conditions are stated in the write, in the same transaction and with no
        read before it (a server of 0.6.0 or later; the profile must grant a ``get`` of the node):
        ``where`` (a ``Named`` or a mapping, or a list of up to 16: the node as it is), ``after`` (the same,
        as the update leaves it), ``if_version`` (the node has not changed since that version; ``scope="aggregate"``
        also nothing below it) and ``returning`` (``True`` or field names: their values after the update are
        in ``Written.values``). A refusal is a ``ConditionFailedError`` or a ``StaleRecordError``
        (``native-protocol.md`` 4.11). ``require`` asks for conditions the schema declares on the node's type
        (``Account.Condition.OPEN``)."""
        key = check_idempotency_key(idempotency_key)
        path = _stable(p)
        body = _patch_body(p.type, patch)
        g = _guards(
            p.type, where=where, after=after, if_version=if_version, scope=scope, returning=returning, require=require
        )
        if g:
            # One operation of a transaction: its answer holds the values ``returning`` asks for (the
            # answer of a single PATCH does not).
            return _written((yield _req("txn", _one_op({"op": "update", "path": path.text, **body, **g}, key, txn_id))))
        return _written((yield _req("write", "PATCH", path, body, key, txn_id)))

    @_sansio
    def delete(  # type: ignore[misc]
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
        """``if_exists``: a missing node deletes nothing instead of answering 404 (in a transaction).
        ``where``, ``if_version`` and ``scope`` as for ``update`` (a delete has no ``after``)."""
        key = check_idempotency_key(idempotency_key)
        _stable(p)
        g = _guards(p.type, where=where, if_version=if_version, scope=scope, require=require)
        if if_exists or g:
            # A transaction of one operation: the body of an HTTP DELETE is not where every server
            # reads conditions from.
            op: Json = {"op": "delete", "path": p.path.text, **g}
            if if_exists:
                op["if_exists"] = True
            v = yield _req("txn", _one_op(op, key, txn_id))
            return _written(v) if g or key is not None else Written(_version(v))
        return _written((yield _req("write", "DELETE", p.path, {}, key, txn_id)))

    def watch(self, *paths: Watchable[C], from_: str = "now", limit: int | None = None) -> Changes[C]:
        """One batch of the change stream under the paths (``GET /v1/changes``, HTTP): the changes
        after ``from_`` (``start``, ``now`` or a record's position) up to ``limit``, and the
        position after them. The native protocol streams changes instead: ``watch_stream``."""
        _watchable(paths)
        if self._conn.http is None:
            raise TypeError(
                "a batch of the change stream is an HTTP request; over the native protocol use watch_stream"
            )
        q = "&".join(
            [*(f"path={enc(p.path.text)}" for p in paths), f"from={enc(from_)}"]
            + ([f"limit={limit}"] if limit is not None else [])
        )
        v = self._conn.http.request("GET", f"/v1/changes?{q}")
        types = {k: m for p in paths for k, m in p.watch_types().items()}
        return Changes(
            [change_of(c, types, self._layout_fields) for c in v.get("changes") or []], str(v.get("position", ""))
        )

    def watch_stream(
        self,
        *paths: Watchable[C],
        from_: str = "now",
        buffer: int = DEFAULT_CHANGE_CREDIT,
        poll: float = DEFAULT_POLL,
    ) -> WatchStream[C]:
        """The changes under the paths as they come, over either protocol: a :class:`WatchStream`,
        opened now. ``for change in db.watch_stream(path)``; leave the loop and ``close()`` it (or use
        ``with``). ``buffer`` is the most changes held for the loop (the credit over the native
        protocol, the batch size over HTTP); ``poll`` is the wait after an empty batch over HTTP."""
        return self._open_stream(paths, from_, buffer, poll)

    def watch_started(
        self,
        *paths: Watchable[C],
        from_: str = "now",
        wait: float | None = None,
        buffer: int = DEFAULT_CHANGE_CREDIT,
        poll: float = DEFAULT_POLL,
    ) -> WatchStream[C]:
        """:meth:`watch_stream` under its older name. ``wait`` is not used since 0.7: over HTTP the
        start is the position of the first answer, which every server gives."""
        return self._open_stream(paths, from_, buffer, poll)

    def _open_stream(self, paths: Sequence[Watchable[C]], from_: str, buffer: int, poll: float) -> WatchStream[C]:
        _watchable(paths)
        types = {k: m for p in paths for k, m in p.watch_types().items()}
        names = [p.path.text for p in paths]
        http, native = self._conn.http, self._conn.native

        def open_source(start: str) -> Any:
            if http is not None:
                return _PullSource(http, names, start, buffer)
            return _NativeSource(native, names, start, buffer)

        renews = http is None and getattr(native, "_renews_token", False)
        return WatchStream(open_source, from_, types, self._layout_fields, poll, renews)

    @_sansio
    def get_untyped(self, p: Path, *, tree: bool = False, as_of: AsOf | None = None) -> Node:  # type: ignore[misc]
        """A node of any type, by an untyped path."""
        q: dict[str, str] = {"tree": "true"} if tree else {}
        if as_of is not None:
            q["as_of"] = as_of_text(as_of)
        return Node.from_json((yield _req("read", p, q, False)))

    @_sansio
    def list_untyped(  # type: ignore[misc]
        self, p: Path, *, after: KeyBound = None, limit: int | None = None, as_of: AsOf | None = None
    ) -> Page[Node]:
        """A page of a listing, by an untyped path."""
        return _page((yield _req("read", p, _list_params(after, None, None, limit, as_of), True)), Node.from_json)

    @_sansio
    def _commit(self, t: Txn) -> Written:  # type: ignore[misc]
        t._seal()
        body: Json = {"ops": t.ops}
        if t.idempotency_key is not None:
            body["idempotency_key"] = t.idempotency_key
        if t.txn_id is not None:
            body["txn_id"] = t.txn_id
        return _written((yield _req("txn", body)))

    def txn_result(self, key: str) -> Written | None:
        """The stored result of the transaction sent under ``key``, without writing (spec
        ``schema.md`` 6.4): None when no request with the key has committed, so sending it is safe;
        ``ConflictError`` (409 ``in-progress``, retryable) while one is running. Ask before building
        a transaction from data you read. Needs a server of 0.7 or later: an older one is
        ``NotSupportedError``."""
        if check_idempotency_key(key) is None:
            raise ValueError("idempotency_key must be a string of 1 to 255 characters")
        try:
            return _written(self._conn.txn({"idempotency_key": key, "lookup": True}))
        except NotFoundError:
            return None
        except InvalidRequestError as e:
            raise _lookup_refused(e, self._conn.features) from e

    @_sansio
    def outcome(self, txn_id: str) -> Json:  # type: ignore[misc]
        """What became of the write with this transaction handle (:meth:`oliviadb.OliviaDbClient.outcome`)."""
        return cast(Json, (yield _req("outcome", txn_id)))

    @contextmanager
    def txn(self, *, idempotency_key: str | None = None, txn_id: str | None = None) -> Iterator[Txn]:
        """Operations as one transaction, all or none: the block collects them (reads in it are
        sent at once), and they are sent as one ``POST /v1/txn`` at its end, none when it raises.
        A 412 is raised; ``run_txn`` runs a function again on it.

        ``idempotency_key`` (1 to 255 characters; the profile must say ``idempotency keep <duration>``)
        makes a repeat of the transaction within that time answer the stored result with
        ``Written.replayed`` true and write nothing; the same key with another request is 409
        ``idempotency-conflict``. A request that got no answer is sent again under the key
        (OliviaDB/oliviadb#322)."""
        t = Txn(self)
        t.idempotency_key = check_idempotency_key(idempotency_key)
        t.txn_id = txn_id
        try:
            yield t
            t.written = self._commit(t)
        finally:
            t._seal()

    def run_txn(
        self, f: Callable[[Txn], None], *, retries: int | None = None, idempotency_key: str | None = None
    ) -> Written:
        """``f``'s operations as one transaction. A 412 for a version this run read itself
        (``t.read``, ``t.update_checked``, or ``t.get`` with the version given to
        ``unchanged_since``) runs ``f`` again, at most ``retries`` times (default:
        ``dsl.TXN_RETRIES``, read at each call, 3; ``retries=0`` runs ``f`` once). A stale version
        that the caller gave, or that ``f`` read outside ``t``, is raised at once and ``f`` is not
        run again: it would be as stale the next time (OliviaDB/oliviadb#351).

        ``f`` **may run more than once**, each time with a new ``Txn`` (``t.attempt`` is the
        number of the run, from 1): it must not do anything that cannot be repeated (send mail,
        write a file, count a metric); do those after ``run_txn`` returns. ``t.get`` is a plain
        read at the newest version, not part of the transaction: only ``unchanged_since`` or
        ``update_checked`` make the commit depend on what ``f`` read. ``f`` is a plain function:
        a function that returns a coroutine (an ``async def`` called from a lambda) is refused
        with ``TypeError`` before anything is sent, instead of committing no operations
        (OliviaDB/oliviadb#347); use ``aio.AsyncDb.run_txn`` with an ``async def``."""
        n = TXN_RETRIES if retries is None else retries
        if n < 0:
            raise ValueError("retries must not be negative")
        idempotency_key = check_idempotency_key(idempotency_key)
        last: OliviaDbError | None = None
        failed_ops: _List[Json] | None = None
        for attempt in range(1, n + 2):
            if attempt > 1:
                time.sleep(_rerun_pause(attempt - 1))
            t = Txn(self)
            t.idempotency_key = idempotency_key
            t.attempt = attempt
            try:
                r: Any = cast(Callable[[Txn], Any], f)(t)  # a lambda may return an awaitable
                if inspect.isawaitable(r):
                    if inspect.iscoroutine(r):
                        r.close()
                    raise TypeError(
                        "run_txn: the function returned an awaitable, which would never run (the transaction "
                        "would commit without its operations); give a plain function, or use aio.AsyncDb.run_txn "
                        "with an async def"
                    )
                if last is not None and t.ops == failed_ops:
                    # The function built the request that was just refused (a version the caller
                    # gave, not one it read): sending it again can never succeed (OliviaDB/oliviadb#262).
                    raise last
                return self._commit(t)
            except OliviaDbError as e:
                # A failed ``check`` names the field and fails again the same way: only
                # ``unchanged`` runs again.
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


#: The capability of a server that answers ``txn_result`` (spec ``native-protocol.md`` 5).
_LOOKUP = "txn.idempotency-lookup"


def _lookup_refused(e: InvalidRequestError, features: Callable[[], Any]) -> InvalidRequestError:
    """A server before 0.7 refuses ``lookup`` in its own words, so the answer is not read: it
    also lacks the capability ``txn.idempotency-lookup`` (spec ``sdk-dsl.md`` 3).
    ``features`` asks for the server's capabilities; when it cannot, ``e`` stands."""
    try:
        names = features()
    except OliviaDbError:
        return e
    return _not_supported_lookup(e, names)


def _not_supported_lookup(e: InvalidRequestError, names: Any) -> InvalidRequestError:
    if not isinstance(names, (list, frozenset)) or _LOOKUP in names:
        return e
    what = f"txn_result needs a server of 0.7 or later (capability {_LOOKUP})"
    return NotSupportedError(e.status, {**e.problem, "detail": what})


class TxnClosedError(RuntimeError):
    """An operation was added to a transaction that was sent already: it would never reach the
    server, so it is an error (``with db.txn() as t: ...`` and then ``t.insert(...)`` outside the
    block)."""

    def __init__(
        self, message: str = "this transaction was already sent: an operation added now would never reach the server"
    ) -> None:
        super().__init__(message)


class Txn:
    """The operations of one transaction (``Db.txn``, ``Db.run_txn``). It is sealed when it is
    sent: a later operation raises :class:`TxnClosedError`."""

    def __init__(self, db: Db) -> None:
        self._db = db
        self.ops: _List[Json] = []
        self._sealed = False
        self._names: set[str] = set()
        #: The transaction's answer, after the ``with`` block of ``Db.txn``.
        self.written: Written | None = None
        #: The ``aio.AsyncDb`` that runs this transaction, for ``get_async``.
        self._async: Any = None
        #: The number of the run of the function in ``run_txn`` (1, 2, ... after each 412); a
        #: function that is run again sees it, and must not repeat side effects. 1 for ``txn()``,
        #: which never runs again.
        self.attempt = 1
        #: The idempotency key the transaction is sent under (``Db.txn(idempotency_key=...)``).
        self.idempotency_key: str | None = None
        #: The transaction handle the caller gave (``Db.txn(txn_id=...)``).
        self.txn_id: str | None = None
        #: The (path, version) pairs this run read itself: only such a version makes a run repeatable.
        self._seen: set[tuple[str, str]] = set()

    def _may_run_again(self, e: OliviaDbError) -> bool:
        """Whether another run can succeed where this one was refused: the version the refused
        operation states was read by this run, so the next run reads a newer one. A version the
        caller gave is the same in every run (OliviaDB/oliviadb#351)."""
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

    def _seal(self) -> None:
        self._sealed = True

    def _add(self, op: Json) -> None:
        if self._sealed:
            raise TxnClosedError()
        self.ops.append(op)

    def get(self, p: Gettable[M]) -> tuple[M, int]:
        """Read a node now; its version is what ``unchanged_since`` takes. The read is **not part
        of the transaction**: it is the newest version at this moment, and the commit does not
        depend on it unless the function gives the version to ``unchanged_since`` (or uses
        ``update_checked``, which does). ``with db.txn()`` never runs the block again."""
        model, version = self._db.get_versioned(p)
        self._seen.add((p.path.text, str(version)))
        return model, version

    def read(self, p: Gettable[M]) -> tuple[M, int]:
        """``get`` whose node is part of the transaction: the commit fails with a 412 when the node
        changed after this read (``unchanged_since`` the version returned, spec ``sdk-dsl.md`` 3), and
        ``run_txn`` then runs the function again. What is under the node is not covered:
        ``unchanged_since_aggregate`` covers it."""
        model, version = self.get(p)
        self.unchanged_since(p, version)
        return model, version

    async def read_async(self, p: Gettable[M]) -> tuple[M, int]:
        """``read`` in a transaction run by ``aio.AsyncDb``."""
        model, version = await self.get_async(p)
        self.unchanged_since(p, version)
        return model, version

    async def get_async(self, p: Gettable[M]) -> tuple[M, int]:
        """``get`` in a transaction run by ``aio.AsyncDb`` (``async with adb.txn()``, or an ``async
        def`` given to ``adb.run_txn``): awaited, the loop is not blocked."""
        if self._async is None:
            raise TypeError("get_async: the transaction is not run by aio.AsyncDb; use get")
        model, version = cast("tuple[M, int]", await self._async.get_versioned(p))
        self._seen.add((p.path.text, str(version)))
        return model, version

    async def update_checked_async(self, p: Gettable[M], f: Callable[[M], M]) -> None:
        """``update_checked`` for ``get_async``'s transactions."""
        if not isinstance(p, Updatable):
            raise TypeError(f"{p}: the profile does not update this type")
        if self._sealed:
            raise TxnClosedError()
        model, version = await self.get_async(p)
        self._checked(p, model, version, f)

    def insert(self, c: Insertable[M, N], new: N, *, position: Position | None = None) -> None:
        """Queue an insert of ``new`` into collection ``c`` in this transaction.

        ``position`` orders twins or ordered children when supported by the schema. Raises
        :class:`TxnClosedError` if the transaction was already committed or rolled back.
        """
        path, body = _insert_op(c, new, position)
        self._add({"op": "insert", "path": path.text, **body})

    def put(self, c: Puttable[M, N], new: N) -> None:
        """An update when the node exists, an insert when it does not (``Written.ops[i]`` says which)."""
        path, body = _insert_op(c, new, None)
        self._add({"op": "put", "path": path.text, **body})

    def update(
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
    ) -> Returning[M]:
        """An update; ``where``, ``after``, ``if_version``, ``scope`` and ``returning`` as for ``Db.update``.
        The handle it returns is read after the commit: ``w.get(handle)`` is the node as ``returning=True``
        showed it, typed (the ``Written`` is ``t.written`` after ``Db.txn``, or what ``run_txn`` returns)."""
        path = _stable(p).text
        g = _guards(
            p.type, where=where, after=after, if_version=if_version, scope=scope, returning=returning, require=require
        )
        self._add({"op": "update", "path": path, **_patch_body(p.type, patch), **g})
        return Returning(len(self.ops) - 1, p.type, path)

    def delete(
        self,
        p: Deletable[M],
        *,
        if_exists: bool = False,
        where: Any = None,
        if_version: Any = None,
        scope: str | None = None,
        require: Sequence[DeclaredCondition] | None = None,
    ) -> None:
        """A delete; ``where``, ``if_version`` and ``scope`` as for ``Db.delete``."""
        op: Json = {
            "op": "delete",
            "path": _stable(p).text,
            **_guards(p.type, where=where, if_version=if_version, scope=scope, require=require),
        }
        if if_exists:
            op["if_exists"] = True
        self._add(op)

    def check(self, p: Checkable[M, W], where: W) -> None:
        """A precondition on field values: the transaction fails with 412 (and is not run again by
        ``run_txn``, it would fail again) when a field differs. Unlike ``unchanged_since`` it ignores
        changes of other fields. Each field is a value or a :class:`Cmp`."""
        w: Json = {}
        for prop, x in cast("Mapping[str, Any]", where).items():
            f = p.type.fields.get(prop)
            if f is None:
                raise RequestRefusedError(f"check: {p.type.tpath} has no field {prop}")
            d = p.type.decl.get(prop)
            optional = d is not None and d.optional
            if x is None and not optional:
                # Skipped before: the transaction committed without its guard (OliviaDB/oliviadb#338).
                raise RequestRefusedError(
                    f"check: {prop} is None, which checks nothing; it is not optional, so give a value or a Cmp, "
                    "or leave it out of the check"
                )
            if x is PRESENT and optional:
                w[f.name] = {"ne": None}
            elif isinstance(x, Cmp):
                w[f.name] = {k: to_json(v) for k, v in vars(x).items() if v is not None}
            else:
                w[f.name] = None if x is None else to_json(x)
        self._add({"op": "check", "path": p.path.text, "where": w})

    def update_as(
        self,
        p: Updatable[M, P],
        patch: P,
        name: str,
        field: Field[M, Any] | str,
        *,
        where: Any = None,
        after: Any = None,
        if_version: Any = None,
        scope: str | None = None,
        returning: Any = None,
        require: Sequence[DeclaredCondition] | None = None,
    ) -> Bound:
        """An update whose ``add`` of one field is bound to ``name`` (letters, digits, ``_``) for
        later operations of this transaction; the new value is ``bound.value_in(answer)``. The
        conditions and ``returning`` are as for ``Db.update``."""
        _stable(p)
        g = _guards(
            p.type, where=where, after=after, if_version=if_version, scope=scope, returning=returning, require=require
        )
        body = _patch_body(p.type, cast(Patch, patch))
        # A generated field (``Account.Fields.next_seq``) names the wire field itself; a string is the
        # attribute's name (or the wire name).
        if isinstance(field, Field):
            wire = field.name
        else:
            f = p.type.fields.get(field)
            wire = f.name if f is not None else field
        if wire not in (body.get("add") or {}):
            raise RequestRefusedError(f"update_as: the patch has no add of {wire}")
        self._add({"op": "update", "path": p.path.text, **body, **g, "as": {name: wire}})
        self._names.add(name)
        return Bound(name, len(self.ops) - 1, wire)

    def insert_bound(self, c: Insertable[M, N], b: Bound, new: N) -> None:
        """An insert whose key (one integer or decimal key part) is a value bound by ``update_as``
        earlier in this transaction; the new node's own key part is replaced by it."""
        if b.name not in self._names:
            raise RequestRefusedError(f"${b.name} is not bound in this transaction")
        _, body = _insert_op(c, new, None)
        self._add({"op": "insert", "path": c.path.level("$" + b.name).text, **body})

    def unchanged_since(self, p: NodePath[Any], version: int) -> None:
        """The transaction applies only if the node is as it was at ``version`` (412 otherwise)."""
        self._add({"op": "unchanged", "path": p.path.text, "since": to_json(version)})

    def unchanged_since_aggregate(self, p: NodePath[Any], version: int) -> None:
        """The transaction applies only if the node **and everything under it** is as it was at
        ``version``: a child added, changed or removed since is a change (412). The server refuses it
        under a profile with ``rows`` rules in the aggregate and above 100,000 nodes."""
        self._add({"op": "unchanged", "path": p.path.text, "since": to_json(version), "scope": "aggregate"})

    def update_checked(self, p: Gettable[M], f: Callable[[M], M]) -> None:
        """Read the node, give its model to ``f`` for a changed copy (``dataclasses.replace``), and
        write back the fields that changed, on the condition that the node is unchanged since the
        read (a 412 makes ``Db.run_txn`` run the transaction again). The path must be one the
        profile lets update. An optional field the function sets to ``None`` is cleared; a change
        to a key, a path or a child listing, which an update cannot write, raises
        ``RequestRefusedError`` instead of being dropped (a field the profile does not grant is
        refused here too, before anything is sent, by code generated for 0.6; older code
        leaves it to the server's 403 at commit)."""
        if not isinstance(p, Updatable):
            raise TypeError(f"{p}: the profile does not update this type")
        if self._sealed:
            raise TxnClosedError()
        model, version = self._db.get_versioned(p)
        self._seen.add((p.path.text, str(version)))
        self._checked(p, model, version, f)

    def _checked(self, p: Any, model: Any, version: int, f: Callable[[Any], Any]) -> None:
        _stable(p)
        t: ModelType[Any] = p.type
        changed_model = f(model)
        if type(changed_model) is not type(model):
            raise TypeError(f"update_checked: the function returned {type(changed_model).__name__}, not the model")
        # What an update cannot write (a key, a path, children, a masked field) must not differ.
        for fld in dataclasses.fields(model):
            if fld.name not in t.writable and getattr(model, fld.name) != getattr(changed_model, fld.name):
                raise RequestRefusedError(
                    f"update_checked: {fld.name} cannot be changed by an update (a key, a path, a child listing or "
                    "a field the profile does not show); the change would have been dropped"
                )
        if t.granted is not None:
            for k in t.writable:
                if k not in t.granted and getattr(model, k, None) != getattr(changed_model, k, None):
                    names = ", ".join(t.granted) or "none"
                    raise RequestRefusedError(
                        f"update_checked: {k} is not a field the profile lets update (granted: {names}); "
                        "nothing was sent"
                    )
        before = encode_fields(t.decl, _writable(t, model))
        after = encode_fields(t.decl, _writable(t, changed_model))
        for k in t.writable:
            d = t.decl.get(k)
            if d is None or d.cases is not None:
                continue
            if getattr(model, k, None) is None or getattr(changed_model, k) is not None:
                continue
            if not d.optional:
                raise RequestRefusedError(f"update_checked: {d.name} is required and cannot be set to None")
            after[d.name] = None  # an optional field set to None is cleared (OliviaDB/oliviadb#338)
        changed = {k: v for k, v in after.items() if before.get(k) != v}
        self.unchanged_since(p, version)
        if changed:
            self._add({"op": "update", "path": p.path.text, "fields": changed})


def _writable(t: ModelType[Any], m: Any) -> dict[str, Any]:
    return {k: getattr(m, k) for k in t.writable if getattr(m, k, None) is not None}
