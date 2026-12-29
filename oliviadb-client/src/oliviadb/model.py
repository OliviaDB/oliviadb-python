# SPDX-License-Identifier: Apache-2.0
"""The application's own classes as the model (spec ``sdk-model.md``).

The classes marked with :mod:`oliviadb.schema` are what is read, written and returned::

    from oliviadb import OliviaDbClient, schema as olv
    from oliviadb.model import Children, EntityDb, Version

    @olv.aggregate()
    @dataclass
    class Customer:
        id: str = olv.key("string(32)")
        name: str = olv.field("string(80)")
        balance: Decimal = olv.field("decimal(12,2)")

    db = EntityDb.open(client, olv.Schema("shop", 1, Customer))
    customer = db.repository(Customer).get(db.ref(Customer, "C1"))
    customer.name = "Ann B."
    db.save(customer)
"""

from __future__ import annotations

import asyncio
import copy
import dataclasses
import datetime
import decimal
import enum
import json
import secrets
import time
import weakref
from collections.abc import AsyncIterator, Awaitable, Callable, Iterator, Mapping, Sequence
from typing import Any, Generic, Literal, NoReturn, TypeVar, cast, get_args, get_origin, get_type_hints, overload
from urllib.parse import quote

from . import (
    LOG,
    GoneError,
    InvalidRequestError,
    OliviaDbClient,
    OliviaDbError,
    OutcomeUnknownError,
    StaleRecordError,
    UnavailableError,
    _committed_unreadable,
)
from . import schema as olv
from .dsl import KEYED_RESENDS, TXN_RETRIES, TxnClosedError, _rerun_pause, _ts_parse, as_of_text
from .v2 import _NOT_A_CURSOR, Cursor, InvalidCursorError, Version, encode_key_part

__all__ = [
    "Address",
    "AlreadyCommitted",
    "AsyncEntityDb",
    "AsyncListing",
    "AsyncRepository",
    "AsyncTx",
    "Children",
    "ConcurrentUpdate",
    "DuplicateWrite",
    "EntityDb",
    "InvalidCursorError",
    "Listing",
    "NotLoaded",
    "Outcome",
    "OutcomeUnknown",
    "Page",
    "ReadAfterWrite",
    "Receipt",
    "Ref",
    "Refusal",
    "Repository",
    "StaleEntity",
    "Tx",
    "TxnClosedError",
    "TxnResult",
    "Version",
]

T = TypeVar("T")
C = TypeVar("C")
R = TypeVar("R")

_GET_ALL = 100
_List = list  # the classes below have a method called ``list``
_CAPABILITIES = ("txn.returning", "read.fetch", "txn.idempotency-lookup")


# ---- errors (6) ----


class NotLoaded(Exception):
    """A declared field or collection that the read did not give was used.

    >>> try:
    ...     raise NotLoaded("children were not fetched")
    ... except NotLoaded as e:
    ...     "fetched" in str(e)
    True
    """


class StaleEntity(Exception):
    """``save``, ``update`` or ``delete`` of an object whose values are not the server's, or that
    this ``EntityDb`` never read or inserted."""


class ReadAfterWrite(Exception):
    """A read in a transaction after its first queued write."""


class DuplicateWrite(Exception):
    """A second ``save`` or ``update`` of one node in one run of a transaction."""


class ConcurrentUpdate(StaleRecordError):
    """A node changed under a guard of ``save``, ``update``, ``delete`` or of a read."""


class OutcomeUnknown(OutcomeUnknownError):
    """The write was sent and its outcome is not known. ``key`` is the idempotency key to ask
    :meth:`EntityDb.txn_result` with, ``None`` when the profile keeps no results."""

    def __init__(self, status: int, problem: dict[str, Any], key: str | None = None) -> None:
        super().__init__(status, problem)
        self.key = key


@dataclasses.dataclass(frozen=True)
class Refusal:
    """What the application's exception is built from."""

    kind: str
    address: Address[Any] | None
    index: str | None
    condition: str | None
    cause: OliviaDbError


class Outcome(str):
    """What happened to a node (``sdk-dsl.md`` 3.10). Open: a newer server's value keeps its text."""


INSERTED, UPDATED, DELETED, CHECKED, READ, MOVED, COPIED = (
    Outcome(x) for x in ("inserted", "updated", "deleted", "checked", "read", "moved", "copied")
)
_OUTCOMES = {
    "insert": INSERTED,
    "update": UPDATED,
    "replace": UPDATED,
    "delete": DELETED,
    "check": CHECKED,
    "unchanged": CHECKED,
    "read": READ,
    "move": MOVED,
    "copy": COPIED,
}


def outcome_of(op: str) -> Outcome:
    """The outcome a result's or a change record's ``op`` names.

    >>> (outcome_of("insert"), outcome_of("replace"), outcome_of("delete"))
    ('inserted', 'updated', 'deleted')
    """
    return _OUTCOMES.get(op) or Outcome(op)


# ---- collections and references ----


async def _aiter(items: Iterator[T]) -> AsyncIterator[T]:
    end: Any = object()
    while True:
        item = await asyncio.to_thread(next, items, end)
        if item is end:
            return
        yield item


def _instance_schema(cls: type) -> Any:
    """What pydantic checks of a field of this type: that it is one."""
    from pydantic_core import core_schema  # type: ignore[import-not-found, unused-ignore]

    return core_schema.is_instance_schema(cls)


class Children(Generic[T]):
    """The children of one type that a fetch gave. Iterating one that was not fetched raises
    :class:`NotLoaded`; one that the fetch cut goes on with pages at the same version."""

    def __init__(self) -> None:
        self._source: Callable[[], Iterator[T]] | None = None

    @classmethod
    def __get_pydantic_core_schema__(cls, source: Any, handler: Any) -> Any:
        return _instance_schema(cls)

    def __iter__(self) -> Iterator[T]:
        if self._source is None:
            raise NotLoaded("these children were not fetched: get(.., fetch=lambda c: [c.<name>])")
        return self._source()

    def __aiter__(self) -> AsyncIterator[T]:
        """``async for``: a page the fetch cut off is read on a worker thread."""
        return _aiter(self.__iter__())


class Ref(Generic[T]):
    """A stored reference: compares by address and loads nothing by itself; ``get(ref)`` reads it."""

    __slots__ = ("_cls", "keys")
    _cls: type
    keys: str

    def __init__(self, target: Address[T] | T) -> None:
        if isinstance(target, Address):
            address = target
        else:
            state = _state(target)
            if state is None:
                raise StaleEntity("a reference is made from an address or from an entity that was read or inserted")
            address = state.address
        object.__setattr__(self, "_cls", address._info.cls)
        object.__setattr__(self, "keys", address._key_text())

    @classmethod
    def _of(cls, target: type, keys: str) -> Ref[Any]:
        r: Ref[Any] = object.__new__(cls)
        object.__setattr__(r, "_cls", target)
        object.__setattr__(r, "keys", keys)
        return r

    @classmethod
    def __get_pydantic_core_schema__(cls, source: Any, handler: Any) -> Any:
        return _instance_schema(cls)

    def __setattr__(self, name: str, v: object) -> None:
        raise AttributeError("a Ref is immutable")

    def __eq__(self, other: object) -> bool:
        return isinstance(other, Ref) and (other._cls, other.keys) == (self._cls, self.keys)

    def __hash__(self) -> int:
        return hash(("Ref", self._cls, self.keys))

    def __repr__(self) -> str:
        return f"Ref({self._cls.__name__}, {self.keys!r})"


# ---- what a marked class says ----


def _base_type(schema_type: str) -> str:
    """The kind of a type as the schema or a layout writes it (an enum or a reference of a layout is
    canonical JSON)."""
    if schema_type.startswith("{"):
        kinds: dict[str, Any] = json.loads(schema_type)
        return next(k for k in ("ref", "enum") if k in kinds) if kinds else ""
    return schema_type.split("(")[0].split()[0]


@dataclasses.dataclass
class _Field:
    name: str
    key: bool
    optional: bool
    type: str
    decode: Callable[[Any], Any]
    encode: Callable[[Any], Any]


def _codec(schema_type: str, hint: Any, where: str) -> tuple[Callable[[Any], Any], Callable[[Any], Any]]:
    """Decoder and encoder of one field: the schema's type says the wire form, the annotation the
    Python class."""
    if isinstance(hint, type) and hasattr(hint, "__olv_value__"):
        inner: str = hint.__olv_value__
        dec, enc = _codec(schema_type, get_type_hints(hint)[inner], where)
        return (lambda v: hint(dec(v))), (lambda x: enc(getattr(x, inner)))
    if get_origin(hint) is Ref:
        (target,) = get_args(hint)
        return (lambda v: Ref._of(target, v)), lambda x: x.keys
    if isinstance(hint, type) and issubclass(hint, enum.Enum):
        # On the wire a member is its name; a name the class lacks is a decode error, never a default.
        return (lambda v: hint[v]), (lambda x: hint(x).name)
    base = schema_type.split("(")[0].split()[0]
    if base == "decimal":
        args = schema_type[len("decimal(") : -1].split(",")
        unit = decimal.Decimal(1).scaleb(-(int(args[1]) if len(args) > 1 else 0))

        def enc_decimal(x: Any) -> str:
            if not isinstance(x, (decimal.Decimal, int)) or isinstance(x, bool):
                raise TypeError(f"{where}: a decimal.Decimal, not {type(x).__name__}")
            d = decimal.Decimal(x)
            try:
                q = d.quantize(unit, context=decimal.Context(prec=80))
            except decimal.InvalidOperation:
                return format(d, "f")
            # More digits than the scale are sent as they are, for the server to refuse.
            return format(q if q == d else d, "f")

        return decimal.Decimal, enc_decimal
    if base == "date":
        return datetime.date.fromisoformat, lambda x: x.isoformat()
    if base == "timestamp":

        def enc_ts(x: datetime.datetime) -> str:
            if x.tzinfo is None:
                raise TypeError(f"{where}: a datetime without a time zone")
            return x.astimezone(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")

        return _ts_parse, enc_ts
    if base == "bytes":
        return bytes.fromhex, lambda x: x.hex()
    if base.startswith(("int", "uint")):
        return int, lambda x: str(x) if abs(int(x)) >= 1 << 53 else int(x)
    if base.startswith("float"):
        return float, float

    def same(v: Any) -> Any:
        return v

    return same, same


class _Unloaded:
    """Class attribute that answers for a field a partly shown object lacks. An instance value
    takes precedence, so it costs nothing on a whole object."""

    def __init__(self, name: str, class_value: Any) -> None:
        self.name, self.class_value = name, class_value

    def __get__(self, obj: Any, owner: type) -> Any:
        if obj is None:
            return self.class_value
        raise NotLoaded(f"{owner.__name__}.{self.name}: the read did not give this field")


class _Info:
    def __init__(self, cls: type, schema: olv.Schema, base: _Info | None = None, case_of: _Info | None = None) -> None:
        self.cls = cls
        #: The class that declares the node: ``cls``, or what ``cls`` is a projection or a case of.
        self.base: type = base.cls if base is not None else case_of.cls if case_of is not None else cls
        node = olv._node(self.base)
        self.node = node
        self.name = node.name
        self.path = olv._path(self.base)
        self.projection = base is not None
        #: Whether ``rows`` rules of the profile apply to the type, as the catalog says (1.4).
        self.rows = False
        #: Whether the class is still to be checked against the profile, at its first use.
        self.pending = False
        self.fields: dict[str, _Field] = {}
        self.children: dict[str, type] = {}
        self.version: str | None = None
        self.conditions = {k: v for k, v in self.base.__dict__.items() if isinstance(v, olv._Condition)}
        self.indexes = {i.name: i for i in schema.indexes if i.on in (self.base, cls)}
        #: Variants (1.5): the info of the base, of a case class; the cases by member and the
        #: fallback, of the base; the members a case class stands for.
        self.case_of = case_of
        self.cases: dict[str, _Info] = {}
        self.fallback: _Info | None = None
        self.members: tuple[str, ...] = ()
        self.disc: str | None = None if base is not None else node.discriminator
        declared: set[str] = set()
        for m in olv._members(cls):
            md: Mapping[str, Any] = m.mark or {}
            if md.get("discriminator"):
                continue
            elif md.get("children"):
                self.children[m.name] = get_args(m.hint)[0]
            elif md.get("version"):
                self.version = m.name
            elif md:
                hint, optional = olv._unwrap_optional(m.hint)
                of = None if base is None else base.fields.get(m.name)
                if base is not None and of is None:
                    raise olv.SchemaError(f"{cls.__name__}.{m.name}: not a field of {base.cls.__name__}")
                t = of.type if of is not None else olv._type_of(cls, m)
                dec, enc = _codec(t, hint, f"{cls.__name__}.{m.name}")
                key = of.key if of is not None else bool(md.get("key"))
                optional = of.optional if of is not None else optional or bool(md.get("optional"))
                self.fields[m.name] = _Field(m.name, key, optional, t, dec, enc)
                declared.add(m.name)
        if self.disc is not None:
            kind = olv._discriminator_type(node)
            self.fields[self.disc] = _Field(self.disc, False, False, kind, _same, self._member)
            declared.add(self.disc)
        #: The key parts of the node, in the order of the schema, whether ``cls`` declares them or not.
        self.keys: _List[_Field] = base.keys if base is not None else [f for f in self.fields.values() if f.key]
        self.declared = declared
        self.pydantic = olv._is_pydantic(cls)
        self.frozen: bool = bool(
            cast(Any, cls).model_config.get("frozen") if self.pydantic else cast(Any, cls).__dataclass_params__.frozen
        )

    def _member(self, value: Any) -> Any:
        """The discriminator as it is sent: one of the members the class stands for."""
        if self.members and value not in self.members:
            raise TypeError(f"{self.cls.__name__}.{self.disc}: {value!r} is not one of {', '.join(self.members)}")
        return value

    def new(self) -> Any:
        """An object of the class, with no constructor and no validator run."""
        cls: Any = self.cls
        if not self.pydantic:
            return object.__new__(cls)
        obj: Any = cls.__new__(cls)
        private = {k: v.get_default() for k, v in cls.__private_attributes__.items()}
        object.__setattr__(obj, "__dict__", {})
        object.__setattr__(obj, "__pydantic_fields_set__", set(self.fields))
        object.__setattr__(obj, "__pydantic_extra__", None)
        object.__setattr__(obj, "__pydantic_private__", private or None)
        return obj

    def not_given(self, name: str) -> None:
        if not isinstance(self.cls.__dict__.get(name), _Unloaded):
            default = self.cls.__dict__.get(name, dataclasses.MISSING)
            if default is dataclasses.MISSING and "__slots__" in self.cls.__dict__:
                return  # an unset slot raises by itself
            type.__setattr__(self.cls, name, _Unloaded(name, None if default is dataclasses.MISSING else default))


def _same(value: Any) -> Any:
    return value


class OtherCase(Exception):
    """A read through the repository of one case found a node of another (1.5)."""

    def __init__(self, path: str, asked: type, member: str) -> None:
        super().__init__(f"{path}: asked for a {asked.__name__}, the node is of case {member}")
        self.path, self.asked, self.member = path, asked, member


# ---- addresses and state ----


class Address(Generic[T]):
    """The chain of types and keys from the root: ``db.ref(Customer, "C1").child(Order, "o-1")``."""

    __slots__ = ("_db", "_info", "_keys", "_parent", "_twin", "path")

    def __init__(
        self, db: EntityDb, info: _Info, keys: tuple[Any, ...], parent: Address[Any] | None, twin: str | None = None
    ) -> None:
        # twin: which of the nodes with this key (a child that is not ``unique``, or has no key), as the
        # server's paths write it after "~"; None where the key alone names the node.
        self._db, self._keys, self._parent, self._twin = db, keys, parent, twin
        self._info = info.case_of or info  # a case's address is the node's
        texts: list[str] = []
        for f, k in zip(info.keys, keys, strict=True):
            j = f.encode(k)
            if j == "":
                detail = f"{info.name}: a key part is not empty"
                raise InvalidRequestError(400, {"type": "invalid-request", "detail": detail})
            texts.append(encode_key_part(j if isinstance(j, str) else json.dumps(j)))
        level = ",".join(texts) + ("" if twin is None else f"~{twin}")
        own = f"{info.name}/{level}" if level else info.name  # no key, not yet inserted: no level
        self.path: str = own if parent is None else f"{parent.path}/{own}"

    def _key_text(self) -> str:
        """The keys alone, level by level, as a stored reference holds them."""
        return "/".join(self.path.split("/")[1::2])

    def child(self, cls: type[C], key: Any) -> Address[C]:
        """Address of a child node of class ``cls`` under this parent.

        Raises ``TypeError`` if ``cls`` is not a direct child of this address's node type or if
        ``key`` has the wrong number of parts.
        """
        info = self._db._info(cls)
        if info.node.parent is not self._info.base:
            raise TypeError(f"{cls.__name__} is not a child of {self._info.cls.__name__}")
        return Address(self._db, info, _key_parts(info, key), self)

    def __eq__(self, other: object) -> bool:
        return isinstance(other, Address) and other.path == self.path

    def __hash__(self) -> int:
        return hash(("Address", self.path))

    def __repr__(self) -> str:
        return f"Address({self.path!r})"


def _need_ordinals(address: Address[Any] | None) -> None:
    """A child's path names each node above it: one that may share its key, or has none, by the
    ordinal the server gave it, which an insert not yet committed does not have."""
    while address is not None:
        node = address._info.node
        twins = not address._info.keys or (node.duplicate if node.parent is None else not node.unique)
        if twins and address._twin is None:
            name = address._info.name
            cure = f"mark {name} unique if its key identifies it, or " if address._info.keys else ""
            raise TypeError(
                f"{address.path}: {name} is not unique, so which {name} this is, is known only from the server: "
                f"a child cannot be inserted below one inserted in the same transaction; {cure}"
                "insert the child after the transaction has committed"
            )
        address = address._parent


def _key_parts(info: _Info, key: Any) -> tuple[Any, ...]:
    parts: tuple[Any, ...] = key if isinstance(key, tuple) else (key,)
    if len(parts) != len(info.keys):
        raise TypeError(f"{info.cls.__name__}: its key has {len(info.keys)} part(s), not {len(parts)}")
    return parts


@dataclasses.dataclass
class _State:
    db: EntityDb
    address: Address[Any]
    version: Version | None
    loaded: dict[str, Any]  # wire values at the load, of the fields the read gave
    stale: bool = False
    txn: Tx | None = None  # the attempt that read it, until that attempt committed
    info: _Info | None = None  # the class of the object: a case's, else the address's


_STATES: dict[int, tuple[weakref.ref[Any], _State]] = {}


def _state(obj: Any) -> _State | None:
    entry = _STATES.get(id(obj))
    return entry[1] if entry is not None and entry[0]() is obj else None


def _track(obj: Any, state: _State) -> None:
    key = id(obj)

    def gone(_: Any, key: int = key, states: dict[int, Any] = _STATES) -> None:
        states.pop(key, None)  # ``states`` is bound here: the module may be gone at exit

    try:
        ref = weakref.ref(obj, gone)
    except TypeError:
        raise TypeError(f"{type(obj).__name__}: an entity with __slots__ needs weakref_slot=True") from None
    _STATES[key] = (ref, state)


# ---- conditions (7) ----


class _Cond:
    def __init__(self, wire: dict[str, Any]) -> None:
        self.wire = wire

    def __and__(self, other: _Cond) -> _Cond:
        return _Cond({"and": [self.wire, _cond(other).wire]})

    def __or__(self, other: _Cond) -> _Cond:
        return _Cond({"or": [self.wire, _cond(other).wire]})

    def _negated(self) -> _Cond:
        return _Cond({"not": self.wire})

    def __bool__(self) -> NoReturn:
        raise TypeError("a condition has no truth value: join with & | and olv.not_, not with and, or, not or a chain")


class _Handle:
    def __init__(self, field: _Field) -> None:
        self.field = field

    def _compare(self, op: str, other: Any) -> _Cond:
        if self.field.key:
            raise TypeError(f"{self.field.name} is a key: a condition is on fields")
        return _Cond({self.field.name: {op: None if other is None else self.field.encode(other)}})

    def __eq__(self, other: object) -> Any:
        return self._compare("eq", other)

    def __ne__(self, other: object) -> Any:
        return self._compare("ne", other)

    def __gt__(self, other: Any) -> _Cond:
        return self._compare("gt", other)

    def __ge__(self, other: Any) -> _Cond:
        return self._compare("ge", other)

    def __lt__(self, other: Any) -> _Cond:
        return self._compare("lt", other)

    def __le__(self, other: Any) -> _Cond:
        return self._compare("le", other)

    def _is_absent(self) -> _Cond:
        return self._compare("eq", None)

    def __bool__(self) -> NoReturn:
        raise TypeError("a field has no truth value in a condition")

    __hash__ = None  # type: ignore[assignment]


@dataclasses.dataclass(frozen=True)
class _ChildHandle:
    attribute: str
    cls: type


class _Proxy:
    """What a field lambda gets: the fields, the collections and the declared conditions, by name."""

    def __init__(self, info: _Info) -> None:
        object.__setattr__(self, "_info", info)

    def __getattr__(self, name: str) -> Any:
        info: _Info = self.__dict__["_info"]
        if name in info.fields:
            return _Handle(info.fields[name])
        if name in info.children:
            return _ChildHandle(name, info.children[name])
        if name in info.conditions:
            return info.conditions[name]
        raise AttributeError(f"{info.cls.__name__} has no field, collection or condition {name!r}")


def _cond(x: Any) -> _Cond:
    if not isinstance(x, _Cond):
        raise TypeError(f"not a condition of fields: {x!r}")
    return x


def _text(f: _Field, value: Any) -> str:
    """The text of a key or index part."""
    wire = f.encode(value)
    return wire if isinstance(wire, str) else json.dumps(wire)


def _named(info: _Info, member: Callable[[Any], Any]) -> _Field:
    h = member(_Proxy(info))
    if not isinstance(h, _Handle):
        raise TypeError("name one field: lambda c: c.<field>")
    return h.field


# ---- receipts (3.1) ----


class Receipt(Generic[T]):
    """What a write answers. A receipt of a write in a transaction is filled when it commits."""

    def __init__(self, address: Address[T]) -> None:
        self.address = address
        self._done = False
        self._version: Version | None = None
        self._outcome = Outcome("")
        self._replayed = False
        self._value: T | None = None
        self._unreadable: Exception | None = None  # the write is committed; ``value`` raises this

    def _filled(self) -> None:
        if not self._done:
            raise NotLoaded("the transaction of this write has not committed")

    @property
    def version(self) -> Version | None:
        """Commit version assigned to the write, or ``None`` if the server did not report one.

        Raises :class:`NotLoaded` if read before the enclosing transaction commits.
        """
        self._filled()
        return self._version

    @property
    def outcome(self) -> Outcome:
        """Server outcome for this write (such as ``inserted``, ``updated``, or ``deleted``).

        Raises :class:`NotLoaded` if read before the enclosing transaction commits.
        """
        self._filled()
        return self._outcome

    @property
    def replayed(self) -> bool:
        """``True`` when the server replayed a previously committed idempotent write.

        Raises :class:`NotLoaded` if read before the enclosing transaction commits.
        """
        self._filled()
        return self._replayed

    @property
    def value(self) -> T | None:
        """The node as the write left it, when the server returned it whole. A node that was returned
        and cannot be read raises here, not from the commit: the write is done."""
        self._filled()
        if self._unreadable is not None:
            raise _committed_unreadable(self._unreadable, self._version)
        return self._value


@dataclasses.dataclass(frozen=True)
class TxnResult:
    """The stored result of a write made under an idempotency key (5.5): one receipt for each stored
    write, in order, each ``replayed``. A transaction's ``unchanged``, ``check`` and ``read`` have none."""

    version: Version | None
    receipts: list[Receipt[Any]]


class AlreadyCommitted(Exception):
    """``run_txn`` under a key whose result is stored: ``work`` was not run. After a restart this is the
    success path, and ``result`` says what was committed."""

    def __init__(self, key: str, result: TxnResult) -> None:
        super().__init__(f"the transaction under the idempotency key {key!r} has committed")
        self.key, self.result = key, result


@dataclasses.dataclass
class _Write:
    """One queued write or condition: its wire operation and what to do once it is committed."""

    wire: dict[str, Any]
    address: Address[Any]
    receipt: Receipt[Any]
    obj: Any = None  # the object to refresh
    old: Any = None  # ``update``: the object that is stale after it
    by_field: bool = False  # the check of ``save_by_field``: a refusal is a concurrent write
    last: bool = False  # ``require`` of an ``after`` condition: judged when every write is in
    raises: type[Exception] | None = None  # ``check(..., raises=)``


# ---- listings (8) ----


@dataclasses.dataclass(frozen=True)
class Page(Generic[T]):
    """One page of a listing."""

    items: list[T]
    #: Where the listing goes on (``after``); None after the last page. A page may hold no item and
    #: still have one.
    cursor: Cursor | None
    #: Whether everything this listing read up to and including this page came from one state.
    one_state: bool
    version: Version

    @property
    def has_more(self) -> bool:
        """``True`` when another page may follow (``cursor is not None``)."""
        return self.cursor is not None


@dataclasses.dataclass(frozen=True)
class _Range:
    """What a ``list_by`` listing reads: an index, the equal parts of its key and the part a bound is of."""

    name: str
    key: str
    last: _Field | None


class Listing(Generic[T]):
    """Entities of one type, read page by page as they are iterated. The options are those of an
    ``sdk-dsl.md`` 3.2 listing; each returns a new listing.

    >>> import dataclasses, os
    >>> from oliviadb import OliviaDbClient, schema as olv
    >>> @olv.aggregate()
    ... @dataclasses.dataclass
    ... class Shelf:
    ...     id: str = olv.key("string(16)")
    ...     label: str = olv.field(1, "string(40)")
    ...     count: int = olv.field(2, "int32")
    >>> with OliviaDbClient(os.environ["OLIVIADB_SERVER_URL"], api_key=os.environ["OLIVIADB_API_KEY"]) as c:
    ...     db = EntityDb.open(c, olv.Schema("sdk", 1, Shelf))
    ...     _ = db.insert(Shelf("doc-list-a", "A", 1))
    ...     _ = db.insert(Shelf("doc-list-b", "B", 2))
    ...     page = db.repository(Shelf).list().from_("doc-list-a").to("doc-list-b").descending().limit(10).page()
    ...     ids = [s.id for s in page.items]
    ...     _ = db.delete(db.ref(Shelf, "doc-list-a"))
    ...     _ = db.delete(db.ref(Shelf, "doc-list-b"))
    ...     (ids, page.has_more)
    (['doc-list-b', 'doc-list-a'], False)
    """

    def __init__(
        self, db: EntityDb, info: _Info, parent: Address[Any] | None, txn: Tx | None, index: _Range | None = None
    ) -> None:
        self._db, self._info, self._parent, self._txn, self._index = db, info, parent, txn, index
        self._from: str | None = None
        self._to: str | None = None
        self._after: Cursor | None = None
        self._limit: int | None = None
        self._desc = False
        self._where: dict[str, Any] | None = None
        self._as_of: str | None = None
        self._required = False
        if info.case_of is not None and info.members and index is None:
            disc = str(info.disc)
            any_of = [{disc: {"eq": m}} for m in info.members]
            self._where = any_of[0] if len(any_of) == 1 else {"or": any_of}

    def _but(self, **changes: Any) -> Listing[T]:
        new = copy.copy(self)
        new.__dict__.update(changes)
        return new

    def _bound(self, key: Any) -> str:
        parts: tuple[Any, ...] = key if isinstance(key, tuple) else (key,)
        fields: _List[_Field]
        if self._index is not None:
            if self._index.last is None:
                raise TypeError("from and to are of an index's last part: give the values of all but that one")
            fields = [self._index.last]
        else:
            fields = self._info.keys
        if not fields:
            raise TypeError(f"{self._info.cls.__name__} has no key: its listing has no from or to")
        if not 1 <= len(parts) <= len(fields):
            raise TypeError(f"a bound names 1 to {len(fields)} leading part(s) of the key, not {len(parts)}")
        return ",".join(encode_key_part(_text(f, v)) for f, v in zip(fields, parts, strict=False))

    def from_(self, key: Any) -> Listing[T]:
        """Starts at this key, or these leading parts of it (inclusive): the lower end, in either order."""
        return self._but(_from=self._bound(key))

    def to(self, key: Any) -> Listing[T]:
        """Ends at this key, or these leading parts of it (inclusive)."""
        return self._but(_to=self._bound(key))

    def after(self, cursor: Cursor) -> Listing[T]:
        """Goes on behind a page's ``cursor``."""
        return self._but(_after=cursor)

    def limit(self, n: int) -> Listing[T]:
        """The most items of one page."""
        return self._but(_limit=n)

    def descending(self) -> Listing[T]:
        """Reverse key order."""
        if self._index is not None:
            raise ValueError("a listing by an index has no descending order")
        return self._but(_desc=True)

    def where(self, condition: Callable[[T], object]) -> Listing[T]:
        """Only the entities the condition on fields holds for."""
        wire = _cond(condition(cast(T, _Proxy(self._info.case_of or self._info)))).wire
        if self._where is not None:
            wire = {"and": [self._where, wire]}
        return self._but(_where=wire)

    def as_of(self, version: Version | datetime.datetime) -> Listing[T]:
        """The state at a version or a moment (the profile must say ``as_of allowed``)."""
        self._outside_a_run("as_of")
        return self._but(_as_of=str(version) if isinstance(version, Version) else as_of_text(version))

    def snapshot(self, snapshot: Literal["required", "any"]) -> Listing[T]:
        """``"required"``: all pages from one state, or the server's refusal (the profile does not say
        ``as_of allowed``). ``"any"``, the default: such a profile is read over the data as they change."""
        self._outside_a_run("snapshot")
        if snapshot not in ("required", "any"):
            raise ValueError(f'snapshot is "required" or "any", not {snapshot!r}')
        return self._but(_required=snapshot == "required")

    def _outside_a_run(self, option: str) -> None:
        if self._txn is not None:
            raise TypeError(f"a transaction's listing has no {option}")

    @property
    def _head(self) -> str:
        return self._info.name if self._parent is None else f"{self._parent.path}/{self._info.name}"

    def _identity(self) -> tuple[str | None, ...]:
        """What a cursor is bound to: the parent, the node, the index and its values, the bounds,
        the order and the condition."""
        index, key = (None, None) if self._index is None else (self._index.name, self._index.key)
        where = None if self._where is None else json.dumps(self._where, separators=(",", ":"), ensure_ascii=False)
        return (self._head, index, key, self._from, self._to, "desc" if self._desc else "asc", where)

    def page(self) -> Page[T]:
        """One page."""
        if self._txn is not None:
            self._txn._may_read()
        after, pinned, one_state = "", self._as_of, True
        if self._after is not None:
            found = self._after._read(self._identity())
            if found is None:
                raise InvalidCursorError(_NOT_A_CURSOR)
            version, after = found
            pinned = pinned or version or None
            if pinned is None:
                if self._required:
                    raise InvalidCursorError("the cursor carries no state: it is of a listing read without one")
                one_state = False
        q: dict[str, str] = {}
        for name, value in (
            ("from", self._from),
            ("to", self._to),
            ("after", after or None),
            ("limit", None if self._limit is None else str(self._limit)),
            ("order", "desc" if self._desc else None),
            ("where", None if self._where is None else json.dumps(self._where, separators=(",", ":"))),
            ("key", None if self._index is None else self._index.key or None),
            ("as_of", pinned),
        ):
            if value is not None:
                q[name] = value
        path = f"/v1/aggregates/{self._head}" if self._index is None else f"/v1/lookup/{self._index.name}"

        def read() -> dict[str, Any]:
            query = "&".join(f"{k}={quote(v, safe='')}" for k, v in q.items())
            return self._db._request("GET", path + (f"?{query}" if query else ""))

        fell_back = False
        try:
            answer = read()
        except OliviaDbError as e:
            if pinned is None or self._as_of is not None or self._required or not e.refuses_as_of:
                raise
            # The profile does not allow as_of: the pages are read as the data are then.
            del q["as_of"]
            fell_back, one_state = True, False
            answer = read()
        shown = str(answer.get("version", ""))
        # The state the next page is read at: none after a fall back, or behind a cursor without one.
        state = "" if fell_back else pinned or ("" if self._after is not None else shown)
        if self._index is None:
            if self._txn is not None:
                self._txn._listed(self._parent, shown)
            nodes = answer.get("nodes", [])
            items = [
                self._db._build(self._info, self._db._address_of(self._info, n, self._parent), n, shown, self._txn)
                for n in nodes
            ]
        else:
            items, same = self._hits(answer.get("results", []), state, shown)
            one_state = one_state and same
        if self._info.case_of is not None:
            items = [x for x in items if isinstance(x, self._info.cls)]
        following = answer.get("next")
        cursor = None if not following else Cursor._of(self._identity(), state, str(following))
        return Page(items, cursor, one_state, Version.parse(shown))

    def _hits(self, hits: Sequence[Mapping[str, Any]], state: str, shown: str) -> tuple[_List[T], bool]:
        """The entities of an index's hits, and whether they are of the listing's state."""
        db, info, txn = self._db, self._info, self._txn
        if info.node.parent is None:
            return [db._build(info, db._address_of(info, h["root"], None), h["root"], shown, txn) for h in hits], True
        addresses = [db._parse(h["path"]) for h in hits]
        items: _List[T] = []
        same = True
        for start in range(0, len(addresses), _GET_ALL):
            chunk = addresses[start : start + _GET_ALL]
            paths = [a.path for a in chunk]
            try:
                results, version = db._batch(paths, state or None)
            except OliviaDbError as e:
                if not state or self._as_of is not None or self._required or not e.refuses_as_of:
                    raise
                results, version = db._batch(paths)
                same = False
            for a, r in zip(chunk, results, strict=True):
                if r["status"] != 404:  # deleted since the index was read
                    items.append(db._build(info, a, r["node"], version, txn))
        return items, same

    def __iter__(self) -> Iterator[T]:
        listing = self
        while True:
            page = listing.page()
            yield from page.items
            if page.cursor is None:
                return
            listing = listing.after(page.cursor)


# ---- repositories (3) ----


class Repository(Generic[T]):
    """The reads of one class. The application's repository class holds or extends one.

    >>> import dataclasses, os
    >>> from oliviadb import OliviaDbClient, schema as olv
    >>> @olv.aggregate()
    ... @dataclasses.dataclass
    ... class Shelf:
    ...     id: str = olv.key("string(16)")
    ...     label: str = olv.field(1, "string(40)")
    ...     count: int = olv.field(2, "int32")
    >>> with OliviaDbClient(os.environ["OLIVIADB_SERVER_URL"], api_key=os.environ["OLIVIADB_API_KEY"]) as c:
    ...     db = EntityDb.open(c, olv.Schema("sdk", 1, Shelf))
    ...     repo = db.repository(Shelf)
    ...     addr = db.ref(Shelf, "doc-repo-1")
    ...     _ = db.insert(Shelf("doc-repo-1", "History", 3))
    ...     found = repo.find(addr)
    ...     got = repo.get(addr)
    ...     batch = repo.get_all([addr])
    ...     _ = db.delete(got)
    ...     (found is not None, got.label, len(batch))
    (True, 'History', 1)
    """

    def __init__(self, db: EntityDb, cls: type[T]) -> None:
        self._db = db
        self._info = db._info(cls)

    def _own(self, address: Address[T] | Ref[T]) -> Address[T]:
        a = self._db._resolve(address)
        if a._info.cls is not (self._info.case_of or self._info).cls:
            raise TypeError(f"an address of {a._info.cls.__name__}, not of {self._info.cls.__name__}")
        return a

    def _ours(self, obj: Any, address: Address[Any]) -> Any:
        """``obj``, which a repository of a case gives only when it is of that case."""
        if obj is not None and self._info.case_of is not None and not isinstance(obj, self._info.cls):
            raise OtherCase(address.path, self._info.cls, str(getattr(obj, str(self._info.disc))))
        return obj

    def find(self, address: Address[T] | Ref[T]) -> T | None:
        """Read the node at ``address``, returning ``None`` when absent.

        Raises ``TypeError`` if ``address`` belongs to another node type.
        """
        a = self._own(address)
        return cast("T | None", self._ours(self._db._read(a, None, None), a))

    def get(self, address: Address[T] | Ref[T], fetch: Callable[[T], Sequence[Children[Any]]] | None = None) -> T:
        """Read the node at ``address``, optionally fetching declared child collections via ``fetch``.

        Raises :class:`NotFoundError` (404) when the node does not exist.
        """
        a = self._own(address)
        v = self._ours(self._db._read(a, fetch, None), a)
        return cast(T, v) if v is not None else self._db._missing(a)

    def get_all(self, addresses: Sequence[Address[T] | Ref[T]]) -> _List[T]:
        """Batch-read all ``addresses`` in order (100 paths per request).

        Raises :class:`NotFoundError` (404) if any requested node is absent.
        """
        own = [self._own(a) for a in addresses]
        return [self._ours(v, a) for v, a in zip(self._db._get_all(own, None), own, strict=True)]

    def list(self, parent: Address[Any] | Any | None = None) -> Listing[T]:
        """Start a :class:`Listing` of this repository's nodes (pass ``parent`` for a child type,
        or ``None`` for a root aggregate). Raises ``TypeError`` on a parent mismatch."""
        p = None if parent is None else self._db._resolve(parent)
        if self._info.node.parent is not (None if p is None else p._info.base):
            raise TypeError(f"list of {self._info.cls.__name__}: give the address of its parent, or none for a root")
        return Listing(self._db, self._info, p, None)

    def find_by(self, fields: Any, values: Any) -> T | None:
        """By a unique index, named by its fields in order, and all its values."""
        return cast("T | None", self._db._find_by(self._info, fields, values, None))

    def list_by(self, fields: Any, values: Any = ()) -> Listing[T]:
        """By an index that is not unique: equal values for all its parts, or for all but the last."""
        return self._db._list_by(self._info, fields, values, None)


# ---- the handle ----


class EntityDb:
    """Reads and writes the application's own classes. Thread-safe over one shared client.

    >>> import dataclasses, os
    >>> from oliviadb import OliviaDbClient, schema as olv
    >>> @olv.aggregate()
    ... @dataclasses.dataclass
    ... class Shelf:
    ...     id: str = olv.key("string(16)")
    ...     label: str = olv.field(1, "string(40)")
    ...     count: int = olv.field(2, "int32")
    >>> with OliviaDbClient(os.environ["OLIVIADB_SERVER_URL"], api_key=os.environ["OLIVIADB_API_KEY"]) as c:
    ...     db = EntityDb.open(c, olv.Schema("sdk", 1, Shelf))
    ...     addr = db.ref(Shelf, "doc-model-1")
    ...     _ = db.insert(Shelf("doc-model-1", "Fiction", 1))
    ...     got = db.repository(Shelf).get(addr)
    ...     _ = db.delete(got)
    ...     (got.label, got.count)
    ('Fiction', 1)
    """

    def __init__(self, client: OliviaDbClient, schema: olv.Schema) -> None:
        self._client = client
        self._schema = schema
        self._infos: dict[type, _Info] = {c: _Info(c, schema) for c in schema.classes}
        for info in list(self._infos.values()):
            self._add_cases(info, schema)
        self._keyed = True  # until the server says the profile keeps no result for a key
        #: ``(aggregate, type)`` to the type as the data catalog shows it to this key (1.4); empty
        #: where the catalog says nothing about the profile.
        self._types: dict[tuple[str, str], Mapping[str, Any]] = {}

    def _add_cases(self, root: _Info, schema: olv.Schema) -> None:
        for case_cls, members in root.node.cases if root.disc else ():
            info = _Info(case_cls, schema, case_of=root)
            info.members = tuple(members)
            self._infos[case_cls] = info
            root.cases.update(dict.fromkeys(members, info))
        if root.disc and root.node.fallback is not None:
            root.fallback = self._infos[root.node.fallback] = _Info(root.node.fallback, schema, case_of=root)

    def _concrete(self, root: _Info, fields: Mapping[str, Any], path: str) -> _Info:
        """The info of the class a node of a type with cases is built as."""
        disc = str(root.disc)
        member = fields.get(disc)
        if member is None:
            raise olv.SchemaError(
                f"{root.cls.__name__}.{disc}: this key's profile does not show it, so {path} has no class"
            )
        info = root.cases.get(member, root.fallback)
        if info is None:
            raise olv.SchemaError(
                f"{path}: {root.name}.{disc} is {member!r}, which has no case class and no unknown_case"
            )
        return info

    @classmethod
    def open(cls, client: OliviaDbClient, schema: olv.Schema) -> EntityDb:
        """Checks the classes against the deployed schema, the server's capabilities and what the
        key's profile reads and writes: a class with a field that the profile neither reads nor
        writes, or one that cannot hold the mask the profile shows, is :class:`~oliviadb.schema.SchemaError`."""
        db = cls(client, schema)
        features = db._request("GET", "/v1/capabilities").get("features", [])
        missing = [c for c in _CAPABILITIES if c not in features]
        if missing:
            raise OliviaDbError(0, {"detail": f"the server lacks {', '.join(missing)}"})
        db._check_schema("catalog.fields" in features)
        return db

    def _check_schema(self, says_fields: bool) -> None:
        try:
            catalog = self._request("GET", "/v1/data/catalog")
        except OliviaDbError as e:
            if e.status != 403:
                raise
            LOG.warning("EntityDb.open: the classes are not checked: the key may not read the data catalog (%s)", e)
            return
        if says_fields:
            self._keyed = "idempotency_keep" in catalog
            self._types = {(a["name"], t["name"]): t for a in catalog.get("aggregates", []) for t in a.get("types", [])}
            for info in list(self._infos.values()):
                # A class that has a projection is the way such a key reads the node: the class
                # itself is checked when it is used, so that the projection still opens.
                if "__olv_projected__" in info.cls.__dict__:
                    info.pending = True
                else:
                    self._check_rights(info)
        else:
            LOG.warning(
                "EntityDb.open: the fields are not checked against the key's profile: "
                "the server has no capability catalog.fields"
            )
        layouts = {
            (a["name"], t["name"]): t["layout"] for a in catalog.get("aggregates", []) for t in a.get("types", [])
        }
        wrong: _List[str] = []
        for info in list(self._infos.values()):
            parts = info.path.split("/")
            layout = layouts.get((parts[0], parts[-1]))
            if layout is None:
                continue  # the catalog lists what the profile reads
            entry = self._types.get((parts[0], parts[-1]))
            if entry is not None and "fields" not in entry:
                continue  # the profile only writes the type: its layout is not the key's to read
            try:
                deployed = self._request("GET", "/v1/layouts/" + quote(layout, safe=""))
            except OliviaDbError as e:
                if e.status != 404:
                    raise
                continue  # the same from a server whose catalog does not say it
            types = {f["name"]: f["type"] for f in deployed.get("fields", [])}
            for f in info.fields.values():
                if f.key or (info.case_of is not None and f.name not in info.case_of.fields):
                    continue
                if f.name not in types:
                    if "" in types:
                        continue  # the server names no field the profile does not show
                    wrong.append(f"{info.path}.{f.name} is not in the deployed schema")
                elif _base_type(types[f.name]) != _base_type(f.type):
                    wrong.append(f"{info.path}.{f.name} is {types[f.name]} on the server, {f.type} in the class")
        if wrong:
            raise olv.SchemaError("; ".join(wrong))

    def _check_rights(self, info: _Info) -> None:
        """What the key's profile reads and writes of the class (1.4)."""
        parts = info.path.split("/")
        entry = self._types.get((parts[0], parts[-1]))
        if entry is None:
            return  # the profile does not have the type: the server answers each call
        info.rows = bool(entry.get("rows"))
        if "fields" not in entry:
            return  # the profile only writes the type: the server refuses what no grant names
        known = {*entry["fields"], *entry.get("writable", ())}
        hidden = [
            f"{info.cls.__name__}.{f.name}: this key's profile does not show it, or the schema does not have it"
            for f in info.fields.values()
            if f.name not in known
        ]
        if hidden:
            raise olv.SchemaError("; ".join(hidden))
        masked = [
            f"{info.cls.__name__}.{f.name}: this key's profile shows it masked and {f.type} cannot hold the mask"
            for f in info.fields.values()
            if f.name in entry.get("masked", ()) and _base_type(f.type) != "string"
        ]
        if masked:
            raise olv.SchemaError("; ".join(masked))

    # -- names --

    def _info(self, cls: type) -> _Info:
        info = self._infos.get(cls)
        if info is None and "__olv_projection__" in cls.__dict__:
            of: type = cls.__dict__["__olv_projection__"]
            info = _Info(cls, self._schema, self._infos.get(of) or self._info(of))
            self._check_rights(info)
            self._infos[cls] = info
        if info is None:
            raise TypeError(f"{cls.__name__} is not a class of this schema")
        if info.pending:
            self._check_rights(info)
            info.pending = False
        return info

    def repository(self, cls: type[T]) -> Repository[T]:
        """Return a :class:`Repository` for reading and listing nodes of class ``cls``."""
        return Repository(self, cls)

    def ref(self, cls: type[T], key: Any) -> Address[T]:
        """Build the :class:`Address` of a root aggregate ``cls`` with ``key`` (a single value or a
        tuple for composite keys). Raises ``TypeError`` if ``cls`` is a child type."""
        info = self._info(cls)
        if info.node.parent is not None:
            raise TypeError(f"{cls.__name__} is a child: db.ref(Root, key).child({cls.__name__}, key)")
        return Address(self, info, _key_parts(info, key), None)

    def _resolve(self, target: Any) -> Address[Any]:
        """An address of an address, a stored reference or a tracked entity."""
        if isinstance(target, Address):
            return target
        if isinstance(target, Ref):
            r: Ref[Any] = target
            names = self._info(r._cls).path.split("/")
            return self._parse("/".join(f"{n}/{k}" for n, k in zip(names, r.keys.split("/"), strict=True)))
        state = _state(target)
        if state is None or state.db is not self:
            raise StaleEntity(f"this EntityDb did not read or insert this {type(target).__name__}")
        return state.address

    def _parse(self, path: str) -> Address[Any]:
        from .v2 import decode_key_part

        parts = path.split("/")
        address: Address[Any] | None = None
        for name, key in zip(parts[::2], parts[1::2], strict=True):
            above = None if address is None else address._info.base
            info = next(
                (
                    i
                    for i in self._infos.values()
                    if i.name == name and i.node.parent is above and not i.projection and i.case_of is None
                ),
                None,
            )
            if info is None:
                raise TypeError(f"{path}: no class of this schema for {name}")
            text, tilde, twin = key.partition("~")
            texts = text.split(",") if info.keys else []
            values = tuple(f.decode(decode_key_part(t)) for f, t in zip(info.keys, texts, strict=True))
            address = Address(self, info, values, address, twin if tilde else None)
        assert address is not None
        return address

    def _address_of(self, info: _Info, node: Mapping[str, Any], parent: Address[Any] | None) -> Address[Any]:
        key = node.get("key", {})
        return Address(self, info, tuple(f.decode(key[f.name]) for f in info.keys), parent, key.get("~"))

    # -- transport --

    def _request(
        self,
        method: str,
        path: str,
        body: dict[str, Any] | None = None,
        headers: dict[str, str] | None = None,
        resend: bool | None = None,
    ) -> dict[str, Any]:
        return self._client._request(method, path, body, headers, resend=resend)[1]

    # -- building --

    def _build(self, info: _Info, address: Address[Any], node: Mapping[str, Any], version: str, txn: Tx | None) -> Any:
        """An object of the class, without running ``__init__``, tracked at ``version``; of a type with
        cases, the class of the node's case."""
        root = info.case_of or info
        if root.cases:
            info = self._concrete(root, node.get("fields", {}), address.path)
        obj: Any = info.new()
        state = _State(self, address, None, {}, txn=txn)
        self._fill(info, obj, state, node.get("fields", {}), version)
        for attr, cls in info.children.items():
            collection: Children[Any] = Children()
            child = self._info(cls)
            given = node.get("children", {}).get(child.name)
            if given is not None:
                self._bind(collection, child, address, given, node.get("next", {}), version, txn)
            object.__setattr__(obj, attr, collection)
        _track(obj, state)
        if txn is not None:
            txn._objects.append(obj)
        return obj

    def _bind(
        self,
        collection: Children[Any],
        info: _Info,
        parent: Address[Any],
        nodes: Sequence[Mapping[str, Any]],
        cut: Mapping[str, str],
        version: str,
        txn: Tx | None,
    ) -> None:
        items = [self._build(info, self._address_of(info, n, parent), n, version, txn) for n in nodes]
        rest = cut.get(f"{parent.path}/{info.name}")

        def source() -> Iterator[Any]:
            yield from items
            if rest is None:
                return
            listing: Listing[Any] = Listing(self, info, parent, None)
            if rest:
                listing = listing.after(Cursor._of(listing._identity(), version, rest))
            seen = set() if rest else {_state(i).address.path for i in items}  # type: ignore[union-attr]
            yield from (i for i in listing if _state(i).address.path not in seen)  # type: ignore[union-attr]

        collection._source = source

    def _fill(self, info: _Info, obj: Any, state: _State, fields: Mapping[str, Any], version: str) -> None:
        keys = dict(zip((f.name for f in info.keys), state.address._keys, strict=True))
        state.loaded, state.info = {}, info
        for f in info.fields.values():
            if f.key:
                object.__setattr__(obj, f.name, keys[f.name])
                continue
            # No member at all: the profile does not show the field. ``null``: the node has no value.
            raw = fields.get(f.name)
            if f.name not in fields or (raw is None and not f.optional):
                info.not_given(f.name)
                continue
            try:
                decoded = None if raw is None else f.decode(raw)
                # The discriminator of the unknown case is a member its class does not list.
                state.loaded[f.name] = None if raw is None else raw if f.name == info.disc else f.encode(decoded)
            except (ValueError, KeyError, TypeError, ArithmeticError) as e:
                raise olv.SchemaError(
                    f"{info.cls.__name__}.{f.name} of {state.address.path}: cannot read {raw!r}"
                ) from e
            object.__setattr__(obj, f.name, decoded)
        state.version = Version.parse(version) if version else None
        state.stale = False
        if info.version is not None:
            object.__setattr__(obj, info.version, state.version)

    # -- reading --

    def _missing(self, address: Address[Any], cause: OliviaDbError | None = None) -> NoReturn:
        if cause is None:
            cause = OliviaDbError.of(
                404, {"type": "https://olivia-db.com/problems/not-found", "detail": f"{address.path}: not found"}
            )
        if address._info.rows:
            problem = {**cause.problem, "detail": f"{cause.detail}; the node may be hidden by the profile's row rules"}
            cause = OliviaDbError.of(cause.status, problem)
        declared = address._info.node.not_found
        if declared is not None:
            raise declared(Refusal("not-found", address, None, None, cause)) from cause
        raise cause

    def _plan(self, info: _Info, fetch: Callable[[Any], Sequence[Any]] | None) -> str | None:
        if fetch is None:
            return None
        items: _List[str] = []
        for h in fetch(_Proxy(info)):
            if not isinstance(h, _ChildHandle):
                raise TypeError("fetch names collections: fetch=lambda c: [c.<name>]")
            items.append(self._info(h.cls).name)
        return ",".join(items)

    def _read(self, address: Address[Any], fetch: Callable[[Any], Sequence[Any]] | None, txn: Tx | None) -> Any:
        plan = self._plan(address._info, fetch)
        try:
            node = self._request("GET", f"/v1/aggregates/{address.path}" + (f"?fetch={plan}" if plan else ""))
        except OliviaDbError as e:
            if e.status == 404:
                return None
            raise
        return self._build(address._info, address, node, str(node.get("version", "")), txn)

    def _batch(self, paths: _List[str], as_of: str | None = None) -> tuple[_List[dict[str, Any]], str]:
        body: dict[str, Any] = {"paths": paths} if as_of is None else {"paths": paths, "as_of": as_of}
        answer = self._request("POST", "/v1/aggregates:batchGet", body, resend=True)
        results = answer.get("results", [])
        if len(results) != len(paths):
            raise OliviaDbError(0, {"detail": f"batchGet: {len(results)} results for {len(paths)} paths"})
        for r in results:
            if r.get("status") not in (200, 404):
                problem = r.get("error", {})
                raise OliviaDbError.of(int(r.get("status", 0)), problem)
        return results, str(answer.get("version", ""))

    def _get_all(self, addresses: _List[Address[Any]], txn: Tx | None) -> _List[Any]:
        out: _List[Any] = []
        for start in range(0, len(addresses), _GET_ALL):
            chunk = addresses[start : start + _GET_ALL]
            results, version = self._batch([a.path for a in chunk])
            for a, r in zip(chunk, results, strict=True):
                if r["status"] == 404:
                    self._missing(a)
                out.append(self._build(a._info, a, r["node"], version, txn))
        return out

    def _index(self, info: _Info, fields: Any) -> tuple[olv.Index, _List[_Field]]:
        """The schema's index on the type that has these fields, in this order."""
        members = fields if isinstance(fields, (list, tuple)) else [fields]
        named = [_named(info, m) for m in members]
        names = [f.name for f in named]
        for index in self._schema.indexes:
            if index.name in info.indexes and [x.split()[0] for x in index.fields] == names:
                return index, named
        raise TypeError(f"{info.cls.__name__} has no index on ({', '.join(names)})")

    def _find_by(self, info: _Info, fields: Any, values: Any, txn: Tx | None) -> Any:
        index, parts = self._index(info, fields)
        if not index.unique:
            raise TypeError(f"find_by is by a unique index, and {index.name} is not: use list_by")
        given = values if isinstance(values, (list, tuple)) else [values]
        if len(given) != len(parts):
            raise TypeError(f"{index.name} has {len(parts)} part(s), not {len(given)}")
        key = ",".join(encode_key_part(_text(f, v)) for f, v in zip(parts, given, strict=True))
        return next(iter(Listing[Any](self, info, None, txn, _Range(index.name, key, None))), None)

    def _list_by(self, info: _Info, fields: Any, values: Any, txn: Tx | None) -> Listing[Any]:
        index, parts = self._index(info, fields)
        if index.unique:
            raise TypeError(f"{index.name} is unique: use find_by")
        given = values if isinstance(values, (list, tuple)) else [values]
        if not len(parts) - 1 <= len(given) <= len(parts):
            raise TypeError(f"{index.name}: give equal values for all {len(parts)} part(s), or for all but the last")
        key = ",".join(encode_key_part(_text(f, v)) for f, v in zip(parts, given, strict=False))
        last = parts[-1] if len(given) < len(parts) else None
        return Listing(self, info, None, txn, _Range(index.name, key, last))

    # -- writing --

    def _tracked(self, obj: Any, txn: Tx | None) -> _State:
        state = _state(obj)
        name = type(obj).__name__
        if state is None or state.db is not self:
            raise StaleEntity(f"this EntityDb did not read or insert this {name}: read it first")
        if state.stale:
            raise StaleEntity(f"{state.address.path}: this object is stale, read it again")
        if state.txn is not None and state.txn is not txn:
            raise StaleEntity(f"{state.address.path}: read by a transaction that has not committed")
        return state

    def _writable(self, info: _Info) -> _Info:
        if info.projection:
            raise TypeError(f"{info.cls.__name__} is a projection: it is read only")
        return info

    def _values(self, info: _Info, obj: Any) -> dict[str, Any]:
        """The wire values of a new node: every field the application gave."""
        out: dict[str, Any] = {}
        for f in info.fields.values():
            if not f.key:
                v = getattr(obj, f.name)
                if v is not None:
                    out[f.name] = f.encode(v)
        return out

    def _changes(self, info: _Info, state: _State, obj: Any) -> dict[str, Any]:
        out: dict[str, Any] = {}
        given = getattr(obj, "__dict__", None)
        for f in info.fields.values():
            if f.name not in state.loaded and given is not None and f.name not in given and f.name != info.disc:
                continue
            try:
                v = getattr(obj, f.name)
            except (NotLoaded, AttributeError):
                continue
            wire = None if v is None else v if f.name == info.disc and v == state.loaded.get(f.name) else f.encode(v)
            if f.key:
                if wire != f.encode(state.address._keys[info.keys.index(f)]):
                    raise TypeError(f"{info.cls.__name__}.{f.name}: a key cannot be changed")
            elif f.name not in state.loaded or wire != state.loaded[f.name]:
                out[f.name] = wire
        return out

    def _insert_write(self, parent: Address[Any] | None, entity: Any) -> _Write:
        info = self._writable(self._info(type(entity)))
        if info.cases or (info.case_of is not None and not info.members):
            raise TypeError(f"{info.cls.__name__}: a new node is of one of its case classes")
        if info.node.parent is not (None if parent is None else parent._info.base):
            how = "insert_under(parent, entity)" if info.node.parent is not None else "insert(entity)"
            raise TypeError(f"{info.cls.__name__}: use {how}")
        _need_ordinals(parent)
        address: Address[Any] = Address(self, info, tuple(getattr(entity, f.name) for f in info.keys), parent)
        wire = {"op": "insert", "path": address.path, "fields": self._values(info, entity), "returning": True}
        return _Write(wire, address, Receipt(address), entity)

    def _update_write(
        self, before: Any, after: Any, txn: Tx | None, by_field: bool
    ) -> tuple[_State, list[dict[str, Any]], _Write | None]:
        """The guard or checks, and the update, of the difference between two values (none: nothing
        changed)."""
        state = self._tracked(before, txn)
        info = self._writable(state.info or state.address._info)
        if type(after) is not info.cls:
            raise TypeError(f"update: {type(after).__name__} is not {info.cls.__name__}")
        changed = self._changes(info, state, after)
        if info.disc in changed:
            raise TypeError(f"{state.address.path}: a save never changes the case, use change_case(loaded, new)")
        if not changed:
            return state, [], None
        path = state.address.path
        checks: _List[dict[str, Any]] = []
        if by_field:
            where: dict[str, Any] = {}
            for name in changed:
                if name not in state.loaded:
                    raise StaleEntity(f"{path}: {name} was not read, so it cannot be checked")
                where[name] = {"eq": state.loaded[name]}
            checks = [{"op": "check", "path": path, "where": where}]
        wire = {"op": "update", "path": path, "fields": changed, "returning": True}
        old = None if after is before else before
        return state, checks, _Write(wire, state.address, Receipt(state.address), after, old)

    def _since(self, path: str, version: Version | str) -> dict[str, Any]:
        """The guard of an ``if_version``: the node has not been written since the version."""
        return {"op": "unchanged", "path": path, "since": str(Version.parse(str(version)))}

    def _save(self, before: Any, after: Any, by_field: bool, if_version: Version | str | None = None) -> Receipt[Any]:
        state, checks, write = self._update_write(before, after, None, by_field)
        given = [] if if_version is None else [self._since(state.address.path, if_version)]
        if write is None:
            if given:
                self._commit(given, [], new_key=True)
            r: Receipt[Any] = Receipt(state.address)
            r._done, r._version, r._value = True, state.version, after
            return r
        if by_field:
            writes = [*(_Write(c, state.address, Receipt(state.address), by_field=True) for c in checks), write]
            self._commit(given, writes, new_key=True)
        else:
            guard = {"op": "unchanged", "path": state.address.path, "since": str(state.version)}
            self._commit([guard, *given], [write], new_key=True)
        return write.receipt

    def _frozen(self, entity: Any, word: str) -> None:
        if self._info(type(entity)).frozen:
            raise TypeError(
                f"{word}: {type(entity).__name__} is frozen, use {word.replace('save', 'update')}(before, after)"
            )

    def _case_write(self, loaded: Any, new: Any, txn: Tx | None) -> _Write:
        """One update that makes the node of ``loaded`` the case of ``new`` (1.5): the discriminator, every
        field of the new case and the common fields that differ. The server drops what the old case had."""
        state = self._tracked(loaded, txn)
        root = state.address._info
        old = state.info or root
        info = self._writable(self._info(type(new)))
        if info.case_of is None or info.case_of is not root or not info.members or not old.members:
            raise TypeError(
                f"change_case is between case classes of one node type, not {old.cls.__name__} to {info.cls.__name__}"
            )
        address: Address[Any] = Address(
            self, info, tuple(getattr(new, f.name) for f in info.keys), state.address._parent, state.address._twin
        )
        if address.path != state.address.path:
            raise TypeError(f"change_case: {address.path} is not the node {state.address.path}")
        fields: dict[str, Any] = {}
        for f in info.fields.values():
            if f.key:
                continue
            v = getattr(new, f.name)
            wire = None if v is None else f.encode(v)
            if f.name == info.disc or f.name not in root.fields or wire != state.loaded.get(f.name):
                fields[f.name] = wire
        wire_op = {"op": "update", "path": address.path, "fields": fields, "returning": True}
        return _Write(wire_op, state.address, Receipt(state.address), new, loaded)

    def change_case(self, loaded: T, new: T) -> Receipt[T]:
        """Changes the case of a stored node; ``loaded`` is stale afterwards, ``new`` is the node."""
        w = self._case_write(loaded, new, None)
        state = _state(loaded)
        assert state is not None
        guard = {"op": "unchanged", "path": state.address.path, "since": str(state.version)}
        self._commit([guard], [w], new_key=True)
        return w.receipt

    def insert(self, entity: T) -> Receipt[T]:
        """Insert a new root aggregate ``entity`` and begin tracking it.

        Raises the exception of the class's ``already_exists`` when the key already exists, else
        :class:`DuplicateKeyError` (409).
        """
        w = self._insert_write(None, entity)
        self._commit([], [w], new_key=True)
        return w.receipt

    def insert_under(self, parent: Address[Any] | Any, entity: T) -> Receipt[T]:
        """Insert a new child ``entity`` under ``parent`` (an :class:`Address`, :class:`Ref` or
        tracked parent entity). A duplicate key raises the exception of the class's ``already_exists``,
        else :class:`DuplicateKeyError` (409)."""
        w = self._insert_write(self._resolve(parent), entity)
        self._commit([], [w], new_key=True)
        return w.receipt

    def save(self, entity: T, *, if_version: Version | str | None = None) -> Receipt[T]:
        """Persist modified fields of a mutable tracked ``entity``, guarded by its loaded version.

        ``if_version`` adds the guard of a version the caller read earlier, such as the ``ETag``
        of a former request: the node must not have been written since it.

        Raises :class:`StaleEntity` if ``entity`` is untracked or stale, ``TypeError`` if frozen
        (use :meth:`update`), and :class:`ConcurrentUpdate` if changed on the server.
        """
        self._frozen(entity, "save")
        return self._save(entity, entity, False, if_version)

    def update(self, before: T, after: T, *, if_version: Version | str | None = None) -> Receipt[T]:
        """Persist the diff from tracked ``before`` to ``after``, guarded by ``before``'s version
        and, when given, by ``if_version`` (see :meth:`save`).

        Marks ``before`` stale and tracks ``after``. Raises :class:`ConcurrentUpdate` on conflict.
        """
        return self._save(before, after, False, if_version)

    def save_by_field(self, entity: T) -> Receipt[T]:
        """Persist modified fields of mutable tracked ``entity``, guarding only the changed fields
        instead of the whole node version. Raises :class:`ConcurrentUpdate` if a changed field moved."""
        self._frozen(entity, "save_by_field")
        return self._save(entity, entity, True)

    def update_by_field(self, before: T, after: T) -> Receipt[T]:
        """Persist the diff from tracked ``before`` to ``after``, guarding only the changed fields
        instead of the whole node version. Raises :class:`ConcurrentUpdate` if a changed field moved."""
        return self._save(before, after, True)

    @overload
    def delete(self, target: Address[C], *, if_version: Version | str | None = None) -> Receipt[C]: ...
    @overload
    def delete(self, target: C, *, if_version: Version | str | None = None) -> Receipt[C]: ...
    def delete(self, target: Any, *, if_version: Version | str | None = None) -> Receipt[Any]:
        """Delete a node by :class:`Address` (unconditional) or tracked entity (guarded by its
        loaded version). ``if_version`` adds the guard of a version the caller read earlier (see
        :meth:`save`). Raises :class:`NotFoundError` (404) if absent or :class:`ConcurrentUpdate`
        when the node changed on the server."""
        checks: _List[dict[str, Any]] = []
        if isinstance(target, Address):
            address = target
            obj = None
        else:
            state = self._tracked(target, None)
            self._writable(state.info or state.address._info)
            address = state.address
            obj = target
            checks = [{"op": "unchanged", "path": address.path, "since": str(state.version)}]
        if if_version is not None:
            checks.append(self._since(address.path, if_version))
        w = _Write({"op": "delete", "path": address.path}, address, Receipt(address), None, obj)
        self._commit(checks, [w], new_key=True)
        return w.receipt

    # -- committing --

    def _single(self, write: _Write, key: str | None) -> dict[str, Any]:
        """A write of one node without a guard, over its own route."""
        headers = None if key is None else {"Idempotency-Key": key}
        route = f"/v1/aggregates/{write.address.path}"
        resend = None if key is None else True
        if write.wire["op"] == "insert":
            body = {"fields": write.wire["fields"], "returning": True}
            answer = self._request("POST", route, body, headers, resend)
        else:
            answer = self._request("DELETE", route, None, headers, resend)
        result = {"op": write.wire["op"], "values": answer.get("values"), "path": answer.get("path")}
        return {**answer, "results": [result]}

    def _submit(self, checks: _List[dict[str, Any]], writes: _List[_Write], key: str | None) -> dict[str, Any]:
        """Sends one request, again under the same key while its outcome is unknown (5.5)."""
        alone = not checks and len(writes) == 1 and writes[0].wire["op"] in ("insert", "delete")

        def once() -> dict[str, Any]:
            if alone:
                return self._single(writes[0], key)
            body: dict[str, Any] = {"ops": checks + [w.wire for w in writes]}
            if key is not None:
                body["idempotency_key"] = key
            return self._request("POST", "/v1/txn", body, resend=None if key is None else True)

        unknown: OutcomeUnknownError | None = None
        last_refusal: OliviaDbError | None = None
        for sent in range(1 + (KEYED_RESENDS if key is not None else 0)):
            try:
                return once()
            except OutcomeUnknownError as e:
                unknown, last_refusal = e, None
            except UnavailableError as e:
                if unknown is None:
                    raise
                last_refusal = e
            except OliviaDbError as e:
                # 0.7.1 names it by ``reason``; 0.7.0 only in the detail.
                if (
                    key is not None
                    and e.status == 422
                    and (e.reason == "idempotency-not-kept" or e.detail.startswith("idempotency_key:"))
                ):
                    # The profile keeps no result for a key: nothing was done, send it without one.
                    self._keyed = False
                    return self._submit(checks, writes, None)
                if unknown is None:
                    raise
                last_refusal = e
                break
            if sent < KEYED_RESENDS and key is not None:
                time.sleep(0.1 * 2**sent)
        assert unknown is not None
        if last_refusal is not None:
            problem = {
                **unknown.problem,
                "type": "outcome-unknown",
                "detail": f"{unknown.detail}; then {last_refusal.detail}",
                "retryable": False,
            }
            raise OutcomeUnknown(504, problem, key) from unknown
        raise OutcomeUnknown(unknown.status, unknown.problem, key) from unknown

    def _commit(
        self, checks: _List[dict[str, Any]], writes: _List[_Write], *, new_key: bool, key: str | None = None
    ) -> None:
        if new_key and key is None and self._keyed:
            key = secrets.token_hex(16)
        try:
            answer = self._submit(checks, writes, key)
        except OutcomeUnknown:
            self._spoil(writes)
            raise
        except OliviaDbError as e:
            self._refused(e, checks, writes)
        self._committed(answer, len(checks), writes)

    def _spoil(self, writes: _List[_Write]) -> None:
        """After an unknown outcome no object written is known to hold the server's values."""
        for w in writes:
            for obj in (w.old, w.obj if w.wire["op"] != "insert" else None):
                state = None if obj is None else _state(obj)
                if state is not None:
                    state.stale = True

    def _refused(self, e: OliviaDbError, checks: _List[dict[str, Any]], writes: _List[_Write]) -> NoReturn:
        """Raises the exception a refusal becomes (6)."""
        i = e.op_index if e.op_index is not None else (0 if not checks and len(writes) == 1 else None)
        changed = (e.status == 412 and e.reason == "changed") or isinstance(e, GoneError)
        if i is not None and i < len(checks):
            if changed and checks[i]["op"] == "unchanged":
                raise ConcurrentUpdate(e.status, e.problem) from e
            raise e
        if i is None or i - len(checks) >= len(writes):
            raise e
        w = writes[i - len(checks)]
        info = w.address._info
        if w.raises is not None and e.status == 412:
            raise w.raises(Refusal("check", w.address, None, None, e)) from e
        if w.by_field and e.status == 412:
            raise ConcurrentUpdate(e.status, e.problem) from e
        if e.status == 404:
            self._missing(w.address, e)
        declared: type[Exception] | None = None
        kind, index, condition = "", None, None
        if e.status == 409 and e.reason == "exists":
            kind, declared = "exists", info.node.already_exists
        elif e.status == 409 and e.reason == "unique-index":
            kind, index = "unique-index", e.index
            declared = next((x.raises for x in self._schema.indexes if x.name == index), None)
        elif e.status == 412 and e.condition_name is not None:
            kind, condition = "condition", e.condition_name
            declared = next((c.raises for c in info.conditions.values() if c.name == condition), None)
        if declared is not None:
            raise declared(Refusal(kind, w.address, index, condition, e)) from e
        raise e

    def _committed(self, answer: Mapping[str, Any], skip: int, writes: _List[_Write]) -> None:
        version = str(answer.get("version", ""))
        results = answer.get("results", [])
        for n, w in enumerate(writes):
            result: Mapping[str, Any] = results[skip + n] if skip + n < len(results) else {}
            r = w.receipt
            r._done = True
            r._version = Version.parse(version) if version else None
            r._outcome = _OUTCOMES.get(str(result.get("op", w.wire["op"])), Outcome(str(result.get("op", ""))))
            r._replayed = bool(answer.get("replayed", False))
            a = w.address
            twin = str(result.get("path", "")).rsplit("/", 1)[-1].partition("~")[2]
            if w.wire["op"] == "insert" and twin and a._twin is None:
                w.address = r.address = Address(self, a._info, a._keys, a._parent, twin)
            if w.old is not None:
                old = _state(w.old)
                if old is not None:
                    old.stale = True
            if w.wire["op"] not in ("delete", "check"):
                # The write is committed: nothing raised here may look like its failure.
                try:
                    r._value = self._refresh(w, result.get("values"), version)
                except Exception as e:
                    r._unreadable = e
                    state = None if w.obj is None else _state(w.obj)
                    if state is not None:
                        state.stale, state.txn = True, None

    def _refresh(self, write: _Write, values: Mapping[str, Any] | None, version: str) -> Any:
        """The written object with every field as the node now is, or stale (3.1)."""
        info = write.address._info
        obj = write.obj
        if info.cases:
            if obj is not None:
                info = self._info(type(obj))
            elif values is not None and info.disc in values:
                info = self._concrete(info, values, write.address.path)
        state = None if obj is None else _state(obj)
        if state is None or state.db is not self:
            state = _State(self, write.address, None, {})
        state.address, state.txn = write.address, None
        # A field the answer does not have is one the profile does not show (1.2): not the whole node.
        whole = values is not None and all(
            f.key or (f.name in values and (f.optional or values[f.name] is not None)) for f in info.fields.values()
        )
        if info.frozen and write.wire["op"] != "insert":
            if not whole:
                return None
            value = self._build(info, write.address, {"fields": values}, version, None)
            state.stale = True
            return value
        if obj is None:  # increment or set by address: there is no object to refresh
            return self._build(info, write.address, {"fields": values}, version, None) if whole else None
        if _state(obj) is not state:
            _track(obj, state)
        if not whole:
            state.stale = True
            return None
        assert values is not None
        if info.frozen:
            # A frozen object the application made and inserted stays as made; the receipt has the node.
            state.stale = True
            return self._build(info, write.address, {"fields": values}, version, None)
        self._fill(info, obj, state, values, version)
        return obj

    # -- transactions (5) --

    def transaction(self, work: Callable[[Tx], R], *, key: str | None = None) -> R:
        """Runs ``work`` once and commits it."""
        return self.run_txn(work, key=key, max_attempts=1)

    def run_txn(self, work: Callable[[Tx], R], *, key: str | None = None, max_attempts: int = 1 + TXN_RETRIES) -> R:
        """Runs ``work(tx)`` and commits it, again when a node it read changed. ``work`` may run more
        than once: mail and payments that must happen once go after the commit. With a ``key`` of the
        application, ``AlreadyCommitted`` says the transaction of this key is done."""
        if key is not None:
            stored = self.txn_result(key)
            if stored is not None:
                raise AlreadyCommitted(key, stored)
        for attempt in range(1, max_attempts + 1):
            tx = Tx(self)
            try:
                result = work(tx)
                tx._commit(key)
                return result
            except _Again as again:
                tx._abandon()
                if attempt == max_attempts:
                    raise again.error from again.__cause__
                time.sleep(_rerun_pause(attempt))
            except BaseException:
                tx._abandon()
                raise
        raise ValueError("max_attempts is at least 1")

    def txn_result(self, key: str) -> TxnResult | None:
        """The stored result of the write under this idempotency key; ``None`` when the server keeps
        none (never committed, or older than the profile keeps)."""
        try:
            answer = self._request("POST", "/v1/txn", {"lookup": True, "idempotency_key": key}, resend=True)
        except OliviaDbError as e:
            if e.status == 404:
                return None
            raise
        text = str(answer.get("version", ""))
        version = Version.parse(text) if text else None
        receipts: _List[Receipt[Any]] = []
        for result in answer.get("results", []):
            op, values = str(result.get("op", "")), result.get("values")
            # A ``require`` is stored as an ``update`` and stays: it advances the node's version.
            if op in ("unchanged", "check", "read"):
                continue
            address = self._parse(result["path"])
            r: Receipt[Any] = Receipt(address)
            info = address._info
            r._done, r._version, r._replayed = True, version, True
            r._outcome = _OUTCOMES.get(op, Outcome(op))
            try:
                if info.cases and values is not None and info.disc in values:
                    info = self._concrete(info, values, address.path)
                if values is not None and all(f.key or f.optional or f.name in values for f in info.fields.values()):
                    r._value = self._build(info, address, {"fields": values}, text, None)
            except Exception as e:  # committed: the receipt's ``value`` says so
                r._unreadable = e
            receipts.append(r)
        return TxnResult(version, receipts)


class _Again(Exception):
    """A dependency of the attempt changed: ``work`` may run again."""

    def __init__(self, error: ConcurrentUpdate) -> None:
        self.error = error


@dataclasses.dataclass
class _Dependency:
    version: str
    node: Mapping[str, Any] | None  # as read; None: it was not there
    subtree: bool = False


class Tx:
    """One attempt of a transaction: first read, then write.

    >>> import dataclasses, os
    >>> from oliviadb import OliviaDbClient, schema as olv
    >>> @olv.aggregate()
    ... @dataclasses.dataclass
    ... class Shelf:
    ...     id: str = olv.key("string(16)")
    ...     label: str = olv.field(1, "string(40)")
    ...     count: int = olv.field(2, "int32")
    >>> with OliviaDbClient(os.environ["OLIVIADB_SERVER_URL"], api_key=os.environ["OLIVIADB_API_KEY"]) as c:
    ...     db = EntityDb.open(c, olv.Schema("sdk", 1, Shelf))
    ...     addr = db.ref(Shelf, "doc-tx-1")
    ...     _ = db.insert(Shelf("doc-tx-1", "SciFi", 1))
    ...     def bump(tx: Tx) -> Receipt[Shelf]:
    ...         s = tx.get(addr)
    ...         s.count += 1
    ...         return tx.save(s)
    ...     res = db.transaction(bump)
    ...     after = res.value
    ...     _ = db.delete(addr)
    ...     (res.outcome, after.count if after else -1)
    ('updated', 2)
    """

    def __init__(self, db: EntityDb) -> None:
        self._db = db
        self._deps: dict[str, _Dependency] = {}
        self._cache: dict[str, Any] = {}
        self._objects: _List[Any] = []  # every object this run built
        self._writes: _List[_Write] = []
        self._given: _List[dict[str, Any]] = []  # the guards of the caller's ``if_version``
        self._written: set[str] = set()
        self._done = False

    def ref(self, cls: type[T], key: Any) -> Address[T]:
        """Build the :class:`Address` of a root aggregate ``cls`` with ``key``."""
        return self._db.ref(cls, key)

    # -- reads --

    def _open(self) -> None:
        if self._done:
            raise TxnClosedError("this transaction has ended")

    def _may_read(self) -> None:
        self._open()
        if self._writes:
            raise ReadAfterWrite("read first, then write: this run has queued a write")

    def _listed(self, parent: Address[Any] | None, version: str) -> None:
        """``list(parent)``: the parent and everything under it."""
        if parent is None:
            return
        dep = self._deps.get(parent.path)
        if dep is None:
            self._deps[parent.path] = _Dependency(version, {}, True)
        else:
            dep.subtree = True

    def _point(self, address: Address[Any]) -> Any:
        """A point read: the node or None, as a dependency."""
        return self._points([address])[0]

    def _points(self, addresses: _List[Address[Any]]) -> _List[Any]:
        """Point reads by ``batchGet``, with the ancestors that are not known to be there."""
        self._may_read()
        wanted: dict[str, Address[Any]] = {}
        for address in addresses:
            if address.path in self._cache:
                continue
            chain: _List[Address[Any]] = [address]
            a = address._parent
            while a is not None:
                if self._cache.get(a.path) is None:
                    chain.append(a)
                a = a._parent
            for a in reversed(chain):
                wanted.setdefault(a.path, a)
        asked = _List(wanted.values())
        nodes: dict[str, tuple[Mapping[str, Any] | None, str]] = {}
        for start in range(0, len(asked), _GET_ALL):
            chunk = asked[start : start + _GET_ALL]
            results, version = self._db._batch([a.path for a in chunk])
            for a, r in zip(chunk, results, strict=True):
                nodes[a.path] = (None if r["status"] == 404 else r["node"], version)
        for address in addresses:
            if address.path in self._cache:
                continue
            node, version = nodes[address.path]
            if node is None:
                # The highest absent node is the guard: nothing under it can appear without it.
                top = address
                while top._parent is not None and top._parent.path in nodes and nodes[top._parent.path][0] is None:
                    top = top._parent
                self._deps.setdefault(top.path, _Dependency(nodes[top.path][1], None))
                self._cache[address.path] = None
            else:
                self._cache[address.path] = self._db._build(address._info, address, node, version, self)
                self._deps.setdefault(address.path, _Dependency(version, node))
        return [self._cache[a.path] for a in addresses]

    def find(self, address: Address[T] | Ref[T]) -> T | None:
        """Read ``address`` inside the transaction and record a read dependency (including absence).

        Returns ``None`` if absent. Raises :class:`ReadAfterWrite` if called after a queued write.
        """
        return cast("T | None", self._point(self._db._resolve(address)))

    def get(self, address: Address[T] | Ref[T], fetch: Callable[[T], Sequence[Children[Any]]] | None = None) -> T:
        """Read ``address`` inside the transaction and record a read dependency.

        With ``fetch``, also loads declared child collections and guards the subtree. Raises
        :class:`NotFoundError` (404) if absent or :class:`ReadAfterWrite` after a queued write.
        """
        a = self._db._resolve(address)
        if fetch is None:
            v = self._point(a)
            return cast(T, v) if v is not None else self._db._missing(a)
        self._may_read()
        v = self._db._read(a, fetch, self)
        if v is None:
            self._point(a)  # the absence is guarded as that of any point read
            return self._db._missing(a)
        state = _state(v)
        assert state is not None
        dep = self._deps.setdefault(a.path, _Dependency(str(state.version), {}))
        dep.subtree = True
        self._cache.setdefault(a.path, v)
        return cast(T, v)

    def get_all(self, addresses: Sequence[Address[T] | Ref[T]]) -> _List[T]:
        """Batch-read all ``addresses`` inside the transaction, recording read dependencies.

        Raises :class:`NotFoundError` (404) if any node is absent or :class:`ReadAfterWrite` after
        a queued write.
        """
        resolved = [self._db._resolve(a) for a in addresses]
        found = self._points(resolved)
        for a, v in zip(resolved, found, strict=True):
            if v is None:
                self._db._missing(a)
        return cast("_List[T]", found)

    def peek(self, address: Address[T] | Ref[T]) -> T:
        """Reads at once, like ``get``, and adds no dependency."""
        self._may_read()
        a = self._db._resolve(address)
        v = self._db._read(a, None, self)
        if v is None:
            return self._db._missing(a)
        return cast(T, v)

    def list(self, cls: type[T], parent: Address[Any] | Any) -> Listing[T]:
        """Start a guarded :class:`Listing` of children ``cls`` under ``parent``; adds a subtree
        dependency on ``parent``. Raises :class:`ReadAfterWrite` after a queued write."""
        self._may_read()
        info = self._db._info(cls)
        p = self._db._resolve(parent)
        if info.node.parent is not p._info.base:
            raise TypeError(f"{cls.__name__} is not a child of {p._info.cls.__name__}")
        return Listing(self._db, info, p, self)

    def list_unguarded(self, cls: type[T]) -> Listing[T]:
        """Start an unguarded :class:`Listing` of root aggregate ``cls`` (no read dependency is
        added on the listing). Raises :class:`ReadAfterWrite` after a queued write."""
        self._may_read()
        return Listing(self._db, self._db._info(cls), None, None)

    def find_by_unguarded(self, cls: type[T], fields: Any, values: Any) -> T | None:
        """Look up one node by a unique index without adding an index-level dependency (writing the
        returned entity still guards that node). Raises :class:`ReadAfterWrite` after a write."""
        self._may_read()
        return cast("T | None", self._db._find_by(self._db._info(cls), fields, values, self))

    def list_by_unguarded(self, cls: type[T], fields: Any, values: Any = ()) -> Listing[T]:
        """Start an unguarded :class:`Listing` over a non-unique secondary index. Raises
        :class:`ReadAfterWrite` after a queued write."""
        self._may_read()
        return self._db._list_by(self._db._info(cls), fields, values, self)

    # -- writes --

    def _queue(self, write: _Write) -> Receipt[Any]:
        self._writes.append(write)
        return write.receipt

    def insert(self, entity: T) -> Receipt[T]:
        """Queue an insert of root aggregate ``entity`` for commit.

        The returned :class:`Receipt` is populated when the transaction commits.
        """
        self._open()
        return self._queue(self._db._insert_write(None, entity))

    def insert_under(self, parent: Address[Any] | Any, entity: T) -> Receipt[T]:
        """Queue an insert of child ``entity`` under ``parent`` for commit."""
        self._open()
        return self._queue(self._db._insert_write(self._db._resolve(parent), entity))

    def _mine(self, obj: Any) -> _State:
        state = self._db._tracked(obj, self)
        if state.txn is not self:
            raise StaleEntity(f"{state.address.path}: a transaction writes only objects its own run read")
        return state

    def _once(self, path: str) -> None:
        if path in self._written:
            raise DuplicateWrite(f"{path}: written twice in one run")
        self._written.add(path)

    def _guard_unguarded(self, obj: Any, state: _State) -> None:
        """An object from ``peek`` or an unguarded read gets a guard."""
        if state.address.path not in self._deps:
            self._deps[state.address.path] = _Dependency(str(state.version), {})

    def _if_version(self, path: str, version: Version | str | None) -> None:
        if version is not None:
            self._given.append(self._db._since(path, version))

    def _save(self, before: Any, after: Any, by_field: bool, if_version: Version | str | None = None) -> Receipt[Any]:
        self._open()
        state = self._mine(before)
        _, checks, write = self._db._update_write(before, after, self, by_field)
        self._if_version(state.address.path, if_version)
        if write is None:
            r: Receipt[Any] = Receipt(state.address)
            r._done, r._version, r._value = True, state.version, after
            return r
        self._once(state.address.path)
        if by_field:
            for c in checks:
                self._queue(_Write(c, state.address, Receipt(state.address), by_field=True))
        else:
            self._guard_unguarded(before, state)
        return self._queue(write)

    def change_case(self, loaded: T, new: T) -> Receipt[T]:
        """Queue a variant case change from tracked ``loaded`` to ``new`` in this transaction.

        Raises :class:`StaleEntity` if ``loaded`` was not read by this attempt, or
        :class:`DuplicateWrite` if the node was already written in this attempt.
        """
        self._open()
        state = self._mine(loaded)
        write = self._db._case_write(loaded, new, self)
        self._once(state.address.path)
        self._guard_unguarded(loaded, state)
        return self._queue(write)

    def save(self, entity: T, *, if_version: Version | str | None = None) -> Receipt[T]:
        """Queue modified fields of mutable ``entity`` read by this attempt.

        ``if_version`` is the version the caller read earlier (see :meth:`EntityDb.save`); a run
        it refuses is not repeated.

        Raises :class:`StaleEntity` if not read in this attempt, :class:`DuplicateWrite` on a
        second write to the same node, or ``TypeError`` if frozen.
        """
        self._db._frozen(entity, "save")
        return self._save(entity, entity, False, if_version)

    def update(self, before: T, after: T, *, if_version: Version | str | None = None) -> Receipt[T]:
        """Queue the diff from ``before`` (read by this attempt) to ``after``; ``if_version`` as
        in :meth:`save`."""
        return self._save(before, after, False, if_version)

    def save_by_field(self, entity: T) -> Receipt[T]:
        """Queue modified fields of mutable ``entity`` with per-field guards instead of a version
        guard."""
        self._db._frozen(entity, "save_by_field")
        return self._save(entity, entity, True)

    def update_by_field(self, before: T, after: T) -> Receipt[T]:
        """Queue the diff from ``before`` to ``after`` with per-field guards instead of a version
        guard."""
        return self._save(before, after, True)

    @overload
    def delete(self, target: Address[C], *, if_version: Version | str | None = None) -> Receipt[C]: ...
    @overload
    def delete(self, target: C, *, if_version: Version | str | None = None) -> Receipt[C]: ...
    def delete(self, target: Any, *, if_version: Version | str | None = None) -> Receipt[Any]:
        """Queue a delete of ``target`` (an :class:`Address` or an entity read by this attempt);
        ``if_version`` as in :meth:`save`."""
        self._open()
        obj = None
        if isinstance(target, Address):
            address = target
        else:
            state = self._mine(target)
            self._db._writable(state.info or state.address._info)
            address, obj = state.address, target
            self._guard_unguarded(target, state)
        self._if_version(address.path, if_version)
        return self._queue(_Write({"op": "delete", "path": address.path}, address, Receipt(address), None, obj))

    def _info_of(self, target: Any, address: Address[Any]) -> _Info:
        """The class whose fields a write of ``target`` names: the object's case, else the node's type."""
        state = None if isinstance(target, Address) else _state(target)
        return address._info if state is None or state.info is None else state.info

    def _target(self, target: Any) -> Address[Any]:
        self._open()
        return self._db._resolve(target)

    def _op(self, address: Address[Any], wire: dict[str, Any], obj: Any = None) -> Receipt[Any]:
        return self._queue(_Write(wire, address, Receipt(address), obj))

    @overload
    def increment(self, target: Address[C], field: Callable[[C], object], amount: Any) -> Receipt[C]: ...
    @overload
    def increment(self, target: C, field: Callable[[C], object], amount: Any) -> Receipt[C]: ...
    def increment(self, target: Any, field: Callable[[Any], object], amount: Any) -> Receipt[Any]:
        """Queue an atomic server-side addition of ``amount`` to numeric ``field`` (``lambda c: c.n``)
        on ``target``."""
        a = self._target(target)
        f = _named(self._info_of(target, a), field)
        obj = None if isinstance(target, Address) else target
        wire = {"op": "update", "path": a.path, "add": {f.name: f.encode(amount)}, "returning": True}
        return self._op(a, wire, obj)

    @overload
    def set(self, target: Address[C], field: Callable[[C], object], value: Any) -> Receipt[C]: ...
    @overload
    def set(self, target: C, field: Callable[[C], object], value: Any) -> Receipt[C]: ...
    def set(self, target: Any, field: Callable[[Any], object], value: Any) -> Receipt[Any]:
        """Queue an atomic server-side assignment of ``field`` (``lambda c: c.name``) to ``value``
        on ``target`` (``None`` clears an optional field)."""
        a = self._target(target)
        f = _named(self._info_of(target, a), field)
        obj = None if isinstance(target, Address) else target
        wire = {
            "op": "update",
            "path": a.path,
            "fields": {f.name: None if value is None else f.encode(value)},
            "returning": True,
        }
        return self._op(a, wire, obj)

    @overload
    def check(
        self, target: Address[C], condition: Callable[[C], object], *, raises: type[Exception] | None = None
    ) -> None: ...
    @overload
    def check(self, target: C, condition: Callable[[C], object], *, raises: type[Exception] | None = None) -> None: ...
    def check(self, target: Any, condition: Callable[[Any], object], *, raises: type[Exception] | None = None) -> None:
        """Queue a server-side precondition check on ``target``'s fields (``lambda c: c.x >= 0``).

        When the check fails at commit time, raises ``raises(Refusal)`` if given, otherwise
        :class:`ConditionFailedError` (412).
        """
        a = self._target(target)
        where = _cond(condition(_Proxy(a._info))).wire
        self._op(a, {"op": "check", "path": a.path, "where": where})
        self._writes[-1].raises = raises

    @overload
    def require(self, target: Address[C], condition: Callable[[C], object]) -> None: ...
    @overload
    def require(self, target: C, condition: Callable[[C], object]) -> None: ...
    def require(self, target: Any, condition: Callable[[Any], object]) -> None:
        """Queue a named schema condition declared with :func:`oliviadb.schema.condition` on
        ``target`` (``lambda c: c.cond_name``). Raises ``TypeError`` if ``condition`` does not select
        a declared condition."""
        a = self._target(target)
        c = condition(_Proxy(a._info))
        if not isinstance(c, olv._Condition):
            raise TypeError("require names a declared condition: lambda c: c.<condition>")
        self._op(a, {"op": "update", "path": a.path, "fields": {}, "require": [c.name]})
        self._writes[-1].last = c.expression.split(None, 1)[0] == "after"

    # -- the end --

    def _abandon(self) -> None:
        """The objects of a refused or abandoned attempt are stale."""
        self._done = True
        for obj in self._objects:
            state = _state(obj)
            if state is not None:
                state.stale, state.txn = True, None

    def _release(self) -> None:
        """After the commit. An object of a node the run wrote, other than the one the write
        refreshed, still has the values from before: it is stale."""
        self._done = True
        written = {w.address.path for w in self._writes if w.wire["op"] != "check"}
        refreshed = {id(w.obj) for w in self._writes if w.obj is not None and w.wire["op"] != "delete"}
        for obj in self._objects:
            state = _state(obj)
            if state is not None:
                state.txn = None
                if state.address.path in written and id(obj) not in refreshed:
                    state.stale = True

    def _dependency_ops(self) -> _List[dict[str, Any]]:
        ops: _List[dict[str, Any]] = []
        for path, d in self._deps.items():
            op: dict[str, Any] = {"op": "unchanged", "path": path, "since": d.version}
            if d.subtree:
                op["scope"] = "aggregate"
            ops.append(op)
        return ops

    def _confirm(self) -> None:
        """A run that only read nodes is confirmed by one snapshot that shows them as read."""
        results, _ = self._db._batch(list(self._deps))
        for (path, d), r in zip(self._deps.items(), results, strict=True):
            node = r.get("node")
            same = (
                d.node is None
                if r["status"] == 404
                else d.node is not None and all((node or {}).get(m) == d.node.get(m) for m in ("layout", "fields"))
            )
            if not same:
                problem = {
                    "type": "https://olivia-db.com/problems/precondition-failed",
                    "reason": "changed",
                    "path": path,
                    "detail": f"{path}: changed after it was read",
                }
                raise _Again(ConcurrentUpdate(412, problem))

    def _commit(self, key: str | None) -> None:
        self._done = True
        dependencies = self._dependency_ops()
        checks = dependencies + self._given
        # Sent in this order, so a refusal's ``op_index`` names the write at the same place in the list.
        self._writes.sort(key=lambda w: w.last)
        if not self._writes:
            if not checks:
                return
            if not self._given and len(checks) <= _GET_ALL and not any(d.subtree for d in self._deps.values()):
                self._confirm()
                self._release()
                return
        try:
            self._db._commit(checks, self._writes, new_key=True, key=key)
        except ConcurrentUpdate as e:
            i = e.op_index
            # What the caller's version refuses stays refused: only a read of this run is repeated.
            if i is not None and i < len(dependencies):
                raise _Again(e) from e
            raise
        self._release()


# ---- asyncio ----
#
# The same classes and the same words for ``async`` code. As ``AsyncDb`` does over HTTP, each request
# runs on a worker thread; what is sent is what ``EntityDb`` sends, because it is what sends it.
# Cancelling a task abandons the wait, not the request: a cancelled write may have been applied.


class AsyncListing(Generic[T]):
    """Asynchronous builder and iterator for a paged listing; async equivalent of :class:`Listing`."""

    def __init__(self, listing: Listing[T]) -> None:
        self._listing = listing

    def from_(self, key: Any) -> AsyncListing[T]:
        """Start the listing at ``key`` (inclusive)."""
        return AsyncListing(self._listing.from_(key))

    def to(self, key: Any) -> AsyncListing[T]:
        """End the listing at ``key`` (inclusive)."""
        return AsyncListing(self._listing.to(key))

    def after(self, cursor: Cursor) -> AsyncListing[T]:
        """Continue the listing after ``cursor`` from a previous :class:`Page`."""
        return AsyncListing(self._listing.after(cursor))

    def limit(self, n: int) -> AsyncListing[T]:
        """Request at most ``n`` items per page."""
        return AsyncListing(self._listing.limit(n))

    def descending(self) -> AsyncListing[T]:
        """Return items in descending key order."""
        return AsyncListing(self._listing.descending())

    def where(self, condition: Callable[[T], object]) -> AsyncListing[T]:
        """Filter items with a field predicate (``lambda c: c.field == value``)."""
        return AsyncListing(self._listing.where(condition))

    def as_of(self, version: Version | datetime.datetime) -> AsyncListing[T]:
        """Read as of a specific commit :class:`Version` or aware ``datetime``."""
        return AsyncListing(self._listing.as_of(version))

    def snapshot(self, snapshot: Literal["required", "any"]) -> AsyncListing[T]:
        """Control multi-page snapshot pinning: ``"required"`` fails if unpinned, ``"any"`` allows drift."""
        return AsyncListing(self._listing.snapshot(snapshot))

    async def page(self) -> Page[T]:
        """Fetch one :class:`Page` of matching items."""
        return await asyncio.to_thread(self._listing.page)

    async def __aiter__(self) -> AsyncIterator[T]:
        listing = self
        while True:
            page = await listing.page()
            for item in page.items:
                yield item
            if page.cursor is None:
                return
            listing = listing.after(page.cursor)


class AsyncRepository(Generic[T]):
    """Asynchronous read and listing repository for one entity class; async equivalent of
    :class:`Repository`."""

    def __init__(self, repository: Repository[T]) -> None:
        self._r = repository

    async def find(self, address: Address[T] | Ref[T]) -> T | None:
        """Read ``address`` or return ``None`` if absent; async equivalent of :meth:`Repository.find`."""
        return await asyncio.to_thread(self._r.find, address)

    async def get(self, address: Address[T] | Ref[T], fetch: Callable[[T], Sequence[Children[Any]]] | None = None) -> T:
        """Read ``address`` (optionally with child collections via ``fetch``); raises
        :class:`NotFoundError` (404) if absent."""
        return await asyncio.to_thread(self._r.get, address, fetch)

    async def get_all(self, addresses: Sequence[Address[T] | Ref[T]]) -> _List[T]:
        """Batch-read all ``addresses`` in order; raises :class:`NotFoundError` (404) if any is absent."""
        return await asyncio.to_thread(self._r.get_all, addresses)

    def list(self, parent: Address[Any] | Any | None = None) -> AsyncListing[T]:
        """Start an :class:`AsyncListing` of this repository's nodes (pass ``parent`` for a child type)."""
        return AsyncListing(self._r.list(parent))

    async def find_by(self, fields: Any, values: Any) -> T | None:
        """Look up one node by a unique index; returns ``None`` if absent."""
        return await asyncio.to_thread(self._r.find_by, fields, values)

    def list_by(self, fields: Any, values: Any = ()) -> AsyncListing[T]:
        """Start an :class:`AsyncListing` over a non-unique secondary index."""
        return AsyncListing(self._r.list_by(fields, values))


class AsyncTx:
    """One attempt of an ``async`` transaction: reads are awaited, writes are queued as ``Tx``
    queues them."""

    def __init__(self, tx: Tx) -> None:
        self._tx = tx
        self._reading = asyncio.Lock()  # one read of a run at a time
        self.ref = tx.ref
        self.insert = tx.insert
        self.insert_under = tx.insert_under
        self.save = tx.save
        self.change_case = tx.change_case
        self.update = tx.update
        self.delete = tx.delete
        self.save_by_field = tx.save_by_field
        self.update_by_field = tx.update_by_field
        self.increment = tx.increment
        self.set = tx.set
        self.check = tx.check
        self.require = tx.require

    async def _read(self, read: Callable[[], R]) -> R:
        async with self._reading:
            return await asyncio.to_thread(read)

    async def find(self, address: Address[T] | Ref[T]) -> T | None:
        """Read ``address`` inside the transaction, recording a dependency; returns ``None`` if absent."""
        return await self._read(lambda: self._tx.find(address))

    async def get(self, address: Address[T] | Ref[T], fetch: Callable[[T], Sequence[Children[Any]]] | None = None) -> T:
        """Read ``address`` inside the transaction, recording a dependency; raises :class:`NotFoundError`
        if absent."""
        return await self._read(lambda: self._tx.get(address, fetch))

    async def get_all(self, addresses: Sequence[Address[T] | Ref[T]]) -> _List[T]:
        """Batch-read all ``addresses`` inside the transaction, recording dependencies."""
        return await self._read(lambda: self._tx.get_all(addresses))

    async def peek(self, address: Address[T] | Ref[T]) -> T:
        """Read ``address`` immediately without adding a read dependency."""
        return await self._read(lambda: self._tx.peek(address))

    def list(self, cls: type[T], parent: Address[Any] | Any) -> AsyncListing[T]:
        """Start a guarded :class:`AsyncListing` of children ``cls`` under ``parent``."""
        return AsyncListing(self._tx.list(cls, parent))

    def list_unguarded(self, cls: type[T]) -> AsyncListing[T]:
        """Start an unguarded :class:`AsyncListing` of root aggregate ``cls``."""
        return AsyncListing(self._tx.list_unguarded(cls))

    async def find_by_unguarded(self, cls: type[T], fields: Any, values: Any) -> T | None:
        """Look up one node by a unique index without adding an index-level dependency."""
        return await self._read(lambda: self._tx.find_by_unguarded(cls, fields, values))

    def list_by_unguarded(self, cls: type[T], fields: Any, values: Any = ()) -> AsyncListing[T]:
        """Start an unguarded :class:`AsyncListing` over a non-unique secondary index."""
        return AsyncListing(self._tx.list_by_unguarded(cls, fields, values))


class AsyncEntityDb:
    """``EntityDb`` for ``async`` code, over the same ``OliviaDbClient``.

    >>> import asyncio, dataclasses, os
    >>> from oliviadb import OliviaDbClient, schema as olv
    >>> @olv.aggregate()
    ... @dataclasses.dataclass
    ... class Shelf:
    ...     id: str = olv.key("string(16)")
    ...     label: str = olv.field(1, "string(40)")
    ...     count: int = olv.field(2, "int32")
    >>> async def _demo():
    ...     with OliviaDbClient(os.environ["OLIVIADB_SERVER_URL"], api_key=os.environ["OLIVIADB_API_KEY"]) as c:
    ...         adb = await AsyncEntityDb.open(c, olv.Schema("sdk", 1, Shelf))
    ...         _ = await adb.insert(Shelf("doc-amodel-1", "SciFi", 2))
    ...         got = await adb.repository(Shelf).get(adb.ref(Shelf, "doc-amodel-1"))
    ...         _ = await adb.delete(got)
    ...         return got.label
    >>> asyncio.run(_demo())
    'SciFi'
    """

    def __init__(self, db: EntityDb) -> None:
        self.sync = db

    @classmethod
    async def open(cls, client: OliviaDbClient, schema: olv.Schema) -> AsyncEntityDb:
        """Open and validate ``schema`` against the server; async equivalent of :meth:`EntityDb.open`."""
        return cls(await asyncio.to_thread(EntityDb.open, client, schema))

    def repository(self, cls: type[T]) -> AsyncRepository[T]:
        """Return an :class:`AsyncRepository` for entity class ``cls``."""
        return AsyncRepository(self.sync.repository(cls))

    def ref(self, cls: type[T], key: Any) -> Address[T]:
        """Build the :class:`Address` of a root aggregate ``cls`` with ``key``."""
        return self.sync.ref(cls, key)

    async def insert(self, entity: T) -> Receipt[T]:
        """Insert a new root aggregate ``entity``; a duplicate key raises the class's ``already_exists``
        exception, else :class:`DuplicateKeyError`."""
        return await asyncio.to_thread(self.sync.insert, entity)

    async def insert_under(self, parent: Address[Any] | Any, entity: T) -> Receipt[T]:
        """Insert a new child ``entity`` under ``parent``."""
        return await asyncio.to_thread(self.sync.insert_under, parent, entity)

    async def save(self, entity: T, *, if_version: Version | str | None = None) -> Receipt[T]:
        """Persist modified fields of mutable tracked ``entity``, guarded by its loaded version
        and, when given, by ``if_version``."""
        return await asyncio.to_thread(self.sync.save, entity, if_version=if_version)

    async def change_case(self, loaded: T, new: T) -> Receipt[T]:
        """Change the variant case of stored node ``loaded`` to ``new``."""
        return await asyncio.to_thread(self.sync.change_case, loaded, new)

    async def update(self, before: T, after: T, *, if_version: Version | str | None = None) -> Receipt[T]:
        """Persist the diff from tracked ``before`` to ``after``, guarded by ``before``'s version
        and, when given, by ``if_version``."""
        return await asyncio.to_thread(self.sync.update, before, after, if_version=if_version)

    async def save_by_field(self, entity: T) -> Receipt[T]:
        """Persist modified fields of mutable tracked ``entity``, guarding only the changed fields."""
        return await asyncio.to_thread(self.sync.save_by_field, entity)

    async def update_by_field(self, before: T, after: T) -> Receipt[T]:
        """Persist the diff from tracked ``before`` to ``after``, guarding only the changed fields."""
        return await asyncio.to_thread(self.sync.update_by_field, before, after)

    @overload
    async def delete(self, target: Address[C], *, if_version: Version | str | None = None) -> Receipt[C]: ...
    @overload
    async def delete(self, target: C, *, if_version: Version | str | None = None) -> Receipt[C]: ...
    async def delete(self, target: Any, *, if_version: Version | str | None = None) -> Receipt[Any]:
        """Delete a node by :class:`Address` or tracked entity; async equivalent of
        :meth:`EntityDb.delete`."""
        return await asyncio.to_thread(self.sync.delete, target, if_version=if_version)

    async def txn_result(self, key: str) -> TxnResult | None:
        """Look up the stored :class:`TxnResult` of an idempotency ``key``, or ``None`` if not stored."""
        return await asyncio.to_thread(self.sync.txn_result, key)

    async def transaction(self, work: Callable[[AsyncTx], Awaitable[R]], *, key: str | None = None) -> R:
        """Run ``work`` once as an atomic transaction without automatic conflict retries."""
        return await self.run_txn(work, key=key, max_attempts=1)

    async def run_txn(
        self, work: Callable[[AsyncTx], Awaitable[R]], *, key: str | None = None, max_attempts: int = 1 + TXN_RETRIES
    ) -> R:
        """Run ``work`` as an atomic transaction, retrying up to ``max_attempts`` times (default
        ``1 + TXN_RETRIES``) on optimistic conflicts.

        When ``key`` already committed, raises :class:`AlreadyCommitted` without running ``work``.
        Raises ``ValueError`` if ``max_attempts < 1``.
        """
        if key is not None:
            stored = await self.txn_result(key)
            if stored is not None:
                raise AlreadyCommitted(key, stored)
        for attempt in range(1, max_attempts + 1):
            tx = Tx(self.sync)
            try:
                result = await work(AsyncTx(tx))
                await asyncio.to_thread(tx._commit, key)
                return result
            except _Again as again:
                tx._abandon()
                if attempt == max_attempts:
                    raise again.error from again.__cause__
                await asyncio.sleep(_rerun_pause(attempt))
            except BaseException:
                tx._abandon()
                raise
        raise ValueError("max_attempts is at least 1")
