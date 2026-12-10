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
requires and the answer lacks or shows masked is a ``DecodeError`` naming it, never a default.

Grants are classes: a generated path derives from ``Gettable``, ``Treeable``, ``Updatable``,
``Deletable`` (a node) or ``Listable``, ``Insertable`` (a collection) only when the profile it
was generated for grants the operation, so that a type checker (mypy) rejects an operation the
profile does not grant.
"""

from __future__ import annotations

import dataclasses
import datetime as _dt
import json
import re
from collections.abc import Callable, Generator, Iterator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from decimal import Decimal
from typing import Any, Generic, Literal, Protocol, TypeVar, cast, overload

from . import OliviaDbClient, OliviaDbError

__all__ = [
    "Change",
    "Changes",
    "Coll",
    "CollPath",
    "Db",
    "DecodeError",
    "Deletable",
    "F",
    "Gettable",
    "Insertable",
    "Listable",
    "LookupHit",
    "Many",
    "ModelType",
    "Node",
    "NodePath",
    "Page",
    "Patch",
    "Path",
    "Ref",
    "SchemaMismatchError",
    "Scored",
    "Searchable",
    "Treeable",
    "Twin",
    "Txn",
    "Unique",
    "Updatable",
    "Watchable",
    "Written",
    "c_bool",
    "c_bytes",
    "c_date",
    "c_dec",
    "c_enum",
    "c_float",
    "c_int",
    "c_ref",
    "c_str",
    "c_ts",
    "change_of",
    "enc",
    "key_text",
]

M = TypeVar("M")
N = TypeVar("N")
P = TypeVar("P", bound="Patch")
R = TypeVar("R")
H = TypeVar("H")
T = TypeVar("T")
Json = dict[str, Any]
_List = list


class DecodeError(Exception):
    """An answer the generated code cannot read as its model (a field missing or of another type)."""


class SchemaMismatchError(Exception):
    """A node written with a layout that conflicts with the generated code's on a field (another
    type under the same number), or whose fields the connection does not know."""


# ---- values ----


class Ref(Generic[T]):
    """A reference field (``ref T``): the target's levels below where the reference starts, as the
    network API shows them (``""``: none)."""

    __slots__ = ("text",)

    def __init__(self, text: str) -> None:
        self.text = text

    def __eq__(self, o: object) -> bool:
        return isinstance(o, Ref) and o.text == self.text

    def __hash__(self) -> int:
        return hash(self.text)

    def __repr__(self) -> str:
        return f"Ref({self.text!r})"


_TS = re.compile(r"^(\d{4}-\d{2}-\d{2})T(\d{2}):(\d{2}):(\d{2})(?:\.(\d{1,6}))?Z$")


def _ts_parse(s: str) -> _dt.datetime:
    m = _TS.match(s)
    if not m:
        raise ValueError(s)
    d = _dt.date.fromisoformat(m.group(1))
    us = int((m.group(5) or "").ljust(6, "0"))
    return _dt.datetime(d.year, d.month, d.day, int(m.group(2)), int(m.group(3)), int(m.group(4)), us, _dt.timezone.utc)


def _ts_text(t: _dt.datetime) -> str:
    if t.tzinfo is None:
        raise ValueError(f"{t}: a timestamp is an instant in UTC (give a datetime with tzinfo)")
    u = t.astimezone(_dt.timezone.utc)
    return f"{u.year:04d}-{u.month:02d}-{u.day:02d}T{u.hour:02d}:{u.minute:02d}:{u.second:02d}.{u.microsecond:06d}Z"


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
    if isinstance(v, str) and re.fullmatch(r"-?\d+", v):
        return int(v)
    return None


def c_float(v: Any) -> float | None:
    return float(v) if isinstance(v, (int, float)) and not isinstance(v, bool) else None


def c_bool(v: Any) -> bool | None:
    return v if isinstance(v, bool) else None


def c_dec(v: Any) -> Decimal | None:
    """``decimal(p,s)``: exact, from the text the network API writes."""
    if isinstance(v, (int, float)) and not isinstance(v, bool):
        v = str(v)
    if not isinstance(v, str) or not re.fullmatch(r"[+-]?(\d+\.?\d*|\.\d+)", v):
        return None
    return Decimal(v)


def c_date(v: Any) -> _dt.date | None:
    """``date``: ``YYYY-MM-DD``."""
    try:
        return _dt.date.fromisoformat(v) if isinstance(v, str) and len(v) == 10 else None
    except ValueError:
        return None


def c_ts(v: Any) -> _dt.datetime | None:
    """``timestamp``: an aware datetime in UTC."""
    try:
        return _ts_parse(v) if isinstance(v, str) else None
    except ValueError:
        return None


def c_bytes(v: Any) -> bytes | None:
    """``bytes(n)``: from hexadecimal."""
    try:
        return bytes.fromhex(v) if isinstance(v, str) else None
    except ValueError:
        return None


def c_ref(v: Any) -> Ref[Any] | None:
    return Ref(v) if isinstance(v, str) else None


def c_enum(cls: Callable[[str], Any]) -> Conv:
    """An ``enum.Enum`` whose values are the members' names in the schema."""

    def conv(v: Any) -> Any:
        try:
            return cls(v) if isinstance(v, str) else None
        except ValueError:
            return None

    return conv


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


def compatible(written: str, model: str) -> bool:
    """Whether a value written as type ``written`` reads as type ``model`` under the same field
    number: the same type, an enum the model's widens (every member, name and stored value, still
    there), or a reference (its value is the target's path either way)."""
    if written == model:
        return True
    try:
        w, m = json.loads(written), json.loads(model)
    except ValueError:
        return False
    if not isinstance(w, dict) or not isinstance(m, dict):
        return False
    if isinstance(w.get("enum"), list) and isinstance(m.get("enum"), list):
        return all(
            any(a.get("name") == b.get("name") and a.get("value") == b.get("value") for b in m["enum"])
            for a in w["enum"]
        )
    return "ref" in w and "ref" in m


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
                out[name] = had[w[1]]
        else:
            out[name] = had[name] if name in had else default_of(ty)
    return {**v, "fields": out, "layout": mt.layout}


def decode(mt: ModelType[M], node: Json, layouts: Layouts | None = None) -> M:
    """The model of a node in the network API's node form: checked to be of the type, and read by
    the layout the generated code knows (a node of another layout through ``adapt``)."""
    got = _node_name(node)
    if got != _type_name(mt.tpath):
        raise DecodeError(f"a {got} node where the generated code reads {mt.tpath}")
    v = adapt(mt, node, layouts)
    out: dict[str, Any] = {}
    key = v.get("key") or {}
    for prop, f in mt.key.items():
        if f.name not in key:
            raise DecodeError(f"{got}.{f.name}: the answer has no key part {f.name}")
        out[prop] = _read(v, key, f, True)
    if mt.twin and isinstance(key.get("~"), str):
        out["ordinal"] = key["~"]
    _read_fields(v, mt.fields, out)
    if mt.children:
        kids = v.get("children")
        out["is_tree"] = kids is not None
        if kids is not None:
            for prop, (t, m) in mt.children.items():
                out[prop] = [decode(m(), c, layouts) for c in kids.get(t) or []]
    return mt.cls(**out)


def encode_fields(defs: Mapping[str, F], o: Mapping[str, Any], out: Json | None = None) -> Json:
    """Values under the language's names as the network API's ``fields`` (a variant case with its
    discriminator)."""
    out = {} if out is None else out
    for prop, x in o.items():
        f = defs.get(prop)
        if x is None or f is None:
            continue
        if f.cases is not None:
            for member, (cls, cdefs) in f.cases.items():
                if type(x) is cls:
                    out[f.name] = member
                    encode_fields(cdefs, {k: getattr(x, k) for k in cdefs}, out)
                    break
            else:
                raise TypeError(f"{f.name}: {x!r} is none of its cases")
        else:
            out[f.name] = to_json(x)
    return out


# ---- paths ----

_SAFE = frozenset(b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-._:")


def enc(s: str) -> str:
    """Percent-encoding of a path level or a query value (``spec/path-keys.md``)."""
    return "".join(chr(c) if c in _SAFE else f"%{c:02X}" for c in s.encode())


class Path:
    """A path of the network API, built level by level; key parts are percent-encoded and joined by
    ``,``, a twin's ordinal follows ``~`` (``spec/path-keys.md``)."""

    __slots__ = ("text",)

    def __init__(self, text: str) -> None:
        self.text = text

    @staticmethod
    def root(aggregate: str) -> Path:
        return Path(enc(aggregate))

    def key(self, *parts: Any) -> Path:
        """A node's level: its key parts (each a value of the key part's type)."""
        return self.level(",".join(enc(key_text(p)) for p in parts))

    def ordinal(self, ord: str) -> Path:
        """A twin by its ordinal, on the level just given (or alone for a type without a key)."""
        return Path(f"{self.text}~{enc(ord)}")

    def child(self, type_: str) -> Path:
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
    """How a path names a twin: by its ordinal (``ord``, stable) or as the n-th with that key now."""

    ord: str | None = None
    at: int | None = None

    def suffix(self) -> str:
        if self.ord is not None:
            return f"~{enc(self.ord)}"
        if self.at is not None:
            return f"@{self.at}"
        raise ValueError("a twin by ord or at")


class NodePath(Generic[M]):
    """A path to one node of a type."""

    def __init__(self, path: Path, type_: ModelType[M]) -> None:
        self.path = path
        self.type = type_

    def __str__(self) -> str:
        return self.path.text

    def __repr__(self) -> str:
        return f"{type(self).__name__}({self.path.text!r})"


class CollPath(Generic[M, N]):
    """The nodes of one type under one parent (or an aggregate's roots); ``N`` is what an insert
    takes."""

    def __init__(self, path: Path, type_: ModelType[M]) -> None:
        self.path = path
        self.type = type_

    def __str__(self) -> str:
        return self.path.text


Coll = CollPath


class Gettable(NodePath[M]):
    pass


class Treeable(Gettable[M]):
    pass


class Deletable(NodePath[M]):
    pass


class Updatable(NodePath[M], Generic[M, P]):
    pass


class Listable(CollPath[M, N]):
    pass


class Insertable(CollPath[M, N]):
    pass


C = TypeVar("C")


class Watchable(Generic[C]):
    """A path whose changes the profile lets watch (a base of the generated path classes, per
    ``watch`` grant); ``C`` the union of the models its changes decode into."""

    path: Path

    def watch_types(self) -> Mapping[str, ModelType[Any]]:
        """The types a change may be of, by type name."""
        raise NotImplementedError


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


def change_of(v: Json, types: Mapping[str, ModelType[Any]], layouts: Layouts | None = None) -> Change[Any]:
    """A change record in the HTTP JSON form: each side decoded as a node of the record's type, key
    and layout (the layout of the version shown last)."""
    mt = types.get(_node_name(v))
    if mt is None:
        raise DecodeError(f"a change of type {_node_name(v)}, which the generated code does not know")

    def side(s: str) -> Any:
        f = v.get(s)
        if not isinstance(f, dict):
            return None
        return decode(
            mt,
            {
                "type": v.get("type"),
                "path": v.get("path"),
                "key": v.get("node_key"),
                "fields": f,
                "layout": v.get("layout"),
            },
            layouts,
        )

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
    )


@dataclass(frozen=True)
class Changes(Generic[C]):
    """A batch of the change stream and the position after it."""

    changes: list[Change[C]]
    position: str


class Patch:
    """What an update changes: fields set, numbers added (the network API's relative update).
    Generated per node type and profile (``Account.Patch(status=..., add_balance=...)``)."""

    def __init__(self, set: Mapping[str, Any] | None = None, add: Mapping[str, Any] | None = None) -> None:
        self.set = {k: v for k, v in (set or {}).items() if v is not None}
        self.add = {k: v for k, v in (add or {}).items() if v is not None}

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


class _Conn:
    def __init__(self, c: Any) -> None:
        self.http: OliviaDbClient | None = c if isinstance(c, OliviaDbClient) else None
        self.native: Any = None if self.http is not None else c

    def read(self, path: Path, params: Mapping[str, str], listing: bool) -> Json:
        if self.http is not None:
            return self.http.request("GET", f"/v1/aggregates/{path.text}{_query(params)}")
        return cast(Json, self.native.get(path.text, dict(params)).to_json(listing))

    def write(self, method: str, path: Path, body: Json) -> Json:
        if self.http is not None:
            return self.http.request(method, f"/v1/aggregates/{path.text}", body)
        return _checked(self.native.write(method, path.text, body))

    def txn(self, body: Json) -> Json:
        if self.http is not None:
            return self.http.request("POST", "/v1/txn", body)
        return _checked(self.native.txn(body))

    def lookup(self, index: str, key: str) -> list[tuple[str, str, Json | None]]:
        if self.http is not None:
            v = self.http.request("GET", f"/v1/lookup/{enc(index)}{_query({'key': key})}")
            return [
                (
                    str(h.get("path", "")),
                    str(h.get("record", "")),
                    h["root"] if isinstance(h.get("root"), dict) else None,
                )
                for h in v.get("results") or []
            ]
        out: list[tuple[str, str, Json | None]] = []
        for e in self.native.lookup(index, {"key": key}).entries():
            if hasattr(e, "to_json"):
                root = cast(Json, e.to_json("", True))
                record = str(root.get("path", ""))
                out.append((e.hit or record, record, root))
            else:
                out.append((e.hit_path, e.path, None))
        return out

    def search(self, aggregate: str, body: Json) -> list[tuple[Json, float]]:
        if self.http is not None:
            v = self.http.request("POST", f"/v1/search/{enc(aggregate)}", body)
            return [(h, float(h.get("score") or 0.0)) for h in v.get("results") or []]
        return [
            (cast(Json, n.to_json(n.parent or "", True)), float(n.score or 0.0))
            for n in self.native.search(aggregate, body).nodes()
        ]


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
    return _write_body(encode_fields(t.decl, p.set), encode_fields(t.decl, p.add))


Position = Literal["last", "first"] | tuple[Literal["before", "after"], str]


def _insert_op(c: CollPath[Any, Any], new: Any, position: Position | None) -> tuple[Path, Json]:
    o = {f.name: getattr(new, f.name) for f in dataclasses.fields(new)}
    level = ",".join(enc(key_text(o[k])) for k in c.type.key) if c.type.key else None
    rest = {k: v for k, v in o.items() if k not in c.type.key}
    body: Json = {"fields": encode_fields(c.type.decl, rest)}
    if position is not None and position != "last":
        if position == "first":
            body["position"] = "first"
        else:
            body["position"] = {position[0]: f"{level or ''}~{position[1]}"}
    return (c.path if level is None else c.path.level(level)), body


@dataclass(frozen=True)
class Written:
    """A write's answer."""

    version: int
    #: The written node's path, when the answer names it (an insert: a twin's path carries the
    #: ordinal the server gave it).
    path: str | None = None


def _written(v: Json) -> Written:
    p = v.get("path")
    return Written(_version(v), p if isinstance(p, str) else None)


@dataclass(frozen=True)
class Page(Generic[T]):
    """One page of a listing; give ``next`` as ``after=Page.next_of(page)`` for the next one."""

    nodes: list[T]
    #: The next page's start (a cursor as the server gave it); None after the last.
    next: str | None
    version: int


class _Next(str):
    """A page's ``next``, given back as it came (not encoded again)."""


def _cursor(k: Any) -> str:
    if isinstance(k, _Next):
        return str(k)
    parts = k if isinstance(k, (list, tuple)) else [k]
    return ",".join(enc(key_text(p)) for p in parts)


def _list_params(after: Any, to: Any, prefix: Any, limit: int | None, as_of: int | None) -> dict[str, str]:
    p: dict[str, str] = {}
    if after is not None:
        p["after"] = _cursor(after)
    if to is not None:
        p["to"] = _cursor(to)
    if prefix is not None:
        p["prefix"] = _cursor(prefix)
    if limit is not None:
        p["limit"] = str(limit)
    if as_of is not None:
        p["as_of"] = str(as_of)
    return p


def _page(v: Json, f: Callable[[Json], T]) -> Page[T]:
    nxt = v.get("next")
    return Page([f(n) for n in v.get("nodes") or []], _Next(nxt) if isinstance(nxt, str) else None, _version(v))


class Unique(Generic[R]):
    """A lookup through a ``unique`` index: the record's root, or None."""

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


class Db:
    """A typed database over HTTP (``OliviaDbClient``) or the native protocol (``NativeClient``).

    Thread-safe: create one per process over a shared client and use it from every thread. The
    ``Txn`` that ``txn``'s function receives collects one transaction on the calling thread and is
    sent when the function returns: use it only inside that function. Its lifecycle is its
    client's."""

    def __init__(self, client: Any) -> None:
        self._conn = _Conn(client)
        # Writer layouts read over HTTP (``GET /v1/layouts/{id}``), by id (None: not known).
        self._layouts: dict[str, LayoutFields | None] = {}

    def _layout_fields(self, layout: str) -> LayoutFields | None:
        """A writer layout's fields: the connection's descriptors over the native protocol,
        ``GET /v1/layouts/{id}`` over HTTP (once per layout)."""
        if self._conn.http is None:
            return cast("LayoutFields | None", self._conn.native.layout_fields(layout))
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

    @overload
    def get(self, p: Treeable[M], *, tree: Literal[True], each: int | None = None, as_of: int | None = None) -> M: ...
    @overload
    def get(self, p: Gettable[M], *, tree: Literal[False] = False, as_of: int | None = None) -> M: ...
    def get(self, p: Gettable[M], *, tree: bool = False, each: int | None = None, as_of: int | None = None) -> M:
        """Read a node (``tree``: with its subtree, ``as_of``: at a version)."""
        return self._read_one(p, tree, each, as_of)[0]

    @overload
    def get_versioned(
        self, p: Treeable[M], *, tree: Literal[True], each: int | None = None, as_of: int | None = None
    ) -> tuple[M, int]: ...
    @overload
    def get_versioned(
        self, p: Gettable[M], *, tree: Literal[False] = False, as_of: int | None = None
    ) -> tuple[M, int]: ...
    def get_versioned(
        self, p: Gettable[M], *, tree: bool = False, each: int | None = None, as_of: int | None = None
    ) -> tuple[M, int]:
        """The model and the version it was read at."""
        return self._read_one(p, tree, each, as_of)

    def _read_one(self, p: NodePath[M], tree: bool, each: int | None, as_of: int | None) -> tuple[M, int]:
        q: dict[str, str] = {}
        if tree:
            q["tree"] = "true"
        if each is not None:
            q["each"] = str(each)
        if as_of is not None:
            q["as_of"] = str(as_of)
        v = self._conn.read(p.path, q, False)
        return decode(p.type, v, self._layout_fields), _version(v)

    def list(
        self,
        c: Listable[M, Any],
        *,
        after: Any = None,
        to: Any = None,
        prefix: Any = None,
        limit: int | None = None,
        as_of: int | None = None,
    ) -> Page[M]:
        """A page of a listing; ``after``/``to``/``prefix``: a key's first parts (a value or a
        list) or a page's ``next``."""
        v = self._conn.read(c.path, _list_params(after, to, prefix, limit, as_of), True)
        return _page(v, lambda n: decode(c.type, n, self._layout_fields))

    @overload
    def lookup(self, k: Unique[R]) -> R | None: ...
    @overload
    def lookup(self, k: Many[R]) -> _List[LookupHit[R]]: ...
    def lookup(self, k: Unique[R] | Many[R]) -> R | _List[LookupHit[R]] | None:
        """The records an index finds: a unique index's root or None, another's hits."""
        hits = self._conn.lookup(k.index, k.key)
        if isinstance(k, Many):
            return [LookupHit(p, r, None if v is None else decode(k.root, v, self._layout_fields)) for p, r, v in hits]
        if not hits:
            return None
        _, rec, root = hits[0]
        if root is None:
            raise DecodeError(f"{rec}: the profile does not show the record's root")
        return decode(k.root, root, self._layout_fields)

    def search(
        self, s: Searchable[H], text: str, *, budget: int | None = None, limit: int | None = None
    ) -> _List[Scored[H]]:
        """Ranked text search over an aggregate."""
        body: Json = {"query": text}
        if budget is not None:
            body["budget"] = budget
        if limit is not None:
            body["limit"] = limit
        out: _List[Scored[H]] = []
        for v, score in self._conn.search(s.aggregate, body):
            mt = s.hits.get(_node_name(v))
            if mt is None:
                raise DecodeError(f"a search hit of type {_node_name(v)}, which the generated code does not know")
            out.append(Scored(cast(H, decode(mt, v, self._layout_fields)), str(v.get("path", "")), score))
        return out

    def insert(self, c: Insertable[M, N], new: N, *, position: Position | None = None) -> Written:
        path, body = _insert_op(c, new, position)
        return _written(self._conn.write("POST", path, body))

    def update(self, p: Updatable[M, P], patch: P) -> Written:
        return _written(self._conn.write("PATCH", p.path, _patch_body(p.type, patch)))

    def delete(self, p: Deletable[M], *, if_exists: bool = False) -> Written:
        """``if_exists``: a missing node deletes nothing instead of answering 404 (in a transaction)."""
        if if_exists:
            return Written(
                _version(self._conn.txn({"ops": [{"op": "delete", "path": p.path.text, "if_exists": True}]}))
            )
        return _written(self._conn.write("DELETE", p.path, {}))

    def watch(self, *paths: Watchable[C], from_: str = "now", limit: int | None = None) -> Changes[C]:
        """One batch of the change stream under the paths (``GET /v1/changes``, HTTP): the changes
        after ``from_`` (``start``, ``now`` or a record's position) up to ``limit``, and the
        position after them. The native protocol streams changes instead: ``watch_stream``."""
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

    def watch_stream(self, *paths: Watchable[C], from_: str = "now") -> Generator[Change[C], None, None]:
        """The changes as they come, over the native protocol's change stream, until the iterator is
        closed (the stream is then cancelled). Over HTTP, read batches with ``watch``."""
        if self._conn.native is None:
            raise TypeError(
                "the change stream as it comes needs the native protocol; over HTTP read batches with watch"
            )
        types = {k: m for p in paths for k, m in p.watch_types().items()}
        stream = self._conn.native.changes([p.path.text for p in paths], from_)
        try:
            for c in stream:
                yield change_of(c.to_json(), types, self._layout_fields)
        finally:
            stream.close()

    def get_untyped(self, p: Path, *, tree: bool = False, as_of: int | None = None) -> Node:
        """A node of any type, by an untyped path."""
        q: dict[str, str] = {"tree": "true"} if tree else {}
        if as_of is not None:
            q["as_of"] = str(as_of)
        return Node.from_json(self._conn.read(p, q, False))

    def list_untyped(
        self, p: Path, *, after: Any = None, limit: int | None = None, as_of: int | None = None
    ) -> Page[Node]:
        """A page of a listing, by an untyped path."""
        return _page(self._conn.read(p, _list_params(after, None, None, limit, as_of), True), Node.from_json)

    def _commit(self, t: Txn) -> Written:
        return _written(self._conn.txn({"ops": t.ops}))

    @contextmanager
    def txn(self) -> Iterator[Txn]:
        """Operations as one transaction, all or none: the block collects them (reads in it are
        sent at once), and they are sent as one ``POST /v1/txn`` at its end, none when it raises.
        A 412 is raised; ``run_txn`` runs a function again on it."""
        t = Txn(self)
        yield t
        t.written = self._commit(t)

    def run_txn(self, f: Callable[[Txn], None]) -> Written:
        """``f``'s operations as one transaction; an answer 412 (a precondition of
        ``unchanged_since`` or ``update_checked`` failed) runs ``f`` again, at most
        ``TXN_RETRIES`` times."""
        last: OliviaDbError | None = None
        for _ in range(TXN_RETRIES + 1):
            t = Txn(self)
            f(t)
            try:
                return self._commit(t)
            except OliviaDbError as e:
                if e.status != 412:
                    raise
                last = e
        assert last is not None
        raise last


class Txn:
    """The operations of one transaction (``Db.txn``, ``Db.run_txn``)."""

    def __init__(self, db: Db) -> None:
        self._db = db
        self.ops: _List[Json] = []
        #: The transaction's answer, after the ``with`` block of ``Db.txn``.
        self.written: Written | None = None

    def get(self, p: Gettable[M]) -> tuple[M, int]:
        """Read a node now; its version is what ``unchanged_since`` takes."""
        return self._db.get_versioned(p)

    def insert(self, c: Insertable[M, N], new: N, *, position: Position | None = None) -> None:
        path, body = _insert_op(c, new, position)
        self.ops.append({"op": "insert", "path": path.text, **body})

    def update(self, p: Updatable[M, P], patch: P) -> None:
        self.ops.append({"op": "update", "path": p.path.text, **_patch_body(p.type, patch)})

    def delete(self, p: Deletable[M], *, if_exists: bool = False) -> None:
        op: Json = {"op": "delete", "path": p.path.text}
        if if_exists:
            op["if_exists"] = True
        self.ops.append(op)

    def unchanged_since(self, p: NodePath[Any], version: int) -> None:
        """The transaction applies only if the node is as it was at ``version`` (412 otherwise)."""
        self.ops.append({"op": "unchanged", "path": p.path.text, "since": to_json(version)})

    def update_checked(self, p: Gettable[M], f: Callable[[M], M]) -> None:
        """Read the node, give its model to ``f`` for a changed copy (``dataclasses.replace``), and
        write back the fields that changed, on the condition that the node is unchanged since the
        read (a 412 makes ``Db.run_txn`` run the transaction again). The path must be one the
        profile lets update."""
        if not isinstance(p, Updatable):
            raise TypeError(f"{p}: the profile does not update this type")
        model, version = self._db.get_versioned(p)
        before = encode_fields(p.type.decl, _writable(p.type, model))
        after = encode_fields(p.type.decl, _writable(p.type, f(model)))
        changed = {k: v for k, v in after.items() if before.get(k) != v}
        self.unchanged_since(p, version)
        if changed:
            self.ops.append({"op": "update", "path": p.path.text, "fields": changed})


def _writable(t: ModelType[Any], m: Any) -> dict[str, Any]:
    return {k: getattr(m, k) for k in t.writable if getattr(m, k, None) is not None}
