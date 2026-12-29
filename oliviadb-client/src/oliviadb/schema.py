# SPDX-License-Identifier: Apache-2.0
"""Code-first schemas: dataclasses with metadata become the ``.olv`` schema text.

    from dataclasses import dataclass
    from oliviadb import schema as olv

    @olv.aggregate()
    @dataclass
    class Customer:
        id: str = olv.key("string(12)")
        name: str = olv.field("string(80)", pii="name")

    @olv.child(Customer, unique=True)
    @dataclass
    class Account:
        number: str = olv.key("string(20)")
        balance: Decimal = olv.field("decimal(18,2)")

    bank = olv.Schema("bank", 1, Customer, Account)
    print(bank.olv())

The ``.olv`` text is the source of truth (docs/schema-language.md): this module only writes it,
in the layout of ``oliviadb schema fmt``. Nothing is inferred that the schema language needs
spelled out: a text type with a size (``string(80)``) and a decimal's precision and scale are
written by the class's author. Field numbers are kept in the schema's lock file.
``bool``, ``int`` (``int64``),
``float`` (``float64``), ``date``, ``datetime`` (``timestamp``) and unsized ``str`` (``text``)
need no type, and an ``enum.Enum`` becomes ``enum { NAME = "value" }``.

``python -m oliviadb.schema MODULE [--out FILE] [--plan DEPLOYED]`` emits (and plans) the
schema of the module's ``SCHEMA`` object. ``Schema.deploy_dev`` is the opt-in, dev-only deploy
(it refuses incompatible changes; production uses ``oliviadb schema plan`` and a deploy).
"""

from __future__ import annotations

import argparse
import dataclasses
import datetime
import enum
import importlib
import os
import re
import shutil
import subprocess
import sys
import types
import typing
import warnings
from collections.abc import Sequence
from typing import Any, cast

__all__ = [
    "DEV_DEPLOY_ENV",
    "DeployRefused",
    "Index",
    "Profile",
    "Schema",
    "SchemaError",
    "aggregate",
    "bytes_",
    "child",
    "children",
    "condition",
    "decimal",
    "field",
    "key",
    "projection",
    "ref",
    "string",
    "value",
    "version",
]

_META = "oliviadb"
DEV_DEPLOY_ENV = "OLIVIADB_DEV_AUTO_DEPLOY"
_INFER: dict[Any, str] = {
    bool: "bool",
    int: "int64",
    float: "float64",
    datetime.date: "date",
    datetime.datetime: "timestamp",
    str: "text",
}


# The marks give the class back as it is, so that type checkers keep it.
_C = typing.TypeVar("_C", bound=type)


class SchemaError(Exception):
    """A class does not describe a valid schema (the message names the class and field).

    >>> try:
    ...     Schema("bad", 1, object).olv()
    ... except SchemaError as e:
    ...     "object" in str(e)
    True
    """


class _CliError(SchemaError):
    """Running the `oliviadb` CLI failed (missing binary or OS error)."""


class DeployRefused(SchemaError):
    """``oliviadb schema plan`` refused the change, or the dev deploy was not switched on."""


def string(n: int, collation: str | None = None) -> str:
    """Return a schema ``string(n)`` type expression, with optional ``collation``.

    >>> string(40)
    'string(40)'
    >>> string(40, "nocase")
    'string(40, nocase)'
    """
    return f"string({n}, {collation})" if collation else f"string({n})"


def decimal(precision: int, scale: int | None = None) -> str:
    """Return a schema ``decimal(precision[,scale])`` type expression.

    >>> decimal(12, 2)
    'decimal(12,2)'
    """
    return f"decimal({precision})" if scale is None else f"decimal({precision},{scale})"


def bytes_(n: int) -> str:
    """Return a schema ``bytes(n)`` fixed-maximum-length byte string type expression.

    >>> bytes_(16)
    'bytes(16)'
    """
    return f"bytes({n})"


def ref(path: str, on_delete: str | None = None) -> str:
    """Return a schema ``ref <path>`` type expression, with optional ``on_delete`` action
    (for example ``"restrict"``, ``"cascade"`` or ``"set null"``).

    >>> ref("Customer", on_delete="restrict")
    'ref Customer on delete restrict'
    """
    return f"ref {path}" + (f" on delete {on_delete}" if on_delete else "")


def key(type: str | None = None, *, desc: bool = False) -> Any:
    """A key part of the record (a dataclass field, in the order of the class)."""
    return dataclasses.field(metadata={_META: {"key": True, "type": type, "desc": desc}})


def field(
    number: int | str | None = None,
    type: str | None = None,
    *,
    pii: bool | str = False,
    label: str | None = None,
    description: str | None = None,
    optional: bool = False,
    renamed_from: str | Sequence[str] = (),
) -> Any:
    """A field. Its number may be left out (``field()``, ``field("string(80)")``): ``oliviadb`` keeps
    the numbers in the schema's lock file, and a renamed field then says ``renamed_from``. A number
    that is written is the field's identity, never reused for another type.

    ``optional=True`` declares the field ``optional`` (it may have no value). So does a type hint
    of ``Optional[X]`` or ``X | None``.
    """
    if isinstance(number, str):
        if type is not None:
            raise SchemaError(f"field({number!r}, {type!r}): the type is given twice")
        number, type = None, number
    former = (renamed_from,) if isinstance(renamed_from, str) else tuple(renamed_from)
    md = {
        "number": number,
        "type": type,
        "pii": pii,
        "label": label,
        "description": description,
        "optional": optional,
        "renamed_from": former,
    }
    return dataclasses.field(metadata={_META: md})


def discriminator() -> Any:
    """The discriminator of a ``variant on``, declared by a case class that stands for several members
    (``kind: Literal["company", "trust"] = olv.discriminator()``) and by the unknown case."""
    return dataclasses.field(metadata={_META: {"discriminator": True}})


def case(base: type, **members: str) -> typing.Callable[[_C], _C]:
    """Marks a subclass of ``base`` as a case of its ``variant on``: ``@olv.case(Party, person="P")``,
    each keyword an enum member and its stored code. A class of one member does not declare the
    discriminator; a class of several does (:func:`discriminator`)."""

    def wrap(cls: _C) -> _C:
        node = _variant_base(cls, base)
        if not members:
            raise SchemaError(f'{cls.__name__}: a case names its member and code, olv.case(Base, name="C")')
        taken = {m for _, ms in node.cases for m in ms}
        if taken & set(members):
            raise SchemaError(f"{cls.__name__}: member {sorted(taken & set(members))[0]} has a class already")
        _case_class(cls, base)
        if len(members) == 1:
            setattr(cls, str(node.discriminator), next(iter(members)))
        node.cases.append((cls, dict(members)))
        return cls

    return wrap


def unknown_case(base: type) -> typing.Callable[[_C], _C]:
    """Marks the class a node is read as when its member has no case class (a newer schema): the
    common fields and, in ``olv.discriminator()``, the member's name."""

    def wrap(cls: _C) -> _C:
        node = _variant_base(cls, base)
        _case_class(cls, base)
        node.fallback = cls
        return cls

    return wrap


def _variant_base(cls: type, base: type) -> _Node:
    node = _node(base)
    if node.discriminator is None:
        raise SchemaError(f"{base.__name__}: declare discriminator= on @aggregate or @child to give it cases")
    if not issubclass(cls, base) or cls is base:
        raise SchemaError(f"{cls.__name__}: a case is a subclass of {base.__name__}")
    return node


def _case_class(cls: type, base: type) -> None:
    if "__dataclass_fields__" in cls.__dict__ and not _is_pydantic(cls):
        # A second pass would find no marks left and declare the case with no fields.
        raise SchemaError(f"{cls.__name__}: a case takes no @dataclass of its own, olv.case makes it one")
    if not _is_pydantic(cls):
        frozen = typing.cast(Any, base).__dataclass_params__.frozen
        dataclasses.dataclass(kw_only=True, frozen=frozen)(cls)  # changes the class in place
    _keep_marks(cls)
    cls.__olv_case_of__ = base  # type: ignore[attr-defined]


def children() -> Any:
    """The fetched children of one type: ``orders: Children[Order] = olv.children()``. Not a field
    of the schema."""
    from .model import Children

    return dataclasses.field(default_factory=Children, compare=False, repr=False, metadata={_META: {"children": True}})


def version() -> Any:
    """Shows the version the node was read at: ``version: Version = olv.version()``. Not a field of
    the schema; ``None`` on an object the application made."""
    return dataclasses.field(default=None, compare=False, repr=False, metadata={_META: {"version": True}})


def projection(of: type) -> typing.Callable[[_C], _C]:
    """A class that reads part of the node of ``of``: it declares the fields it reads (``olv.field()``
    takes the type from ``of``) and is read only."""

    def wrap(cls: _C) -> _C:
        _node(of)
        type.__setattr__(of, "__olv_projected__", True)
        if not _is_pydantic(cls) and not dataclasses.is_dataclass(typing.cast(object, cls)):
            dataclasses.dataclass(cls)  # changes the class in place
        _keep_marks(cls)
        cls.__olv_projection__ = of  # type: ignore[attr-defined]
        return cls

    return wrap


def value(cls: _C) -> _C:
    """A value type: a frozen dataclass of one field, stored as that field."""
    if not dataclasses.is_dataclass(typing.cast(object, cls)):
        dataclasses.dataclass(frozen=True)(cls)  # changes the class in place
    if len(dataclasses.fields(cls)) != 1:
        raise SchemaError(f"{cls.__name__}: a value type has exactly one field")
    cls.__olv_value__ = dataclasses.fields(cls)[0].name  # type: ignore[attr-defined]
    return cls


@dataclasses.dataclass(frozen=True)
class _Condition:
    name: str
    expression: str
    raises: type[Exception] | None = None


def is_absent(field: object) -> bool:
    """In a condition of a model (``check``, ``where``): the field has no value."""
    absent = getattr(field, "_is_absent", None)
    if absent is None:
        raise TypeError("is_absent is of a field in a condition: lambda c: olv.is_absent(c.<field>)")
    return cast(bool, absent())


def not_(condition: object) -> bool:
    """In a condition of a model: the condition does not hold."""
    negated = getattr(condition, "_negated", None)
    if negated is None:
        raise TypeError("not_ is of a condition on fields: lambda c: olv.not_(c.<field> >= 1)")
    return cast(bool, negated())


def condition(name: str, expression: str, *, raises: type[Exception] | None = None) -> Any:
    """``condition NAME: [after] EXPRESSION`` of a node type (``schema.md`` 4.13): a class attribute
    without an annotation, asked for by ``tx.require(address, lambda c: c.attribute)``."""
    return _Condition(name, expression, raises)


@dataclasses.dataclass
class _Node:
    name: str
    parent: type | None
    ordered: bool
    unique: bool
    duplicate: bool
    root: str | None = None
    options: tuple[str, ...] = ()
    not_found: type[Exception] | None = None
    already_exists: type[Exception] | None = None
    discriminator: str | None = None
    discriminator_number: int | None = None
    cases: list[tuple[type, dict[str, str]]] = dataclasses.field(default_factory=list)
    fallback: type | None = None


def _mark(cls: _C, node: _Node) -> _C:
    if not _is_pydantic(cls) and not dataclasses.is_dataclass(typing.cast(object, cls)):
        dataclasses.dataclass(cls)  # changes the class in place
    _keep_marks(cls)
    cls.__olv__ = node  # type: ignore[attr-defined]
    return cls


def aggregate(
    name: str | None = None,
    *,
    root: str | None = None,
    ordered: bool = False,
    duplicate: bool = False,
    subject: str | None = None,
    history: str | None = None,
    removed: Sequence[str] = (),
    not_found: type[Exception] | None = None,
    already_exists: type[Exception] | None = None,
    discriminator: str | None = None,
    discriminator_number: int | None = None,
) -> typing.Callable[[_C], _C]:
    """Marks a dataclass as an aggregate's root type. ``removed`` names fields that are gone on
    purpose (needed when the same change adds a field). ``discriminator`` names the field of a
    ``variant on``, whose cases are :func:`case` classes."""
    opts = tuple(
        x for x in (f"history {history}" if history else None, f"subject {_name(subject)}" if subject else None) if x
    )
    opts += tuple(f"removed {_name(x)}" for x in removed)

    def wrap(cls: _C) -> _C:
        node = _Node(name or cls.__name__, None, ordered, False, duplicate, root, opts, not_found, already_exists)
        node.discriminator, node.discriminator_number = discriminator, discriminator_number
        return _mark(cls, node)

    return wrap


def child(
    parent: type,
    name: str | None = None,
    *,
    unique: bool = False,
    duplicate: bool = False,
    ordered: bool = False,
    removed: Sequence[str] = (),
    not_found: type[Exception] | None = None,
    already_exists: type[Exception] | None = None,
    discriminator: str | None = None,
    discriminator_number: int | None = None,
) -> typing.Callable[[_C], _C]:
    """Marks a dataclass as a child type of ``parent``; ``duplicate`` allows twins."""
    opts = tuple(f"removed {_name(x)}" for x in removed)

    def wrap(cls: _C) -> _C:
        node = _Node(name or cls.__name__, parent, ordered, unique, duplicate, None, opts, not_found, already_exists)
        node.discriminator, node.discriminator_number = discriminator, discriminator_number
        return _mark(cls, node)

    return wrap


@dataclasses.dataclass
class Index:
    """``index NAME on PATH(FIELD [desc], ...) [unique] [async]``; ``on`` is a marked class."""

    name: str
    on: type
    fields: Sequence[str]
    unique: bool = False
    async_: bool = False
    raises: type[Exception] | None = None


# The profile statements of the schema language, checked when the schema is written so that a
# typing slip is reported by the program that declares it and not by the server at its start.
_SETTINGS: dict[str, tuple[str, str]] = {
    "identity": (
        r'\s+(?:`[^`]*`|[A-Za-z_#@$][A-Za-z0-9_#@$-]*)\s+(?:`[^`]*`|[A-Za-z_#@$][A-Za-z0-9_#@$-]*)\s+"(?:[^"\\]|\\.)*"',
        'identity KIND ATTRIBUTE "VALUE"',
    ),
    "mode": (
        r"\s+(?:enforce|observe)",
        "mode enforce|observe",
    ),
    "consistency": (
        r"\s+(?:strong|follower(?:\s+max_lag\s+[0-9]+(?:ms|s|min|m|h|d|w|y))?)(?:\s*,\s*as_of\s+allowed)?",
        "consistency strong|follower [max_lag DURATION][, as_of allowed]",
    ),
    "txn": (
        r"\s+scope\s+(?:aggregate|cross(?:\s+max\s+(?:[2-9]|[1-9][0-9]+)\s+records)?(?:\s+on\s*\(\s*(?:`[^`]*`|[A-Za-z_#@$][A-Za-z0-9_#@$-]*)(?:\s*,\s*(?:`[^`]*`|[A-Za-z_#@$][A-Za-z0-9_#@$-]*))*\s*\))?)",
        "txn scope aggregate | txn scope cross [max N records] [on (A, B)], N at least 2",
    ),
    "purpose": (
        r'\s+"(?:[^"\\]|\\.)*"',
        'purpose "TEXT"',
    ),
    "idempotency": (
        r"\s+keep\s+[0-9]+(?:ms|s|min|m|h|d|w|y)",
        "idempotency keep DURATION (1h, 7d)",
    ),
    "rows": (
        r"\s+\S+\s+(?:all|via\s+(?:`[^`]*`|[A-Za-z_#@$][A-Za-z0-9_#@$-]*)|where\s+(?:`[^`]*`|[A-Za-z_#@$][A-Za-z0-9_#@$-]*)\s*(?:=|!=|\bin\b)\s*\S.*)",
        "rows TYPE all | rows TYPE via FIELD | rows TYPE where FIELD =|!=|in VALUES",
    ),
    "mask": (
        r"\s+\S+\s+(?:redact|token|partial\s*\(\s*[0-9]+\s*(?:,\s*fixed\s*)?\))",
        "mask TYPE.FIELD redact|token|partial(N)|partial(N, fixed)",
    ),
    "pii": (
        r"\s+masked(?:\s+on\s+(?:`[^`]*`|[A-Za-z_#@$][A-Za-z0-9_#@$-]*)(?:\s*,\s*(?:`[^`]*`|[A-Za-z_#@$][A-Za-z0-9_#@$-]*))*)?",
        "pii masked [on AGGREGATE, ...]",
    ),
    "approve": (
        r"\s+proposals\s+of\s+(?:`[^`]*`|[A-Za-z_#@$][A-Za-z0-9_#@$-]*)(?:\s*,\s*(?:`[^`]*`|[A-Za-z_#@$][A-Za-z0-9_#@$-]*))*",
        "approve proposals of PROFILE, ...",
    ),
    "quota": (
        r"\s+[0-9]+\s+calls\s*/\s*(?:s|min|h)",
        "quota N calls/s|min|h",
    ),
    "ims": (
        r"\s*\{[\s\S]*\}",
        "ims { ... }",
    ),
}
_GRANTS = frozenset(["get", "list", "range", "update", "insert", "delete", "lookup", "search", "watch", "propose"])


def _check_grant(profile: str, text: str) -> None:
    """Refuses a grant whose path ends wrong for its verb, in the server's words."""
    words = re.sub(r"//[^\n]*", "", text).split()
    if words[:1] == ["propose"]:
        words = words[1:]
    if len(words) < 2:
        return
    verb, path = words[0], words[1]
    last = path.rsplit("/", 1)[-1]
    key = last == "*" or (len(last) > 2 and last[0] == "{" and last[-1] == "}")
    if verb in ("get", "update", "delete") and not key and last != "**":
        why = "names one node: end the path with a key ({name} or *)"
    elif verb in ("list", "range", "insert") and (key or last == "**"):
        why = "names a type of nodes: end the path with a type"
    else:
        return
    raise SchemaError(f"profile {profile}: {verb} {path}: {verb} {why}")


def _check_setting(profile: str, text: str) -> None:
    """Refuses a profile setting that the server would not parse."""
    bare = re.sub(r'("(?:[^"\\]|\\.)*")|//[^\n]*', lambda m: m.group(1) or "", text).strip()
    word = re.match(r"[a-z_]*", bare).group(0)  # type: ignore[union-attr]
    if word in _GRANTS:
        return
    where = f"profile {profile!r}: setting {text!r}"
    if word not in _SETTINGS:
        raise SchemaError(
            f"{where}: a setting starts with identity, mode, consistency, txn scope, purpose, idempotency, "
            "rows, mask, pii masked, approve proposals, quota or ims"
        )
    pattern, form = _SETTINGS[word]
    if not re.fullmatch(word + pattern, bare):
        raise SchemaError(f"{where}: write it as {form}")


@dataclasses.dataclass
class Profile:
    """A profile, its settings and grants written as the schema language writes them."""

    name: str
    grants: Sequence[str]
    service: str | None = None
    agent: str | None = None
    settings: Sequence[str] = ()


def _node(cls: type) -> _Node:
    n = getattr(cls, "__olv__", None)
    if not isinstance(n, _Node):
        raise SchemaError(f"{cls.__name__}: not marked with @aggregate or @child")
    return n


def _path(cls: type) -> str:
    n = _node(cls)
    return n.name if n.parent is None else f"{_path(n.parent)}/{n.name}"


def _is_pydantic(cls: type) -> bool:
    return hasattr(cls, "model_fields") and hasattr(cls, "model_config")


@dataclasses.dataclass
class _Member:
    """One attribute of a marked class: its annotation, its mark and the type its annotation's
    standard words say (``max_length``, ``max_digits``)."""

    name: str
    hint: Any
    mark: typing.Mapping[str, Any] | None
    sized: str | None


def _sized(hint: Any, words: Sequence[Any]) -> str | None:
    length = digits = places = None
    for w in words:
        length = getattr(w, "max_length", None) or length
        digits = getattr(w, "max_digits", None) or digits
        places = getattr(w, "decimal_places", None) if places is None else places
    h, _ = _unwrap_optional(hint)
    if h is str and length is not None:
        return string(length)
    if digits is not None:
        return decimal(digits, places)
    return None


def _mark_of(words: Sequence[Any]) -> typing.Mapping[str, Any] | None:
    return next((w.metadata[_META] for w in words if isinstance(w, dataclasses.Field) and _META in w.metadata), None)


def _keep_marks(cls: type) -> None:
    """Notes the marks of a pydantic model while it still has them: pydantic drops a dataclass
    field's metadata, and rebuilding a forward reference drops what was assigned."""
    if _is_pydantic(cls):
        model: Any = cls
        cls.__olv_marks__ = {  # type: ignore[attr-defined]
            name: _mark_of([getattr(info, "_original_assignment", None), *info.metadata])
            for name, info in model.model_fields.items()
        }


def _members(cls: type) -> list[_Member]:
    """The attributes of a dataclass or a pydantic model. A mark is the default value
    (``= olv.field(..)``) or a word of the annotation (``Annotated[str, olv.field(..)]``)."""
    out: list[_Member] = []
    if _is_pydantic(cls):
        model: Any = cls
        model.model_rebuild()
        for name, info in model.model_fields.items():
            words = list(info.metadata)
            mark = model.__dict__.get("__olv_marks__", {}).get(name) or _mark_of(words)
            constraints = [c for w in words for c in (w, *getattr(w, "metadata", ()))]
            out.append(_Member(name, info.annotation, mark, _sized(info.annotation, constraints)))
        return out
    hints = typing.get_type_hints(cls)
    extras = typing.get_type_hints(cls, include_extras=True)
    for f in dataclasses.fields(typing.cast(Any, cls)):
        words = list(getattr(extras[f.name], "__metadata__", ()))
        constraints = [c for w in words for c in (w, *getattr(w, "metadata", ()))]
        mark = f.metadata.get(_META) or _mark_of(words)
        out.append(_Member(f.name, hints[f.name], mark, _sized(hints[f.name], constraints)))
    return out


def _unwrap_optional(h: Any) -> tuple[Any, bool]:
    """``(X, True)`` for ``Optional[X]`` and ``X | None``; ``(h, False)`` for anything else."""
    if typing.get_origin(h) in (typing.Union, getattr(types, "UnionType", typing.Union)):
        args = [a for a in typing.get_args(h) if a is not type(None)]
        if len(args) == 1 and len(args) != len(typing.get_args(h)):
            return args[0], True
    return h, False


def _type_of(cls: type, m: _Member) -> str:
    if m.mark is not None and m.mark.get("type"):
        return str(m.mark["type"])
    h, _ = _unwrap_optional(m.hint)
    if isinstance(h, type) and hasattr(h, "__olv_value__"):
        (inner,) = _members(h)
        return _type_of(h, inner)
    if m.sized is not None:
        return m.sized
    from .model import Ref

    if typing.get_origin(h) is Ref:
        return ref(_path(typing.get_args(h)[0]))
    if isinstance(h, type) and issubclass(h, enum.Enum):
        return "enum { " + ", ".join(f'{m.name} = "{m.value}"' for m in h) + " }"
    if h in _INFER:
        return _INFER[h]
    raise SchemaError(f"{cls.__name__}.{m.name}: give its type (string(n), decimal(p,s), bytes(n), ...)")


_PLAIN_IDENT = re.compile(r"[A-Za-z_#@$][A-Za-z0-9_#@$]*(-[A-Za-z0-9_#@$]+)*")


def _name(s: str) -> str:
    return s if _PLAIN_IDENT.fullmatch(s) else f"`{s}`"


def _q(s: str) -> str:
    escaped = s.replace("\\", "\\\\").replace('"', '\\"')
    return '"' + escaped.replace("\n", "\\n").replace("\t", "\\t") + '"'


def _field_line(num: int | None, name: str, t: str, md: typing.Mapping[str, Any], optional: bool) -> str:
    pii = md["pii"]
    line = (f"{num} " if num is not None else "") + f"{_name(name)}: {t}"
    for old in md["renamed_from"]:
        line += f" renamed from {_name(old)}"
    if md.get("optional") or optional:
        line += " optional"
    if pii:
        line += " pii" if pii is True else f" pii({pii})"
    if md["label"]:
        line += " " + _q(md["label"])
    if md["description"]:
        line += " description " + _q(md["description"])
    return line


def _case_members(base: type, cls: type) -> list[_Member]:
    """The fields a case class adds to its base."""
    common = {m.name for m in _members(base)}
    disc = _node(base).discriminator
    return [m for m in _members(cls) if m.name not in common and m.name != disc and m.mark is not None]


def _discriminator_type(n: _Node) -> str:
    return "enum { " + ", ".join(f"{m} = {_q(c)}" for _, ms in n.cases for m, c in ms.items()) + " }"


def _emit_variant(cls: type, n: _Node, ind: str, numbers: set[int], out: list[str]) -> None:
    disc = str(n.discriminator)
    if not n.cases:
        raise SchemaError(f"{cls.__name__}: discriminator {disc} and no olv.case class")
    num = n.discriminator_number
    prefix = f"{num} " if num is not None else ""
    out.append(f"{ind}  {prefix}{_name(disc)}: {_discriminator_type(n)}")
    out.append(f"{ind}  variant on {_name(disc)} {{")
    for case_cls, members in n.cases:
        out.append(f"{ind}    {', '.join(_name(m) for m in members)} {{")
        for f in _case_members(cls, case_cls):
            md = typing.cast("typing.Mapping[str, Any]", f.mark)
            optional = _unwrap_optional(f.hint)[1] or bool(md.get("optional"))
            if optional:
                raise SchemaError(f"{case_cls.__name__}.{f.name}: a field of a case cannot be optional")
            num = md["number"]
            if num is not None:
                if num in numbers:
                    raise SchemaError(f"{case_cls.__name__}: field number {num} used twice")
                numbers.add(num)
            out.append(f"{ind}      " + _field_line(num, f.name, _type_of(case_cls, f), md, False))
        out.append(f"{ind}    }}")
    out.append(f"{ind}  }}")


def _emit(cls: type, ind: str, out: list[str]) -> None:
    n = _node(cls)
    keys, fields = [], []
    key_names: set[str] = set()
    numbers: dict[int, str] = {}
    optional_hint: dict[str, bool] = {}
    for f in _members(cls):
        md = f.mark
        if md is not None and (md.get("children") or md.get("version") or md.get("discriminator")):
            continue
        if md is None:
            raise SchemaError(f"{cls.__name__}.{f.name}: use olv.key(...) or olv.field(number, ...)")
        t = _type_of(cls, f)
        optional_hint[f.name] = _unwrap_optional(f.hint)[1]
        if md.get("key"):
            if md.get("optional") or optional_hint[f.name]:
                raise SchemaError(f"{cls.__name__}.{f.name}: a key part cannot be optional")
            if f.name in key_names:
                raise SchemaError(f"{cls.__name__}: duplicate key part {f.name}")
            key_names.add(f.name)
            keys.append(f"{_name(f.name)}: {t}" + (" desc" if md["desc"] else ""))
        else:
            num = md["number"]
            if num is not None:
                if not isinstance(num, int) or isinstance(num, bool) or num < 1:
                    raise SchemaError(f"{cls.__name__}.{f.name}: field numbers must be positive integers")
                if num in numbers:
                    raise SchemaError(f"{cls.__name__}: field number {num} used twice")
                numbers[num] = f.name
            fields.append((num, f.name, t, md))
    suffix = " unique" if n.unique else " duplicate"
    if n.parent is None:
        head = f"aggregate {_name(n.name)}" + (f" root {_name(n.root)}" if n.root else "") + " {"
        out.append(head)
        if keys:
            out.append(f"{ind}  key {', '.join(keys)}" + (" duplicate" if n.duplicate else ""))
        elif n.ordered:
            out.append(f"{ind}  ordered")
        for o in n.options:
            out.append(f"{ind}  {o}")
    else:
        if keys:
            if not (n.unique or n.duplicate):
                warnings.warn(
                    f"{_node(n.parent).name}/{n.name}: says neither unique nor duplicate; 0.7 emits duplicate, "
                    "0.8 will emit unique; write the one you mean",
                    FutureWarning,
                    stacklevel=2,
                )
            head = f"{ind}child {_name(n.name)} [{', '.join(keys)}]{suffix} {{"
        else:
            head = f"{ind}child {_name(n.name)}{' ordered' if n.ordered else ''} {{"
        out.append(head)
        for o in n.options:
            out.append(f"{ind}  {o}")
    for num, name, t, md in fields:
        out.append(f"{ind}  " + _field_line(num, name, t, md, optional_hint[name]))
    if n.discriminator is not None:
        _emit_variant(cls, n, ind, set(numbers), out)
    for v in cls.__dict__.values():
        if isinstance(v, _Condition):
            out.append(f"{ind}  condition {_name(v.name)}: {v.expression}")


class Schema:
    """The classes of one schema file: ``Schema(name, version, *classes, indexes=, profiles=)``.

    >>> from dataclasses import dataclass
    >>> @aggregate("Customer", history="7y")
    ... @dataclass
    ... class Customer:
    ...     id: str = key("string(12)")
    ...     name: str = field(1, "string(80)")
    >>> @child(Customer, "Order", unique=True)
    ... @dataclass
    ... class Order:
    ...     seq: int = key("int64")
    >>> s = Schema(
    ...     "shop",
    ...     1,
    ...     Customer,
    ...     Order,
    ...     indexes=[Index("customer_by_name", Customer, ["name"])],
    ...     profiles=[Profile("app", ["get Customer/{id}/**"], service="app")],
    ... )
    >>> "aggregate Customer" in s.olv() and "child Order" in s.olv()
    True
    """

    def __init__(
        self,
        name: str,
        version: int,
        *classes: type,
        indexes: Sequence[Index] = (),
        profiles: Sequence[Profile] = (),
    ) -> None:
        self.name, self.version = name, version
        self.classes, self.indexes, self.profiles = classes, tuple(indexes), tuple(profiles)

    def olv(self) -> str:
        """The schema as ``.olv`` text, in the canonical layout.

        Raises :class:`SchemaError` if a class is not marked with ``@aggregate`` or ``@child``,
        or if a ``@child`` class names a parent that is not among the schema's classes.
        """
        out = [f"schema {_name(self.name)} version {self.version}"]
        present = set(self.classes)
        for c in self.classes:
            parent = _node(c).parent
            if parent is not None and parent not in present:
                raise SchemaError(f"{c.__name__}: its parent {parent.__name__} is not among the classes")
        roots = [c for c in self.classes if _node(c).parent is None]
        for r in roots:
            out.append("")
            self._tree(r, "", out)
        for idx, i in enumerate(self.indexes):
            if idx == 0:
                out.append("")
            parts = ", ".join(i.fields)
            flags = (" unique" if i.unique else "") + (" async" if i.async_ else "")
            out.append(f"index {_name(i.name)} on {_path(i.on)}({parts}){flags}")
        for p in self.profiles:
            who = f" for service {_q(p.service)}" if p.service else (f" for agent {_q(p.agent)}" if p.agent else "")
            out.append("")
            out.append(f"profile {_name(p.name)}{who} {{")
            for setting in p.settings:
                _check_setting(p.name, setting)
            for line in (*p.settings, *p.grants):
                _check_grant(p.name, line)
            has_consistency = any(s.lstrip().startswith("consistency ") for s in p.settings)
            has_txn = any(s.lstrip().startswith("txn scope ") for s in p.settings)
            if not has_consistency:
                out.append("  consistency strong")
            if not has_txn:
                out.append("  txn scope aggregate")
            out.extend(f"  {s}" for s in p.settings)
            out.extend(f"  {g}" for g in p.grants)
            out.append("}")
        return "\n".join(out) + "\n"

    def _tree(self, cls: type, ind: str, out: list[str]) -> None:
        _emit(cls, ind, out)
        for c in self.classes:
            if _node(c).parent is cls:
                self._tree(c, ind + "  ", out)
        out.append(f"{ind}}}")

    def write(self, path: str) -> None:
        """Write the ``.olv`` schema text produced by :meth:`olv` to ``path`` (UTF-8)."""
        with open(path, "w", encoding="utf-8") as f:
            f.write(self.olv())

    def plan(self, deployed: str, *, oliviadb: str | None = None, label: str | None = None) -> tuple[int, str]:
        """``oliviadb schema plan`` of this schema against a deployed file or store: (exit code, text)."""
        return _run_plan(self, deployed, oliviadb, label=label)

    def deploy_dev(self, target: str, *, deployed: str | None = None, oliviadb: str | None = None) -> bool:
        """DEV ONLY. Writes this schema to ``target`` (the file a development server names as its
        schema) when ``OLIVIADB_DEV_AUTO_DEPLOY=1`` is set and the plan against the file already
        there (or ``deployed``) has no breaking change; raises ``DeployRefused`` otherwise.
        Returns whether it wrote. Production deploys through plan and a reviewed deploy."""
        if os.environ.get(DEV_DEPLOY_ENV) != "1":
            raise DeployRefused(f"dev auto-deploy is off: set {DEV_DEPLOY_ENV}=1 (development only)")
        old = deployed or target
        if os.path.exists(old):
            code, text = self.plan(old, oliviadb=oliviadb)
            if code != 0:
                raise DeployRefused(f"schema plan refused the change:\n{text}")
            with open(old, encoding="utf-8") as f:
                if f.read() == self.olv():
                    return False
        self.write(target)
        return True


def _cli(oliviadb: str | None) -> str:
    exe = oliviadb or os.environ.get("OLIVIADB_CLI") or shutil.which("oliviadb")
    if not exe:
        raise _CliError("the oliviadb command is not on PATH (set OLIVIADB_CLI)")
    return exe


def _run_plan(schema: Schema, deployed: str, oliviadb: str | None, *, label: str | None = None) -> tuple[int, str]:
    import tempfile

    exe = _cli(oliviadb)
    with tempfile.TemporaryDirectory() as d:
        new = os.path.join(d, "new.olv")
        schema.write(new)
        try:
            r = subprocess.run([exe, "schema", "plan", new, "--against", deployed], capture_output=True, text=True)
        except OSError as e:
            raise _CliError(f"cannot run {exe} (set OLIVIADB_CLI): {e}") from e
    out = r.stdout + r.stderr
    display = label or f"{schema.name}.olv"
    return r.returncode, out.replace(new, display)


def main(argv: Sequence[str] | None = None) -> int:
    """``oliviadb-schema MODULE[:ATTR] [--out FILE] [--plan DEPLOYED]``"""
    ap = argparse.ArgumentParser(prog="oliviadb-schema", description=main.__doc__)
    ap.add_argument("module", help="module that defines a Schema object (default attribute SCHEMA)")
    ap.add_argument("--out", help="write the .olv here instead of standard output")
    ap.add_argument("--plan", metavar="DEPLOYED", help="run `oliviadb schema plan` against this file or store")
    a = ap.parse_args(argv)
    sys.path.insert(0, os.getcwd())
    mod, _, attr = a.module.partition(":")
    try:
        imported = importlib.import_module(mod)
    except Exception as e:
        print(f"oliviadb-schema: {a.module}: {e}", file=sys.stderr)
        return 1
    obj = getattr(imported, attr or "SCHEMA", None)
    if not isinstance(obj, Schema):
        print(f"oliviadb-schema: {a.module}: no Schema object {attr or 'SCHEMA'}", file=sys.stderr)
        return 3
    try:
        if a.out:
            obj.write(a.out)
        else:
            sys.stdout.write(obj.olv())
        if a.plan:
            code, text = obj.plan(a.plan, label=a.out or a.module)
            sys.stdout.write(text) if a.out else sys.stderr.write(text)
            return code
    except _CliError as e:
        print(f"oliviadb-schema: {e}", file=sys.stderr)
        return 1
    except SchemaError as e:
        print(f"oliviadb-schema: {e}", file=sys.stderr)
        return 3
    except OSError as e:
        print(f"oliviadb-schema: {e}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    # Run with ``-m`` this file is the module ``__main__``, and its ``Schema`` is not the class the
    # user's module imports from ``oliviadb.schema`` (an ``isinstance`` check fails every time):
    # run the one the package imports.
    from oliviadb.schema import main as _main

    raise SystemExit(_main())
