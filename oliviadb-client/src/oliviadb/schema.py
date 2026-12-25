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
from collections.abc import Sequence
from typing import Any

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
    "decimal",
    "field",
    "key",
    "ref",
    "string",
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


class SchemaError(Exception):
    """A class does not describe a valid schema (the message names the class and field)."""


class _CliError(SchemaError):
    """Running the `oliviadb` CLI failed (missing binary or OS error)."""


class DeployRefused(SchemaError):
    """``oliviadb schema plan`` refused the change, or the dev deploy was not switched on."""


def string(n: int, collation: str | None = None) -> str:
    return f"string({n}, {collation})" if collation else f"string({n})"


def decimal(precision: int, scale: int | None = None) -> str:
    return f"decimal({precision})" if scale is None else f"decimal({precision},{scale})"


def bytes_(n: int) -> str:
    return f"bytes({n})"


def ref(path: str, on_delete: str | None = None) -> str:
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


@dataclasses.dataclass
class _Node:
    name: str
    parent: type | None
    ordered: bool
    unique: bool
    duplicate: bool
    root: str | None = None
    options: tuple[str, ...] = ()


def _mark(cls: type, node: _Node) -> type:
    if not dataclasses.is_dataclass(cls):
        cls = dataclasses.dataclass(cls)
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
) -> Any:
    """Marks a dataclass as an aggregate's root type. ``removed`` names fields that are gone on
    purpose (needed when the same change adds a field)."""
    opts = tuple(
        x for x in (f"history {history}" if history else None, f"subject {_name(subject)}" if subject else None) if x
    )
    opts += tuple(f"removed {_name(x)}" for x in removed)

    def wrap(cls: type) -> type:
        return _mark(cls, _Node(name or cls.__name__, None, ordered, False, duplicate, root, opts))

    return wrap


def child(
    parent: type,
    name: str | None = None,
    *,
    unique: bool = False,
    duplicate: bool = False,
    ordered: bool = False,
    removed: Sequence[str] = (),
) -> Any:
    """Marks a dataclass as a child type of ``parent``; ``duplicate`` allows twins."""
    opts = tuple(f"removed {_name(x)}" for x in removed)

    def wrap(cls: type) -> type:
        return _mark(cls, _Node(name or cls.__name__, parent, ordered, unique, duplicate, options=opts))

    return wrap


@dataclasses.dataclass
class Index:
    """``index NAME on PATH(FIELD [desc], ...) [unique] [async]``; ``on`` is a marked class."""

    name: str
    on: type
    fields: Sequence[str]
    unique: bool = False
    async_: bool = False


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


def _unwrap_optional(h: Any) -> tuple[Any, bool]:
    """``(X, True)`` for ``Optional[X]`` and ``X | None``; ``(h, False)`` for anything else."""
    if typing.get_origin(h) in (typing.Union, getattr(types, "UnionType", typing.Union)):
        args = [a for a in typing.get_args(h) if a is not type(None)]
        if len(args) == 1 and len(args) != len(typing.get_args(h)):
            return args[0], True
    return h, False


def _type_of(cls: type, f: dataclasses.Field[Any], hints: dict[str, Any], explicit: str | None) -> str:
    if explicit:
        return explicit
    h, _ = _unwrap_optional(hints.get(f.name))
    if isinstance(h, type) and issubclass(h, enum.Enum):
        return "enum { " + ", ".join(f'{m.name} = "{m.value}"' for m in h) + " }"
    if h in _INFER:
        return _INFER[h]
    raise SchemaError(f"{cls.__name__}.{f.name}: give its type (string(n), decimal(p,s), bytes(n), ...)")


_PLAIN_IDENT = re.compile(r"[A-Za-z_#@$][A-Za-z0-9_#@$]*(-[A-Za-z0-9_#@$]+)*")


def _name(s: str) -> str:
    return s if _PLAIN_IDENT.fullmatch(s) else f"`{s}`"


def _q(s: str) -> str:
    escaped = s.replace("\\", "\\\\").replace('"', '\\"')
    return '"' + escaped.replace("\n", "\\n").replace("\t", "\\t") + '"'


def _emit(cls: type, ind: str, out: list[str]) -> None:
    n = _node(cls)
    hints = typing.get_type_hints(cls)
    keys, fields = [], []
    key_names: set[str] = set()
    numbers: dict[int, str] = {}
    optional_hint: dict[str, bool] = {}
    for f in dataclasses.fields(cls):
        md = f.metadata.get(_META)
        if md is None:
            raise SchemaError(f"{cls.__name__}.{f.name}: use olv.key(...) or olv.field(number, ...)")
        t = _type_of(cls, f, hints, md["type"])
        optional_hint[f.name] = _unwrap_optional(hints.get(f.name))[1]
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
            head = f"{ind}child {_name(n.name)} [{', '.join(keys)}]{suffix} {{"
        else:
            head = f"{ind}child {_name(n.name)}{' ordered' if n.ordered else ''} {{"
        out.append(head)
        for o in n.options:
            out.append(f"{ind}  {o}")
    for num, name, t, md in fields:
        pii = md["pii"]
        line = f"{ind}  " + (f"{num} " if num is not None else "") + f"{_name(name)}: {t}"
        for old in md["renamed_from"]:
            line += f" renamed from {_name(old)}"
        if md.get("optional") or optional_hint[name]:
            line += " optional"
        if pii:
            line += " pii" if pii is True else f" pii({pii})"
        if md["label"]:
            line += " " + _q(md["label"])
        if md["description"]:
            line += " description " + _q(md["description"])
        out.append(line)


class Schema:
    """The classes of one schema file: ``Schema(name, version, *classes, indexes=, profiles=)``."""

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
        """The schema as ``.olv`` text, in the canonical layout."""
        out = [f"schema {_name(self.name)} version {self.version}"]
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
