# SPDX-License-Identifier: Apache-2.0
"""A result and a change record give the node's typed key (``sdk-dsl.md`` 3.10): no code parses a path.
The paths are in the request form of the network API (``Customer/C1/Account/A1``), keys percent-encoded,
a twin as ``~ordinal``."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any, ClassVar

from oliviadb import v2
from oliviadb.dsl import Change


@dataclass(frozen=True)
class AccountKey:
    """What the generator writes for a key class."""

    TPATH: ClassVar[str] = "Customer/Account"
    NAMES: ClassVar[tuple[str, ...]] = ("no",)
    no: str

    @staticmethod
    def from_wire(key: Mapping[str, Any] | None) -> AccountKey:
        assert key is not None
        return AccountKey(no=key["no"])


@dataclass(frozen=True)
class NoteKey:
    TPATH: ClassVar[str] = "Customer/Note"
    NAMES: ClassVar[tuple[str, ...]] = ()
    ordinal: str | None = None

    @staticmethod
    def from_wire(key: Mapping[str, Any] | None) -> NoteKey:
        assert key is not None
        return NoteKey(ordinal=key.get("~"))


def change(path: str) -> Change[Any]:
    return Change("k", "p", path, "Account", "replace", 7, None, None)


def fails(f: Any) -> str:
    try:
        f()
    except v2.V2Error as e:
        return str(e)
    raise AssertionError("no error")


def main() -> None:
    w = v2.Written.from_wire(
        {
            "version": "7",
            "results": [
                {"op": "insert", "path": "Customer/C%2F1/Account/A%2C1"},
                {"op": "insert", "path": "Customer/C1/Note/~80ff"},
                {"op": "unchanged"},
            ],
        }
    )
    assert w.results[0].node_key(AccountKey) == AccountKey("A,1")
    assert w.results[1].node_key(NoteKey) == NoteKey("80ff")
    assert change("Customer/C1/Account/A2").node_key(AccountKey) == AccountKey("A2")
    assert "Customer/Note" in fails(lambda: w.results[0].node_key(NoteKey))
    assert "no path" in fails(lambda: w.results[2].node_key(AccountKey))
    assert "no path" in fails(lambda: change("").node_key(AccountKey))

    t = v2.Txn()
    assert "no step" in fails(t.last_step)
    t.ops.append({"op": "insert"})
    t.ops.append({"op": "delete"})
    assert t.last_step() == 1
    print("result keys: ok")


if __name__ == "__main__":
    main()
