# SPDX-License-Identifier: Apache-2.0
"""OliviaDB/oliviadb#560: a type whose last key part is ``auto per_parent`` is inserted at
``.../+`` and the new node does not carry that part (spec/schema.md 4.11; docs/network-api.md,
"Writes": the path of an insert ends with ``+`` and the answer's path has the value)."""

from __future__ import annotations

import os
import sys
import unittest
from dataclasses import dataclass
from typing import Any

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from oliviadb.dsl import Db, F, Insertable, ModelType, Path, c_int


@dataclass(frozen=True, kw_only=True)
class Posting:
    seq: int
    amount: int
    path: str | None = None


@dataclass(frozen=True, kw_only=True)
class NewPosting:
    amount: int


POSTING: ModelType[Posting] = ModelType(
    tpath="Account/Posting",
    layout="sha256:00",
    cls=Posting,
    numbered=(),
    key={"seq": F("seq", c_int)},
    twin=False,
    fields={"amount": F("amount", c_int)},
    children={},
    decl={"amount": F("amount", c_int)},
    writable=("amount",),
    auto_key=True,
)


class Postings(Insertable[Posting, NewPosting]):
    pass


class FakeNative:
    def __init__(self) -> None:
        self.writes: list[Any] = []

    def write(self, method: str, path: str, body: Any) -> tuple[int, Any]:
        self.writes.append((method, path, body))
        return 200, {"version": 5, "results": [{"op": "insert", "path": "Account/A1/Posting/7"}]}

    def txn(self, body: Any) -> tuple[int, Any]:
        self.writes.append(body)
        return 200, {"version": 5, "results": []}


class AutoKeyInsertTest(unittest.TestCase):
    def test_an_insert_goes_to_plus_and_sends_no_key_value(self) -> None:
        n = FakeNative()
        Db(n).insert(Postings(Path.root("Account").key("A1").child("Posting"), POSTING), NewPosting(amount=3))
        self.assertEqual(n.writes, [("POST", "Account/A1/Posting/+", {"fields": {"amount": 3}})])

    def test_insert_in_a_transaction_uses_plus_too(self) -> None:
        n = FakeNative()
        with Db(n).txn() as t:
            t.insert(Postings(Path.root("Account").key("A1").child("Posting"), POSTING), NewPosting(amount=3))
        self.assertEqual(n.writes[0]["ops"][0]["path"], "Account/A1/Posting/+")


if __name__ == "__main__":
    unittest.main()
