# SPDX-License-Identifier: Apache-2.0
"""OliviaDB/oliviadb#320: the answer of an operation of a transaction as the typed model, read after the
commit. The answer shape is network-api.md ``TxnResult``: ``results[].path`` and ``results[].values`` (the
fields after the update, decimals as text) for ``returning``."""

from __future__ import annotations

import os
import sys
import unittest
from dataclasses import dataclass
from decimal import Decimal
from typing import Any

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from oliviadb.dsl import Db, DecodeError, F, ModelType, Patch, Path, Updatable, c_dec, c_int, c_str


@dataclass(frozen=True, kw_only=True)
class Account:
    id: str
    balance: Decimal
    next_seq: int
    path: str | None = None


ACCOUNT: ModelType[Account] = ModelType(
    tpath="Account",
    layout="sha256:00",
    cls=Account,
    numbered=(),
    key={"id": F("id", c_str)},
    twin=False,
    fields={"balance": F("balance", c_dec), "next_seq": F("next_seq", c_int)},
    children={},
    decl={"balance": F("balance", c_dec), "next_seq": F("next_seq", c_int)},
    writable=("balance", "next_seq"),
)


class AccountPath(Updatable[Account, Patch]):
    pass


class FakeNative:
    def __init__(self, values: dict[str, Any]) -> None:
        self.values = values
        self.txns: list[Any] = []

    def txn(self, body: Any) -> tuple[int, Any]:
        self.txns.append(body)
        return 200, {"version": 5, "results": [{"op": "update", "path": "Account/A1", "values": self.values}]}


class ReturningHandleTest(unittest.TestCase):
    def test_the_handle_reads_the_typed_model_after_the_commit(self) -> None:
        n = FakeNative({"balance": "12.50", "next_seq": 4})
        db = Db(n)
        with db.txn() as t:
            h = t.update(
                AccountPath(Path.root("Account").key("A1"), ACCOUNT), Patch({"next_seq": 1}, {}), returning=True
            )
        self.assertEqual(n.txns[0]["ops"][0]["returning"], True)
        assert t.written is not None
        a = t.written.get(h)
        self.assertEqual((a.id, a.balance, a.next_seq), ("A1", Decimal("12.50"), 4))

    def test_an_answer_without_values_says_what_to_ask(self) -> None:
        n = FakeNative({})
        db = Db(n)
        with db.txn() as t:
            h = t.update(AccountPath(Path.root("Account").key("A1"), ACCOUNT), Patch({"next_seq": 1}, {}))
        assert t.written is not None
        with self.assertRaises(DecodeError):
            t.written.get(h)


if __name__ == "__main__":
    unittest.main()
