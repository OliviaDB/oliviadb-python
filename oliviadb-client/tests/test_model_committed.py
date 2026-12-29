# SPDX-License-Identifier: Apache-2.0
"""A committed transaction never looks like a failure: a returned value that cannot be read raises
from ``receipt.value``, not from the write (a caller would repeat it, and the write would be done twice)."""

from __future__ import annotations

import asyncio
import enum
import json
import os
import sys
import unittest
import uuid
from dataclasses import dataclass
from decimal import Decimal
from types import SimpleNamespace
from typing import Any

sys.path.insert(0, os.path.dirname(__file__))
from modelserver import Server
from oliviadb import OliviaDbClient, dsl, v2
from oliviadb import schema as olv
from oliviadb.model import AlreadyCommitted, AsyncEntityDb, AsyncTx, EntityDb, StaleEntity, Tx

SERVER_SCHEMA = """schema bank version 1

aggregate Account {
  key number: string(40)
  owner: string(80)
  balance: decimal(12,2)
  status: enum { ACTIVE = "ACTIVE", DORMANT = "DORMANT" }
}

profile app for service "app" {
  txn scope cross max 8 records
  consistency strong
  idempotency keep 1d
  get Account/{id}/**
  insert Account
  update Account/{id}
}
"""

SAID = r"the change is committed at version \d+ and must not be repeated; its returned value cannot be read: "


class Status(enum.Enum):
    ACTIVE = "ACTIVE"  # this build of the application does not know DORMANT


@olv.aggregate()
@dataclass
class Account:
    number: str = olv.key("string(40)")
    owner: str = olv.field("string(80)")
    balance: Decimal = olv.field("decimal(12,2)")
    status: Status = olv.field()


class CommittedTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.server = Server(SERVER_SCHEMA)

    @classmethod
    def tearDownClass(cls) -> None:
        cls.server.close()

    def setUp(self) -> None:
        self.client = OliviaDbClient(self.server.url, api_key="k-rw")
        self.addCleanup(self.client.close)
        self.db = EntityDb.open(self.client, olv.Schema("bank", 1, Account))

    def account(self) -> str:
        """A new account that another, newer application then marks DORMANT."""
        number = uuid.uuid4().hex
        self.db.insert(Account(number, "Ann", Decimal("100.00"), Status.ACTIVE))
        self.dormant(number)
        return number

    def dormant(self, number: str) -> None:
        op = {"op": "update", "path": f"Account/{number}", "fields": {"status": "DORMANT"}}
        self.client.request("POST", "/v1/txn", {"ops": [op]})

    def balance(self, number: str) -> str:
        return str(self.client.request("GET", f"/v1/aggregates/Account/{number}")["fields"]["balance"])

    def withdraw(self, tx: Tx, number: str) -> Any:
        return tx.increment(self.db.ref(Account, number), lambda a: a.balance, Decimal("-30.00"))

    def test_run_txn_returns_and_the_value_says_committed(self) -> None:
        number = self.account()
        receipt = self.db.run_txn(lambda tx: self.withdraw(tx, number))
        self.assertEqual("70.00", self.balance(number))
        self.assertEqual("updated", receipt.outcome)
        self.assertIsNotNone(receipt.version)
        with self.assertRaisesRegex(olv.SchemaError, SAID + ".*DORMANT"):
            _ = receipt.value
        with self.assertRaisesRegex(olv.SchemaError, "DORMANT"):  # a read is unchanged
            self.db.repository(Account).get(self.db.ref(Account, number))

    def test_every_receipt_is_filled_after_one_that_cannot_be_read(self) -> None:
        unreadable = self.account()
        readable = uuid.uuid4().hex
        self.db.insert(Account(readable, "Ben", Decimal("100.00"), Status.ACTIVE))
        first, second = self.db.run_txn(lambda tx: (self.withdraw(tx, unreadable), self.withdraw(tx, readable)))
        self.assertEqual(first.version, second.version)
        self.assertEqual(Decimal("70.00"), second.value.balance)
        with self.assertRaisesRegex(olv.SchemaError, SAID):
            _ = first.value

    def test_save_outside_a_transaction_returns_and_the_object_is_stale(self) -> None:
        number = uuid.uuid4().hex
        self.db.insert(Account(number, "Ann", Decimal("100.00"), Status.ACTIVE))
        account = self.db.repository(Account).get(self.db.ref(Account, number))
        self.dormant(number)
        account.balance = Decimal("70.00")
        receipt = self.db.save_by_field(account)
        self.assertEqual("70.00", self.balance(number))
        with self.assertRaisesRegex(olv.SchemaError, SAID):
            _ = receipt.value
        account.balance = Decimal("40.00")
        with self.assertRaisesRegex(StaleEntity, "read it again"):
            self.db.save_by_field(account)
        self.assertEqual("70.00", self.balance(number))

    def test_a_repeat_under_the_callers_key_answers_as_for_a_readable_one(self) -> None:
        number = self.account()
        key = uuid.uuid4().hex
        self.db.run_txn(lambda tx: self.withdraw(tx, number), key=key)
        with self.assertRaises(AlreadyCommitted) as done:
            self.db.run_txn(lambda tx: self.withdraw(tx, number), key=key)
        stored = self.db.txn_result(key)
        assert stored is not None
        for result in (done.exception.result, stored):
            self.assertEqual(1, len(result.receipts))
            self.assertTrue(result.receipts[0].replayed)
            with self.assertRaisesRegex(olv.SchemaError, SAID):
                _ = result.receipts[0].value
        self.assertEqual("70.00", self.balance(number))

    def test_async_run_txn(self) -> None:
        number = self.account()
        adb = AsyncEntityDb(self.db)

        async def work(tx: AsyncTx) -> Any:
            return tx.increment(self.db.ref(Account, number), lambda a: a.balance, Decimal("-30.00"))

        receipt = asyncio.run(adb.run_txn(work))
        self.assertEqual("70.00", self.balance(number))
        with self.assertRaisesRegex(olv.SchemaError, SAID):
            _ = receipt.value


class _Broken:
    @staticmethod
    def from_wire(node: Any) -> Any:
        raise v2.V2Error("field x: not a number")


class TypedLayerTest(unittest.TestCase):
    """The generated typed layers read ``returning`` values after the commit."""

    def test_v2_one_write_with_returning(self) -> None:
        written = v2.Written.from_wire({"version": "7", "results": [{"op": "update", "values": {"x": "a"}}]})
        key = SimpleNamespace(to_wire=dict)
        answer = v2._returning(written, v2.Handle(0, _Broken, (key,)))
        self.assertEqual("7", str(answer.written.version))
        with self.assertRaisesRegex(v2.V2Error, SAID + "field x"):
            _ = answer.value
        with self.assertRaisesRegex(v2.V2Error, SAID):
            written.get(v2.Handle(0, _Broken, (key,)))

    def test_dsl_get_after_the_commit(self) -> None:
        written = dsl._written(json.loads('{"version": "7", "results": [{"op": "update", "values": {"x": 1}}]}'))
        model = SimpleNamespace(tpath="A", layout="l", key={}, decl={}, fields={}, cls=None)
        handle: Any = SimpleNamespace(op=0, type=model, path="A/1")
        with self.assertRaisesRegex(Exception, SAID):
            written.get(handle)


if __name__ == "__main__":
    unittest.main()
