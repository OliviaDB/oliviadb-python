# SPDX-License-Identifier: Apache-2.0
"""The model (spec sdk-model.md) against a server: the shop template's flow, a small ledger of
OliviaDB/oliviadb#626 (deposit, withdraw, transfer, statement, close), refusals as the application's
exceptions, two writers at once and answers that do not come. The expected values are the
specification's; a balance is what the deposits and withdrawals add up to."""

# ruff: noqa: RUF009 (the marks are dataclass fields)
from __future__ import annotations

import asyncio
import os
import sys
import threading
import unittest
import uuid
from dataclasses import dataclass
from decimal import Decimal
from typing import Any
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
sys.path.insert(0, os.path.dirname(__file__))

from modelserver import Server
from oliviadb import (
    ForbiddenError,
    NotFoundError,
    OliviaDbClient,
    OliviaDbError,
    OutcomeUnknownError,
    PreconditionFailedError,
)
from oliviadb import schema as olv
from oliviadb.model import (
    AlreadyCommitted,
    AsyncEntityDb,
    AsyncTx,
    Children,
    ConcurrentUpdate,
    Cursor,
    DuplicateWrite,
    EntityDb,
    InvalidCursorError,
    NotLoaded,
    OutcomeUnknown,
    ReadAfterWrite,
    Ref,
    Refusal,
    StaleEntity,
    Tx,
    TxnClosedError,
    Version,
)


class Refused(Exception):
    def __init__(self, refusal: Refusal) -> None:
        super().__init__(f"{refusal.kind} {refusal.address.path if refusal.address else ''}")
        self.refusal = refusal


class AccountNotFound(Refused):
    pass


class InsufficientFunds(Refused):
    pass


class DuplicateReference(Refused):
    pass


class DuplicateCustomer(Refused):
    pass


class DuplicateEmail(Refused):
    pass


@olv.aggregate(already_exists=DuplicateCustomer)
@dataclass
class Customer:
    id: str = olv.key("string(32)")
    name: str = olv.field("string(80)")
    email: str = olv.field("string(120)")
    accounts: Children[Account] = olv.children()
    version: Version = olv.version()


@olv.child(Customer, unique=True, not_found=AccountNotFound)
@dataclass
class Account:
    number: str = olv.key("string(20)")
    balance: Decimal = olv.field("decimal(18,2)")
    status: str = olv.field("string(8)")
    note: str | None = olv.field("string(80)")
    postings: Children[Posting] = olv.children()
    version: Version = olv.version()

    funds = olv.condition("funds", "after balance >= 0", raises=InsufficientFunds)


@olv.child(Account, unique=True, already_exists=DuplicateReference)
@dataclass(frozen=True)
class Posting:
    ref: str = olv.key("string(32)")
    amount: Decimal = olv.field("decimal(18,2)")


@olv.aggregate()
@dataclass
class Card:
    id: str = olv.key("string(16)")
    account: Ref[Account] = olv.field()


BANK = olv.Schema(
    "bank",
    1,
    Customer,
    Account,
    Posting,
    Card,
    indexes=[
        olv.Index("customer_by_email", Customer, ["email"], unique=True, raises=DuplicateEmail),
        olv.Index("account_by_status", Account, ["status", "balance"]),
    ],
    profiles=[
        olv.Profile(
            "app",
            [
                "get Customer/{id}/**",
                "list Customer limit 100",
                "list Customer/{id}/Account limit 100",
                "list Customer/{id}/Account/{number}/Posting limit 100",
                "insert Customer",
                "insert Customer/{id}/Account",
                "insert Customer/{id}/Account/{number}/Posting",
                "update Customer/{id}",
                "update Customer/{id}/Account/{number}",
                "delete Customer/{id}",
                "lookup customer_by_email -> Customer",
                "lookup account_by_status -> Customer",
                "get Card/{id}",
                "insert Card",
            ],
            service="app",
            settings=["consistency strong, as_of allowed", "idempotency keep 1d", "txn scope cross max 8 records"],
        )
    ],
)


def _all(listing: Any) -> list[Any]:
    return list(listing)


class Ledger:
    """The application's service: money moves or it does not."""

    def __init__(self, db: EntityDb) -> None:
        self.db = db
        self.accounts = db.repository(Account)
        self.postings = db.repository(Posting)

    def account(self, customer: str, number: str) -> Any:
        return self.db.ref(Customer, customer).child(Account, number)

    def open(self, customer: str, number: str, balance: str) -> None:
        self.db.insert_under(self.db.ref(Customer, customer), Account(number, Decimal(balance), "open", None))

    def move(self, tx: Tx, account: Any, amount: Decimal, ref: str) -> None:
        tx.increment(account, lambda a: a.balance, amount)
        tx.require(account, lambda a: a.funds)
        tx.insert_under(account, Posting(ref, amount))

    def deposit(self, account: Any, amount: str, ref: str) -> None:
        self.db.run_txn(lambda tx: self.move(tx, account, Decimal(amount), ref))

    def withdraw(self, account: Any, amount: str, ref: str) -> None:
        self.deposit(account, str(-Decimal(amount)), ref)

    def transfer(self, source: Any, target: Any, amount: str, ref: str) -> None:
        def work(tx: Tx) -> None:
            self.move(tx, source, -Decimal(amount), ref)
            self.move(tx, target, Decimal(amount), ref)

        self.db.run_txn(work)

    def close_moving_balance(self, source: Any, target: Any) -> None:
        def work(tx: Tx) -> None:
            a = tx.get(source)
            if a.balance > 0:
                self.move(tx, target, a.balance, "close")
                a.balance = Decimal(0)
            a.status = "closed"
            tx.save(a)

        self.db.run_txn(work)

    def statement(self, account: Any) -> list[tuple[str, Decimal]]:
        return [(p.ref, p.amount) for p in self.postings.list(account)]


class Dropping(OliviaDbClient):
    """The server does what was sent and the answer is lost, ``drop`` times."""

    drop = 0
    sent: list[Any]

    def _request(self, method: str, path: str, body: Any = None, *a: Any, **kw: Any) -> Any:
        answer = super()._request(method, path, body, *a, **kw)
        if method != "GET" and ":batchGet" not in path and self.drop:
            self.drop -= 1
            self.sent.append(body)
            raise OutcomeUnknownError(504, {"type": "outcome-unknown", "detail": "the answer was lost"})
        return answer


class Model(unittest.TestCase):
    server: Server
    db: EntityDb
    client: Dropping

    @classmethod
    def setUpClass(cls) -> None:
        cls.server = Server(BANK.olv())
        cls.addClassCleanup(cls.server.close)

    def setUp(self) -> None:
        self.client = Dropping(self.server.url, api_key="k-rw")
        self.client.sent = []
        self.db = EntityDb.open(self.client, BANK)
        self.ledger = Ledger(self.db)
        self.cid = uuid.uuid4().hex
        self.db.insert(Customer(self.cid, "Ada", f"{self.cid}@x"))
        self.ledger.open(self.cid, "1", "100")
        self.ledger.open(self.cid, "2", "0")
        self.a, self.b = self.ledger.account(self.cid, "1"), self.ledger.account(self.cid, "2")

    def balance(self, address: Any) -> Decimal:
        return self.db.repository(Account).get(address).balance

    # -- reading and writing --

    def test_save_refreshes_the_object_and_the_receipt_says_what_happened(self) -> None:
        a = self.ledger.accounts.get(self.a)
        before = a.version
        a.note = "salary"
        receipt = self.db.save(a)
        self.assertEqual((receipt.outcome, receipt.value is a, receipt.replayed), ("updated", True, False))
        self.assertEqual(a.version, receipt.version)
        self.assertNotEqual(a.version, before)
        a.note = None
        self.db.save(a)  # guarded by the version the first save left
        self.assertIsNone(self.ledger.accounts.get(self.a).note)

    def test_two_writers_the_second_save_is_refused_and_by_field_is_not(self) -> None:
        first, second = self.ledger.accounts.get(self.a), self.ledger.accounts.get(self.a)
        first.note = "one"
        self.db.save(first)
        second.status = "frozen"
        with self.assertRaises(ConcurrentUpdate):
            self.db.save(second)
        self.assertEqual(self.ledger.accounts.get(self.a).status, "open")
        self.db.save_by_field(second)  # another field: both hold
        got = self.ledger.accounts.get(self.a)
        self.assertEqual((got.note, got.status), ("one", "frozen"))
        first.status = "open"  # first still thinks the status is "open": it changed nothing
        self.assertEqual(self.db.save_by_field(first).value, first)

    def test_an_object_not_read_is_refused(self) -> None:
        with self.assertRaises(StaleEntity):
            self.db.save(Account("1", Decimal(1), "open", None))

    def test_frozen_records_are_updated_not_saved(self) -> None:
        self.ledger.deposit(self.a, "1", "r1")
        p = self.ledger.postings.get(self.a.child(Posting, "r1"))
        with self.assertRaisesRegex(TypeError, "update"):
            self.db.save(p)

    def test_references_fetch_and_listings(self) -> None:
        account = self.ledger.accounts.get(self.a)
        card = Card(self.cid[:16], Ref(account))
        self.db.insert(card)
        got = self.db.repository(Card).get(self.db.ref(Card, card.id))
        self.assertEqual(got.account, Ref(self.a))
        self.assertEqual(self.ledger.accounts.get(got.account).balance, Decimal("100"))
        customer = self.db.repository(Customer).get(self.db.ref(Customer, self.cid), fetch=lambda c: [c.accounts])
        self.assertEqual([a.number for a in customer.accounts], ["1", "2"])
        with self.assertRaises(NotLoaded):
            list(self.db.repository(Customer).get(self.db.ref(Customer, self.cid)).accounts)
        for n in range(5):
            self.ledger.deposit(self.a, str(n + 1), f"r{n}")
        listing = self.ledger.postings.list(self.a)
        self.assertEqual(len(listing.limit(2).page().items), 2)
        self.assertEqual([p.ref for p in listing], ["r0", "r1", "r2", "r3", "r4"])
        some = listing.where(lambda p: (p.amount >= 2) & olv.not_(p.amount == 4))
        self.assertEqual([p.ref for p in some], ["r1", "r2", "r4"])
        with self.assertRaises(TypeError):
            listing.where(lambda p: p.ref == "r1")

    def test_find_by_a_unique_index(self) -> None:
        customers = self.db.repository(Customer)
        found = customers.find_by(lambda c: c.email, f"{self.cid}@x")
        assert found is not None
        self.assertEqual(found.id, self.cid)
        self.assertIsNone(customers.find_by(lambda c: c.email, "nobody@x"))
        with self.assertRaises(DuplicateEmail):
            self.db.insert(Customer(uuid.uuid4().hex, "Bo", f"{self.cid}@x"))

    def test_refusals_are_the_applications_exceptions(self) -> None:
        with self.assertRaises(AccountNotFound):
            self.ledger.accounts.get(self.ledger.account(self.cid, "9"))
        self.assertIsNone(self.ledger.accounts.find(self.ledger.account(self.cid, "9")))
        with self.assertRaises(NotFoundError):
            self.db.repository(Customer).get(self.db.ref(Customer, "nobody"))
        with self.assertRaises(DuplicateCustomer):
            self.db.insert(Customer(self.cid, "Ada", "other@x"))

    # -- the ledger --

    def test_the_ledger(self) -> None:
        self.ledger.deposit(self.a, "20", "d1")
        self.ledger.withdraw(self.a, "50", "w1")
        self.ledger.transfer(self.a, self.b, "70", "t1")
        self.assertEqual((self.balance(self.a), self.balance(self.b)), (Decimal("0"), Decimal("70")))
        with self.assertRaises(InsufficientFunds):
            self.ledger.withdraw(self.a, "0.01", "w2")
        with self.assertRaises(InsufficientFunds):
            self.ledger.transfer(self.a, self.b, "1", "t2")
        with self.assertRaises(DuplicateReference):
            self.ledger.deposit(self.a, "20", "d1")
        self.assertEqual((self.balance(self.a), self.balance(self.b)), (Decimal("0"), Decimal("70")))
        self.ledger.close_moving_balance(self.b, self.a)
        self.assertEqual((self.balance(self.a), self.balance(self.b)), (Decimal("70"), Decimal("0")))
        self.assertEqual(self.ledger.accounts.get(self.b).status, "closed")
        self.assertEqual([r for r, _ in self.ledger.statement(self.a)], ["close", "d1", "t1", "w1"])

    def test_an_after_condition_is_judged_after_every_write_of_the_run(self) -> None:
        """``sdk-model.md`` 5.2: ``require`` of an ``after`` condition is sent after the writes, whatever the call
        order; asked first, it would pass on the old value."""

        before = self.balance(self.a)

        def overdraw(tx: Tx) -> None:
            tx.require(self.a, lambda a: a.funds)
            tx.increment(self.a, lambda a: a.balance, Decimal("-1000"))

        with self.assertRaises(InsufficientFunds) as caught:
            self.db.run_txn(overdraw)
        self.assertEqual(caught.exception.refusal.address, self.a)
        self.assertEqual(self.balance(self.a), before)

    def test_the_shop_flow_with_a_check(self) -> None:
        """The order of the shop template and of section 10: take the money and record it, or neither."""

        def place(ref: str, total: Decimal) -> None:
            def work(tx: Tx) -> None:
                account = self.db.ref(Customer, self.cid).child(Account, "1")
                tx.check(account, lambda a: a.balance >= total)
                tx.increment(account, lambda a: a.balance, -total)
                tx.insert_under(account, Posting(ref, -total))

            self.db.run_txn(work)

        place("o-1", Decimal("30"))
        with self.assertRaises(PreconditionFailedError):
            place("o-2", Decimal("70.01"))
        with self.assertRaises(DuplicateReference):
            place("o-1", Decimal("30"))
        self.assertEqual(self.balance(self.a), Decimal("70"))

    # -- transactions --

    def test_a_tx_kept_after_its_run_takes_no_more(self) -> None:
        """OliviaDB/oliviadb#107: a write queued on a ``tx`` kept after its run would reach nobody."""
        kept: list[Tx] = []

        def sent(tx: Tx) -> None:
            kept.append(tx)
            tx.increment(self.a, lambda a: a.balance, Decimal(1))

        def failed(tx: Tx) -> None:
            kept.append(tx)
            raise ValueError("no")

        self.db.run_txn(sent)
        with self.assertRaises(ValueError):
            self.db.run_txn(failed)

        async def queued() -> None:
            async def work(tx: Any) -> None:
                kept.append(tx)
                tx.increment(self.a, lambda a: a.balance, Decimal(1))

            await AsyncEntityDb(self.db).run_txn(work)

        asyncio.run(queued())
        for tx in kept:
            with self.assertRaises(TxnClosedError):
                tx.increment(self.a, lambda a: a.balance, Decimal(1))
            with self.assertRaises(TxnClosedError):
                tx.delete(self.a)
        self.assertEqual(self.balance(self.a), Decimal("102"))

    def test_the_rules_of_a_run(self) -> None:
        def read_late(tx: Tx) -> None:
            tx.increment(self.a, lambda a: a.balance, Decimal(1))
            tx.get(self.b)

        with self.assertRaises(ReadAfterWrite):
            self.db.run_txn(read_late)

        def twice(tx: Tx) -> None:
            a = tx.get(self.a)
            a.note = "x"
            tx.save(a)
            a.note = "y"
            tx.save(a)

        with self.assertRaises(DuplicateWrite):
            self.db.run_txn(twice)

        kept: list[Account] = []

        def abandoned(tx: Tx) -> None:
            kept.append(tx.get(self.a))
            tx.increment(self.a, lambda a: a.balance, Decimal(1))
            raise KeyError("no")

        with self.assertRaises(KeyError):
            self.db.run_txn(abandoned)
        with self.assertRaises(StaleEntity):
            self.db.save(kept[0])
        self.assertEqual(self.balance(self.a), Decimal("100"))

        def outside(tx: Tx) -> None:
            tx.save(self.ledger.accounts.get(self.a))

        with self.assertRaises(StaleEntity):
            self.db.run_txn(outside)

    def test_every_object_of_a_run_is_usable_after_the_commit_and_stale_after_a_refusal(self) -> None:
        self.ledger.deposit(self.a, "1", "r1")

        def read(tx: Tx) -> list[Account]:
            customer = tx.get(self.db.ref(Customer, self.cid), fetch=lambda c: [c.accounts])
            listed = [p.ref for p in tx.list(Posting, self.a)]
            self.assertEqual(listed, ["r1"])
            return [*customer.accounts]

        accounts = self.db.run_txn(read)
        accounts[0].note = "after"
        self.db.save(accounts[0])

        def by_address(tx: Tx) -> Account:
            a: Account = tx.get(self.a)
            tx.increment(self.a, lambda x: x.balance, Decimal(1))
            return a

        with self.assertRaises(StaleEntity):
            self.db.save(self.db.run_txn(by_address))  # its fields are those from before the write

    def test_get_all_in_a_run_is_one_request(self) -> None:
        seen: list[str] = []
        self.client.on_request = lambda e: seen.append(e.path)

        def work(tx: Tx) -> None:
            self.assertEqual([a.number for a in tx.get_all([self.a, self.b])], ["1", "2"])

        self.db.run_txn(work)
        self.assertEqual(seen, ["/v1/aggregates:batchGet"] * 2)  # the read and its confirmation

    def test_two_transactions_at_once_lose_nothing(self) -> None:
        """Read, decide, write from several threads: every run sees what the commit keeps."""
        threads, each = 4, 6
        errors: list[BaseException] = []

        def add_one(tx: Tx) -> None:
            a = tx.get(self.a)
            a.balance += 1
            tx.save(a)

        def writer() -> None:
            for _ in range(each):
                try:
                    while True:
                        try:
                            self.db.run_txn(add_one)
                            break
                        except ConcurrentUpdate:
                            continue  # all the runs lost: the call is made again
                except BaseException as e:  # reported to the test
                    errors.append(e)

        workers = [threading.Thread(target=writer) for _ in range(threads)]
        for t in workers:
            t.start()
        for t in workers:
            t.join(120)
        self.assertEqual(errors, [])
        self.assertEqual(self.balance(self.a), Decimal(100 + threads * each))

    def test_two_withdrawals_cannot_both_take_the_money(self) -> None:
        results: list[str] = []
        start = threading.Barrier(2)

        def take(ref: str) -> None:
            start.wait(30)
            try:
                self.ledger.withdraw(self.a, "60", ref)
                results.append("done")
            except InsufficientFunds:
                results.append("refused")

        workers = [threading.Thread(target=take, args=(f"w{n}",)) for n in range(2)]
        for t in workers:
            t.start()
        for t in workers:
            t.join(60)
        self.assertEqual(sorted(results), ["done", "refused"])
        self.assertEqual(self.balance(self.a), Decimal("40"))

    def test_async_code_has_the_same_words(self) -> None:
        async def run() -> None:
            db = await AsyncEntityDb.open(self.client, BANK)
            accounts = db.repository(Account)
            a = await accounts.get(self.a)
            a.note = "async"
            await db.save(a)

            async def add_one(tx: AsyncTx) -> None:
                account: Account = await tx.get(self.a)
                account.balance += 1
                tx.save(account)

            await asyncio.gather(*(db.run_txn(add_one, max_attempts=20) for _ in range(5)))
            customer = await db.repository(Customer).get(db.ref(Customer, self.cid), fetch=lambda c: [c.accounts])
            self.assertEqual([x.number async for x in customer.accounts], ["1", "2"])

            async def post(tx: AsyncTx) -> None:
                tx.insert_under(self.a, Posting("r1", Decimal(1)))

            await db.run_txn(post)
            self.assertEqual([p.ref async for p in db.repository(Posting).list(self.a)], ["r1"])
            self.assertEqual((await accounts.get(self.a)).balance, Decimal("105"))

        asyncio.run(run())

    # -- answers that do not come --

    def test_a_lost_answer_is_asked_again_and_applied_once(self) -> None:
        self.client.drop = 1
        self.ledger.deposit(self.a, "5", "d1")
        self.assertEqual(self.balance(self.a), Decimal("105"))
        self.client.drop = 1
        receipt = self.db.insert_under(self.a, Posting("p", Decimal(1)))
        self.assertTrue(receipt.replayed)

    def test_no_answer_at_all_is_outcome_unknown_with_the_key(self) -> None:
        a = self.ledger.accounts.get(self.a)
        a.note = "lost"
        self.client.drop = 4
        with self.assertRaises(OutcomeUnknown) as caught:
            self.db.save(a)
        key = caught.exception.key
        assert key is not None
        self.assertEqual(len(self.client.sent), 4)  # the request and three times again, never another one
        self.assertEqual({str(b) for b in self.client.sent}, {str(self.client.sent[0])})
        with self.assertRaises(StaleEntity):
            self.db.save(a)
        self.assertIsNotNone(self.db.txn_result(key))
        self.assertIsNone(self.db.txn_result("never-used"))

    def test_a_durable_key_does_not_run_the_work_twice(self) -> None:
        runs: list[int] = []

        def work(tx: Tx) -> None:
            runs.append(1)
            tx.increment(self.a, lambda a: a.balance, Decimal(-10))

        key = uuid.uuid4().hex
        self.db.run_txn(work, key=key)
        with self.assertRaises(AlreadyCommitted) as again:  # the success path of a restart
            self.db.run_txn(work, key=key)
        self.assertEqual((len(runs), self.balance(self.a)), (1, Decimal("90")))
        stored, asked = again.exception.result, self.db.txn_result(key)
        assert asked is not None
        self.assertEqual(stored.version, asked.version)
        self.assertEqual([r.outcome for r in stored.receipts], ["updated"])
        self.assertEqual(([r.address for r in stored.receipts], stored.receipts[0].replayed), ([self.a], True))
        self.assertEqual(stored.receipts[0].version, stored.version)

    def test_a_stored_result_has_receipts_of_writes_only(self) -> None:
        def work(tx: Tx) -> None:
            tx.get(self.b)  # the SDK guards it with "unchanged"
            tx.check(self.a, lambda a: a.balance >= 0)
            self.ledger.move(tx, self.a, Decimal(1), "s1")  # increment, require, insert

        key = uuid.uuid4().hex
        self.db.run_txn(work, key=key)
        stored = self.db.txn_result(key)
        assert stored is not None
        # A ``require`` advances the node's version, so it has a receipt, in the order sent
        # (the ``after`` condition follows the writes); the guard and the check have none.
        self.assertEqual([r.outcome for r in stored.receipts], ["updated", "inserted", "updated"])
        self.assertEqual([r.address for r in stored.receipts], [self.a, self.a.child(Posting, "s1"), self.a])

    def test_a_stored_update_without_values_keeps_its_receipt(self) -> None:
        key = uuid.uuid4().hex
        op = {"op": "update", "path": self.a.path, "fields": {"note": "x"}}  # no "returning"
        self.client._request("POST", "/v1/txn", {"ops": [op], "idempotency_key": key})
        stored = self.db.txn_result(key)
        assert stored is not None
        self.assertEqual([(r.outcome, r.address, r.value) for r in stored.receipts], [("updated", self.a, None)])

    # -- version 3 names --

    def test_a_listing_has_the_options_of_api_2(self) -> None:
        for n in range(5):
            self.ledger.deposit(self.a, str(n + 1), f"r{n}")
        listing = self.ledger.postings.list(self.a)
        first = listing.limit(2).page()
        self.assertEqual(([p.ref for p in first.items], first.has_more, first.one_state), (["r0", "r1"], True, True))
        self.ledger.deposit(self.a, "1", "r9")
        assert first.cursor is not None
        second = listing.limit(2).after(first.cursor).page()
        self.assertEqual([p.ref for p in second.items], ["r2", "r3"])
        self.assertEqual([p.ref for p in listing.descending().limit(2).page().items], ["r9", "r4"])
        self.assertEqual([p.ref for p in listing.from_("r1").to("r3")], ["r1", "r2", "r3"])
        self.assertEqual([p.ref for p in listing.as_of(first.version)], ["r0", "r1", "r2", "r3", "r4"])
        self.assertEqual(len(_all(listing.snapshot("required").limit(2))), 6)
        with self.assertRaisesRegex(ValueError, "another listing"):
            listing.descending().after(first.cursor).page()

    def test_a_single_write_keeps_its_result_under_the_key(self) -> None:
        self.client.drop = 1  # the answer of an insert over the node's own route is lost
        receipt = self.db.insert(Customer(uuid.uuid4().hex, "Cy", f"{uuid.uuid4().hex}@x"))
        self.assertEqual((receipt.outcome, receipt.replayed), ("inserted", True))
        keys: list[str] = []
        send = self.client._request

        def spy(method: str, path: str, body: Any = None, headers: Any = None, *a: Any, **kw: Any) -> Any:
            if headers and "Idempotency-Key" in headers:
                keys.append(headers["Idempotency-Key"])
            return send(method, path, body, headers, *a, **kw)

        self.client._request = spy  # type: ignore[method-assign]
        self.db.insert(Customer(uuid.uuid4().hex, "Di", f"{uuid.uuid4().hex}@x"))
        stored = self.db.txn_result(keys[0])
        assert stored is not None
        self.assertEqual([r.outcome for r in stored.receipts], ["inserted"])

    def test_without_as_of_the_later_pages_are_current_and_say_so(self) -> None:
        for n in range(3):
            self.ledger.deposit(self.a, "1", f"r{n}")
        request = self.client._request

        def refuse(method: str, path: str, *a: Any, **kw: Any) -> Any:
            if "as_of=" in path:  # as a profile without "as_of allowed" answers
                detail = "profile app does not allow reads as of a time"
                raise OliviaDbError.of(403, {"type": "https://olivia-db.com/problems/forbidden", "detail": detail})
            return request(method, path, *a, **kw)

        self.client._request = refuse  # type: ignore[method-assign]
        listing = self.ledger.postings.list(self.a).limit(2)
        first = listing.page()
        assert first.cursor is not None
        second = listing.after(first.cursor).page()
        self.assertEqual(([p.ref for p in second.items], first.one_state, second.one_state), (["r2"], True, False))
        with self.assertRaises(ForbiddenError):
            listing.snapshot("required").after(first.cursor).page()
        with self.assertRaises(ForbiddenError):
            listing.as_of(first.version).page()

    def test_a_cursor_is_of_its_listing_and_of_nothing_else(self) -> None:
        for n in range(5):
            self.ledger.deposit(self.a, "1", f"r{n}")
            self.ledger.deposit(self.b, "1", f"r{n}")
        listing = self.ledger.postings.list(self.a)
        cursor = listing.limit(2).page().cursor
        assert cursor is not None
        again = self.ledger.postings.list(self.a).after(Cursor(str(cursor))).limit(3).page()
        self.assertEqual([p.ref for p in again.items], ["r2", "r3", "r4"])
        accounts = self.ledger.accounts
        open_ = accounts.list_by([lambda a: a.status, lambda a: a.balance], ["open"])
        of_index = open_.limit(1).page().cursor
        assert of_index is not None
        open_.after(of_index).page()
        closed = accounts.list_by([lambda a: a.status, lambda a: a.balance], ["closed"])
        text = str(cursor)
        wrong = [
            self.ledger.postings.list(self.b).after(cursor),
            listing.descending().after(cursor),
            listing.from_("r1").after(cursor),
            listing.to("r3").after(cursor),
            listing.where(lambda p: p.amount > Decimal(0)).after(cursor),
            listing.after(of_index),
            open_.after(cursor),
            closed.after(of_index),
            open_.from_(Decimal(1)).after(of_index),
        ]
        wrong += [listing.after(Cursor(text[:i])) for i in range(len(text))]
        for i, c in enumerate(text):
            wrong.append(listing.after(Cursor(text[:i] + ("b" if c == "a" else "a") + text[i + 1 :])))
        for made_up in (text + "a", "1:00", "made up", "", "ol1.WyIiLCIiXQ.0000000000000000"):
            wrong.append(listing.after(Cursor(made_up)))
        with mock.patch.object(self.client, "request", side_effect=AssertionError("a request was sent")):
            for bad in wrong:
                with self.assertRaises(InvalidCursorError):
                    bad.page()

    def test_listing_by_an_index_that_is_not_unique(self) -> None:
        accounts = self.ledger.accounts
        open_ = accounts.list_by([lambda a: a.status, lambda a: a.balance], ["open"])
        mine = [a.number for a in open_ if a.balance == Decimal(100) or a.balance == 0]
        self.assertIn("1", mine)
        rich = list(accounts.list_by([lambda a: a.status, lambda a: a.balance], ["open"]).from_(Decimal(100)))
        self.assertIn(Decimal(100), [a.balance for a in rich])
        self.assertTrue(all(a.balance >= 100 for a in rich))
        self.assertEqual(list(open_.where(lambda a: a.balance > Decimal(10**6))), [])
        with self.assertRaisesRegex(TypeError, "index"):
            accounts.list_by(lambda a: a.note, ["x"])
        with self.assertRaisesRegex(TypeError, "unique"):
            accounts.find_by([lambda a: a.status, lambda a: a.balance], ["open", Decimal(1)])
        with self.assertRaisesRegex(ValueError, "descending"):
            open_.descending()

    def test_a_check_names_its_exception_and_absence_and_negation_are_functions(self) -> None:
        def take(tx: Tx) -> None:
            tx.check(self.a, lambda a: olv.not_(a.balance >= Decimal(1000)), raises=InsufficientFunds)
            tx.check(self.a, lambda a: olv.is_absent(a.note))
            tx.check(self.a, lambda a: a.balance >= Decimal(1000), raises=InsufficientFunds)

        with self.assertRaises(InsufficientFunds) as caught:
            self.db.run_txn(take)
        self.assertEqual((caught.exception.refusal.kind, caught.exception.refusal.address), ("check", self.a))


if __name__ == "__main__":
    unittest.main()
