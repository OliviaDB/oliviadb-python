# SPDX-License-Identifier: Apache-2.0
"""OliviaDB/oliviadb#565: the version 2 handle sends keys, drafts, patches and finds. Request shapes are those of
spec native-protocol.md 4.11 (``POST /v1/txn`` operations: ``path``, ``fields``, ``where``, ``if_version``, ``scope``,
``returning``, ``idempotency_key``) and 4.8 (``GET /v1/find``). The classes below have the shape of what
``oliviadb codegen --api 2 --lang python`` writes."""

from __future__ import annotations

import decimal
import os
import sys
import unittest
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any, ClassVar

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from oliviadb import InvalidRequestError, OliviaDbError, OutcomeUnknownError, v2
from oliviadb.dsl import Change, check_limit, compatible


@dataclass(frozen=True, kw_only=True)
class CustomerKey:
    TPATH: ClassVar[str] = "Customer"
    id: str

    @staticmethod
    def from_wire(key: Mapping[str, Any] | None) -> CustomerKey:
        return CustomerKey(id=v2.required(key, "id", v2.STRING))

    def to_wire(self) -> dict[str, Any]:
        return {"id": v2.STRING.encode(self.id)}


@dataclass(frozen=True, kw_only=True)
class AccountKey:
    TPATH: ClassVar[str] = "Customer/Account"
    NAMES: ClassVar[tuple[str, ...]] = ("number",)
    number: str

    def to_wire(self) -> dict[str, Any]:
        return {"number": v2.STRING.encode(self.number)}


@dataclass(frozen=True, kw_only=True)
class Account:
    key: AccountKey
    balance: decimal.Decimal

    @staticmethod
    def from_wire(node: Mapping[str, Any]) -> Account:
        f = node.get("fields")
        k = node.get("key") or {}
        return Account(
            key=AccountKey(number=k["number"]),
            balance=v2.required(f, "balance", v2.DECIMAL),
        )


@dataclass(frozen=True, kw_only=True)
class AccountDraft:
    balance: decimal.Decimal

    def to_fields(self) -> dict[str, Any]:
        return {"balance": v2.DECIMAL.encode(self.balance)}


@dataclass(frozen=True, kw_only=True)
class AccountPatch:
    balance: v2.Change[decimal.Decimal] = v2.KEEP

    def to_fields(self) -> dict[str, Any]:
        m: dict[str, Any] = {}
        if isinstance(self.balance, v2.Set):
            m["balance"] = v2.DECIMAL.encode(self.balance.value)
        return m


@dataclass(frozen=True, kw_only=True)
class AccountCond:
    balance: decimal.Decimal | v2.Cmp[decimal.Decimal] | None = None

    def to_cond(self) -> dict[str, Any]:
        m: dict[str, Any] = {}
        if self.balance is not None:
            m["balance"] = v2.cond_value(self.balance, v2.DECIMAL)
        return m


@dataclass(frozen=True, kw_only=True)
class AccountAdd:
    add_balance: decimal.Decimal | None = None

    def to_fields(self) -> dict[str, Any]:
        return {}

    def to_add(self) -> dict[str, Any]:
        return {} if self.add_balance is None else {"balance": v2.DECIMAL.encode(self.add_balance)}


class Fake:
    def __init__(self, answer: dict[str, Any]) -> None:
        self.answer = answer
        self.sent: list[Any] = []

    def txn(self, body: Mapping[str, Any]) -> tuple[int, Any]:
        self.sent.append(body)
        return 200, self.answer


class DbTest(unittest.TestCase):
    def test_a_node_is_named_by_the_keys_of_its_levels(self) -> None:
        self.assertEqual(
            v2.node_path(CustomerKey(id="C 1"), AccountKey(number="A,1")),
            "Customer/C%201/Account/A%2C1",
        )
        with self.assertRaises(v2.V2Error):
            v2.node_path()
        with self.assertRaises(v2.V2Error):
            v2.node_path("Customer")

    def test_an_insert_is_one_operation_with_the_draft_fields(self) -> None:
        f = Fake({"version": "7", "results": [{"op": "insert", "path": "Customer/C1/Account/A1"}]})
        w = v2.Db(f).insert(
            AccountDraft(balance=decimal.Decimal("5.00")),
            CustomerKey(id="C1"),
            AccountKey(number="A1"),
            idempotency_key="open:A1",
        )
        self.assertEqual(
            f.sent,
            [
                {
                    "ops": [
                        {"op": "insert", "path": "Customer/C1/Account/A1", "fields": {"balance": "5.00"}},
                    ],
                    "idempotency_key": "open:A1",
                }
            ],
        )
        self.assertEqual(w.results[0].path, "Customer/C1/Account/A1")

    def test_an_update_states_conditions_and_returns_the_typed_read(self) -> None:
        f = Fake({"version": "8", "replayed": False, "results": [{"op": "update", "values": {"balance": "9.50"}}]})
        r = v2.Db(f).update(
            AccountPatch(balance=v2.Set(decimal.Decimal("9.50"))),
            CustomerKey(id="C1"),
            AccountKey(number="A1"),
            where=[v2.Condition({"balance": {"ge": "0"}}, name="funded")],
            if_version=v2.Version.parse("7"),
            aggregate=True,
            returning=Account,
        )
        op = f.sent[0]["ops"][0]
        self.assertEqual(op["path"], "Customer/C1/Account/A1")
        self.assertEqual(op["where"], [{"name": "funded", "cond": {"balance": {"ge": "0"}}}])
        self.assertEqual((op["if_version"], op["scope"], op["returning"]), ("7", "aggregate", True))
        self.assertEqual(r.value.balance, decimal.Decimal("9.50"))  # type: ignore[union-attr]
        self.assertEqual(r.written.replayed, False)  # type: ignore[union-attr]

    def test_an_auto_key_insert_goes_to_plus_and_its_key_is_read_from_the_answers_path(self) -> None:
        f = Fake(
            {
                "version": "9",
                "results": [{"op": "insert", "path": "Customer/C1/Account/A%2C7", "values": {"balance": "5.00"}}],
            }
        )
        r = v2.Db(f).insert_auto(
            AccountDraft(balance=decimal.Decimal("5.00")), AccountKey, CustomerKey(id="C1"), returning=Account
        )
        op = f.sent[0]["ops"][0]
        self.assertEqual((op["op"], op["path"], op["returning"]), ("insert", "Customer/C1/Account/+", True))
        self.assertEqual(r.value.key.number, "A,7")  # type: ignore[union-attr]

    def test_a_put_is_one_put_operation_with_guards_and_a_typed_read(self) -> None:
        f = Fake(
            {
                "version": "9",
                "results": [{"op": "update", "path": "Customer/C1/Account/A1", "values": {"balance": "1"}}],
            }
        )
        r = v2.Db(f).put(
            AccountDraft(balance=decimal.Decimal("1")),
            CustomerKey(id="C1"),
            AccountKey(number="A1"),
            if_version=v2.Version.parse("7"),
            returning=Account,
        )
        op = f.sent[0]["ops"][0]
        self.assertEqual(
            (op["op"], op["path"], op["fields"], op["if_version"]),
            ("put", "Customer/C1/Account/A1", {"balance": "1"}, "7"),
        )
        self.assertEqual(r.written.results[0].op, "update")  # type: ignore[union-attr]
        self.assertEqual(r.value.key.number, "A1")  # type: ignore[union-attr]

    def test_a_transaction_hands_out_typed_results(self) -> None:
        f = Fake({"version": "9", "results": [{"op": "insert"}, {"op": "update", "values": {"balance": "1.00"}}]})
        hs: list[Any] = []

        def build(t: v2.Txn) -> None:
            t.insert(AccountDraft(balance=decimal.Decimal("0")), CustomerKey(id="C1"), AccountKey(number="B"))
            hs.append(
                t.update(
                    AccountPatch(balance=v2.Set(decimal.Decimal("1"))),
                    CustomerKey(id="C1"),
                    AccountKey(number="A1"),
                    returning=Account,
                )
            )

        w = v2.Db(f).transaction(build)
        self.assertEqual(len(f.sent[0]["ops"]), 2)
        self.assertEqual(w.get(hs[0]).balance, decimal.Decimal("1.00"))
        with self.assertRaises(v2.V2Error):
            w.get(v2.Handle(0, Account, (CustomerKey(id="C1"), AccountKey(number="B"))))

    def test_an_empty_patch_or_transaction_is_refused_before_sending(self) -> None:
        f = Fake({})
        db = v2.Db(f)
        with self.assertRaises(v2.V2Error):
            db.update(AccountPatch(), CustomerKey(id="C1"), AccountKey(number="A1"))
        with self.assertRaises(v2.V2Error):
            db.transaction(lambda t: None)
        self.assertEqual(f.sent, [])

    def test_an_add_is_sent_as_add_and_alone_it_is_enough(self) -> None:
        f = Fake({"version": "4", "results": [{"op": "update", "values": {"balance": "7.50"}}]})
        r = v2.Db(f).update(
            AccountAdd(add_balance=decimal.Decimal("-2.50")),
            CustomerKey(id="C1"),
            AccountKey(number="A1"),
            returning=Account,
        )
        self.assertEqual(f.sent[0]["ops"][0]["add"], {"balance": "-2.50"})
        self.assertNotIn("fields", f.sent[0]["ops"][0])
        self.assertEqual(r.value.balance, decimal.Decimal("7.50"))  # type: ignore[union-attr]
        with self.assertRaises(v2.V2Error):
            v2.Db(f).update(AccountAdd(), CustomerKey(id="C1"), AccountKey(number="A1"))

    def test_a_typed_condition_is_a_value_or_a_comparison(self) -> None:
        c = v2.cond(AccountCond(balance=v2.Cmp(ge=decimal.Decimal("0"), lt=decimal.Decimal("10.5"))), "in-range")
        self.assertEqual(c.wire(), {"name": "in-range", "cond": {"balance": {"ge": "0", "lt": "10.5"}}})
        self.assertEqual(v2.cond(AccountCond(balance=decimal.Decimal("1"))).wire(), {"cond": {"balance": "1"}})
        with self.assertRaises(v2.V2Error):
            v2.cond(AccountCond())
        with self.assertRaises(v2.V2Error):
            v2.cond(AccountCond(balance=v2.Cmp()))

    def test_a_delete_takes_conditions(self) -> None:
        f = Fake({"version": "3", "results": [{"op": "delete"}]})
        v2.Db(f).delete(CustomerKey(id="C1"), if_exists=True, if_version=v2.Version.parse("2"))
        self.assertEqual(
            f.sent[0]["ops"], [{"op": "delete", "path": "Customer/C1", "if_version": "2", "if_exists": True}]
        )

    def test_a_find_over_http_encodes_the_key_values_twice(self) -> None:
        from oliviadb import OliviaDbClient

        seen: list[str] = []
        c = object.__new__(OliviaDbClient)

        def request(method: str, path: str, body: Any = None) -> Any:
            seen.append(f"{method} {path}")
            return {"index": "i", "results": [], "next": None}

        c.request = request  # type: ignore[method-assign]
        f = v2.Find("Customer/Card", ("pan",), ("a,b",), lambda n: n)
        v2.Db(c).find(f, limit=5)
        # the key part `a,b` is `a%2Cb` to join the parts; the query value encodes that again
        self.assertEqual(seen, ["GET /v1/find/Customer/Card?limit=5&by=pan&key=a%252Cb"])


class OutcomeTest(unittest.TestCase):
    """``sdk-dsl.md`` 3.10: one set of names in a write's result and in a change record."""

    def test_the_words_of_the_server_become_the_outcomes_of_the_table(self) -> None:
        table = {
            "insert": "inserted",
            "update": "updated",
            "delete": "deleted",
            "unchanged": "checked",
            "check": "checked",
            "read": "read",
            "move": "moved",
            "copy": "copied",
            "frobnicate": "frobnicate",
        }
        written = v2.Written.from_wire({"version": "7", "results": [{"op": op} for op in table]})
        self.assertEqual([r.outcome for r in written.results], list(table.values()))
        for op, outcome in [("insert", "inserted"), ("replace", "updated"), ("delete", "deleted")]:
            change = Change("k", "p", "", "T", op, 1, None, None)  # type: ignore[arg-type]
            self.assertEqual(change.outcome, outcome)


class NewerGeneratorTest(unittest.TestCase):
    def test_a_name_the_library_does_not_have_says_both_and_what_to_do(self) -> None:
        with self.assertRaisesRegex(
            AttributeError, r"oliviadb \d+\.\d+\S* has no oliviadb\.v2\.CanFrob.*pip install -U"
        ):
            getattr(v2, "CanFrob")  # noqa: B009 (the type checker must not see the name)
        self.assertFalse(hasattr(v2, "CanFrob"))


class ImpossibleTimestampTest(unittest.TestCase):
    """RFC 3339 5.6 (hour 00-23, a full date and time with an offset): what is no such time is refused, not rolled
    over (OliviaDB/oliviadb#341). Every SDK refuses the same texts."""

    def test_impossible_and_incomplete_times_are_refused(self) -> None:
        for text in (
            "2026-12-16T24:00:00Z",
            "2026-02-31T10:00:00Z",
            "2026-12-16T10:00:00",
            "2026-12-16 10:00:00Z",
            "2026-12-16T10:00Z",
            "20261216T100000Z",
            "2026-12-16T10:00:00+24:00",
        ):
            with self.subTest(text=text), self.assertRaises(v2.V2Error):
                v2.TIMESTAMP.decode(text)
        self.assertEqual(
            v2.TIMESTAMP.decode("2026-12-16t10:00:00.1234567+02:00").isoformat(), "2026-12-16T08:00:00.123456+00:00"
        )


class KeyedResendTest(unittest.TestCase):
    """network-api.md, ``POST /v1/txn``: a repeat under the key answers the stored result, so a keyed
    transaction of unknown outcome (504) is sent again, three times at most; one without a key never is."""

    def run_one(self, failures: int, key: str | None) -> tuple[int, Any]:
        sent = 0

        class Native:
            def txn(self, body: Mapping[str, Any]) -> tuple[int, Any]:
                nonlocal sent
                sent += 1
                if sent <= failures:
                    return 504, {"type": "outcome-unknown", "status": 504, "retryable": False}
                return 200, {"version": "8", "replayed": True, "results": [{"op": "delete"}]}

        try:
            out: Any = v2.Db(Native()).transaction(lambda t: t.delete(CustomerKey(id="C1")), idempotency_key=key)
        except OliviaDbError as e:
            out = e
        return sent, out

    def test_a_504_is_sent_again_under_the_key_only_and_not_for_ever(self) -> None:
        sent, out = self.run_one(2, "pay-1")
        self.assertEqual((sent, out.replayed), (3, True))
        sent, out = self.run_one(1, None)
        self.assertEqual(sent, 1)
        self.assertIsInstance(out, OutcomeUnknownError)
        sent, out = self.run_one(99, "pay-2")
        self.assertEqual(sent, 4)
        self.assertIsInstance(out, OutcomeUnknownError)


if __name__ == "__main__":
    unittest.main()


class CharsLimitTest(unittest.TestCase):
    """Scenario "chars" (OliviaDB/oliviadb#647; spec schema.md 4.17, sdk-dsl.md 1): a ``chars`` limit counts Unicode
    scalar values, so the same texts pass and fail in every SDK."""

    def test_a_chars_limit_counts_code_points_and_a_plain_one_bytes(self) -> None:
        smile = "\U0001f600"  # 1 character, 2 UTF-16 units, 4 bytes
        e = "e\u0301"  # 2 characters (a combining mark), 3 bytes
        thumb = "\U0001f44d\U0001f3fd"  # 2 characters, 4 UTF-16 units, 8 bytes
        for limit in ("string(4 chars)", "string(4 chars,ebcdic(37))"):
            for ok in (smile * 4, e + e, thumb + thumb, "abcd"):
                check_limit("nick", limit, ok)
            for bad in (smile * 5, e + e + "e", "abcde"):
                with self.subTest(limit=limit, bad=bad), self.assertRaises(InvalidRequestError) as c:
                    check_limit("nick", limit, bad)
                self.assertEqual((c.exception.field, c.exception.problem["limit"]), ("nick", 4))
        check_limit("code", "string(4)", smile)
        check_limit("code", "string(4,ebcdic(37))", "abcd")
        for limit, bad in (("string(4)", smile + "a"), ("string(4,ebcdic(37))", "abcde")):
            with self.assertRaises(InvalidRequestError):
                check_limit("code", limit, bad)
        # a widening to characters reads older nodes, and code a version behind reads newer ones
        for written, model in (
            ("string(4)", "string(4 chars)"),
            ("string(4)", "string(9 chars)"),
            ("string(4 chars)", "string(4)"),
            ("string(4 chars)", "string(9 chars)"),
            ("string(4,ebcdic(37))", "string(4 chars,ebcdic(37))"),
        ):
            self.assertTrue(compatible(written, model), (written, model))
        for written, model in (
            ("string(8)", "string(4 chars)"),
            ("string(4)", "string(8)"),
            ("string(4)", "string(4 chars,ebcdic(37))"),
        ):
            self.assertFalse(compatible(written, model), (written, model))


class Pages:
    """A native client that answers listing reads with prepared pages (``nodes``, ``next``, ``version``)."""

    def __init__(self, *answers: tuple[list[str], str | None, int]) -> None:
        self.answers = list(answers)
        self.asked: list[tuple[str, dict[str, str]]] = []

    def get(self, path: str, params: Mapping[str, str]) -> Any:
        self.asked.append((path, dict(params)))
        numbers, nxt, version = self.answers.pop(0)
        answer = {
            "nodes": [{"key": {"number": n}, "fields": {"balance": "1.00"}} for n in numbers],
            "next": nxt,
            "version": version,
        }

        class Rows:
            def to_json(self, listing: bool) -> Any:
                return answer

        return Rows()


def accounts(state_allowed: bool) -> v2.Listing[Account, AccountKey, Any]:
    """What a generated ``list_customer_accounts(CustomerKey(id="C1"))`` returns."""
    return v2.Listing(
        v2.node_path(CustomerKey(id="C1")) + "/Account",
        Account.from_wire,
        lambda k: v2.key_bound(k.to_wire(), AccountKey.NAMES),
        state_allowed,
    )


class ListingTest(unittest.TestCase):
    """OliviaDB/oliviadb#353 (spec sdk-dsl 3.2)."""

    def test_the_pages_after_the_first_are_read_at_its_version(self) -> None:
        f = Pages((["A1"], "A1", 9), (["A2"], None, 9))
        db = v2.Db(f)
        listing = accounts(True).from_(AccountKey(number="A0")).to(AccountKey(number="A,9")).limit(1).descending()
        first = db.list(listing)
        self.assertEqual([a.key.number for a in first.items], ["A1"])
        self.assertTrue(first.has_more and first.one_state)
        second = db.next(first)
        assert second is not None
        self.assertFalse(second.has_more)
        self.assertIsNone(db.next(second))
        same = {"from": "A0", "to": "A%2C9", "limit": "1", "order": "desc"}
        self.assertEqual(
            f.asked,
            [("Customer/C1/Account", same), ("Customer/C1/Account", {**same, "after": "A1", "as_of": "9"})],
        )

    def test_all_reads_to_the_end_over_empty_pages(self) -> None:
        f = Pages((["A1"], "A1", 9), ([], "A5", 9), (["A7"], None, 9))
        self.assertEqual([a.key.number for a in v2.Db(f).all(accounts(True))], ["A1", "A7"])

    def test_without_as_of_the_page_says_that_the_state_may_change(self) -> None:
        f = Pages((["A1"], "A1", 9), (["A2"], None, 11))
        db = v2.Db(f)
        first = db.list(accounts(False))
        self.assertTrue(first.one_state)
        second = db.next(first)
        assert second is not None
        self.assertFalse(second.one_state)
        self.assertEqual(f.asked[1][1], {"after": "A1"})

    def test_the_iteration_says_whether_it_was_one_state(self) -> None:
        walk = v2.Db(Pages((["A1"], "A1", 9), (["A2"], None, 11))).all(accounts(False))
        self.assertEqual([a.key.number for a in walk], ["A1", "A2"])
        self.assertFalse(walk.one_state)
        walk = v2.Db(Pages((["A1"], "A1", 9), (["A2"], None, 9))).all(accounts(True))
        self.assertEqual(len(list(walk)), 2)
        self.assertTrue(walk.one_state)

    def test_a_required_snapshot_pins_and_keeps_the_servers_refusal(self) -> None:
        f = Pages((["A1"], "A1", 9), (["A2"], None, 9))
        db = v2.Db(f)
        list(db.all(accounts(False).snapshot("required")))
        self.assertEqual(f.asked[1][1], {"after": "A1", "as_of": "9"})

    def test_a_cursor_is_of_one_listing_and_order_and_carries_the_state(self) -> None:
        f = Pages((["A1"], "A1", 9), (["A2"], None, 9))
        db = v2.Db(f)
        cursor = db.list(accounts(True)).cursor
        assert cursor is not None
        other: v2.Listing[Account, AccountKey, Any] = v2.Listing("Customer/C2/Account", Account.from_wire, None, True)
        for wrong in (
            other.after(cursor),
            accounts(True).descending().after(cursor),
            accounts(True).after(v2.Cursor("zz")),
            accounts(True).after(v2.Cursor(str(cursor)[:-1])),
            accounts(True).after(v2.Cursor(str(cursor) + "0")),
            accounts(True).after(v2.Cursor("")),
        ):
            with self.assertRaises(v2.V2Error):
                db.list(wrong)
        self.assertEqual(len(f.asked), 1)
        db.list(accounts(True).after(v2.Cursor(str(cursor))))
        self.assertEqual(f.asked[1][1], {"after": "A1", "as_of": "9"})

    def test_the_text_of_a_cursor(self) -> None:
        f = Pages((["A1"], "A1", 9))
        cursor = v2.Db(f).list(accounts(True)).cursor
        self.assertEqual(str(cursor), "ol1.WyI5IiwiQTEiXQ.829b4aa3bb3610d4")

    def test_a_cursor_of_0_7_0_goes_on(self) -> None:
        # What 0.7.0 gave out: the hex of ["listing","order","state","next"].
        older = b'["Customer/C1/Account","asc","9","A1"]'.hex()
        f = Pages((["A2"], None, 9))
        v2.Db(f).list(accounts(True).after(v2.Cursor(older)))
        self.assertEqual(f.asked[0][1], {"after": "A1", "as_of": "9"})

    def test_a_bound_names_the_leading_parts_of_a_key(self) -> None:
        self.assertEqual(v2.key_bound({"posted": "t", "seq": None}, ("posted", "seq")), "t")
        self.assertEqual(v2.key_bound({"seq": 2, "at": "a b"}, ("seq", "at")), "2,a%20b")
        with self.assertRaises(v2.V2Error):
            v2.key_bound({"posted": None, "seq": 1}, ("posted", "seq"))
