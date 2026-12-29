# SPDX-License-Identifier: Apache-2.0
"""Children that share a key (a child that is not ``unique``): every node that was inserted, listed or
looked up is read, changed and deleted at its own address."""

from __future__ import annotations

import os
import sys
import unittest
import uuid
from dataclasses import dataclass, replace

from oliviadb import NotFoundError, OliviaDbClient
from oliviadb import schema as olv
from oliviadb.model import Children, EntityDb, Ref

sys.path.insert(0, os.path.dirname(__file__))
from modelserver import Server


@olv.aggregate()
@dataclass
class Shop:
    id: str = olv.key("string(32)")
    pick: Ref[Order] | None = olv.field(optional=True)
    notes: Children[Note] = olv.children()
    orders: Children[Order] = olv.children()
    items: Children[Item] = olv.children()


@olv.child(Shop)
@dataclass
class Order:
    number: str = olv.key("string(8)")
    status: str = olv.field("string(8)")
    at: int = olv.field("int64")
    note: str = olv.field("string(16)")


@olv.child(Shop, unique=True)
@dataclass
class Item:
    number: str = olv.key("string(8)")
    status: str = olv.field("string(8)")
    at: int = olv.field("int64")
    note: str = olv.field("string(16)")


@olv.child(Shop, ordered=True)
@dataclass
class Note:
    text: str = olv.field("string(16)")


@olv.child(Shop, discriminator="kind")
@dataclass
class Line:
    number: str = olv.key("string(8)")


@olv.case(Line, goods="G")
class Goods(Line):
    name: str = olv.field("string(8)")


@olv.case(Line, fee="F")
class Fee(Line):
    amount: int = olv.field("int64")


@olv.child(Order, unique=True)
@dataclass
class Tag:
    name: str = olv.key("string(8)")
    text: str = olv.field("string(8)")


@olv.child(Item, unique=True)
@dataclass
class Mark:
    name: str = olv.key("string(8)")
    text: str = olv.field("string(8)")


SCHEMA = olv.Schema(
    "shop",
    1,
    Shop,
    Order,
    Item,
    Note,
    Line,
    Tag,
    Mark,
    indexes=[
        olv.Index("orders_by_status", Order, ["status", "at"]),
        olv.Index("items_by_status", Item, ["status", "at"]),
    ],
    profiles=[
        olv.Profile(
            "app",
            [
                "get Shop/{id}/**",
                "insert Shop",
                "update Shop/{id}",
                "insert Shop/{id}/Order",
                "update Shop/{id}/Order/{number}",
                "delete Shop/{id}/Order/{number}",
                "insert Shop/{id}/Item",
                "update Shop/{id}/Item/{number}",
                "delete Shop/{id}/Item/{number}",
                "insert Shop/{id}/Note",
                "update Shop/{id}/Note/*",
                "delete Shop/{id}/Note/*",
                "insert Shop/{id}/Order/{number}/Tag",
                "insert Shop/{id}/Item/{number}/Mark",
                "insert Shop/{id}/Line",
                "update Shop/{id}/Line/{number}",
                "lookup orders_by_status -> Shop",
                "lookup items_by_status -> Shop",
            ],
            service="app",
            settings=["consistency strong", "idempotency keep 1d", "txn scope cross"],
        )
    ],
)


class CaseDeclaration(unittest.TestCase):
    def test_a_case_that_is_already_a_dataclass_is_refused(self) -> None:
        @olv.aggregate(discriminator="kind")
        @dataclass
        class Base:
            id: str = olv.key("string(8)")

        @dataclass
        class Case(Base):
            name: str = olv.field("string(8)", optional=True)

        with self.assertRaisesRegex(olv.SchemaError, "takes no @dataclass"):
            olv.case(Base, one="O")(Case)


class Twins(unittest.TestCase):
    """Over HTTP; the embedded test runs the same methods."""

    server: Server

    @classmethod
    def setUpClass(cls) -> None:
        cls.server = Server(SCHEMA.olv())
        cls.addClassCleanup(cls.server.close)

    def client(self) -> OliviaDbClient:
        return OliviaDbClient(self.server.url, api_key="k-rw")

    def setUp(self) -> None:
        self.db = EntityDb.open(self.client(), SCHEMA)
        self.status = uuid.uuid4().hex[:8]  # one test's nodes in the index
        self.shop = self.db.ref(Shop, uuid.uuid4().hex)
        self.db.insert(Shop(self.shop._keys[0], None))

    def _three(self, cls: type, keys: tuple[str, str, str]) -> None:
        for n, (key, note) in enumerate(zip(keys, ("a", "b", "c"), strict=True)):
            self.db.insert_under(self.shop, cls(key, self.status, n + 1, note))

    def _notes(self, cls: type) -> list[str]:
        return [o.note for o in self.db.repository(cls).list_by([lambda o: o.status, lambda o: o.at], self.status)]

    def _through(self, cls: type, keys: tuple[str, str, str]) -> None:
        self._three(cls, keys)
        repo = self.db.repository(cls)
        by_status = repo.list_by([lambda o: o.status, lambda o: o.at], self.status)
        self.assertEqual([o.note for o in by_status], ["a", "b", "c"])
        self.assertEqual([o.note for o in by_status.from_(2).to(3)], ["b", "c"])
        first = by_status.limit(2).page()
        self.assertEqual([o.note for o in first.items], ["a", "b"])
        assert first.cursor is not None
        self.assertEqual([o.note for o in by_status.limit(2).after(first.cursor).page().items], ["c"])
        self.assertEqual([o.note for o in repo.list(self.shop)], ["a", "b", "c"])
        # load, change and delete through the address of each hit
        a, b, c = by_status
        self.assertEqual(len({Ref(a), Ref(b), Ref(c)}), 3)
        self.assertEqual(self.db.repository(cls).get(Ref(b)).note, "b")
        self.db.update(b, replace(b, note="b2"))
        loaded = self.db.repository(cls).get(Ref(c))
        loaded.note = "c2"
        self.db.save(loaded)
        self.db.delete(a)
        self.assertEqual(self._notes(cls), ["b2", "c2"])
        with self.assertRaises(NotFoundError):
            repo.get(Ref(a))
        self.db.delete(repo.get(Ref(b)))
        self.assertEqual(self._notes(cls), ["c2"])

    def test_two_children_with_one_key(self) -> None:
        self._through(Order, ("o-1", "o-1", "o-2"))

    def test_a_unique_child(self) -> None:
        self._through(Item, ("i-1", "i-2", "i-3"))

    def test_an_inserted_object_and_a_fetched_child_are_saved(self) -> None:
        a, b = Order("o-1", self.status, 1, "a"), Order("o-1", self.status, 2, "b")
        first = self.db.insert_under(self.shop, a)
        second = self.db.insert_under(self.shop, b)
        self.assertNotEqual(first.address, second.address)
        a.note = "a2"
        self.db.save(a)
        shop = self.db.repository(Shop).get(self.shop, fetch=lambda s: [s.orders])
        got = list(shop.orders)[1]
        got.note = "b2"
        self.db.save(got)
        self.assertEqual(self._notes(Order), ["a2", "b2"])
        self.db.delete(first.address)
        self.assertEqual(self._notes(Order), ["b2"])

    def test_a_stored_reference_names_one_of_them(self) -> None:
        self._three(Order, ("o-1", "o-1", "o-2"))
        b = list(self.db.repository(Order).list_by([lambda o: o.status, lambda o: o.at], self.status))[1]
        shop = self.db.repository(Shop).get(self.shop)
        shop.pick = Ref(b)
        self.db.save(shop)
        pick = self.db.repository(Shop).get(self.shop).pick
        assert pick is not None
        self.assertEqual(pick, Ref(b))
        self.assertEqual(self.db.repository(Order).get(pick).note, "b")

    def test_a_child_without_a_key(self) -> None:
        a = Note("a")
        self.db.insert_under(self.shop, a)
        self.db.insert_under(self.shop, Note("b"))
        a.text = "a2"
        self.db.save(a)
        repo = self.db.repository(Note)
        b = list(repo.list(self.shop))[1]
        self.assertEqual(repo.get(Ref(b)).text, "b")
        self.db.delete(b)
        self.assertEqual([n.text for n in repo.list(self.shop)], ["a2"])

    def test_the_case_of_one_of_them_is_changed(self) -> None:
        self.db.insert_under(self.shop, Goods(number="l-1", name="tea"))
        self.db.insert_under(self.shop, Goods(number="l-1", name="salt"))
        repo = self.db.repository(Line)
        salt = list(repo.list(self.shop))[1]
        self.db.change_case(salt, Fee(number="l-1", amount=5))
        first, second = repo.list(self.shop)
        self.assertEqual((type(first), first.name, type(second), second.amount), (Goods, "tea", Fee, 5))

    def test_a_child_below_one_inserted_in_the_same_transaction(self) -> None:
        def unique(tx):  # type: ignore[no-untyped-def]
            item = tx.insert_under(self.shop, Item("i-1", self.status, 1, "a"))
            tx.insert_under(item.address, Mark("m-1", "x"))

        self.db.run_txn(unique)

        def twins(tx):  # type: ignore[no-untyped-def]
            order = tx.insert_under(self.shop, Order("o-1", self.status, 1, "a"))
            tx.insert_under(order.address, Tag("t-1", "x"))

        with self.assertRaisesRegex(TypeError, "Order is not unique.*mark Order unique"):
            self.db.run_txn(twins)
        first = self.db.insert_under(self.shop, Order("o-1", self.status, 1, "a"))
        self.db.insert_under(first.address, Tag("t-1", "x"))

    def test_two_children_with_one_key_in_one_transaction(self) -> None:
        def work(tx):  # type: ignore[no-untyped-def]
            tx.insert_under(self.shop, Order("o-1", self.status, 1, "a"))
            tx.insert_under(self.shop, Order("o-1", self.status, 2, "b"))

        key = uuid.uuid4().hex
        self.db.run_txn(work, key=key)
        self.assertEqual(self._notes(Order), ["a", "b"])
        stored = self.db.txn_result(key)
        assert stored is not None
        self.assertNotEqual(stored.receipts[0].address, stored.receipts[1].address)


class EmbeddedTwins(Twins):
    @classmethod
    def setUpClass(cls) -> None:
        if not os.environ.get("OLIVIADB_EMBEDDED_LIB"):
            raise unittest.SkipTest("OLIVIADB_EMBEDDED_LIB not set")
        from oliviadb.embedded import Embedded

        cls.store = Embedded(SCHEMA.olv())
        cls.addClassCleanup(cls.store.close)

    def client(self) -> OliviaDbClient:
        return self.store.client("t", "app")


if __name__ == "__main__":
    unittest.main()
