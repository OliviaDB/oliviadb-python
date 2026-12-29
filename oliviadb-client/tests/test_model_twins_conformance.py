# SPDX-License-Identifier: Apache-2.0
"""`conformance/model-twins.json` of the specification: a child with a unique key, two children with one
key and a child without a key, each listed, read, saved, referred to and deleted, on every transport.
Without the server binary or the embedded library the tests of each skip."""

from __future__ import annotations

import json
import os
import sys
import unittest
import uuid
from dataclasses import dataclass
from typing import Any

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
sys.path.insert(0, os.path.dirname(__file__))

from modelserver import Server
from oliviadb import OliviaDbClient
from oliviadb import schema as olv
from oliviadb.model import EntityDb, Ref

with open(os.path.join(os.path.dirname(__file__), "conformance", "model-twins.json")) as f:
    DOC = json.load(f)


@olv.aggregate()
@dataclass
class Shop:
    id: str = olv.key("string(36)")
    pick_item: Ref[Item] | None = olv.field("ref Shop/Item")
    pick_order: Ref[Order] | None = olv.field("ref Shop/Order")
    pick_note: Ref[Note] | None = olv.field("ref Shop/Note")


@olv.child(Shop, unique=True)
@dataclass
class Item:
    number: str = olv.key("string(8)")
    label: str = olv.field("string(8)")


@olv.child(Shop, duplicate=True)
@dataclass
class Order:
    number: str = olv.key("string(8)")
    label: str = olv.field("string(8)")


@olv.child(Shop, ordered=True)
@dataclass
class Note:
    label: str = olv.field("string(8)")


TYPES: dict[str, type] = {"Item": Item, "Order": Order, "Note": Note}
SCHEMA = olv.Schema("twins", 1, Shop, Item, Order, Note)


class Cases(unittest.TestCase):
    server: Server

    @classmethod
    def setUpClass(cls) -> None:
        cls.server = Server(DOC["schema"])
        cls.addClassCleanup(cls.server.close)

    def client(self) -> Any:
        return OliviaDbClient(self.server.url, api_key="k-rw")

    def run_case(self, db: EntityDb, steps: list[dict[str, Any]]) -> None:
        id = uuid.uuid4().hex
        db.insert(Shop(id, None, None, None))
        shop = db.ref(Shop, id)
        kept: dict[str, Any] = {}
        for n, step in enumerate(steps):
            do, at = step["do"], f"step {n}: {step}"
            if do == "insert":
                cls = TYPES[step["type"]]
                key = [step["number"]] if "number" in step else []
                kept[step["as"]] = db.insert_under(shop, cls(*key, step["label"])).address
            elif do == "list":
                got = [o.label for o in db.repository(TYPES[step["type"]]).list(shop)]
                self.assertEqual(got, step["labels"], at)
            elif do == "get":
                address = kept[step["at"]]
                self.assertEqual(db.repository(type_of(address)).get(address).label, step["label"], at)
            elif do == "save":
                address = kept[step["at"]]
                loaded = db.repository(type_of(address)).get(address)
                loaded.label = step["label"]
                db.save(loaded)
            elif do == "delete":
                db.delete(kept[step["at"]])
            elif do == "ref":
                address = kept[step["at"]]
                holder = db.repository(Shop).get(shop)
                setattr(holder, f"pick_{type_of(address).__name__.lower()}", Ref(address))
                db.save(holder)
            elif do == "follow":
                ref = getattr(db.repository(Shop).get(shop), f"pick_{step['type'].lower()}")
                self.assertEqual(db.repository(TYPES[step["type"]]).get(ref).label, step["label"], at)
            else:
                self.fail(at)

    def test_cases(self) -> None:
        for case in DOC["cases"]:
            with self.subTest(case["name"]):
                self.run_case(EntityDb.open(self.client(), SCHEMA), case["steps"])


def type_of(address: Any) -> type:
    return TYPES[address.path.split("/")[-1 if address.path.count("/") == 2 else -2]]


class EmbeddedCases(Cases):
    @classmethod
    def setUpClass(cls) -> None:
        if not os.environ.get("OLIVIADB_EMBEDDED_LIB"):
            raise unittest.SkipTest("OLIVIADB_EMBEDDED_LIB not set")
        from oliviadb.embedded import Embedded

        cls.store = Embedded(DOC["schema"])
        cls.addClassCleanup(cls.store.close)

    def client(self) -> Any:
        return self.store.client("t", "app")


if __name__ == "__main__":
    unittest.main()
