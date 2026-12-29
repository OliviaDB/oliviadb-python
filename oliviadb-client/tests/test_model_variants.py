# SPDX-License-Identifier: Apache-2.0
"""Variants in the class model (spec sdk-model.md 1.5, OliviaDB/oliviadb#634) against a server: the cases of a
``variant on`` are the application's subclasses. The expected values are the specification's."""

# ruff: noqa: RUF009 (the marks are dataclass fields)
from __future__ import annotations

import datetime
import hashlib
import json
import os
import sys
import unittest
import uuid
from dataclasses import dataclass
from typing import Any, Literal

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
sys.path.insert(0, os.path.dirname(__file__))

from modelserver import Server
from oliviadb import OliviaDbClient
from oliviadb import schema as olv
from oliviadb.model import EntityDb, OtherCase, StaleEntity, Tx, Version


@olv.aggregate(discriminator="kind")
@dataclass
class Party:
    id: str = olv.key("string(32)")
    name: str = olv.field("string(80)")
    version: Version = olv.version()


@olv.case(Party, person="P")
class Person(Party):
    born: datetime.date = olv.field()
    nick: str = olv.field("string(20)")


@olv.case(Party, company="C", trust="T")
class Organisation(Party):
    kind: Literal["company", "trust"] = olv.discriminator()
    reg_no: str = olv.field("string(20)")


@olv.unknown_case(Party)
class OtherParty(Party):
    kind: str = olv.discriminator()


INDEXES = [
    olv.Index("party_by_name", Party, ["name"]),
    olv.Index("party_by_reg", Organisation, ["reg_no"], unique=True),
]
PROFILE = olv.Profile(
    "app",
    [
        "get Party/{id}/**",
        "list Party limit 100",
        "insert Party",
        "update Party/{id}",
        "delete Party/{id}",
        "lookup party_by_name -> Party",
        "lookup party_by_reg -> Party",
    ],
    service="app",
    settings=["consistency strong, as_of allowed", "idempotency keep 1d", "txn scope cross max 8 records"],
)
PARTIES = olv.Schema("parties", 1, Party, indexes=INDEXES, profiles=[PROFILE])


# `conformance/model-variants.json` of the specification, a copy checked by its hash.
FILE = os.path.join(os.path.dirname(__file__), "conformance", "model-variants.json")
PINNED = "030932afb0532b4ca31ce375cd3207a9d7e89ec98e4306d3895a5fcb0e177033"


class Recording(OliviaDbClient):
    sent: list[tuple[str, str, Any]]

    def _request(self, method: str, path: str, body: Any = None, *a: Any, **kw: Any) -> Any:
        if method != "GET":
            self.sent.append((method, path, body))
        return super()._request(method, path, body, *a, **kw)


class Variants(unittest.TestCase):
    server: Server
    db: EntityDb
    client: OliviaDbClient

    @classmethod
    def setUpClass(cls) -> None:
        cls.server = Server(PARTIES.olv())
        cls.addClassCleanup(cls.server.close)

    def setUp(self) -> None:
        self.client = OliviaDbClient(self.server.url, api_key="k-rw")
        self.db = EntityDb.open(self.client, PARTIES)
        self.name = uuid.uuid4().hex
        self.p, self.o = uuid.uuid4().hex, uuid.uuid4().hex
        self.db.insert(Person(self.p, self.name, born=datetime.date(1990, 1, 2), nick="ann"))
        self.db.insert(Organisation(self.o, self.name, kind="trust", reg_no=self.o[:12]))

    def get(self, key: str) -> Any:
        return self.db.repository(Party).get(self.db.ref(Party, key))

    def test_the_conformance_case(self) -> None:
        with open(FILE, "rb") as f:
            data = f.read()
        self.assertEqual(hashlib.sha256(data).hexdigest(), PINNED)
        case = json.loads(data)
        self.assertEqual(case["version"], 1)
        self.assertEqual(PARTIES.olv(), case["schema"])
        client = Recording(self.server.url, api_key="k-rw")
        db = EntityDb.open(client, PARTIES)
        client._request("DELETE", "/v1/aggregates/Party/p1") if self._there(db) else None
        client.sent = []
        db.insert(Person("p1", "Ada", born=datetime.date(1990, 1, 2), nick="ann"))
        loaded = db.repository(Party).get(db.ref(Party, "p1"))
        db.change_case(loaded, Organisation("p1", "Ada", kind="company", reg_no="R1"))
        expected = [r for c in case["cases"] for r in c["requests"]]
        for op in expected[-1]["body"]["ops"]:
            if op.get("since") == "$v":
                op["since"] = str(loaded.version)
        sent = [{"method": m, "path": p, "body": b} for m, p, b in client.sent]
        sent[-1]["body"].pop("idempotency_key", None)
        self.assertEqual(sent, expected)
        stored = client._request("GET", "/v1/aggregates/Party/p1")[1]["fields"]
        self.assertEqual(stored, case["cases"][-1]["stored"])

    def _there(self, db: EntityDb) -> bool:
        return db.repository(Party).find(db.ref(Party, "p1")) is not None

    def test_each_node_is_read_as_its_case(self) -> None:
        person, org = self.get(self.p), self.get(self.o)
        self.assertEqual((type(person), person.kind, person.born), (Person, "person", datetime.date(1990, 1, 2)))
        self.assertEqual((type(org), org.kind, org.reg_no), (Organisation, "trust", self.o[:12]))
        listed = {type(x).__name__ for x in self.db.repository(Party).list_by(lambda c: c.name, self.name)}
        self.assertEqual(listed, {"Person", "Organisation"})

    def test_a_case_repository_gives_its_case_only(self) -> None:
        people = self.db.repository(Person)
        ids = [x.id for x in people.list().limit(100)]
        self.assertIn(self.p, ids)
        self.assertNotIn(self.o, ids)
        self.assertEqual(people.get(self.db.ref(Person, self.p)).nick, "ann")
        with self.assertRaises(OtherCase) as other:
            people.get(self.db.ref(Person, self.o))
        self.assertIn("Person", str(other.exception))
        self.assertIn("trust", str(other.exception))
        found = self.db.repository(Organisation).find_by(lambda c: c.reg_no, self.o[:12])
        self.assertEqual(found.id, self.o)

    def test_save_and_a_plain_save_never_changes_the_case(self) -> None:
        org = self.get(self.o)
        org.reg_no = "R-" + self.o[:8]
        self.db.save(org)
        self.assertEqual(self.get(self.o).reg_no, "R-" + self.o[:8])
        org.kind = "company"
        with self.assertRaisesRegex(TypeError, "change_case"):
            self.db.save(org)

    def test_change_case_removes_what_the_old_case_had(self) -> None:
        org = self.get(self.o)
        now = self.db.change_case(org, Person(self.o, org.name, born=datetime.date(2000, 5, 6), nick="bo")).value
        self.assertEqual((type(now), now.nick), (Person, "bo"))
        stored = self.client._request("GET", f"/v1/aggregates/Party/{self.o}")[1]["fields"]
        self.assertEqual(stored, {"name": self.name, "kind": "person", "born": "2000-05-06", "nick": "bo"})
        self.assertIsNone(self.db.repository(Organisation).find_by(lambda c: c.reg_no, self.o[:12]))
        with self.assertRaises(StaleEntity):  # the object read before
            self.db.save(org)

        # and in a transaction, to the case with several members
        def back(tx: Tx) -> None:
            person = tx.get(tx.ref(Party, self.o))
            tx.change_case(person, Organisation(self.o, "renamed", kind="company", reg_no=self.o[:12]))

        self.db.run_txn(back)
        again = self.get(self.o)
        self.assertEqual((type(again), again.kind, again.name), (Organisation, "company", "renamed"))
        self.assertEqual(self.db.repository(Organisation).find_by(lambda c: c.reg_no, self.o[:12]).id, self.o)

    def test_a_case_the_classes_do_not_know(self) -> None:
        newer = PARTIES.olv().replace('trust = "T" }', 'trust = "T", fund = "F" }')
        newer = newer.replace("    company, trust {", "    fund {\n      isin: string(12)\n    }\n    company, trust {")
        server = Server(newer)
        self.addCleanup(server.close)
        client = OliviaDbClient(server.url, api_key="k-rw")
        client._request("POST", "/v1/aggregates/Party/f1", {"fields": {"name": "Fund", "kind": "fund", "isin": "X"}})
        db = EntityDb.open(client, PARTIES)
        fund = db.repository(Party).get(db.ref(Party, "f1"))
        self.assertEqual((type(fund), fund.kind, fund.name), (OtherParty, "fund", "Fund"))
        fund.name = "Fund 2"
        db.save(fund)
        stored = client._request("GET", "/v1/aggregates/Party/f1")[1]["fields"]
        self.assertEqual(stored, {"name": "Fund 2", "kind": "fund", "isin": "X"})
        with self.assertRaises(TypeError):
            db.insert(OtherParty("f2", "n", kind="fund"))
        with self.assertRaises(TypeError):
            db.change_case(fund, Person("f1", "n", born=datetime.date(2000, 1, 1), nick="x"))

    def test_without_a_fallback_the_error_names_type_key_and_member(self) -> None:
        @olv.aggregate("Party", discriminator="kind")
        @dataclass
        class Bare:
            id: str = olv.key("string(32)")
            name: str = olv.field("string(80)")

        @olv.case(Bare, person="P")
        class BarePerson(Bare):
            born: datetime.date = olv.field()
            nick: str = olv.field("string(20)")

        db = EntityDb.open(self.client, olv.Schema("parties", 1, Bare, profiles=[PROFILE]))
        with self.assertRaises(olv.SchemaError) as e:
            db.repository(Bare).get(db.ref(Bare, self.o))
        for part in ("Party", self.o, "trust"):
            self.assertIn(part, str(e.exception))

    def test_a_hidden_discriminator_or_case_field_is_refused_at_open(self) -> None:
        for hidden in ("kind", "nick"):
            shown = ", ".join(f for f in ("name", "kind", "born", "nick", "reg_no") if f != hidden)
            profile = olv.Profile(
                "app",
                [f"get Party/{{id}} fields({shown})"],
                service="app",
                settings=["consistency strong"],
            )
            server = Server(olv.Schema("parties", 1, Party, profiles=[profile]).olv())
            self.addCleanup(server.close)
            client = OliviaDbClient(server.url, api_key="k-rw")
            with self.assertRaisesRegex(olv.SchemaError, hidden):
                EntityDb.open(client, PARTIES)


if __name__ == "__main__":
    unittest.main()
