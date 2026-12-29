# SPDX-License-Identifier: Apache-2.0
"""Value types, enums, sizes from the language's words, projections and pydantic models (spec
sdk-model.md 1), against a server. The pydantic tests need pydantic."""

# ruff: noqa: RUF009 (the marks are dataclass fields)
from __future__ import annotations

import datetime
import enum
import os
import sys
import unittest
import uuid
from dataclasses import dataclass
from decimal import Decimal
from typing import Annotated, Any

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
sys.path.insert(0, os.path.dirname(__file__))

from modelserver import Server
from oliviadb import OliviaDbClient
from oliviadb import schema as olv
from oliviadb.model import Children, EntityDb, NotLoaded, Version

try:
    import pydantic
except ImportError:  # pragma: no cover
    pydantic = None  # type: ignore[assignment]


@olv.value
@dataclass(frozen=True)
class Email:
    text: str

    def __post_init__(self) -> None:
        if "@" not in self.text:
            raise ValueError(f"not an address: {self.text}")


class Status(enum.Enum):
    open = "O"
    closed = "C"


class Words:
    """A size word as pydantic's StringConstraints and Field(max_digits=) have it."""

    def __init__(self, **kw: int) -> None:
        self.__dict__.update(kw)


@olv.aggregate()
@dataclass
class Person:
    id: str = olv.key("string(32)")
    name: Annotated[str, Words(max_length=40)] = olv.field()
    email: Email = olv.field("string(60)")
    status: Status = olv.field()
    born: datetime.date = olv.field()
    credit: Annotated[Decimal, Words(max_digits=10, decimal_places=2)] = olv.field()


@olv.projection(Person)
@dataclass
class PersonName:
    name: str = olv.field()


def people(*classes: type) -> olv.Schema:
    return olv.Schema(
        "people",
        1,
        *classes,
        profiles=[
            olv.Profile(
                "app",
                [f"get {c}/{{id}}/**" for c in ("Person",)]
                + ["list Person limit 100", "insert Person", "update Person/{id}", "delete Person/{id}"],
                service="app",
                settings=["idempotency keep 1d"],
            )
        ],
    )


class Types(unittest.TestCase):
    def test_sizes_value_types_and_enums_reach_the_schema_and_come_back(self) -> None:
        schema = people(Person)
        text = schema.olv()
        for line in ("name: string(40)", "email: string(60)", "status: enum", "credit: decimal(10,2)"):
            self.assertIn(line, text)
        server = Server(text)
        self.addCleanup(server.close)
        db = EntityDb.open(OliviaDbClient(server.url, api_key="k-rw"), schema)
        born = datetime.date(1990, 5, 1)
        db.insert(Person("p1", "Ada", Email("a@x"), Status.open, born, Decimal("5")))
        got = db.repository(Person).get(db.ref(Person, "p1"))
        self.assertEqual((got.email, got.status, got.born, got.credit), (Email("a@x"), Status.open, born, Decimal("5")))
        db.save(got)  # nothing changed, though 5 was stored as 5.00
        got.status = Status.closed
        got.email = Email("b@x")
        db.save(got)
        self.assertEqual(db.repository(Person).get(db.ref(Person, "p1")).status, Status.closed)

        view = db.repository(PersonName).get(db.ref(PersonName, "p1"))
        self.assertEqual(view.name, "Ada")
        self.assertEqual([p.name for p in db.repository(PersonName).list()], ["Ada"])
        view.name = "Eve"
        for write in (db.save, db.delete):
            with self.assertRaisesRegex(TypeError, "read only"):
                write(view)

        # A stored value the value type refuses is a decode error that names the field.
        db._client._request("PATCH", "/v1/aggregates/Person/p1", {"fields": {"email": "nobody"}})
        with self.assertRaisesRegex(olv.SchemaError, "Person.email"):
            db.repository(Person).get(db.ref(Person, "p1"))


@unittest.skipIf(pydantic is None, "pydantic is not installed")
class Pydantic(unittest.TestCase):
    def test_a_pydantic_model_is_the_entity(self) -> None:
        from pydantic import BaseModel, ConfigDict, Field, StringConstraints

        @olv.aggregate(name="Shopper")
        class Shopper(BaseModel):
            id: str = olv.key("string(32)")
            name: Annotated[str, StringConstraints(max_length=40)] = olv.field()
            balance: Annotated[Decimal, olv.field(), Field(max_digits=12, decimal_places=2)]
            nick: str | None = olv.field("string(20)")
            lines: Children[Line] = olv.children()
            version: Version = olv.version()

        @olv.child(Shopper, unique=True)
        class Line(BaseModel):
            model_config = ConfigDict(frozen=True)
            number: str = olv.key("string(36)")
            total: Decimal = olv.field("decimal(12,2)")

        # A forward reference of a class inside a function is given to pydantic.
        Shopper.model_rebuild(_types_namespace={"Line": Line, "Children": Children, "Version": Version})
        schema = olv.Schema(
            "shop",
            1,
            Shopper,
            Line,
            profiles=[
                olv.Profile(
                    "app",
                    [
                        "get Shopper/{id}/**",
                        "insert Shopper",
                        "insert Shopper/{id}/Line",
                        "update Shopper/{id}",
                        "update Shopper/{id}/Line/{number}",
                    ],
                    service="app",
                    settings=["idempotency keep 1d"],
                )
            ],
        )
        text = schema.olv()
        self.assertIn("name: string(40)", text)
        self.assertIn("balance: decimal(12,2)", text)
        server = Server(text)
        self.addCleanup(server.close)
        db = EntityDb.open(OliviaDbClient(server.url, api_key="k-rw"), schema)
        key = uuid.uuid4().hex
        new = Shopper(id=key, name="Ada", balance=Decimal("10"), nick=None)
        db.insert(new)
        db.insert_under(new, Line(number="1", total=Decimal("2")))
        got: Any = db.repository(Shopper).get(db.ref(Shopper, key), fetch=lambda c: [c.lines])
        self.assertIsInstance(got, Shopper)
        self.assertEqual((got.name, got.balance, got.nick), ("Ada", Decimal("10"), None))
        (line,) = got.lines
        self.assertEqual(line.total, Decimal("2"))
        got.balance = Decimal("8")
        db.save(got)
        self.assertEqual(got.model_dump(exclude={"lines", "version"})["balance"], Decimal("8"))
        changed = line.model_copy(update={"total": Decimal("3")})
        with self.assertRaisesRegex(TypeError, "update"):
            db.save(line)
        receipt = db.update(line, changed)
        assert receipt.value is not None
        self.assertEqual(receipt.value.total, Decimal("3"))
        with self.assertRaises(NotLoaded):
            list(db.repository(Shopper).get(db.ref(Shopper, key)).lines)


if __name__ == "__main__":
    unittest.main()
