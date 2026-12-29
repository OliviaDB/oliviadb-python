# SPDX-License-Identifier: Apache-2.0
"""What ``EntityDb.open`` and a read do with a class under a profile (spec sdk-model.md 1.2, 1.4,
1.5): the cases of ``conformance/model-open.json``, the copy's hash pinned, and against a server."""

from __future__ import annotations

import asyncio
import dataclasses
import hashlib
import json
import os
import socket
import sys
import unittest
from typing import Any

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
sys.path.insert(0, os.path.dirname(__file__))

from modelserver import Server
from oliviadb import NotFoundError, OliviaDbClient
from oliviadb import schema as olv
from oliviadb.model import EntityDb, NotLoaded
from oliviadb.native import NativeClient
from oliviadb.native_async import AsyncNativeClient

FILE = os.path.join(os.path.dirname(__file__), "conformance", "model-open.json")
PINNED = "bffb19eb28c98b6c15a832e3eeb655e1c15271ebbb4ebf0177321c285f6e0073"
TYPES = {"id": "string(4)", "name": "string(20)", "ssn": "string(11)", "phone": "string(16)", "region": "string(4)"}
CAPABILITIES = ["txn.returning", "read.fetch", "txn.idempotency-lookup"]


def customer(fields: list[dict[str, Any]], projection: bool = False) -> tuple[olv.Schema, type]:
    """The case's class; a projection is a class of the node of the whole one."""

    def members(of: list[dict[str, Any]]) -> list[tuple[str, Any, Any]]:
        out: list[tuple[str, Any, Any]] = []
        for f in of:
            kind = TYPES.get(f["name"], "string(20)")
            if f["name"] == "id":
                out.append(("id", str, olv.key(kind)))
            else:
                out.append((f["name"], str | None if f["optional"] else str, olv.field(kind)))
        return out

    whole = [{"name": n, "optional": n in ("ssn", "phone", "region")} for n in TYPES] if projection else fields
    cls = olv.aggregate()(dataclasses.make_dataclass("Customer", members(whole)))
    schema = olv.Schema("bank", 1, cls)
    if not projection:
        return schema, cls
    return schema, olv.projection(cls)(dataclasses.make_dataclass("Customer", members(fields)))


class Catalog(OliviaDbClient):
    """A server that answers what ``open`` asks, with the case's data catalog."""

    def __init__(self, entry: dict[str, Any], says_fields: bool) -> None:
        super().__init__("http://127.0.0.1:9", api_key="k")
        self.entry = entry
        self.features = CAPABILITIES + (["catalog.fields"] if says_fields else [])

    def _request(self, method: str, path: str, *args: Any, **kwargs: Any) -> tuple[int, dict[str, Any]]:
        if path == "/v1/capabilities":
            return 200, {"features": self.features}
        if path == "/v1/data/catalog":
            types = [{"name": "Customer", "layout": "sha256:00", **self.entry}]
            return 200, {"aggregates": [{"name": "Customer", "types": types}]}
        if path.startswith("/v1/layouts/"):
            # As the server: a field the profile does not show has no name.
            shown = {*self.entry.get("fields", ()), *self.entry.get("writable", ())}
            known = self.features[-1] != "catalog.fields" or not shown
            names = [(n, t) for n, t in TYPES.items() if n != "id"]
            return 200, {"fields": [{"name": n if known or n in shown else "", "type": t} for n, t in names]}
        raise AssertionError(f"{method} {path}")


class Cases(unittest.TestCase):
    def test_the_copy_is_the_specifications(self) -> None:
        with open(FILE, "rb") as f:
            self.assertEqual(hashlib.sha256(f.read()).hexdigest(), PINNED)

    def test_every_case(self) -> None:
        with open(FILE, encoding="utf-8") as f:
            document = json.load(f)
        self.assertEqual(document["version"], 1)
        for case in document["cases"]:
            with self.subTest(case["name"]):
                self.run_case(case)

    def run_case(self, case: dict[str, Any]) -> None:
        entry = {k: v for k, v in case["catalog"].items() if k != "absent"}
        schema, cls = customer(case["class"]["fields"], case["class"].get("projection", False))
        server = case.get("server", True)
        client = Catalog(entry, server)
        wanted = case["open"]
        if wanted["result"] == "refused":
            with self.assertRaises(olv.SchemaError) as e:
                EntityDb.open(client, schema)
            for name in wanted["fields"]:
                self.assertIn(
                    f"Customer.{name}: this key's profile does not show it, or the schema does not have it",
                    str(e.exception),
                )
            for name in {f["name"] for f in case["class"]["fields"]} - set(wanted["fields"]):
                self.assertNotIn(f"Customer.{name}:", str(e.exception))
            return
        if wanted["result"] == "unchecked":
            with self.assertLogs("oliviadb", "WARNING") as logged:
                db = EntityDb.open(client, schema)
            self.assertEqual(len(logged.records), 1)
            self.assertIn("catalog.fields", logged.output[0])
        else:
            db = EntityDb.open(client, schema)
        info = db.repository(cls)._info
        for read in case.get("reads", []):
            node = read["answer"]
            got = db._build(info, db.ref(cls, node["fields"]["id"]), node, "", None)
            if read["shows"] == "not_loaded":
                with self.assertRaises(NotLoaded):
                    getattr(got, read["field"])
            else:
                self.assertEqual(getattr(got, read["field"]), None if read["shows"] == "none" else read["shows"])


class Live(unittest.TestCase):
    """The same against a server with the file's schema and profiles."""

    def open(self, principal: str) -> tuple[Server, OliviaDbClient]:
        with open(FILE, encoding="utf-8") as f:
            server = Server(json.load(f)["schema"], principal=principal)
        self.addCleanup(server.close)
        client = OliviaDbClient(server.url, api_key="k-rw")
        self.addCleanup(client.close)
        return server, client

    def test_a_hidden_optional_field_is_never_none(self) -> None:
        _, client = self.open("teller")
        whole = [{"name": n, "optional": n in ("ssn", "phone", "region")} for n in TYPES]
        schema, _cls = customer(whole)
        with self.assertRaises(olv.SchemaError) as e:
            EntityDb.open(client, schema)
        self.assertIn("Customer.ssn: this key's profile does not show it", str(e.exception))
        schema, shown = customer([w for w in whole if w["name"] != "ssn"], projection=True)
        db = EntityDb.open(client, schema)
        db.repository(shown)
        with self.assertRaises(olv.SchemaError):
            db.repository(schema.classes[0])

    def test_row_rules_are_named_and_no_key_is_made_without_idempotency_keep(self) -> None:
        _, client = self.open("regional")
        schema, cls = customer([{"name": "id", "optional": False}, {"name": "name", "optional": False}])
        db = EntityDb.open(client, schema)
        self.assertFalse(db._keyed)
        with self.assertRaises(NotFoundError) as e:
            db.repository(cls).get(db.ref(cls, "C9"))
        self.assertIn("row rules", str(e.exception))

    def test_a_profile_that_only_writes_opens_the_whole_class(self) -> None:
        _, client = self.open("loader")
        schema, cls = customer([{"name": n, "optional": n in ("ssn", "phone", "region")} for n in TYPES])
        db = EntityDb.open(client, schema)
        db.insert(cls(id="C1", name="Ann", ssn=None, phone=None, region="eu"))

    def test_the_native_catalog_is_the_http_one(self) -> None:
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            port = sock.getsockname()[1]
        with open(FILE, encoding="utf-8") as f:
            schema = json.load(f)["schema"]
        server = Server(schema, principal="teller", extra={"native_listen": f"127.0.0.1:{port}"})
        self.addCleanup(server.close)
        with OliviaDbClient(server.url, api_key="k-rw") as http:
            want = http.catalog()
        with NativeClient.connect_tcp("127.0.0.1", port, "bearer", "k-rw") as native:
            self.assertEqual(native.catalog(), want)

        async def ask() -> Any:
            async with await AsyncNativeClient.connect_tcp("127.0.0.1", port, "bearer", "k-rw") as client:
                return await client.catalog()

        self.assertEqual(asyncio.run(ask()), want)


if __name__ == "__main__":
    unittest.main()
