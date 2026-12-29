# SPDX-License-Identifier: Apache-2.0
"""`conformance/model-operations.json` of the specification (spec sdk-model.md 12), run on the model
classes against a server: each case's steps are done with the model, and the requests it sends are
compared with the case's. The copy's hash is pinned: change the file and the hash together."""

# ruff: noqa: RUF009 (the marks are dataclass fields)

from __future__ import annotations

import dataclasses
import hashlib
import json
import os
import sys
import unittest
from dataclasses import dataclass
from decimal import Decimal
from typing import Any

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
sys.path.insert(0, os.path.dirname(__file__))

from modelserver import Server
from oliviadb import OliviaDbClient, OliviaDbError, OutcomeUnknownError
from oliviadb import schema as olv
from oliviadb.model import Children, ConcurrentUpdate, EntityDb, Refusal, Version

FILE = os.path.join(os.path.dirname(__file__), "conformance", "model-operations.json")
PINNED = "8de0a60f9bffbfe316e046cf9fcbf662050b0bff72d4887b571a648eca8d2b5d"


class DuplicateCustomer(Exception):
    def __init__(self, refusal: Refusal) -> None:
        super().__init__(refusal.kind)
        self.refusal = refusal


@olv.aggregate(already_exists=DuplicateCustomer)
@dataclass
class Customer:
    id: str = olv.key("string(32)")
    name: str = olv.field("string(80)")
    email: str = olv.field("string(120)")
    balance: Decimal = olv.field("decimal(12,2)")
    orders: Children[Order] = olv.children()
    version: Version = olv.version()


@olv.child(Customer, unique=True)
@dataclass
class Order:
    number: str = olv.key("string(36)")
    item: str = olv.field("string(80)")
    total: Decimal = olv.field("decimal(12,2)")


SHOP = olv.Schema("shop", 1, Customer, Order)
CLASSES: dict[str, type] = {"Customer": Customer, "Order": Order}


def differs(want: Any, got: Any, versions: dict[str, Any], at: str) -> str | None:
    """As the specification's runner compares an answer."""
    if isinstance(want, str) and want[:1] == "V" and want[1:].isdigit():
        return None if versions.setdefault(want, got) == got else f"{at}: {got!r}, not {want}"
    if isinstance(want, dict) and isinstance(got, dict):
        for k, v in want.items():
            if k not in got:
                return f"{at}.{k}: absent"
            d = differs(v, got[k], versions, f"{at}.{k}")
            if d:
                return d
        return None
    if isinstance(want, list) and isinstance(got, list) and len(want) == len(got):
        return next(
            (d for i, (w, g) in enumerate(zip(want, got, strict=True)) if (d := differs(w, g, versions, f"{at}[{i}]"))),
            None,
        )
    return None if want == got else f"{at}: {got!r}, not {want!r}"


def bind(v: Any, versions: dict[str, Any]) -> Any:
    if isinstance(v, dict):
        return {k: bind(x, versions) for k, x in v.items()}
    if isinstance(v, list):
        return [bind(x, versions) for x in v]
    return versions.get(v, v) if isinstance(v, str) else v


class Recording(OliviaDbClient):
    """Holds what the model sends against the case's requests, sending other writers' first."""

    case: Run | None = None

    def _request(self, method: str, path: str, body: Any = None, *a: Any, **kw: Any) -> Any:
        run = self.case
        if run is None:
            return super()._request(method, path, body, *a, **kw)
        run.others()
        want = run.requests[run.at]
        run.at += 1
        headers = a[0] if a else kw.get("headers")
        sent = None if body is None else dict(body)
        header = (headers or {}).get("Idempotency-Key")
        key = (sent or {}).pop("idempotency_key", None) or header
        expected = bind(want.get("body"), run.versions)
        # The case of a single insert leaves out `returning`, which the SDK asks for (3.1).
        if sent is not None and expected is not None and "returning" not in expected:
            sent.pop("returning", None)
        run.test.assertEqual((method, path, sent), (want["method"], want["path"], expected))
        if "key" in want:
            assert key is not None, "a key is sent"
            run.test.assertEqual(run.keys.setdefault(want["key"], key), key, "the same key")
        if "header_key" in want:
            assert header is not None, "the key is sent as the header"
            run.test.assertEqual(run.keys.setdefault(want["header_key"], header), header, "the same key")
        client = run.reader if want.get("key_scopes") == "read" else None
        try:
            if client is not None:
                status, got = client._request(method, path, body, *a, **kw)
            else:
                status, got = super()._request(method, path, body, *a, **kw)
        except OliviaDbError as e:
            run.answered(want, e.status, e.problem)
            raise
        run.answered(want, status, got)
        if run.drop:
            run.drop = False
            raise OutcomeUnknownError(0, {"type": "outcome-unknown", "detail": "the answer was dropped"})
        return status, got


class Run:
    def __init__(self, test: unittest.TestCase, case: dict[str, Any], writer: OliviaDbClient, reader: OliviaDbClient):
        self.test, self.requests = test, case["requests"]
        self.writer, self.reader = writer, reader
        self.at, self.drop = 0, False
        self.versions: dict[str, Any] = {}
        self.keys: dict[str, str] = {}

    def answered(self, want: dict[str, Any], status: int, got: Any) -> None:
        self.test.assertEqual(status, want["answer"]["status"], got)
        self.test.assertIsNone(differs(want["answer"]["body"], got, self.versions, "answer"))

    def others(self) -> None:
        while self.at < len(self.requests) and self.requests[self.at].get("other"):
            want = self.requests[self.at]
            self.at += 1
            client = self.reader if want.get("key_scopes") == "read" else self.writer
            body = bind(want.get("body"), self.versions)
            headers = {"Idempotency-Key": self.keys[want["header_key"]]} if "header_key" in want else None
            try:
                status, got = client._request(want["method"], want["path"], body, headers)
            except OliviaDbError as e:
                status, got = e.status, e.problem
            self.answered(want, status, got)


class ModelOperations(unittest.TestCase):
    server: Server
    doc: dict[str, Any]

    @classmethod
    def setUpClass(cls) -> None:
        with open(FILE, "rb") as f:
            raw = f.read()
        assert hashlib.sha256(raw).hexdigest() == PINNED, "the copy differs from the specification's file: update both"
        cls.doc = json.loads(raw)
        cls.server = Server(cls.doc["schema"])
        cls.addClassCleanup(cls.server.close)

    def test_the_classes_declare_the_schema_of_the_cases(self) -> None:
        emitted = SHOP.olv()
        for line in ("balance: decimal(12,2)", "child Order [number: string(36)] unique {", "item: string(80)"):
            self.assertIn(line, emitted)

    def test_cases(self) -> None:
        writer = OliviaDbClient(self.server.url, api_key="k-rw")
        reader = OliviaDbClient(self.server.url, api_key="k-read")
        for case in self.doc["cases"]:
            with self.subTest(case["name"]):
                for i in ("C1", "C2", "C3"):
                    try:
                        writer._request("DELETE", f"/v1/aggregates/Customer/{i}")
                    except OliviaDbError as e:
                        self.assertEqual(e.status, 404)
                for s in self.doc["seed"]:
                    writer._request(s["method"], s["path"], s["body"])
                client = Recording(self.server.url, api_key="k-rw")
                db = EntityDb.open(client, SHOP)
                client.case = run = Run(self, case, writer, reader)
                self.steps(db, None, case["steps"], {})
                run.others()
                self.assertEqual(run.at, len(run.requests), "requests the model did not send")

    def steps(self, db: EntityDb, tx: Any, steps: list[dict[str, Any]], names: dict[str, Any]) -> None:
        for s in steps:
            if s["do"] == "txn_result":
                assert isinstance(db._client, Recording) and db._client.case is not None
                self.assertIsNotNone(db.txn_result(db._client.case.keys[s["key"]]))
                continue
            address: Any = None
            if "ref" in s:
                address = db.ref(CLASSES[s["ref"][0]], s["ref"][1])
                if "key" in s:
                    address = address.child(CLASSES[s["type"]], s["key"][0])
            elif "key" in s:
                address = db.ref(CLASSES[s["type"]], s["key"][0])
            expect: Any = {"ConcurrentUpdate": ConcurrentUpdate, "DuplicateCustomer": DuplicateCustomer}.get(
                s.get("raises", "")
            )

            step = (db, tx, s, names, address)
            if expect is None:
                self.one(*step)
            else:
                with self.assertRaises(expect):
                    self.one(*step)

    def one(self, db: EntityDb, tx: Any, s: dict[str, Any], names: dict[str, Any], address: Any) -> None:
        h: Any = tx if tx is not None else db
        do = s["do"]
        if do in ("get", "find"):
            fetch = (lambda c: [c.orders]) if "fetch" in s else None
            if tx is None:
                repo: Any = db.repository(address._info.cls)
                names[s["as"]] = repo.get(address, fetch) if do == "get" else repo.find(address)
            else:
                names[s["as"]] = tx.get(address, fetch) if do == "get" else tx.find(address)
        elif do == "set":
            setattr(names[s["on"]], s["field"], s["value"])
        elif do == "copy":
            names[s["as"]] = dataclasses.replace(names[s["from"]], **{s["field"]: s["value"]})
        elif do == "save":
            h.save(names[s["on"]])
        elif do == "save_by_field":
            h.save_by_field(names[s["on"]])
        elif do == "update":
            h.update(names[s["before"]], names[s["after"]])
        elif do == "check":
            ((field, comparison),) = s["where"].items()
            ((op, literal),) = comparison.items()
            assert op == "ge"
            h.check(address, lambda c: getattr(c, field) >= Decimal(literal))
        elif do == "increment":
            h.increment(address, lambda c: getattr(c, s["field"]), Decimal(s["by"]))
        elif do in ("insert", "insert_under"):
            cls = CLASSES[s["type"]]
            values = {k: Decimal(v) if k in ("balance", "total") else v for k, v in s["value"].items()}
            if do == "insert":
                h.insert(cls(**values))
            else:
                h.insert_under(address, cls(**values))
        elif do == "run_txn":

            def work(t: Any) -> None:
                self.steps(db, t, s["steps"], names)

            if s.get("drop_first_answer"):
                assert isinstance(db._client, Recording) and db._client.case is not None
                db._client.case.drop = True
            db.run_txn(work, **({"max_attempts": s["max_attempts"]} if "max_attempts" in s else {}))
        else:
            self.fail(f"a step the runner does not know: {do}")


if __name__ == "__main__":
    unittest.main()
