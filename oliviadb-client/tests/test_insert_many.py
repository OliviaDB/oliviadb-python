# SPDX-License-Identifier: Apache-2.0
"""``Db.insert_many`` of the version 2 handle (spec ``sdk-dsl.md`` 3.9): how the rows are cut, and a repeat under an
idempotency key after the connection is lost behind each transaction in turn: every row is stored once."""

from __future__ import annotations

import http.client
import os
import sys
import threading
import unittest
from collections.abc import Sequence
from dataclasses import dataclass
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, ClassVar

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
sys.path.insert(0, os.path.dirname(__file__))

from modelserver import Server
from oliviadb import IdempotencyConflictError, OliviaDbClient, v2

SCHEMA = """schema load version 1

aggregate Customer {
  key id: string(8)
  1 name: string(40)

  child Account [no: string(8)] unique {
    1 balance: int64
  }
  child Entry [seq: uint64 auto per_parent] unique {
    1 balance: int64
  }
}

profile app for service "app" {
  idempotency keep 1h
  get Customer/{id}/**
  insert Customer
  insert Customer/{id}/Account
  insert Customer/{id}/Entry
}
"""


@dataclass(frozen=True)
class CustomerKey:
    TPATH: ClassVar[str] = "Customer"
    id: str

    def to_wire(self) -> dict[str, Any]:
        return {"id": self.id}


@dataclass(frozen=True)
class AccountKey:
    TPATH: ClassVar[str] = "Customer/Account"
    NAMES: ClassVar[tuple[str, ...]] = ("no",)
    no: str

    def to_wire(self) -> dict[str, Any]:
        return {"no": self.no}


@dataclass(frozen=True)
class EntryKey:
    TPATH: ClassVar[str] = "Customer/Entry"
    NAMES: ClassVar[tuple[str, ...]] = ("seq",)
    seq: int

    def to_wire(self) -> dict[str, Any]:
        return {"seq": str(self.seq)}


@dataclass(frozen=True)
class Draft:
    balance: int

    def to_fields(self) -> dict[str, Any]:
        return {"balance": self.balance}


@dataclass(frozen=True)
class Name:
    name: str

    def to_fields(self) -> dict[str, Any]:
        return {"name": self.name}


class Cut:
    """A proxy that loses the answer of the ``at``-th transaction, which the server has done, and every
    request after it."""

    def __init__(self, url: str, at: int) -> None:
        host, port = url.removeprefix("http://").split(":")
        cut = self
        self.seen = 0
        self.dead = False

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, *args: Any) -> None:
                pass

            def do_GET(self) -> None:
                self.forward()

            def do_POST(self) -> None:
                self.forward()

            def forward(self) -> None:
                body = self.rfile.read(int(self.headers.get("Content-Length") or 0))
                if cut.dead:
                    self.close_connection = True
                    return
                up = http.client.HTTPConnection(host, int(port), timeout=30)
                up.request(self.command, self.path, body, dict(self.headers))
                answer = up.getresponse()
                data = answer.read()
                up.close()
                if self.path == "/v1/txn":
                    cut.seen += 1
                    if cut.seen == at:
                        cut.dead = True
                        self.close_connection = True
                        return
                self.send_response(answer.status)
                for k, v in answer.getheaders():
                    if k.lower() not in ("content-length", "connection", "transfer-encoding", "date", "server"):
                        self.send_header(k, v)
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.url = f"http://127.0.0.1:{self.server.server_port}"
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    def close(self) -> None:
        self.server.shutdown()
        self.server.server_close()


class Cuts(unittest.TestCase):
    def test_the_rows_are_cut_by_root_rows_and_bytes(self) -> None:
        def ops(paths: Sequence[str], size: int = 1) -> list[dict[str, Any]]:
            return [{"op": "insert", "path": p, "fields": {"v": "x" * size}} for p in paths]

        self.assertEqual(v2._cut_keyed(ops(["C/1/A/1", "C/1/A/2", "C/1/A/3", "C/2/A/1"]), 2), [(0, 2), (2, 3), (3, 4)])
        # A root the server names is a record of its own.
        self.assertEqual(v2._cut_keyed(ops(["C/+", "C/+"]), 10), [(0, 1), (1, 2)])
        big = v2.LOAD_BYTES // 2
        self.assertEqual(v2._cut_keyed(ops(["C/1/A/1", "C/1/A/2", "C/1/A/3"], big), 10), [(0, 1), (1, 2), (2, 3)])
        self.assertEqual(v2._cut_keyed(ops(["C/1/A/1"], 2 * v2.LOAD_BYTES), 10), [(0, 1)])


class Live(unittest.TestCase):
    server: Server

    @classmethod
    def setUpClass(cls) -> None:
        cls.server = Server(SCHEMA)
        cls.addClassCleanup(cls.server.close)

    def db(self, url: str | None = None) -> v2.Db:
        # No waiting for a server that is gone: the cut below is for good.
        client = OliviaDbClient(url or self.server.url, api_key="k-rw", retries=0, retry_for=0)
        self.addCleanup(client.close)
        return v2.Db(client)

    def stored(self, root: str, child: str) -> int:
        client = OliviaDbClient(self.server.url, api_key="k-rw")
        self.addCleanup(client.close)
        node = client._request("GET", f"/v1/aggregates/Customer/{root}?fetch={child}")[1]
        return len(node.get("children", {}).get(child, []))

    def roots(self, *ids: str) -> None:
        for i in ids:
            self.db().insert(Name("n"), CustomerKey(i))

    def test_a_repeat_stores_every_row_once(self) -> None:
        for child, auto in (("Account", False), ("Entry", True)):
            for at in range(1, 7):
                with self.subTest(child=child, lost=at):
                    ids = [f"{child[0]}{at}-{r}" for r in range(3)]
                    self.roots(*ids)

                    def load(
                        db: v2.Db, ids: list[str] = ids, auto: bool = auto, key: str = f"{child}{at}"
                    ) -> list[Any]:
                        if auto:
                            return [
                                db.insert_many_auto(
                                    [Draft(n) for n in range(5)],
                                    EntryKey,
                                    CustomerKey(i),
                                    chunk=3,
                                    idempotency_key=f"{key}-{i}",
                                )
                                for i in ids
                            ]
                        rows = [(Draft(n), CustomerKey(i), AccountKey(f"a{n}")) for i in ids for n in range(5)]
                        return [db.insert_many(rows, chunk=3, idempotency_key=key)]

                    proxy = Cut(self.server.url, at)
                    self.addCleanup(proxy.close)
                    first = load(self.db(proxy.url))
                    states = [p.state for r in first for p in r.transactions]
                    self.assertIn("unknown", states)
                    again = load(self.db())
                    self.assertTrue(all(r.all_inserted for r in again), again)
                    states = [p.state for r in again for p in r.transactions]
                    self.assertEqual(states[:at], ["replayed"] * at)
                    self.assertNotIn("refused", states)
                    for i in ids:
                        self.assertEqual(self.stored(i, child), 5)

    def test_other_rows_under_the_key_are_a_conflict(self) -> None:
        self.roots("O1")
        rows = [(Draft(n), CustomerKey("O1"), AccountKey(f"a{n}")) for n in range(4)]
        self.assertTrue(self.db().insert_many(rows, chunk=2, idempotency_key="other").all_inserted)
        more = [(Draft(n + 1), *keys) for n, (_, *keys) in enumerate(rows)]
        for changed, chunk in ((more, 2), (rows, 3)):
            answer = self.db().insert_many(changed, chunk=chunk, idempotency_key="other")
            self.assertEqual(answer.transactions[0].state, "refused")
            self.assertIsInstance(answer.transactions[0].error, IdempotencyConflictError)
            self.assertEqual(answer.inserted, 0)
        self.assertEqual(self.stored("O1", "Account"), 4)

    def test_without_a_key_the_rows_are_split_as_the_server_asks(self) -> None:
        self.roots("S1", "S2")
        rows = [(Draft(1), CustomerKey(i), AccountKey("a")) for i in ("S1", "S2")]
        answer = self.db().insert_many(rows)
        self.assertTrue(answer.all_inserted, answer)
        self.assertEqual(
            [(p.first, p.last, p.state) for p in answer.transactions], [(0, 0, "committed"), (1, 1, "committed")]
        )

    def test_a_key_too_long_is_refused_before_anything_is_sent(self) -> None:
        with self.assertRaises(ValueError):
            self.db().insert_many([(Draft(1), CustomerKey("L1"), AccountKey("a"))], idempotency_key="k" * 254)


class Bound(unittest.TestCase):
    def test_a_transaction_the_server_finds_too_large_stops_a_keyed_load_and_says_how_to_go_on(self) -> None:
        # ``txn_limits.max_bytes`` of the server: 413 ``txn-too-large`` above it, nothing applied.
        server = Server(SCHEMA, extra={"txn_limits": {"max_bytes": 4000}})
        self.addCleanup(server.close)
        client = OliviaDbClient(server.url, api_key="k-rw")
        self.addCleanup(client.close)
        db = v2.Db(client)
        db.insert(Name("n"), CustomerKey("B1"))
        rows = [(Draft(n), CustomerKey("B1"), AccountKey(f"a{n}")) for n in range(400)]
        answer = db.insert_many(rows, chunk=1000, idempotency_key="big")
        self.assertEqual((answer.inserted, [p.state for p in answer.transactions]), (0, ["refused"]))
        self.assertIn("0 rows are committed", answer.advice or "")
        self.assertIn("a chunk under 400", answer.advice or "")
        # Without a key the same rows are sent in halves and all arrive.
        self.assertTrue(db.insert_many(rows, chunk=1000).all_inserted)


if __name__ == "__main__":
    unittest.main()
