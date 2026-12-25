# SPDX-License-Identifier: Apache-2.0
"""OliviaDB/oliviadb#969: a read sent as ``POST`` whose answer is lost wrote nothing, so it is sent
again like a ``GET`` (to another node, or ``UnavailableError`` with ``retryable=True`` when there is
none), never reported as ``OutcomeUnknownError``. Which ``POST`` routes read is checked against the
API description of the server under test, so a new route has to be named as a read or a write."""

import asyncio
import contextlib
import json
import os
import re
import socket
import struct
import sys
import threading
import unittest
from collections.abc import Callable
from typing import Any

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
from oliviadb import OliviaDbClient, OutcomeUnknownError, UnavailableError, _is_read, v2

#: The ``POST`` routes of the API description that change something.
WRITES = {
    "/mcp",
    "/v1/feedback/",
    "/v1/memories/",
    "/v3/memories/add/",
    "/v1/admin/aggregates/erase",
    "/v1/admin/aggregates:erase",
    "/v1/admin/bulk/load",
    "/v1/admin/confirmations/{nonce}",
    "/v1/admin/memory/aliases",
    "/v1/admin/memory/aliases/remove",
    "/v1/admin/memory/index/purge",
    "/v1/admin/reorg",
    "/v1/admin/subjects/erase",
    "/v1/admin/subjects:erase",
    "/v1/aggregates/{path}",
    "/v1/memory/attributes",
    "/v1/memory/consolidate",
    "/v1/memory/episodes/retract",
    "/v1/memory/facts",
    "/v1/memory/facts/retract",
    "/v1/memory/feedback",
    "/v1/memory/remember",
    "/v1/proposals",
    "/v1/proposals/{id}/approve",
    "/v1/proposals/{id}/reject",
    "/v1/proposals/{id}/withdraw",
    "/v1/state/append",
    "/v1/state/delete",
    "/v1/state/put",
    "/v1/state/update",
    "/v1/swarm/claim",
    "/v1/swarm/heartbeat",
    "/v1/swarm/release",
    "/v1/txn",
    "/v1/watches",
}

READS = [
    "/v1/admin/subjects/export",
    "/v1/aggregates:batch-get",
    "/v1/aggregates:batchGet",
    "/v1/data/recall",
    "/v1/memory/episodes/list",
    "/v1/memory/expand",
    "/v1/memory/export",
    "/v1/memory/facts/list",
    "/v1/memory/query",
    "/v1/memory/read",
    "/v1/memory/recall",
    "/v1/memory/search",
    "/v1/search/Customer",
    "/v1/state/get",
    "/v1/state/get_many",
    "/v1/state/list",
    "/v1/state/namespaces",
    "/v1/state/search",
    "/v1/vector-search/doc_vec",
]


class CustomerKey:
    """A key as generated version 2 code has it."""

    TPATH = "Customer"

    def to_wire(self) -> dict[str, Any]:
        return {"id": "1"}


class Node:
    """A plain HTTP server that reads each request, and either answers ``{"ok": true}`` or resets the
    connection without an answer."""

    def __init__(self, answers: bool) -> None:
        self.answers = answers
        self.paths: list[str] = []
        self.lst = socket.socket()
        self.lst.bind(("127.0.0.1", 0))
        self.lst.listen(64)
        self.url = f"http://127.0.0.1:{self.lst.getsockname()[1]}"
        threading.Thread(target=self._serve, daemon=True).start()

    def close(self) -> None:
        self.lst.close()

    def _serve(self) -> None:
        while True:
            try:
                s, _ = self.lst.accept()
            except OSError:
                return
            threading.Thread(target=self._one, args=(s,), daemon=True).start()

    def _one(self, s: socket.socket) -> None:
        s.settimeout(5)
        data = b""
        try:
            while b"\r\n\r\n" not in data:
                more = s.recv(65536)
                if not more:
                    return
                data += more
            head, _, rest = data.partition(b"\r\n\r\n")
            n = re.search(rb"(?i)content-length: (\d+)", head)
            while n and len(rest) < int(n[1]):
                rest += s.recv(65536)
            path = head.split(b" ")[1].decode()
            # A write asks for the capabilities first (transaction handles): answered, not counted.
            caps = path == "/v1/capabilities"
            if not caps:
                self.paths.append(path)
            if self.answers or caps:
                body = json.dumps({"ok": True, "items": [], "namespaces": [], "features": ["txn.id"]}).encode()
                head = b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\n"
                s.sendall(head + b"Content-Length: %d\r\n\r\n%s" % (len(body), body))
            else:
                s.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
        finally:
            s.close()


class LostRead(unittest.TestCase):
    def node(self, answers: bool) -> Node:
        n = Node(answers)
        self.addCleanup(n.close)
        return n

    def client(self, *nodes: Node) -> OliviaDbClient:
        c = OliviaDbClient([n.url for n in nodes], api_key="k", retry_for=0)
        self.addCleanup(c.close)
        return c

    def lost(self, call: Callable[[OliviaDbClient], Any]) -> None:
        down = self.node(False)
        with self.assertRaises(UnavailableError) as e:
            call(self.client(down))
        self.assertTrue(e.exception.retryable)
        self.assertNotIsInstance(e.exception, OutcomeUnknownError)
        # With another node the read is answered there.
        down, up = self.node(False), self.node(True)
        call(self.client(down, up))
        self.assertEqual(down.paths, up.paths)
        self.assertEqual(len(up.paths), 1)

    def test_every_read_route_through_request(self) -> None:
        for path in READS:
            with self.subTest(path=path):
                self.lost(lambda c, p=path: c.request("POST", p, {}))  # type: ignore[misc]
        with self.subTest("with a query"):
            self.lost(lambda c: c.request("POST", "/v1/memory/search?x=1", {}))

    def test_the_read_methods(self) -> None:
        calls: dict[str, Callable[[OliviaDbClient], Any]] = {
            "recall": lambda c: c.recall("q", budget=50),
            "expand": lambda c: c.expand("1", "r"),
            "data_recall": lambda c: c.data_recall("q"),
            "state_get": lambda c: c.state_get(["ns"], "k"),
            "state_get_many": lambda c: c.state_get_many(["ns"], ["k"]),
            "state_list": lambda c: c.state_list(["ns"]),
            "state_namespaces": lambda c: c.state_namespaces([]),
            "state_search": lambda c: c.state_search(["ns"], query="x"),
            "from a worker thread": lambda c: asyncio.run(asyncio.to_thread(c.state_get, ["ns"], "k")),
        }
        for name, call in calls.items():
            with self.subTest(name=name):
                down, up = self.node(False), self.node(True)
                # The stand-in answer has no members of the real one.
                with contextlib.suppress(KeyError, TypeError, ValueError):
                    call(self.client(down, up))
                self.assertEqual(len(up.paths), 1, down.paths)

    def test_the_reads_of_api_2(self) -> None:
        read = v2.Find("Customer", ("id",), ("1",), lambda n: n)
        calls: dict[str, Callable[[v2.Db], Any]] = {
            "get": lambda db: db.get(None, CustomerKey()),
            "get_versioned": lambda db: db.get_versioned(None, CustomerKey()),
            "get_many": lambda db: db.get_many(None, [CustomerKey()]),
            "lookup": lambda db: db.lookup(None, "by_id", "1"),
            "find": lambda db: db.find(read),
            "outcome": lambda db: db.outcome("h"),
        }
        for name, call in calls.items():
            with self.subTest(name=name):
                down, up = self.node(False), self.node(True)
                # The stand-in answer has no members of the real one.
                with contextlib.suppress(Exception):
                    call(v2.Db(self.client(down, up)))
                self.assertEqual((len(down.paths), len(up.paths)), (1, 1), down.paths)

    def test_a_write_is_not_sent_again(self) -> None:
        for template in sorted(WRITES):
            path = re.sub(r"\{\w+\}", "x", template)
            with self.subTest(path=path):
                down, up = self.node(False), self.node(True)
                with self.assertRaises(OutcomeUnknownError):
                    self.client(down, up).request("POST", path, {})
                self.assertEqual((len(down.paths), up.paths), (1, []))


@unittest.skipUnless(os.environ.get("OLIVIADB_SERVER_URL"), "no server (tools/test-server.sh)")
class AgainstTheApiDescription(unittest.TestCase):
    def test_every_post_route_is_a_read_or_a_write(self) -> None:
        c = OliviaDbClient(
            os.environ["OLIVIADB_SERVER_URL"],
            api_key=os.environ["OLIVIADB_API_KEY"],
            ca_file=os.environ.get("OLIVIADB_CA_FILE") or None,
        )
        self.addCleanup(c.close)
        paths = c.request("GET", "/v1/openapi.json")["paths"]
        for template, item in paths.items():
            if "post" not in item:
                continue
            with self.subTest(path=template):
                read = _is_read("POST", re.sub(r"\{\w+\}", "x", template))
                self.assertNotEqual(
                    read,
                    template in WRITES,
                    "name the route in the client's reads or in this test's writes, never both",
                )


if __name__ == "__main__":
    unittest.main()
