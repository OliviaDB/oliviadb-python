# SPDX-License-Identifier: Apache-2.0
"""Transaction handles (spec ``native-protocol.md`` 4.15) against a server written here: what is sent with
and without the capability ``txn.id``, a fresh handle per write, the same on a resend, the handle of an
unknown outcome and the lookup. The vector is worked out from the format by hand."""

from __future__ import annotations

import base64
import json
import threading
import time
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

from oliviadb import (
    NotSupportedError,
    OliviaDbClient,
    OutcomeUnknownError,
    UnavailableError,
    new_txn_id,
    txn_route,
)


class Fake:
    def __init__(self, features: list[str], lose_writes: bool = False, caps_status: int = 200) -> None:
        self.seen: list[tuple[str, str, dict[str, str], Any]] = []
        self.asked = 0
        fake = self

        class H(BaseHTTPRequestHandler):
            def log_message(self, *a: Any) -> None:
                pass

            def _serve(self) -> None:
                n = int(self.headers.get("content-length") or 0)
                body = json.loads(self.rfile.read(n) or b"null")
                if self.path == "/v1/capabilities":
                    fake.asked += 1
                    if caps_status == 0:
                        time.sleep(5)  # never answers in time
                    return self._answer({"features": features, "limits": {}}, caps_status or 200)
                fake.seen.append((self.command, self.path, {k.lower(): v for k, v in self.headers.items()}, body))
                if lose_writes and not (body or {}).get("lookup"):
                    self.close_connection = True
                    return None
                if (body or {}).get("lookup"):
                    return self._answer({"txn_id": body["txn_id"], "state": "never"})
                return self._answer({"version": "1", "results": []})

            def _answer(self, v: Any, status: int = 200) -> None:
                raw = json.dumps(v).encode()
                self.send_response(status)
                self.send_header("content-type", "application/json")
                self.send_header("content-length", str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)

            do_GET = do_POST = do_PATCH = do_DELETE = _serve

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), H)
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        self.url = f"http://127.0.0.1:{self.server.server_address[1]}"
        self.client = OliviaDbClient(self.url, api_key="k", retry_for=0)

    def close(self) -> None:
        self.client.close()
        self.server.shutdown()
        self.server.server_close()


def route_of(handle: str) -> bytes:
    raw = base64.urlsafe_b64decode(handle + "=" * (-len(handle) % 4))
    assert raw[0] == 1 and len(raw) >= 17 and "=" not in handle
    return raw[17:]


OPS = {"ops": [{"op": "insert", "path": "Shop/c1/Line/+"}]}


class TxnId(unittest.TestCase):
    def test_format_and_route(self) -> None:
        h = new_txn_id("Shop/c1/Line/1")
        self.assertEqual(route_of(h), b"/Shop/c1")
        self.assertEqual(route_of(new_txn_id()), b"")
        self.assertEqual(len(new_txn_id()), 23)
        self.assertNotEqual(new_txn_id("Shop/c1"), new_txn_id("Shop/c1"))
        # The first two segments of the first operation that has both literal.
        for paths, route in (
            (["Shop/+", "Shop/$a/Line/1", "Shop/c2"], "/Shop/c2"),
            (["Shop"], ""),
            (["Shop/*"], ""),
            (["/Shop/a%2Fb/Line"], "/Shop/a%2Fb"),
            (["Shop/" + "x" * 2043], ""),
        ):
            self.assertEqual(txn_route(paths), route)

    def test_without_the_capability_nothing_is_sent(self) -> None:
        f = Fake(["txn.conditions"])
        self.addCleanup(f.close)
        f.client.request("POST", "/v1/txn", dict(OPS))
        f.client.request("PATCH", "/v1/aggregates/Shop/c1", {"fields": {}})
        for _, _, headers, body in f.seen:
            self.assertNotIn("oliviadb-txn-id", headers)
            self.assertNotIn("txn_id", body)
        self.assertEqual(f.asked, 1)
        for call in (
            lambda: f.client.outcome(new_txn_id()),
            lambda: f.client.request("POST", "/v1/txn", {**OPS, "txn_id": new_txn_id()}),
        ):
            with self.assertRaises(NotSupportedError):
                call()
        self.assertEqual(len(f.seen), 2)

    def test_a_fresh_handle_per_write_in_its_place(self) -> None:
        f = Fake(["txn.id"])
        self.addCleanup(f.close)
        for _ in range(2):
            f.client.request("POST", "/v1/txn", dict(OPS))
        f.client.request("DELETE", "/v1/aggregates/Shop/c1/Line/1", {})
        f.client.request("POST", "/v1/txn", {**OPS, "idempotency_key": "k1"})
        a, b = f.seen[0][3]["txn_id"], f.seen[1][3]["txn_id"]
        self.assertNotEqual(a, b)
        self.assertEqual(route_of(a), b"/Shop/c1", "the root of an insert below it is literal")
        self.assertEqual(route_of(f.seen[2][2]["oliviadb-txn-id"]), b"/Shop/c1")
        self.assertNotIn("txn_id", f.seen[3][3])
        self.assertNotIn("oliviadb-txn-id", f.seen[3][2])
        for _, path, _, _ in f.seen:
            self.assertNotIn(a, path)
        self.assertEqual(f.client.outcome(a)["state"], "never")
        self.assertEqual(f.seen[-1][3], {"lookup": True, "txn_id": a})

    def test_a_lost_answer_carries_the_handle(self) -> None:
        f = Fake(["txn.id"], lose_writes=True)
        self.addCleanup(f.close)
        with self.assertRaises(OutcomeUnknownError) as e:
            f.client.request("POST", "/v1/txn", dict(OPS))
        self.assertEqual(e.exception.txn_id, f.seen[0][3]["txn_id"])
        # The next write takes another handle.
        with self.assertRaises(OutcomeUnknownError) as e:
            f.client.request("PATCH", "/v1/aggregates/Shop/c1", {"fields": {}})
        self.assertEqual(e.exception.txn_id, f.seen[-1][2]["oliviadb-txn-id"])
        self.assertNotEqual(f.seen[0][3]["txn_id"], e.exception.txn_id)

    def test_the_capabilities_never_fail_or_hold_a_write(self) -> None:
        for status in (401, 403, 404, 500, 503, 0):
            with self.subTest(status=status):
                f = Fake(["txn.id"], caps_status=status)
                self.addCleanup(f.close)
                t0 = time.monotonic()
                f.client.request("POST", "/v1/txn", dict(OPS))
                f.client.request("PATCH", "/v1/aggregates/Shop/c1", {"fields": {}})
                self.assertLess(time.monotonic() - t0, 4)
                self.assertEqual(f.asked, 1)
                self.assertNotIn("txn_id", f.seen[0][3])
                self.assertNotIn("oliviadb-txn-id", f.seen[1][2])
                # A handle the caller stored is never dropped: the write is refused, not sent.
                with self.assertRaises((NotSupportedError, UnavailableError)):
                    f.client.request("POST", "/v1/txn", {**OPS, "txn_id": new_txn_id()})
                self.assertEqual(len(f.seen), 2)

    def test_first_writes_at_once_ask_once(self) -> None:
        f = Fake(["txn.id"])
        self.addCleanup(f.close)
        threads = [threading.Thread(target=f.client.request, args=("POST", "/v1/txn", dict(OPS))) for _ in range(5)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        self.assertEqual(f.asked, 1)
        self.assertEqual(len({body["txn_id"] for _, _, _, body in f.seen}), 5)

    def test_a_node_without_the_capability_never_gets_the_member(self) -> None:
        # A pair in a rolling upgrade: one node knows the capability, the other does not.
        new, old = Fake(["txn.id"]), Fake(["txn.conditions"])
        self.addCleanup(new.close)
        self.addCleanup(old.close)
        client = OliviaDbClient([new.url, old.url], api_key="k", retry_for=0)
        self.addCleanup(client.close)
        client.request("POST", "/v1/txn", dict(OPS))
        client.cur = 1
        client.request("POST", "/v1/txn", dict(OPS))
        client.request("DELETE", "/v1/aggregates/Shop/c1", {})
        self.assertIn("txn_id", new.seen[0][3])
        self.assertNotIn("txn_id", old.seen[0][3])
        self.assertNotIn("oliviadb-txn-id", old.seen[1][2])
        self.assertEqual((new.asked, old.asked), (1, 1))


if __name__ == "__main__":
    unittest.main()
