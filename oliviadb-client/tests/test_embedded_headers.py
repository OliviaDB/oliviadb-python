# SPDX-License-Identifier: Apache-2.0
"""What a client says in a request header reaches the embedded engine or the request is refused: an
idempotency key and a transaction handle of a one-node write answer in process as they answer over
HTTP. Without the server binary or the embedded library the tests of each skip."""

from __future__ import annotations

import os
import sys
import tempfile
import unittest
import uuid
from typing import Any

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
sys.path.insert(0, os.path.dirname(__file__))

from modelserver import Server
from oliviadb import InvalidRequestError, NotSupportedError, OliviaDbClient, OliviaDbError, new_txn_id
from oliviadb.embedded import Embedded

SCHEMA = """schema keys version 1
aggregate Account {
  key id: string(36)
  1 balance: int64
  2 note: string(8) optional
  child Posting [seq: int64 auto per_parent] unique {
    1 amount: int64
  }
}
profile app for service "app" {
  consistency strong
  txn scope aggregate
  idempotency keep 1d
  get Account/{id}/**
  insert Account
  update Account/{id} fields(balance)
  insert Account/{id}/Posting
  delete Account/{id}/Posting/{seq}
}
"""


def answer(client: OliviaDbClient, method: str, path: str, body: Any = None, key: str | None = None) -> Any:
    """What a caller sees of one request, without the version."""
    headers = None if key is None else {"Idempotency-Key": key}
    try:
        status, doc = client._request(method, path, body, headers, resend=None if key is None else True)
    except OliviaDbError as e:
        return ("refused", type(e).__name__, e.status, e.problem.get("type", "").rsplit("/", 1)[-1])
    return (status, {k: v for k, v in doc.items() if k != "version"})


def story(client: OliviaDbClient, id: str) -> list[Any]:
    """Every method of a one-node write under a key, sent twice, and the refusals under a key."""
    root = f"/v1/aggregates/Account/{id}"
    out = []
    steps: list[tuple[str, str, Any, str | None]] = [
        ("POST", root, {"fields": {"balance": 0}}, f"{id}-open"),
        ("POST", f"{root}/Posting/+", {"fields": {"amount": 5}, "returning": True}, f"{id} é/&=?"),
        ("PATCH", root, {"add": {"balance": 10}}, f"{id}-add"),
        ("DELETE", f"{root}/Posting/1", None, f"{id}-delete"),
    ]
    for method, path, body, key in steps:
        k = key if key is None or key.isascii() else f"{id} /&=?"
        out += [answer(client, method, path, body, k), answer(client, method, path, body, k)]
    out.append(answer(client, "PATCH", root, {"add": {"balance": 11}}, f"{id}-add"))  # another body
    out.append(answer(client, "PATCH", root, {"fields": {"note": "x"}}, f"{id}-note"))  # not granted
    out.append(answer(client, "DELETE", root, None, f"{id}-root"))  # not granted
    out.append(answer(client, "PATCH", root, {"add": {"balance": 1}, "where": {"balance": 99}}, f"{id}-cond"))
    out.append(answer(client, "GET", root))
    out.append(answer(client, "GET", f"{root}/Posting"))
    return out


def handled(client: OliviaDbClient, id: str) -> Any:
    """A one-node write under the caller's transaction handle, and what became of it."""
    root = f"/v1/aggregates/Account/{id}"
    handle = new_txn_id(f"Account/{id}")
    client._request("POST", root, {"fields": {"balance": 1}}, {"OliviaDB-Txn-Id": handle})
    return client.outcome(handle)["state"]


@unittest.skipUnless(os.environ.get("OLIVIADB_EMBEDDED_LIB"), "OLIVIADB_EMBEDDED_LIB not set")
class EmbeddedHeaders(unittest.TestCase):
    def test_a_repeat_under_a_key_writes_once(self) -> None:
        with Embedded(SCHEMA) as store:
            client = store.client("t", "app")
            seen = story(client, uuid.uuid4().hex)
            self.assertEqual([s[1].get("replayed") for s in seen[:8]], [False, True] * 4)
            self.assertEqual(seen[8][3], "idempotency-conflict")
            self.assertEqual(seen[-2][1]["fields"]["balance"], 10)
            self.assertEqual(seen[-1][1]["nodes"], [])

    def test_a_key_survives_a_reopen_of_the_directory(self) -> None:
        with tempfile.TemporaryDirectory() as d:
            path, body = "/v1/aggregates/Account/kept", {"add": {"balance": 10}}
            with Embedded.open_at(d, SCHEMA) as store:
                client = store.client("t", "app")
                answer(client, "POST", path, {"fields": {"balance": 0}})
                first = answer(client, "PATCH", path, body, "kept-1")
            with Embedded.open_at(d, SCHEMA) as store:
                client = store.client("t", "app")
                again = answer(client, "PATCH", path, body, "kept-1")
                self.assertEqual((first[1]["replayed"], again[1]["replayed"]), (False, True))
                self.assertEqual(answer(client, "GET", path)[1]["fields"]["balance"], 10)

    def test_the_callers_handle_is_refused_as_the_engine_keeps_no_receipts(self) -> None:
        with Embedded(SCHEMA) as store:
            client = store.client("t", "app")
            with self.assertRaisesRegex(InvalidRequestError, "keeps no receipts"):
                client._request(
                    "POST",
                    "/v1/aggregates/Account/h1",
                    {"fields": {"balance": 1}},
                    {"OliviaDB-Txn-Id": new_txn_id("Account/h1")},
                )
            self.assertEqual(answer(client, "GET", "/v1/aggregates/Account/h1")[2], 404)

    def test_a_key_is_in_no_message_event_or_log(self) -> None:
        key, events = "secret-" + uuid.uuid4().hex, []
        with Embedded(SCHEMA) as store, self.assertLogs("oliviadb", "DEBUG") as logs:
            client = store.client("t", "app")
            client.on_request = events.append
            path = "/v1/aggregates/Account/q"
            answer(client, "POST", path, {"fields": {"balance": 0}}, key)
            for body in ({"add": {"balance": 1}}, {"fields": {"note": "x"}}, {"nonsense": 1}):
                try:
                    client._request("PATCH", path, body, {"Idempotency-Key": key})
                except OliviaDbError as e:
                    self.assertNotIn(key, f"{e} {e!r} {e.problem}")
        self.assertEqual(len(events), 4)
        self.assertNotIn(key, f"{events} {logs.output}")

    @unittest.skipUnless(os.environ.get("OLIVIADB_SERVER_BIN"), "OLIVIADB_SERVER_BIN not set")
    def test_the_stored_key_is_the_one_a_server_stores(self) -> None:
        """Written through a server, repeated in process on the same directory: the same key."""
        keys = [uuid.uuid4().hex + " a/b?c&d=e#f%20g+h\"i'j;k", "k" * 255, "  padded \t", "%2F"]
        body = {"add": {"balance": 1}}
        with tempfile.TemporaryDirectory() as d:
            server = Server(SCHEMA, extra={"dir": d})
            try:
                http = OliviaDbClient(server.url, api_key="k-rw")
                answer(http, "POST", "/v1/aggregates/Account/s", {"fields": {"balance": 0}})
                first = [answer(http, "PATCH", "/v1/aggregates/Account/s", body, k) for k in keys]
                self.assertEqual([a[1]["replayed"] for a in first], [False] * len(keys))
                # a key the server takes in a body only: not ASCII
                answer(
                    http,
                    "POST",
                    "/v1/txn",
                    {"ops": [{"op": "update", "path": "Account/s", **body}], "idempotency_key": "é ключ"},
                )
            finally:
                server.close()
            with Embedded.open_at(d, SCHEMA) as store:
                client = store.client("t", "app")
                again = [answer(client, "PATCH", "/v1/aggregates/Account/s", body, k) for k in [*keys, "é ключ"]]
                self.assertEqual([a[1]["replayed"] for a in again], [True] * (len(keys) + 1))
                too_long = answer(client, "PATCH", "/v1/aggregates/Account/s", body, "k" * 256)
                self.assertEqual(too_long[2], 422)
                self.assertEqual(
                    answer(client, "GET", "/v1/aggregates/Account/s")[1]["fields"]["balance"], len(keys) + 1
                )

    def test_a_header_the_engine_cannot_take_is_refused(self) -> None:
        with Embedded(SCHEMA) as store:
            client = store.client("t", "app")
            for header in ("If-Match", "If-None-Match", "OliviaDB-On-Behalf-Of"):
                with self.assertRaisesRegex(NotSupportedError, header):
                    client._request("GET", "/v1/aggregates/Account/a", None, {header: "x"})

    @unittest.skipUnless(os.environ.get("OLIVIADB_SERVER_BIN"), "OLIVIADB_SERVER_BIN not set")
    def test_every_answer_is_the_one_over_http(self) -> None:
        server = Server(SCHEMA)
        self.addCleanup(server.close)
        id = uuid.uuid4().hex
        http = story(OliviaDbClient(server.url, api_key="k-rw"), id)
        with Embedded(SCHEMA) as store:
            self.assertEqual(story(store.client("t", "app"), id), http)


if __name__ == "__main__":
    unittest.main()
