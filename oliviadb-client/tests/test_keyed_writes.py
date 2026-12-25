# SPDX-License-Identifier: Apache-2.0
"""Spec ``schema.md`` 6.4: the key of a one-node write is the header ``Idempotency-Key`` (native parameter
``idempotency-key``), and a write under a key that got no answer may be sent again. OliviaDB/oliviadb#322.
The server's answers are written from the spec."""

from __future__ import annotations

import os
import sys
import unittest
from typing import Any

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
sys.path.insert(0, os.path.dirname(__file__))

from oliviadb import OutcomeUnknownError
from oliviadb.dsl import Db, RequestRefusedError
from test_txn_reads import DEL

UNKNOWN = OutcomeUnknownError(504, {"type": "https://olivia-db.com/problems/outcome-unknown"})


class Native:
    """A native connection whose first keyed answer is lost."""

    def __init__(self) -> None:
        self.sent: list[tuple[str, str | None]] = []

    def write(self, method: str, path: str, body: Any, idempotency_key: str | None = None) -> tuple[int, Any]:
        self.sent.append((method, idempotency_key))
        if idempotency_key is not None and len(self.sent) == 1:
            raise UNKNOWN
        return 200, {"version": 9, "replayed": True}


class KeyedWritesTest(unittest.TestCase):
    def test_a_keyed_write_is_sent_again_under_its_key(self) -> None:
        n = Native()
        self.assertIs(Db(n).delete(DEL, idempotency_key="del-1").replayed, True)
        self.assertEqual(n.sent, [("DELETE", "del-1"), ("DELETE", "del-1")])

    def test_a_write_without_a_key_sends_none(self) -> None:
        n = Native()
        Db(n).delete(DEL)
        with self.assertRaises(ValueError):
            Db(n).delete(DEL, idempotency_key="")
        self.assertEqual(n.sent, [("DELETE", None)])

    def test_over_http_a_key_that_cannot_be_a_header_is_refused(self) -> None:
        from oliviadb import OliviaDbClient

        with OliviaDbClient("http://127.0.0.1:1", api_key="k") as c, self.assertRaises(RequestRefusedError):
            Db(c).delete(DEL, idempotency_key="\u03a9")


if __name__ == "__main__":
    unittest.main()
