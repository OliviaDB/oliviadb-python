# SPDX-License-Identifier: Apache-2.0
"""OliviaDB/oliviadb#116: ``Db.get_many`` is ``POST /v1/aggregates:batchGet`` (spec
native-protocol.md 4.4): one request, one item per path in the order asked, a path that fails
fails alone. A read: sent again after a lost answer (HTTP ``resend``, native route 0x12 is not
mutating)."""

from __future__ import annotations

import os
import sys
import unittest
from typing import Any

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from oliviadb import ForbiddenError, NotFoundError
from oliviadb.dsl import Db, NodePath, Path
from oliviadb.native import _mutating
from test_put import SHELF


class FakeNative:
    def __init__(self) -> None:
        self.bodies: list[Any] = []

    def batch_get(self, body: Any) -> tuple[int, Any]:
        self.bodies.append(body)
        out: list[Any] = []
        for p in body["paths"]:
            if p == "Shelf/hidden":
                out.append(
                    {"path": p, "status": 403, "error": {"status": 403, "detail": "not granted", "retryable": False}}
                )
            elif p == "Shelf/gone":
                out.append(
                    {"path": p, "status": 404, "error": {"status": 404, "detail": "not found", "retryable": False}}
                )
            else:
                out.append(
                    {
                        "path": p,
                        "status": 200,
                        "node": {
                            "path": p,
                            "type": "Shelf",
                            "key": {"id": p[6:]},
                            "fields": {"count": 7},
                            "layout": "sha256:00",
                            "version": "9",
                        },
                    }
                )
        return 200, {"version": 12, "results": out}


def shelf(k: str) -> NodePath[Any]:
    return NodePath(Path.root("Shelf").key(k), SHELF)


class BatchGetTest(unittest.TestCase):
    def test_one_item_per_path_in_order_and_a_failure_is_alone(self) -> None:
        n = FakeNative()
        b = Db(n).get_many([shelf("a"), shelf("hidden"), shelf("gone"), shelf("a")], as_of=11)
        self.assertEqual(n.bodies, [{"paths": ["Shelf/a", "Shelf/hidden", "Shelf/gone", "Shelf/a"], "as_of": "11"}])
        self.assertEqual(b.version, 12)
        self.assertEqual([i.path for i in b.items], ["Shelf/a", "Shelf/hidden", "Shelf/gone", "Shelf/a"])
        self.assertEqual((b.items[0].node.id, b.items[0].node.count), ("a", 7))  # type: ignore[union-attr]
        self.assertIsInstance(b.items[1].error, ForbiddenError)
        self.assertIsInstance(b.items[2].error, NotFoundError)
        self.assertIsNone(b.items[1].node)
        self.assertEqual(len(b.found()), 2)

    def test_the_route_is_a_read_for_the_retry_rules(self) -> None:
        self.assertFalse(_mutating(0x12, {}))
        self.assertTrue(_mutating(0x04, {}))

    def test_a_short_answer_is_refused(self) -> None:
        class Short(FakeNative):
            def batch_get(self, body: Any) -> tuple[int, Any]:
                return 200, {"version": 1, "results": []}

        with self.assertRaises(Exception) as e:
            Db(Short()).get_many([shelf("a")])
        self.assertIn("batchGet", str(e.exception))


if __name__ == "__main__":
    unittest.main()
