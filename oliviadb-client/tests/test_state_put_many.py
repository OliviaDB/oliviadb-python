# SPDX-License-Identifier: Apache-2.0
"""``state_put_many`` is one ``/v1/state/put`` request that carries ``items`` (OliviaDB/oliviadb#550)."""

import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
from oliviadb import OliviaDbClient


class Stand(OliviaDbClient):
    def __init__(self):
        super().__init__("http://127.0.0.1:1", api_key="k")
        self.calls = []

    def _post(self, path, body):
        self.calls.append((path, dict(body)))
        return {"items": [{"key": it.get("key", f"{i:020}"), "version": 1} for i, it in enumerate(body["items"])]}


class StatePutMany(unittest.TestCase):
    def test_one_request_with_the_items_and_the_answer_per_item(self):
        c = Stand()
        r = c.state_put_many(["ns"], [{"key": "a", "value": 1}, {"value": 2}])
        self.assertEqual(
            c.calls,
            [
                (
                    "/v1/state/put",
                    {"namespace": ["ns"], "items": [{"key": "a", "value": 1}, {"value": 2}], "visibility": None},
                )
            ],
        )
        self.assertEqual([i["key"] for i in r], ["a", f"{1:020}"])
