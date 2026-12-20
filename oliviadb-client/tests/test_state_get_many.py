# SPDX-License-Identifier: Apache-2.0
"""``state_get_many``, ``lexical`` on ``state_search`` and ``add_alias`` send what the network API's pages say
(docs/network-api.md: ``POST /v1/state/get_many`` up to 100 keys, ``lexical`` of ``state_search``,
``POST /v1/admin/memory/aliases``); OliviaDB/oliviadb#609."""

import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
from oliviadb import OliviaDbClient, OliviaDbError


class Stand(OliviaDbClient):
    def __init__(self, no_route=False):
        super().__init__("http://127.0.0.1:1", api_key="k")
        self.calls = []
        self.no_route = no_route

    def _post(self, path, body):
        self.calls.append((path, dict(body)))
        if path == "/v1/state/get_many":
            if self.no_route:
                raise OliviaDbError.of(404, {"title": "not found"})
            return {"items": [{"key": k} if k != "gone" else None for k in body["keys"]]}
        if path == "/v1/state/get":
            if body["key"] == "gone":
                raise OliviaDbError.of(404, {"title": "x"})
            return {"key": body["key"]}
        return {"items": [], "next": None}


class GetMany(unittest.TestCase):
    def test_keys_are_sent_in_requests_of_at_most_100_and_answered_in_order(self):
        c = Stand()
        keys = [f"k{i}" for i in range(230)] + ["gone"]
        r = c.state_get_many(["ns"], keys)
        self.assertEqual([len(b["keys"]) for _, b in c.calls], [100, 100, 31])
        self.assertEqual([i["key"] if i else None for i in r], [f"k{i}" for i in range(230)] + [None])
        self.assertEqual(c.state_get_many(["ns"], []), [])

    def test_a_server_without_the_route_is_read_key_by_key_and_asked_once(self):
        c = Stand(no_route=True)
        r = c.state_get_many(["ns"], ["a", "gone"])
        self.assertEqual([i and i["key"] for i in r], ["a", None])
        n = len(c.calls)
        c.state_get_many(["ns"], ["b"])
        self.assertEqual([p for p, _ in c.calls[n:]], ["/v1/state/get"])


class Lexical(unittest.TestCase):
    def test_lexical_is_sent_and_left_out_when_not_given(self):
        c = Stand()
        c.state_search(["ns"], "tea", lexical=True)
        c.state_search(["ns"], "tea")
        self.assertIs(c.calls[0][1]["lexical"], True)
        self.assertIsNone(c.calls[1][1]["lexical"])  # not given: None, which the transport leaves out


class Alias(unittest.TestCase):
    def test_add_and_remove_alias_post_entity_and_alias(self):
        c = Stand()
        c.add_alias("Ann Lee", "Annie")
        c.remove_alias("Ann Lee", "Annie")
        self.assertEqual(
            c.calls,
            [
                ("/v1/admin/memory/aliases", {"entity": "Ann Lee", "alias": "Annie"}),
                ("/v1/admin/memory/aliases/remove", {"entity": "Ann Lee", "alias": "Annie"}),
            ],
        )


if __name__ == "__main__":
    unittest.main()
