# SPDX-License-Identifier: Apache-2.0
"""``ttl_config["refresh_on_read"]`` decides whether a get or search that does not say ``refresh_ttl``
refreshes the TTL of the item read, as in LangGraph's own stores (OliviaDB/oliviadb#382). The decision
is LangGraph's: BaseStore.get and .search fill the operation's refresh_ttl from the store's ttl_config
(refresh by default). The stand-in server holds one item that expires; a refresh is a state_put."""

import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

ITEM = {
    "namespace": ["t", "u"],
    "key": "k",
    "value": {"a": 1},
    "version": 3,
    "created_ms": 1000,
    "updated_ms": 2000,
    "expires_ms": 182000,
}


class Fake:
    def __init__(self):
        self.puts = []

    def _post(self, path, body):
        if path == "/v1/state/get":
            if body["namespace"] == ["t", "u"]:
                return dict(ITEM)
            from oliviadb import OliviaDbError

            raise OliviaDbError.of(404, {"type": "about:blank", "title": "n", "detail": "n", "retryable": False})
        if path == "/v1/state/search":
            return {"items": [dict(ITEM)], "next": None}
        if path == "/v1/state/put":
            self.puts.append(body)
            return {"version": 4}
        raise AssertionError(path)


def refreshes(srv):
    return [p for p in srv.puts if p["namespace"] == ["t", "u"]]


class RefreshOnRead(unittest.TestCase):
    def store(self, ttl_config=None):
        from oliviadb_langgraph import OliviaDBStore

        srv = Fake()
        s = OliviaDBStore(srv, root=("t",))
        s.ttl_config = ttl_config
        return s, srv

    def test_default_refreshes_on_get_and_search(self):
        s, srv = self.store()
        s.get(("u",), "k")
        s.search(("u",), query=None)
        self.assertEqual(len(refreshes(srv)), 2)
        self.assertEqual(refreshes(srv)[0]["ttl_ms"], 180000)  # the whole TTL again

    def test_refresh_on_read_false_is_the_default_for_none(self):
        s, srv = self.store({"refresh_on_read": False})
        s.get(("u",), "k")
        s.search(("u",), query=None)
        self.assertEqual(refreshes(srv), [])
        s.get(("u",), "k", refresh_ttl=True)  # an explicit argument wins
        self.assertEqual(len(refreshes(srv)), 1)

    def test_refresh_on_read_true_and_explicit_false(self):
        s, srv = self.store({"refresh_on_read": True})
        s.get(("u",), "k", refresh_ttl=False)
        self.assertEqual(refreshes(srv), [])
        s.get(("u",), "k")
        self.assertEqual(len(refreshes(srv)), 1)


if __name__ == "__main__":
    unittest.main()
