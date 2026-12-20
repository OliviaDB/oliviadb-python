# SPDX-License-Identifier: Apache-2.0
"""``state_clear`` is one request that deletes exactly one namespace (OliviaDB/oliviadb#538). The stand-in
answers the state routes from a dict, so the counts are what the client sends; a server of an earlier
release refuses the argument ``all`` with 422 and gets the per-document delete."""

import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
from oliviadb import OliviaDbClient, OliviaDbError


def problem(status, detail):
    return OliviaDbError.of(status, {"type": "about:blank", "title": "x", "detail": detail, "retryable": False})


class Stand(OliviaDbClient):
    def __init__(self, takes_all):
        super().__init__("http://127.0.0.1:1", api_key="k")
        self.takes_all = takes_all
        self.docs = {("s",): {"a": 1, "b": 2}, ("s", "below"): {"c": 3}}
        self.calls = []

    def _post(self, path, body):
        self.calls.append((path, dict(body)))
        ns = tuple(body["namespace"])
        if path == "/v1/state/delete":
            if body.get("all"):
                if not self.takes_all:
                    raise problem(422, "state_delete: unknown argument `all`")
                n = len(self.docs.get(ns, {}))
                self.docs[ns] = {}
                return {"deleted": n}
            return {"deleted": 1 if self.docs[ns].pop(body["key"], None) is not None else 0}
        if path == "/v1/state/list":
            keys = sorted(self.docs.get(ns, {}))
            return {"items": [{"key": k, "value": self.docs[ns][k]} for k in keys], "next": None}
        raise AssertionError(path)


class StateClearTest(unittest.TestCase):
    def test_one_request_and_the_namespaces_below_stay(self):
        c = Stand(True)
        self.assertEqual(c.state_clear(["s"]), 2)
        self.assertEqual(c.calls, [("/v1/state/delete", {"namespace": ["s"], "all": True})])
        self.assertEqual(c.docs[("s", "below")], {"c": 3})

    def test_a_server_without_it_gets_a_delete_per_document(self):
        c = Stand(False)
        self.assertEqual(c.state_clear(["s"]), 2)
        self.assertEqual(c.docs[("s",)], {})
        self.assertEqual(c.docs[("s", "below")], {"c": 3})
        self.assertEqual(sum(1 for p, _ in c.calls if p == "/v1/state/delete"), 3)

    def test_any_other_refusal_is_raised(self):
        c = Stand(True)
        c._post = lambda path, body: (_ for _ in ()).throw(problem(403, "forbidden"))  # type: ignore[method-assign]
        with self.assertRaises(OliviaDbError):
            c.state_clear(["s"])


if __name__ == "__main__":
    unittest.main()
