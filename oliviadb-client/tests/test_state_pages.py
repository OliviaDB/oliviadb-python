# SPDX-License-Identifier: Apache-2.0
"""Reading all of a large agent state through the server's cursors (spec server-limits.md 9:
pages of 1 to 1000, offset at most 10,000, each answer's ``next`` passed back as ``after``).
Against a real oliviadb-server: OLIVIADB_SERVER_URL and OLIVIADB_API_KEY; skipped otherwise."""

import os
import sys
import unittest
import uuid

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
from oliviadb import OliviaDbClient, OliviaDbError

URL = os.environ.get("OLIVIADB_SERVER_URL")
N = 2500


@unittest.skipUnless(URL, "OLIVIADB_SERVER_URL not set")
class StatePagesTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.c = OliviaDbClient(URL, api_key=os.environ["OLIVIADB_API_KEY"])
        cls.root = ["py-pages", uuid.uuid4().hex[:8]]
        for i in range(N):
            # Items of one namespace, and as many namespaces (one item each, below "ns").
            cls.c.state_put([*cls.root, "items"], f"k{i:05}", {"i": i, "kind": "x"}, index=False)
            cls.c.state_put([*cls.root, "ns", f"n{i:05}"], "k", {"i": i}, index=False)

    def test_a_list_reads_every_item_once_through_cursors(self):
        keys = [i["key"] for i in self.c.iter_state_list([*self.root, "items"])]
        self.assertEqual(keys, [f"k{i:05}" for i in range(N)])
        back = [i["key"] for i in self.c.iter_state_list([*self.root, "items"], reverse=True, page=700)]
        self.assertEqual(back, [f"k{i:05}" for i in reversed(range(N))])

    def test_namespaces_and_search_read_everything_once(self):
        names = list(self.c.iter_state_namespaces(prefix=[*self.root, "ns"]))
        self.assertEqual(names, [[*self.root, "ns", f"n{i:05}"] for i in range(N)])
        hits = [h["key"] for h in self.c.iter_state_search([*self.root, "items"], filter={"kind": "x"})]
        self.assertEqual(sorted(hits), [f"k{i:05}" for i in range(N)])
        self.assertEqual(len(set(hits)), N)

    def test_a_page_carries_next_until_the_last(self):
        p = self.c.state_list_page([*self.root, "items"], limit=1000)
        self.assertEqual(len(p["items"]), 1000)
        self.assertIsInstance(p["next"], str)
        p = self.c.state_list_page([*self.root, "items"], after=p["next"], limit=1000)
        self.assertEqual(p["items"][0]["key"], "k01000")
        p = self.c.state_list_page([*self.root, "items"], after=p["next"], limit=1000)
        self.assertEqual(len(p["items"]), 500)
        self.assertIsNone(p["next"])

    def test_bounds_hold_and_a_forged_cursor_is_refused(self):
        with self.assertRaises(OliviaDbError) as e:
            self.c.state_namespaces(prefix=self.root, limit=100000)
        self.assertEqual(e.exception.status, 422)
        nxt = self.c.state_list_page([*self.root, "items"], limit=10)["next"]
        with self.assertRaises(OliviaDbError) as e:
            self.c.state_list([*self.root, "items"], after=nxt[:-4] + ("AAAA" if not nxt.endswith("AAAA") else "BBBB"))
        self.assertEqual(e.exception.status, 422)
        with self.assertRaises(OliviaDbError) as e:
            self.c.state_search([*self.root, "items"], after=nxt)  # another listing's cursor
        self.assertEqual(e.exception.status, 422)


if __name__ == "__main__":
    unittest.main()
