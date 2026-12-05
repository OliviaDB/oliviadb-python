# SPDX-License-Identifier: Apache-2.0
"""Against a real oliviadb-server (OLIVIADB_SERVER_URL, OLIVIADB_API_KEY): the published checkpointer
conformance suite, the store's operations, and the example agent across invocations."""

import asyncio
import os
import sys
import time
import unittest
import uuid

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "examples"))

URL = os.environ.get("OLIVIADB_SERVER_URL")


def client():
    from oliviadb import OliviaDbClient

    return OliviaDbClient(URL, api_key=os.environ["OLIVIADB_API_KEY"])


@unittest.skipUnless(URL, "OLIVIADB_SERVER_URL not set")
class Conformance(unittest.TestCase):
    def test_checkpointer_conformance(self):
        from langgraph.checkpoint.conformance import checkpointer_test, validate
        from oliviadb_langgraph import OliviaDBSaver

        @checkpointer_test(name="OliviaDBSaver")
        async def saver():
            yield OliviaDBSaver(client(), root=("lgconf", uuid.uuid4().hex))

        report = asyncio.run(validate(saver))
        report.print_report()
        self.assertTrue(report.passed_all_base())


@unittest.skipUnless(URL, "OLIVIADB_SERVER_URL not set")
class Store(unittest.TestCase):
    def setUp(self):
        from oliviadb_langgraph import OliviaDBStore

        self.s = OliviaDBStore(client(), root=["lgstore", uuid.uuid4().hex])

    def test_put_get_delete(self):
        self.s.put(("users", "u1"), "prefs", {"theme": "dark", "lang": "de"})
        it = self.s.get(("users", "u1"), "prefs")
        self.assertEqual((it.namespace, it.key, it.value["lang"]), (("users", "u1"), "prefs", "de"))
        self.s.put(("users", "u1"), "prefs", {"theme": "light"})
        self.assertEqual(self.s.get(("users", "u1"), "prefs").value, {"theme": "light"})
        self.s.delete(("users", "u1"), "prefs")
        self.assertIsNone(self.s.get(("users", "u1"), "prefs"))

    def test_search_and_filters(self):
        self.s.put(("mem", "u1"), "a", {"text": "likes hiking in the Alps", "kind": "hobby", "n": 3})
        self.s.put(("mem", "u1"), "b", {"text": "allergic to peanuts", "kind": "health", "n": 7})
        self.s.put(("mem", "u2"), "c", {"text": "allergic to cats", "kind": "health", "n": 1})
        hits = self.s.search(("mem",), query="peanut allergy", limit=1)
        self.assertEqual(hits[0].key, "b")
        self.assertIsNotNone(hits[0].score)
        self.assertEqual({h.key for h in self.s.search(("mem",), filter={"kind": "health"})}, {"b", "c"})
        self.assertEqual([h.key for h in self.s.search(("mem",), filter={"n": {"$gt": 5}})], ["b"])
        self.assertEqual([h.key for h in self.s.search(("mem", "u2"))], ["c"])

    def test_list_namespaces(self):
        for ns in [("a", "b", "c"), ("a", "b", "d"), ("a", "x"), ("z",)]:
            self.s.put(ns, "k", {"v": 1})
        self.assertEqual(self.s.list_namespaces(prefix=("a",)), [("a", "b", "c"), ("a", "b", "d"), ("a", "x")])
        self.assertEqual(self.s.list_namespaces(max_depth=2), [("a", "b"), ("a", "x"), ("z",)])
        self.assertEqual(self.s.list_namespaces(suffix=("d",)), [("a", "b", "d")])
        self.assertEqual(self.s.list_namespaces(prefix=("a", "*", "c")), [("a", "b", "c")])

    def test_ttl(self):
        self.s.put(("tmp",), "k", {"v": 1}, ttl=0.0001)  # minutes: 6 ms
        time.sleep(0.05)
        self.assertIsNone(self.s.get(("tmp",), "k"))

    def test_async(self):
        async def go():
            await self.s.aput(("as",), "k", {"v": 2})
            return await self.s.aget(("as",), "k")

        self.assertEqual(asyncio.run(go()).value, {"v": 2})

    def test_more_than_a_page(self):
        # 2,500 namespaces and items: more than a page of the server (1000, spec
        # server-limits.md 9); listings and searches past it follow the server's cursors.
        n = 2500
        for i in range(n):
            self.s.put(("many", f"n{i:04}"), "k", {"kind": "many", "i": i}, index=False)
        self.assertEqual(
            self.s.list_namespaces(prefix=("many",), limit=n + 10), [("many", f"n{i:04}") for i in range(n)]
        )
        hits = self.s.search(("many",), filter={"kind": "many"}, limit=n)
        self.assertEqual(sorted(h.value["i"] for h in hits), list(range(n)))
        tail = self.s.search(("many",), filter={"kind": "many"}, limit=1000, offset=2000)
        self.assertEqual(len(tail), 500)
        self.assertFalse({h.value["i"] for h in tail} & {h.value["i"] for h in hits[:2000]})

    def test_checkpoints_of_more_than_a_page_of_threads(self):
        from langgraph.checkpoint.base import empty_checkpoint
        from oliviadb_langgraph import OliviaDBSaver

        saver = OliviaDBSaver(client(), root=("lg-many", uuid.uuid4().hex))
        threads = [f"t{i:04}" for i in range(1100)]
        for t in threads:
            saver.put({"configurable": {"thread_id": t, "checkpoint_ns": ""}}, empty_checkpoint(), {}, {})
        listed = [c.config["configurable"]["thread_id"] for c in saver.list(None)]
        self.assertEqual(sorted(listed), threads)


@unittest.skipUnless(URL, "OLIVIADB_SERVER_URL not set")
class ExampleAgent(unittest.TestCase):
    def test_state_and_memory_persist(self):
        from support_agent import build

        root = ("lgex", uuid.uuid4().hex)
        app = build(client(), root)
        cfg = {"configurable": {"thread_id": "t1"}}
        self.assertEqual(
            app.invoke({"user": "u1", "said": ["I live in Lisbon."]}, cfg)["reply"],
            "Noted (1 messages in this thread).",
        )
        # A new graph object (a restarted process): the thread continues from OliviaDB.
        app2 = build(client(), root)
        self.assertEqual(
            app2.invoke({"user": "u1", "said": ["hello"]}, cfg)["reply"], "Noted (2 messages in this thread)."
        )
        # Long-term memory crosses threads.
        other = {"configurable": {"thread_id": "t2"}}
        self.assertEqual(
            app2.invoke({"user": "u1", "said": ["Where do I live?"]}, other)["reply"], "You live in Lisbon."
        )
        # Time travel: the first checkpoint of t1 is still there.
        hist = list(app2.get_state_history(cfg))
        self.assertGreaterEqual(len(hist), 4)


if __name__ == "__main__":
    unittest.main()
