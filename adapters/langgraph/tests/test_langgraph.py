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
        self.assertTrue(
            report.passed_all(),
            "extended capabilities too: delete_for_runs, copy_thread, prune, delta history, transcript",
        )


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
class ListOrder(unittest.TestCase):
    def test_a_listing_over_all_threads_is_newest_first_overall(self):
        """OliviaDB/oliviadb#431: `list(None, limit=n)` gives the n newest checkpoints of all threads
        (PostgresSaver orders by checkpoint id over every thread), not the newest of the first thread."""
        from langgraph.checkpoint.base import empty_checkpoint
        from oliviadb_langgraph import OliviaDBSaver

        saver = OliviaDBSaver(client(), root=("lg-order", uuid.uuid4().hex))
        made = []
        for t in ["m", "a", "z", "a", "m", "z", "a"]:  # the thread names are not in time order
            ck = empty_checkpoint()
            saver.put({"configurable": {"thread_id": t, "checkpoint_ns": ""}}, ck, {}, {})
            made.append((t, ck["id"]))
        newest = [
            (c.config["configurable"]["thread_id"], c.config["configurable"]["checkpoint_id"])
            for c in saver.list(None, limit=3)
        ]
        self.assertEqual(newest, list(reversed(made))[:3])
        everything = [c.config["configurable"]["checkpoint_id"] for c in saver.list(None)]
        self.assertEqual(everything, [i for _, i in reversed(made)])
        one = [c.config["configurable"]["checkpoint_id"] for c in saver.list({"configurable": {"thread_id": "a"}})]
        self.assertEqual(one, [i for t, i in reversed(made) if t == "a"])


class StoreTtlConfig(unittest.TestCase):
    """OliviaDB/oliviadb#431: `ttl=` of the constructor and `ttl_config` are the default TTL, in minutes."""

    def test_constructor_takes_a_default_ttl_and_refuses_a_bad_one(self):
        from oliviadb_langgraph import OliviaDBStore

        s = OliviaDBStore(None, ttl={"default_ttl": 5})
        self.assertEqual(s.ttl_config, {"default_ttl": 5})
        for bad in (0, -1):
            with self.assertRaises(ValueError):
                OliviaDBStore(None, ttl={"default_ttl": bad})


@unittest.skipUnless(URL, "OLIVIADB_SERVER_URL not set")
class StoreDefaultTtl(unittest.TestCase):
    def test_default_ttl_applies_to_a_put_without_ttl_and_ttl_none_keeps_forever(self):
        from oliviadb_langgraph import OliviaDBStore

        s = OliviaDBStore(client(), root=["lgttl", uuid.uuid4().hex], ttl={"default_ttl": 0.0001})  # 6 ms
        s.put(("t",), "default", {"v": 1})
        s.put(("t",), "forever", {"v": 1}, ttl=None)
        time.sleep(0.1)
        self.assertIsNone(s.get(("t",), "default"))
        self.assertIsNotNone(s.get(("t",), "forever"))
        with self.assertRaises(ValueError):
            s.put(("t",), "bad", {"v": 1}, ttl=-1)


@unittest.skipUnless(URL, "OLIVIADB_SERVER_URL not set")
class LargeValues(unittest.TestCase):
    """OliviaDB/oliviadb#167: a state document is limited to 1 MiB, a channel is not."""

    def setUp(self):
        from oliviadb_langgraph import OliviaDBSaver

        self.root = ("lglarge", uuid.uuid4().hex)
        self.saver = OliviaDBSaver(client(), root=self.root)

    def _put(self, big, thread="big"):
        from langgraph.checkpoint.base import empty_checkpoint

        cfg = {"configurable": {"thread_id": thread, "checkpoint_ns": ""}}
        ck = empty_checkpoint()
        ck["channel_values"] = {"msgs": big}
        ck["channel_versions"] = {"msgs": "1"}
        out = self.saver.put(cfg, ck, {"source": "input", "step": 0}, {"msgs": "1"})
        return ck, out

    def test_channel_over_the_body_limit(self):
        big = "x" * 3_000_000  # 4 MB of base64: 413 in one document
        _, cfg = self._put(big)
        got = self.saver.get_tuple(cfg)
        self.assertEqual(got.checkpoint["channel_values"]["msgs"], big)
        self.assertEqual(
            self.saver.get_tuple({"configurable": {"thread_id": "big"}}).checkpoint["channel_values"], {"msgs": big}
        )

    def test_pending_write_over_the_limit_keeps_the_first(self):
        _, cfg = self._put("small")
        first, second = "a" * 1_500_000, "b" * 1_500_000
        self.saver.put_writes(cfg, [("msgs", first)], "task1")
        self.saver.put_writes(cfg, [("msgs", second)], "task1")  # a retried task
        self.assertEqual(self.saver.get_tuple(cfg).pending_writes, [("task1", "msgs", first)])

    def test_metadata_in_pieces_and_filter(self):
        from langgraph.checkpoint.base import empty_checkpoint

        self.saver.chunk = 64  # a metadata too long for a piece
        cfg = {"configurable": {"thread_id": "m", "checkpoint_ns": ""}}
        out = self.saver.put(cfg, empty_checkpoint(), {"source": "input", "step": 0, "note": "n" * 1000}, {})
        got = self.saver.get_tuple(out)
        self.assertEqual(got.metadata["note"], "n" * 1000)
        self.assertEqual(len(list(self.saver.list(cfg, filter={"note": "n" * 1000}))), 1)

    def test_delete_thread_removes_the_pieces(self):
        self._put("y" * 1_000_000)
        self.saver.delete_thread("big")
        left = list(client().iter_state_namespaces(prefix=list(self.root)))
        self.assertEqual(left, [])


@unittest.skipUnless(URL, "OLIVIADB_SERVER_URL not set")
class ConcurrentRuns(unittest.TestCase):
    """OliviaDB/oliviadb#167: two runs of one thread from the same checkpoint lose inputs."""

    def _put(self, saver, parent=None):
        from langgraph.checkpoint.base import empty_checkpoint

        cfg = {"configurable": {"thread_id": "t", "checkpoint_ns": ""}}
        if parent:
            cfg["configurable"]["checkpoint_id"] = parent
        ck = empty_checkpoint()
        return saver.put(cfg, ck, {"source": "loop", "step": 0}, {}), ck["id"]

    def test_second_run_from_the_same_checkpoint_is_refused(self):
        from oliviadb_langgraph import ConcurrentRunError, OliviaDBSaver

        saver = OliviaDBSaver(client(), root=("lgconc", uuid.uuid4().hex), single_writer=True)
        _, first = self._put(saver)
        self._put(saver, first)  # run A continues the thread
        with self.assertRaises(ConcurrentRunError):
            self._put(saver, first)  # run B started from the same checkpoint
        self.assertEqual(len(list(saver.list({"configurable": {"thread_id": "t"}}))), 2)

    def test_a_retried_put_is_not_a_second_run(self):
        from langgraph.checkpoint.base import empty_checkpoint
        from oliviadb_langgraph import OliviaDBSaver

        saver = OliviaDBSaver(client(), root=("lgconc", uuid.uuid4().hex), single_writer=True)
        cfg = {"configurable": {"thread_id": "t", "checkpoint_ns": ""}}
        ck = empty_checkpoint()
        saver.put(cfg, ck, {"source": "input", "step": 0}, {})
        saver.put(cfg, ck, {"source": "input", "step": 0}, {})

    def test_forks_are_allowed_by_default(self):
        from oliviadb_langgraph import OliviaDBSaver

        saver = OliviaDBSaver(client(), root=("lgconc", uuid.uuid4().hex))
        _, first = self._put(saver)
        self._put(saver, first)
        self._put(saver, first)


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
