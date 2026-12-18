# SPDX-License-Identifier: Apache-2.0
"""OliviaDBStore search_mode and min_score, and the up-front refusal of ids and TTLs the server cannot
keep (OliviaDB/oliviadb#429, #431). A recording stand-in for the client: no server is needed, the
requests the adapter sends are what is checked."""

import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))


class Recorder:
    def __init__(self):
        self.calls = []

    def _post(self, path, body):
        self.calls.append((path, body))
        if path == "/v1/state/search":
            return {"items": [], "next": None}
        return {"item": None}


def searches(rec):
    return [b for p, b in rec.calls if p == "/v1/state/search"]


class SearchMode(unittest.TestCase):
    def store(self, **kw):
        from oliviadb_langgraph import OliviaDBStore

        rec = Recorder()
        return OliviaDBStore(rec, root=("t",), **kw), rec

    def test_default_is_the_fused_ranking(self):
        s, rec = self.store()
        s.search(("u",), query="q")
        b = searches(rec)[0]
        self.assertIsNone(b["semantic"])
        self.assertIsNone(b["lexical"])
        self.assertIsNone(b["only_matches"])
        self.assertIsNone(b["min_score"])

    def test_semantic_and_min_score(self):
        s, rec = self.store(search_mode="semantic", min_score=0.5)
        s.search(("u",), query="q")
        s.search(("u",), filter={"a": 1})  # no query: neither applies
        with_q, without_q = searches(rec)
        self.assertIs(with_q["semantic"], True)
        self.assertEqual(with_q["min_score"], 0.5)
        self.assertIsNone(without_q["semantic"])
        self.assertIsNone(without_q["min_score"])

    def test_lexical_returns_only_items_that_share_a_word(self):
        s, rec = self.store(search_mode="lexical")
        s.search(("u",), query="q")
        b = searches(rec)[0]
        self.assertIs(b["only_matches"], True)
        self.assertIsNone(b["semantic"])
        self.assertIs(b["lexical"], True)  # BM25 only, on the server (OliviaDB/oliviadb#429)

    def test_unknown_mode_is_refused(self):
        from oliviadb_langgraph import OliviaDBStore

        with self.assertRaises(ValueError):
            OliviaDBStore(Recorder(), search_mode="vector")  # type: ignore[arg-type]


class Validation(unittest.TestCase):
    def test_store_refuses_bad_keys_and_ttls_without_a_request(self):
        from oliviadb_langgraph import OliviaDBStore

        rec = Recorder()
        s = OliviaDBStore(rec, root=("t",))
        for bad in ("", "a\x00b", "a\x01"):
            with self.assertRaises(ValueError):
                s.put(("n",), bad, {"v": 1})
            with self.assertRaises(ValueError):
                s.get(("n",), bad)
        for ttl in (0, -1, -0.5):
            with self.assertRaisesRegex(ValueError, "ttl"):
                s.put(("n",), "k", {"v": 1}, ttl=ttl)
        self.assertEqual(rec.calls, [])

    def test_saver_refuses_a_bad_thread_id_on_read_and_write(self):
        from oliviadb_langgraph import OliviaDBSaver

        rec = Recorder()
        saver = OliviaDBSaver(rec, root=("t",))
        for bad in ("", "a\x00", "\x01"):
            cfg = {"configurable": {"thread_id": bad, "checkpoint_ns": ""}}
            with self.assertRaises(ValueError):
                saver.get_tuple(cfg)
            with self.assertRaises(ValueError):
                list(saver.list(cfg))
        self.assertEqual(rec.calls, [])


if __name__ == "__main__":
    unittest.main()


class PutWrites(unittest.TestCase):
    """OliviaDB/oliviadb#430: a pending write is one compare-and-set request, not a read and a write."""

    def test_small_writes_are_one_request_each(self):
        from oliviadb_langgraph import OliviaDBSaver

        class Rec(Recorder):
            def _post(self, path, body):
                self.calls.append((path, body))
                return {"version": 1}

        rec = Rec()
        saver = OliviaDBSaver(rec, root=("t",))
        cfg = {"configurable": {"thread_id": "th", "checkpoint_ns": "", "checkpoint_id": "c1"}}
        saver.put_writes(cfg, [("a", 1), ("b", 2), ("c", 3)], "task")
        self.assertEqual([p for p, _ in rec.calls], ["/v1/state/put"] * 3)
        self.assertTrue(all(b["expected_version"] == 0 for _, b in rec.calls))

    def test_a_value_in_pieces_is_still_read_first(self):
        from oliviadb_langgraph import OliviaDBSaver

        rec = Recorder()  # state_get answers "no item": the pieces and the document are written
        saver = OliviaDBSaver(rec, root=("t",))
        saver.chunk = 8
        cfg = {"configurable": {"thread_id": "th", "checkpoint_ns": "", "checkpoint_id": "c1"}}
        saver.put_writes(cfg, [("a", "x" * 100)], "task")
        self.assertEqual(rec.calls[0][0], "/v1/state/get")
