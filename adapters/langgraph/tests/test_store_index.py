# SPDX-License-Identifier: Apache-2.0
"""OliviaDBStore: refresh_ttl on get and search, the index config with the application's own
embedding function, and the asynchronous path. Against a real oliviadb-server
(OLIVIADB_SERVER_URL, OLIVIADB_API_KEY)."""

import asyncio
import os
import sys
import time
import unittest
import uuid
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

URL = os.environ.get("OLIVIADB_SERVER_URL")

TOPICS = ["alps", "peanut", "cat"]


def embed(texts):
    """A fixed embedding: one axis per topic word, so that the ranking is known without a model."""
    out = []
    for t in texts:
        low = t.lower()
        v = [float(w in low) for w in TOPICS]
        out.append(v if any(v) else [0.01, 0.01, 0.01])
    return out


class Calls:
    def __init__(self):
        self.docs, self.queries = [], []

    def __call__(self, texts):
        self.docs.append(list(texts))
        return embed(texts)


def client():
    from oliviadb import OliviaDbClient

    return OliviaDbClient(URL, api_key=os.environ["OLIVIADB_API_KEY"])


def store(**kw):
    from oliviadb_langgraph import OliviaDBStore

    return OliviaDBStore(client(), root=["lgstore2", uuid.uuid4().hex], **kw)


def expires(s, ns, key):
    return s.c.state_get(s._path(ns), key).get("expires_ms")


@unittest.skipUnless(URL, "OLIVIADB_SERVER_URL not set")
class RefreshTtl(unittest.TestCase):
    def test_get_extends_the_ttl_and_a_get_without_refresh_does_not(self):
        s = store()
        s.put(("m",), "k", {"text": "hello"}, ttl=1)  # one minute
        first = expires(s, ("m",), "k")
        time.sleep(1.1)
        s.get(("m",), "k", refresh_ttl=False)
        self.assertEqual(expires(s, ("m",), "k"), first)
        s.get(("m",), "k")  # LangGraph's default: refresh
        self.assertGreater(expires(s, ("m",), "k"), first)
        self.assertEqual(s.get(("m",), "k").value, {"text": "hello"})

    def test_search_refreshes_the_hits_it_returns(self):
        s = store()
        s.put(("m",), "a", {"text": "alps trip"}, ttl=1)
        s.put(("m",), "b", {"text": "no ttl"})
        first = expires(s, ("m",), "a")
        time.sleep(1.1)
        s.search(("m",), query="alps", refresh_ttl=False)
        self.assertEqual(expires(s, ("m",), "a"), first)
        hits = s.search(("m",), query="alps")
        self.assertEqual(hits[0].key, "a")
        self.assertGreater(expires(s, ("m",), "a"), first)
        self.assertIsNone(expires(s, ("m",), "b"))  # an item without a TTL gets none

    def test_refresh_keeps_the_vector_and_the_index_choice(self):
        calls = Calls()
        s = store(index={"embed": calls, "dims": 3, "fields": ["text"]})
        s.put(("m",), "k", {"text": "peanut allergy", "note": "zzz"}, ttl=1)
        s.get(("m",), "k")
        n = len(calls.docs)
        self.assertEqual(n, 1, "a refresh must not embed again")
        hit = s.search(("m",), query="peanut")[0]
        self.assertEqual(hit.key, "k")
        self.assertGreater(hit.score, 0.9)

    def test_a_changed_item_is_not_overwritten_by_a_late_refresh(self):
        s = store()
        s.put(("m",), "k", {"v": 1}, ttl=1)
        stale = s.c.state_get(s._path(("m",)), "k")
        s.put(("m",), "k", {"v": 2}, ttl=5)
        asyncio.run(s._refresh(s._sync, stale))
        self.assertEqual(s.get(("m",), "k", refresh_ttl=False).value, {"v": 2})

    def test_delete_removes_the_put_parameters(self):
        s = store()
        s.put(("m",), "k", {"v": 1}, ttl=1)
        self.assertIsNotNone(s.c.state_get(s._meta(("m",)), "k"))
        s.delete(("m",), "k")
        self.assertIsNone(s.c.state_get(s._meta(("m",)), "k"))


@unittest.skipUnless(URL, "OLIVIADB_SERVER_URL not set")
class IndexConfig(unittest.TestCase):
    def test_search_is_by_the_clients_embedding(self):
        calls = Calls()
        s = store(index={"embed": calls, "dims": 3, "fields": ["text"]})
        s.put(("m", "u1"), "a", {"text": "likes hiking in the Alps", "kind": "hobby"})
        s.put(("m", "u1"), "b", {"text": "allergic to peanuts", "kind": "health"})
        s.put(("m", "u2"), "c", {"text": "has a cat", "kind": "pet"})
        s.put(("m", "u2"), "d", {"text": "not embedded"}, index=False)
        puts = [t for d in calls.docs for t in d]
        hits = s.search(("m",), query="where is the Alps?", limit=5)
        # ranked by the vectors we made: only items with a positive cosine, best first
        self.assertEqual([h.key for h in hits], ["a"])
        self.assertAlmostEqual(hits[0].score, 1.0, places=3)
        self.assertEqual(s.search(("m",), query="peanut", filter={"kind": "health"})[0].key, "b")
        self.assertEqual(s.search(("m",), query="cat", limit=1, offset=0)[0].key, "c")
        # puts embedded the indexed field's text only (index=False: not at all)
        self.assertEqual(sorted(puts), sorted(["likes hiking in the Alps", "allergic to peanuts", "has a cat"]))
        # without a query nothing is embedded and every item is listed
        n = len(calls.docs)
        self.assertEqual(len(s.search(("m",), limit=10)), 4)
        self.assertEqual(len(calls.docs), n)

    def test_the_server_embedder_is_not_used_with_a_client_index(self):
        # The same words, but the client vectors say peanut and cat are the same topic.
        def same(texts):
            return [[1.0, 0.0, 0.0] if ("peanut" in t or "cat" in t) else [0.0, 1.0, 0.0] for t in texts]

        s = store(index={"embed": same, "dims": 3})
        s.put(("m",), "a", {"text": "peanut"})
        s.put(("m",), "b", {"text": "cat"})
        s.put(("m",), "c", {"text": "alps"})
        self.assertEqual(sorted(h.key for h in s.search(("m",), query="cat")), ["a", "b"])

    def test_per_put_index_fields_and_dims_check(self):
        calls = Calls()
        s = store(index={"embed": calls, "dims": 3, "fields": ["text"]})
        s.put(("m",), "a", {"text": "cat", "other": "alps"}, index=["other"])
        self.assertEqual(calls.docs, [["alps"]])
        bad = store(index={"embed": lambda t: [[1.0, 2.0] for _ in t], "dims": 3})
        with self.assertRaises(ValueError):
            bad.put(("m",), "a", {"text": "x"})
        with self.assertRaises(ValueError):
            store(index={"dims": 3})

    def test_a_batch_embeds_all_its_puts_in_one_call(self):
        from langgraph.store.base import PutOp

        calls = Calls()
        s = store(index={"embed": calls, "dims": 3, "fields": ["text"]})
        s.batch([PutOp(("m",), str(i), {"text": f"alps {i}"}, None, None) for i in range(5)])
        self.assertEqual(len(calls.docs), 1)
        self.assertEqual(len(calls.docs[0]), 5)

    def test_async_embedding_function_and_no_thread(self):
        async def aembed(texts):
            return embed(texts)

        s = store(index={"embed": aembed, "dims": 3, "fields": ["text"]})

        async def go():
            with mock.patch("asyncio.to_thread", side_effect=AssertionError("to_thread")):
                await s.aput(("m",), "a", {"text": "alps"})
                await s.aput(("m",), "b", {"text": "peanut"}, ttl=1)
                self.assertEqual((await s.aget(("m",), "b")).value, {"text": "peanut"})
                hits = await s.asearch(("m",), query="peanut")
                self.assertEqual([h.key for h in hits], ["b"])
                self.assertEqual(await s.alist_namespaces(prefix=("m",)), [("m",)])
                await s.adelete(("m",), "a")
                self.assertIsNone(await s.aget(("m",), "a"))

        asyncio.run(go())


if __name__ == "__main__":
    unittest.main()
