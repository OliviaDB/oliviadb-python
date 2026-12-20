# SPDX-License-Identifier: Apache-2.0
"""A batch of documents or messages is checked before it is written, a failed batch leaves nothing of
itself, and the messages of one call are stored as one run (OliviaDB/oliviadb#550). The stand-in is a dict
behind the state routes, so what is asserted is what the adapter sends and what is left, not what a server
does. The tests of the ``old server`` classes run against a server of an earlier release (it refuses ``items`` with
422), where the adapter checks first and cleans up; the ``new server`` classes run against 0.6.4's batch write
(``state_put`` with ``items``), which is one transaction."""

import asyncio
import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from langchain_core.embeddings import DeterministicFakeEmbedding
from langchain_core.messages import HumanMessage
from langchain_oliviadb import OliviaDBChatMessageHistory, OliviaDBVectorStore
from langchain_oliviadb._aio import AsyncStateClient
from oliviadb import OliviaDbClient, OliviaDbError


def refused(status, detail):
    return OliviaDbError.of(status, {"type": "about:blank", "title": "x", "detail": detail, "retryable": False})


class Store:
    """The state routes over a dict. A document or message whose text is ``boom`` is refused on write (a dropped
    connection, a 503); ``pause`` makes every write a suspension point, so concurrent coroutines interleave."""

    def __init__(self, pause=False, batch=False):
        self.batch = batch
        self.docs: dict[tuple[tuple[str, ...], str], object] = {}
        self.n = 0
        self.calls: list[str] = []
        self.pause = pause

    def _text(self, v):
        return json_text(v)

    def handle(self, path, body):
        self.calls.append(path)
        ns = tuple(body["namespace"])
        if path == "/v1/state/put" and "items" in body:
            if not self.batch:
                raise refused(422, "state_put: unknown argument `items`")
            return self.put_items(ns, body["items"])
        if path in ("/v1/state/put", "/v1/state/append") and "boom" in self._text(body["value"]):
            raise refused(503, "unavailable")
        if path == "/v1/state/put":
            self.docs[ns, body["key"]] = body["value"]
            return {"version": 1}
        if path == "/v1/state/append":
            self.n += 1
            key = f"{self.n:08}"
            self.docs[ns, key] = body["value"]
            return {"key": key, "version": 1}
        if path == "/v1/state/get":
            if (ns, body["key"]) not in self.docs:
                raise refused(404, "not found")
            return {"namespace": list(ns), "key": body["key"], "value": self.docs[ns, body["key"]], "version": 1}
        if path == "/v1/state/delete":
            return {"deleted": 1 if self.docs.pop((ns, body["key"]), None) is not None else 0}
        if path == "/v1/state/list":
            keys = sorted(k for (n, k) in self.docs if n == ns)
            return {"items": [{"key": k, "value": self.docs[ns, k], "version": 1} for k in keys], "next": None}
        raise AssertionError(path)


def _put_items(self, ns, items):
    """The batch write: every item or none (a refused item leaves the store as it was)."""
    before, n = dict(self.docs), self.n
    out = []
    try:
        for it in items:
            if "boom" in self._text(it["value"]):
                raise refused(503, "unavailable")
            if "key" in it:
                key = it["key"]
            else:
                self.n += 1
                key = f"{self.n:08}"
            self.docs[ns, key] = it["value"]
            out.append({"key": key, "version": 1})
    except OliviaDbError:
        self.docs, self.n = before, n
        raise
    return {"items": out}


Store.put_items = _put_items  # type: ignore[attr-defined]


def json_text(v):
    import json

    return json.dumps(v)


class SyncClient(OliviaDbClient):
    def __init__(self, store):
        super().__init__("http://127.0.0.1:1", api_key="k")
        self.store = store

    def _post(self, path, body):
        return self.store.handle(path, body)


def async_client(store):
    c = AsyncStateClient("http://127.0.0.1:1", api_key="k")

    async def post(path, body):
        if store.pause:
            await asyncio.sleep(0)
        return store.handle(path, body)

    c._post = post  # type: ignore[method-assign]
    return c


class VectorStoreBatch(unittest.TestCase):
    def setUp(self):
        self.store = Store()
        self.vs = OliviaDBVectorStore(SyncClient(self.store), DeterministicFakeEmbedding(size=8), namespace=("lc", "b"))

    def left(self):
        return sorted(k for (_, k) in self.store.docs)

    def test_a_document_over_the_limit_is_refused_before_anything_is_written(self):
        with self.assertRaises(ValueError) as e:
            self.vs.add_texts(["cat one", "cat " + "y" * 1_100_000, "cat three"], ids=["1", "2", "3"])
        self.assertIn("'2'", str(e.exception))
        self.assertEqual(self.store.calls, [])

    def test_a_failed_write_deletes_the_documents_this_call_stored(self):
        self.vs.add_texts(["old"], ids=["0"])
        with self.assertRaises(OliviaDbError):
            self.vs.add_texts(["one", "two", "boom"], ids=["1", "2", "3"])
        self.assertEqual(self.left(), ["0"])

    def test_a_failed_write_without_ids_leaves_nothing_of_the_call(self):
        with self.assertRaises(OliviaDbError):
            self.vs.add_texts(["one", "two", "boom"])
        self.assertEqual(self.left(), [])

    def test_a_good_batch_is_stored(self):
        self.assertEqual(self.vs.add_texts(["a", "b"], ids=["x", "y"]), ["x", "y"])
        self.assertEqual(self.left(), ["x", "y"])


class NewServerVectorStore(unittest.TestCase):
    def setUp(self):
        self.store = Store(batch=True)
        self.vs = OliviaDBVectorStore(SyncClient(self.store), DeterministicFakeEmbedding(size=8), namespace=("lc", "n"))

    def test_the_batch_is_one_request(self):
        self.assertEqual(self.vs.add_texts(["a", "b", "c"], ids=["x", "y", "z"]), ["x", "y", "z"])
        self.assertEqual(self.store.calls, ["/v1/state/put"])

    def test_a_failed_batch_leaves_everything_as_it_was_also_a_replaced_document(self):
        self.vs.add_texts(["old"], ids=["0"])
        with self.assertRaises(OliviaDbError):
            self.vs.add_texts(["new zero", "two", "boom"], ids=["0", "2", "3"])
        self.assertEqual(sorted(k for (_, k) in self.store.docs), ["0"])
        self.assertEqual(self.store.docs[("lc", "n"), "0"]["page_content"], "old")


class NewServerHistory(unittest.TestCase):
    def test_the_messages_are_one_request_in_order(self):
        store = Store(batch=True)
        h = OliviaDBChatMessageHistory(SyncClient(store), "s")
        h.add_messages([HumanMessage("1"), HumanMessage("2"), HumanMessage("3")])
        self.assertEqual(store.calls, ["/v1/state/put"])
        self.assertEqual([m.content for m in h.messages], ["1", "2", "3"])

    def test_a_failed_batch_stores_none_of_its_messages(self):
        store = Store(batch=True)
        h = OliviaDBChatMessageHistory(SyncClient(store), "s")
        h.add_messages([HumanMessage("kept")])
        with self.assertRaises(OliviaDbError):
            h.add_messages([HumanMessage("1"), HumanMessage("boom")])
        self.assertEqual([m.content for m in h.messages], ["kept"])
        self.assertNotIn("/v1/state/delete", store.calls)


class HistoryBatch(unittest.TestCase):
    def test_a_message_over_the_limit_is_refused_before_anything_is_written(self):
        store = Store()
        h = OliviaDBChatMessageHistory(SyncClient(store), "s")
        with self.assertRaises(ValueError):
            h.add_messages([HumanMessage("1"), HumanMessage("x" * 1_100_000), HumanMessage("3")])
        self.assertEqual(store.calls, [])

    def test_a_failed_write_deletes_the_messages_this_call_stored(self):
        store = Store()
        h = OliviaDBChatMessageHistory(SyncClient(store), "s")
        h.add_messages([HumanMessage("kept")])
        with self.assertRaises(OliviaDbError):
            h.add_messages([HumanMessage("1"), HumanMessage("2"), HumanMessage("boom")])
        self.assertEqual([m.content for m in h.messages], ["kept"])

    def test_the_batches_of_concurrent_calls_are_not_interleaved(self):
        store = Store(pause=True)
        h = OliviaDBChatMessageHistory(SyncClient(store), "s")
        shared = async_client(store)
        h._async.get = lambda: shared  # type: ignore[method-assign]

        async def run():
            await asyncio.gather(
                *[h.aadd_messages([HumanMessage(f"{i}-a"), HumanMessage(f"{i}-b")]) for i in range(10)]
            )
            return [m.content for m in await h.aget_messages()]

        got = asyncio.run(run())
        self.assertEqual(len(got), 20)
        self.assertEqual([got[i][0] for i in range(0, 20, 2)], [got[i + 1][0] for i in range(0, 20, 2)], got)
        self.assertEqual([got[i][-1] for i in range(0, 20, 2)], ["a"] * 10, got)


if __name__ == "__main__":
    unittest.main()
