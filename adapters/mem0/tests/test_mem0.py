# SPDX-License-Identifier: Apache-2.0
"""The store against a real oliviadb-server (OLIVIADB_SERVER_URL, OLIVIADB_API_KEY). The
reference is Mem0's default store, Qdrant (in memory): the same calls on both must give the same
results, through the `VectorStoreBase` interface and through `Memory`. Mem0 ships mock tests per
provider only, no conformance suite to run a new store through. No model is called: the embedder
and the LLM are fixed functions."""

import json
import math
import os
import subprocess
import sys
import tempfile
import textwrap
import unittest
import uuid
from pathlib import Path
from typing import Any, ClassVar

os.environ["MEM0_TELEMETRY"] = "False"
os.environ.setdefault("MEM0_DIR", tempfile.mkdtemp())

from mem0 import Memory
from mem0.vector_stores.qdrant import Qdrant
from oliviadb import OliviaDbClient
from oliviadb_mem0 import OliviaDBVectorStore, register, server_filter

URL = os.environ.get("OLIVIADB_SERVER_URL")
EXAMPLES = Path(__file__).resolve().parent.parent / "examples"
DIMS = 8


def vec(text: str) -> list[float]:
    """A fixed embedding: word counts hashed into DIMS slots (distinct texts, distinct scores)."""
    v = [0.01 * (i + 1) for i in range(DIMS)]
    for w in text.lower().split():
        v[sum(map(ord, w)) % DIMS] += 1.0 + len(w) / 10
    n = math.sqrt(sum(x * x for x in v))
    return [x / n for x in v]


class Embedder:
    class config:
        embedding_dims = DIMS

    def embed(self, text: str, memory_action: str | None = None) -> list[float]:
        return vec(text)

    def embed_batch(self, texts: list[str], memory_action: str = "add") -> list[list[float]]:
        return [vec(t) for t in texts]


class Llm:
    """Answers Mem0's extraction prompt with the facts given to the test."""

    facts: ClassVar[list[str]] = []

    def generate_response(self, messages: list[dict[str, str]], **kwargs: Any) -> str:
        return json.dumps({"memory": [{"id": str(i), "text": f} for i, f in enumerate(self.facts)]})


def client() -> OliviaDbClient:
    assert URL
    return OliviaDbClient(URL, api_key=os.environ["OLIVIADB_API_KEY"])


def ours(root: str, name: str = "mem0") -> OliviaDBVectorStore:
    return OliviaDBVectorStore(collection_name=name, client=client(), root=[root], embedding_model_dims=DIMS)


def qdrant(name: str = "mem0") -> Qdrant:
    from qdrant_client import QdrantClient

    return Qdrant(collection_name=name, embedding_model_dims=DIMS, client=QdrantClient(":memory:"))


POINTS = [
    ("peanut allergy is severe", {"user_id": "ann", "kind": "health", "n": 1, "note": "Severe case"}),
    ("hiking in the Alps every summer", {"user_id": "ann", "kind": "hobby", "n": 2, "note": "alps trips"}),
    ("owns a grey cat", {"user_id": "ann", "kind": "pet", "n": 3}),
    ("cat food brand is Acme", {"user_id": "bob", "kind": "pet", "n": 4, "note": "Acme"}),
    ("works night shifts", {"user_id": "bob", "kind": "work", "n": 5}),
]

FILTERS: list[dict[str, Any] | None] = [
    None,
    {"user_id": "ann"},
    {"user_id": "ann", "kind": "pet"},
    {"user_id": "nobody"},
    {"kind": {"eq": "pet"}},
    {"kind": {"ne": "pet"}},
    {"kind": {"in": ["pet", "work"]}},
    {"kind": {"nin": ["pet"]}},
    {"kind": ["hobby", "work"]},
    {"n": {"gt": 2}},
    {"n": {"gte": 2, "lt": 4}},
    {"note": {"contains": "Acme"}},
    {"note": "*"},
    {"note": {"ne": "Acme"}},
    {"note": {"nin": ["Acme"]}},
    {"note": {"eq": "Acme"}},
    {"note": {"icontains": "alps"}},
    {"NOT": [{"note": "Acme"}]},
    {"OR": [{"kind": "health"}, {"user_id": "bob"}]},
    {"AND": [{"user_id": "ann"}, {"n": {"lte": 2}}]},
    {"NOT": [{"kind": "pet"}, {"kind": "work"}]},
    {"$or": [{"n": {"lt": 2}}, {"n": {"gt": 4}}], "OR": [{"n": {"lt": 2}}, {"n": {"gt": 4}}]},
]


@unittest.skipUnless(URL, "OLIVIADB_SERVER_URL not set")
class StoreAgainstQdrant(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.ids = [str(uuid.UUID(int=i + 1)) for i in range(len(POINTS))]
        payloads = [{**p, "data": t, "text_lemmatized": t.lower()} for t, p in POINTS]
        cls.a, cls.b = ours(uuid.uuid4().hex), qdrant()
        for s in (cls.a, cls.b):
            s.insert([vec(t) for t, _ in POINTS], payloads, cls.ids)

    def test_search_order_scores_and_payloads(self) -> None:
        for f in FILTERS:
            for q in ("a cat", "severe peanut allergy"):
                got = self.a.search(q, vec(q), top_k=5, filters=f)
                want = self.b.search(q, vec(q), top_k=5, filters=f)
                self.assertEqual([p.id for p in got], [str(p.id) for p in want], (f, q))
                self.assertEqual([p.payload for p in got], [p.payload for p in want], (f, q))
                for g, w in zip(got, want, strict=True):
                    self.assertAlmostEqual(g.score, w.score, places=5)

    def test_list_and_top_k(self) -> None:
        for f in FILTERS:
            got = self.a.list(filters=f, top_k=10)[0]
            want = self.b.list(filters=f, top_k=10)[0]
            self.assertEqual(sorted(p.id for p in got), sorted(str(p.id) for p in want), f)
        self.assertEqual(len(self.a.list(top_k=2)[0]), 2)
        self.assertEqual(len(self.a.search("cat", vec("cat"), top_k=2)), 2)

    def test_keyword_search_finds_the_words(self) -> None:
        # BM25: the documents that hold a word of the query, the rarer words weighing more.
        got = self.a.keyword_search("peanut cat", top_k=5)
        self.assertEqual({p.id for p in got}, {self.ids[0], self.ids[2], self.ids[3]})
        self.assertEqual(got[0].id, self.ids[0])
        self.assertTrue(all(p.score > 0 for p in got))
        self.assertEqual([p.id for p in self.a.keyword_search("cat", filters={"user_id": "bob"})], [self.ids[3]])
        self.assertEqual(self.a.keyword_search("zebra"), [])

    def test_get_update_delete(self) -> None:
        a, b = ours(uuid.uuid4().hex), qdrant()
        i = str(uuid.uuid4())
        for s in (a, b):
            s.insert([vec("one")], [{"data": "one", "user_id": "u"}], [i])
            s.update(i, payload={"data": "two", "user_id": "u"})  # the vector stays
        self.assertEqual(a.get(i).payload, b.get(i).payload)
        for s in (a, b):
            self.assertAlmostEqual(s.search("one", vec("one"), top_k=1)[0].score, 1.0, places=5)
            s.update(i, vector=vec("three"))  # the payload stays
        self.assertEqual(a.get(i).payload, {"data": "two", "user_id": "u"})
        self.assertAlmostEqual(a.search("three", vec("three"), top_k=1)[0].score, 1.0, places=5)
        a.delete(i)
        self.assertIsNone(a.get(i))
        a.delete(i)  # deleting what is not there is not an error, as in Qdrant

    def test_collections_and_roots_are_apart(self) -> None:
        root = uuid.uuid4().hex
        x, e, other = ours(root), ours(root, "mem0_entities"), ours(uuid.uuid4().hex)
        x.insert([vec("x")], [{"data": "x"}], [str(uuid.uuid4())])
        self.assertEqual(e.list()[0], [])
        self.assertEqual(other.search("x", vec("x")), [])
        e.insert([vec("y")], [{"data": "y"}], [str(uuid.uuid4())])
        self.assertEqual(sorted(x.list_cols()), ["mem0", "mem0_entities"])
        e.reset()
        self.assertEqual((e.list()[0], len(x.list()[0])), ([], 1))

    def test_refusals(self) -> None:
        for bad in ({"a": {"like": "x"}}, {"a": {"gt": 1, "eq": 1}}, {"OR": {"a": 1}}):
            with self.assertRaises(ValueError):
                server_filter(bad)
        with self.assertRaises(ValueError):
            ours("r").insert([[1.0]], [{}], ["i"])


def memory(provider: str, config: dict[str, Any], history: str) -> Memory:
    register()
    m = Memory.from_config(
        {
            "vector_store": {"provider": provider, "config": config},
            "llm": {"provider": "openai", "config": {"api_key": "unused"}},
            "embedder": {"provider": "openai", "config": {"api_key": "unused", "embedding_dims": DIMS}},
            "history_db_path": history,
        }
    )
    m.embedding_model, m.llm = Embedder(), Llm()
    return m


def view(rows: list[dict[str, Any]]) -> list[tuple[Any, ...]]:
    return [(r["memory"], r.get("user_id"), r.get("metadata")) for r in rows]


@unittest.skipUnless(URL, "OLIVIADB_SERVER_URL not set")
class MemoryAgainstQdrant(unittest.TestCase):
    def setUp(self) -> None:
        d = tempfile.mkdtemp()
        self.root = uuid.uuid4().hex
        self.a = memory(
            "oliviadb",
            {"client": client(), "root": [self.root], "embedding_model_dims": DIMS},
            f"{d}/a.db",
        )
        self.b = memory("qdrant", {"embedding_model_dims": DIMS, "path": f"{d}/q"}, f"{d}/b.db")

    def both(self, call: str, *args: Any, **kw: Any) -> tuple[Any, Any]:
        return getattr(self.a, call)(*args, **kw), getattr(self.b, call)(*args, **kw)

    def assert_same_listing(self, **filters: str) -> None:
        a, b = self.both("get_all", filters=filters)
        self.assertEqual(sorted(view(a["results"]), key=repr), sorted(view(b["results"]), key=repr))

    def test_add_search_get_update_delete_history(self) -> None:
        for text, meta in POINTS:
            self.both("add", text, user_id=meta["user_id"], metadata={"kind": meta["kind"]}, infer=False)
        self.assert_same_listing(user_id="ann")
        a, b = self.both("search", "a grey cat", filters={"user_id": "ann"}, threshold=0.0)
        self.assertEqual(next(r["memory"] for r in a["results"]), "owns a grey cat")
        self.assertEqual({r["memory"] for r in a["results"]}, {r["memory"] for r in b["results"]})
        a, b = self.both("search", "cat", filters={"user_id": "ann", "kind": {"ne": "pet"}}, threshold=0.0)
        self.assertEqual({r["memory"] for r in a["results"]}, {r["memory"] for r in b["results"]})
        ia, ib = (
            next(r["id"] for r in m.get_all(filters={"user_id": "ann"})["results"] if "cat" in r["memory"])
            for m in (self.a, self.b)
        )
        self.a.update(ia, "owns two grey cats")
        self.b.update(ib, "owns two grey cats")
        self.assertEqual(self.a.get(ia)["memory"], "owns two grey cats")
        self.assertEqual(
            [(h["event"], h["old_memory"], h["new_memory"]) for h in self.a.history(ia)],
            [(h["event"], h["old_memory"], h["new_memory"]) for h in self.b.history(ib)],
        )
        self.a.delete(ia)
        self.b.delete(ib)
        self.assertIsNone(self.a.get(ia))
        self.assert_same_listing(user_id="ann")
        self.both("delete_all", user_id="ann")
        self.assert_same_listing(user_id="ann")
        self.assert_same_listing(user_id="bob")
        self.assertEqual(len(self.a.get_all(filters={"user_id": "bob"})["results"]), 2)

    def test_add_with_extraction(self) -> None:
        Llm.facts = ["Ann is allergic to peanuts", "Ann lives in Lyon"]
        a, b = self.both("add", [{"role": "user", "content": "I am Ann ..."}], user_id="ann")
        self.assertEqual(sorted(r["memory"] for r in a["results"]), sorted(r["memory"] for r in b["results"]))
        self.both("add", [{"role": "user", "content": "I am Ann ..."}], user_id="ann")  # the same facts again
        self.assert_same_listing(user_id="ann")

    def test_a_second_process_reads_and_changes_the_memories(self) -> None:
        self.a.add("owns a grey cat", user_id="ann", infer=False)
        code = textwrap.dedent(
            f"""
            import sys; sys.path[:0] = {[str(Path(__file__).parent)]!r}
            from test_mem0 import DIMS, client, memory
            m = memory("oliviadb", {{"client": client(), "root": [{self.root!r}], "embedding_model_dims": DIMS}},
                       {tempfile.mkdtemp() + "/h.db"!r})
            (row,) = m.get_all(filters={{"user_id": "ann"}})["results"]
            assert row["memory"] == "owns a grey cat", row
            m.update(row["id"], "owns a black cat")
            m.add("likes tea", user_id="ann", infer=False)
            """
        )
        subprocess.run([sys.executable, "-c", code], check=True, timeout=120)
        got = sorted(r["memory"] for r in self.a.get_all(filters={"user_id": "ann"})["results"])
        self.assertEqual(got, ["likes tea", "owns a black cat"])


if __name__ == "__main__":
    unittest.main()
