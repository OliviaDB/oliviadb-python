# SPDX-License-Identifier: Apache-2.0
"""The retrievers, serialization, pipelines and a second process, against a real oliviadb-server
(OLIVIADB_SERVER_URL, OLIVIADB_API_KEY). Rankings are of vectors chosen so that the order is known
(cosine of axis-aligned vectors), and the filter policy and serialization are the framework's own
(`apply_filter_policy`, `Pipeline.dumps`/`loads`)."""

import os
import subprocess
import sys
import textwrap
import uuid
from pathlib import Path

import pytest
from haystack import Document, Pipeline
from haystack.components.retrievers.in_memory import InMemoryEmbeddingRetriever
from haystack.document_stores.errors import DocumentStoreError
from haystack.document_stores.in_memory import InMemoryDocumentStore
from haystack.document_stores.types import DuplicatePolicy, FilterPolicy
from haystack.utils import Secret
from oliviadb import OliviaDbClient
from oliviadb_haystack import OliviaDBBM25Retriever, OliviaDBDocumentStore, OliviaDBEmbeddingRetriever

URL = os.environ.get("OLIVIADB_SERVER_URL")
pytestmark = pytest.mark.skipif(not URL, reason="OLIVIADB_SERVER_URL not set")
EXAMPLES = Path(__file__).resolve().parent.parent / "examples"
SRC = Path(__file__).resolve().parent.parent / "src"


def store(root: tuple[str, ...] | None = None, **kw: object) -> OliviaDBDocumentStore:
    assert URL
    c = OliviaDbClient(URL, api_key=os.environ["OLIVIADB_API_KEY"])
    return OliviaDBDocumentStore(client=c, root=root or ("hs-r", uuid.uuid4().hex), **kw)  # type: ignore[arg-type]


@pytest.fixture
def topics() -> OliviaDBDocumentStore:
    s = store()
    s.write_documents(
        [
            Document(id="a", content="hiking in the Alps", meta={"kind": "hobby", "n": 1}, embedding=[1.0, 0.0, 0.0]),
            Document(id="b", content="peanut allergy", meta={"kind": "health", "n": 2}, embedding=[0.0, 1.0, 0.0]),
            Document(id="c", content="my cat", meta={"kind": "pet", "n": 3}, embedding=[0.0, 0.0, 1.0]),
            Document(id="d", content="a cat in the Alps", meta={"kind": "pet", "n": 4}, embedding=[1.0, 0.0, 1.0]),
            Document(id="e", content="no embedding at all", meta={"kind": "pet", "n": 5}),
        ]
    )
    return s


def test_embedding_retrieval_ranks_by_cosine(topics: OliviaDBDocumentStore) -> None:
    got = OliviaDBEmbeddingRetriever(topics, top_k=3).run(query_embedding=[1.0, 0.0, 0.0])["documents"]
    assert [d.id for d in got][:2] == ["a", "d"]  # b and c are at cosine 0, in either order after them
    assert got[0].score == pytest.approx(1.0, abs=1e-4)  # cosine of a vector with itself
    assert got[1].score == pytest.approx(2**-0.5, abs=1e-4)  # 1/sqrt(2): (1,0,1) against (1,0,0)
    assert all(d.embedding is None for d in got)


def test_scale_score_and_return_embedding(topics: OliviaDBDocumentStore) -> None:
    r = OliviaDBEmbeddingRetriever(topics, top_k=1, scale_score=True, return_embedding=True)
    (d,) = r.run(query_embedding=[0.0, 0.0, -1.0])["documents"]  # the opposite of c: cosine -1 scales to 0
    assert d.id != "c"
    (d,) = r.run(query_embedding=[0.0, 0.0, 1.0])["documents"]
    assert d.id == "c" and d.score == pytest.approx(1.0, abs=1e-4) and d.embedding == [0.0, 0.0, 1.0]


def test_filters_are_applied_before_top_k_and_the_policy_is_the_frameworks(topics: OliviaDBDocumentStore) -> None:
    # Reference: the framework's own in-memory store and retriever on the same documents, same policy.
    ref = InMemoryDocumentStore()
    ref.write_documents(topics.filter_documents())
    pets = {"field": "meta.kind", "operator": "==", "value": "pet"}
    health = {"field": "meta.kind", "operator": "==", "value": "health"}
    for policy in (FilterPolicy.REPLACE, FilterPolicy.MERGE):
        for init, run in ((pets, None), (pets, health), (None, health)):
            ours = OliviaDBEmbeddingRetriever(topics, filters=init, top_k=5, filter_policy=policy)
            theirs = InMemoryEmbeddingRetriever(ref, filters=init, top_k=5, filter_policy=policy)
            q = [1.0, 0.0, 0.0]
            got = [d.id for d in ours.run(query_embedding=q, filters=run)["documents"]]
            want = [d.id for d in theirs.run(query_embedding=q, filters=run)["documents"]]
            assert sorted(got) == sorted(want), (policy, init, run, got, want)  # top_k covers every match
    # "a" is the nearest of everything, but not a pet: the nearest pet is d
    assert [
        d.id
        for d in OliviaDBEmbeddingRetriever(topics, filters=pets, top_k=1).run(query_embedding=[1.0, 0.0, 0.0])[
            "documents"
        ]
    ] == ["d"]


def test_retrieval_refusals(topics: OliviaDBDocumentStore) -> None:
    with pytest.raises(DocumentStoreError, match="embedding size"):
        topics.embedding_retrieval([0.1, 0.2], top_k=1)
    with pytest.raises(ValueError):
        topics.embedding_retrieval([], top_k=1)
    with pytest.raises(ValueError):
        OliviaDBEmbeddingRetriever(topics, top_k=0)
    with pytest.raises(TypeError):
        OliviaDBEmbeddingRetriever(object())  # type: ignore[arg-type]
    assert store().embedding_retrieval([0.1], top_k=3) == []  # nothing has an embedding


def test_an_overwrite_with_another_embedding_length_moves_the_vector(topics: OliviaDBDocumentStore) -> None:
    topics.write_documents(
        [Document(id="a", content="now longer", embedding=[1.0, 0.0, 0.0, 0.0])], DuplicatePolicy.OVERWRITE
    )
    assert [d.id for d in topics.embedding_retrieval([1.0, 0.0, 0.0, 0.0], top_k=5)] == ["a"]
    assert "a" not in [d.id for d in topics.embedding_retrieval([1.0, 0.0, 0.0], top_k=5)]
    topics.write_documents([Document(id="a", content="no embedding now")], DuplicatePolicy.OVERWRITE)
    with pytest.raises(DocumentStoreError):  # no document of that length is left
        topics.embedding_retrieval([1.0, 0.0, 0.0, 0.0], top_k=5)
    topics.delete_documents(["b"])
    assert "b" not in [d.id for d in topics.embedding_retrieval([0.0, 1.0, 0.0], top_k=5)]


def test_embeddings_come_back_exactly() -> None:
    s = store()
    v = [0.9572141774969437, 0.43517563068985243, 0.19515351572949402]
    s.write_documents([Document(id="x", content="x", embedding=v, score=0.5)])
    (d,) = s.filter_documents()
    assert d.embedding == v


def test_bm25_retrieval(topics: OliviaDBDocumentStore) -> None:
    r = OliviaDBBM25Retriever(topics, top_k=5)
    assert [d.id for d in r.run(query="peanut")["documents"]] == ["b"]
    got = r.run(query="alps")["documents"]
    assert {d.id for d in got} == {"a", "d"} and all(d.score and d.score > 0 for d in got)
    pets = {"field": "meta.kind", "operator": "==", "value": "pet"}
    assert [d.id for d in r.run(query="alps", filters=pets)["documents"]] == ["d"]
    assert r.run(query="zebra")["documents"] == []
    with pytest.raises(ValueError):
        topics.bm25_retrieval("")


def test_indexes_and_roots_are_separate() -> None:
    root = ("hs-r", uuid.uuid4().hex)
    a, b, other = store(root, index="a"), store(root, index="b"), store()
    a.write_documents([Document(id="1", content="alpha", embedding=[1.0, 0.0])])
    assert (b.count_documents(), other.count_documents()) == (0, 0)
    assert b.embedding_retrieval([1.0, 0.0], top_k=1) == []
    a.delete_all_documents()
    assert a.count_documents() == 0 and a.embedding_retrieval([1.0, 0.0], top_k=1) == []


def test_serialization_and_a_yaml_pipeline_round_trip(topics: OliviaDBDocumentStore) -> None:
    assert URL
    s = OliviaDBDocumentStore(url=URL, api_key=Secret.from_env_var("OLIVIADB_API_KEY"), index="x", root=("hs-r", "y"))
    again = OliviaDBDocumentStore.from_dict(s.to_dict())
    assert (again.index, again.root) == ("x", ["hs-r", "y"])
    with pytest.raises(ValueError, match="cannot be serialized"):
        topics.to_dict()
    p = Pipeline()
    p.add_component(
        "retriever", OliviaDBEmbeddingRetriever(s, filters={"field": "meta.n", "operator": ">", "value": 1}, top_k=4)
    )
    loaded = Pipeline.loads(p.dumps(), allowed_modules=["oliviadb_haystack"])  # haystack 3.x: modules are opt-in
    r = loaded.get_component("retriever")
    assert (
        isinstance(r, OliviaDBEmbeddingRetriever)
        and r.top_k == 4
        and r.filters == {"field": "meta.n", "operator": ">", "value": 1}
    )
    assert r.document_store.index == "x"


def test_invalid_input_is_refused_by_name() -> None:
    s = store()
    with pytest.raises(ValueError, match="not JSON"):
        s.write_documents([Document(content="x", meta={"when": object()})])
    with pytest.raises(ValueError):
        s.filter_documents({"field": "meta.x"})  # neither a comparison nor a logic condition
    with pytest.raises(ValueError):
        OliviaDBDocumentStore()
    assert s.count_documents() == 0


def test_a_document_over_a_page_and_a_blob() -> None:
    from haystack.dataclasses import ByteStream, SparseEmbedding

    s = store()
    docs = [Document(id=f"d{i:04d}", content=f"doc {i}", meta={"i": i}) for i in range(2300)]
    assert s.write_documents(docs, DuplicatePolicy.OVERWRITE) == 2300
    assert s.count_documents() == 2300
    assert [d.id for d in s.filter_documents({"field": "meta.i", "operator": ">=", "value": 2295})] == [
        f"d{i:04d}" for i in range(2295, 2300)
    ]
    b = Document(
        id="blob",
        blob=ByteStream(data=b"\x00\xffbytes", mime_type="image/png", meta={"k": 1}),
        sparse_embedding=SparseEmbedding([1, 5], [0.1, 0.30000000000000004]),
    )
    s.write_documents([b])
    assert s.filter_documents({"field": "id", "operator": "==", "value": "blob"}) == [b]


def test_resumed_in_a_fresh_process() -> None:
    # A second Python process indexes with the example's pipeline; this process queries what it wrote.
    root = ("hs-fresh", uuid.uuid4().hex)
    script = textwrap.dedent(
        """
        import os, sys
        sys.path.insert(0, sys.argv[1]); sys.path.insert(0, sys.argv[2])
        import pipeline
        from haystack import Document
        s = pipeline.store("fresh")
        s.root = sys.argv[3].split("/"); s.ns = [*s.root, "fresh", "docs"]; s._vectors = [*s.root, "fresh", "vectors"]
        pipeline.indexing(s).run({"embedder": {"documents": [Document(id="a", content="Hiking in the Alps"),
                                                              Document(id="c", content="My cat in the Alps")]}})
        """
    )
    r = subprocess.run(
        [sys.executable, "-c", script, str(EXAMPLES), str(SRC), "/".join(root)],
        capture_output=True,
        text=True,
        timeout=180,
    )
    assert r.returncode == 0, r.stderr
    sys.path.insert(0, str(EXAMPLES))
    import pipeline

    s = pipeline.store("fresh")
    s.root = list(root)
    s.ns, s._vectors = [*root, "fresh", "docs"], [*root, "fresh", "vectors"]
    got = pipeline.querying(s).run({"embedder": {"text": "cat"}})["retriever"]["documents"]
    assert [d.id for d in got] == ["c", "a"]  # the cat document is the nearer one
