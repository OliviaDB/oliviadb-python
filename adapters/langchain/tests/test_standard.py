# SPDX-License-Identifier: Apache-2.0
"""langchain-tests' standard vector store suite, and the store's and the history's own behaviour, against a
real oliviadb-server (OLIVIADB_SERVER_URL, OLIVIADB_API_KEY)."""

import asyncio
import os
import uuid
from collections.abc import Generator

import pytest
from langchain_core.documents import Document
from langchain_core.embeddings import DeterministicFakeEmbedding, Embeddings
from langchain_core.messages import AIMessage, HumanMessage, SystemMessage
from langchain_oliviadb import OliviaDBChatMessageHistory, OliviaDBVectorStore
from langchain_tests.integration_tests import VectorStoreIntegrationTests
from oliviadb import OliviaDbClient

URL = os.environ.get("OLIVIADB_SERVER_URL")
pytestmark = pytest.mark.skipif(not URL, reason="OLIVIADB_SERVER_URL not set")


def client() -> OliviaDbClient:
    assert URL
    return OliviaDbClient(URL, api_key=os.environ["OLIVIADB_API_KEY"])


class TestOliviaDBStandard(VectorStoreIntegrationTests):
    @pytest.fixture()
    def vectorstore(self) -> Generator[OliviaDBVectorStore, None, None]:  # type: ignore[override]
        store = OliviaDBVectorStore(client(), self.get_embeddings(), namespace=("lctests", uuid.uuid4().hex))
        yield store
        store.delete()


class Topics(Embeddings):
    """One axis per word: the ranking is known without a model."""

    words = ("alps", "peanut", "cat")

    def embed_documents(self, texts: list[str]) -> list[list[float]]:
        return [self.embed_query(t) for t in texts]

    def embed_query(self, text: str) -> list[float]:
        v = [float(w in text.lower()) for w in self.words]
        return v if any(v) else [0.01, 0.01, 0.01]


@pytest.fixture()
def topics() -> Generator[OliviaDBVectorStore, None, None]:
    s = OliviaDBVectorStore(client(), Topics(), namespace=("lctopics", uuid.uuid4().hex))
    s.add_texts(
        ["hiking in the Alps", "peanut allergy", "my cat", "a cat in the Alps"],
        [{"kind": "hobby", "n": 1}, {"kind": "health", "n": 2}, {"kind": "pet", "n": 3}, {"kind": "pet", "n": 4}],
        ids=["a", "b", "c", "d"],
    )
    yield s
    s.delete()


def test_ranked_by_cosine_with_scores(topics: OliviaDBVectorStore) -> None:
    hits = topics.similarity_search_with_score("cat", k=2)
    assert [d.id for d, _ in hits] == ["c", "d"] or [d.id for d, _ in hits] == ["d", "c"]
    assert hits[0][1] >= hits[1][1] > 0
    assert hits[0][0].metadata["kind"] == "pet"
    rel = topics.similarity_search_with_relevance_scores("alps", k=1)
    assert rel[0][0].page_content == "hiking in the Alps" and rel[0][1] > 0.9


def test_filter_is_applied_with_the_search_not_after(topics: OliviaDBVectorStore) -> None:
    # The nearest to "alps" are a and d; with the filter on kind=pet only d qualifies, and k=2 still
    # returns what the filter allows (a post-filter on the top 1 would return nothing).
    assert [d.id for d in topics.similarity_search("alps", k=1, filter={"kind": "pet"})] == ["d"]
    assert {d.id for d in topics.similarity_search("alps", k=4, filter={"n": {"$gt": 2}})} == {"c", "d"}
    assert {d.id for d in topics.similarity_search("alps", k=4, filter={"$or": [{"kind": "health"}, {"n": 1}]})} == {
        "a",
        "b",
    }
    assert topics.similarity_search("alps", k=4, filter={"kind": "none"}) == []


def test_async_without_a_thread(topics: OliviaDBVectorStore) -> None:
    from unittest import mock

    async def go() -> None:
        with mock.patch("asyncio.to_thread", side_effect=AssertionError("to_thread")):
            ids = await topics.aadd_texts(["peanut butter"], [{"kind": "food"}], ids=["e"])
            assert ids == ["e"]
            hits = await topics.asimilarity_search("peanut", k=1, filter={"kind": "food"})
            assert [d.id for d in hits] == ["e"]
            assert [d.id for d in await topics.aget_by_ids(["e", "zz"])] == ["e"]
            await topics.adelete(["e"])
            assert await topics.aget_by_ids(["e"]) == []

    asyncio.run(go())


def test_from_texts_and_document_roundtrip() -> None:
    emb = DeterministicFakeEmbedding(size=8)
    ns = ("lcfrom", uuid.uuid4().hex)
    s = OliviaDBVectorStore.from_texts(["x", "y"], emb, [{"a": 1}, {"a": 2}], client=client(), namespace=ns)
    d = s.similarity_search("x", k=1)[0]
    assert isinstance(d, Document) and d.page_content == "x" and d.metadata == {"a": 1} and d.id
    s.delete()


class TestHistory:
    def setup_method(self) -> None:
        self.root = ("lchist", uuid.uuid4().hex)

    def h(self, session: str = "s1") -> OliviaDBChatMessageHistory:
        return OliviaDBChatMessageHistory(client(), session, root=self.root)

    def test_messages_in_order_and_sessions_apart(self) -> None:
        a, b = self.h("a"), self.h("b")
        a.add_user_message("hi")
        a.add_messages([AIMessage("hello", id="m2"), SystemMessage("be brief")])
        b.add_message(HumanMessage("other"))
        got = a.messages
        assert [type(m).__name__ for m in got] == ["HumanMessage", "AIMessage", "SystemMessage"]
        assert [m.content for m in got] == ["hi", "hello", "be brief"]
        assert got[1].id == "m2"
        assert [m.content for m in self.h("b").messages] == ["other"]  # a new object reads the stored session
        a.clear()
        assert a.messages == [] and len(b.messages) == 1

    def test_async(self) -> None:
        from unittest import mock

        async def go() -> None:
            h = self.h("x")
            with mock.patch("asyncio.to_thread", side_effect=AssertionError("to_thread")):
                await h.aadd_messages([HumanMessage("1"), AIMessage("2")])
                assert [m.content for m in await h.aget_messages()] == ["1", "2"]
                await h.aclear()
                assert await h.aget_messages() == []

        asyncio.run(go())

    def test_empty_session_id_is_refused(self) -> None:
        with pytest.raises(ValueError):
            OliviaDBChatMessageHistory(client(), "")
