# SPDX-License-Identifier: Apache-2.0
"""LangChain `VectorStore` on OliviaDB agent state.

A document is one state document ``{"page_content": text, "metadata": {...}}`` under a namespace
(default ``["langchain", "vectors"]``) with the embedding stored as its vector; the document id is
its key. Search embeds the query with the store's `Embeddings` and ranks by cosine similarity in
OliviaDB (``/v1/state/search``). A ``filter`` is a dict over the metadata fields, run by the server
with the search: ``{"source": "a"}``, ``{"n": {"$gt": 1}}``, ``{"$or": [...]}`` (the operators of
``/v1/state/search``; each field name is looked up inside ``metadata``). The score returned by
``similarity_search_with_score`` is the cosine similarity (higher is closer), also the relevance score.
"""

from __future__ import annotations

import uuid
from collections.abc import Iterable, Sequence
from typing import Any

from langchain_core.documents import Document
from langchain_core.embeddings import Embeddings
from langchain_core.vectorstores import VectorStore
from oliviadb import OliviaDbClient

from ._aio import AsyncStates, SyncState, drive

_LOGIC = {"$and", "$or", "$not"}


def _field(name: str) -> str:
    return f"metadata.{name}"


def _server_filter(f: Any) -> Any:
    """A filter over metadata fields as a filter over the stored documents."""
    if isinstance(f, dict):
        out: dict[str, Any] = {}
        for k, v in f.items():
            if k in _LOGIC:
                out[k] = [_server_filter(x) for x in v] if isinstance(v, list) else _server_filter(v)
            else:
                out[_field(k)] = v
        return out
    return f


class OliviaDBVectorStore(VectorStore):
    """Documents and their embeddings in OliviaDB; search by vector with metadata filters."""

    def __init__(
        self,
        client: OliviaDbClient,
        embedding: Embeddings,
        *,
        namespace: Sequence[str] = ("langchain", "vectors"),
    ):
        self.c = client
        self._embedding = embedding
        self.namespace = list(namespace)
        self._sync = SyncState(client)
        self._async = AsyncStates(client)

    @property
    def embeddings(self) -> Embeddings:
        return self._embedding

    # ---- shared coroutines (io: SyncState or AsyncStateClient) ---------------------------------

    @staticmethod
    def _doc(it: dict[str, Any]) -> Document:
        v = it["value"]
        return Document(id=it["key"], page_content=v.get("page_content", ""), metadata=v.get("metadata") or {})

    async def _add(
        self,
        io: Any,
        texts: list[str],
        vectors: list[list[float]],
        metadatas: Sequence[dict[str, Any]] | None,
        ids: Sequence[str] | None,
    ) -> list[str]:
        out: list[str] = []
        for i, (text, vec) in enumerate(zip(texts, vectors, strict=True)):
            key = ids[i] if ids and ids[i] else uuid.uuid4().hex
            md = dict(metadatas[i]) if metadatas else {}
            await io.state_put(
                self.namespace,
                key,
                {"page_content": text, "metadata": md},
                index=["page_content"],
                vector=[float(x) for x in vec],
            )
            out.append(key)
        return out

    async def _search(
        self, io: Any, vector: list[float], k: int, flt: dict[str, Any] | None
    ) -> list[tuple[Document, float]]:
        items = await io.state_search_all(
            self.namespace, vector=vector, filter=_server_filter(flt) if flt else None, limit=k
        )
        return [(self._doc(i), float(i.get("score") or 0.0)) for i in items]

    async def _delete(self, io: Any, ids: Sequence[str] | None) -> bool:
        if ids is None:
            await io.state_delete(self.namespace, prefix=True)
            return True
        for i in ids:
            await io.state_delete(self.namespace, i)
        return True

    async def _get(self, io: Any, ids: Sequence[str]) -> list[Document]:
        out = []
        for i in ids:
            it = await io.state_get(self.namespace, i)
            if it is not None:
                out.append(self._doc(it))
        return out

    # ---- VectorStore: synchronous ----------------------------------------------------------------

    def add_texts(
        self,
        texts: Iterable[str],
        metadatas: list[dict[str, Any]] | None = None,
        *,
        ids: list[str] | None = None,
        **kwargs: Any,
    ) -> list[str]:
        ts = list(texts)
        if not ts:
            return []
        return drive(self._add(self._sync, ts, self._embedding.embed_documents(ts), metadatas, ids))

    def similarity_search_with_score(
        self, query: str, k: int = 4, filter: dict[str, Any] | None = None, **kwargs: Any
    ) -> list[tuple[Document, float]]:
        return drive(self._search(self._sync, self._embedding.embed_query(query), k, filter))

    def similarity_search_with_score_by_vector(
        self, embedding: list[float], k: int = 4, filter: dict[str, Any] | None = None, **kwargs: Any
    ) -> list[tuple[Document, float]]:
        return drive(self._search(self._sync, embedding, k, filter))

    def similarity_search(
        self, query: str, k: int = 4, filter: dict[str, Any] | None = None, **kwargs: Any
    ) -> list[Document]:
        return [d for d, _ in self.similarity_search_with_score(query, k, filter)]

    def similarity_search_by_vector(
        self, embedding: list[float], k: int = 4, filter: dict[str, Any] | None = None, **kwargs: Any
    ) -> list[Document]:
        return [d for d, _ in self.similarity_search_with_score_by_vector(embedding, k, filter)]

    def delete(self, ids: list[str] | None = None, **kwargs: Any) -> bool | None:
        """Deletes the documents with these ids (missing ones are ignored); with no ids, every
        document of the store's namespace."""
        return drive(self._delete(self._sync, ids))

    def get_by_ids(self, ids: Sequence[str], /) -> list[Document]:
        return drive(self._get(self._sync, ids))

    def _select_relevance_score_fn(self) -> Any:
        return lambda score: score  # a cosine similarity is already a relevance score

    @classmethod
    def from_texts(
        cls,
        texts: list[str],
        embedding: Embeddings,
        metadatas: list[dict[str, Any]] | None = None,
        *,
        ids: list[str] | None = None,
        client: OliviaDbClient | None = None,
        namespace: Sequence[str] = ("langchain", "vectors"),
        **kwargs: Any,
    ) -> OliviaDBVectorStore:
        if client is None:
            raise ValueError("from_texts needs client=OliviaDbClient(...)")
        store = cls(client, embedding, namespace=namespace)
        store.add_texts(texts, metadatas, ids=ids)
        return store

    # ---- asynchronous: the same coroutines on the httpx client, no thread per call ------------------

    async def aadd_texts(
        self,
        texts: Iterable[str],
        metadatas: list[dict[str, Any]] | None = None,
        *,
        ids: list[str] | None = None,
        **kwargs: Any,
    ) -> list[str]:
        ts = list(texts)
        if not ts:
            return []
        return await self._add(self._async.get(), ts, await self._embedding.aembed_documents(ts), metadatas, ids)

    async def asimilarity_search_with_score(
        self, query: str, k: int = 4, filter: dict[str, Any] | None = None, **kwargs: Any
    ) -> list[tuple[Document, float]]:
        return await self._search(self._async.get(), await self._embedding.aembed_query(query), k, filter)

    async def asimilarity_search_with_score_by_vector(
        self, embedding: list[float], k: int = 4, filter: dict[str, Any] | None = None, **kwargs: Any
    ) -> list[tuple[Document, float]]:
        return await self._search(self._async.get(), embedding, k, filter)

    async def asimilarity_search(
        self, query: str, k: int = 4, filter: dict[str, Any] | None = None, **kwargs: Any
    ) -> list[Document]:
        return [d for d, _ in await self.asimilarity_search_with_score(query, k, filter)]

    async def asimilarity_search_by_vector(
        self, embedding: list[float], k: int = 4, filter: dict[str, Any] | None = None, **kwargs: Any
    ) -> list[Document]:
        return [d for d, _ in await self.asimilarity_search_with_score_by_vector(embedding, k, filter)]

    async def adelete(self, ids: list[str] | None = None, **kwargs: Any) -> bool | None:
        return await self._delete(self._async.get(), ids)

    async def aget_by_ids(self, ids: Sequence[str], /) -> list[Document]:
        return await self._get(self._async.get(), ids)

    @classmethod
    async def afrom_texts(
        cls,
        texts: list[str],
        embedding: Embeddings,
        metadatas: list[dict[str, Any]] | None = None,
        *,
        ids: list[str] | None = None,
        client: OliviaDbClient | None = None,
        namespace: Sequence[str] = ("langchain", "vectors"),
        **kwargs: Any,
    ) -> OliviaDBVectorStore:
        if client is None:
            raise ValueError("afrom_texts needs client=OliviaDbClient(...)")
        store = cls(client, embedding, namespace=namespace)
        await store.aadd_texts(texts, metadatas, ids=ids)
        return store
