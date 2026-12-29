# SPDX-License-Identifier: Apache-2.0
"""LangChain `VectorStore` on OliviaDB agent state.

A document is one state document ``{"page_content": text, "metadata": {...}}`` under a namespace
(default ``["langchain", "vectors"]``) with the embedding stored as its vector; the document id is
its key. Search embeds the query with the store's `Embeddings` and ranks by cosine similarity in
OliviaDB (``/v1/state/search``). A ``filter`` is a dict over the metadata fields, run by the server
with the search: ``{"source": "a"}``, ``{"n": {"$gt": 1}}``, ``{"$or": [...]}`` (the operators of
``/v1/state/search``; each field name is looked up inside ``metadata``). The score returned by
``similarity_search_with_score`` is the cosine similarity (higher is closer, -1 to 1); the relevance score
of ``similarity_search_with_relevance_scores`` maps it to 0 to 1 as ``(1 + cosine) / 2``.
``max_marginal_relevance_search`` takes ``fetch_k`` nearest candidates from the server and embeds their text
again with the store's `Embeddings` (the server does not return stored vectors), then selects with
langchain-core's ``maximal_marginal_relevance``.
"""

from __future__ import annotations

import contextlib
import json
import math
import uuid
from collections.abc import Iterable, Sequence
from typing import Any

from langchain_core.documents import Document
from langchain_core.embeddings import Embeddings
from langchain_core.vectorstores import VectorStore
from langchain_core.vectorstores.utils import maximal_marginal_relevance
from oliviadb import OliviaDbClient, OliviaDbError

from ._aio import AsyncStates, SyncState, check_body_size, drive, no_batch_write

_LOGIC = {"$and", "$or", "$not"}


def np_array(v: Sequence[float]) -> Any:
    """Internal: convert a sequence of floats to a NumPy array for MMR selection."""
    import numpy as np  # langchain-core's maximal_marginal_relevance works on numpy arrays

    return np.array(v, dtype=float)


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


def _check_inputs(texts: list[str], metadatas: Sequence[dict[str, Any]] | None, ids: Sequence[str] | None) -> None:
    """The refusals of langchain-core's InMemoryVectorStore for lists of different lengths, and the checks
    the server would make later (a key without the control bytes 0 and 1), before any request."""
    if metadatas is not None and len(metadatas) != len(texts):
        raise ValueError(
            "The number of metadatas must match the number of texts. "
            f"Got {len(metadatas)} metadatas and {len(texts)} texts."
        )
    if ids is not None and len(ids) != len(texts):
        raise ValueError(
            f"The number of ids must match the number of texts. Got {len(ids)} ids and {len(texts)} texts."
        )
    for i in ids or ():
        if isinstance(i, str) and ("\x00" in i or "\x01" in i):
            raise ValueError(f"id must be a string without NUL and U+0001, got {i!r}")
    for n, md in enumerate(metadatas or ()):
        try:
            json.dumps(md, allow_nan=False)
        except (TypeError, ValueError) as e:
            raise ValueError(
                f"metadata of text {n} is not JSON (strings, numbers, booleans, null, lists, dicts): {e}"
            ) from e


def _check_vector(v: Sequence[float]) -> list[float]:
    out = [float(x) for x in v]
    if not all(math.isfinite(x) for x in out):
        raise ValueError("a vector must hold finite numbers (no NaN or infinity)")
    return out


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
        """The ``Embeddings`` instance used to embed stored documents and queries."""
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
        # One transaction on a server of 0.6.4 or later (OliviaDB/oliviadb#550). Every document is checked
        # against the server's body limit first. An earlier server has no batch write: the fallback below
        # deletes the documents of this call that did not exist before when a write fails; a document
        # that this call replaced (an id that was already stored) is not restored there.
        items: list[tuple[str, dict[str, Any], list[float]]] = []
        for i, (text, vec) in enumerate(zip(texts, vectors, strict=True)):
            key = ids[i] if ids and ids[i] else uuid.uuid4().hex
            md = dict(metadatas[i]) if metadatas else {}
            doc = {"page_content": text, "metadata": md}
            vector = _check_vector(vec)
            check_body_size(f"document {key!r} of the batch", doc, vector)
            items.append((key, doc, vector))
        try:
            done = await io.state_put_many(
                self.namespace, [{"key": k, "value": d, "index": ["page_content"], "vector": v} for k, d, v in items]
            )
            return [r["key"] for r in done]
        except OliviaDbError as e:
            if not no_batch_write(e):
                raise
        # A server of an earlier release has no batch write: the client-side version below.
        given = {ids[i] for i in range(len(items)) if ids and ids[i]}
        existing = {k for k in given if await io.state_get(self.namespace, k) is not None}
        out: list[str] = []
        try:
            for key, doc, vector in items:
                await io.state_put(self.namespace, key, doc, index=["page_content"], vector=vector)
                out.append(key)
        except BaseException:
            for key in out:
                if key not in existing:
                    with contextlib.suppress(Exception):  # the original error is the one to report
                        await io.state_delete(self.namespace, key)
            raise
        return out

    async def _search(
        self, io: Any, vector: list[float], k: int, flt: dict[str, Any] | None
    ) -> list[tuple[Document, float]]:
        items = await io.state_search_all(
            self.namespace,
            vector=_check_vector(vector),
            filter=_server_filter(flt) if flt else None,
            limit=k,
            exact=True,
        )
        return [(self._doc(i), float(i.get("score") or 0.0)) for i in items]

    async def _delete(self, io: Any, ids: Sequence[str] | None) -> bool:
        if ids is None:
            await io.state_clear(self.namespace)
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
        """Embed ``texts`` and store them with optional ``metadatas`` and ``ids``.

        Returns the stored document ids. Raises ``ValueError`` on mismatched lengths, non-JSON
        metadata, control characters in ids, or non-finite embeddings.
        """
        ts = list(texts)
        _check_inputs(ts, metadatas, ids)
        if not ts:
            return []
        return drive(self._add(self._sync, ts, self._embedding.embed_documents(ts), metadatas, ids))

    def similarity_search_with_score(
        self, query: str, k: int = 4, filter: dict[str, Any] | None = None, **kwargs: Any
    ) -> list[tuple[Document, float]]:
        """Return up to ``k`` (default ``4``) documents closest to ``query`` with cosine similarity
        scores in ``[-1, 1]``."""
        return drive(self._search(self._sync, self._embedding.embed_query(query), k, filter))

    def similarity_search_with_score_by_vector(
        self, embedding: list[float], k: int = 4, filter: dict[str, Any] | None = None, **kwargs: Any
    ) -> list[tuple[Document, float]]:
        """Return up to ``k`` (default ``4``) documents closest to ``embedding`` with cosine
        similarity scores in ``[-1, 1]``."""
        return drive(self._search(self._sync, embedding, k, filter))

    def similarity_search(
        self, query: str, k: int = 4, filter: dict[str, Any] | None = None, **kwargs: Any
    ) -> list[Document]:
        """Return up to ``k`` (default ``4``) documents closest to ``query``."""
        return [d for d, _ in self.similarity_search_with_score(query, k, filter)]

    def similarity_search_by_vector(
        self, embedding: list[float], k: int = 4, filter: dict[str, Any] | None = None, **kwargs: Any
    ) -> list[Document]:
        """Return up to ``k`` (default ``4``) documents closest to ``embedding``."""
        return [d for d, _ in self.similarity_search_with_score_by_vector(embedding, k, filter)]

    def delete(self, ids: list[str] | None = None, **kwargs: Any) -> bool | None:
        """Deletes the documents with these ids (missing ones are ignored); with no ids, every
        document of the store's namespace."""
        return drive(self._delete(self._sync, ids))

    def get_by_ids(self, ids: Sequence[str], /) -> list[Document]:
        """Fetch stored documents matching ``ids`` (missing ids are omitted)."""
        return drive(self._get(self._sync, ids))

    def _select_relevance_score_fn(self) -> Any:
        # A cosine similarity runs from -1 to 1; a relevance score from 0 to 1 (LangChain warns otherwise).
        return lambda score: min(1.0, max(0.0, (1.0 + score) / 2.0))

    # ---- maximal marginal relevance ----------------------------------------------------------------

    def _mmr(
        self,
        query_vec: list[float],
        hits: list[tuple[Document, float]],
        doc_vecs: list[list[float]],
        k: int,
        lam: float,
    ) -> list[Document]:
        picked = maximal_marginal_relevance(np_array(query_vec), [np_array(v) for v in doc_vecs], lambda_mult=lam, k=k)
        return [hits[i][0] for i in picked]

    def max_marginal_relevance_search_by_vector(
        self,
        embedding: list[float],
        k: int = 4,
        fetch_k: int = 20,
        lambda_mult: float = 0.5,
        filter: dict[str, Any] | None = None,
        **kwargs: Any,
    ) -> list[Document]:
        """Select ``k`` (default ``4``) diverse documents from ``fetch_k`` (default ``20``) nearest
        neighbors of ``embedding`` using maximal marginal relevance (``lambda_mult``, default ``0.5``)."""
        hits = self.similarity_search_with_score_by_vector(embedding, max(k, fetch_k), filter)
        if not hits:
            return []
        vecs = self._embedding.embed_documents([d.page_content for d, _ in hits])
        return self._mmr(embedding, hits, vecs, k, lambda_mult)

    def max_marginal_relevance_search(
        self,
        query: str,
        k: int = 4,
        fetch_k: int = 20,
        lambda_mult: float = 0.5,
        filter: dict[str, Any] | None = None,
        **kwargs: Any,
    ) -> list[Document]:
        """Embed ``query`` and run :meth:`max_marginal_relevance_search_by_vector`."""
        return self.max_marginal_relevance_search_by_vector(
            self._embedding.embed_query(query), k, fetch_k, lambda_mult, filter
        )

    async def amax_marginal_relevance_search_by_vector(
        self,
        embedding: list[float],
        k: int = 4,
        fetch_k: int = 20,
        lambda_mult: float = 0.5,
        filter: dict[str, Any] | None = None,
        **kwargs: Any,
    ) -> list[Document]:
        """Async equivalent of :meth:`max_marginal_relevance_search_by_vector`."""
        hits = await self.asimilarity_search_with_score_by_vector(embedding, max(k, fetch_k), filter)
        if not hits:
            return []
        vecs = await self._embedding.aembed_documents([d.page_content for d, _ in hits])
        return self._mmr(embedding, hits, vecs, k, lambda_mult)

    async def amax_marginal_relevance_search(
        self,
        query: str,
        k: int = 4,
        fetch_k: int = 20,
        lambda_mult: float = 0.5,
        filter: dict[str, Any] | None = None,
        **kwargs: Any,
    ) -> list[Document]:
        """Async equivalent of :meth:`max_marginal_relevance_search`."""
        return await self.amax_marginal_relevance_search_by_vector(
            await self._embedding.aembed_query(query), k, fetch_k, lambda_mult, filter
        )

    # ---- closing the asynchronous clients -----------------------------------------------------------

    async def aclose(self) -> None:
        """Closes the httpx client of the running event loop (a later async call makes a new one)."""
        await self._async.aclose()

    async def __aenter__(self) -> OliviaDBVectorStore:
        return self

    async def __aexit__(self, *exc: object) -> None:
        await self.aclose()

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
        """Create a store for ``client`` and immediately add ``texts``. Raises ``ValueError`` if
        ``client`` is ``None``."""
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
        """Async equivalent of :meth:`add_texts`."""
        ts = list(texts)
        _check_inputs(ts, metadatas, ids)
        if not ts:
            return []
        return await self._add(self._async.get(), ts, await self._embedding.aembed_documents(ts), metadatas, ids)

    async def asimilarity_search_with_score(
        self, query: str, k: int = 4, filter: dict[str, Any] | None = None, **kwargs: Any
    ) -> list[tuple[Document, float]]:
        """Async equivalent of :meth:`similarity_search_with_score`."""
        return await self._search(self._async.get(), await self._embedding.aembed_query(query), k, filter)

    async def asimilarity_search_with_score_by_vector(
        self, embedding: list[float], k: int = 4, filter: dict[str, Any] | None = None, **kwargs: Any
    ) -> list[tuple[Document, float]]:
        """Async equivalent of :meth:`similarity_search_with_score_by_vector`."""
        return await self._search(self._async.get(), embedding, k, filter)

    async def asimilarity_search(
        self, query: str, k: int = 4, filter: dict[str, Any] | None = None, **kwargs: Any
    ) -> list[Document]:
        """Async equivalent of :meth:`similarity_search`."""
        return [d for d, _ in await self.asimilarity_search_with_score(query, k, filter)]

    async def asimilarity_search_by_vector(
        self, embedding: list[float], k: int = 4, filter: dict[str, Any] | None = None, **kwargs: Any
    ) -> list[Document]:
        """Async equivalent of :meth:`similarity_search_by_vector`."""
        return [d for d, _ in await self.asimilarity_search_with_score_by_vector(embedding, k, filter)]

    async def adelete(self, ids: list[str] | None = None, **kwargs: Any) -> bool | None:
        """Async equivalent of :meth:`delete`."""
        return await self._delete(self._async.get(), ids)

    async def aget_by_ids(self, ids: Sequence[str], /) -> list[Document]:
        """Async equivalent of :meth:`get_by_ids`."""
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
        """Async equivalent of :meth:`from_texts`. Raises ``ValueError`` if ``client`` is ``None``."""
        if client is None:
            raise ValueError("afrom_texts needs client=OliviaDbClient(...)")
        store = cls(client, embedding, namespace=namespace)
        await store.aadd_texts(texts, metadatas, ids=ids)
        return store
