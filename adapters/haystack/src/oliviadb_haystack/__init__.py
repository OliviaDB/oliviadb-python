# SPDX-License-Identifier: Apache-2.0
"""Haystack on OliviaDB (haystack-ai 3.6.0): a document store and two retrievers.

* `OliviaDBDocumentStore`: a `haystack.document_stores.types.DocumentStore` (the protocol of
  https://docs.haystack.deepset.ai/docs/creating-custom-document-stores: `count_documents`,
  `filter_documents`, `write_documents`, `delete_documents`, `to_dict`, `from_dict`), with the
  extended operations the framework's own test suite covers (`delete_all_documents`,
  `delete_by_filter`, `update_by_filter`, `count_documents_by_filter`, the metadata queries) and
  the `*_async` forms. A document is one OliviaDB agent-state document under
  ``[*root, index, "docs"]`` (its content indexed for text search); its embedding is also the vector of
  a document of ``[*root, index, "vectors", <length>]``, one namespace per embedding length, because
  OliviaDB holds vectors of one length per namespace (and the server's own embeddings of the text, which
  the docs namespace holds, have another).
* `OliviaDBEmbeddingRetriever` and `OliviaDBBM25Retriever`: components
  (https://docs.haystack.deepset.ai/docs/custom-components) for pipelines, with the filter policy
  of the framework's own retrievers.

Metadata filters are the framework's (https://docs.haystack.deepset.ai/docs/metadata-filtering),
evaluated with `haystack.utils.filters.document_matches_filter`, the function its in-memory store
uses, so a filter means what it means there; a retrieval takes the server's ranked hits in order
and keeps the first `top_k` that match.

    store = OliviaDBDocumentStore(url="https://localhost:8443", api_key=Secret.from_env_var("OLIVIADB_API_KEY"))
    store.write_documents([Document(content="...", embedding=[...])])
    retriever = OliviaDBEmbeddingRetriever(document_store=store, top_k=3)
"""

from __future__ import annotations

import asyncio
import base64
import json
import math
import struct
import time
from collections.abc import Iterator, Sequence
from typing import Any

from haystack import Document, component, default_from_dict, default_to_dict
from haystack.dataclasses import ByteStream, SparseEmbedding
from haystack.document_stores.errors import DocumentStoreError, DuplicateDocumentError
from haystack.document_stores.types import DuplicatePolicy, FilterPolicy, apply_filter_policy
from haystack.utils import Secret, deserialize_secrets_inplace
from haystack.utils.filters import document_matches_filter
from oliviadb import OliviaDbClient, OliviaDbError

__all__ = ["OliviaDBBM25Retriever", "OliviaDBDocumentStore", "OliviaDBEmbeddingRetriever"]

_PAGE = 1000  # documents per request and per transaction (spec server-limits.md)


def _pack(xs: Sequence[float]) -> str:
    """Floats as base64 of big-endian float64: the server's JSON reader does not return every double it
    was given (one in about nine differs in the last digit, OliviaDB/oliviadb#855, fixed after 0.6.4), and an
    embedding must come back as written; kept so that 0.6 servers store it exactly."""
    return base64.b64encode(struct.pack(f">{len(xs)}d", *xs)).decode("ascii")


def _unpack(s: str) -> list[float]:
    raw = base64.b64decode(s)
    return list(struct.unpack(f">{len(raw) // 8}d", raw))


def _validate_filters(filters: dict[str, Any] | None) -> None:
    # The refusal of InMemoryDocumentStore for a filter that is neither a comparison nor a logic condition.
    if filters and "operator" not in filters and "conditions" not in filters:
        raise ValueError(
            "Invalid filter syntax. See https://docs.haystack.deepset.ai/docs/metadata-filtering for details."
        )


def _json(v: Any, what: str) -> Any:
    try:
        json.dumps(v, allow_nan=False)
    except (TypeError, ValueError) as e:
        raise ValueError(f"{what} is not JSON (strings, numbers, booleans, null, lists, dicts): {e}") from e
    return v


def _encode(d: Document, seq: list[int]) -> tuple[dict[str, Any], list[float] | None]:
    """The stored value of a document and the vector OliviaDB keeps for search."""
    v: dict[str, Any] = {"content": d.content, "meta": _json(d.meta, f"the meta of document {d.id!r}"), "seq": seq}
    if d.blob is not None:
        v["blob"] = {
            "data": base64.b64encode(d.blob.data).decode("ascii"),
            "mime_type": d.blob.mime_type,
            "meta": _json(d.blob.meta, f"the blob meta of document {d.id!r}"),
        }
    if d.score is not None:
        v["score"] = d.score
    if d.sparse_embedding is not None:
        v["sparse_embedding"] = {
            "indices": list(d.sparse_embedding.indices),
            "values": _pack(d.sparse_embedding.values),
        }
    if d.multivector_embedding is not None:
        v["multivector_embedding"] = [_pack(row) for row in d.multivector_embedding]
    vector: list[float] | None = None
    if d.embedding is not None:
        vector = [float(x) for x in d.embedding]
        if not vector or not all(math.isfinite(x) for x in vector):
            raise ValueError(f"the embedding of document {d.id!r} must hold finite numbers")
        v["embedding"] = _pack(vector)
    return v, vector


def _decode(key: str, v: dict[str, Any]) -> Document:
    blob = v.get("blob")
    sparse = v.get("sparse_embedding")
    return Document(
        id=key,
        content=v.get("content"),
        meta=v.get("meta") or {},
        blob=None
        if blob is None
        else ByteStream(
            data=base64.b64decode(blob["data"]), mime_type=blob.get("mime_type"), meta=blob.get("meta") or {}
        ),
        score=v.get("score"),
        embedding=None if v.get("embedding") is None else _unpack(v["embedding"]),
        sparse_embedding=None
        if sparse is None
        else SparseEmbedding(indices=sparse["indices"], values=_unpack(sparse["values"])),
        multivector_embedding=None
        if v.get("multivector_embedding") is None
        else [_unpack(r) for r in v["multivector_embedding"]],
    )


def _meta_path(field: str) -> str:
    return field[5:] if field.startswith("meta.") else field


class OliviaDBDocumentStore:
    """Documents in OliviaDB agent state: one state document per Haystack document, keyed by its id.

    Give a connection (`url`, `api_key`, `ca_file`) so the store serializes in a pipeline's YAML, or
    an existing `client` (then `to_dict` is refused: a client object is not configuration).
    `index` names the collection: documents of two indexes of one `root` do not meet.
    """

    def __init__(
        self,
        *,
        url: str | None = None,
        api_key: Secret = Secret.from_env_var("OLIVIADB_API_KEY"),  # noqa: B008
        ca_file: str | None = None,
        client: OliviaDbClient | None = None,
        index: str = "default",
        root: Sequence[str] = ("haystack", "documents"),
        return_embedding: bool = True,
    ):
        if (client is None) == (url is None):
            raise ValueError("give a client or a url")
        if not index:
            raise ValueError("index must not be empty")
        self._url, self._api_key, self._ca_file = url, api_key, ca_file
        self._client = client
        self.index = index
        self.root = list(root)
        self.return_embedding = return_embedding
        self.ns = [*self.root, index, "docs"]
        self._vectors = [*self.root, index, "vectors"]

    @property
    def client(self) -> OliviaDbClient:
        """The :class:`~oliviadb.OliviaDbClient` used for requests (lazily created from ``url``)."""
        if self._client is None:
            assert self._url is not None
            self._client = OliviaDbClient(self._url, api_key=self._api_key.resolve_value(), ca_file=self._ca_file)
        return self._client

    # ---- serialization ------------------------------------------------------------------

    def to_dict(self) -> dict[str, Any]:
        """Serialize store parameters (requires ``url`` initialization; raises ``ValueError`` if
        constructed directly with a ``client``)."""
        if self._url is None:
            raise ValueError("a store made with a client object cannot be serialized: give url and api_key")
        return default_to_dict(
            self,
            url=self._url,
            api_key=self._api_key,
            ca_file=self._ca_file,
            index=self.index,
            root=self.root,
            return_embedding=self.return_embedding,
        )

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> OliviaDBDocumentStore:
        """Reconstruct a document store from the dictionary produced by :meth:`to_dict`."""
        deserialize_secrets_inplace(data["init_parameters"], keys=["api_key"])
        return default_from_dict(cls, data)

    # ---- reading ------------------------------------------------------------------------

    def _documents(self) -> Iterator[Document]:
        """Every document in the order it was written (a rewrite moves it to the end, as in
        InMemoryDocumentStore): the server lists by key, so the order is the stored `seq`."""
        items = list(self.client.iter_state_list(self.ns, page=_PAGE))
        items.sort(key=lambda it: (it["value"].get("seq", [0, 0]), it["key"]))
        for it in items:
            yield self._out(_decode(it["key"], it["value"]))

    def _out(self, d: Document) -> Document:
        if self.return_embedding or d.embedding is None:
            return d
        return Document(
            id=d.id,
            content=d.content,
            meta=d.meta,
            blob=d.blob,
            score=d.score,
            embedding=None,
            sparse_embedding=d.sparse_embedding,
            multivector_embedding=d.multivector_embedding,
        )

    def _matching(self, filters: dict[str, Any] | None) -> Iterator[Document]:
        if not filters:
            yield from self._documents()
            return
        _validate_filters(filters)
        for d in self._documents():
            if document_matches_filter(filters=filters, document=d):
                yield d

    def count_documents(self) -> int:
        """Return the total number of stored documents in this index."""
        return sum(1 for _ in self.client.iter_state_list(self.ns, page=_PAGE))

    def filter_documents(self, filters: dict[str, Any] | None = None) -> list[Document]:
        """Return all stored documents matching Haystack ``filters`` in write order."""
        return list(self._matching(filters))

    def count_documents_by_filter(self, filters: dict[str, Any]) -> int:
        """Count stored documents matching Haystack ``filters``."""
        return sum(1 for _ in self._matching(filters))

    def count_unique_metadata_by_filter(self, filters: dict[str, Any], metadata_fields: list[str]) -> dict[str, int]:
        """Count distinct values per field in ``metadata_fields`` across documents matching ``filters``."""
        seen: dict[str, set[str]] = {f: set() for f in metadata_fields}
        for d in self._matching(filters):
            for f in metadata_fields:
                p = _meta_path(f)
                if p in d.meta:
                    seen[f].add(_typed_key(d.meta[p]))
        return {f: len(s) for f, s in seen.items()}

    def get_metadata_fields_info(self) -> dict[str, dict[str, str]]:
        """Infer a map of metadata field names to their Haystack type descriptors."""
        info: dict[str, dict[str, str]] = {}
        for d in self._documents():
            for k, v in d.meta.items():
                info.setdefault(k, {"type": _type_name(v)})
        return info

    def get_metadata_field_min_max(self, metadata_field: str) -> dict[str, Any]:
        """Return ``{"min": ..., "max": ...}`` for ``metadata_field``, or ``None`` bounds if absent.
        Raises ``ValueError`` when stored values are not mutually comparable."""
        p = _meta_path(metadata_field)
        values = [d.meta[p] for d in self._documents() if p in d.meta and d.meta[p] is not None]
        if not values:
            return {"min": None, "max": None}
        try:
            return {"min": min(values), "max": max(values)}
        except TypeError as e:
            raise ValueError(f"the values of {metadata_field!r} cannot be compared with each other: {e}") from e

    def get_metadata_field_unique_values(
        self,
        metadata_field: str,
        search_term: str | None = None,
        from_: int = 0,
        size: int = 10,
        filters: dict[str, Any] | None = None,
    ) -> tuple[list[Any], int]:
        """Return ``(page, total_count)`` of distinct values of ``metadata_field``, optionally
        filtered by ``filters`` and substring ``search_term`` (slice ``[from_:from_+size]``)."""
        p = _meta_path(metadata_field)
        unique: dict[str, Any] = {}
        for d in self._matching(filters):
            if p in d.meta and d.meta[p] is not None:
                unique.setdefault(_typed_key(d.meta[p]), d.meta[p])
        values = list(unique.values())
        if search_term:
            values = [v for v in values if search_term.lower() in str(v).lower()]
        values.sort(key=lambda v: (type(v).__name__, v) if not isinstance(v, str) else ("", v))
        return values[from_ : from_ + size], len(values)

    # ---- writing ------------------------------------------------------------------------

    def _vns(self, dim: int) -> list[str]:
        return [*self._vectors, str(dim)]

    def _put_vectors(self, vectors: dict[int, list[tuple[str, list[float]]]]) -> None:
        for dim, items in vectors.items():
            for i in range(0, len(items), _PAGE):
                self.client.state_put_many(
                    self._vns(dim),
                    [{"key": k, "value": {"id": k}, "index": ["id"], "vector": v} for k, v in items[i : i + _PAGE]],
                )

    def _drop_vectors(self, ids: Sequence[str], keep: dict[str, int] | None = None) -> None:
        """Delete the vectors of `ids` (from every length, except the length `keep` gives for an id)."""
        if not ids:
            return
        dims = [
            int(ns[-1])
            for ns in self.client.iter_state_namespaces(prefix=self._vectors, max_depth=len(self._vectors) + 1)
        ]
        for dim in dims:
            for k in ids:
                if keep is not None and keep.get(k) == dim:
                    continue
                self.client.state_delete(self._vns(dim), k)

    def write_documents(self, documents: list[Document], policy: DuplicatePolicy = DuplicatePolicy.NONE) -> int:
        """Write the documents; the embeddings go to the vector namespaces after the documents, so a
        reader may find a document a moment before it can be retrieved by its embedding."""
        if not isinstance(documents, list) or any(not isinstance(d, Document) for d in documents):
            raise ValueError("Please provide a list of Documents.")
        if policy == DuplicatePolicy.NONE:
            policy = DuplicatePolicy.FAIL
        c = self.client
        now = time.time_ns() // 1000  # (microseconds, the position in the batch): the order of writing
        encoded = {d.id: (d, *_encode(d, [now, n])) for n, d in enumerate(documents)}  # a repeated id: the last one
        if policy == DuplicatePolicy.OVERWRITE:
            batch = list(encoded.values())
            for i in range(0, len(batch), _PAGE):
                c.state_put_many(
                    self.ns,
                    [{"key": d.id, "value": value, "index": ["content"]} for d, value, _ in batch[i : i + _PAGE]],
                )
            vectors: dict[int, list[tuple[str, list[float]]]] = {}
            for d, _, vec in batch:
                if vec is not None:
                    vectors.setdefault(len(vec), []).append((d.id, vec))
            self._put_vectors(vectors)
            # A vector this id had under another length (or has no more) is dropped.
            self._drop_vectors(list(encoded), {d.id: len(vec) for d, _, vec in batch if vec is not None})
            return len(documents)
        # FAIL and SKIP: each document is written only if its id is absent, compared and set on the server,
        # so two writers cannot both create it. Earlier documents of the list stay written when one fails,
        # as in InMemoryDocumentStore.
        written = 0
        for d in documents:
            _, value, vec = encoded[d.id] if encoded[d.id][0] is d else (d, *_encode(d, [time.time_ns() // 1000, 0]))
            try:
                c.state_put(self.ns, d.id, value, index=["content"], expected_revision=0)
            except OliviaDbError as e:
                if e.status not in (409, 412):
                    raise
                if policy == DuplicatePolicy.FAIL:
                    raise DuplicateDocumentError(f"ID '{d.id}' already exists.") from e
                continue
            if vec is not None:
                self._put_vectors({len(vec): [(d.id, vec)]})
            written += 1
        return written

    def delete_documents(self, document_ids: list[str]) -> None:
        """Delete documents with ids in ``document_ids`` along with their stored vectors."""
        for i in document_ids:
            self.client.state_delete(self.ns, i)
        self._drop_vectors(document_ids)

    def delete_all_documents(self) -> None:
        """Delete every document and vector stored in this index."""
        self.client.state_clear(self.ns)
        self.client.state_delete(self._vectors, prefix=True)

    def delete_by_filter(self, filters: dict[str, Any]) -> int:
        """Delete all documents matching ``filters`` and return how many were removed."""
        ids = [d.id for d in self._matching(filters)]
        self.delete_documents(ids)
        return len(ids)

    def update_by_filter(self, filters: dict[str, Any], meta: dict[str, Any]) -> int:
        """Merge `meta` into the metadata of every matching document (each change is made on the
        server's state of that document, so a concurrent write to it is not lost)."""
        _json(meta, "meta")
        n = 0
        for d in self._matching(filters):
            ops = [{"op": "set", "path": f"/meta/{_pointer(k)}", "value": v} for k, v in meta.items()]
            self.client.state_update(self.ns, d.id, ops, create=False)
            n += 1
        return n

    # ---- retrieval ----------------------------------------------------------------------

    def _hits(self, ns: list[str], top_k: int, **search: Any) -> Iterator[tuple[str, float]]:
        for hit in self.client.iter_state_search(ns, page=min(max(top_k * 2, 50), _PAGE), **search):
            if hit.get("namespace", ns) == ns:  # not a store whose root is nested in this one
                yield hit["key"], float(hit.get("score", 0.0))

    def _ranked(
        self, ns: list[str], filters: dict[str, Any] | None, top_k: int, **search: Any
    ) -> list[tuple[Document, float]]:
        """The first `top_k` of the server's ranked hits whose document exists and matches `filters`."""
        if top_k < 0:
            raise ValueError(f"top_k must be greater than or equal to 0, but got {top_k}")
        _validate_filters(filters)
        out: list[tuple[Document, float]] = []
        if top_k == 0:
            return out
        pending: list[tuple[str, float]] = []

        def drain() -> bool:
            docs = self.client.state_get_many(self.ns, [k for k, _ in pending])
            for (k, score), item in zip(pending, docs, strict=True):
                pending_doc = None if item is None else _decode(k, item["value"])
                if pending_doc is None:
                    continue  # a vector whose document is gone (a write or delete in progress)
                if filters and not document_matches_filter(filters=filters, document=pending_doc):
                    continue
                out.append((pending_doc, score))
                if len(out) == top_k:
                    return True
            pending.clear()
            return False

        for hit in self._hits(ns, top_k, **search):
            pending.append(hit)
            if len(pending) == 100 and drain():
                return out
        drain()
        return out

    def embedding_retrieval(
        self,
        query_embedding: list[float],
        filters: dict[str, Any] | None = None,
        top_k: int = 10,
        scale_score: bool = False,
        return_embedding: bool | None = False,
    ) -> list[Document]:
        """Retrieve up to ``top_k`` (default ``10``) documents nearest to ``query_embedding`` by
        cosine similarity (scaled to ``[0, 1]`` when ``scale_score=True``).

        Raises ``ValueError`` if ``query_embedding`` is empty and ``DocumentStoreError`` if its
        dimension does not match any stored embedding dimension.
        """
        if len(query_embedding) == 0 or not isinstance(query_embedding[0], float):
            raise ValueError("query_embedding should be a non-empty list of floats.")
        dim = len(query_embedding)
        lengths = sorted(
            int(ns[-1])
            for ns in self.client.iter_state_namespaces(prefix=self._vectors, max_depth=len(self._vectors) + 1)
        )
        if not lengths:
            return []  # no document has an embedding
        if dim not in lengths:
            raise DocumentStoreError(
                f"The embedding size of the query ({dim}) should be the same as the embedding size of the "
                f"Documents ({', '.join(map(str, lengths))}). Please make sure that the query has been embedded "
                "with the same model as the Documents."
            )
        keep = self.return_embedding if return_embedding is None else return_embedding
        out = []
        for d, score in self._ranked(
            self._vns(dim), filters, top_k, vector=[float(x) for x in query_embedding], only_matches=False
        ):
            out.append(self._scored(d, (score + 1) / 2 if scale_score else score, keep))
        return out

    def bm25_retrieval(
        self, query: str, filters: dict[str, Any] | None = None, top_k: int = 10, scale_score: bool = False
    ) -> list[Document]:
        """Retrieve up to ``top_k`` (default ``10``) documents matching ``query`` ranked by server
        BM25 (sigmoid-scaled to ``(0, 1)`` when ``scale_score=True``). Raises ``ValueError`` if
        ``query`` is empty."""
        if not query:
            raise ValueError("query should be a non-empty string")
        out = []
        for d, score in self._ranked(self.ns, filters, top_k, query=query, lexical=True, only_matches=True):
            out.append(self._scored(d, 1 / (1 + math.exp(-score)) if scale_score else score, self.return_embedding))
        return out

    @staticmethod
    def _scored(d: Document, score: float, keep_embedding: bool) -> Document:
        return Document(
            id=d.id,
            content=d.content,
            meta=d.meta,
            blob=d.blob,
            score=score,
            embedding=d.embedding if keep_embedding else None,
            sparse_embedding=d.sparse_embedding,
            multivector_embedding=d.multivector_embedding,
        )

    # ---- async forms (the client is synchronous: each runs in a worker thread) -----------------

    async def count_documents_async(self) -> int:
        """Async equivalent of :meth:`count_documents`."""
        return await asyncio.to_thread(self.count_documents)

    async def filter_documents_async(self, filters: dict[str, Any] | None = None) -> list[Document]:
        """Async equivalent of :meth:`filter_documents`."""
        return await asyncio.to_thread(self.filter_documents, filters)

    async def write_documents_async(
        self, documents: list[Document], policy: DuplicatePolicy = DuplicatePolicy.NONE
    ) -> int:
        """Async equivalent of :meth:`write_documents`."""
        return await asyncio.to_thread(self.write_documents, documents, policy)

    async def delete_documents_async(self, document_ids: list[str]) -> None:
        """Async equivalent of :meth:`delete_documents`."""
        await asyncio.to_thread(self.delete_documents, document_ids)

    async def delete_all_documents_async(self) -> None:
        """Async equivalent of :meth:`delete_all_documents`."""
        await asyncio.to_thread(self.delete_all_documents)

    async def delete_by_filter_async(self, filters: dict[str, Any]) -> int:
        """Async equivalent of :meth:`delete_by_filter`."""
        return await asyncio.to_thread(self.delete_by_filter, filters)

    async def update_by_filter_async(self, filters: dict[str, Any], meta: dict[str, Any]) -> int:
        """Async equivalent of :meth:`update_by_filter`."""
        return await asyncio.to_thread(self.update_by_filter, filters, meta)

    async def count_documents_by_filter_async(self, filters: dict[str, Any]) -> int:
        """Async equivalent of :meth:`count_documents_by_filter`."""
        return await asyncio.to_thread(self.count_documents_by_filter, filters)

    async def count_unique_metadata_by_filter_async(
        self, filters: dict[str, Any], metadata_fields: list[str]
    ) -> dict[str, int]:
        """Async equivalent of :meth:`count_unique_metadata_by_filter`."""
        return await asyncio.to_thread(self.count_unique_metadata_by_filter, filters, metadata_fields)

    async def get_metadata_fields_info_async(self) -> dict[str, dict[str, str]]:
        """Async equivalent of :meth:`get_metadata_fields_info`."""
        return await asyncio.to_thread(self.get_metadata_fields_info)

    async def get_metadata_field_min_max_async(self, metadata_field: str) -> dict[str, Any]:
        """Async equivalent of :meth:`get_metadata_field_min_max`."""
        return await asyncio.to_thread(self.get_metadata_field_min_max, metadata_field)

    async def get_metadata_field_unique_values_async(
        self,
        metadata_field: str,
        search_term: str | None = None,
        from_: int = 0,
        size: int = 10,
        filters: dict[str, Any] | None = None,
    ) -> tuple[list[Any], int]:
        """Async equivalent of :meth:`get_metadata_field_unique_values`."""
        return await asyncio.to_thread(
            self.get_metadata_field_unique_values, metadata_field, search_term, from_, size, filters
        )


def _typed_key(v: Any) -> str:
    """A key that tells 1, 1.0, "1" and True apart."""
    return type(v).__name__ + ":" + json.dumps(v, sort_keys=True)


def _type_name(v: Any) -> str:
    if isinstance(v, bool):
        return "boolean"
    if isinstance(v, int):
        return "long"
    if isinstance(v, float):
        return "double"
    if isinstance(v, str):
        return "keyword"
    return "object"


def _pointer(key: str) -> str:
    return key.replace("~", "~0").replace("/", "~1")


@component
class OliviaDBEmbeddingRetriever:
    """Retrieves the documents whose embeddings are closest (cosine) to the query embedding."""

    def __init__(
        self,
        document_store: OliviaDBDocumentStore,
        filters: dict[str, Any] | None = None,
        top_k: int = 10,
        scale_score: bool = False,
        return_embedding: bool = False,
        filter_policy: FilterPolicy = FilterPolicy.REPLACE,
    ):
        if not isinstance(document_store, OliviaDBDocumentStore):
            raise TypeError("document_store must be an instance of OliviaDBDocumentStore")
        if top_k <= 0:
            raise ValueError(f"top_k must be greater than 0, but got {top_k}")
        self.document_store = document_store
        self.filters = filters
        self.top_k = top_k
        self.scale_score = scale_score
        self.return_embedding = return_embedding
        self.filter_policy = filter_policy

    def to_dict(self) -> dict[str, Any]:
        """Serialize retriever parameters and its document store to a Haystack component dict."""
        return default_to_dict(
            self,
            document_store=self.document_store,
            filters=self.filters,
            top_k=self.top_k,
            scale_score=self.scale_score,
            return_embedding=self.return_embedding,
            filter_policy=self.filter_policy.value,
        )

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> OliviaDBEmbeddingRetriever:
        """Reconstruct an embedding retriever from the dictionary produced by :meth:`to_dict`."""
        init = data.get("init_parameters", {})
        if "filter_policy" in init:
            init["filter_policy"] = FilterPolicy.from_str(init["filter_policy"])
        return default_from_dict(cls, data)

    @component.output_types(documents=list[Document])
    def run(
        self,
        query_embedding: list[float],
        filters: dict[str, Any] | None = None,
        top_k: int | None = None,
        scale_score: bool | None = None,
        return_embedding: bool | None = None,
    ) -> dict[str, list[Document]]:
        """Run embedding retrieval and return ``{"documents": [...]}``."""
        docs = self.document_store.embedding_retrieval(
            query_embedding=query_embedding,
            filters=apply_filter_policy(self.filter_policy, self.filters, filters),
            top_k=self.top_k if top_k is None else top_k,
            scale_score=self.scale_score if scale_score is None else scale_score,
            return_embedding=self.return_embedding if return_embedding is None else return_embedding,
        )
        return {"documents": docs}

    @component.output_types(documents=list[Document])
    async def run_async(
        self,
        query_embedding: list[float],
        filters: dict[str, Any] | None = None,
        top_k: int | None = None,
        scale_score: bool | None = None,
        return_embedding: bool | None = None,
    ) -> dict[str, list[Document]]:
        """Async equivalent of :meth:`run`."""
        return await asyncio.to_thread(self.run, query_embedding, filters, top_k, scale_score, return_embedding)


@component
class OliviaDBBM25Retriever:
    """Retrieves the documents that match the query text, ranked by the server's BM25 over their content
    (a word-based score; its scale is not that of Haystack's in-memory BM25)."""

    def __init__(
        self,
        document_store: OliviaDBDocumentStore,
        filters: dict[str, Any] | None = None,
        top_k: int = 10,
        scale_score: bool = False,
        filter_policy: FilterPolicy = FilterPolicy.REPLACE,
    ):
        if not isinstance(document_store, OliviaDBDocumentStore):
            raise TypeError("document_store must be an instance of OliviaDBDocumentStore")
        if top_k <= 0:
            raise ValueError(f"top_k must be greater than 0, but got {top_k}")
        self.document_store = document_store
        self.filters = filters
        self.top_k = top_k
        self.scale_score = scale_score
        self.filter_policy = filter_policy

    def to_dict(self) -> dict[str, Any]:
        """Serialize retriever parameters and its document store to a Haystack component dict."""
        return default_to_dict(
            self,
            document_store=self.document_store,
            filters=self.filters,
            top_k=self.top_k,
            scale_score=self.scale_score,
            filter_policy=self.filter_policy.value,
        )

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> OliviaDBBM25Retriever:
        """Reconstruct a BM25 retriever from the dictionary produced by :meth:`to_dict`."""
        init = data.get("init_parameters", {})
        if "filter_policy" in init:
            init["filter_policy"] = FilterPolicy.from_str(init["filter_policy"])
        return default_from_dict(cls, data)

    @component.output_types(documents=list[Document])
    def run(
        self,
        query: str,
        filters: dict[str, Any] | None = None,
        top_k: int | None = None,
        scale_score: bool | None = None,
    ) -> dict[str, list[Document]]:
        """Run BM25 retrieval and return ``{"documents": [...]}``."""
        docs = self.document_store.bm25_retrieval(
            query=query,
            filters=apply_filter_policy(self.filter_policy, self.filters, filters),
            top_k=self.top_k if top_k is None else top_k,
            scale_score=self.scale_score if scale_score is None else scale_score,
        )
        return {"documents": docs}

    @component.output_types(documents=list[Document])
    async def run_async(
        self,
        query: str,
        filters: dict[str, Any] | None = None,
        top_k: int | None = None,
        scale_score: bool | None = None,
    ) -> dict[str, list[Document]]:
        """Async equivalent of :meth:`run`."""
        return await asyncio.to_thread(self.run, query, filters, top_k, scale_score)
