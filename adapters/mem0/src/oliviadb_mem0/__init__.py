# SPDX-License-Identifier: Apache-2.0
"""Mem0 OSS on OliviaDB (mem0ai 2.2.1): `OliviaDBVectorStore`, a Mem0 vector store, and
`register()`, which makes it the provider ``"oliviadb"`` of ``Memory.from_config``.

Interface: `mem0.vector_stores.base.VectorStoreBase` of mem0ai 2.2.1
(https://github.com/mem0ai/mem0/blob/main/mem0/vector_stores/base.py); the provider names are two
closed tables, `mem0.utils.factory.VectorStoreFactory.provider_to_class` and
`mem0.vector_stores.configs.VectorStoreConfig._provider_configs`, so `register()` adds one entry
to each (and the config module Mem0 imports by provider name). Filters are those of
https://docs.mem0.ai/open-source/features/metadata-filtering as Mem0's Qdrant store, its default,
reads them (`mem0.vector_stores.qdrant.Qdrant._create_filter`).

    from oliviadb_mem0 import register
    register()
    memory = Memory.from_config({"vector_store": {"provider": "oliviadb", "config": {
        "url": "https://localhost:8443", "api_key": key, "ca_file": "oliviadb-ca.pem"}}, ...})

A point is one state document ``{"payload": payload, "vector": vector}`` of the namespace
``[*root, collection_name]`` (the key is Mem0's id). Search ranks by cosine similarity in
OliviaDB, with the filter run by the server; keyword search is OliviaDB's BM25 of the words.
"""

from __future__ import annotations

import json
import sys
import types
from builtins import list as _list  # `OliviaDBVectorStore.list` hides the name in the class
from collections.abc import Sequence
from typing import Any

from mem0.utils.factory import VectorStoreFactory  # type: ignore[import-untyped]
from mem0.vector_stores.base import VectorStoreBase  # type: ignore[import-untyped]
from mem0.vector_stores.configs import VectorStoreConfig  # type: ignore[import-untyped]
from oliviadb import OliviaDbClient, OliviaDbError
from pydantic import BaseModel, ConfigDict, model_validator

__all__ = ["OliviaDBConfig", "OliviaDBVectorStore", "Point", "register"]

# A request body is at most 1 MiB; a batch of points is split below that.
_REQUEST = 600_000
_LOGIC = {"AND": "$and", "$and": "$and", "OR": "$or", "$or": "$or", "NOT": "$not", "$not": "$not"}
_OPS = {"eq", "ne", "gt", "gte", "lt", "lte", "in", "nin", "contains", "icontains"}


class Point(BaseModel):
    """A row as Mem0 reads it (`id`, `score`, `payload`)."""

    id: str
    score: float | None = None
    payload: dict[str, Any]


class OliviaDBConfig(BaseModel):
    """The ``config`` of the ``oliviadb`` provider. Give either ``client``, or ``url`` and
    ``api_key`` (never an admin key: the store needs only read and write)."""

    collection_name: str = "mem0"
    url: str | None = None
    api_key: str | None = None
    ca_file: str | None = None
    root: list[str] = ["mem0"]
    embedding_model_dims: int | None = None
    client: Any = None

    model_config = ConfigDict(arbitrary_types_allowed=True, extra="forbid")

    @model_validator(mode="after")
    def _needs_a_server(self) -> OliviaDBConfig:
        if self.client is None and not self.url:
            raise ValueError("the oliviadb vector store needs `url` (with `api_key`) or `client`")
        return self


def _condition(field: str, value: Any) -> dict[str, Any] | None:
    """One ``field: condition`` of a Mem0 filter as server filter; None: no condition."""
    path = f"payload.{field}"
    if not isinstance(value, dict):
        if value == "*":  # as Qdrant: any value
            return None
        return {path: {"$in": value}} if isinstance(value, list) else {path: {"$eq": value}}
    unknown = set(value) - _OPS
    if unknown:
        raise ValueError(f"unsupported filter operator(s) for {field!r}: {', '.join(sorted(unknown))}")
    ranges = set(value) & {"gt", "gte", "lt", "lte"}
    if ranges and set(value) - ranges:
        raise ValueError(f"cannot mix range and other operators for {field!r}: use AND")
    if not ranges and len(value) != 1:
        raise ValueError(f"one operator per field, except ranges ({field!r}): use AND")
    out = {f"${op}": x for op, x in value.items()}
    if "$ne" in out or "$nin" in out:  # as Qdrant's MatchExcept: a point without the field is not a match
        out["$exists"] = True
    return {path: out}


def server_filter(filters: dict[str, Any] | None) -> dict[str, Any] | None:
    """A Mem0 filter dict as a ``/v1/state/search`` filter over the stored documents."""
    if not filters:
        return None
    # Mem0 passes both `OR` and `$or` with the same conditions: the first one counts, as in Qdrant.
    seen: dict[str, Any] = {}
    for key, value in filters.items():
        seen.setdefault(_LOGIC.get(key, key), value)
    parts: list[dict[str, Any]] = []
    for key, value in seen.items():
        if key in ("$and", "$or", "$not"):
            if not isinstance(value, list) or not all(isinstance(x, dict) for x in value):
                raise ValueError(f"{key[1:].upper()} takes a list of filter dicts")
            subs = [server_filter(x) or {} for x in value]
            if key == "$not":  # none of them matches
                parts += [{"$not": s} for s in subs]
            elif subs:
                parts.append({key: subs})
        else:
            cond = _condition(key, value)
            if cond is not None:
                parts.append(cond)
    if not parts:
        return None
    return parts[0] if len(parts) == 1 else {"$and": parts}


def _index(payload: dict[str, Any]) -> list[str] | bool:
    """The text BM25 reads: the lemmatized text, else the memory (as Qdrant's sparse vector)."""
    for f in ("text_lemmatized", "data"):
        if isinstance(payload.get(f), str) and payload[f]:
            return [f"payload.{f}"]
    return False


class OliviaDBVectorStore(VectorStoreBase):  # type: ignore[misc]
    """Mem0's vector store on OliviaDB agent state. See the module docstring."""

    def __init__(
        self,
        collection_name: str = "mem0",
        url: str | None = None,
        api_key: str | None = None,
        ca_file: str | None = None,
        root: Sequence[str] = ("mem0",),
        embedding_model_dims: int | None = None,
        client: OliviaDbClient | None = None,
    ):
        if client is None:
            if not url:
                raise ValueError("the oliviadb vector store needs `url` (with `api_key`) or `client`")
            client = OliviaDbClient(url, api_key=api_key, ca_file=ca_file)
        self.c = client
        self.root = list(root)
        self.collection_name = collection_name
        self.embedding_model_dims = embedding_model_dims

    @property
    def _ns(self) -> list[str]:
        return [*self.root, self.collection_name]

    def create_col(self, name: str, vector_size: int | None = None, distance: str | None = None) -> None:
        """A collection is a namespace: it exists once it holds a point."""
        if distance not in (None, "cosine", "Cosine"):
            raise ValueError(f"OliviaDB ranks by cosine similarity, not {distance!r}")
        self.collection_name = name

    def _item(self, key: str, vector: list[float], payload: dict[str, Any]) -> dict[str, Any]:
        if self.embedding_model_dims and len(vector) != self.embedding_model_dims:
            raise ValueError(f"a vector of {len(vector)} components, expected {self.embedding_model_dims}")
        vector = [float(x) for x in vector]
        return {
            "key": key,
            "value": {"payload": payload, "vector": vector},
            "vector": vector,
            "index": _index(payload),
        }

    def _write(self, items: list[dict[str, Any]]) -> None:
        group: list[dict[str, Any]] = []
        size = 0
        for item in items:
            n = len(json.dumps(item))
            if group and (size + n > _REQUEST or len(group) >= 1000):
                self.c.state_put_many(self._ns, group)
                group, size = [], 0
            group.append(item)
            size += n
        if group:
            self.c.state_put_many(self._ns, group)

    def insert(
        self,
        vectors: list[list[float]],
        payloads: list[dict[str, Any]] | None = None,
        ids: list[str] | None = None,
    ) -> None:
        """Insert ``vectors`` with optional ``payloads`` under ``ids``. Raises ``ValueError`` if
        ``ids`` is ``None``."""
        if ids is None:
            raise ValueError("insert needs ids")
        ps = payloads if payloads is not None else [{} for _ in vectors]
        self._write([self._item(str(i), v, p) for i, v, p in zip(ids, vectors, ps, strict=True)])

    @staticmethod
    def _point(row: dict[str, Any], score: bool = False) -> Point:
        return Point(id=row["key"], score=row.get("score") if score else None, payload=row["value"]["payload"])

    def _find(self, top_k: int, **search: Any) -> list[dict[str, Any]]:
        """Up to ``top_k`` hits in this collection (the search of a namespace prefix), in pages."""
        out: list[dict[str, Any]] = []
        after = None
        while len(out) < top_k:
            page = self.c.state_search_page(self._ns, limit=min(top_k - len(out), 1000), after=after, **search)
            out += [r for r in page["items"] if r["namespace"] == self._ns]
            after = page["next"]
            if after is None:
                break
        return out

    def search(
        self,
        query: str,
        vectors: list[float],
        top_k: int = 5,
        filters: dict[str, Any] | None = None,
    ) -> list[Point]:
        """Vector-search up to ``top_k`` (default ``5``) points nearest to ``vectors`` matching
        optional ``filters``."""
        rows = self._find(top_k, vector=[float(x) for x in vectors], filter=server_filter(filters))
        return [self._point(r, score=True) for r in rows]

    def keyword_search(self, query: str, top_k: int = 5, filters: dict[str, Any] | None = None) -> list[Point]:
        """Lexical BM25 search for ``query`` returning up to ``top_k`` (default ``5``) points."""
        if not query.strip():
            return []
        rows = self._find(top_k, query=query, lexical=True, only_matches=True, filter=server_filter(filters))
        return [self._point(r, score=True) for r in rows]

    def get(self, vector_id: str) -> Point | None:
        """Fetch one point by ``vector_id``, or return ``None`` if absent."""
        row = self.c.state_get(self._ns, str(vector_id))
        return None if row is None else self._point(row)

    def update(
        self,
        vector_id: str,
        vector: list[float] | None = None,
        payload: dict[str, Any] | None = None,
    ) -> None:
        """Replaces the vector, the payload or both of an existing point."""
        for _ in range(20):
            row = self.c.state_get(self._ns, str(vector_id))
            if row is None:
                raise ValueError(f"no memory {vector_id!r} in {self.collection_name!r}")
            item = self._item(
                str(vector_id),
                vector if vector is not None else row["value"]["vector"],
                payload if payload is not None else row["value"]["payload"],
            )
            try:
                self.c.state_put(
                    self._ns,
                    item["key"],
                    item["value"],
                    vector=item["vector"],
                    index=item["index"],
                    expected_revision=row["version"],
                )
                return
            except OliviaDbError as e:
                if e.status not in (409, 412):
                    raise
        raise RuntimeError(f"memory {vector_id!r} is being changed by others: update given up")

    def delete(self, vector_id: str) -> None:
        """Delete the point identified by ``vector_id``."""
        self.c.state_delete(self._ns, str(vector_id))

    def list(self, filters: dict[str, Any] | None = None, top_k: int | None = 100) -> _list[_list[Point]]:
        """``[rows]``, as Mem0 reads a listing."""
        rows = self._find(top_k if top_k is not None else sys.maxsize, filter=server_filter(filters))
        return [[self._point(r) for r in rows]]

    def list_cols(self) -> _list[str]:
        """List collection names present under ``root``."""
        return [ns[len(self.root)] for ns in self.c.iter_state_namespaces(prefix=self.root)]

    def delete_col(self) -> None:
        """Delete every point in this collection's namespace."""
        self.c.state_clear(self._ns)

    def col_info(self) -> dict[str, Any]:
        """Return ``{"name": ..., "namespace": ...}`` describing this collection."""
        return {"name": self.collection_name, "namespace": self._ns}

    def reset(self) -> None:
        """Clear all points in this collection (alias of :meth:`delete_col`)."""
        self.delete_col()


def register() -> None:
    """Makes ``"oliviadb"`` a Mem0 vector store provider in this process. Call it before
    ``Memory.from_config``; calling it again does nothing."""
    VectorStoreFactory.provider_to_class["oliviadb"] = f"{__name__}.OliviaDBVectorStore"
    module = types.ModuleType("mem0.configs.vector_stores.oliviadb")
    module.OliviaDBConfig = OliviaDBConfig  # type: ignore[attr-defined]
    sys.modules[module.__name__] = module
    VectorStoreConfig.__private_attributes__["_provider_configs"].default["oliviadb"] = "OliviaDBConfig"
