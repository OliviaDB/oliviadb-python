# SPDX-License-Identifier: Apache-2.0
"""CrewAI memory storage on OliviaDB (the `StorageBackend` protocol of crewai 1.15.47).

CrewAI's unified `Memory` computes embeddings and scores; this backend keeps the records
(content, scope, categories, metadata, importance, times, embedding) as OliviaDB agent-state
documents, one namespace per scope path, and answers vector searches with OliviaDB's search
over the stored embeddings, so a crew's memory is shared, durable and access-controlled.

    from crewai.memory.unified_memory import Memory
    memory = Memory(storage=OliviaDBStorage(client), embedder=..., llm=...)
"""

from __future__ import annotations

import asyncio
from collections import Counter
from collections.abc import Sequence
from datetime import datetime
from typing import Any

from crewai.memory.types import MemoryRecord, ScopeInfo
from oliviadb import OliviaDbClient

__all__ = ["OliviaDBStorage"]


def _parts(scope: str | None) -> list[str]:
    return [p for p in (scope or "/").split("/") if p]


class OliviaDBStorage:
    def __init__(self, client: OliviaDbClient, *, root: Sequence[str] = ("crewai", "memory")):
        self.c = client
        self.root = list(root)

    def _ns(self, scope: str | None) -> list[str]:
        return self.root + _parts(scope) + ["~records"]

    def _prefix(self, scope: str | None) -> list[str]:
        return self.root + _parts(scope)

    @staticmethod
    def _doc(r: MemoryRecord) -> dict:
        d = r.model_dump(mode="json")
        d.pop("embedding", None)
        return d

    @staticmethod
    def _rec(i: dict) -> MemoryRecord:
        return MemoryRecord.model_validate(i["value"])

    def _all(self, scope: str | None) -> list[dict]:
        out: list[dict] = []
        offset = 0
        while True:
            page = self.c.state_search(self._prefix(scope), limit=1000, offset=offset)
            out.extend(i for i in page if i["namespace"][-1] == "~records")
            if len(page) < 1000:
                return out
            offset += len(page)

    @staticmethod
    def _keep(r: MemoryRecord, categories, metadata_filter, older_than=None, record_ids=None) -> bool:
        if categories and not any(c in r.categories for c in categories):
            return False
        if metadata_filter and not all(r.metadata.get(k) == v for k, v in metadata_filter.items()):
            return False
        if older_than is not None and not r.created_at < older_than:
            return False
        return not (record_ids is not None and r.id not in record_ids)

    # ---- StorageBackend -----------------------------------------------------------

    def save(self, records: list[MemoryRecord]) -> None:
        for r in records:
            self.c.state_put(self._ns(r.scope), r.id, self._doc(r), index=["content"], vector=r.embedding)

    def update(self, record: MemoryRecord) -> None:
        for ns in self._where(record.id):
            if ns != self._ns(record.scope):
                self.c.state_delete(ns, record.id)
        self.save([record])

    def _where(self, record_id: str) -> list[list[str]]:
        return [i["namespace"] for i in self._all(None) if i["key"] == record_id]

    def get_record(self, record_id: str) -> MemoryRecord | None:
        for i in self._all(None):
            if i["key"] == record_id:
                return self._rec(i)
        return None

    def search(
        self,
        query_embedding: list[float],
        scope_prefix: str | None = None,
        categories: list[str] | None = None,
        metadata_filter: dict[str, Any] | None = None,
        limit: int = 10,
        min_score: float = 0.0,
    ) -> list[tuple[MemoryRecord, float]]:
        want = limit * 3 if (categories or metadata_filter) else limit
        hits = self.c.state_search(self._prefix(scope_prefix), vector=list(query_embedding), limit=want)
        out = []
        for h in hits:
            if h["namespace"][-1] != "~records":
                continue
            r = self._rec(h)
            score = float(h.get("score") or 0.0)
            if self._keep(r, categories, metadata_filter) and score >= min_score:
                out.append((r, score))
        return out[:limit]

    def delete(
        self,
        scope_prefix: str | None = None,
        categories: list[str] | None = None,
        record_ids: list[str] | None = None,
        older_than: datetime | None = None,
        metadata_filter: dict[str, Any] | None = None,
    ) -> int:
        n = 0
        for i in self._all(scope_prefix):
            if self._keep(self._rec(i), categories, metadata_filter, older_than, record_ids):
                self.c.state_delete(i["namespace"], i["key"])
                n += 1
        return n

    def list_records(self, scope_prefix: str | None = None, limit: int = 200, offset: int = 0) -> list[MemoryRecord]:
        recs = sorted((self._rec(i) for i in self._all(scope_prefix)), key=lambda r: r.created_at, reverse=True)
        return recs[offset : offset + limit]

    def list_scopes(self, parent: str = "/") -> list[str]:
        base = _parts(parent)
        kids = set()
        for ns in self.c.state_namespaces(prefix=self._prefix(parent), limit=100000):
            rel = ns[len(self.root) + len(base) : -1]
            if rel:
                kids.add("/" + "/".join(base + rel[:1]))
        return sorted(kids)

    def get_scope_info(self, scope: str) -> ScopeInfo:
        recs = [self._rec(i) for i in self._all(scope)]
        times = [r.created_at for r in recs]
        return ScopeInfo(
            path=scope,
            record_count=len(recs),
            categories=sorted({c for r in recs for c in r.categories}),
            oldest_record=min(times) if times else None,
            newest_record=max(times) if times else None,
            child_scopes=self.list_scopes(scope),
        )

    def list_categories(self, scope_prefix: str | None = None) -> dict[str, int]:
        return dict(Counter(c for i in self._all(scope_prefix) for c in self._rec(i).categories))

    def count(self, scope_prefix: str | None = None) -> int:
        return len(self._all(scope_prefix))

    def reset(self, scope_prefix: str | None = None) -> None:
        self.c.state_delete(self._prefix(scope_prefix), None, True)

    # ---- async variants ---------------------------------------------------------------

    async def asave(self, records: list[MemoryRecord]) -> None:
        await asyncio.to_thread(self.save, records)

    async def asearch(
        self,
        query_embedding: list[float],
        scope_prefix: str | None = None,
        categories: list[str] | None = None,
        metadata_filter: dict[str, Any] | None = None,
        limit: int = 10,
        min_score: float = 0.0,
    ) -> list[tuple[MemoryRecord, float]]:
        return await asyncio.to_thread(
            self.search, query_embedding, scope_prefix, categories, metadata_filter, limit, min_score
        )

    async def adelete(
        self,
        scope_prefix: str | None = None,
        categories: list[str] | None = None,
        record_ids: list[str] | None = None,
        older_than: datetime | None = None,
        metadata_filter: dict[str, Any] | None = None,
    ) -> int:
        return await asyncio.to_thread(self.delete, scope_prefix, categories, record_ids, older_than, metadata_filter)
