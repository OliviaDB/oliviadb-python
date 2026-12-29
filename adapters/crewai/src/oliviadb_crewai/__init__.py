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
import itertools
from collections import Counter
from collections.abc import Sequence
from datetime import datetime
from typing import Any

from crewai.memory.types import MemoryRecord, ScopeInfo
from oliviadb import OliviaDbClient, OliviaDbError

__all__ = ["OliviaDBStorage"]


def _crewai_score(cosine: float) -> float:
    """CrewAI's own LanceDB storage returns 1 / (1 + distance), the distance being the squared
    Euclidean distance of the stored and the query vector, in (0, 1]; CrewAI's `min_score`, its
    consolidation threshold (0.85) and its recall weights are written for that scale. For unit
    vectors the squared distance is 2 - 2 * cosine, so the server's cosine similarity maps to
    1 / (3 - 2 * cosine): 1.0 for the same direction, 1/3 for orthogonal, 0.2 for opposite."""
    return 1.0 / (3.0 - 2.0 * cosine)


def _parts(scope: str | None) -> list[str]:
    # One leading "/" (CrewAI's way) and "/" alone are the root. An empty level is an error, never
    # dropped: "users/" with an empty user id would otherwise search every user's records.
    if scope in (None, "", "/"):
        return []
    parts = scope.removeprefix("/").split("/")
    if not all(p.strip() for p in parts):
        raise ValueError(f"OliviaDBStorage: the scope {scope!r} has an empty level")
    return parts


class OliviaDBStorage:
    """CrewAI ``StorageBackend`` storing ``MemoryRecord`` entries and embeddings in OliviaDB agent
    state under ``root`` (default ``("crewai", "memory")``). Enforces a single embedding dimension
    across the root (raises ``ValueError`` on mismatch)."""

    def __init__(self, client: OliviaDbClient, *, root: Sequence[str] = ("crewai", "memory")):
        self.c = client
        self.root = list(root)
        self._dim: int | None = None

    def _check_dimension(self, dims: set[int], *, write: bool) -> None:
        """OliviaDB takes vectors of any length, and a search over a mixed set silently ranks
        them wrongly: the first vector length written is kept under the root, and every later
        write and search must have it (`ValueError`)."""
        if len(dims) > 1:
            raise ValueError(f"embeddings of different lengths: {sorted(dims)}")
        if not dims:
            return
        (n,) = dims
        if self._dim is None:
            where = [*self.root, "~meta"]
            got = self.c.state_get(where, "dimension")
            if got is None and write:
                try:
                    self.c.state_put(where, "dimension", {"n": n}, index=False, expected_revision=0)
                    got = {"value": {"n": n}}
                except OliviaDbError as e:
                    if e.status not in (409, 412):
                        raise
                    got = self.c.state_get(where, "dimension")
            if got is not None:
                self._dim = int(got["value"]["n"])
        if self._dim is not None and self._dim != n:
            # Another storage object may have reset the root and written a new length since
            # this one cached it: read it again before refusing.
            got = self.c.state_get([*self.root, "~meta"], "dimension")
            self._dim = int(got["value"]["n"]) if got is not None else None
            if self._dim is None or self._dim == n:
                return
            raise ValueError(f"embedding of length {n}, but this memory holds embeddings of length {self._dim}")

    def _ns(self, scope: str | None) -> list[str]:
        return self.root + _parts(scope) + ["~records"]

    def _prefix(self, scope: str | None) -> list[str]:
        return self.root + _parts(scope)

    @staticmethod
    def _doc(r: MemoryRecord) -> dict:
        d = r.model_dump(mode="json")
        # CrewAI declares `embedding` excluded from the dump, and writes a record it read back
        # (Memory.update, consolidation): the vector is kept in the document too, so that a
        # record comes back with its embedding as it does from CrewAI's LanceDB storage.
        d["embedding"] = list(r.embedding) if r.embedding else None
        return d

    @staticmethod
    def _rec(i: dict) -> MemoryRecord:
        return MemoryRecord.model_validate(i["value"])

    def _all(self, scope: str | None) -> list[dict]:
        return [i for i in self.c.iter_state_search(self._prefix(scope)) if i["namespace"][-1] == "~records"]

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
        """Store ``records`` under their scope namespaces. Raises ``ValueError`` on invalid scope or
        embedding dimension mismatch."""
        self._check_dimension({len(r.embedding) for r in records if r.embedding}, write=True)
        for r in records:
            self.c.state_put(self._ns(r.scope), r.id, self._doc(r), index=["content"], vector=r.embedding)

    def update(self, record: MemoryRecord) -> None:
        """Replace ``record`` (moving it if its scope changed). Raises ``ValueError`` on dimension
        mismatch."""
        self._check_dimension({len(record.embedding)} if record.embedding else set(), write=True)
        for ns in self._where(record.id):
            if ns != self._ns(record.scope):
                self.c.state_delete(ns, record.id)
        self.save([record])

    def _where(self, record_id: str) -> list[list[str]]:
        return [i["namespace"] for i in self._all(None) if i["key"] == record_id]

    def get_record(self, record_id: str) -> MemoryRecord | None:
        """Return the ``MemoryRecord`` with id ``record_id``, or ``None`` if absent."""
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
        """Vector-search records under ``scope_prefix``, returning up to ``limit`` (default ``10``)
        ``(record, score)`` pairs with ``score >= min_score`` (default ``0.0``). Raises ``ValueError``
        on malformed scope or embedding dimension mismatch."""
        prefix = self._prefix(scope_prefix)  # refuses a malformed scope before any request
        self._check_dimension({len(query_embedding)} if query_embedding else set(), write=False)
        want = limit * 3 if (categories or metadata_filter) else limit
        # Any limit: pages of at most 1000 followed by the server's cursors, read as far as needed.
        pages = self.c.iter_state_search(prefix, vector=list(query_embedding), page=min(want, 1000))
        hits = itertools.islice(pages, want)
        out = []
        for h in hits:
            if h["namespace"][-1] != "~records":
                continue
            r = self._rec(h)
            score = _crewai_score(float(h.get("score") or 0.0))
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
        """Delete matching records under ``scope_prefix`` and return the number deleted."""
        n = 0
        for i in self._all(scope_prefix):
            if self._keep(self._rec(i), categories, metadata_filter, older_than, record_ids):
                self.c.state_delete(i["namespace"], i["key"])
                n += 1
        return n

    def list_records(self, scope_prefix: str | None = None, limit: int = 200, offset: int = 0) -> list[MemoryRecord]:
        """List records under ``scope_prefix``, newest first, sliced by ``offset`` and ``limit``
        (default ``200``)."""
        recs = sorted((self._rec(i) for i in self._all(scope_prefix)), key=lambda r: r.created_at, reverse=True)
        return recs[offset : offset + limit]

    def list_scopes(self, parent: str = "/") -> list[str]:
        """Return sorted immediate child scope paths beneath ``parent`` (default ``"/"``)."""
        base = _parts(parent)
        kids = set()
        for ns in self.c.iter_state_namespaces(prefix=self._prefix(parent)):
            rel = ns[len(self.root) + len(base) : -1]
            if rel:
                kids.add("/" + "/".join(base + rel[:1]))
        return sorted(kids)

    def get_scope_info(self, scope: str) -> ScopeInfo:
        """Return record count, categories, timestamp bounds, and child scopes for ``scope``."""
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
        """Return a mapping of category name to record count under ``scope_prefix``."""
        return dict(Counter(c for i in self._all(scope_prefix) for c in self._rec(i).categories))

    def count(self, scope_prefix: str | None = None) -> int:
        """Return the number of stored records under ``scope_prefix``."""
        return len(self._all(scope_prefix))

    def reset(self, scope_prefix: str | None = None) -> None:
        """Delete all records under ``scope_prefix`` (clears the stored vector dimension at root)."""
        if not _parts(scope_prefix):
            self._dim = None
        self.c.state_delete(self._prefix(scope_prefix), None, True)

    # ---- async variants ---------------------------------------------------------------

    async def asave(self, records: list[MemoryRecord]) -> None:
        """Async equivalent of :meth:`save`."""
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
        """Async equivalent of :meth:`search`."""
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
        """Async equivalent of :meth:`delete`."""
        return await asyncio.to_thread(self.delete, scope_prefix, categories, record_ids, older_than, metadata_filter)
