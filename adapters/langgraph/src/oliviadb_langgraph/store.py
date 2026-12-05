# SPDX-License-Identifier: Apache-2.0
"""LangGraph long-term memory store (BaseStore) on OliviaDB agent state.

Namespaces map to OliviaDB namespace paths under a root (default ["langgraph-store"]); values
are stored as JSON with LangGraph's `index` choice (fields to embed, or False), TTL in
minutes, filters and ranked search done by OliviaDB (BM25 and the server's embedder).
"""

from __future__ import annotations

import asyncio
import itertools
from collections.abc import Iterable, Sequence
from datetime import datetime, timezone

from langgraph.store.base import (
    BaseStore,
    GetOp,
    Item,
    ListNamespacesOp,
    MatchCondition,
    Op,
    PutOp,
    Result,
    SearchItem,
    SearchOp,
)
from oliviadb import OliviaDbClient


def _dt(ms: int) -> datetime:
    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc)


def _matches(cond: MatchCondition, ns: tuple[str, ...]) -> bool:
    p = tuple(cond.path)
    if len(ns) < len(p):
        return False
    part = ns[: len(p)] if cond.match_type == "prefix" else ns[len(ns) - len(p) :]
    return all(a == "*" or a == b for a, b in zip(p, part, strict=False))


class OliviaDBStore(BaseStore):
    """Long-term memory for LangGraph agents, kept in OliviaDB."""

    supports_ttl = True

    def __init__(self, client: OliviaDbClient, *, root: Sequence[str] = ("langgraph-store",)):
        self.c = client
        self.root = list(root)

    def _path(self, ns: Sequence[str]) -> list[str]:
        return self.root + list(ns)

    def _rel(self, ns: Sequence[str]) -> tuple[str, ...]:
        return tuple(ns[len(self.root) :])

    def batch(self, ops: Iterable[Op]) -> list[Result]:
        out: list[Result] = []
        for op in ops:
            if isinstance(op, GetOp):
                it = self.c.state_get(self._path(op.namespace), op.key)
                out.append(
                    Item(
                        value=it["value"],
                        key=it["key"],
                        namespace=self._rel(it["namespace"]),
                        created_at=_dt(it["created_ms"]),
                        updated_at=_dt(it["updated_ms"]),
                    )
                    if it
                    else None
                )
            elif isinstance(op, PutOp):
                if op.value is None:
                    self.c.state_delete(self._path(op.namespace), op.key)
                else:
                    ttl = None if op.ttl is None else int(op.ttl * 60_000)
                    index = False if op.index is False else (list(op.index) if op.index else None)
                    self.c.state_put(self._path(op.namespace), op.key, dict(op.value), ttl_ms=ttl, index=index)
                out.append(None)
            elif isinstance(op, SearchOp):
                # Pages followed by the server's cursors: any offset and limit, read as far as needed.
                hits = self.c.iter_state_search(
                    self._path(op.namespace_prefix),
                    query=op.query,
                    filter=op.filter,
                    page=max(1, min(1000, op.offset + op.limit)),
                )
                items = list(itertools.islice(hits, op.offset, op.offset + op.limit))
                out.append(
                    [
                        SearchItem(
                            namespace=self._rel(i["namespace"]),
                            key=i["key"],
                            value=i["value"],
                            created_at=_dt(i["created_ms"]),
                            updated_at=_dt(i["updated_ms"]),
                            score=i.get("score"),
                        )
                        for i in items
                    ]
                )
            elif isinstance(op, ListNamespacesOp):
                all_ns = [self._rel(n) for n in self.c.iter_state_namespaces(prefix=self.root)]
                res = []
                seen = set()
                for ns in all_ns:
                    if op.match_conditions and not all(_matches(c, ns) for c in op.match_conditions):
                        continue
                    n = ns[: op.max_depth] if op.max_depth is not None else ns
                    if n not in seen:
                        seen.add(n)
                        res.append(n)
                res.sort()
                out.append(res[op.offset : op.offset + op.limit])
            else:
                raise ValueError(f"unknown operation {op!r}")
        return out

    async def abatch(self, ops: Iterable[Op]) -> list[Result]:
        ops = list(ops)
        return await asyncio.to_thread(self.batch, ops)
