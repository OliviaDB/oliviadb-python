# SPDX-License-Identifier: Apache-2.0
"""LangGraph long-term memory store (BaseStore) on OliviaDB agent state.

Namespaces map to OliviaDB namespace paths under a root (default ["langgraph-store"]); values
are stored as JSON with LangGraph's `index` choice (fields to embed, or False), TTL in
minutes, filters and ranked search done by OliviaDB (BM25 and the server's embedder).

With ``index={"embed": ..., "dims": ..., "fields": [...]}`` the application's own embedding
function is used instead of the server's: the text of the indexed fields of an item is embedded on
the client, the vector is stored with the item, and a search query is embedded with the same
function and ranked by cosine similarity. An item has one vector: the texts of its fields (a field
path such as ``"memories[*]"`` can give several) are joined with a newline and embedded together.

``refresh_ttl`` on a get or a search extends the TTL of the items read to their full TTL again. The
server has no call for that, so the item is written again (compare-and-set on the version read) with the
parameters of its first put, which a small document under ``<root[0]>-put/...`` keeps for items that have a
TTL (their index choice and their vector); an item that was written again by someone else in between is
left as it is. ``updated_at`` of a refreshed item is the time of the refresh.
"""

from __future__ import annotations

import re
from collections.abc import Awaitable, Callable, Iterable, Sequence
from datetime import datetime, timezone
from typing import Any, Literal

from langgraph.store.base import (
    BaseStore,
    GetOp,
    IndexConfig,
    Item,
    ListNamespacesOp,
    MatchCondition,
    Op,
    PutOp,
    Result,
    SearchItem,
    SearchOp,
    TTLConfig,
)
from langgraph.store.base.embed import Embeddings, ensure_embeddings, get_text_at_path
from oliviadb import OliviaDbClient, OliviaDbError

from ._aio import AsyncStates, SyncState, drive

Embed = Callable[[list[str]], Awaitable[list[list[float]]]]
EmbedQuery = Callable[[str], Awaitable[list[float]]]


SEARCH_MODES = ("hybrid", "semantic", "lexical")

# A key or a namespace component: non-empty, and without the bytes 0 and 1 the server reserves.
_BAD = re.compile("[\\x00\\x01]")


def _check_key(what: str, v: str) -> None:
    if not isinstance(v, str) or v == "" or _BAD.search(v):
        raise ValueError(f"{what} must be a non-empty string without NUL and U+0001, got {v!r}")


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

    def __init__(
        self,
        client: OliviaDbClient,
        *,
        root: Sequence[str] = ("langgraph-store",),
        index: IndexConfig | None = None,
        search_mode: Literal["hybrid", "semantic", "lexical"] = "hybrid",
        min_score: float | None = None,
        ttl: TTLConfig | None = None,
    ):
        if search_mode not in SEARCH_MODES:
            raise ValueError(f"search_mode must be one of {SEARCH_MODES}, got {search_mode!r}")
        # How a text query is ranked by the server when the store has no `index` of its own:
        # "hybrid" fuses word matching (BM25) and the server's embedder by reciprocal rank (scores
        # about 0.01 to 0.05); "semantic" ranks by the embedder's cosine only (scores are cosines, as
        # in LangGraph's InMemoryStore and PostgresStore); "lexical" ranks by word matching (BM25) alone,
        # with no embedder (scores are BM25 scores; a server before 0.6 refuses it), and returns only the
        # items that share a word with the query. `min_score` leaves out hits that score less, on the scale of the mode.
        # `ttl={"default_ttl": minutes}` (as PostgresStore takes it) is the TTL of a put that gives
        # none: `put(..., ttl=None)` still means no expiry. Setting `store.ttl_config` later does the
        # same, because `BaseStore.put` applies it. Only `default_ttl` is read by this store, a TTL is
        # in minutes and must be positive (OliviaDB/oliviadb#431).
        if ttl is not None:
            default = ttl.get("default_ttl")
            if default is not None and default <= 0:
                raise ValueError(f"default_ttl is in minutes and must be positive, got {default!r}")
            self.ttl_config = ttl
        self.search_mode = search_mode
        self.min_score = min_score
        self.c = client
        self.root = list(root)
        # Where the first-put parameters of items with a TTL are kept (outside the root: not listed
        # as namespaces, not searched).
        self.meta_root = [self.root[0] + "-put", *self.root[1:]]
        self.index_config: IndexConfig | None = None
        self.embeddings: Embeddings | None = None
        if index is not None:
            if index.get("embed") is None:
                raise ValueError("index needs an embed function; leave index out to use the server's embedder")
            self.index_config = {**index}
            self.embeddings = ensure_embeddings(index["embed"])
        self._sync = SyncState(client)
        self._async = AsyncStates(client)

    def _path(self, ns: Sequence[str]) -> list[str]:
        return self.root + list(ns)

    def _meta(self, ns: Sequence[str]) -> list[str]:
        return self.meta_root + list(ns)

    def _rel(self, ns: Sequence[str]) -> tuple[str, ...]:
        return tuple(ns[len(self.root) :])

    # ---- embedding ------------------------------------------------------------------------

    def _fields(self, op: PutOp) -> list[str] | None:
        """The fields to embed for a put, or None: no vector (no client embedder, or index=False)."""
        if self.index_config is None or op.index is False:
            return None
        return list(op.index) if op.index else list(self.index_config.get("fields") or ["$"])

    def _text(self, value: dict[str, Any], fields: list[str]) -> str:
        texts = [t for f in fields for t in get_text_at_path(value, f)]
        return "\n".join(texts)

    def _check_dims(self, vec: list[float]) -> list[float]:
        dims = (self.index_config or {}).get("dims")
        if dims is not None and len(vec) != dims:
            raise ValueError(f"the embedding function returned {len(vec)} values, index dims is {dims}")
        return [float(x) for x in vec]

    # ---- operations -------------------------------------------------------------------------

    def _item(self, it: dict[str, Any]) -> Item:
        return Item(
            value=it["value"],
            key=it["key"],
            namespace=self._rel(it["namespace"]),
            created_at=_dt(it["created_ms"]),
            updated_at=_dt(it["updated_ms"]),
        )

    async def _refresh(self, io: Any, it: dict[str, Any]) -> None:
        """Gives an item with a TTL its whole TTL again (see the module's text)."""
        if it.get("expires_ms") is None:
            return
        ttl_ms = max(1, int(it["expires_ms"]) - int(it["updated_ms"]))
        ns = self._rel(it["namespace"])
        meta = await io.state_get(self._meta(ns), it["key"])
        index = vector = None
        if meta is not None:
            index = meta["value"].get("index")
            vector = meta["value"].get("vector")
        try:
            await io.state_put(
                it["namespace"],
                it["key"],
                it["value"],
                ttl_ms=ttl_ms,
                index=index,
                vector=vector,
                expected_revision=it["revision"] if "revision" in it else it["version"],
            )
        except OliviaDbError as e:
            if e.status not in (409, 412):
                raise
            return  # written by someone else since the read: their TTL stands
        if meta is not None:
            await io.state_put(self._meta(ns), it["key"], meta["value"], ttl_ms=ttl_ms, index=False)

    async def _batch(
        self, io: Any, ops: Iterable[Op], embed: Embed | None, embed_query: EmbedQuery | None
    ) -> list[Result]:
        ops = list(ops)
        # One embedding call for all the puts of the batch.
        texts: list[str] = []
        for op in ops:
            if isinstance(op, PutOp) and op.value is not None:
                f = self._fields(op)
                if f is not None:
                    t = self._text(dict(op.value), f)
                    if t:
                        texts.append(t)
        vectors = iter(await embed(texts) if texts and embed else [])
        out: list[Result] = []
        for op in ops:
            if isinstance(op, (GetOp, PutOp)):
                for c in op.namespace:
                    _check_key("a namespace component", c)
                _check_key("key", op.key)
            if isinstance(op, PutOp) and op.ttl is not None and op.ttl <= 0:
                raise ValueError(f"ttl is in minutes and must be positive, got {op.ttl!r}")
            if isinstance(op, GetOp):
                it = await io.state_get(self._path(op.namespace), op.key)
                if it is not None and op.refresh_ttl:
                    await self._refresh(io, it)
                out.append(self._item(it) if it else None)
            elif isinstance(op, PutOp):
                if op.value is None:
                    await io.state_delete(self._path(op.namespace), op.key)
                    await io.state_delete(self._meta(op.namespace), op.key)
                else:
                    ttl = None if op.ttl is None else int(op.ttl * 60_000)
                    index: Any = False if op.index is False else (list(op.index) if op.index else None)
                    vector = None
                    fields = self._fields(op)
                    # The server indexes the text of the fields it is told to; the vector is ours.
                    if fields is not None and self._text(dict(op.value), fields):
                        vector = self._check_dims(next(vectors))
                    await io.state_put(
                        self._path(op.namespace), op.key, dict(op.value), ttl_ms=ttl, index=index, vector=vector
                    )
                    if ttl is not None:
                        await io.state_put(
                            self._meta(op.namespace),
                            op.key,
                            {"index": index, "vector": vector},
                            ttl_ms=ttl,
                            index=False,
                        )
                    else:
                        await io.state_delete(self._meta(op.namespace), op.key)
                out.append(None)
            elif isinstance(op, SearchOp):
                vec = None
                query: str | None = op.query
                if op.query and self.embeddings is not None and embed_query is not None:
                    vec = self._check_dims(await embed_query(op.query))
                    query = None
                items = await io.state_search_all(
                    self._path(op.namespace_prefix),
                    query=query,
                    vector=vec,
                    filter=op.filter,
                    offset=op.offset,
                    limit=op.limit,
                    only_matches=True if vec is not None or (query and self.search_mode == "lexical") else None,
                    semantic=True if query and self.search_mode == "semantic" else None,
                    lexical=True if query and self.search_mode == "lexical" else None,
                    min_score=self.min_score if op.query else None,
                )
                if op.refresh_ttl:
                    for i in items:
                        await self._refresh(io, i)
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
                all_ns = [self._rel(n) for n in await io.state_namespaces_all(self.root)]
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

    def batch(self, ops: Iterable[Op]) -> list[Result]:
        """Execute a batch of LangGraph store operations synchronously."""
        emb = self.embeddings

        async def embed(texts: list[str]) -> list[list[float]]:
            assert emb is not None
            return emb.embed_documents(texts)

        async def embed_query(q: str) -> list[float]:
            assert emb is not None
            return emb.embed_query(q)

        return drive(self._batch(self._sync, ops, embed, embed_query))

    async def abatch(self, ops: Iterable[Op]) -> list[Result]:
        """Execute a batch of LangGraph store operations asynchronously."""
        emb = self.embeddings

        async def embed(texts: list[str]) -> list[list[float]]:
            assert emb is not None
            return await emb.aembed_documents(texts)

        async def embed_query(q: str) -> list[float]:
            assert emb is not None
            return await emb.aembed_query(q)

        return await self._batch(self._async.get(), ops, embed, embed_query)
