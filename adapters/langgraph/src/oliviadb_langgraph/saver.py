# SPDX-License-Identifier: Apache-2.0
"""LangGraph checkpointer on OliviaDB agent state.

Layout under the namespace root (default ["langgraph", "default"]):
  ckpt/<thread>/<ns>     key = checkpoint id  -> {c: checkpoint (without channel values), m: metadata,
                                                  parent, run: the metadata's run_id (when it has one)}
  blobs/<thread>/<ns>    key = [channel, version] -> one channel value (stored once per version)
  writes/<thread>/<ns>/<checkpoint id>  key = [task id, index] -> a pending write
  parts/<thread>/<ns>    key = [what, ..., i] -> piece i of a value too large for one document
  claims/<thread>/<ns>   key = parent checkpoint id -> its one child (only with `single_writer`)
  tr/<thread>/<ns>       key = transcript id -> {fork: [parent transcript id, fork seq] | null}
  te/<thread>/<ns>/<transcript id>  key = seq (12 digits, zero padded) -> {mid: message id, v: entry value}
Serialized values are the checkpointer's serde output (type, bytes), base64 in JSON. A state
document is limited to 1 MiB (the server's request body limit): a value whose base64 text is
longer than `CHUNK` characters is split into pieces under `parts/`, written before the document
that names them (`{"t": type, "n": pieces, "pk": key prefix}`), so a reader never sees a document
whose pieces are missing, and a retried `put` writes the same pieces again. The
same layout is read and written by the JavaScript package @olivia-db/langgraph.

The methods are written once, as coroutines over the agent-state calls: the asynchronous ones run
on ``AsyncStateClient`` (httpx, no thread per call), the synchronous ones on the blocking client.
"""

from __future__ import annotations

import base64
import heapq
import json
from collections.abc import AsyncGenerator, AsyncIterator, Iterator, Mapping, Sequence
from typing import Any

from langchain_core.runnables import RunnableConfig
from langgraph.checkpoint.base import (
    WRITES_IDX_MAP,
    BaseCheckpointSaver,
    ChannelVersions,
    Checkpoint,
    CheckpointMetadata,
    CheckpointTuple,
    DeltaChannelHistory,
    TranscriptConflictError,
    get_checkpoint_id,
    get_checkpoint_metadata,
    writes_sort_key,
)
from langgraph.checkpoint.serde.types import (
    _Transcript,
    _TranscriptEntry,
    _TranscriptRef,
    _TranscriptWrite,
)
from oliviadb import OliviaDbClient, OliviaDbError

from ._aio import AsyncStates, SyncState, drive
from .serde import revive_interrupts

INTERRUPT = "__interrupt__"  # the channel of the pending write that holds a node's interrupts

# Characters of base64 in one document: a quarter of the 1 MiB request body limit, so that the
# JSON envelope, the key and the encoding of the body never get near it.
CHUNK = 256 * 1024
_ALL = 1 << 62  # no limit: a search reads its pages to the end
BATCH = 50  # checkpoints of a listing whose blobs are read together


def _ns(ns: str) -> str:
    # Namespace components must be non-empty: "" (the root graph) is "-", others "~ns".
    return "-" if ns == "" else "~" + ns


def _unns(s: str) -> str:
    return "" if s == "-" else s[1:]


def _seq(n: int) -> str:
    return f"{n:012d}"


def _thread_id(config: RunnableConfig) -> str:
    """The thread id of a config, refused up front when the server could not keep it: it becomes a
    namespace component, which must be non-empty and without the bytes 0 and 1."""
    return _check_thread(config["configurable"]["thread_id"])


def _check_thread(t: Any) -> str:
    if not isinstance(t, str) or t == "" or "\x00" in t or "\x01" in t:
        raise ValueError(f"thread_id must be a non-empty string without NUL and U+0001, got {t!r}")
    return t


class ConcurrentRunError(RuntimeError):
    """Another run of the same thread saved a checkpoint after the same parent first."""


class OliviaDBSaver(BaseCheckpointSaver[str]):
    """Checkpoints of LangGraph threads in OliviaDB.

    LangGraph does not serialize the runs of one thread: two runs that start from the same
    checkpoint both save a child of it, and one run's inputs are lost from the thread's
    history. With `single_writer=True` a checkpoint takes one child: the first `put` after a
    parent wins (compare-and-set on a claim document) and a second one raises
    `ConcurrentRunError` before it writes anything. Forking a thread from an older checkpoint
    (time travel) is then refused too, so it is off by default.
    """

    def __init__(
        self,
        client: OliviaDbClient,
        *,
        root: Sequence[str] = ("langgraph", "default"),
        serde: Any = None,
        single_writer: bool = False,
    ):
        super().__init__(serde=serde)
        self.c = client
        self.root = list(root)
        self.single_writer = single_writer
        self.chunk = CHUNK
        self._sync = SyncState(client)
        self._async = AsyncStates(client)

    # ---- encoding ----------------------------------------------------------------

    async def _dump(
        self, io: Any, v: Any, thread: str, ns: str, pk: list[Any], typed: tuple[str, bytes] | None = None
    ) -> dict:
        """The value as a document field. A long one is stored in pieces under `parts` with the
        keys `pk + [i]`, and the field names them. `typed` is the value's serialized form, when the
        caller has it already."""
        t, b = typed if typed is not None else self.serde.dumps_typed(v)
        text = base64.b64encode(b).decode()
        if len(text) <= self.chunk:
            return {"t": t, "d": text}
        pieces = [text[i : i + self.chunk] for i in range(0, len(text), self.chunk)]
        for i, piece in enumerate(pieces):
            await io.state_put(self._p("parts", thread, _ns(ns)), json.dumps([*pk, i]), {"d": piece}, index=False)
        return {"t": t, "n": len(pieces), "pk": pk}

    async def _load(self, io: Any, d: dict, thread: str, ns: str) -> Any:
        if "n" in d:
            text = ""
            for i in range(d["n"]):
                it = await io.state_get(self._p("parts", thread, _ns(ns)), json.dumps([*d["pk"], i]))
                if it is None:
                    raise ValueError(f"piece {i} of {d['n']} of a stored value is missing: {d['pk']}")
                text += it["value"]["d"]
            return self.serde.loads_typed((d["t"], base64.b64decode(text)))
        return self.serde.loads_typed((d["t"], base64.b64decode(d["d"])))

    def _p(self, kind: str, *rest: str) -> list[str]:
        return [*self.root, kind, *rest]

    # ---- storage reads (io: SyncState or AsyncStateClient) ------------------------------

    async def _blobs(
        self, io: Any, thread: str, ns: str, versions: ChannelVersions, known: dict[str, Any] | None = None
    ) -> dict[str, Any]:
        """The channel values of one checkpoint: one request for the blobs of all its channels. With
        ``known`` (a dict that lives as long as one listing: a blob is stored once per channel version,
        so neighbouring checkpoints share most of theirs) the blobs read before are not read again."""
        out: dict[str, Any] = {}
        keys = [json.dumps([ch, str(ver)]) for ch, ver in versions.items()]
        cache = known if known is not None else {}
        await self._fetch_blobs(io, thread, ns, [k for k in keys if k not in cache], cache)
        for ch, k in zip(versions, keys, strict=True):
            it = cache[k]
            if it is None or it["value"].get("empty"):
                continue
            out[ch] = await self._load(io, it["value"], thread, ns)
        return out

    async def _fetch_blobs(self, io: Any, thread: str, ns: str, keys: list[str], cache: dict[str, Any]) -> None:
        keys = list(dict.fromkeys(keys))
        if keys:
            found = await io.state_get_many(self._p("blobs", thread, _ns(ns)), keys)
            cache.update(zip(keys, found, strict=True))

    async def _writes_of_thread(self, io: Any, thread: str, ns: str) -> dict[str, list[dict]]:
        """The pending writes of every checkpoint of a thread namespace, by checkpoint id: one
        prefix listing (pages of 1,000 documents) instead of one listing per checkpoint."""
        prefix = self._p("writes", thread, _ns(ns))
        out: dict[str, list[dict]] = {}
        for it in await io.state_search_all(prefix, limit=_ALL):
            where = it["namespace"]
            if len(where) == len(prefix) + 1:
                out.setdefault(where[-1], []).append(it)
        return out

    async def _writes(
        self, io: Any, thread: str, ns: str, cid: str, known: dict[str, list[dict]] | None = None
    ) -> list[tuple[str, str, Any]]:
        items = (
            known.get(cid, []) if known is not None else await self._all(io, self._p("writes", thread, _ns(ns), cid))
        )
        ws = [i["value"] for i in items]
        ws.sort(key=lambda w: writes_sort_key(w["task_path"], w["task_id"], w["idx"]))
        out = []
        for w in ws:
            v = await self._load(io, w["v"], thread, ns)
            out.append((w["task_id"], w["channel"], revive_interrupts(v) if w["channel"] == INTERRUPT else v))
        return out

    async def _all(self, io: Any, namespace: list[str], reverse: bool = False) -> list[dict]:
        return await io.state_list_all(namespace, reverse=reverse)

    async def _spaces(self, io: Any, prefix: list[str], max_depth: int | None = None) -> list[list[str]]:
        return await io.state_namespaces_all(prefix, max_depth)

    async def _tuple(
        self,
        io: Any,
        thread: str,
        ns: str,
        item: dict,
        config: RunnableConfig | None = None,
        blobs: dict[str, Any] | None = None,
        writes: dict[str, list[dict]] | None = None,
        ck: Checkpoint | None = None,
    ) -> CheckpointTuple:
        v = item["value"]
        cid = item["key"]
        if ck is None:
            ck = await self._load(io, v["c"], thread, ns)
        parent = v.get("parent")
        return CheckpointTuple(
            config=config or {"configurable": {"thread_id": thread, "checkpoint_ns": ns, "checkpoint_id": cid}},
            checkpoint={**ck, "channel_values": await self._blobs(io, thread, ns, ck["channel_versions"], blobs)},
            metadata=await self._load(io, v["m"], thread, ns),
            parent_config={"configurable": {"thread_id": thread, "checkpoint_ns": ns, "checkpoint_id": parent}}
            if parent
            else None,
            pending_writes=await self._writes(io, thread, ns, cid, writes),
        )

    # ---- get_tuple, list ----------------------------------------------------------------

    async def _get_tuple(self, io: Any, config: RunnableConfig) -> CheckpointTuple | None:
        thread = _thread_id(config)
        ns = config["configurable"].get("checkpoint_ns", "")
        cid = get_checkpoint_id(config)
        if cid:
            it = await io.state_get(self._p("ckpt", thread, _ns(ns)), cid)
            return await self._tuple(io, thread, ns, it, config) if it else None
        last = await io.state_list(self._p("ckpt", thread, _ns(ns)), limit=1, reverse=True)
        return await self._tuple(io, thread, ns, last[0]) if last else None

    async def _list(
        self,
        io: Any,
        config: RunnableConfig | None,
        filter: dict[str, Any] | None,
        before: RunnableConfig | None,
        limit: int | None,
    ) -> AsyncGenerator[CheckpointTuple, None]:
        if config:
            threads = [_thread_id(config)]
        else:
            ns_all = await self._spaces(io, self._p("ckpt"), len(self.root) + 2)
            threads = sorted({n[len(self.root) + 1] for n in ns_all})
        want_ns = config["configurable"].get("checkpoint_ns") if config else None
        want_id = get_checkpoint_id(config) if config else None
        before_id = get_checkpoint_id(before) if before else None
        # One stream per (thread, namespace), newest first. A listing over all threads merges the
        # streams by checkpoint id, so `limit` gives the newest checkpoints overall, as PostgresSaver
        # does (ordered by checkpoint id over every thread), not the newest of the first thread by
        # name (OliviaDB/oliviadb#431). Checkpoint ids are time-ordered (UUIDv6).
        streams: list[tuple[str, str, str]] = []  # (thread, namespace, its encoded name)
        for thread in threads:
            if want_ns is not None:
                streams.append((thread, want_ns, _ns(want_ns)))  # named: no listing of the namespaces
                continue
            for enc in [n[-1] for n in await self._spaces(io, self._p("ckpt", thread))]:
                streams.append((thread, _unns(enc), enc))
        # A listing without a limit reads the whole history: its checkpoints' pending writes come
        # from one prefix listing per namespace when many checkpoints match. With a limit, or when a
        # filter matches only a handful of checkpoints on a long thread, writes are read per
        # matched checkpoint instead of scanning every write of the thread (OliviaDB/oliviadb#883).
        # With a metadata filter and a limit, read full checkpoint pages so non-matching steps are
        # not fetched one per request.
        scan = limit is None
        page = 1000 if (limit is None or filter or want_id) else max(1, min(limit, 1000))
        sources = [self._ckpt_stream(io, thread, ns, enc, want_id, before_id, page) for thread, ns, enc in streams]
        merged = sources[0] if len(sources) == 1 else self._merge(sources)
        blobs: dict[tuple[str, str], dict[str, Any]] = {}
        writes: dict[tuple[str, str], dict[str, list[dict]]] = {}
        seen_ns: dict[tuple[str, str], int] = {}
        done = limit is not None and limit <= 0
        try:
            while not done:
                batch: list[tuple[str, str, dict]] = []
                # The next checkpoints (at most BATCH), after the metadata filter and the limit.
                while len(batch) < BATCH and not done:
                    try:
                        thread, ns, item = await merged.__anext__()
                    except StopAsyncIteration:
                        done = True
                        break
                    seen_ns[thread, ns] = seen_ns.get((thread, ns), 0) + 1
                    if filter:
                        md = await self._load(io, item["value"]["m"], thread, ns)
                        if not all(md.get(k) == v for k, v in filter.items()):
                            continue
                    batch.append((thread, ns, item))
                    if limit is not None:
                        limit -= 1
                        if limit <= 0:  # the last one asked for: no page beyond it is read
                            done = True
                # Their channel values: the distinct blobs of the whole batch, in pages of 100 keys.
                cks = [await self._load(io, item["value"]["c"], thread, ns) for thread, ns, item in batch]
                wanted: dict[tuple[str, str], list[str]] = {}
                for (thread, ns, _), ck in zip(batch, cks, strict=True):
                    cache = blobs.setdefault((thread, ns), {})
                    wanted.setdefault((thread, ns), []).extend(
                        k
                        for k in (json.dumps([ch, str(ver)]) for ch, ver in ck["channel_versions"].items())
                        if k not in cache
                    )
                for (thread, ns), keys in wanted.items():
                    await self._fetch_blobs(io, thread, ns, keys, blobs[thread, ns])
                if scan:
                    counts: dict[tuple[str, str], int] = {}
                    for thread, ns, _ in batch:
                        counts[thread, ns] = counts.get((thread, ns), 0) + 1
                    for (thread, ns), matched in counts.items():
                        if (thread, ns) not in writes and (
                            not done or matched > max(1, seen_ns.get((thread, ns), matched) // 250)
                        ):
                            writes[thread, ns] = await self._writes_of_thread(io, thread, ns)
                for (thread, ns, item), ck in zip(batch, cks, strict=True):
                    yield await self._tuple(
                        io, thread, ns, item, blobs=blobs[thread, ns], writes=writes.get((thread, ns)), ck=ck
                    )
        finally:
            await merged.aclose()

    async def _ckpt_stream(
        self, io: Any, thread: str, ns: str, enc: str, want_id: str | None, before_id: str | None, page: int
    ) -> AsyncGenerator[tuple[str, str, dict], None]:
        """The checkpoints of one (thread, namespace), newest first, read a page at a time."""
        if want_id:
            if before_id and want_id >= before_id:
                return
            it = await io.state_get(self._p("ckpt", thread, enc), want_id)
            if it is not None:
                yield thread, ns, it
            return
        # A reverse listing may start after a key (the state list's `after`: "a key to list after,
        # before, reversed"): with `before` it starts there, and no page of newer checkpoints is read
        # and thrown away (OliviaDB/oliviadb#430: one request per `limit` checkpoints newer than it).
        after = before_id
        while True:
            r = await io.state_list_page(self._p("ckpt", thread, enc), after, page, True)
            for item in r["items"]:
                if not (before_id and item["key"] >= before_id):
                    yield thread, ns, item
            after = r.get("next")
            if not after or not r["items"]:
                return

    async def _merge(
        self, sources: list[AsyncGenerator[tuple[str, str, dict], None]]
    ) -> AsyncGenerator[tuple[str, str, dict], None]:
        """The streams in order of checkpoint id, newest first (read to the end, then merged)."""
        lists: list[list[tuple[str, str, dict]]] = []
        for src in sources:
            entries = []
            async for e in src:
                entries.append(e)
            lists.append(entries)
        for e in heapq.merge(*lists, key=lambda e: e[2]["key"], reverse=True):
            yield e

    # ---- put, put_writes ------------------------------------------------------------------

    async def _put(
        self,
        io: Any,
        config: RunnableConfig,
        checkpoint: Checkpoint,
        metadata: CheckpointMetadata,
        new_versions: ChannelVersions,
    ) -> RunnableConfig:
        c = checkpoint.copy()
        thread = _thread_id(config)
        ns = config["configurable"]["checkpoint_ns"]
        values: dict[str, Any] = c.pop("channel_values")  # type: ignore[misc]
        values, commit = await self._put_transcripts(io, config, checkpoint["id"], values, new_versions)
        md = get_checkpoint_metadata(config, metadata)
        if self.single_writer:
            await self._claim(io, thread, ns, config["configurable"].get("checkpoint_id"), checkpoint["id"])
        for ch, ver in new_versions.items():
            v = await self._dump(io, values[ch], thread, ns, ["b", ch, str(ver)]) if ch in values else {"empty": True}
            await io.state_put(self._p("blobs", thread, _ns(ns)), json.dumps([ch, str(ver)]), v, index=False)
        await commit()
        doc = {
            "c": await self._dump(io, c, thread, ns, ["c", checkpoint["id"]]),
            "m": await self._dump(io, md, thread, ns, ["m", checkpoint["id"]]),
            "parent": config["configurable"].get("checkpoint_id"),
        }
        if md.get("run_id"):
            doc["run"] = str(md["run_id"])  # lets delete_for_runs find the checkpoints of a run
        await io.state_put(self._p("ckpt", thread, _ns(ns)), checkpoint["id"], doc, index=False)
        return {"configurable": {"thread_id": thread, "checkpoint_ns": ns, "checkpoint_id": checkpoint["id"]}}

    async def _claim(self, io: Any, thread: str, ns: str, parent: str | None, cid: str) -> None:
        where = self._p("claims", thread, _ns(ns))
        key = parent or "-"
        try:
            await io.state_put(where, key, {"id": cid}, index=False, expected_revision=0)
        except OliviaDbError as e:
            if e.status not in (409, 412):
                raise
            held = await io.state_get(where, key)
            if held is None or held["value"].get("id") != cid:  # the same id: a retried put
                raise ConcurrentRunError(
                    f"thread {thread!r} was continued from checkpoint {parent!r} by another run"
                ) from e

    async def _put_writes(
        self, io: Any, config: RunnableConfig, writes: Sequence[tuple[str, Any]], task_id: str, task_path: str
    ) -> None:
        thread = _thread_id(config)
        ns = config["configurable"].get("checkpoint_ns", "")
        cid = config["configurable"]["checkpoint_id"]
        where = self._p("writes", thread, _ns(ns), cid)
        for idx, (ch, v) in enumerate(writes):
            i = WRITES_IDX_MAP.get(ch, idx)
            typed = self.serde.dumps_typed(v)
            # A retried task keeps the first write. The compare-and-set below (version 0) already
            # refuses a second write of a document, so a value that fits one document needs no read
            # first; one in pieces does, because its pieces are written before the document and a
            # retry must not overwrite the first write's pieces.
            if (
                i >= 0
                and 4 * -(-len(typed[1]) // 3) > self.chunk
                and await io.state_get(where, json.dumps([task_id, i])) is not None
            ):
                continue
            rec = {
                "task_id": task_id,
                "idx": i,
                "channel": ch,
                "v": await self._dump(io, v, thread, ns, ["w", cid, task_id, i], typed),
                "task_path": task_path,
            }
            try:
                # Regular writes are written once (a retried task keeps the first); special
                # channels (negative index) are replaced.
                await io.state_put(
                    where, json.dumps([task_id, i]), rec, index=False, expected_revision=0 if i >= 0 else None
                )
            except OliviaDbError as e:
                if e.status != 409:
                    raise

    # ---- transcripts (beta in langgraph-checkpoint 4.4) -------------------------------------

    async def _checkpoint_refs(
        self, io: Any, thread: str, ns: str, cid: str, channels: Sequence[str]
    ) -> dict[str, _TranscriptRef]:
        """The transcript pointers a stored checkpoint holds on `channels`."""
        saved = await io.state_get(self._p("ckpt", thread, _ns(ns)), cid) if cid else None
        if saved is None:
            return {}
        versions = (await self._load(io, saved["value"]["c"], thread, ns))["channel_versions"]
        refs: dict[str, _TranscriptRef] = {}
        for k in channels:
            blob = await io.state_get(self._p("blobs", thread, _ns(ns)), json.dumps([k, str(versions.get(k, ""))]))
            if blob is not None and not blob["value"].get("empty"):
                value = await self._load(io, blob["value"], thread, ns)
                if isinstance(value, _TranscriptRef):
                    refs[k] = value
        return refs

    async def _transcript_fork(self, io: Any, thread: str, ns: str, tid: str) -> tuple[bool, tuple[str, int] | None]:
        it = await io.state_get(self._p("tr", thread, _ns(ns)), tid)
        if it is None:
            return False, None
        f = it["value"].get("fork")
        return True, (f[0], int(f[1])) if f else None

    async def _last_seq(self, io: Any, thread: str, ns: str, tid: str, fork: tuple[str, int] | None) -> int:
        last = await io.state_list(self._p("te", thread, _ns(ns), tid), limit=1, reverse=True)
        return int(last[0]["key"]) if last else (fork[1] if fork else 0)

    async def _put_transcripts(
        self, io: Any, config: RunnableConfig, cid: str, values: dict[str, Any], new_versions: ChannelVersions
    ) -> tuple[dict[str, Any], Any]:
        """Checks each `_TranscriptWrite` against the rules on that type and replaces it with its
        pointer. Returns the values to store and a coroutine function that stores the entries (called
        once the blobs are written, before the checkpoint)."""
        writes = {
            k: _TranscriptWrite(v.transcript_id, v.head, v.head) if isinstance(v, _TranscriptRef) else v
            for k, v in values.items()
            if isinstance(v, (_TranscriptWrite, _TranscriptRef))
        }

        async def nothing() -> None:
            return None

        if not writes:
            return values, nothing
        stored_values = {**values, **{k: _TranscriptRef(w.transcript_id, w.head) for k, w in writes.items()}}
        thread = _thread_id(config)
        ns = config["configurable"]["checkpoint_ns"]
        for w in writes.values():
            for e in w.entries:
                if not (isinstance(e.message_id, str) and e.message_id):
                    raise ValueError(f"transcript {w.transcript_id}: entry {e.seq} needs a non-empty message_id")
        if await io.state_get(self._p("ckpt", thread, _ns(ns)), cid) is not None:
            stored_refs = await self._checkpoint_refs(io, thread, ns, cid, list(writes))
            for k, w in writes.items():
                if stored_refs.get(k) != _TranscriptRef(w.transcript_id, w.head):
                    raise ValueError(f"replay of checkpoint {cid} changes the pointer on {k}")
                for e in w.entries:
                    st = await io.state_get(self._p("te", thread, _ns(ns), w.transcript_id), _seq(e.seq))
                    if st is None or st["value"]["mid"] != e.message_id:
                        raise TranscriptConflictError(
                            f"replay of checkpoint {cid} changes entry {e.seq} of transcript {w.transcript_id}"
                        )
            return stored_values, nothing
        parent_refs = await self._checkpoint_refs(
            io, thread, ns, config["configurable"].get("checkpoint_id") or "", list(writes)
        )
        parent_heads = {r.transcript_id: r.head for r in parent_refs.values()}
        # transcript id -> (fork point, entries this put adds)
        staged: dict[str, tuple[tuple[str, int] | None, bool, list[_TranscriptEntry]]] = {}
        for k, w in writes.items():
            tid = w.transcript_id
            if tid in staged:
                raise ValueError(f"transcript {tid}: written twice in one put")
            if w.entries and k not in new_versions:
                raise ValueError(f"transcript {tid}: entries on unversioned channel {k}")
            if (w.parent_transcript_id is None) != (w.fork_seq is None):
                raise ValueError(f"transcript {tid}: parent_transcript_id and fork_seq go together")
            given = (
                None if w.parent_transcript_id is None or w.fork_seq is None else (w.parent_transcript_id, w.fork_seq)
            )
            known, fork = await self._transcript_fork(io, thread, ns, tid)
            if known:
                if given is not None and given != fork:
                    raise ValueError(f"transcript {tid}: fork point differs from its own")
                if k not in new_versions:
                    if not (w.base == w.head and 0 <= w.head <= await self._last_seq(io, thread, ns, tid, fork)):
                        raise ValueError(
                            f"transcript {tid}: a carried pointer must name stored entries, got head {w.head}"
                        )
                    staged[tid] = (fork, False, [])
                    continue
                if tid not in parent_heads:
                    raise ValueError(f"transcript {tid}: the parent checkpoint does not point at it")
                if w.base != parent_heads[tid]:
                    raise ValueError(
                        f"transcript {tid}: base {w.base} is not the parent checkpoint's head {parent_heads[tid]}"
                    )
            else:
                if k not in new_versions:
                    raise ValueError(f"transcript {tid}: a carried pointer must name a stored transcript")
                if given is not None:
                    pknown, pfork = await self._transcript_fork(io, thread, ns, given[0])
                    if not pknown or not (0 <= given[1] <= await self._last_seq(io, thread, ns, given[0], pfork)):
                        raise ValueError(f"transcript {tid}: no stored parent entry at fork_seq {given[1]}")
                    if parent_heads.get(given[0], -1) < given[1]:
                        raise ValueError(
                            f"transcript {tid}: the parent checkpoint does not point at {given[0]} "
                            f"through fork_seq {given[1]}"
                        )
                fork = given
                if w.base != (given[1] if given else 0):
                    raise ValueError(
                        f"transcript {tid}: base of a new transcript must be its fork_seq or 0, got {w.base}"
                    )
            seqs = [e.seq for e in w.entries]
            if w.head < w.base or seqs != list(range(w.base + 1, w.head + 1)):
                raise ValueError(f"transcript {tid}: entries must be seqs {w.base + 1}..{w.head}, got {seqs}")
            for s in seqs:
                if await io.state_get(self._p("te", thread, _ns(ns), tid), _seq(s)) is not None:
                    raise TranscriptConflictError(f"transcript {tid} already holds an entry in {w.base + 1}..{w.head}")
            staged[tid] = (fork, not known, list(w.entries))

        async def commit() -> None:
            for tid, (fork, new, entries) in staged.items():
                where = self._p("te", thread, _ns(ns), tid)
                for e in entries:
                    try:
                        # A second writer of the same seq loses: entries are never replaced.
                        await io.state_put(
                            where,
                            _seq(e.seq),
                            {"mid": e.message_id, "v": await self._dump(io, e.value, thread, ns, ["e", tid, e.seq])},
                            index=False,
                            expected_revision=0,
                        )
                    except OliviaDbError as err:
                        if err.status == 409:
                            raise TranscriptConflictError(f"transcript {tid} already holds entry {e.seq}") from err
                        raise
                if new:
                    await io.state_put(
                        self._p("tr", thread, _ns(ns)), tid, {"fork": list(fork) if fork else None}, index=False
                    )

        return stored_values, commit

    async def _get_transcript(self, io: Any, config: RunnableConfig, ref: _TranscriptRef) -> _Transcript:
        thread = _thread_id(config)
        ns = config["configurable"].get("checkpoint_ns", "")
        tid: str | None = ref.transcript_id
        head = ref.head
        entries: list[_TranscriptEntry] = []
        has_later = False
        first = True
        while tid is not None:
            _, fork = await self._transcript_fork(io, thread, ns, tid)
            floor = fork[1] if fork else 0
            for it in await self._all(io, self._p("te", thread, _ns(ns), tid)):
                seq = int(it["key"])
                if first and seq > ref.head:
                    has_later = True
                if floor < seq <= head:
                    entries.append(
                        _TranscriptEntry(seq, it["value"]["mid"], await self._load(io, it["value"]["v"], thread, ns))
                    )
            first = False
            tid, head = (fork[0], min(head, fork[1])) if fork else (None, 0)
        if len(entries) != ref.head:
            raise ValueError(f"transcript {ref.transcript_id}: {len(entries)} entries through head {ref.head}")
        return _Transcript(ref.transcript_id, sorted(entries, key=lambda e: e.seq), has_later)

    # ---- delta channels --------------------------------------------------------------------

    async def _delta_history(
        self, io: Any, config: RunnableConfig, channels: Sequence[str]
    ) -> Mapping[str, DeltaChannelHistory]:
        """Walks the parent chain once for all channels. A channel ends at the nearest ancestor whose
        blob for it is not empty (its seed); that ancestor's own writes are collected, older ones are
        subsumed by the seed."""
        if not channels:
            return {}
        thread = _thread_id(config)
        ns = config["configurable"].get("checkpoint_ns", "")
        cid = get_checkpoint_id(config)
        if not cid:
            last = await io.state_list(self._p("ckpt", thread, _ns(ns)), limit=1, reverse=True)
            cid = last[0]["key"] if last else ""
        target = await io.state_get(self._p("ckpt", thread, _ns(ns)), cid) if cid else None
        current = target["value"].get("parent") if target else None
        collected: dict[str, list[tuple[str, str, Any]]] = {c: [] for c in channels}
        seeds: dict[str, Any] = {}
        remaining = set(channels)
        while current and remaining:
            entry = await io.state_get(self._p("ckpt", thread, _ns(ns)), current)
            if entry is None:
                break
            versions = (await self._load(io, entry["value"]["c"], thread, ns)).get("channel_versions", {})
            here: dict[str, Any] = {}
            for ch in remaining:
                ver = versions.get(ch)
                if ver is None:
                    continue
                blob = await io.state_get(self._p("blobs", thread, _ns(ns)), json.dumps([ch, str(ver)]))
                if blob is None or blob["value"].get("empty"):
                    continue
                here[ch] = await self._load(io, blob["value"], thread, ns)
            for tid_, ch, v in reversed(await self._writes(io, thread, ns, current)):
                if ch in remaining:
                    collected[ch].append((tid_, ch, v))
            for ch, v in here.items():
                seeds[ch] = v
                remaining.discard(ch)
            current = entry["value"].get("parent")
        result: dict[str, DeltaChannelHistory] = {}
        for ch in channels:
            h: DeltaChannelHistory = {"writes": list(reversed(collected[ch]))}
            if ch in seeds:
                h["seed"] = seeds[ch]
            result[ch] = h
        return result

    # ---- delete, copy, prune -----------------------------------------------------------------

    async def _delete_thread(self, io: Any, thread_id: str) -> None:
        _check_thread(thread_id)
        # The checkpoints go first: a thread that is half deleted has no checkpoint to resume from.
        for kind in ("ckpt", "claims", "writes", "blobs", "parts", "te", "tr"):
            await io.state_delete(self._p(kind, thread_id), prefix=True)

    async def _drop_parts(
        self, io: Any, thread: str, ns: str, dead: set[str], live_blobs: set[str] | None = None
    ) -> None:
        """Deletes the pieces of the checkpoints `dead` (their checkpoint, metadata and writes), and,
        with `live_blobs`, those of channel values no kept checkpoint names."""
        where = self._p("parts", thread, _ns(ns))
        for it in await self._all(io, where):
            k = json.loads(it["key"])
            if (k[0] in ("c", "m", "w") and k[1] in dead) or (
                k[0] == "b" and live_blobs is not None and json.dumps([k[1], k[2]]) not in live_blobs
            ):
                await io.state_delete(where, it["key"])

    async def _delete_for_runs(self, io: Any, run_ids: Sequence[str]) -> None:
        for rid in run_ids:
            while True:
                hits = await io.state_search(self._p("ckpt"), filter={"run": str(rid)}, limit=200)
                if not hits:
                    break
                for h in hits:
                    await io.state_delete(h["namespace"], h["key"])
                    thread_ns = h["namespace"][len(self.root) + 1 :]
                    await io.state_delete(self._p("writes", *thread_ns, h["key"]), prefix=True)
                    await self._drop_parts(io, thread_ns[0], _unns(thread_ns[1]), {h["key"]})

    async def _copy_thread(self, io: Any, src: str, dst: str) -> None:
        _check_thread(src)
        _check_thread(dst)
        # Data before the checkpoints that point at it, so the target never shows a checkpoint
        # whose values are missing.
        for kind in ("parts", "blobs", "writes", "tr", "te", "claims", "ckpt"):
            n = len(self.root) + 2
            for space in await self._spaces(io, self._p(kind, src)):
                for it in await self._all(io, space):
                    await io.state_put(self._p(kind, dst, *space[n:]), it["key"], it["value"], index=False)

    async def _prune(self, io: Any, thread_ids: Sequence[str], strategy: str) -> None:
        if strategy not in ("keep_latest", "delete"):
            raise ValueError(f"unknown prune strategy {strategy!r}")
        for thread in thread_ids:  # all of them first: a bad one must not leave the others half done
            _check_thread(thread)
        for thread in thread_ids:
            if strategy == "delete":
                await self._delete_thread(io, thread)
                continue
            for space in await self._spaces(io, self._p("ckpt", thread)):
                await self._prune_ns(io, thread, _unns(space[-1]))

    async def _prune_ns(self, io: Any, thread: str, ns: str) -> None:
        """Keeps the newest checkpoint of the namespace, its writes and its values. For a channel that
        the checkpoint's metadata lists in ``counters_since_delta_snapshot`` (a DeltaChannel) and that
        holds no value in it, the ancestors back to the nearest one that holds a value (the seed) stay
        too, with their writes: the channel is rebuilt from them. Transcripts are not pruned."""
        docs = {i["key"]: i["value"] for i in await self._all(io, self._p("ckpt", thread, _ns(ns)))}
        if not docs:
            return
        latest = max(docs)
        keep = {latest}
        md = await self._load(io, docs[latest]["m"], thread, ns)
        delta = set((md.get("counters_since_delta_snapshot") or {}).keys())
        blobs_ns = self._p("blobs", thread, _ns(ns))
        live: set[str] = set()  # blob keys that stay
        cur: str | None = latest
        while cur is not None and cur in docs:
            keep.add(cur)
            versions = (await self._load(io, docs[cur]["c"], thread, ns)).get("channel_versions", {})
            for ch, ver in versions.items():
                live.add(json.dumps([ch, str(ver)]))
            for ch in list(delta):
                blob = await io.state_get(blobs_ns, json.dumps([ch, str(versions.get(ch, ""))]))
                if blob is not None and not blob["value"].get("empty"):
                    delta.discard(ch)
            if not delta:
                break
            cur = docs[cur].get("parent")
        for cid in docs:
            if cid in keep:
                continue
            await io.state_delete(self._p("ckpt", thread, _ns(ns)), cid)
            await io.state_delete(self._p("writes", thread, _ns(ns), cid), prefix=True)
        await self._drop_parts(io, thread, ns, set(docs) - keep, live)
        for b in await self._all(io, blobs_ns):
            if b["key"] not in live:
                await io.state_delete(blobs_ns, b["key"])

    # ---- BaseCheckpointSaver: synchronous --------------------------------------------------------

    def get_tuple(self, config: RunnableConfig) -> CheckpointTuple | None:
        """Fetch the checkpoint addressed by ``config`` (or the newest on the thread), or ``None``."""
        return drive(self._get_tuple(self._sync, config))

    def list(
        self,
        config: RunnableConfig | None,
        *,
        filter: dict[str, Any] | None = None,
        before: RunnableConfig | None = None,
        limit: int | None = None,
    ) -> Iterator[CheckpointTuple]:
        """Yield checkpoints newest-first matching ``config``, ``filter``, ``before``, and ``limit``."""
        it = self._list(self._sync, config, filter, before, limit)
        try:
            while True:
                try:
                    yield drive(it.__anext__())
                except StopAsyncIteration:
                    return
        finally:
            drive(it.aclose())

    def put(
        self,
        config: RunnableConfig,
        checkpoint: Checkpoint,
        metadata: CheckpointMetadata,
        new_versions: ChannelVersions,
    ) -> RunnableConfig:
        """Store ``checkpoint``, its channel blobs, and ``metadata``; returns the new checkpoint config."""
        return drive(self._put(self._sync, config, checkpoint, metadata, new_versions))

    def put_writes(
        self, config: RunnableConfig, writes: Sequence[tuple[str, Any]], task_id: str, task_path: str = ""
    ) -> None:
        """Store intermediate pending ``writes`` associated with ``config`` and ``task_id``."""
        drive(self._put_writes(self._sync, config, writes, task_id, task_path))

    def delete_thread(self, thread_id: str) -> None:
        """Delete all checkpoints, writes, blobs, claims, and transcripts for ``thread_id``."""
        drive(self._delete_thread(self._sync, thread_id))

    def delete_for_runs(self, run_ids: Sequence[str]) -> None:
        """Delete checkpoints and their writes associated with any run id in ``run_ids``."""
        drive(self._delete_for_runs(self._sync, run_ids))

    def copy_thread(self, source_thread_id: str, target_thread_id: str) -> None:
        """Copy all stored checkpoint state from ``source_thread_id`` to ``target_thread_id``."""
        drive(self._copy_thread(self._sync, source_thread_id, target_thread_id))

    def prune(self, thread_ids: Sequence[str], *, strategy: str = "keep_latest") -> None:
        """Prune checkpoint history for ``thread_ids`` (``"keep_latest"`` or ``"delete"``). Raises
        ``ValueError`` on an unknown strategy."""
        drive(self._prune(self._sync, thread_ids, strategy))

    def get_transcript(self, *, config: RunnableConfig, ref: _TranscriptRef) -> _Transcript:
        """Read a stored transcript referenced by ``ref`` under ``config``."""
        return drive(self._get_transcript(self._sync, config, ref))

    def get_delta_channel_history(
        self, *, config: RunnableConfig, channels: Sequence[str]
    ) -> Mapping[str, DeltaChannelHistory]:
        """Reconstruct delta channel seeds and subsequent writes for ``channels`` up to ``config``."""
        return drive(self._delta_history(self._sync, config, channels))

    def get_next_version(self, current: str | int | None, channel: None) -> str | int:  # type: ignore[override]
        """A channel's next version: strings that sort as numbers (the integer part plus one, then a random
        fraction), but a thread whose versions are integers goes on with integers. LangGraph.js 0.6.0 wrote
        integers, and strings and integers do not compare with each other (``get_new_channel_versions``), so a
        thread must not mix them (OliviaDB/oliviadb#546). The JavaScript package does the same."""
        import random

        if isinstance(current, int):
            return current + 1
        v = 0 if current is None else int(str(current).split(".")[0])
        return f"{v + 1:032}.{random.random():016}"

    # ---- asynchronous: the same coroutines on the httpx client, no thread per call ------------------

    async def aget_tuple(self, config: RunnableConfig) -> CheckpointTuple | None:
        """Async equivalent of :meth:`get_tuple`."""
        return await self._get_tuple(self._async.get(), config)

    async def alist(
        self,
        config: RunnableConfig | None,
        *,
        filter: dict[str, Any] | None = None,
        before: RunnableConfig | None = None,
        limit: int | None = None,
    ) -> AsyncIterator[CheckpointTuple]:
        """Async equivalent of :meth:`list`."""
        async for t in self._list(self._async.get(), config, filter, before, limit):
            yield t

    async def aput(
        self,
        config: RunnableConfig,
        checkpoint: Checkpoint,
        metadata: CheckpointMetadata,
        new_versions: ChannelVersions,
    ) -> RunnableConfig:
        """Async equivalent of :meth:`put`."""
        return await self._put(self._async.get(), config, checkpoint, metadata, new_versions)

    async def aput_writes(
        self, config: RunnableConfig, writes: Sequence[tuple[str, Any]], task_id: str, task_path: str = ""
    ) -> None:
        """Async equivalent of :meth:`put_writes`."""
        await self._put_writes(self._async.get(), config, writes, task_id, task_path)

    async def adelete_thread(self, thread_id: str) -> None:
        """Async equivalent of :meth:`delete_thread`."""
        await self._delete_thread(self._async.get(), thread_id)

    async def adelete_for_runs(self, run_ids: Sequence[str]) -> None:
        """Async equivalent of :meth:`delete_for_runs`."""
        await self._delete_for_runs(self._async.get(), run_ids)

    async def acopy_thread(self, source_thread_id: str, target_thread_id: str) -> None:
        """Async equivalent of :meth:`copy_thread`."""
        await self._copy_thread(self._async.get(), source_thread_id, target_thread_id)

    async def aprune(self, thread_ids: Sequence[str], *, strategy: str = "keep_latest") -> None:
        """Async equivalent of :meth:`prune`."""
        await self._prune(self._async.get(), thread_ids, strategy)

    async def aget_transcript(self, *, config: RunnableConfig, ref: _TranscriptRef) -> _Transcript:
        """Async equivalent of :meth:`get_transcript`."""
        return await self._get_transcript(self._async.get(), config, ref)

    async def aget_delta_channel_history(
        self, *, config: RunnableConfig, channels: Sequence[str]
    ) -> Mapping[str, DeltaChannelHistory]:
        """Async equivalent of :meth:`get_delta_channel_history`."""
        return await self._delta_history(self._async.get(), config, channels)
