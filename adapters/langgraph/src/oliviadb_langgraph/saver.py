# SPDX-License-Identifier: Apache-2.0
"""LangGraph checkpointer on OliviaDB agent state.

Layout under the namespace root (default ["langgraph", "default"]):
  ckpt/<thread>/<ns>     key = checkpoint id  -> checkpoint (without channel values), metadata, parent
  blobs/<thread>/<ns>    key = [channel, version] -> one channel value (stored once per version)
  writes/<thread>/<ns>/<checkpoint id>  key = [task id, index] -> a pending write
Serialized values are the checkpointer's serde output (type, bytes), base64 in JSON.
"""

from __future__ import annotations

import asyncio
import base64
import json
from collections.abc import AsyncIterator, Iterator, Sequence
from typing import Any

from langchain_core.runnables import RunnableConfig
from langgraph.checkpoint.base import (
    WRITES_IDX_MAP,
    BaseCheckpointSaver,
    ChannelVersions,
    Checkpoint,
    CheckpointMetadata,
    CheckpointTuple,
    get_checkpoint_id,
    get_checkpoint_metadata,
    writes_sort_key,
)
from oliviadb import OliviaDbClient, OliviaDbError


def _ns(ns: str) -> str:
    # Namespace components must be non-empty: "" (the root graph) is "-", others "~ns".
    return "-" if ns == "" else "~" + ns


def _unns(s: str) -> str:
    return "" if s == "-" else s[1:]


class OliviaDBSaver(BaseCheckpointSaver[str]):
    """Checkpoints of LangGraph threads in OliviaDB."""

    def __init__(self, client: OliviaDbClient, *, root: Sequence[str] = ("langgraph", "default"), serde: Any = None):
        super().__init__(serde=serde)
        self.c = client
        self.root = list(root)

    # ---- encoding ----------------------------------------------------------------

    def _dump(self, v: Any) -> dict:
        t, b = self.serde.dumps_typed(v)
        return {"t": t, "d": base64.b64encode(b).decode()}

    def _load(self, d: dict) -> Any:
        return self.serde.loads_typed((d["t"], base64.b64decode(d["d"])))

    def _p(self, kind: str, *rest: str) -> list[str]:
        return [*self.root, kind, *rest]

    def _blobs(self, thread: str, ns: str, versions: ChannelVersions) -> dict[str, Any]:
        out: dict[str, Any] = {}
        for ch, ver in versions.items():
            it = self.c.state_get(self._p("blobs", thread, _ns(ns)), json.dumps([ch, str(ver)]))
            if it is None or it["value"].get("empty"):
                continue
            out[ch] = self._load(it["value"])
        return out

    def _writes(self, thread: str, ns: str, cid: str) -> list[tuple[str, str, Any]]:
        items = self._all(self._p("writes", thread, _ns(ns), cid))
        ws = [i["value"] for i in items]
        ws.sort(key=lambda w: writes_sort_key(w["task_path"], w["task_id"], w["idx"]))
        return [(w["task_id"], w["channel"], self._load(w["v"])) for w in ws]

    def _all(self, namespace: list[str], reverse: bool = False) -> list[dict]:
        out, after = [], None
        while True:
            page = self.c.state_list(namespace, after=after, limit=500, reverse=reverse)
            out.extend(page)
            if len(page) < 500:
                return out
            after = page[-1]["key"]

    def _tuple(self, thread: str, ns: str, item: dict, config: RunnableConfig | None = None) -> CheckpointTuple:
        v = item["value"]
        cid = item["key"]
        ck: Checkpoint = self._load(v["c"])
        parent = v.get("parent")
        return CheckpointTuple(
            config=config or {"configurable": {"thread_id": thread, "checkpoint_ns": ns, "checkpoint_id": cid}},
            checkpoint={**ck, "channel_values": self._blobs(thread, ns, ck["channel_versions"])},
            metadata=self._load(v["m"]),
            parent_config={"configurable": {"thread_id": thread, "checkpoint_ns": ns, "checkpoint_id": parent}}
            if parent
            else None,
            pending_writes=self._writes(thread, ns, cid),
        )

    # ---- BaseCheckpointSaver -----------------------------------------------------------

    def get_tuple(self, config: RunnableConfig) -> CheckpointTuple | None:
        thread = config["configurable"]["thread_id"]
        ns = config["configurable"].get("checkpoint_ns", "")
        cid = get_checkpoint_id(config)
        if cid:
            it = self.c.state_get(self._p("ckpt", thread, _ns(ns)), cid)
            return self._tuple(thread, ns, it, config) if it else None
        last = self.c.state_list(self._p("ckpt", thread, _ns(ns)), limit=1, reverse=True)
        return self._tuple(thread, ns, last[0]) if last else None

    def list(
        self,
        config: RunnableConfig | None,
        *,
        filter: dict[str, Any] | None = None,
        before: RunnableConfig | None = None,
        limit: int | None = None,
    ) -> Iterator[CheckpointTuple]:
        if config:
            threads = [config["configurable"]["thread_id"]]
        else:
            threads = sorted(
                {
                    n[len(self.root) + 1]
                    for n in self.c.state_namespaces(prefix=self._p("ckpt"), max_depth=len(self.root) + 2, limit=100000)
                }
            )
        want_ns = config["configurable"].get("checkpoint_ns") if config else None
        want_id = get_checkpoint_id(config) if config else None
        before_id = get_checkpoint_id(before) if before else None
        for thread in threads:
            spaces = [n[-1] for n in self.c.state_namespaces(prefix=self._p("ckpt", thread), limit=100000)]
            for enc in spaces:
                ns = _unns(enc)
                if want_ns is not None and ns != want_ns:
                    continue
                for item in self._all(self._p("ckpt", thread, enc), reverse=True):
                    cid = item["key"]
                    if want_id and cid != want_id:
                        continue
                    if before_id and cid >= before_id:
                        continue
                    if filter:
                        md = self._load(item["value"]["m"])
                        if not all(md.get(k) == v for k, v in filter.items()):
                            continue
                    if limit is not None:
                        if limit <= 0:
                            return
                        limit -= 1
                    yield self._tuple(thread, ns, item)

    def put(
        self,
        config: RunnableConfig,
        checkpoint: Checkpoint,
        metadata: CheckpointMetadata,
        new_versions: ChannelVersions,
    ) -> RunnableConfig:
        c = checkpoint.copy()
        thread = config["configurable"]["thread_id"]
        ns = config["configurable"]["checkpoint_ns"]
        values: dict[str, Any] = c.pop("channel_values")  # type: ignore[misc]
        for ch, ver in new_versions.items():
            v = self._dump(values[ch]) if ch in values else {"empty": True}
            self.c.state_put(self._p("blobs", thread, _ns(ns)), json.dumps([ch, str(ver)]), v, index=False)
        self.c.state_put(
            self._p("ckpt", thread, _ns(ns)),
            checkpoint["id"],
            {
                "c": self._dump(c),
                "m": self._dump(get_checkpoint_metadata(config, metadata)),
                "parent": config["configurable"].get("checkpoint_id"),
            },
            index=False,
        )
        return {"configurable": {"thread_id": thread, "checkpoint_ns": ns, "checkpoint_id": checkpoint["id"]}}

    def put_writes(
        self, config: RunnableConfig, writes: Sequence[tuple[str, Any]], task_id: str, task_path: str = ""
    ) -> None:
        thread = config["configurable"]["thread_id"]
        ns = config["configurable"].get("checkpoint_ns", "")
        cid = config["configurable"]["checkpoint_id"]
        where = self._p("writes", thread, _ns(ns), cid)
        for idx, (ch, v) in enumerate(writes):
            i = WRITES_IDX_MAP.get(ch, idx)
            rec = {"task_id": task_id, "idx": i, "channel": ch, "v": self._dump(v), "task_path": task_path}
            try:
                # Regular writes are written once (a retried task keeps the first); special
                # channels (negative index) are replaced.
                self.c.state_put(
                    where, json.dumps([task_id, i]), rec, index=False, expected_version=0 if i >= 0 else None
                )
            except OliviaDbError as e:
                if e.status != 409:
                    raise

    def delete_thread(self, thread_id: str) -> None:
        for kind in ("ckpt", "blobs", "writes"):
            self.c.state_delete(self._p(kind, thread_id), prefix=True)

    def get_next_version(self, current: str | None, channel: None) -> str:
        import random

        if current is None:
            v = 0
        elif isinstance(current, int):
            v = current
        else:
            v = int(str(current).split(".")[0])
        return f"{v + 1:032}.{random.random():016}"

    # ---- async: the client is synchronous, calls run on a worker thread ------------------

    async def aget_tuple(self, config: RunnableConfig) -> CheckpointTuple | None:
        return await asyncio.to_thread(self.get_tuple, config)

    async def alist(
        self,
        config: RunnableConfig | None,
        *,
        filter: dict[str, Any] | None = None,
        before: RunnableConfig | None = None,
        limit: int | None = None,
    ) -> AsyncIterator[CheckpointTuple]:
        items = await asyncio.to_thread(lambda: list(self.list(config, filter=filter, before=before, limit=limit)))
        for i in items:
            yield i

    async def aput(
        self,
        config: RunnableConfig,
        checkpoint: Checkpoint,
        metadata: CheckpointMetadata,
        new_versions: ChannelVersions,
    ) -> RunnableConfig:
        return await asyncio.to_thread(self.put, config, checkpoint, metadata, new_versions)

    async def aput_writes(
        self, config: RunnableConfig, writes: Sequence[tuple[str, Any]], task_id: str, task_path: str = ""
    ) -> None:
        await asyncio.to_thread(self.put_writes, config, writes, task_id, task_path)

    async def adelete_thread(self, thread_id: str) -> None:
        await asyncio.to_thread(self.delete_thread, thread_id)
