# SPDX-License-Identifier: Apache-2.0
"""AG2 on OliviaDB (ag2 1.4.4):

* `OliviaDBKnowledgeStore`, an `ag2.knowledge.KnowledgeStore` (a virtual file system for what an agent
  knows: read, write, list, delete, exists, append, read_range, on_change, and the optional scoped
  mutations and `list_versions_under` that the knowledge tool and the polling watcher use):
  ``Agent(..., plugins=[KnowledgePlugin(store=OliviaDBKnowledgeStore(client))])``.
* `OliviaDBStorage`, an `ag2.history.Storage` (the persistence of a stream's events): a stream with this
  storage resumes its conversation in another process: ``MemoryStream(OliviaDBStorage(client), id=...)``.

Interfaces: https://docs.ag2.ai/ (the knowledge store and the stream's history storage); the protocols
are `ag2.knowledge.base.KnowledgeStore` and `ag2.history.Storage`, and ag2's own Redis implementations
(`RedisKnowledgeStore`, `RedisStorage`) are the model for what they must do.
"""

from __future__ import annotations

import asyncio
import importlib
import json
import pkgutil
import random
import re
import time
import uuid
from collections.abc import Iterable, Sequence
from typing import TYPE_CHECKING, Any

import ag2.events
from ag2.events import BaseEvent, UnknownEvent
from ag2.events._serialization import read_event_record, serialize_value
from ag2.history import HistoryDecoder
from ag2.knowledge._mutation import KnowledgeMutationScope
from ag2.knowledge.base import ChangeCallback, ChangeSubscription, _normalize
from ag2.knowledge.polling import PollingChangeWatcher
from oliviadb import OliviaDbClient, OliviaDbError

if TYPE_CHECKING:
    from ag2.annotations import Context
    from ag2.context import StreamId

__all__ = ["OliviaDBKnowledgeStore", "OliviaDBStorage", "events_decoder"]

# The server takes request bodies of at most 1 MiB (413 above it); JSON escaping can make text up to
# six times longer inside a request: a part holds this many characters, a request this many bytes.
_PART = 120_000
_REQUEST = 500_000
_CAS_TRIES = 300
_GAP_WAIT_S = 3.0


def _segments(path: str) -> list[str]:
    n = _normalize(path)
    return [] if n == "/" else n.strip("/").split("/")


def events_decoder(*event_types: type[BaseEvent]) -> HistoryDecoder:
    """The ``decode_history`` for a stream on `OliviaDBStorage`. ag2 reads JSON history as untyped
    records and an agent turn needs them typed by code you name (so stored data never picks a class
    for itself): this decoder restores the events ag2 itself defines (``ag2.events``) and the
    classes of your own given here, and leaves any other record untyped, which ag2 keeps for
    archiving and does not replay.

        MemoryStream(OliviaDBStorage(client), id="ticket-1", decode_history=events_decoder(MyEvent))
    """
    known: dict[str, type[BaseEvent]] = {}
    modules = [ag2.events]
    for mod in pkgutil.walk_packages(ag2.events.__path__, "ag2.events."):
        if not mod.name.rsplit(".", 1)[-1].startswith("_"):
            modules.append(importlib.import_module(mod.name))
    for module in modules:
        for cls in vars(module).values():
            if (
                isinstance(cls, type)
                and issubclass(cls, BaseEvent)
                and cls is not UnknownEvent
                and cls.__module__.startswith("ag2.events")
            ):
                known[f"{cls.__module__}.{cls.__qualname__}"] = cls
    for cls in event_types:
        known[f"{cls.__module__}.{cls.__qualname__}"] = cls

    def nested(value: Any) -> Any:
        """A field the class's declaration cannot decode (``ModelRequest.parts`` holds subclasses of one
        type): events inside it are restored from the classes named above, and only from them."""
        if isinstance(value, list):
            return [nested(v) for v in value]
        if isinstance(value, dict) and "__event__" in value:
            return build(value["__event__"], {k: v for k, v in value.items() if k != "__event__"})
        return value

    def build(tag: str, data: dict[str, Any]) -> BaseEvent:
        cls = known.get(tag)
        if cls is None:
            raise ValueError(f"Event type not declared for this field: {tag!r}")
        decoders: dict[str, Any] = {}
        for _ in range(16):
            try:
                return cls.from_dict(dict(data), field_decoders=decoders)
            except ValueError as e:
                # ag2 names the field in a note of the exception (PEP 678): "override with field_decoders['parts']"
                m = re.search(r"field_decoders\['(\w+)'\]", " ".join([str(e), *getattr(e, "__notes__", [])]))
                if m is None or m.group(1) in decoders:
                    raise
                decoders[m.group(1)] = nested
        raise ValueError(f"{tag}: more fields need a decoder than expected")

    def decode(record: UnknownEvent) -> BaseEvent | None:
        return build(record.type_name, record.data) if record.type_name in known else None

    return decode


class OliviaDBKnowledgeStore:
    """KnowledgeStore in OliviaDB agent state.

    A file is a *head* document in the namespace of its directory, ``[*root, "d", *directory]``, key
    the file name, holding ``{"gen", "seq", "size", "ver"}``, and its content is parts in the
    namespace ``[*root, "p", *path, <gen>]``, key the part's sequence number. `append` reserves the
    next sequence numbers and the byte range by compare-and-swap on the head, then writes the part, so
    concurrent appends (also from other processes) never overlap and `append` returns the byte offset
    it wrote at; `write` puts a new generation of parts and switches the head to it. A reader that finds
    a part missing waits a few seconds for the append in flight, then raises: a crash between the
    reservation and the part leaves a gap that is reported, never silently skipped (`write` replaces
    the file).

    Directories are implicit, as in the other stores: they exist while a file is under them.
    `on_change` polls `list_versions_under` as the SQLite and Redis stores do (a scan of the files under
    the path every ``poll_interval_s``).
    """

    def __init__(
        self,
        client: OliviaDbClient,
        *,
        root: Sequence[str] = ("ag2", "knowledge"),
        poll_interval_s: float = 0.5,
    ):
        self.c = client
        self.root = list(root)
        self._poll_interval_s = poll_interval_s

    # -- names

    def _dir_ns(self, segs: Sequence[str]) -> list[str]:
        return [*self.root, "d", *segs]

    def _parts_ns(self, segs: Sequence[str], gen: str) -> list[str]:
        return [*self.root, "p", *segs, gen]

    def _head(self, segs: list[str]) -> dict[str, Any] | None:
        return self.c.state_get(self._dir_ns(segs[:-1]), segs[-1])

    @staticmethod
    def _ver(prev: Any) -> int:
        # The server returns an integer above 2**53 as a string: read it back with int().
        return max(time.time_ns(), int(prev) + 1)

    # -- content

    def _split(self, text: str) -> list[tuple[str, int]]:
        """The pieces of a text that go in one part each, with their sizes in bytes."""
        pieces = [text[i : i + _PART] for i in range(0, len(text), _PART)]
        return [(p, len(p.encode("utf-8"))) for p in pieces]

    def _put_parts(self, ns: list[str], first_seq: int, first_offset: int, pieces: list[tuple[str, int]]) -> None:
        items: list[dict[str, Any]] = []
        size = 0
        offset = first_offset
        for i, (text, n) in enumerate(pieces):
            item = {"key": f"{first_seq + i:012d}", "value": {"o": offset, "t": text}, "index": False}
            offset += n
            cost = len(json.dumps(item))
            if items and size + cost > _REQUEST:
                self.c.state_put_many(ns, items)
                items, size = [], 0
            items.append(item)
            size += cost
        if items:
            self.c.state_put_many(ns, items)

    def _read_all(self, segs: list[str], head: dict[str, Any]) -> bytes:
        v = head["value"]
        deadline = time.monotonic() + _GAP_WAIT_S
        while True:
            parts = list(self.c.iter_state_list(self._parts_ns(segs, v["gen"])))
            ok = len(parts) >= v["seq"] and all(p["key"] == f"{i:012d}" for i, p in enumerate(parts[: v["seq"]]))
            if ok:
                data = "".join(p["value"]["t"] for p in parts[: v["seq"]]).encode("utf-8")
                if len(data) == v["size"]:
                    return data
            if time.monotonic() > deadline:
                raise RuntimeError(
                    f"knowledge file /{'/'.join(segs)} is incomplete: {len(parts)} of {v['seq']} parts are stored "
                    "(an append was interrupted); write the file again to replace it"
                )
            time.sleep(0.05)
            h = self.c.state_get(self._dir_ns(segs[:-1]), segs[-1])
            if h is None:
                return b""
            if h["value"]["gen"] != v["gen"] or h["value"]["seq"] != v["seq"]:
                head, v = h, h["value"]
                deadline = time.monotonic() + _GAP_WAIT_S

    def _read(self, path: str) -> str | None:
        segs = _segments(path)
        if not segs:
            return None
        head = self._head(segs)
        return None if head is None else self._read_all(segs, head).decode("utf-8")

    def _write(self, path: str, content: str) -> None:
        segs = _segments(path)
        if not segs:
            raise ValueError("cannot write the root of the knowledge store")
        pieces = self._split(content)
        gen = uuid.uuid4().hex
        self._put_parts(self._parts_ns(segs, gen), 0, 0, pieces)
        old = self._head(segs)
        prev = old["value"]["ver"] if old else 0
        value = {"gen": gen, "seq": len(pieces), "size": sum(n for _, n in pieces), "ver": self._ver(prev)}
        self.c.state_put(self._dir_ns(segs[:-1]), segs[-1], value, index=False)
        if old is not None:
            self.c.state_clear(self._parts_ns(segs, old["value"]["gen"]))

    def _append(self, path: str, content: str) -> int:
        segs = _segments(path)
        if not segs:
            raise ValueError("cannot append to the root of the knowledge store")
        pieces = self._split(content)
        total = sum(n for _, n in pieces)
        ns = self._dir_ns(segs[:-1])
        for attempt in range(_CAS_TRIES):
            if attempt:  # lost the race: wait a random moment, a little longer each time
                time.sleep(random.uniform(0, min(0.05, 0.002 * attempt)))
            head = self.c.state_get(ns, segs[-1])
            if head is None:
                gen, seq, size, ver, rev = uuid.uuid4().hex, 0, 0, 0, 0
            else:
                v = head["value"]
                gen, seq, size, ver, rev = v["gen"], v["seq"], v["size"], v["ver"], head["version"]
            try:
                self.c.state_put(
                    ns,
                    segs[-1],
                    {"gen": gen, "seq": seq + len(pieces), "size": size + total, "ver": self._ver(ver)},
                    index=False,
                    expected_revision=rev,
                )
            except OliviaDbError as e:
                if e.status in (409, 412):
                    continue
                raise
            self._put_parts(self._parts_ns(segs, gen), seq, size, pieces)
            return size
        raise RuntimeError(f"append to {path}: too many concurrent appends")

    def _read_range(self, path: str, start: int, end: int | None) -> str:
        segs = _segments(path)
        head = self._head(segs) if segs else None
        if head is None:
            return ""
        data = self._read_all(segs, head)
        stop = len(data) if end is None else min(end, len(data))
        if start >= stop:
            return ""
        return data[start:stop].decode("utf-8", errors="strict")

    # -- tree

    def _children(self, segs: list[str]) -> list[str]:
        ns = self._dir_ns(segs)
        names = {h["key"] for h in self.c.iter_state_list(ns)}
        for sub in self.c.iter_state_namespaces(prefix=ns):
            if len(sub) > len(ns):
                names.add(sub[len(ns)] + "/")
        return sorted(names)

    def _delete(self, path: str) -> None:
        segs = _segments(path)
        if segs:
            head = self._head(segs)
            if head is not None:
                self.c.state_delete(self._dir_ns(segs[:-1]), segs[-1])
                self.c.state_clear(self._parts_ns(segs, head["value"]["gen"]))
        ns = self._dir_ns(segs)
        for sub in list(self.c.iter_state_namespaces(prefix=ns)):
            for h in list(self.c.iter_state_list(sub)):
                self.c.state_clear(self._parts_ns([*sub[len(self.root) + 1 :], h["key"]], h["value"]["gen"]))
            self.c.state_clear(sub)

    def _exists(self, path: str) -> bool:
        segs = _segments(path)
        if segs and self._head(segs) is not None:
            return True
        return next(iter(self.c.iter_state_namespaces(prefix=self._dir_ns(segs), page=1)), None) is not None

    def _versions(self, prefix: str) -> dict[str, int]:
        segs = _segments(prefix)
        out: dict[str, int] = {}
        if segs:
            head = self._head(segs)
            if head is not None:
                # int(): servers before the fix of OliviaDB/oliviadb#856 send an integer above 2**53 as a string
                # (negative ones as numbers); kept for 0.6 servers.
                out["/" + "/".join(segs)] = int(head["value"]["ver"])
        ns = self._dir_ns(segs)
        for sub in self.c.iter_state_namespaces(prefix=ns):
            tail = sub[len(self.root) + 1 :]
            for h in self.c.iter_state_list(sub):
                out["/" + "/".join([*tail, h["key"]])] = int(h["value"]["ver"])
        return out

    # -- the protocol, async

    async def read(self, path: str) -> str | None:
        """Read the UTF-8 text stored at ``path``, or return ``None`` if absent."""
        return await asyncio.to_thread(self._read, path)

    async def write(self, path: str, content: str) -> None:
        """Store ``content`` at ``path``, replacing any existing value and advancing its version."""
        await asyncio.to_thread(self._write, path, content)

    async def write_scoped(self, path: str, content: str, *, scope: KnowledgeMutationScope) -> None:
        """Write content at the checked path."""
        await self.write(scope.check_path(path), content)

    async def list(self, path: str = "/") -> list[str]:
        """List immediate child names under directory ``path`` (default ``"/"``)."""
        return await asyncio.to_thread(self._children, _segments(path))

    async def delete(self, path: str) -> None:
        """Delete the entry or subtree at ``path``."""
        await asyncio.to_thread(self._delete, path)

    async def delete_scoped(self, path: str, *, scope: KnowledgeMutationScope) -> None:
        """Delete a subtree after checking the scope."""
        await self.delete(scope.check_path(path, recursive=True))

    async def exists(self, path: str) -> bool:
        """Return ``True`` if a file or directory exists at ``path``."""
        return await asyncio.to_thread(self._exists, path)

    async def append(self, path: str, content: str) -> int:
        """Append ``content`` to the file at ``path`` and return its new byte length."""
        return await asyncio.to_thread(self._append, path, content)

    async def read_range(self, path: str, start: int, end: int | None = None) -> str:
        """Read a slice ``[start:end]`` of the text stored at ``path``."""
        return await asyncio.to_thread(self._read_range, path, start, end)

    async def list_versions_under(self, prefix: str) -> dict[str, int]:
        """Return a mapping from path to current integer version for every entry under ``prefix``."""
        return await asyncio.to_thread(self._versions, prefix)

    async def on_change(self, path: str, callback: ChangeCallback) -> ChangeSubscription:
        """Poll ``path`` for version changes and invoke ``callback``; returns a subscription handle."""
        watcher = PollingChangeWatcher(backend=self, prefix=path, callback=callback, interval_s=self._poll_interval_s)
        await watcher.start()
        return watcher

    async def close(self) -> None:
        """Nothing to close: the client belongs to the caller."""


class OliviaDBStorage:
    """History storage (`ag2.history.Storage`) in OliviaDB agent state: the events of a stream are
    documents of ``[*root, "s", <stream id>, <epoch>]``, written with increasing keys (so concurrent
    writers and hosts keep one order), each as JSON text in the form ag2's own Redis storage uses. An
    event larger than a document is several parts of one write. `set_history` writes a new epoch and
    switches to it, so a reader sees the old history or the new one; `drop_history` removes the stream.

    ``returns_raw_events`` is true: as with the Redis storage's JSON format, a read returns untyped
    records, and a stream that runs agent turns on them takes ``decode_history=events_decoder(...)``.
    """

    returns_raw_events = True

    def __init__(self, client: OliviaDbClient, *, root: Sequence[str] = ("ag2", "streams")):
        self.c = client
        self.root = list(root)

    def _heads(self) -> list[str]:
        return [*self.root, "h"]

    def _epoch(self, stream_id: str) -> str:
        d = self.c.state_get(self._heads(), stream_id)
        return "0" if d is None else str(d["value"]["e"])

    def _ns(self, stream_id: str, epoch: str) -> list[str]:
        return [*self.root, "s", stream_id, epoch]

    @staticmethod
    def _items(event: BaseEvent) -> list[dict[str, Any]]:
        text = json.dumps(serialize_value(event), ensure_ascii=False, separators=(",", ":"))
        if len(text) <= _PART:
            return [{"value": {"j": text}, "index": False}]
        pieces = [text[i : i + _PART] for i in range(0, len(text), _PART)]
        cid = uuid.uuid4().hex
        return [{"value": {"c": [i, len(pieces)], "id": cid, "j": p}, "index": False} for i, p in enumerate(pieces)]

    def _put(self, ns: list[str], events: Iterable[BaseEvent]) -> None:
        group: list[dict[str, Any]] = []
        size = 0
        for event in events:
            for item in self._items(event):
                cost = len(json.dumps(item))
                if group and (size + cost > _REQUEST or len(group) >= 1000):
                    self.c.state_put_many(ns, group)
                    group, size = [], 0
                group.append(item)
                size += cost
        if group:
            self.c.state_put_many(ns, group)

    @staticmethod
    def _decode(text: str) -> BaseEvent:
        payload = json.loads(text)
        if not isinstance(payload, dict):
            raise ValueError("a stored event must be a JSON object")
        event_type = payload.pop("__event__", None)
        return read_event_record(event_type, payload)

    def _get(self, stream_id: str) -> list[BaseEvent]:
        out: list[BaseEvent] = []
        pending: dict[str, list[str]] = {}
        for doc in self.c.iter_state_list(self._ns(stream_id, self._epoch(stream_id))):
            v = doc["value"]
            if "c" in v:
                pieces = pending.setdefault(v["id"], [])
                pieces.append(v["j"])
                if len(pieces) < v["c"][1]:
                    continue
                text = "".join(pending.pop(v["id"]))
            else:
                text = v["j"]
            out.append(self._decode(text))
        return out

    def _set(self, stream_id: str, events: Iterable[BaseEvent]) -> None:
        old = self._epoch(stream_id)
        new = uuid.uuid4().hex
        self._put(self._ns(stream_id, new), events)
        self.c.state_put(self._heads(), stream_id, {"e": new}, index=False)
        self.c.state_clear(self._ns(stream_id, old))

    def _drop(self, stream_id: str) -> None:
        old = self._epoch(stream_id)
        self.c.state_delete(self._heads(), stream_id)
        self.c.state_clear(self._ns(stream_id, old))

    async def save_event(self, event: BaseEvent, context: Context) -> None:
        """Append ``event`` to the active epoch of ``context.stream.id``."""
        stream_id = str(context.stream.id)
        await asyncio.to_thread(lambda: self._put(self._ns(stream_id, self._epoch(stream_id)), [event]))

    async def get_history(self, stream_id: StreamId) -> Iterable[BaseEvent]:
        """Return all stored events for ``stream_id`` in write order."""
        return await asyncio.to_thread(self._get, str(stream_id))

    async def set_history(self, stream_id: StreamId, events: Iterable[BaseEvent]) -> None:
        """Atomically replace the history of ``stream_id`` with ``events`` via a new epoch."""
        listed = list(events)
        await asyncio.to_thread(self._set, str(stream_id), listed)

    async def drop_history(self, stream_id: StreamId) -> None:
        """Delete the stored history and epoch pointer for ``stream_id``."""
        await asyncio.to_thread(self._drop, str(stream_id))

    async def close(self) -> None:
        """Nothing to close: the client belongs to the caller."""
