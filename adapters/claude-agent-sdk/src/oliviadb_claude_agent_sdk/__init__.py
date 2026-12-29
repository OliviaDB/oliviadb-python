# SPDX-License-Identifier: Apache-2.0
"""Claude Agent SDK on OliviaDB (claude-agent-sdk 0.2.200): `OliviaDBSessionStore`, a
`claude_agent_sdk.SessionStore` that mirrors the session transcripts to OliviaDB, so a session
started on one host is resumed on another (``ClaudeAgentOptions(session_store=..., resume=id)``).

Interface: https://code.claude.com/docs/en/agent-sdk/session-storage (the `SessionStore` protocol:
`append` and `load` are required; `list_sessions`, `list_session_summaries`, `delete` and
`list_subkeys` are optional and all implemented here). The behaviour is checked with the SDK's own
conformance suite, `claude_agent_sdk.testing.run_session_store_conformance`.

    store = OliviaDBSessionStore(OliviaDbClient(url, api_key=key))
    options = ClaudeAgentOptions(session_store=store)                   # mirror a session
    options = ClaudeAgentOptions(session_store=store, resume=session_id)  # resume it elsewhere
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import random
import time
import uuid
from collections.abc import Sequence
from typing import Any

from claude_agent_sdk import (
    SessionKey,
    SessionListSubkeysKey,
    SessionStoreEntry,
    SessionStoreListEntry,
    SessionSummaryEntry,
)
from claude_agent_sdk._internal.session_summary import fold_session_summary
from oliviadb import OliviaDbClient, OliviaDbError

__all__ = ["OliviaDBSessionStore"]

# The server takes request bodies of at most 1 MiB (413 above it): a part holds up to this many
# characters of JSON (escaping in the request can make it up to six times as long), and a request
# carries parts up to `_REQUEST` bytes. An entry larger than a part is cut into several, and
# `load` joins them by their id.
_PART = 150_000
_REQUEST = 500_000
_CAS_TRIES = 50


class OliviaDBSessionStore:
    """SessionStore in OliviaDB agent state.

    Layout, under ``root`` (default ``("claude-agent-sdk",)``) and ``s/<project_key>/<session_id>``:

    * ``e``: the main transcript, one document per part (a batch of entries as a JSON string, written
      with a fresh increasing key, so parts come back in the order they were committed; an entry
      larger than a part is several parts with one id);
    * ``x/<subpath>``: the transcript of a subagent (``subagents/agent-<id>``), the same way;
    * ``m``: one document ``meta`` with the storage write time (``mtime``, epoch ms), the summary
      sidecar and the fingerprint of the last batch, changed by compare-and-swap.

    Entries are stored as JSON text because the server's own JSON round trip of a float is not exact
    to the last digit and the contract wants entries deep-equal to what was appended. A retried
    batch (the SDK retries a failed `append` up to three times) is recognised by the fingerprint of
    the last batch, and `load` drops a later entry whose ``uuid`` it has already returned.
    """

    def __init__(self, client: OliviaDbClient, *, root: Sequence[str] = ("claude-agent-sdk",)):
        self.c = client
        self.root = list(root)

    # -- names

    def _base(self, project_key: str, session_id: str) -> list[str]:
        return [*self.root, "s", project_key, session_id]

    def _entries_ns(self, key: SessionKey) -> list[str]:
        base = self._base(key["project_key"], key["session_id"])
        sub = key.get("subpath")
        return [*base, "x", sub] if sub else [*base, "e"]

    # -- append

    @staticmethod
    def _parts(entries: list[SessionStoreEntry]) -> list[dict[str, Any]]:
        """Documents for a batch: whole entries up to `_PART` characters each; one entry larger than
        that is cut into several."""
        items: list[dict[str, Any]] = []
        run: list[str] = []
        size = 0

        def flush() -> None:
            nonlocal run, size
            if run:
                items.append({"value": {"j": "[" + ",".join(run) + "]"}, "index": False})
                run, size = [], 0

        for e in entries:
            text = json.dumps(e, ensure_ascii=False, separators=(",", ":"))
            if len(text) > _PART:
                flush()
                pieces = [text[i : i + _PART] for i in range(0, len(text), _PART)]
                cid = uuid.uuid4().hex
                items += [
                    {"value": {"c": [i, len(pieces)], "id": cid, "j": p}, "index": False} for i, p in enumerate(pieces)
                ]
                continue
            if size + len(text) > _PART:
                flush()
            run.append(text)
            size += len(text) + 1
        flush()
        return items

    def _append(self, key: SessionKey, entries: list[SessionStoreEntry]) -> None:
        if not entries:
            return
        base = self._base(key["project_key"], key["session_id"])
        main = not key.get("subpath")
        batch = hashlib.sha256(json.dumps(entries, sort_keys=True, ensure_ascii=False).encode()).hexdigest()
        has_uuid = any("uuid" in e for e in entries)
        meta_ns = [*base, "m"]
        if main:
            d = self.c.state_get(meta_ns, "meta")
            # The same batch again right after it landed: the SDK's retry of an append whose reply was lost.
            if has_uuid and d is not None and d["value"].get("last_batch") == batch:
                return
        parts = self._parts(entries)
        ns = self._entries_ns(key)
        group: list[dict[str, Any]] = []
        size = 0
        for part in parts:
            n = len(json.dumps(part))
            if group and (size + n > _REQUEST or len(group) >= 1000):
                self.c.state_put_many(ns, group)
                group, size = [], 0
            group.append(part)
            size += n
        if group:
            self.c.state_put_many(ns, group)
        if not main:
            return
        # The sidecar is read, folded and written back by compare-and-swap: appends race on it.
        for attempt in range(_CAS_TRIES):
            d = self.c.state_get(meta_ns, "meta")
            prev_meta = d["value"] if d else None
            prev: SessionSummaryEntry | None = None
            if prev_meta is not None:
                prev = {
                    "session_id": key["session_id"],
                    "mtime": prev_meta["mtime"],
                    "data": json.loads(prev_meta["summary"]),
                }
            folded = fold_session_summary(prev, key, entries)
            now = int(time.time() * 1000)
            mtime = max(now, (prev_meta["mtime"] + 1) if prev_meta else 0)
            folded["mtime"] = mtime
            value = {
                "mtime": mtime,
                "summary": json.dumps(folded["data"], ensure_ascii=False),
                "last_batch": batch,
            }
            try:
                self.c.state_put(
                    meta_ns, "meta", value, index=False, expected_revision=d["version"] if d is not None else 0
                )
                return
            except OliviaDbError as e:
                if e.status not in (409, 412):
                    raise
                if attempt + 1 < _CAS_TRIES:
                    # Back off briefly with jitter so contending appends (and a server commit still
                    # waiting on group-commit fsync before durable reads advance) do not burn all
                    # retries inside a single flush window.
                    time.sleep(min(0.002 * (1.5**attempt), 0.05) * random.uniform(0.5, 1.5))
        raise RuntimeError(f"session {key['session_id']}: the summary is busy (too many concurrent appends)")

    async def append(self, key: SessionKey, entries: list[SessionStoreEntry]) -> None:
        """Append ``entries`` to the session identified by ``key`` and update its summary metadata.

        Raises ``RuntimeError`` if concurrent metadata updates exhaust retries.
        """
        await asyncio.to_thread(self._append, key, entries)

    # -- load

    def _load(self, key: SessionKey) -> list[SessionStoreEntry] | None:
        out: list[SessionStoreEntry] = []
        seen: set[str] = set()
        found = False
        pending: dict[str, list[str]] = {}
        for doc in self.c.iter_state_list(self._entries_ns(key)):
            found = True
            v = doc["value"]
            if "c" in v:  # a piece of one large entry: it is complete with its last piece
                pieces = pending.setdefault(v["id"], [])
                pieces.append(v["j"])
                if len(pieces) < v["c"][1]:
                    continue
                batch = [json.loads("".join(pending.pop(v["id"])))]
            else:
                batch = json.loads(v["j"])
            for e in batch:
                u = e.get("uuid")
                if isinstance(u, str):
                    if u in seen:
                        continue
                    seen.add(u)
                out.append(e)
        return out if found else None

    async def load(self, key: SessionKey) -> list[SessionStoreEntry] | None:
        """Load and deduplicate all stored entries for ``key``, or return ``None`` if absent."""
        return await asyncio.to_thread(self._load, key)

    # -- optional

    def _sessions(self, project_key: str) -> list[tuple[str, dict[str, Any]]]:
        prefix = [*self.root, "s", project_key]
        found = [
            ns[len(prefix)]
            for ns in self.c.iter_state_namespaces(prefix=prefix)
            if len(ns) == len(prefix) + 2 and ns[-1] == "m"
        ]
        out: list[tuple[str, dict[str, Any]]] = []
        for sid in found:
            d = self.c.state_get([*prefix, sid, "m"], "meta")
            if d is not None:
                out.append((sid, d["value"]))
        return out

    async def list_sessions(self, project_key: str) -> list[SessionStoreListEntry]:
        """List session ids and modification timestamps (milliseconds) under ``project_key``."""
        got = await asyncio.to_thread(self._sessions, project_key)
        return [{"session_id": sid, "mtime": int(m["mtime"])} for sid, m in got]

    async def list_session_summaries(self, project_key: str) -> list[SessionSummaryEntry]:
        """List session ids, modification timestamps, and decoded summaries under ``project_key``."""
        got = await asyncio.to_thread(self._sessions, project_key)
        return [{"session_id": sid, "mtime": int(m["mtime"]), "data": json.loads(m["summary"])} for sid, m in got]

    def _delete(self, key: SessionKey) -> None:
        if key.get("subpath"):
            self.c.state_clear(self._entries_ns(key))
            return
        base = self._base(key["project_key"], key["session_id"])
        # The main key takes every subkey and the summary with it.
        for ns in list(self.c.iter_state_namespaces(prefix=base)):
            self.c.state_clear(ns)

    async def delete(self, key: SessionKey) -> None:
        """Delete one subpath or an entire session (including all subkeys and summary metadata)."""
        await asyncio.to_thread(self._delete, key)

    def _subkeys(self, key: SessionListSubkeysKey) -> list[str]:
        base = self._base(key["project_key"], key["session_id"])
        return [
            ns[len(base) + 1] for ns in self.c.iter_state_namespaces(prefix=[*base, "x"]) if len(ns) == len(base) + 2
        ]

    async def list_subkeys(self, key: SessionListSubkeysKey) -> list[str]:
        """List stored subkey names under the session identified by ``key``."""
        return await asyncio.to_thread(self._subkeys, key)
