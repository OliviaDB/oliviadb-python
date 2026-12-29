# SPDX-License-Identifier: Apache-2.0
"""OpenAI Agents SDK session (`agents.memory.Session` protocol, openai-agents 0.26.0) on
OliviaDB: the conversation items of a session are OliviaDB agent-state documents, appended in
order, so a session survives processes and is shared by every worker that can reach OliviaDB.

    from agents import Agent, Runner
    from oliviadb import OliviaDbClient, OliviaDbError
    from oliviadb_openai_agents import OliviaDBSession
    session = OliviaDBSession("user-42", OliviaDbClient(url, token=...))
    await Runner.run(agent, "Hello", session=session)
"""

from __future__ import annotations

import asyncio
import contextlib
import itertools
import threading
from collections.abc import Sequence
from typing import Any

from agents.memory.session_settings import SessionSettings, resolve_session_limit
from oliviadb import OliviaDbClient, OliviaDbError

__all__ = ["OliviaDBSession"]

# One writer at a time per session in this process: two add_items calls do not interleave their items.
# (Workers in other processes are not serialised: the server has no batch append.)
_LOCKS: dict[tuple[str, ...], threading.Lock] = {}
_LOCKS_GUARD = threading.Lock()


def _lock(ns: Sequence[str]) -> threading.Lock:
    with _LOCKS_GUARD:
        return _LOCKS.setdefault(tuple(ns), threading.Lock())


def _component(s: str) -> str:
    """An id as a namespace component. The server refuses an empty component, and
    SQLiteSession and SQLAlchemyChatStore accept an empty id: "" is stored as "~", and an id that
    begins with "~" gets one more "~" in front, so distinct ids stay distinct."""
    return "~" if s == "" else "~" + s if s.startswith("~") else s


def _legacy_shaped(c: str) -> bool:
    """An id of 0.5.5 that 0.6.0 stores under another name: it begins with exactly one "~" (0.5.5
    stored every id as it was; 0.6.0 gives "~x" the name "~~x" and keeps "~x" free, so a component
    of this shape was written by 0.5.5 and by nothing else). An id "~~x" or "~" has the same stored
    name in both versions as another id of 0.6.0 ("~x" or ""): they cannot be told apart and stay."""
    return len(c) > 1 and c[0] == "~" and c[1] != "~"


def _adopt_legacy(c: OliviaDbClient, root: Sequence[str], legacy: str) -> int:
    """Move the documents 0.5.5 stored under the component ``legacy`` to the name 0.6.0 reads
    (OliviaDB/oliviadb#537): each is put if absent under the new name, then deleted. A document in
    the way with another value is an error and nothing is deleted for it. Returns how many moved."""
    old, new = [*root, legacy], [*root, _component(legacy)]
    moved = 0
    for item in list(c.iter_state_list(old)):
        try:
            c.state_put(new, item["key"], item["value"], expected_revision=0, index=False)
        except OliviaDbError as e:
            if e.status not in (409, 412):
                raise
            there = c.state_get(new, item["key"])
            if there is None or there["value"] != item["value"]:
                raise RuntimeError(
                    f"cannot move {old}/{item['key']} to {new}: another document is there (OliviaDB/oliviadb#537)"
                ) from None
        c.state_delete(old, item["key"])
        moved += 1
    return moved


class OliviaDBSession:
    """An `agents.memory.Session` (the protocol, which `isinstance(s, Session)` checks); not a
    subclass of `SessionABC`, which the SDK documents as for its internal use."""

    def __init__(
        self,
        session_id: str,
        client: OliviaDbClient,
        *,
        root: Sequence[str] = ("openai-agents", "sessions"),
        session_settings: SessionSettings | None = None,
        ttl_ms: int | None = None,
    ):
        self.session_id = session_id
        self.session_settings = session_settings
        self.c = client
        self._root = list(root)
        self.ns = [*self._root, _component(session_id)]
        self.ttl_ms = ttl_ms
        self._adopted = not _legacy_shaped(session_id)

    def _adopt(self) -> None:
        """The items 0.5.5 stored under an id of the form "~x" are moved to the name 0.6.0 reads
        before the first use (OliviaDB/oliviadb#537)."""
        if not self._adopted:
            with _lock(self.ns):
                _adopt_legacy(self.c, self._root, self.session_id)
            self._adopted = True

    def _get(self, limit: int | None) -> list[Any]:
        self._adopt()
        n = resolve_session_limit(limit, self.session_settings)
        if n is None:
            return [i["value"] for i in self.c.iter_state_list(self.ns)]
        if n <= 0:
            return []
        # The newest n, read newest first in pages of at most 1000, then put back in order.
        newest = itertools.islice(self.c.iter_state_list(self.ns, reverse=True, page=min(n, 1000)), n)
        return [i["value"] for i in reversed(list(newest))]

    async def get_items(self, limit: int | None = None) -> list[Any]:
        """Return stored session items in chronological order (optionally only the newest ``limit``)."""
        return await asyncio.to_thread(self._get, limit)

    async def add_items(self, items: list[Any]) -> None:
        """Append ``items`` to the session, rolling back appended keys on failure."""

        def add():
            self._adopt()
            # A batch that fails part way leaves nothing behind (SQLiteSession writes a batch in one
            # transaction): the items already appended are deleted again before the error is raised.
            with _lock(self.ns):
                done: list[str] = []
                try:
                    for it in items:
                        done.append(self.c.state_append(self.ns, it, ttl_ms=self.ttl_ms)["key"])
                except BaseException:
                    for k in done:
                        with contextlib.suppress(Exception):  # the original error is the one to report
                            self.c.state_delete(self.ns, k)
                    raise

        await asyncio.to_thread(add)

    async def pop_item(self) -> Any | None:
        """Atomically remove and return the newest session item, or ``None`` if empty."""

        def pop():
            self._adopt()
            # Two workers popping at once must not both get the newest item: the delete says
            # whether this caller removed it (SQLiteSession claims the tail in one statement).
            while True:
                last = self.c.state_list(self.ns, limit=1, reverse=True)
                if not last:
                    return None
                if self.c.state_delete(self.ns, last[0]["key"]):
                    return last[0]["value"]

        return await asyncio.to_thread(pop)

    async def clear_session(self) -> None:
        """Delete all stored items in this session."""

        def clear():
            self._adopt()
            self.c.state_clear(self.ns)

        await asyncio.to_thread(clear)
