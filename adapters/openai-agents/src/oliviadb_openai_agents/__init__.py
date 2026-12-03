# SPDX-License-Identifier: Apache-2.0
"""OpenAI Agents SDK session (`agents.memory.Session` protocol, openai-agents 0.26.0) on
OliviaDB: the conversation items of a session are OliviaDB agent-state documents, appended in
order, so a session survives processes and is shared by every worker that can reach OliviaDB.

    from agents import Agent, Runner
    from oliviadb import OliviaDbClient
    from oliviadb_openai_agents import OliviaDBSession
    session = OliviaDBSession("user-42", OliviaDbClient(url, token=...))
    await Runner.run(agent, "Hello", session=session)
"""

from __future__ import annotations

import asyncio
from collections.abc import Sequence
from typing import Any

from agents.memory import SessionABC
from agents.memory.session_settings import SessionSettings, resolve_session_limit
from oliviadb import OliviaDbClient

__all__ = ["OliviaDBSession"]


class OliviaDBSession(SessionABC):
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
        self.ns = [*list(root), session_id]
        self.ttl_ms = ttl_ms

    def _get(self, limit: int | None) -> list[Any]:
        n = resolve_session_limit(limit, self.session_settings)
        if n is None:
            out: list[Any] = []
            after = None
            while True:
                page = self.c.state_list(self.ns, after=after, limit=500)
                out.extend(i["value"] for i in page)
                if len(page) < 500:
                    return out
                after = page[-1]["key"]
        if n <= 0:
            return []
        return [i["value"] for i in reversed(self.c.state_list(self.ns, limit=n, reverse=True))]

    async def get_items(self, limit: int | None = None) -> list[Any]:
        return await asyncio.to_thread(self._get, limit)

    async def add_items(self, items: list[Any]) -> None:
        def add():
            for it in items:
                self.c.state_append(self.ns, it, ttl_ms=self.ttl_ms)

        await asyncio.to_thread(add)

    async def pop_item(self) -> Any | None:
        def pop():
            last = self.c.state_list(self.ns, limit=1, reverse=True)
            if not last:
                return None
            self.c.state_delete(self.ns, last[0]["key"])
            return last[0]["value"]

        return await asyncio.to_thread(pop)

    async def clear_session(self) -> None:
        await asyncio.to_thread(self.c.state_delete, self.ns, None, True)
