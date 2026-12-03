# SPDX-License-Identifier: Apache-2.0
"""ADK memory service on OliviaDB agent state: <root>/<app>/memory/<user>/<session or "-">,
one searchable document per event with content (its visible text indexed); deleted ids in
<root>/<app>/memory-deleted/<user> so a later add of the same session does not bring them
back (as ADK's in-memory service does)."""

from __future__ import annotations

import asyncio
from collections.abc import Mapping, Sequence

from google.adk.events._rewind_events import _apply_rewinds
from google.adk.events.event import Event
from google.adk.memory import _utils
from google.adk.memory.base_memory_service import BaseMemoryService, SearchMemoryResponse
from google.adk.memory.memory_entry import MemoryEntry
from google.adk.sessions.session import Session
from google.genai import types
from oliviadb import OliviaDbClient

MAX_RESULTS = 10


class OliviaDBMemoryService(BaseMemoryService):
    def __init__(self, client: OliviaDbClient, *, root: Sequence[str] = ("google-adk",)):
        self.c = client
        self.root = list(root)

    def _p(self, app: str, *rest: str) -> list[str]:
        return [*self.root, app, *rest]

    def _deleted(self, app: str, user: str) -> set[str]:
        return {i["key"] for i in self.c.state_list(self._p(app, "memory-deleted", user), limit=100000)}

    def _put(
        self,
        app: str,
        user: str,
        where: str,
        entry_id: str,
        content: types.Content,
        author: str | None,
        timestamp: str | None,
        metadata: Mapping[str, object] | None = None,
    ) -> None:
        visible = [p for p in content.parts or [] if not p.thought]
        text = " ".join(p.text for p in visible if p.text)
        if not text.strip():
            return
        c = content.model_copy(deep=True, update={"parts": [p.model_copy(deep=True) for p in visible]})
        self.c.state_put(
            self._p(app, "memory", user, where),
            entry_id,
            {
                "text": text,
                "content": c.model_dump(mode="json", exclude_none=True),
                "author": author,
                "timestamp": timestamp,
                "metadata": dict(metadata or {}),
            },
            index=["text"],
        )

    def _add_events(self, app: str, user: str, where: str, events: Sequence[Event], replace: bool) -> None:
        deleted = self._deleted(app, user)
        if replace:
            self.c.state_delete(self._p(app, "memory", user, where), prefix=True)
        for e in events:
            if e.content and e.content.parts and e.id not in deleted:
                self._put(app, user, where, e.id, e.content, e.author, _utils.format_timestamp(e.timestamp))

    async def add_session_to_memory(self, session: Session) -> None:
        await asyncio.to_thread(
            self._add_events, session.app_name, session.user_id, session.id, list(_apply_rewinds(session.events)), True
        )

    async def add_events_to_memory(
        self,
        *,
        app_name: str,
        user_id: str,
        events: Sequence[Event],
        session_id: str | None = None,
        custom_metadata: Mapping[str, object] | None = None,
    ) -> None:
        await asyncio.to_thread(self._add_events, app_name, user_id, session_id or "-", list(events), False)

    async def add_memory(
        self,
        *,
        app_name: str,
        user_id: str,
        memories: Sequence[MemoryEntry],
        custom_metadata: Mapping[str, object] | None = None,
    ) -> None:
        import uuid

        def go():
            for m in memories:
                self._put(
                    app_name,
                    user_id,
                    "-",
                    m.id or str(uuid.uuid4()),
                    m.content,
                    m.author,
                    m.timestamp,
                    {**(m.custom_metadata or {}), **(custom_metadata or {})},
                )

        await asyncio.to_thread(go)

    async def search_memory(self, *, app_name: str, user_id: str, query: str) -> SearchMemoryResponse:
        def go():
            hits = self.c.state_search(self._p(app_name, "memory", user_id), query=query, limit=MAX_RESULTS)
            return SearchMemoryResponse(
                memories=[
                    MemoryEntry(
                        id=h["key"],
                        content=types.Content.model_validate(h["value"]["content"]),
                        author=h["value"].get("author"),
                        timestamp=h["value"].get("timestamp"),
                        custom_metadata=h["value"].get("metadata") or {},
                    )
                    for h in hits
                ]
            )

        return await asyncio.to_thread(go)

    async def delete_memory(self, *, app_name: str, user_id: str, memory_id: str | None = None) -> None:
        if not memory_id:
            return

        def go():
            self.c.state_put(self._p(app_name, "memory-deleted", user_id), memory_id, {}, index=False)
            for ns in self.c.state_namespaces(prefix=self._p(app_name, "memory", user_id), limit=100000):
                self.c.state_delete(ns, memory_id)

        await asyncio.to_thread(go)
