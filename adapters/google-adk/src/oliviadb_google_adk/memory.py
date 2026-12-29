# SPDX-License-Identifier: Apache-2.0
"""ADK memory service on OliviaDB agent state: <root>/<app>/memory/<user>/<session or "-">,
one searchable document per event with content (its visible text indexed); deleted ids in
<root>/<app>/memory-deleted/<user> so a later add of the same session does not bring them
back (as ADK's in-memory service does)."""

from __future__ import annotations

import asyncio
from collections.abc import Mapping, Sequence
from datetime import datetime

from google.adk.events.event import Event
from google.adk.memory.base_memory_service import BaseMemoryService, SearchMemoryResponse
from google.adk.memory.memory_entry import MemoryEntry
from google.adk.sessions.session import Session
from google.genai import types
from oliviadb import OliviaDbClient

from ._ids import _component, _legacy_shaped, adopt_legacy

MAX_RESULTS = 10


def _live_events(events: list[Event]) -> list[Event]:
    """The events that survive rewinds: walking backwards, an event whose actions carry
    `rewind_before_invocation_id` X is dropped together with everything from it back to the first
    event of invocation X (what ADK's private `_apply_rewinds` does, written here from ADK's
    documented `EventActions.rewind_before_invocation_id`)."""
    first: dict[str, int] = {}
    for i, e in enumerate(events):
        if e.invocation_id and e.invocation_id not in first:
            first[e.invocation_id] = i
    kept: list[Event] = []
    i = len(events) - 1
    while i >= 0:
        e = events[i]
        target = e.actions.rewind_before_invocation_id if e.actions else None
        if target:
            at = first.get(target)
            if at is not None and at < i:
                i = at
        else:
            kept.append(e)
        i -= 1
    kept.reverse()
    return kept


class OliviaDBMemoryService(BaseMemoryService):
    """Google ADK ``BaseMemoryService`` storing searchable event memories in OliviaDB agent state
    under ``[*root, app_name, "memory", user_id, session_id]``."""

    def __init__(
        self,
        client: OliviaDbClient,
        *,
        root: Sequence[str] = ("google-adk",),
        only_matches: bool = True,
        min_score: float | None = None,
    ):
        """``only_matches`` (default) returns only memories that share a word with the query, as
        ADK's in-memory service does; False ranks every memory of the user. ``min_score`` also
        drops memories scoring below it (reciprocal rank fusion scores, about 0.01 to 0.05)."""
        self.c = client
        self.root = list(root)
        self._adopted: set[tuple[str, frozenset[str] | None]] = set()
        self.only_matches = only_matches
        self.min_score = min_score

    def _adopt(self, app: str, ids: set[str] | None) -> None:
        """Ids of 0.5.5 that begin with one "~" are stored under another name in 0.6.0: they are
        moved to it before the first use of the id (OliviaDB/oliviadb#537). ``ids`` None: every id of the app."""
        key = (app, None if ids is None else frozenset(ids))
        if (ids is None or ids) and key not in self._adopted:
            adopt_legacy(self.c, self.root, app, ids)
            self._adopted.add(key)

    def _p(self, app: str, *rest: str) -> list[str]:
        self._adopt(app, {c for c in (app, *rest) if _legacy_shaped(c)})
        return [*self.root, *(_component(c) for c in (app, *rest))]

    def _deleted(self, app: str, user: str) -> set[str]:
        return {i["key"] for i in self.c.iter_state_list(self._p(app, "memory-deleted", user))}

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
                self._put(app, user, where, e.id, e.content, e.author, datetime.fromtimestamp(e.timestamp).isoformat())

    async def add_session_to_memory(self, session: Session) -> None:
        """Index the surviving (non-rewound, non-deleted) events of ``session`` into memory,
        replacing any previously stored entries for that session."""
        await asyncio.to_thread(
            self._add_events, session.app_name, session.user_id, session.id, _live_events(session.events), True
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
        """Index ``events`` for ``(app_name, user_id)`` without replacing existing session entries."""
        await asyncio.to_thread(self._add_events, app_name, user_id, session_id or "-", list(events), False)

    async def add_memory(
        self,
        *,
        app_name: str,
        user_id: str,
        memories: Sequence[MemoryEntry],
        custom_metadata: Mapping[str, object] | None = None,
    ) -> None:
        """Store explicit ``MemoryEntry`` objects under ``(app_name, user_id)``."""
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
        """Search stored memories for ``(app_name, user_id)`` matching ``query`` (up to
        ``MAX_RESULTS`` hits, default ``10``)."""

        def go():
            hits = self.c.state_search(
                self._p(app_name, "memory", user_id),
                query=query,
                limit=MAX_RESULTS,
                only_matches=self.only_matches,
                min_score=self.min_score,
            )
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
        """Delete ``memory_id`` and record a tombstone so re-adding the session does not restore it."""
        if not memory_id:
            return

        def go():
            self.c.state_put(self._p(app_name, "memory-deleted", user_id), memory_id, {}, index=False)
            for ns in list(self.c.iter_state_namespaces(prefix=self._p(app_name, "memory", user_id))):
                self.c.state_delete(ns, memory_id)

        await asyncio.to_thread(go)
