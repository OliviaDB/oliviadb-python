# SPDX-License-Identifier: Apache-2.0
"""LangChain `BaseChatMessageHistory` on OliviaDB agent state.

One session is one namespace ``[*root, session_id]`` (root default ``["langchain", "history"]``);
each message is a document under a fresh increasing key (``/v1/state/append``), so the messages of
a session read back in the order they were added, also from several processes. A message is stored
as langchain-core's own dict (``message_to_dict``).
"""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any

from langchain_core.chat_history import BaseChatMessageHistory
from langchain_core.messages import BaseMessage, message_to_dict, messages_from_dict
from oliviadb import OliviaDbClient

from ._aio import AsyncStates, SyncState, drive


class OliviaDBChatMessageHistory(BaseChatMessageHistory):
    """The messages of one chat session, kept in OliviaDB."""

    def __init__(self, client: OliviaDbClient, session_id: str, *, root: Sequence[str] = ("langchain", "history")):
        if not session_id:
            raise ValueError("session_id must not be empty")
        if "\x00" in session_id or "\x01" in session_id:
            raise ValueError(f"session_id must be without NUL and U+0001, got {session_id!r}")
        self.c = client
        self.session_id = session_id
        self.namespace = [*root, session_id]
        self._sync = SyncState(client)
        self._async = AsyncStates(client)

    async def _read(self, io: Any) -> list[BaseMessage]:
        items = await io.state_list_all(self.namespace)
        return messages_from_dict([i["value"] for i in items])

    async def _add(self, io: Any, messages: Sequence[BaseMessage]) -> None:
        for m in messages:
            await io.state_append(self.namespace, message_to_dict(m))

    async def _clear(self, io: Any) -> None:
        await io.state_clear(self.namespace)

    @property
    def messages(self) -> list[BaseMessage]:  # type: ignore[override]
        return drive(self._read(self._sync))

    def add_messages(self, messages: Sequence[BaseMessage]) -> None:
        drive(self._add(self._sync, messages))

    def clear(self) -> None:
        drive(self._clear(self._sync))

    async def aget_messages(self) -> list[BaseMessage]:
        return await self._read(self._async.get())

    async def aadd_messages(self, messages: Sequence[BaseMessage]) -> None:
        await self._add(self._async.get(), messages)

    async def aclear(self) -> None:
        await self._clear(self._async.get())
