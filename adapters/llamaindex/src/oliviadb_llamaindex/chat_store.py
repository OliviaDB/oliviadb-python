# SPDX-License-Identifier: Apache-2.0
"""Chat store: <root>/<key> holds the key's messages appended in order, each
{"status": "active"|"archived", "message": ChatMessage JSON}. `delete_message(idx)`
takes the message's position among all of the key's messages (the SQL store's row id
has no counterpart here)."""

from __future__ import annotations

import asyncio
from collections.abc import Sequence
from typing import Any

from llama_index.core.base.llms.types import ChatMessage
from llama_index.core.storage.chat_store.base_db import AsyncDBChatStore, MessageStatus
from oliviadb import OliviaDbClient
from pydantic import PrivateAttr


class OliviaDBChatStore(AsyncDBChatStore):
    _c: Any = PrivateAttr()
    _root: list = PrivateAttr()

    def __init__(self, client: OliviaDbClient, root: Sequence[str] = ("llamaindex", "chat"), **kw: Any):
        super().__init__(**kw)
        self._c = client
        self._root = list(root)

    @classmethod
    def class_name(cls) -> str:
        return "OliviaDBChatStore"

    def _ns(self, key: str) -> list[str]:
        return [*self._root, key]

    def _all(self, key: str) -> list[dict]:
        out, after = [], None
        while True:
            page = self._c.state_list(self._ns(key), after=after, limit=500)
            out.extend(page)
            if len(page) < 500:
                return out
            after = page[-1]["key"]

    @staticmethod
    def _msg(i: dict) -> ChatMessage:
        return ChatMessage.model_validate(i["value"]["message"])

    def _sel(self, key: str, status: MessageStatus | None) -> list[dict]:
        return [i for i in self._all(key) if status is None or i["value"]["status"] == status.value]

    async def get_messages(
        self,
        key: str,
        status: MessageStatus | None = MessageStatus.ACTIVE,
        limit: int | None = None,
        offset: int | None = None,
    ) -> list[ChatMessage]:
        items = await asyncio.to_thread(self._sel, key, status)
        items = items[offset or 0 :]
        if limit is not None:
            items = items[:limit]
        return [self._msg(i) for i in items]

    async def count_messages(self, key: str, status: MessageStatus | None = MessageStatus.ACTIVE) -> int:
        return len(await asyncio.to_thread(self._sel, key, status))

    def _add(self, key: str, messages: list[ChatMessage], status: MessageStatus) -> None:
        for m in messages:
            self._c.state_append(self._ns(key), {"status": status.value, "message": m.model_dump(mode="json")})

    async def add_message(self, key: str, message: ChatMessage, status: MessageStatus = MessageStatus.ACTIVE) -> None:
        await asyncio.to_thread(self._add, key, [message], status)

    async def add_messages(
        self, key: str, messages: list[ChatMessage], status: MessageStatus = MessageStatus.ACTIVE
    ) -> None:
        await asyncio.to_thread(self._add, key, messages, status)

    async def set_messages(
        self, key: str, messages: list[ChatMessage], status: MessageStatus = MessageStatus.ACTIVE
    ) -> None:
        def go():
            self._c.state_delete(self._ns(key), None, True)
            self._add(key, messages, status)

        await asyncio.to_thread(go)

    async def delete_message(self, key: str, idx: int) -> ChatMessage | None:
        def go():
            items = self._all(key)
            if not 0 <= idx < len(items):
                return None
            self._c.state_delete(self._ns(key), items[idx]["key"])
            return self._msg(items[idx])

        return await asyncio.to_thread(go)

    async def delete_messages(self, key: str, status: MessageStatus | None = None) -> None:
        def go():
            if status is None:
                self._c.state_delete(self._ns(key), None, True)
                return
            for i in self._sel(key, status):
                self._c.state_delete(self._ns(key), i["key"])

        await asyncio.to_thread(go)

    async def delete_oldest_messages(self, key: str, n: int) -> list[ChatMessage]:
        def go():
            old = self._sel(key, MessageStatus.ACTIVE)[:n]
            for i in old:
                self._c.state_delete(self._ns(key), i["key"])
            return [self._msg(i) for i in old]

        return await asyncio.to_thread(go)

    async def archive_oldest_messages(self, key: str, n: int) -> list[ChatMessage]:
        def go():
            old = self._sel(key, MessageStatus.ACTIVE)[:n]
            for i in old:
                self._c.state_put(
                    self._ns(key),
                    i["key"],
                    {**i["value"], "status": MessageStatus.ARCHIVED.value},
                    expected_version=i["version"],
                )
            return [self._msg(i) for i in old]

        return await asyncio.to_thread(go)

    async def get_keys(self) -> list[str]:
        return await asyncio.to_thread(
            lambda: [n[-1] for n in self._c.state_namespaces(prefix=self._root, limit=100000)]
        )
