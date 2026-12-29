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
from oliviadb import OliviaDbClient, OliviaDbError
from pydantic import PrivateAttr


def _component(s: str) -> str:
    """A key as a namespace component. The server refuses an empty component, and SQLAlchemyChatStore
    accepts an empty key: "" is stored as "~", and a key that begins with "~" gets one more "~" in front."""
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


def _uncomponent(c: str) -> str:
    return "" if c == "~" else c[1:] if c.startswith("~~") else c


class OliviaDBChatStore(AsyncDBChatStore):
    """LlamaIndex ``AsyncDBChatStore`` storing active and archived chat messages per key in
    OliviaDB agent state under ``root`` (default ``("llamaindex", "chat")``)."""

    _c: Any = PrivateAttr()
    _root: list = PrivateAttr()
    _adopted: set = PrivateAttr(default_factory=set)

    def __init__(self, client: OliviaDbClient, root: Sequence[str] = ("llamaindex", "chat"), **kw: Any):
        super().__init__(**kw)
        self._c = client
        self._root = list(root)

    @classmethod
    def class_name(cls) -> str:
        """Return the LlamaIndex serialization class name (``"OliviaDBChatStore"``)."""
        return "OliviaDBChatStore"

    def _ns(self, key: str) -> list[str]:
        if _legacy_shaped(key) and key not in self._adopted:
            _adopt_legacy(self._c, self._root, key)  # written by 0.5.5 (OliviaDB/oliviadb#537)
            self._adopted.add(key)
        return [*self._root, _component(key)]

    def _all(self, key: str) -> list[dict]:
        return list(self._c.iter_state_list(self._ns(key)))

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
        """Return messages for ``key`` filtered by ``status`` (default ``ACTIVE``), sliced by
        ``offset`` and ``limit``."""
        items = await asyncio.to_thread(self._sel, key, status)
        items = items[offset or 0 :]
        if limit is not None:
            items = items[:limit]
        return [self._msg(i) for i in items]

    async def count_messages(self, key: str, status: MessageStatus | None = MessageStatus.ACTIVE) -> int:
        """Return the number of messages stored for ``key`` with ``status`` (default ``ACTIVE``)."""
        return len(await asyncio.to_thread(self._sel, key, status))

    def _add(self, key: str, messages: list[ChatMessage], status: MessageStatus) -> None:
        for m in messages:
            self._c.state_append(self._ns(key), {"status": status.value, "message": m.model_dump(mode="json")})

    async def add_message(self, key: str, message: ChatMessage, status: MessageStatus = MessageStatus.ACTIVE) -> None:
        """Append one ``ChatMessage`` to ``key`` with ``status`` (default ``ACTIVE``)."""
        await asyncio.to_thread(self._add, key, [message], status)

    async def add_messages(
        self, key: str, messages: list[ChatMessage], status: MessageStatus = MessageStatus.ACTIVE
    ) -> None:
        """Append multiple ``ChatMessage`` objects to ``key`` with ``status`` (default ``ACTIVE``)."""
        await asyncio.to_thread(self._add, key, messages, status)

    async def set_messages(
        self, key: str, messages: list[ChatMessage], status: MessageStatus = MessageStatus.ACTIVE
    ) -> None:
        """Clear all existing messages for ``key`` and store ``messages`` in their place."""

        def go():
            self._c.state_clear(self._ns(key))
            self._add(key, messages, status)

        await asyncio.to_thread(go)

    async def delete_message(self, key: str, idx: int) -> ChatMessage | None:
        """Delete and return the message at zero-based index ``idx`` under ``key``, or ``None`` if
        out of range."""

        def go():
            items = self._all(key)
            if not 0 <= idx < len(items):
                return None
            self._c.state_delete(self._ns(key), items[idx]["key"])
            return self._msg(items[idx])

        return await asyncio.to_thread(go)

    async def delete_messages(self, key: str, status: MessageStatus | None = None) -> None:
        """Delete messages under ``key`` matching ``status`` (or all messages when ``status`` is
        ``None``)."""

        def go():
            if status is None:
                self._c.state_clear(self._ns(key))
                return
            for i in self._sel(key, status):
                self._c.state_delete(self._ns(key), i["key"])

        await asyncio.to_thread(go)

    async def delete_oldest_messages(self, key: str, n: int) -> list[ChatMessage]:
        """Delete and return the oldest ``n`` active messages under ``key``."""

        def go():
            old = self._sel(key, MessageStatus.ACTIVE)[:n]
            for i in old:
                self._c.state_delete(self._ns(key), i["key"])
            return [self._msg(i) for i in old]

        return await asyncio.to_thread(go)

    async def archive_oldest_messages(self, key: str, n: int) -> list[ChatMessage]:
        """Mark the oldest ``n`` active messages under ``key`` as ``ARCHIVED`` and return them."""

        def go():
            old = self._sel(key, MessageStatus.ACTIVE)[:n]
            for i in old:
                self._c.state_put(
                    self._ns(key),
                    i["key"],
                    {**i["value"], "status": MessageStatus.ARCHIVED.value},
                    expected_revision=i["version"],
                )
            return [self._msg(i) for i in old]

        return await asyncio.to_thread(go)

    async def get_keys(self) -> list[str]:
        """Return all stored chat keys under ``root``."""

        def go() -> list[str]:
            names = [n[-1] for n in self._c.iter_state_namespaces(prefix=self._root) if len(n) == len(self._root) + 1]
            for legacy in (c for c in names if _legacy_shaped(c)):
                self._ns(legacy)  # moves what 0.5.5 stored under it, so that the key can be read
            if any(_legacy_shaped(c) for c in names):
                names = [
                    n[-1] for n in self._c.iter_state_namespaces(prefix=self._root) if len(n) == len(self._root) + 1
                ]
            return [_uncomponent(c) for c in names]

        return await asyncio.to_thread(go)
