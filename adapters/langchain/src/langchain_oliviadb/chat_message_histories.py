# SPDX-License-Identifier: Apache-2.0
"""LangChain `BaseChatMessageHistory` on OliviaDB agent state.

One session is one namespace ``[*root, session_id]`` (root default ``["langchain", "history"]``);
each message is a document under a fresh increasing key (``/v1/state/append``), so the messages of
a session read back in the order they were added, also from several processes. A message is stored
as langchain-core's own dict (``message_to_dict``).

A call of ``add_messages`` is one transaction on a server of 0.6.4 or later (``state_put`` with ``items``): all the
messages are stored or none, in one run of keys. Against an earlier server the client does what it can: the messages
are checked against the request limit first, the ones of a failed call that were stored are deleted again, and the
messages of one call are stored one after the other under the process's lock for the session; a second process can
still add messages between them.
"""

from __future__ import annotations

import contextlib
from collections.abc import Sequence
from typing import Any

from langchain_core.chat_history import BaseChatMessageHistory
from langchain_core.messages import BaseMessage, message_to_dict, messages_from_dict
from oliviadb import OliviaDbClient, OliviaDbError

from ._aio import AsyncStateClient, AsyncStates, SyncState, check_body_size, drive, namespace_lock, no_batch_write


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
        # All or nothing as far as a client can make it (OliviaDB/oliviadb#550): every message is checked
        # against the server's body limit before the first is written, and when a write fails the messages
        # of this call that were stored are deleted again before the error is raised. The batch is stored
        # as one run among the writes of this process (a lock per session); another process can still
        # add messages between them, and a connection that drops during the cleanup can leave some.
        docs = [message_to_dict(m) for m in messages]
        for i, d in enumerate(docs):
            check_body_size(f"message {i} of the batch", d)
        try:
            await io.state_put_many(self.namespace, [{"value": d} for d in docs])
            return
        except OliviaDbError as e:
            if not no_batch_write(e):
                raise
        # A server of an earlier release has no batch write: the client-side version.
        async with namespace_lock(self.namespace, isinstance(io, AsyncStateClient)):
            done: list[str] = []
            try:
                for d in docs:
                    done.append((await io.state_append(self.namespace, d))["key"])
            except BaseException:
                for k in done:
                    with contextlib.suppress(Exception):  # the original error is the one to report
                        await io.state_delete(self.namespace, k)
                raise

    async def _clear(self, io: Any) -> None:
        await io.state_clear(self.namespace)

    @property
    def messages(self) -> list[BaseMessage]:  # type: ignore[override]
        """All stored messages in this session in insertion order."""
        return drive(self._read(self._sync))

    def add_messages(self, messages: Sequence[BaseMessage]) -> None:
        """Append ``messages`` to the session atomically (on servers 0.6.4+)."""
        drive(self._add(self._sync, messages))

    def clear(self) -> None:
        """Delete all stored messages in this session."""
        drive(self._clear(self._sync))

    async def aget_messages(self) -> list[BaseMessage]:
        """Asynchronously return all stored messages in this session in insertion order."""
        return await self._read(self._async.get())

    async def aadd_messages(self, messages: Sequence[BaseMessage]) -> None:
        """Asynchronously append ``messages`` to the session."""
        await self._add(self._async.get(), messages)

    async def aclear(self) -> None:
        """Asynchronously delete all stored messages in this session."""
        await self._clear(self._async.get())
