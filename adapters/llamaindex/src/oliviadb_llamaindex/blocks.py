# SPDX-License-Identifier: Apache-2.0
"""Long-term memory block on OliviaDB agent memory (remember / recall)."""

from __future__ import annotations

import asyncio
import hashlib
from typing import Any

from llama_index.core.base.llms.types import ChatMessage
from llama_index.core.memory.memory import BaseMemoryBlock
from pydantic import ConfigDict, Field


class OliviaDBMemoryBlock(BaseMemoryBlock[str]):
    """Messages flushed from short-term memory become OliviaDB episodes of `thread`; the block's
    content is OliviaDB's recall for the latest message (facts and episodes, within `budget`
    tokens), with refs OliviaDB can be given feedback on."""

    model_config = ConfigDict(arbitrary_types_allowed=True)
    name: str = Field(default="oliviadb_memory")
    description: str | None = Field(default="Long-term memory kept in OliviaDB")
    client: Any = Field(exclude=True)
    thread: str = Field(default="llamaindex")
    budget: int = Field(default=400)
    # True: recall only the episodes of `thread` (facts carry no thread and are left out). False: any
    # thread of the key can be recalled.
    thread_only: bool = Field(default=False)

    async def _aget(self, messages: list[ChatMessage] | None = None, **block_kwargs: Any) -> str:
        if not messages:
            return ""
        query = next((m.content for m in reversed(messages) if m.content), "")
        if not query:
            return ""
        if self.thread_only:
            r = await asyncio.to_thread(self.client.recall, query, self.budget, self.thread, thread_only=True)
        else:
            r = await asyncio.to_thread(self.client.recall, query, self.budget, None)
        return r.get("text", "")

    async def _aput(self, messages: list[ChatMessage]) -> None:
        text = "\n".join(f"{m.role.value}: {m.content}" for m in messages if m.content)
        if not text:
            return
        step = hashlib.sha256((self.thread + text).encode()).hexdigest()[:32]
        await asyncio.to_thread(self.client.remember, self.thread, text, step)
