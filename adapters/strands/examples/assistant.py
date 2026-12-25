# SPDX-License-Identifier: Apache-2.0
"""A Strands agent with its session and long-term memory in OliviaDB. The model is a local
stand-in (it answers with how many user messages it was given and the memory entries injected into
the last one), so the example runs without an API key; with a real model only `model=` changes.

    OLIVIADB_SERVER_URL=... OLIVIADB_API_KEY=... python examples/assistant.py
"""

from __future__ import annotations

import asyncio
import os
import re
from collections.abc import AsyncIterable
from typing import Any

from oliviadb import OliviaDbClient
from oliviadb_strands import OliviaDBMemoryStore, OliviaDBStorage
from strands import Agent
from strands.memory import MemoryManager
from strands.models.model import Model
from strands.session.snapshot_session_manager import SnapshotSessionManager
from strands.types.content import Messages
from strands.types.streaming import StreamEvent


class CountingModel(Model):
    """Replies "N user messages; memory: ..." (the history the session gave it)."""

    def update_config(self, **model_config: Any) -> None:
        pass

    def get_config(self) -> Any:
        return {}

    def structured_output(self, output_model: Any, prompt: Messages, system_prompt: str | None = None, **kwargs: Any):  # type: ignore[no-untyped-def]
        raise NotImplementedError

    async def stream(self, messages: Messages, *args: Any, **kwargs: Any) -> AsyncIterable[StreamEvent]:  # type: ignore[override]
        users = [m for m in messages if m["role"] == "user"]
        last = " ".join(b.get("text", "") for b in users[-1]["content"])
        # The memory manager injects the recalled entries into the last user message as <memory> XML.
        found = re.findall(r"<entry[^>]*>(.*?)</entry>", last, re.S)
        text = f"{len(users)} user messages; memory: {' | '.join(f.strip() for f in found) or 'none'}"
        yield {"messageStart": {"role": "assistant"}}
        yield {"contentBlockStart": {"start": {}}}
        yield {"contentBlockDelta": {"delta": {"text": text}}}
        yield {"contentBlockStop": {}}
        yield {"messageStop": {"stopReason": "end_turn"}}


def agent(
    client: OliviaDbClient, session_id: str, root: tuple[str, ...] = ("strands", "example"), thread: str = "notes"
) -> Agent:
    return Agent(
        model=CountingModel(),
        session_manager=SnapshotSessionManager(session_id, storage=OliviaDBStorage(client, root=root)),
        memory_manager=MemoryManager(
            stores=[OliviaDBMemoryStore(client, name="notes", thread=thread)], add_tool_config=True
        ),
        callback_handler=None,
    )


if __name__ == "__main__":
    client = OliviaDbClient(os.environ["OLIVIADB_SERVER_URL"], api_key=os.environ["OLIVIADB_API_KEY"])
    # A fact the agent should know before the conversation starts (an agent can also add memories with the
    # add_memory tool, or the store can extract them from the conversation).
    asyncio.run(OliviaDBMemoryStore(client, name="notes").add("The customer's printer is an LX-200."))
    for text in ["My printer does not print.", "It shows error E42."]:
        print(agent(client, "ticket-1")(text))
