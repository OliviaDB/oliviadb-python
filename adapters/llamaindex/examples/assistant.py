# SPDX-License-Identifier: Apache-2.0
"""A LlamaIndex Memory whose chat history and long-term memory are in OliviaDB. A tiny token
limit makes old messages flush into long-term memory at once, so the example shows them
coming back through recall. No LLM is needed to show the memory.

    OLIVIADB_SERVER_URL=... OLIVIADB_API_KEY=... python examples/assistant.py
"""

from __future__ import annotations

import asyncio
import os

from llama_index.core.base.llms.types import ChatMessage
from llama_index.core.memory import Memory
from oliviadb import OliviaDbClient
from oliviadb_llamaindex import OliviaDBChatStore, OliviaDBMemoryBlock


def memory(client: OliviaDbClient, session: str, root=("llamaindex", "example"), thread="assistant") -> Memory:
    return Memory.from_defaults(
        session_id=session,
        chat_store=OliviaDBChatStore(client, root=root),
        token_limit=60,
        chat_history_token_ratio=0.5,
        token_flush_size=20,
        memory_blocks=[OliviaDBMemoryBlock(client=client, thread=thread)],
        insert_method="user",  # recalled text stays out of the system message
    )


async def main():
    oliviadb = OliviaDbClient(os.environ["OLIVIADB_SERVER_URL"], api_key=os.environ["OLIVIADB_API_KEY"])
    m = memory(oliviadb, "u1")
    for t in ["My favourite composer is Arvo Part.", "I play the cello on Sundays.", "Remind me about the concert."]:
        await m.aput(ChatMessage(role="user", content=t))
    for msg in await m.aget():
        print(msg.role.value, ":", msg.content)


if __name__ == "__main__":
    asyncio.run(main())
