# SPDX-License-Identifier: Apache-2.0
"""A Pydantic AI agent with its conversation and long-term memory in OliviaDB. The model is a
local stand-in (`FunctionModel`: it answers with how many messages it was given and the memory
lines the capability recalled), so the example runs without an API key; with a
real model only `model=` changes.

    OLIVIADB_SERVER_URL=... OLIVIADB_API_KEY=... python examples/helpdesk.py
"""

from __future__ import annotations

import asyncio
import os

from oliviadb import OliviaDbClient
from oliviadb_pydantic_ai import OliviaDBConversationStore, OliviaDBMemory
from pydantic_ai import Agent
from pydantic_ai.conversation import Conversation
from pydantic_ai.messages import ModelMessage, ModelResponse, TextPart, UserPromptPart
from pydantic_ai.models.function import AgentInfo, FunctionModel


def reply(messages: list[ModelMessage], info: AgentInfo) -> ModelResponse:
    asked = [str(p.content) for m in messages for p in m.parts if isinstance(p, UserPromptPart)]
    remembered = [line for t in asked if "<memory-data>" in t for line in t.splitlines() if line.startswith("[m")]
    return ModelResponse(parts=[TextPart(f"{len(messages)} messages; memory: {' | '.join(remembered) or 'none'}")])


def agent(client: OliviaDbClient, thread: str | None = None) -> Agent[None, str]:
    return Agent(
        FunctionModel(reply),
        instructions="You are a helpdesk agent.",
        capabilities=[OliviaDBMemory(client, thread=thread)],
    )


async def turn(
    client: OliviaDbClient, conversation_id: str, text: str, root=("pydantic-ai", "example"), thread=None
) -> str:
    """One turn of a conversation: load it from OliviaDB (a new process would find it there), run, save."""
    store = OliviaDBConversationStore(client, root=root)
    conversation = await store.load(conversation_id) or Conversation(conversation_id=conversation_id)
    result = await agent(client, thread).run(text, conversation=conversation)
    await store.save(result)
    return result.output


async def main() -> None:
    client = OliviaDbClient(os.environ["OLIVIADB_SERVER_URL"], api_key=os.environ["OLIVIADB_API_KEY"])
    for text in ["My printer model is LX-200.", "It shows error E42."]:
        print(await turn(client, "ticket-1", text))


if __name__ == "__main__":
    asyncio.run(main())
