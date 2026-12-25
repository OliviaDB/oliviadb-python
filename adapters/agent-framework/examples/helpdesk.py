# SPDX-License-Identifier: Apache-2.0
"""A Microsoft Agent Framework agent with its history and long-term memory in OliviaDB. The
chat client is a local stand-in (it answers with what the memory provider recalled), so the
example runs without a model; with a real client only `client` changes.

    OLIVIADB_SERVER_URL=... OLIVIADB_API_KEY=... python examples/helpdesk.py
"""

from __future__ import annotations

import asyncio
import os
from collections.abc import Mapping, Sequence
from typing import Any

from agent_framework import Agent, BaseChatClient, ChatResponse, Message
from oliviadb import OliviaDbClient
from oliviadb_agent_framework import OliviaDBHistoryProvider, OliviaDBMemoryProvider


class EchoMemoryClient(BaseChatClient):
    """Replies with the number of conversation messages it got and the memory lines of the
    message the memory provider adds (a user message marked as data)."""

    async def _get(self, messages: Sequence[Message], options: Mapping[str, Any]) -> ChatResponse:
        memory = [m for m in messages if m.role == "user" and "<memory-data>" in m.text]
        convo = [m for m in messages if m.role in ("user", "assistant") and m not in memory]
        remembered = [line for m in memory for line in m.text.splitlines() if line.startswith("[m")]
        return ChatResponse(
            messages=[Message("assistant", [f"{len(convo)} messages; memory: {' | '.join(remembered) or 'none'}"])]
        )

    def _inner_get_response(
        self, *, messages: Sequence[Message], stream: bool, options: Mapping[str, Any], **kwargs: Any
    ):
        if stream:
            raise NotImplementedError("the example client does not stream")
        return self._get(messages, options)


def agent(client: OliviaDbClient, root=("agent-framework", "example"), thread=None) -> Agent:
    return Agent(
        EchoMemoryClient(),
        "You are a helpdesk agent.",
        context_providers=[
            OliviaDBHistoryProvider(client, root=[*root, "history"]),
            OliviaDBMemoryProvider(client, thread=thread),
        ],
    )


async def main():
    oliviadb = OliviaDbClient(os.environ["OLIVIADB_SERVER_URL"], api_key=os.environ["OLIVIADB_API_KEY"])
    a = agent(oliviadb)
    s = a.create_session(session_id="ticket-1")
    for t in ["My printer model is LX-200.", "It shows error E42."]:
        print((await a.run(t, session=s)).text)


if __name__ == "__main__":
    asyncio.run(main())
