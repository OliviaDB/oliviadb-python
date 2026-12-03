# SPDX-License-Identifier: Apache-2.0
"""An OpenAI Agents SDK agent with its conversation in OliviaDB. The model here is a local
stand-in (it answers with how many user messages it was given) so the example runs
without an API key; with a real model only `model=` changes.

    OLIVIADB_SERVER_URL=... OLIVIADB_API_KEY=... python examples/echo_agent.py
"""

from __future__ import annotations

import asyncio
import os

from agents import Agent, Runner
from agents.items import ModelResponse
from agents.models.interface import Model
from agents.usage import Usage
from oliviadb import OliviaDbClient
from oliviadb_openai_agents import OliviaDBSession
from openai.types.responses import ResponseOutputMessage, ResponseOutputText


class CountingModel(Model):
    """Replies "I have seen N user messages." (the history the session gave it)."""

    async def get_response(
        self,
        system_instructions,
        input,
        model_settings,
        tools,
        output_schema,
        handoffs,
        tracing,
        *,
        previous_response_id=None,
        conversation_id=None,
        prompt=None,
    ):
        items = [input] if isinstance(input, str) else input
        n = sum(1 for i in items if isinstance(i, str) or (isinstance(i, dict) and i.get("role") == "user"))
        msg = ResponseOutputMessage(
            id="msg_1",
            type="message",
            role="assistant",
            status="completed",
            content=[ResponseOutputText(type="output_text", text=f"I have seen {n} user messages.", annotations=[])],
        )
        return ModelResponse(output=[msg], usage=Usage(), response_id=None)

    def stream_response(self, *a, **k):
        raise NotImplementedError


def agent() -> Agent:
    return Agent(name="echo", instructions="Count.", model=CountingModel())


async def main():
    session = OliviaDBSession(
        "demo", OliviaDbClient(os.environ["OLIVIADB_SERVER_URL"], api_key=os.environ["OLIVIADB_API_KEY"])
    )
    for text in ["hello", "again"]:
        r = await Runner.run(agent(), text, session=session)
        print(r.final_output)


if __name__ == "__main__":
    asyncio.run(main())
