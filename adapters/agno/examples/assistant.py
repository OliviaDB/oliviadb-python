# SPDX-License-Identifier: Apache-2.0
"""An Agno agent whose sessions, runs and memories live in OliviaDB. The model is a local stand-in
(it answers how many user messages the agent's history gave it), so the example runs without an API
key; with a real model only `model=` changes.

    OLIVIADB_SERVER_URL=... OLIVIADB_API_KEY=... python examples/assistant.py
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from typing import Any

from agno.agent import Agent
from agno.models.base import Model
from agno.models.response import ModelResponse
from oliviadb import OliviaDbClient
from oliviadb_agno import OliviaDb


@dataclass
class CountingModel(Model):
    id: str = "counting"
    name: str = "Counting"
    provider: str = "example"

    def invoke(self, messages: Any, assistant_message: Any, *args: Any, **kwargs: Any) -> ModelResponse:
        text = f"{len([m for m in messages if m.role == 'user'])} user messages in this session"
        assistant_message.content = text
        return ModelResponse(content=text, role="assistant")

    async def ainvoke(self, *args: Any, **kwargs: Any) -> ModelResponse:
        return self.invoke(*args, **kwargs)

    def invoke_stream(self, *args: Any, **kwargs: Any) -> Any:
        yield self.invoke(*args, **kwargs)

    async def ainvoke_stream(self, *args: Any, **kwargs: Any) -> Any:
        yield self.invoke(*args, **kwargs)

    def _parse_provider_response(self, response: Any, **kwargs: Any) -> ModelResponse:
        return response  # type: ignore[no-any-return]

    def _parse_provider_response_delta(self, response: Any) -> ModelResponse:
        return response  # type: ignore[no-any-return]


def agent(client: OliviaDbClient, session_id: str, root: tuple[str, ...] = ("agno", "example")) -> Agent:
    return Agent(
        model=CountingModel(),
        db=OliviaDb(client, root=root),
        session_id=session_id,
        add_history_to_context=True,
    )


if __name__ == "__main__":
    client = OliviaDbClient(os.environ["OLIVIADB_SERVER_URL"], api_key=os.environ["OLIVIADB_API_KEY"])
    for text in ["My printer does not print.", "It shows error E42."]:
        # A new agent and a new database object each turn, as a new process would have.
        print(agent(client, "ticket-1").run(text).content)
