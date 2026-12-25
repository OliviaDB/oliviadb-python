# SPDX-License-Identifier: Apache-2.0
"""An AG2 agent whose conversation and knowledge live in OliviaDB. The model is ag2's scripted test
model, so the example runs without an API key; with a real model only `config=` changes.

    OLIVIADB_SERVER_URL=... OLIVIADB_API_KEY=... python examples/agent.py
"""

from __future__ import annotations

import asyncio
import os

from ag2 import Agent
from ag2.knowledge import KnowledgePlugin
from ag2.stream import MemoryStream
from ag2.testing import TestConfig
from oliviadb import OliviaDbClient
from oliviadb_ag2 import OliviaDBKnowledgeStore, OliviaDBStorage, events_decoder


async def main() -> None:
    client = OliviaDbClient(os.environ["OLIVIADB_SERVER_URL"], api_key=os.environ["OLIVIADB_API_KEY"])
    store = OliviaDBKnowledgeStore(client, root=("ag2", "example", "knowledge"))
    agent = Agent("helpdesk", config=TestConfig("Your order ships on Monday."), plugins=[KnowledgePlugin(store=store)])
    storage = OliviaDBStorage(client, root=("ag2", "example", "streams"))

    # ag2 reads JSON history as untyped records: the decoder names the event classes to restore.
    def stream() -> MemoryStream:
        return MemoryStream(storage, id="ticket-1", decode_history=events_decoder())

    print((await agent.ask("Where is my order?", stream=stream())).body)
    print((await agent.ask("And the invoice?", stream=stream())).body)  # a new stream object: the history is replayed

    history = list(await OliviaDBStorage(client, root=("ag2", "example", "streams")).get_history("ticket-1"))
    print([e.type_name.rsplit(".", 1)[-1] for e in history])
    print(await store.list("/"))


asyncio.run(main())
