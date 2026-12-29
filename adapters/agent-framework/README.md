<!-- SPDX-License-Identifier: Apache-2.0 -->
# oliviadb-agent-framework

[Microsoft Agent Framework](https://github.com/microsoft/agent-framework) providers in
[OliviaDB](https://olivia-db.com/): session history (`OliviaDBHistoryProvider`) and long-term
memory recalled before a run, as a user message marked as data, and remembered after it
(`OliviaDBMemoryProvider`). Tested with agent-framework-core 1.26.0.

## Install

```sh
pip install oliviadb-agent-framework agent-framework-openai
```

`agent-framework-openai` is the chat client of the example below, which reads `OPENAI_API_KEY`;
any Agent Framework chat client serves. Python 3.11 or later (agent-framework-core needs it); opentelemetry-api below 1.46, whose
changed `get_logger` agent-framework-core 1.26 cannot import with.

## Example

A server from the core image (`docker run -d -p 8443:8443 -v oliviadb-data:/data
ghcr.io/oliviadb/oliviadb`), its API key in `OLIVIADB_API_KEY` and its certificate in
`oliviadb-ca.pem` (`docker cp <container>:/data/tls/server.pem oliviadb-ca.pem`):

```python
import asyncio
import os

from agent_framework import Agent
from agent_framework.openai import OpenAIChatClient
from oliviadb import OliviaDbClient
from oliviadb_agent_framework import OliviaDBHistoryProvider, OliviaDBMemoryProvider

client = OliviaDbClient("https://localhost:8443", api_key=os.environ["OLIVIADB_API_KEY"], ca_file="oliviadb-ca.pem")
chat_client = OpenAIChatClient(model="gpt-4o-mini")
agent = Agent(
    chat_client,
    "You are a helpdesk agent.",
    context_providers=[
        OliviaDBHistoryProvider(client, root=["helpdesk", "history"]),
        OliviaDBMemoryProvider(client, thread="helpdesk"),
    ],
)


async def main():
    session = agent.create_session(session_id="ticket-1")
    print(await agent.run("Where is my order?", session=session))


asyncio.run(main())
```

**One key for several people shares their memory: each of them can get the facts the others told
the agent.** `thread` only ranks recall. Give each person a key with a `principal` of its own:

```python
ann = OliviaDbClient("https://localhost:8443", api_key=os.environ["OLIVIADB_KEY_ANN"], ca_file="oliviadb-ca.pem")
ben = OliviaDbClient("https://localhost:8443", api_key=os.environ["OLIVIADB_KEY_BEN"], ca_file="oliviadb-ca.pem")
```

## Recalled text is data

What is recalled can hold words that other people wrote. It goes to the model in a user message, between `<memory-data>` markers after a line saying that it is data, and never into the instructions or a system message. This lowers the weight of an instruction hidden in such text; it does not stop a model from following it, so do not give an agent that reads memory more rights than you would give its users.

By default a recall can bring episodes and facts of every thread of the API key: the thread only favours its own. Where one key serves several people, set `thread_only=True` (facts carry no thread and are then not recalled), or give each person a key with a `principal` of its own, which is the only full separation.

## Links

* Documentation: <https://docs.olivia-db.com/>
* Repository: <https://github.com/OliviaDB/oliviadb-python> (`adapters/agent-framework`)

Licence: Apache-2.0.
