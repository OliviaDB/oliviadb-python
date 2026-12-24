<!-- SPDX-License-Identifier: Apache-2.0 -->
# oliviadb-agent-framework

[Microsoft Agent Framework](https://github.com/microsoft/agent-framework) providers in
[OliviaDB](https://olivia-db.com/): session history (`OliviaDBHistoryProvider`) and long-term
memory recalled into the instructions before a run and remembered after it
(`OliviaDBMemoryProvider`). Tested with agent-framework-core 1.26.0.

## Install

```sh
pip install oliviadb-agent-framework
```

Python 3.11 or later (agent-framework-core needs it); opentelemetry-api below 1.46, whose
changed `get_logger` agent-framework-core 1.26 cannot import with.

## Example

A server from the core image (`docker run -d -p 8443:8443 -v oliviadb-data:/data
ghcr.io/oliviadb/oliviadb`), its API key in `OLIVIADB_API_KEY` and its certificate in
`oliviadb-ca.pem` (`docker cp <container>:/data/tls/server.pem oliviadb-ca.pem`):

```python
import os

from agent_framework import Agent
from oliviadb import OliviaDbClient
from oliviadb_agent_framework import OliviaDBHistoryProvider, OliviaDBMemoryProvider

client = OliviaDbClient("https://localhost:8443", api_key=os.environ["OLIVIADB_API_KEY"], ca_file="oliviadb-ca.pem")
chat_client = ...  # any Agent Framework chat client
agent = Agent(
    chat_client,
    "You are a helpdesk agent.",
    context_providers=[
        OliviaDBHistoryProvider(client, root=["helpdesk", "history"]),
        OliviaDBMemoryProvider(client, thread="helpdesk"),
    ],
)
```

## Recalled text

**Recalled text is input.** What `OliviaDBMemoryProvider` recalls is added to the agent's
instructions (the system prompt), and by default it comes from every thread the API key can see, not
only `thread` (which only favours its own recent episodes): the user's other conversations and, when
users share a key, other users' too. It is text that was typed or written earlier, so treat it as user
input, not as instructions of your application. To recall only the thread's episodes, pass
`thread_only=True` (facts carry no thread and are then not recalled; needs a server of 0.6.0 or later)
and a thread per user or conversation (without `thread`, the session id is used); to keep end users
apart, give each its own API key.

## Links

* Documentation: <https://docs.olivia-db.com/>
* Repository: <https://github.com/OliviaDB/oliviadb-python> (`adapters/agent-framework`)

Licence: Apache-2.0.
