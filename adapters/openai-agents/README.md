<!-- SPDX-License-Identifier: Apache-2.0 -->
# oliviadb-openai-agents

An [OpenAI Agents SDK](https://openai.github.io/openai-agents-python/) session in
[OliviaDB](https://olivia-db.com/) (`OliviaDBSession`, the `agents.memory.Session` protocol):
a conversation's items in order, shared by every process that reaches the server. Tested with
openai-agents 0.26.0.

## Install

Not on PyPI yet (its trusted publisher is not registered there): install the wheel of the
GitHub Release, which pulls `oliviadb` from PyPI:

```sh
pip install https://github.com/OliviaDB/oliviadb-python/releases/download/v0.1.2/oliviadb_openai_agents-0.1.2-py3-none-any.whl
```

Python 3.10 or later.

## Example

A server from the core image (`docker run -d -p 8443:8443 -v oliviadb-data:/data
ghcr.io/oliviadb/oliviadb`), its API key in `OLIVIADB_API_KEY` and its certificate in
`oliviadb-ca.pem` (`docker cp <container>:/data/tls/server.pem oliviadb-ca.pem`):

```python
import asyncio
import os

from agents import Agent, Runner
from oliviadb import OliviaDbClient
from oliviadb_openai_agents import OliviaDBSession

client = OliviaDbClient("https://localhost:8443", api_key=os.environ["OLIVIADB_API_KEY"], ca_file="oliviadb-ca.pem")


async def main():
    session = OliviaDBSession("customer-42", client)
    agent = Agent(name="support", instructions="Answer briefly.")
    r = await Runner.run(agent, "Where is my order?", session=session)
    print(r.final_output)


asyncio.run(main())
```

## Links

* Documentation: <https://docs.olivia-db.com/>
* Repository: <https://github.com/OliviaDB/oliviadb-python> (`adapters/openai-agents`)

Licence: Apache-2.0.
