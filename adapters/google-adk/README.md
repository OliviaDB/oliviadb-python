<!-- SPDX-License-Identifier: Apache-2.0 -->
# oliviadb-google-adk

[Google ADK](https://google.github.io/adk-docs/) services in [OliviaDB](https://olivia-db.com/):
sessions with their events and session, user and app state (`OliviaDBSessionService`), and
long-term memory with ranked search per app and user (`OliviaDBMemoryService`). Tested with
google-adk 2.15.1.

## Install

```sh
pip install oliviadb-google-adk
```

Python 3.11 or later (as google-adk requires).

## Example

A server from the core image (`docker run -d -p 8443:8443 -v oliviadb-data:/data
ghcr.io/oliviadb/oliviadb`), its API key in `OLIVIADB_API_KEY` and its certificate in
`oliviadb-ca.pem` (`docker cp <container>:/data/tls/server.pem oliviadb-ca.pem`):

```python
import asyncio
import os

from google.adk.agents import Agent
from google.adk.runners import Runner
from google.genai import types
from oliviadb import OliviaDbClient
from oliviadb_google_adk import OliviaDBMemoryService, OliviaDBSessionService

client = OliviaDbClient("https://localhost:8443", api_key=os.environ["OLIVIADB_API_KEY"], ca_file="oliviadb-ca.pem")
runner = Runner(
    agent=Agent(name="concierge", model=os.environ["ADK_MODEL"], instruction="Help the guest."),
    app_name="concierge",
    session_service=OliviaDBSessionService(client, root=("google-adk", "concierge")),
    memory_service=OliviaDBMemoryService(client, root=("google-adk", "concierge")),
)


async def main():
    who = {"app_name": "concierge", "user_id": "ann", "session_id": "stay-1"}
    if not await runner.session_service.get_session(**who):
        await runner.session_service.create_session(**who)
    question = types.Content(role="user", parts=[types.Part(text="Where is my order?")])
    async for event in runner.run_async(user_id="ann", session_id="stay-1", new_message=question):
        if event.is_final_response():
            print(event.content.parts[0].text)


asyncio.run(main())
```

Set `ADK_MODEL` to a model ADK knows (for example `gemini-2.5-flash`, which reads
`GOOGLE_API_KEY`).

## Ids

An empty id is accepted, as in the framework's own stores: the server refuses an empty namespace component, so `""` is stored as `~` and an id that begins with `~` is stored with one more `~` in front. Data that 0.5.5 stored under an id that begins with exactly one `~` (stored as it was) is moved to that name the first time the id is used; an id that begins with `~~`, or is `~`, is not moved (its stored name cannot be told from another id's).

## Links

* Documentation: <https://docs.olivia-db.com/>
* Repository: <https://github.com/OliviaDB/oliviadb-python> (`adapters/google-adk`)

Licence: Apache-2.0.
