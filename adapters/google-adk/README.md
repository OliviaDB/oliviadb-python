<!-- SPDX-License-Identifier: Apache-2.0 -->
# oliviadb-google-adk

[Google ADK](https://google.github.io/adk-docs/) services in [OliviaDB](https://olivia-db.com/):
sessions with their events and session, user and app state (`OliviaDBSessionService`), and
long-term memory with ranked search per app and user (`OliviaDBMemoryService`). Tested with
google-adk 2.15.1.

## Install

Not on PyPI yet (its trusted publisher is not registered there): install the wheel of the
GitHub Release, which pulls `oliviadb` from PyPI:

```sh
pip install https://github.com/OliviaDB/oliviadb-python/releases/download/v0.1.3/oliviadb_google_adk-0.1.3-py3-none-any.whl
```

Python 3.10 or later.

## Example

A server from the core image (`docker run -d -p 8443:8443 -v oliviadb-data:/data
ghcr.io/oliviadb/oliviadb`), its API key in `OLIVIADB_API_KEY` and its certificate in
`oliviadb-ca.pem` (`docker cp <container>:/data/tls/server.pem oliviadb-ca.pem`):

```python
import os

from google.adk.agents import Agent
from google.adk.runners import Runner
from oliviadb import OliviaDbClient
from oliviadb_google_adk import OliviaDBMemoryService, OliviaDBSessionService

client = OliviaDbClient("https://localhost:8443", api_key=os.environ["OLIVIADB_API_KEY"], ca_file="oliviadb-ca.pem")
runner = Runner(
    agent=Agent(name="concierge", model=os.environ["ADK_MODEL"], instruction="Help the guest."),
    app_name="concierge",
    session_service=OliviaDBSessionService(client, root=("google-adk", "concierge")),
    memory_service=OliviaDBMemoryService(client, root=("google-adk", "concierge")),
)
```

## Links

* Documentation: <https://docs.olivia-db.com/>
* Repository: <https://github.com/OliviaDB/oliviadb-python> (`adapters/google-adk`)

Licence: Apache-2.0.
