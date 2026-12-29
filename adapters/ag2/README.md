<!-- SPDX-License-Identifier: Apache-2.0 -->
# oliviadb-ag2

[AG2](https://docs.ag2.ai/) (the AutoGen successor) on [OliviaDB](https://olivia-db.com/):

* `OliviaDBKnowledgeStore`, an `ag2.knowledge.KnowledgeStore`, the virtual file system an agent keeps
  what it knows in (`read`, `write`, `list`, `delete`, `exists`, `append`, `read_range`, `on_change`,
  and the optional scoped writes and `list_versions_under`):
  `Agent(..., plugins=[KnowledgePlugin(store=OliviaDBKnowledgeStore(client))])`.
* `OliviaDBStorage`, an `ag2.history.Storage`, where a stream keeps its events: a conversation
  resumes in another process from `MemoryStream(OliviaDBStorage(client), id=..., decode_history=events_decoder())`.

Tested with ag2 1.4.4 (Python 3.11 or later).

## Install

On PyPI from 0.7.0:

```sh
pip install oliviadb-ag2 "ag2[openai]"
```

The adapter pulls `oliviadb` and `ag2`; the `openai` extra is for the model of the example below,
which reads `OPENAI_API_KEY`.

## Example

A server from the core image (`docker run -d -p 8443:8443 -v oliviadb-data:/data
ghcr.io/oliviadb/oliviadb`), its API key in `OLIVIADB_API_KEY` and its certificate in
`oliviadb-ca.pem` (`docker cp <container>:/data/tls/server.pem oliviadb-ca.pem`):

```python
import asyncio
import os

from ag2 import Agent
from ag2.config import OpenAIConfig
from ag2.knowledge import KnowledgePlugin
from ag2.stream import MemoryStream
from oliviadb import OliviaDbClient
from oliviadb_ag2 import OliviaDBKnowledgeStore, OliviaDBStorage, events_decoder

client = OliviaDbClient("https://localhost:8443", api_key=os.environ["OLIVIADB_API_KEY"], ca_file="oliviadb-ca.pem")
store = OliviaDBKnowledgeStore(client)
storage = OliviaDBStorage(client)
agent = Agent("helpdesk", config=OpenAIConfig("gpt-4o-mini"), plugins=[KnowledgePlugin(store=store)])


async def main():
    stream = MemoryStream(storage, id="ticket-1", decode_history=events_decoder())
    print((await agent.ask("Where is my order?", stream=stream)).body)


asyncio.run(main())
```

`examples/agent.py` runs the same with ag2's scripted test model (no API key).

## How it is stored

* **Knowledge store.** A file is a head document in the namespace of its directory, its content is
  parts in a namespace of their own (an append reserves the next sequence numbers and the byte range
  with a compare-and-swap on the head, then writes the part, so concurrent appends from any process
  never overlap and each gets its own offset; `write` puts a new generation of parts and switches the
  head). Directories are implicit, as in ag2's other stores. A reader that finds a part missing waits a
  few seconds for the append in flight, then raises: an append interrupted by a crash is reported, and
  writing the file again repairs it. `on_change` polls `list_versions_under` (ag2's polling watcher, as
  its Redis and SQLite stores do), which scans the files under the path.
* **Event history.** Each event is a document of `(<root>, "s", <stream id>, <epoch>)` with an
  increasing key, as JSON text in the form of ag2's own Redis storage (the server's JSON round trip of
  a float is not exact to the last digit). `set_history` writes a new epoch and switches to it.
  As with ag2's JSON Redis storage the history is read as untyped records and an agent turn needs
  `decode_history`: `events_decoder(*your_event_classes)` restores the events ag2 defines and the classes
  you name, and nothing else (stored data never chooses a class).
* A document is at most about 1 MiB: larger content and events are stored in several parts.

## Links

* Documentation: <https://docs.olivia-db.com/>
* Repository: <https://github.com/OliviaDB/oliviadb-python> (`adapters/ag2`)

Licence: Apache-2.0.
