<!-- SPDX-License-Identifier: Apache-2.0 -->
# oliviadb-llamaindex

[LlamaIndex](https://www.llamaindex.ai/) memory in [OliviaDB](https://olivia-db.com/): a chat
store (`OliviaDBChatStore`, active and archived chat history) and a memory block
(`OliviaDBMemoryBlock`: flushed messages remembered, recalled for the latest message). Tested
with llama-index-core 0.14.26.

## Install

```sh
pip install oliviadb-llamaindex
```

Python 3.10 or later.

## Example

A server from the core image (`docker run -d -p 8443:8443 -v oliviadb-data:/data
ghcr.io/oliviadb/oliviadb`), its API key in `OLIVIADB_API_KEY` and its certificate in
`oliviadb-ca.pem` (`docker cp <container>:/data/tls/server.pem oliviadb-ca.pem`):

```python
import asyncio
import os

from llama_index.core.base.llms.types import ChatMessage
from llama_index.core.memory import Memory
from oliviadb import OliviaDbClient
from oliviadb_llamaindex import OliviaDBChatStore, OliviaDBMemoryBlock

client = OliviaDbClient("https://localhost:8443", api_key=os.environ["OLIVIADB_API_KEY"], ca_file="oliviadb-ca.pem")


async def main():
    memory = Memory.from_defaults(
        session_id="user-1",
        chat_store=OliviaDBChatStore(client, root=("llamaindex", "assistant")),
        memory_blocks=[OliviaDBMemoryBlock(client=client, thread="assistant")],
    )
    await memory.aput(ChatMessage(role="user", content="I play the cello on Sundays."))
    print(await memory.aget())


asyncio.run(main())
```

## Ids

An empty id is accepted, as in the framework's own stores: the server refuses an empty namespace component, so `""` is stored as `~` and an id that begins with `~` is stored with one more `~` in front. Data that 0.5.5 stored under an id that begins with exactly one `~` (stored as it was) is moved to that name the first time the id is used; an id that begins with `~~`, or is `~`, is not moved (its stored name cannot be told from another id's).

## Links

* Documentation: <https://docs.olivia-db.com/>
* Repository: <https://github.com/OliviaDB/oliviadb-python> (`adapters/llamaindex`)

Licence: Apache-2.0.
