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
        insert_method="user",  # recalled text stays out of the system message
    )
    await memory.aput(ChatMessage(role="user", content="I play the cello on Sundays."))
    print(await memory.aget())


asyncio.run(main())
```

**One key for several people shares their memory: each of them can get the facts the others told
the agent.** `thread` only ranks recall. Give each person a key with a `principal` of its own:

```python
ann = OliviaDbClient("https://localhost:8443", api_key=os.environ["OLIVIADB_KEY_ANN"], ca_file="oliviadb-ca.pem")
ben = OliviaDbClient("https://localhost:8443", api_key=os.environ["OLIVIADB_KEY_BEN"], ca_file="oliviadb-ca.pem")
```

## Ids

An empty id is accepted, as in the framework's own stores: the server refuses an empty namespace component, so `""` is stored as `~` and an id that begins with `~` is stored with one more `~` in front. Data that 0.5.5 stored under an id that begins with exactly one `~` (stored as it was) is moved to that name the first time the id is used; an id that begins with `~~`, or is `~`, is not moved (its stored name cannot be told from another id's).

## Recalled text is data

What is recalled can hold words that other people wrote. The block returns it between `<memory-data>` markers after a line saying that it is data. Where it goes is decided by LlamaIndex: by default a `Memory` puts the blocks into the system message, so pass `insert_method="user"` to `Memory.from_defaults` to keep recalled text out of it. This lowers the weight of an instruction hidden in such text; it does not stop a model from following it, so do not give an agent that reads memory more rights than you would give its users.

By default a recall can bring episodes and facts of every thread of the API key: the thread only favours its own. Where one key serves several people, set `thread_only=True` on the block (facts carry no thread and are then not recalled), or give each person a key with a `principal` of its own, which is the only full separation.

## Links

* Documentation: <https://docs.olivia-db.com/>
* Repository: <https://github.com/OliviaDB/oliviadb-python> (`adapters/llamaindex`)

Licence: Apache-2.0.
