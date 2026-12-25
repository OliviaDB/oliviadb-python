<!-- SPDX-License-Identifier: Apache-2.0 -->
# oliviadb-mem0

[Mem0](https://github.com/mem0ai/mem0) OSS on [OliviaDB](https://olivia-db.com/):
`OliviaDBVectorStore`, a Mem0 vector store, registered as the provider `"oliviadb"`. Tested with
mem0ai 2.2.1 (Python).

This is for the open-source `Memory` class. An application that uses Mem0's hosted client
(`MemoryClient`) needs no package: it points at OliviaDB's Mem0-compatible routes.

## Install

Python 3.10 or later. On PyPI from 0.7.0:

```sh
pip install oliviadb-mem0
```

It pulls `oliviadb` and `mem0ai`.

## Example

A server from the core image (`docker run -d -p 8443:8443 -v oliviadb-data:/data
ghcr.io/oliviadb/oliviadb`), its API key in `OLIVIADB_API_KEY` and its certificate in
`oliviadb-ca.pem` (`docker cp <container>:/data/tls/server.pem oliviadb-ca.pem`):

```python
import os

from mem0 import Memory
from oliviadb_mem0 import register

register()  # Mem0 has no plugin hook: this adds "oliviadb" to its provider tables
memory = Memory.from_config(
    {
        "vector_store": {
            "provider": "oliviadb",
            "config": {
                "url": "https://localhost:8443",
                "api_key": os.environ["OLIVIADB_API_KEY"],
                "ca_file": "oliviadb-ca.pem",
            },
        },
    }
)
memory.add("I am allergic to peanuts", user_id="ann")
print(memory.search("what can't I eat?", filters={"user_id": "ann"}))
```

`examples/memories.py` runs without a model.

## What is stored where

| Mem0 data | Where |
|---|---|
| memories: text, metadata, embedding | OliviaDB agent state, one document per memory in the namespace `(<root>, <collection_name>)`, default `("mem0", "mem0")` |
| Mem0's entity store (entities linked to memories) | the same, in `(<root>, "mem0_entities")` |
| change history (`memory.history`) and recent messages | Mem0's local SQLite file (`history_db_path`): Mem0 has no other backend for it |
| graph memory | mem0ai 2.x has no graph store to plug into |

So a second process or host sees the memories, but not the history file of the first.

## Behaviour

* Search ranks by cosine similarity, filters run in the server before the `top_k` cut, and keyword
  search (the BM25 part of Mem0's hybrid ranking) is OliviaDB's. The tests give the same calls to
  Mem0's Qdrant store and compare ids, order, scores and payloads for each filter operator.
  BM25 statistics are OliviaDB's (over all state the key can see), so keyword scores are not
  Qdrant's.
* Filter operators: `eq`, `ne`, `in`, `nin`, `gt`, `gte`, `lt`, `lte`, `contains`, `icontains`,
  `*`, `AND`, `OR`, `NOT`. Anything else is refused.
* All embeddings of a collection have one length. Changing the embedder needs a new collection.
* Tenant and access profile are those of the API key; the adapter needs no admin key. `root` keeps
  applications of one tenant apart; `user_id` is a filter, not a security boundary.
* A write of many memories is split into requests below the server's 1 MiB limit; each request
  is atomic, the whole call is not.
* Mem0's telemetry is Mem0's own (`MEM0_TELEMETRY=False` turns it off).

## Links

* Documentation: <https://docs.olivia-db.com/>
* Repository: <https://github.com/OliviaDB/oliviadb-python> (`adapters/mem0`)

Licence: Apache-2.0.
