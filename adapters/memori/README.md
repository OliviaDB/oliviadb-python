<!-- SPDX-License-Identifier: Apache-2.0 -->
# oliviadb-memori

[Memori](https://memorilabs.ai/) with your own database
([BYODB](https://memorilabs.ai/docs/memori-byodb/databases/cockroachdb)) being
[OliviaDB](https://olivia-db.com/): a storage adapter and driver, so that
`Memori(conn=OliviaDBConnection(client))` keeps its records in OliviaDB. Tested with memori
3.3.6 (Python).

## Install

Python 3.10 or later. On PyPI from 0.7.0:

```sh
pip install oliviadb-memori openai
```

The adapter pulls `oliviadb` and `memori`; `openai` is for the model client of the example below.

## Example

A server from the core image (`docker run -d -p 8443:8443 -v oliviadb-data:/data
ghcr.io/oliviadb/oliviadb`), its API key in `OLIVIADB_API_KEY` and its certificate in
`oliviadb-ca.pem` (`docker cp <container>:/data/tls/server.pem oliviadb-ca.pem`):

```python
import os

from memori import Memori
from oliviadb import OliviaDbClient
from oliviadb_memori import OliviaDBConnection
from openai import OpenAI

db = OliviaDbClient("https://localhost:8443", api_key=os.environ["OLIVIADB_API_KEY"], ca_file="oliviadb-ca.pem")
llm = OpenAI()
mem = Memori(conn=OliviaDBConnection(db)).llm.register(llm)
mem.attribution(entity_id="ann", process_id="assistant")
mem.config.storage.build()
llm.chat.completions.create(model="gpt-4o-mini", messages=[{"role": "user", "content": "I am allergic to peanuts"}])
mem.augmentation.wait()
```

Import `oliviadb_memori` before `Memori(...)`: importing it registers the adapter.

## What is stored where

State documents under `("memori",)` (`root=` of `OliviaDBConnection`):

| Memori data | Namespace |
|---|---|
| entities, processes | `(root, "entity")`, `(root, "process")` |
| sessions, conversations and their summaries | `(root, "session")`, `(root, "conversation")`, `(root, "conversation_by_session")` |
| conversation messages | `(root, "message", <conversation id>)`, in order |
| facts with their embeddings, mentions | `(root, "fact", <entity id>)`, `(root, "fact_id")` |
| knowledge graph triples | `(root, "graph", <entity id>)`, subject, predicate and object in each |
| process attributes | `(root, "attribute", <process id>)` |
| id counters, schema revision | `(root, "ids")`, `(root, "schema")` |

Memori downloads its embedding model (about 90 MB) into `.fastembed_cache` of the working directory; set
`FASTEMBED_CACHE_DIR` to keep it elsewhere.

Embeddings are computed by Memori on your host, and Memori ranks recall itself: it reads the
entity's facts (the newest `recall_embeddings_limit`) from OliviaDB.

Fact extraction ("advanced augmentation") is Memori's hosted service, also with your own database:
the conversation is sent to it.

## Limits

* No transaction spans several records (as with Memori's MongoDB driver): a process that stops
  in the middle of a write can leave an id without its record, which is passed over.
* Recall reads all facts of an entity before it keeps the newest: it suits thousands of facts per
  entity, not millions.
* The TypeScript SDK of Memori has its own storage bindings; this package is for Python.
* Tenant and access profile are those of the API key; the adapter needs no admin key. `root` keeps
  applications of one tenant apart; `entity_id` is not a security boundary.

## Links

* Documentation: <https://docs.olivia-db.com/>
* Repository: <https://github.com/OliviaDB/oliviadb-python> (`adapters/memori`)

Licence: Apache-2.0.
