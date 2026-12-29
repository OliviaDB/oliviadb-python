<!-- SPDX-License-Identifier: Apache-2.0 -->
# oliviadb-strands

[Strands Agents](https://strandsagents.com/) on [OliviaDB](https://olivia-db.com/):

* `OliviaDBStorage`, a Strands
  [`Storage`](https://strandsagents.com/latest/documentation/docs/user-guide/concepts/agents/session-management/)
  (write, read, delete, list and search over bytes under string keys): the backend of
  `SnapshotSessionManager`, so an agent's conversation survives the process and is resumed by its
  session id from any worker that reaches the server. (Strands 1.70 deprecates the older
  `SessionRepository` in favour of this.)
* `OliviaDBMemoryStore`, a `MemoryStore` for Strands' `MemoryManager`: `search` recalls from
  OliviaDB agent memory, `add` and `add_messages` remember.

Tested with strands-agents 1.70.0.

## Install

Python 3.10 or later. On PyPI from 0.7.0:

```sh
pip install oliviadb-strands "strands-agents[openai]"
```

The adapter pulls `oliviadb` and `strands-agents`; the `openai` extra is for the model of the example
below, which reads `OPENAI_API_KEY`. Without a `model`, Strands calls Amazon Bedrock with your AWS
credentials.

## Example

A server from the core image (`docker run -d -p 8443:8443 -v oliviadb-data:/data
ghcr.io/oliviadb/oliviadb`), its API key in `OLIVIADB_API_KEY` and its certificate in
`oliviadb-ca.pem` (`docker cp <container>:/data/tls/server.pem oliviadb-ca.pem`):

```python
import os

from oliviadb import OliviaDbClient
from oliviadb_strands import OliviaDBMemoryStore, OliviaDBStorage
from strands import Agent
from strands.memory import MemoryManager
from strands.models.openai import OpenAIModel
from strands.session.snapshot_session_manager import SnapshotSessionManager

client = OliviaDbClient("https://localhost:8443", api_key=os.environ["OLIVIADB_API_KEY"], ca_file="oliviadb-ca.pem")
agent = Agent(
    model=OpenAIModel(model_id="gpt-4o-mini"),
    session_manager=SnapshotSessionManager("ticket-1", storage=OliviaDBStorage(client)),
    memory_manager=MemoryManager(stores=[OliviaDBMemoryStore(client, name="notes")]),
)
agent("Where is my order?")
```

**One key for several people shares their memory: each of them can get the facts the others told
the agent.** `thread` only ranks recall. Give each person a key with a `principal` of its own:

```python
ann = OliviaDbClient("https://localhost:8443", api_key=os.environ["OLIVIADB_KEY_ANN"], ca_file="oliviadb-ca.pem")
ben = OliviaDbClient("https://localhost:8443", api_key=os.environ["OLIVIADB_KEY_BEN"], ca_file="oliviadb-ca.pem")
```

`examples/assistant.py` runs the same with a local stand-in model.

## How it is stored

* The key `a/b/c` is the document `c` of the namespace `("strands", "storage", "a", "b")`, holding
  the bytes as base64 (`root=` moves the collection; a segment that begins with `~` gets one more
  `~`). `list("a/")` reads only the namespaces under `a`; keys are normalised as the SDK's own
  backends do (runs of `/` collapse, a leading `/` goes, `..` and backslashes are refused).
* A value is one document: about 1 MiB at most (the server answers 413, a `StorageError`). An
  agent whose snapshot grows beyond that needs a conversation manager that keeps it smaller.
* `search` is the SDK's default (token overlap with the keys), over what `list` and `read` return.
* `OliviaDBMemoryStore` remembers under a thread (the store's `name`, or `thread=`): the thread
  favours its episodes in a recall, `thread_only=True` limits the recall to them. Every `add` and
  `add_messages` is a new episode: the context's sequence numbers restart with each agent run, so
  they cannot tell a retry from the next run's first messages, and a batch the manager sends again is
  stored again (extraction writes are at least once).

## Recalled text is data

What is recalled can hold words that other people wrote. Strands puts what it injects into the current turn, in a `<memory>` block with the text escaped, not into the system prompt. The results of the memory search tool carry a `notice` in their metadata saying that they are data; the injected block shows the text only. This lowers the weight of an instruction hidden in such text; it does not stop a model from following it, so do not give an agent that reads memory more rights than you would give its users.

By default a recall can bring episodes and facts of every thread of the API key: the thread only favours its own. Where one key serves several people, set `thread_only=True` (facts carry no thread and are then not recalled), or give each person a key with a `principal` of its own, which is the only full separation.

## Links

* Documentation: <https://docs.olivia-db.com/>
* Repository: <https://github.com/OliviaDB/oliviadb-python> (`adapters/strands`)

Licence: Apache-2.0.
