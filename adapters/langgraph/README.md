<!-- SPDX-License-Identifier: Apache-2.0 -->
# oliviadb-langgraph

[LangGraph](https://www.langchain.com/langgraph) persistence in [OliviaDB](https://olivia-db.com/):
a checkpointer (`OliviaDBSaver`: thread state, channel blobs, pending writes) and a store
(`OliviaDBStore`: long-term memories with TTL, filters and ranked search). Tested with
langgraph 1.2.24 and langgraph-checkpoint 4.3.2 (all five base capabilities of
langgraph-checkpoint-conformance).

## Install

```sh
pip install oliviadb-langgraph
```

Python 3.10 or later.

## Example

A server from the core image (`docker run -d -p 8443:8443 -v oliviadb-data:/data
ghcr.io/oliviadb/oliviadb`), its API key in `OLIVIADB_API_KEY` and its certificate in
`oliviadb-ca.pem` (`docker cp <container>:/data/tls/server.pem oliviadb-ca.pem`):

```python
import os
from typing import TypedDict

from langgraph.graph import END, START, StateGraph
from oliviadb import OliviaDbClient
from oliviadb_langgraph import OliviaDBSaver, OliviaDBStore


class State(TypedDict):
    text: str
    reply: str


client = OliviaDbClient("https://localhost:8443", api_key=os.environ["OLIVIADB_API_KEY"], ca_file="oliviadb-ca.pem")
graph = StateGraph(State)
graph.add_node("echo", lambda state: {"reply": state["text"]})
graph.add_edge(START, "echo")
graph.add_edge("echo", END)
app = graph.compile(
    checkpointer=OliviaDBSaver(client, root=("langgraph", "support")),
    store=OliviaDBStore(client, root=("langgraph", "support", "store")),
)
print(app.invoke({"text": "hello"}, {"configurable": {"thread_id": "demo"}})["reply"])
```

## Concurrent runs of one thread

LangGraph does not serialize the runs of a thread: two runs that start from the same checkpoint
both save a child of it, and one run's inputs are lost from the history. `OliviaDBSaver(client,
single_writer=True)` lets a checkpoint take one child: a second run raises `ConcurrentRunError`
before it writes. It also refuses forking a thread from an older checkpoint (time travel), so it
is off by default.

## Links

* Documentation: <https://docs.olivia-db.com/>
* Repository: <https://github.com/OliviaDB/oliviadb-python> (`adapters/langgraph`)

Licence: Apache-2.0.
