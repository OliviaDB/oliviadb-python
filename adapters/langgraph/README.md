<!-- SPDX-License-Identifier: Apache-2.0 -->
# oliviadb-langgraph

[LangGraph](https://www.langchain.com/langgraph) persistence in [OliviaDB](https://olivia-db.com/):
a checkpointer (`OliviaDBSaver`: thread state, channel blobs, pending writes) and a store
(`OliviaDBStore`: long-term memories with TTL, filters and ranked search). Tested with
langgraph 1.3.4 and langgraph-checkpoint 4.4.1 (all ten capabilities of
langgraph-checkpoint-conformance 0.0.3, including delete_for_runs, copy_thread, prune, transcripts and
delta-channel history). The asynchronous methods run on an httpx client, no thread per call.

## Behaviour worth knowing

* `saver.list(None, limit=n)` (no thread) returns the n newest checkpoints over all threads, ordered by
  checkpoint id (newest first) as `PostgresSaver` does; with a `thread_id` it lists that thread.
* A TTL is in minutes and positive. `OliviaDBStore(client, ttl={"default_ttl": 60})` (or
  `store.ttl_config = {...}`) is the TTL of a `put` that gives none; `put(..., ttl=None)` keeps the
  item for ever. Only `default_ttl` is read from the configuration for the TTL of a put.

## Install

```sh
pip install oliviadb-langgraph
```

Python 3.11 or later (LangGraph 1.3 needs it).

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

## Sharing threads with LangGraph.js

`@olivia-db/langgraph` reads and writes the same documents. The default serde of LangGraph for Python writes
MessagePack, which LangGraph.js does not read; give the checkpointer `serde=JsonSerde()` (writes the type `json`,
plain data only) for threads that both languages use:

```python
from oliviadb_langgraph import JsonSerde, OliviaDBSaver

saver = OliviaDBSaver(client, serde=JsonSerde())
```

A thread can be continued by the other language: channel versions are strings in both, and a thread whose versions
are integers (written by `@olivia-db/langgraph` 0.6.0) goes on with integers. `JsonSerde` writes `None` as the type
`json` (LangGraph.js does not read the type `null`), an `Interrupt` as LangChain's constructor envelope (Python reads it
back as an `Interrupt`, so a graph that calls `interrupt()` is resumed with `Command(resume=...)`; LangGraph.js sees
plain data) and the exception of a failed node (the pending write `__error__`) as `{"error", "message"}` (read back as
a dict). Other LangGraph objects (messages, dataclasses) are a `TypeError` at the write.
