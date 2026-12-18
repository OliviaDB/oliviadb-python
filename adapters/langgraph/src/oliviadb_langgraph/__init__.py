# SPDX-License-Identifier: Apache-2.0
"""LangGraph persistence on OliviaDB: a checkpointer (`OliviaDBSaver`, langgraph-checkpoint's
`BaseCheckpointSaver`) and a long-term memory store (`OliviaDBStore`, langgraph's `BaseStore`),
both over OliviaDB's agent state (`/v1/state`), so graph state and memories live in OliviaDB with
its access control, sealing and audit.

    from oliviadb import OliviaDbClient
    from oliviadb_langgraph import OliviaDBSaver, OliviaDBStore
    oliviadb = OliviaDbClient("https://oliviadb.example:8443", token=...)
    graph = builder.compile(checkpointer=OliviaDBSaver(oliviadb), store=OliviaDBStore(oliviadb))

Interfaces as published in langgraph-checkpoint 4.3.2 and langgraph 1.2.24 (checked by
the langgraph-checkpoint-conformance 0.0.2 suite and this package's tests).
"""

from .saver import ConcurrentRunError, OliviaDBSaver
from .serde import JsonSerde
from .store import OliviaDBStore

__all__ = ["ConcurrentRunError", "JsonSerde", "OliviaDBSaver", "OliviaDBStore"]
