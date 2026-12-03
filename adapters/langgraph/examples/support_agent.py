# SPDX-License-Identifier: Apache-2.0
"""An example LangGraph agent whose thread state (checkpointer) and long-term memories
(store) live in OliviaDB. No language model is needed: the "agent" remembers what the user
says about themselves and answers from that memory, so the persistence is what is shown.

    OLIVIADB_SERVER_URL=... OLIVIADB_API_KEY=... python examples/support_agent.py
"""

from __future__ import annotations

import operator
import os
from typing import Annotated, TypedDict

from langgraph.config import get_store
from langgraph.graph import END, START, StateGraph
from oliviadb import OliviaDbClient
from oliviadb_langgraph import OliviaDBSaver, OliviaDBStore


class State(TypedDict):
    user: str
    said: Annotated[list[str], operator.add]
    reply: str


def listen(state: State) -> dict:
    store = get_store()
    text = state["said"][-1]
    if text.lower().startswith("i live in "):
        store.put(("users", state["user"]), "city", {"text": text, "city": text[10:].strip(". ")})
    return {}


def answer(state: State) -> dict:
    store = get_store()
    text = state["said"][-1]
    if "where do i live" in text.lower():
        hits = store.search(("users", state["user"]), query="city where the user lives", limit=1)
        return {"reply": f"You live in {hits[0].value['city']}." if hits else "I don't know yet."}
    return {"reply": f"Noted ({len(state['said'])} messages in this thread)."}


def build(client: OliviaDbClient, root: tuple[str, ...] = ("langgraph", "example")):
    g = StateGraph(State)
    g.add_node("listen", listen)
    g.add_node("answer", answer)
    g.add_edge(START, "listen")
    g.add_edge("listen", "answer")
    g.add_edge("answer", END)
    return g.compile(checkpointer=OliviaDBSaver(client, root=root), store=OliviaDBStore(client, root=[*root, "store"]))


if __name__ == "__main__":
    oliviadb = OliviaDbClient(os.environ["OLIVIADB_SERVER_URL"], api_key=os.environ["OLIVIADB_API_KEY"])
    app = build(oliviadb)
    cfg = {"configurable": {"thread_id": "demo"}}
    for line in ["I live in Lisbon.", "Where do I live?"]:
        print(app.invoke({"user": "u1", "said": [line]}, cfg)["reply"])
