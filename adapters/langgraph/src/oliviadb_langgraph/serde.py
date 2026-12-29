# SPDX-License-Identifier: Apache-2.0
"""A serde that writes JSON, for data that LangGraph.js reads.

The default serde of LangGraph for Python writes MessagePack (type ``msgpack``), which
``@olivia-db/langgraph`` does not read. ``JsonSerde`` writes the type ``json`` that both
languages read (the Python serde reads it with its reviver, the JavaScript one with its own), and
so lets a thread be written by one language and read by the other. It writes what JSON holds
(dicts with string keys, lists, strings, numbers, booleans, None; ``bytes`` stay the type ``bytes``)
and two objects of LangGraph's own, so that a graph that calls ``interrupt()`` or has a failing node can
be checkpointed:

* an ``Interrupt`` is written as LangChain's constructor envelope (``{"lc": 2, "type": "constructor",
  "id": ["langgraph", "types", "Interrupt"], "kwargs": {"value", "id"}}``), which Python reads back as an
  ``Interrupt`` and LangGraph.js as plain data;
* the exception of a failed node (the pending write ``__error__``) is written as
  ``{"error": class name, "message"}`` and read back as a dict.

``None`` is written as the type ``json`` (the text ``null``), because LangGraph.js does not read the
type ``null``. Anything else is a ``TypeError`` at the write, never a silent conversion. Objects such as
messages are LangGraph's own to serialize: for those use the default serde on both sides, which is then
single-language data.
"""

from __future__ import annotations

import json
from typing import Any

from langgraph.checkpoint.serde.jsonplus import JsonPlusSerializer
from langgraph.types import Interrupt


def _default(o: Any) -> Any:
    """What LangGraph itself puts into a thread besides plain data, as plain data (OliviaDB/oliviadb#546)."""
    if isinstance(o, Interrupt):
        # LangChain's constructor envelope: the Python serde revives it to an Interrupt (the resume reads
        # ``.id`` of the pending interrupts); LangGraph.js reads it as plain data.
        return {
            "lc": 2,
            "type": "constructor",
            "id": ["langgraph", "types", "Interrupt"],
            "kwargs": {"value": o.value, "id": o.id},
        }
    if isinstance(o, BaseException):
        # The pending write ``__error__`` of a node that failed: the class name and the message; the exception
        # itself is not rebuilt when the thread is read (the node runs again when the thread is continued).
        return {"error": type(o).__name__, "message": str(o)}
    raise TypeError(f"Object of type {type(o).__name__} is not JSON serializable")


class JsonSerde(JsonPlusSerializer):
    """Cross-language LangGraph serializer writing UTF-8 JSON (type ``"json"``) and raw ``bytes``
    so checkpoints are interoperable with ``@olivia-db/langgraph``."""

    def dumps_typed(self, obj: Any) -> tuple[str, bytes]:
        """Serialize ``obj`` as ``("bytes", ...)`` or ``("json", utf8_bytes)``. Raises ``TypeError``
        for unsupported non-JSON objects."""
        if isinstance(obj, bytes | bytearray):
            return super().dumps_typed(obj)
        # None is the type "json" (the text ``null``), not "null": LangGraph.js reads only "json" and "bytes".
        return "json", json.dumps(obj, allow_nan=False, separators=(",", ":"), default=_default).encode()


def revive_interrupts(value: Any) -> Any:
    """The value of the pending write ``__interrupt__`` as ``Interrupt`` objects. LangGraph.js writes an
    interrupt as plain data (``{"id", "value"}``) and Python's resume reads ``.id`` of each pending one, so a
    thread that JavaScript interrupted is resumed in Python only when the dicts are turned back
    (OliviaDB/oliviadb#546). Anything that is not a list of such dicts is returned as it is."""
    if not isinstance(value, list):
        return value
    return [
        Interrupt(v["value"], id=v["id"])
        if isinstance(v, dict) and "value" in v and isinstance(v.get("id"), str)
        else v
        for v in value
    ]
