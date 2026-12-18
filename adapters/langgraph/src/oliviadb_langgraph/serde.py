# SPDX-License-Identifier: Apache-2.0
"""A serde that writes JSON, for data that LangGraph.js reads.

The default serde of LangGraph for Python writes MessagePack (type ``msgpack``), which
``@olivia-db/langgraph`` does not read. ``JsonSerde`` writes the type ``json`` that both
languages read (the Python serde reads it with its reviver, the JavaScript one with its own), and
so lets a thread be written by one language and read by the other. It writes what JSON holds
(dicts with string keys, lists, strings, numbers, booleans, None; ``bytes`` stay the type ``bytes``);
anything else is a ``TypeError`` at the write, never a silent conversion. Objects such as
messages are LangGraph's own to serialize: for those use the default serde on both sides, which is then
single-language data.
"""

from __future__ import annotations

import json
from typing import Any

from langgraph.checkpoint.serde.jsonplus import JsonPlusSerializer


class JsonSerde(JsonPlusSerializer):
    def dumps_typed(self, obj: Any) -> tuple[str, bytes]:
        if obj is None or isinstance(obj, bytes | bytearray):
            return super().dumps_typed(obj)
        return "json", json.dumps(obj, allow_nan=False, separators=(",", ":")).encode()
