# SPDX-License-Identifier: Apache-2.0
"""JsonSerde writes the type "json" (what LangGraph.js reads) and the saver's documents round-trip
through it. Against a real oliviadb-server (OLIVIADB_SERVER_URL, OLIVIADB_API_KEY)."""

import json
import os
import sys
import unittest
import uuid

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
URL = os.environ.get("OLIVIADB_SERVER_URL")


class JsonSerdeTest(unittest.TestCase):
    def test_json_where_the_default_writes_msgpack(self):
        from langgraph.checkpoint.serde.jsonplus import JsonPlusSerializer
        from oliviadb_langgraph import JsonSerde

        v = {"a": [1, 2.5, "x", True, None], "b": {"c": "d"}}
        self.assertEqual(JsonPlusSerializer().dumps_typed(v)[0], "msgpack")
        t, b = JsonSerde().dumps_typed(v)
        self.assertEqual((t, b), ("json", b'{"a":[1,2.5,"x",true,null],"b":{"c":"d"}}'))
        self.assertEqual(JsonSerde().loads_typed((t, b)), v)
        # #546: None is "json": LangGraph.js reads only "json" and "bytes".
        self.assertEqual(JsonSerde().dumps_typed(None), ("json", b"null"))
        self.assertIsNone(JsonSerde().loads_typed(("json", b"null")))
        self.assertIsNone(JsonSerde().loads_typed(("null", b"")))  # a thread written by the default serde
        self.assertEqual(JsonSerde().dumps_typed(b"\x00")[0], "bytes")
        with self.assertRaises(TypeError):
            JsonSerde().dumps_typed({"s": {1, 2}})

    def test_langgraphs_own_objects_are_plain_data(self):
        # #546: interrupt() and a failing node put an Interrupt and an exception into the thread.
        from langgraph.types import Interrupt
        from oliviadb_langgraph import JsonSerde

        s = JsonSerde()
        t, b = s.dumps_typed([Interrupt("approve?", id="i1")])
        back = s.loads_typed((t, b))
        self.assertEqual(t, "json")
        self.assertEqual([(i.value, i.id) for i in back], [("approve?", "i1")])
        self.assertEqual(json.loads(b)[0]["kwargs"], {"value": "approve?", "id": "i1"})  # plain data for LangGraph.js
        t, b = s.dumps_typed(ValueError("tail"))
        self.assertEqual(s.loads_typed((t, b)), {"error": "ValueError", "message": "tail"})
        with self.assertRaises(TypeError):
            s.dumps_typed(object())

    def test_an_interrupt_that_javascript_wrote_is_an_interrupt_again(self):
        # #546: LangGraph.js writes the pending write __interrupt__ as plain data; Python's resume reads `.id`.
        from langgraph.types import Interrupt
        from oliviadb_langgraph.serde import revive_interrupts

        back = revive_interrupts([{"id": "i1", "value": "approve?"}])
        self.assertEqual([(type(i), i.value, i.id) for i in back], [(Interrupt, "approve?", "i1")])
        self.assertEqual(revive_interrupts(["x", {"a": 1}]), ["x", {"a": 1}])  # anything else stays as it is
        self.assertEqual(revive_interrupts("x"), "x")

    def test_integer_channel_versions_go_on_as_integers(self):
        # #546: a thread LangGraph.js 0.6.0 wrote has integer versions; a string next to them does not compare.
        from oliviadb import OliviaDbClient
        from oliviadb_langgraph import OliviaDBSaver

        s = OliviaDBSaver(OliviaDbClient("http://127.0.0.1:1", api_key="k"))
        self.assertEqual(s.get_next_version(3, None), 4)
        nxt = s.get_next_version(None, None)
        self.assertIsInstance(nxt, str)
        self.assertTrue(s.get_next_version(nxt, None) > nxt)  # type: ignore[operator]
        self.assertTrue(
            str(s.get_next_version("00000000000000000000000000000009.0.5", None)).startswith("0" * 30 + "10.")
        )

    @unittest.skipUnless(URL, "OLIVIADB_SERVER_URL not set")
    def test_a_saver_with_it_stores_json_documents(self):
        import base64

        from oliviadb import OliviaDbClient
        from oliviadb_langgraph import JsonSerde, OliviaDBSaver

        c = OliviaDbClient(URL, api_key=os.environ["OLIVIADB_API_KEY"])
        root = ("lgjson", uuid.uuid4().hex)
        s = OliviaDBSaver(c, root=root, serde=JsonSerde())
        cfg = {"configurable": {"thread_id": "t", "checkpoint_ns": ""}}
        ck = {
            "v": 1,
            "id": "00000000-0000-0000-0000-000000000001",
            "ts": "t0",
            "channel_values": {"k": [1, 2]},
            "channel_versions": {"k": "1"},
            "versions_seen": {},
        }
        s.put(cfg, ck, {"source": "input", "step": -1, "parents": {}}, {"k": "1"})
        doc = c.state_get([*root, "ckpt", "t", "-"], ck["id"])["value"]
        self.assertEqual(doc["c"]["t"], "json")
        blob = c.state_get([*root, "blobs", "t", "-"], '["k", "1"]')["value"]
        self.assertEqual((blob["t"], base64.b64decode(blob["d"])), ("json", b"[1,2]"))
        self.assertEqual(s.get_tuple(cfg).checkpoint["channel_values"], {"k": [1, 2]})

    @unittest.skipUnless(URL, "OLIVIADB_SERVER_URL not set")
    def test_a_graph_that_interrupts_or_fails_is_checkpointed_and_resumed(self):
        # #546 (c): both failed with a TypeError at the write.
        import operator
        from typing import Annotated, TypedDict

        from langgraph.graph import END, START, StateGraph
        from langgraph.types import Command, interrupt
        from oliviadb import OliviaDbClient
        from oliviadb_langgraph import JsonSerde, OliviaDBSaver

        class S(TypedDict, total=False):
            said: Annotated[list[str], operator.add]

        c = OliviaDbClient(URL, api_key=os.environ["OLIVIADB_API_KEY"])
        cfg = {"configurable": {"thread_id": "t"}}
        g = StateGraph(S)
        g.add_node("ask", lambda s: {"said": [interrupt("approve?")]})
        g.add_edge(START, "ask")
        g.add_edge("ask", END)
        root = ("lgjson-int", uuid.uuid4().hex)
        first = g.compile(checkpointer=OliviaDBSaver(c, root=root, serde=JsonSerde()))
        self.assertEqual(first.invoke({"said": ["q"]}, cfg)["__interrupt__"][0].value, "approve?")
        again = g.compile(checkpointer=OliviaDBSaver(c, root=root, serde=JsonSerde()))
        self.assertEqual(again.invoke(Command(resume="yes"), cfg), {"said": ["q", "yes"]})

        def boom(s):
            raise ValueError("tail")

        h = StateGraph(S)
        h.add_node("a", boom)
        h.add_edge(START, "a")
        h.add_edge("a", END)
        failing = h.compile(checkpointer=OliviaDBSaver(c, root=("lgjson-err", uuid.uuid4().hex), serde=JsonSerde()))
        with self.assertRaises(ValueError):
            failing.invoke({"said": ["q"]}, cfg)
        self.assertEqual(failing.get_state(cfg).next, ("a",))


if __name__ == "__main__":
    unittest.main()
