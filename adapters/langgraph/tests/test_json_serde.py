# SPDX-License-Identifier: Apache-2.0
"""JsonSerde writes the type "json" (what LangGraph.js reads) and the saver's documents round-trip
through it. Against a real oliviadb-server (OLIVIADB_SERVER_URL, OLIVIADB_API_KEY)."""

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
        self.assertEqual(JsonSerde().dumps_typed(None)[0], "null")
        self.assertEqual(JsonSerde().dumps_typed(b"\x00")[0], "bytes")
        with self.assertRaises(TypeError):
            JsonSerde().dumps_typed({"s": {1, 2}})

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


if __name__ == "__main__":
    unittest.main()
