# SPDX-License-Identifier: Apache-2.0
"""``clear_session`` is one request however many items the session holds (OliviaDB/oliviadb#538: 0.6.0 sent
one per item). The stand-in answers the state routes from a dict, so the count is what the adapter sends."""

import asyncio
import os
import sys
import unittest

HERE = os.path.dirname(__file__)
sys.path.insert(0, os.path.join(HERE, "..", "src"))
sys.path.insert(0, os.path.join(HERE, "..", "..", "..", "oliviadb-client", "src"))


class ClearRequests(unittest.TestCase):
    def test_a_session_of_a_thousand_items_is_cleared_in_one_request(self):
        from oliviadb import OliviaDbClient
        from oliviadb_openai_agents import OliviaDBSession

        calls: list[tuple[str, dict]] = []
        docs = {("oa", "s1"): {f"{i:08}": {"role": "user", "content": f"m{i}"} for i in range(1000)}}
        docs[("oa", "s1", "nested")] = {"1": {"x": 1}}

        class Stand(OliviaDbClient):
            def _post(self, path, body):
                calls.append((path, dict(body)))
                assert path == "/v1/state/delete", path
                ns = tuple(body["namespace"])
                n = len(docs[ns])
                docs[ns] = {}
                return {"deleted": n}

        s = OliviaDBSession("s1", Stand("http://127.0.0.1:1", api_key="k"), root=("oa",))
        asyncio.run(s.clear_session())
        self.assertEqual(calls, [("/v1/state/delete", {"namespace": ["oa", "s1"], "all": True})])
        self.assertEqual(docs[("oa", "s1")], {})
        self.assertEqual(len(docs[("oa", "s1", "nested")]), 1)


if __name__ == "__main__":
    unittest.main()
