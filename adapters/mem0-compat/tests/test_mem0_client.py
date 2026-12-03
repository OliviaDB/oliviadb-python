# SPDX-License-Identifier: Apache-2.0
"""Mem0's own Python client (mem0ai 2.2.1) against OliviaDB's Mem0-compatible API
(OLIVIADB_SERVER_URL, OLIVIADB_API_KEY): the calls an application makes, unchanged; expected
shapes from Mem0's API reference (docs.mem0.ai/api-reference)."""

import asyncio
import os
import unittest
import uuid

os.environ.setdefault("MEM0_TELEMETRY", "False")  # before mem0 is imported

from mem0.exceptions import MemoryNotFoundError, ValidationError

URL = os.environ.get("OLIVIADB_SERVER_URL")


def client():
    from mem0 import MemoryClient

    return MemoryClient(api_key=os.environ["OLIVIADB_API_KEY"], host=URL)


@unittest.skipUnless(URL, "OLIVIADB_SERVER_URL not set")
class Mem0Client(unittest.TestCase):
    def setUp(self):
        self.c = client()
        self.user = "u-" + uuid.uuid4().hex

    def test_add_search_get_update_history_delete(self):
        r = self.c.add(
            [
                {"role": "user", "content": "I am allergic to peanuts."},
                {"role": "system", "content": "be careful"},
                {"role": "assistant", "content": "Noted, I will avoid peanuts."},
            ],
            user_id=self.user,
            metadata={"source": "chat"},
        )
        self.assertEqual(r["status"], "SUCCEEDED")
        self.assertEqual([x["event"] for x in r["results"]], ["ADD", "ADD"])  # system messages are not memories
        s = self.c.search("peanut allergy", filters={"user_id": self.user}, threshold=0.0)
        self.assertGreaterEqual(len(s["results"]), 1)
        top = s["results"][0]
        self.assertEqual(top["memory"], "I am allergic to peanuts.")
        for k in ("id", "memory", "user_id", "metadata", "categories", "created_at", "updated_at", "score", "run_id"):
            self.assertIn(k, top)
        self.assertTrue(0.0 <= top["score"] <= 1.0)
        self.assertEqual(top["metadata"], {"source": "chat"})
        mid = top["id"]
        g = self.c.get(mid)
        self.assertEqual((g["memory"], g["user_id"]), ("I am allergic to peanuts.", self.user))
        self.assertIn("session_id", g)
        u = self.c.update(mid, text="Allergic to peanuts and cashews.", metadata={"source": "doctor"})
        self.assertEqual(u["memory"], "Allergic to peanuts and cashews.")
        h = self.c.history(mid)
        self.assertEqual([x["event"] for x in h], ["ADD", "UPDATE"])
        self.assertEqual(
            (h[1]["old_memory"], h[1]["new_memory"]), ("I am allergic to peanuts.", "Allergic to peanuts and cashews.")
        )
        self.c.delete(mid)
        # Mem0's client raises MemoryNotFoundError for a 404 (mem0.exceptions).
        with self.assertRaises(MemoryNotFoundError):
            self.c.get(mid)

    def test_filters_pagination_entities_and_bulk(self):
        other = "o-" + uuid.uuid4().hex
        for i in range(5):
            self.c.add(
                f"note {i} about trains",
                user_id=self.user,
                agent_id="travel-agent" if i % 2 else "sports-agent",
                run_id=f"r{i % 2}",
            )
        self.c.add("a note about trains from someone else", user_id=other)
        page1 = self.c.get_all(filters={"user_id": self.user}, page=1, page_size=2)
        self.assertEqual((page1["count"], len(page1["results"]), page1["previous"]), (5, 2, None))
        self.assertIsNotNone(page1["next"])
        self.assertEqual(page1["results"][0]["memory"], "note 4 about trains")  # newest first
        ors = self.c.search(
            "trains", filters={"AND": [{"user_id": self.user}, {"agent_id": {"in": ["travel-agent"]}}]}, threshold=0.0
        )
        self.assertEqual(sorted(x["memory"] for x in ors["results"]), ["note 1 about trains", "note 3 about trains"])
        wild = self.c.get_all(filters={"AND": [{"user_id": self.user}, {"run_id": "*"}]})
        self.assertEqual(wild["count"], 5)
        self.assertEqual(
            self.c.get_all(filters={"AND": [{"user_id": self.user}, {"NOT": {"run_id": "r0"}}]})["count"], 2
        )
        self.assertTrue(
            all(
                x["user_id"] == self.user
                for x in self.c.search("trains", filters={"user_id": self.user}, threshold=0.0)["results"]
            )
        )
        names = {(e["type"], e["name"]) for e in self.c.users()["results"]}
        self.assertIn(("user", self.user), names)
        self.assertIn(("agent", "travel-agent"), names)
        ids = [x["id"] for x in self.c.get_all(filters={"user_id": self.user})["results"]]
        self.c.batch_update([{"memory_id": ids[0], "text": "updated by batch"}])
        self.assertEqual(self.c.get(ids[0])["memory"], "updated by batch")
        self.c.batch_delete([{"memory_id": ids[1]}])
        self.assertEqual(self.c.get_all(filters={"user_id": self.user})["count"], 4)
        self.assertEqual(self.c.feedback(ids[0], feedback="POSITIVE")["feedback"], "POSITIVE")
        self.c.delete_users(user_id=other)
        self.assertEqual(self.c.get_all(filters={"user_id": other})["count"], 0)
        self.c.delete_all(user_id=self.user)
        self.assertEqual(self.c.get_all(filters={"user_id": self.user})["count"], 0)

    def test_errors_and_expiry(self):
        with self.assertRaises(ValidationError):  # a 400
            self.c.search("x", filters={"metadata": {"a": 1}})  # no entity id
        with self.assertRaises(ValueError):
            from mem0 import MemoryClient

            MemoryClient(api_key="wrong-key", host=URL)
        self.c.add("an old promotion", user_id=self.user, expiration_date="2000-01-01")
        self.c.add("a current promotion", user_id=self.user)
        self.assertEqual(
            [x["memory"] for x in self.c.get_all(filters={"user_id": self.user})["results"]], ["a current promotion"]
        )
        self.assertEqual(self.c.get_all(filters={"user_id": self.user}, show_expired=True)["count"], 2)

    def test_async_client(self):
        from mem0 import AsyncMemoryClient

        async def go():
            c = AsyncMemoryClient(api_key=os.environ["OLIVIADB_API_KEY"], host=URL)
            await c.add("I live in Lisbon.", user_id=self.user)
            return await c.search("where do I live", filters={"user_id": self.user}, threshold=0.0)

        self.assertEqual(asyncio.run(go())["results"][0]["memory"], "I live in Lisbon.")


if __name__ == "__main__":
    unittest.main()
