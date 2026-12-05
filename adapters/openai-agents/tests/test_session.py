# SPDX-License-Identifier: Apache-2.0
"""Against a real oliviadb-server (OLIVIADB_SERVER_URL, OLIVIADB_API_KEY): the Session protocol's
documented behaviour and an agent run continuing a conversation across session objects."""

import asyncio
import os
import sys
import unittest
import uuid

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "examples"))
URL = os.environ.get("OLIVIADB_SERVER_URL")


def session(sid=None, **kw):
    from oliviadb import OliviaDbClient
    from oliviadb_openai_agents import OliviaDBSession

    return OliviaDBSession(sid or uuid.uuid4().hex, OliviaDbClient(URL, api_key=os.environ["OLIVIADB_API_KEY"]), **kw)


@unittest.skipUnless(URL, "OLIVIADB_SERVER_URL not set")
class SessionProtocol(unittest.TestCase):
    def test_items_limit_pop_clear(self):
        async def go():
            from agents.memory import Session

            s = session()
            self.assertIsInstance(s, Session)
            self.assertEqual(await s.get_items(), [])
            self.assertIsNone(await s.pop_item())
            items = [{"role": "user", "content": f"m{i}"} for i in range(5)]
            await s.add_items(items[:2])
            await s.add_items(items[2:])
            self.assertEqual(await s.get_items(), items)
            self.assertEqual(await s.get_items(limit=2), items[3:])  # latest N, chronological
            self.assertEqual(await s.get_items(limit=0), [])
            self.assertEqual(await s.pop_item(), items[4])
            self.assertEqual(await s.get_items(), items[:4])
            # Another object on the same session id sees the same history.
            self.assertEqual(await session(s.session_id).get_items(), items[:4])
            await s.clear_session()
            self.assertEqual(await s.get_items(), [])

        asyncio.run(go())

    def test_settings_limit(self):
        async def go():
            from agents.memory.session_settings import SessionSettings

            s = session(session_settings=SessionSettings(limit=1))
            await s.add_items([{"role": "user", "content": "a"}, {"role": "user", "content": "b"}])
            self.assertEqual(await s.get_items(), [{"role": "user", "content": "b"}])
            self.assertEqual(len(await s.get_items(limit=2)), 2)

        asyncio.run(go())

    def test_more_than_a_page_of_items(self):
        # More items than a page of the server holds (1000, spec server-limits.md 9).
        async def go():
            s = session()
            items = [{"role": "user", "content": f"m{i}"} for i in range(2500)]
            await s.add_items(items)
            self.assertEqual(await s.get_items(), items)
            self.assertEqual(await s.get_items(limit=1200), items[-1200:])

        asyncio.run(go())


@unittest.skipUnless(URL, "OLIVIADB_SERVER_URL not set")
class ExampleAgent(unittest.TestCase):
    def test_conversation_continues(self):
        from agents import Runner
        from echo_agent import agent

        sid = uuid.uuid4().hex

        async def go():
            r1 = await Runner.run(agent(), "hello", session=session(sid))
            r2 = await Runner.run(agent(), "again", session=session(sid))
            return r1.final_output, r2.final_output, len(await session(sid).get_items())

        a, b, n = asyncio.run(go())
        self.assertEqual((a, b), ("I have seen 1 user messages.", "I have seen 2 user messages."))
        self.assertEqual(n, 4)  # two user messages and two replies


if __name__ == "__main__":
    unittest.main()
