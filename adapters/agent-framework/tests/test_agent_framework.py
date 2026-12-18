# SPDX-License-Identifier: Apache-2.0
"""Against a real oliviadb-server (OLIVIADB_SERVER_URL, OLIVIADB_API_KEY): history kept per session and
reloaded by a new agent object, and long-term memory recalled into a later run."""

import asyncio
import os
import sys
import unittest
import uuid

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "examples"))
URL = os.environ.get("OLIVIADB_SERVER_URL")


def client():
    from oliviadb import OliviaDbClient

    return OliviaDbClient(URL, api_key=os.environ["OLIVIADB_API_KEY"])


@unittest.skipUnless(URL, "OLIVIADB_SERVER_URL not set")
class Providers(unittest.TestCase):
    def test_history_provider_round_trip(self):
        from agent_framework import Message
        from oliviadb_agent_framework import OliviaDBHistoryProvider

        p = OliviaDBHistoryProvider(client(), root=("maf-test", uuid.uuid4().hex))

        async def go():
            await p.save_messages("s1", [Message("user", ["hi"]), Message("assistant", ["hello"])])
            await p.save_messages("s1", [Message("user", ["bye"])])
            return await p.get_messages("s1"), await p.get_messages("s2")

        a, b = asyncio.run(go())
        self.assertEqual([(m.role, m.text) for m in a], [("user", "hi"), ("assistant", "hello"), ("user", "bye")])
        self.assertEqual(b, [])

    def test_agent_history_and_memory(self):
        from helpdesk import agent

        root = ("maf-ex", uuid.uuid4().hex)
        thread = "t-" + uuid.uuid4().hex

        async def go():
            a = agent(client(), root, thread)
            s = a.create_session(session_id="ticket-1")
            r1 = (await a.run("My printer model is LX-200.", session=s)).text
            # A new agent object (a restarted process) resumes the session by id.
            a2 = agent(client(), root, thread)
            r2 = (await a2.run("Which printer do I have?", session=a2.create_session(session_id="ticket-1"))).text
            return r1, r2

        r1, r2 = asyncio.run(go())
        self.assertTrue(r1.startswith("1 messages"), r1)
        self.assertTrue(r2.startswith("3 messages"), r2)  # the earlier exchange came from OliviaDB
        self.assertIn("LX-200", r2)  # and long-term memory recalled it into the instructions

    def test_a_replayed_transcript_is_not_stored_again(self):
        # OliviaDB/oliviadb#387: a chat UI sends the whole conversation each turn; agent-framework's
        # own providers store only the messages after the overlap (filter_new_messages).
        from agent_framework import Message
        from oliviadb_agent_framework import OliviaDBHistoryProvider

        p = OliviaDBHistoryProvider(client(), root=("maf-replay", uuid.uuid4().hex))
        turn1 = [Message("user", ["My printer is LX-200."]), Message("assistant", ["1 messages"])]
        turn2 = [*turn1, Message("user", ["It shows E42."]), Message("assistant", ["3 messages"])]

        async def go():
            await p.save_messages("s", turn1)
            await p.save_messages("s", turn2)  # the replay: only the last two are new
            return [m.text for m in await p.get_messages("s")]

        self.assertEqual(asyncio.run(go()), [m.text for m in turn2])

    def test_history_of_more_than_a_page(self):
        # More messages than a page of the server holds (1000, spec server-limits.md 9).
        from agent_framework import Message
        from oliviadb_agent_framework import OliviaDBHistoryProvider

        p = OliviaDBHistoryProvider(client(), root=("maf-many", uuid.uuid4().hex))

        async def go():
            await p.save_messages("s1", [Message("user", [f"m{i}"]) for i in range(2500)])
            return await p.get_messages("s1")

        got = asyncio.run(go())
        self.assertEqual([m.text for m in got], [f"m{i}" for i in range(2500)])


if __name__ == "__main__":
    unittest.main()
