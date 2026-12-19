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
    def test_two_pops_at_once_return_two_items(self):
        # OliviaDB/oliviadb#386: both callers got the newest item. SQLiteSession claims and
        # deletes the tail in one statement, so two pops return two different items.
        async def go():
            for _ in range(10):
                sid = uuid.uuid4().hex
                await session(sid).add_items([{"role": "user", "content": "m1"}, {"role": "user", "content": "m2"}])
                a, b = await asyncio.gather(session(sid).pop_item(), session(sid).pop_item())
                self.assertEqual(sorted([a["content"], b["content"]]), ["m1", "m2"])
                self.assertEqual(await session(sid).get_items(), [])

        asyncio.run(go())

    def test_a_refused_item_leaves_none_of_the_batch(self):
        # Refs OliviaDB/oliviadb#397: SQLiteSession writes a batch in one transaction; a batch
        # with one refused item (413) leaves nothing behind.
        from oliviadb import OliviaDbError

        s = session()

        async def go():
            with self.assertRaises(OliviaDbError):
                await s.add_items([{"role": "user", "content": "m1"}, {"role": "user", "content": "x" * 2_000_000}])
            self.assertEqual(await s.get_items(), [])
            await s.add_items([{"role": "user", "content": "m1"}])
            self.assertEqual(len(await s.get_items()), 1)

        asyncio.run(go())

    def test_concurrent_batches_do_not_interleave(self):
        s = session()

        async def go():
            a = [{"role": "user", "content": f"A{i}"} for i in range(15)]
            b = [{"role": "user", "content": f"B{i}"} for i in range(15)]
            await asyncio.gather(s.add_items(a), s.add_items(b))
            got = "".join(i["content"][0] for i in await s.get_items())
            self.assertIn(got, ["A" * 15 + "B" * 15, "B" * 15 + "A" * 15])

        asyncio.run(go())

    def test_clear_does_not_reach_a_session_under_a_nested_root(self):
        base = ("oa-test", uuid.uuid4().hex)
        inner = session("s", root=(*base, "x"))
        outer = session("x", root=base)

        async def go():
            await inner.add_items([{"role": "user", "content": "inner"}])
            await outer.add_items([{"role": "user", "content": "outer"}])
            await outer.clear_session()
            self.assertEqual(await outer.get_items(), [])
            self.assertEqual(len(await inner.get_items()), 1)

        asyncio.run(go())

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

    def test_empty_and_tilde_ids_and_the_protocol(self):
        # Refs OliviaDB/oliviadb#397: SQLiteSession accepts "" as a session id; the server refuses
        # an empty namespace component. "" and "~" are distinct sessions.
        from agents.memory import Session, SessionABC

        async def go():
            root = ("oa-empty", uuid.uuid4().hex)
            e, t = session("", root=root), session("~", root=root)
            await e.add_items([{"role": "user", "content": "empty"}])
            await t.add_items([{"role": "user", "content": "tilde"}])
            self.assertEqual([i["content"] for i in await e.get_items()], ["empty"])
            self.assertEqual([i["content"] for i in await t.get_items()], ["tilde"])
            self.assertIsInstance(e, Session)
            self.assertNotIsInstance(e, SessionABC)

        asyncio.run(go())

    def test_items_written_by_0_5_5_under_an_id_that_begins_with_a_tilde_are_read(self):
        # Refs OliviaDB/oliviadb#537: 0.5.5 stored the id "~legacy" as the component "~legacy"; 0.6.0
        # names it "~~legacy". The items are moved to the new name when the session is first used.
        from oliviadb import OliviaDbClient

        c = OliviaDbClient(URL, api_key=os.environ["OLIVIADB_API_KEY"])

        async def go():
            root = ("oa-up", uuid.uuid4().hex)
            for n in ("a", "b"):  # what 0.5.5 wrote
                c.state_append([*root, "~legacy"], {"role": "user", "content": n})
            s = session("~legacy", root=root)
            self.assertEqual([i["content"] for i in await s.get_items()], ["a", "b"])
            await s.add_items([{"role": "user", "content": "c"}])
            self.assertEqual([i["content"] for i in await session("~legacy", root=root).get_items()], ["a", "b", "c"])
            self.assertEqual(sorted(n[-1] for n in c.iter_state_namespaces(prefix=list(root))), ["~~legacy"])

        asyncio.run(go())


if __name__ == "__main__":
    unittest.main()
