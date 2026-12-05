# SPDX-License-Identifier: Apache-2.0
"""Against a real oliviadb-server (OLIVIADB_SERVER_URL, OLIVIADB_API_KEY): the session service with the
behaviour of ADK's InMemorySessionService (scoped state, temp state, event filters,
listing, errors), the memory service, and the example agent across runners."""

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


def run(c):
    return asyncio.run(c)


@unittest.skipUnless(URL, "OLIVIADB_SERVER_URL not set")
class Sessions(unittest.TestCase):
    def setUp(self):
        from oliviadb_google_adk import OliviaDBSessionService

        self.root = ("adk-test", uuid.uuid4().hex)
        self.svc = OliviaDBSessionService(client(), root=self.root)

    def test_create_get_list_delete(self):
        from google.adk.errors.already_exists_error import AlreadyExistsError

        async def go():
            s = await self.svc.create_session(
                app_name="app",
                user_id="u1",
                state={"k": 1, "user:lang": "de", "app:v": 2, "temp:x": 9},
                session_id="s1",
            )
            self.assertEqual(s.state, {"k": 1, "user:lang": "de", "app:v": 2})
            with self.assertRaises(AlreadyExistsError):
                await self.svc.create_session(app_name="app", user_id="u1", session_id="s1")
            await self.svc.create_session(app_name="app", user_id="u2", session_id="s2")
            got = await self.svc.get_session(app_name="app", user_id="u1", session_id="s1")
            self.assertEqual((got.id, got.state["k"], got.state["app:v"]), ("s1", 1, 2))
            self.assertIsNone(await self.svc.get_session(app_name="app", user_id="u1", session_id="nope"))
            self.assertEqual([x.id for x in (await self.svc.list_sessions(app_name="app")).sessions], ["s1", "s2"])
            self.assertEqual(
                [x.id for x in (await self.svc.list_sessions(app_name="app", user_id="u2")).sessions], ["s2"]
            )
            # App state is seen in every user's sessions.
            self.assertEqual(
                (await self.svc.get_session(app_name="app", user_id="u2", session_id="s2")).state["app:v"], 2
            )
            self.assertEqual(await self.svc.get_user_state(app_name="app", user_id="u1"), {"lang": "de"})
            await self.svc.delete_session(app_name="app", user_id="u1", session_id="s1")
            self.assertIsNone(await self.svc.get_session(app_name="app", user_id="u1", session_id="s1"))

        run(go())

    def test_events_and_state_deltas(self):
        from google.adk.errors.session_not_found_error import SessionNotFoundError
        from google.adk.events.event import Event
        from google.adk.events.event_actions import EventActions
        from google.adk.sessions.base_session_service import GetSessionConfig
        from google.adk.sessions.session import Session

        async def go():
            s = await self.svc.create_session(app_name="app", user_id="u1")
            for i in range(3):
                await self.svc.append_event(
                    s,
                    Event(
                        author="agent",
                        invocation_id=f"i{i}",
                        timestamp=1000.0 + i,
                        actions=EventActions(state_delta={"n": i, "user:last": i, "temp:t": i}),
                    ),
                )
            self.assertEqual(s.state["n"], 2)
            self.assertEqual(s.state["temp:t"], 2)  # visible in the invocation
            got = await self.svc.get_session(app_name="app", user_id="u1", session_id=s.id)
            self.assertEqual(len(got.events), 3)
            self.assertEqual((got.state["n"], got.state["user:last"]), (2, 2))
            self.assertNotIn("temp:t", got.state)  # temp state is not kept
            recent = await self.svc.get_session(
                app_name="app", user_id="u1", session_id=s.id, config=GetSessionConfig(num_recent_events=2)
            )
            self.assertEqual([e.invocation_id for e in recent.events], ["i1", "i2"])
            after = await self.svc.get_session(
                app_name="app", user_id="u1", session_id=s.id, config=GetSessionConfig(after_timestamp=1001.5)
            )
            self.assertEqual([e.invocation_id for e in after.events], ["i2"])
            # Partial events are not stored.
            await self.svc.append_event(s, Event(author="agent", partial=True))
            self.assertEqual(len((await self.svc.get_session(app_name="app", user_id="u1", session_id=s.id)).events), 3)
            with self.assertRaises(SessionNotFoundError):
                await self.svc.append_event(Session(app_name="app", user_id="u1", id="gone"), Event(author="a"))

        run(go())

    def test_sessions_of_more_than_a_page_of_users(self):
        # More users than a page of the server holds (1000, spec server-limits.md 9).
        users = [f"u{i:04}" for i in range(1050)]

        async def go():
            for u in users:
                await self.svc.create_session(app_name="many", user_id=u, session_id="s")
            listed = (await self.svc.list_sessions(app_name="many")).sessions
            self.assertEqual(sorted(s.user_id for s in listed), users)

        run(go())


@unittest.skipUnless(URL, "OLIVIADB_SERVER_URL not set")
class Memory(unittest.TestCase):
    def test_add_search_delete_scoped_by_user(self):
        from google.adk.events.event import Event
        from google.adk.sessions.session import Session
        from google.genai import types
        from oliviadb_google_adk import OliviaDBMemoryService

        m = OliviaDBMemoryService(client(), root=("adk-test", uuid.uuid4().hex))

        def ev(i, text):
            return Event(
                id=f"e{i}",
                author="user",
                timestamp=1700000000.0 + i,
                content=types.Content(role="user", parts=[types.Part(text=text)]),
            )

        async def go():
            s = Session(
                app_name="app",
                user_id="u1",
                id="s1",
                events=[ev(1, "I am allergic to peanuts"), ev(2, "My dog is called Rex"), Event(author="x")],
            )
            await m.add_session_to_memory(s)
            await m.add_session_to_memory(
                Session(app_name="app", user_id="u2", id="s9", events=[ev(9, "I am allergic to cats")])
            )
            r = await m.search_memory(app_name="app", user_id="u1", query="peanut allergy")
            self.assertEqual(r.memories[0].id, "e1")
            self.assertEqual(r.memories[0].content.parts[0].text, "I am allergic to peanuts")
            self.assertTrue(all(x.id != "e9" for x in r.memories))  # another user's memory never appears
            await m.delete_memory(app_name="app", user_id="u1", memory_id="e1")
            await m.add_session_to_memory(s)  # a deleted memory does not come back
            r = await m.search_memory(app_name="app", user_id="u1", query="peanut allergy")
            self.assertTrue(all(x.id != "e1" for x in r.memories))

        run(go())

    def test_delete_reaches_more_than_a_page_of_sessions(self):
        # A memory remembered from 1050 sessions (as many namespaces, more than a page of the
        # server holds) is deleted from all of them.
        from google.adk.events.event import Event
        from google.adk.sessions.session import Session
        from google.genai import types
        from oliviadb_google_adk import OliviaDBMemoryService

        m = OliviaDBMemoryService(client(), root=("adk-many", uuid.uuid4().hex))

        async def go():
            for i in range(1050):
                e = Event(
                    id="e1",
                    author="user",
                    timestamp=1700000000.0 + i,
                    content=types.Content(role="user", parts=[types.Part(text="I am allergic to peanuts")]),
                )
                await m.add_session_to_memory(Session(app_name="app", user_id="u1", id=f"s{i:04}", events=[e]))
            r = await m.search_memory(app_name="app", user_id="u1", query="peanut allergy")
            self.assertTrue(any(x.id == "e1" for x in r.memories))
            await m.delete_memory(app_name="app", user_id="u1", memory_id="e1")
            r = await m.search_memory(app_name="app", user_id="u1", query="peanut allergy")
            self.assertEqual([x.id for x in r.memories], [])

        run(go())


@unittest.skipUnless(URL, "OLIVIADB_SERVER_URL not set")
class ExampleAgent(unittest.TestCase):
    def test_runner_round_trip(self):
        from concierge import ask, runner

        root = ("adk-ex", uuid.uuid4().hex)

        async def go():
            r = runner(client(), root)
            s = await r.session_service.create_session(app_name="concierge", user_id="u1")
            self.assertEqual(await ask(r, "u1", s.id, "My name is Ada."), "Nice to meet you, Ada.")
            await ask(r, "u1", s.id, "I am allergic to peanuts.")
            # A new runner (a restarted process) on the same session.
            r2 = runner(client(), root)
            self.assertEqual(await ask(r2, "u1", s.id, "hi"), "Hello Ada, this session has 5 events.")
            full = await r2.session_service.get_session(app_name="concierge", user_id="u1", session_id=s.id)
            await r2.memory_service.add_session_to_memory(full)
            s2 = await r2.session_service.create_session(app_name="concierge", user_id="u1")
            return await ask(r2, "u1", s2.id, "What do you remember about peanuts")

        self.assertEqual(run(go()), "I remember: I am allergic to peanuts.")


if __name__ == "__main__":
    unittest.main()
