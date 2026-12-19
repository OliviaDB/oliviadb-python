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

    def test_redelivered_event_is_stored_once(self):
        # OliviaDB/oliviadb#388: InMemorySessionService ignores an event equal to a stored one.
        from google.adk.events.event import Event
        from google.genai import types

        async def go():
            s = await self.svc.create_session(app_name="a", user_id="u")
            e = Event(id="e1", author="user", content=types.Content(role="user", parts=[types.Part(text="hi")]))
            await self.svc.append_event(s, e)
            await self.svc.append_event(s, e.model_copy(deep=True))
            return await self.svc.get_session(app_name="a", user_id="u", session_id=s.id)

        self.assertEqual(len(run(go()).events), 1)

    def test_redelivery_is_ignored_even_when_a_listing_does_not_show_the_first_delivery(self):
        # OliviaDB/oliviadb#388: the redelivery check must not depend on what a listing shows (a
        # read that lags a write, or two deliveries at once): the claim is a put if absent.
        from google.adk.events.event import Event
        from google.genai import types

        async def go():
            s = await self.svc.create_session(app_name="a", user_id="u")
            e = Event(id="e2", author="user", content=types.Content(role="user", parts=[types.Part(text="hi")]))
            await self.svc.append_event(s, e)
            real = self.svc.c.iter_state_list
            self.svc.c.iter_state_list = lambda *a, **k: iter(())  # a listing that shows no events
            try:
                await self.svc.append_event(s, e.model_copy(deep=True))
            finally:
                self.svc.c.iter_state_list = real
            return await self.svc.get_session(app_name="a", user_id="u", session_id=s.id)

        self.assertEqual(len(run(go()).events), 1)

    def test_concurrent_deliveries_of_one_event_store_it_once(self):
        from google.adk.events.event import Event
        from google.genai import types

        async def go():
            s = await self.svc.create_session(app_name="a", user_id="u")
            e = Event(
                id="e3", author="user", timestamp=1.0, content=types.Content(role="user", parts=[types.Part(text="hi")])
            )
            await asyncio.gather(
                *[self.svc.append_event(s, e.model_copy(deep=True)) for _ in range(6)], return_exceptions=True
            )
            return await self.svc.get_session(app_name="a", user_id="u", session_id=s.id)

        self.assertEqual(len(run(go()).events), 1)

    def _cut_after(self, name, nth):
        """A client whose every call after the ``nth`` successful ``name`` (once armed) fails as an
        unreachable server does: a connection that dropped right after that request reached the server."""
        from oliviadb import UnavailableError

        class Cut:
            def __init__(self, c):
                self.c, self.down, self.armed, self.n = c, False, False, 0

            def __getattr__(self, attr):
                f = getattr(self.c, attr)

                def call(*a, **k):
                    if self.down:
                        raise UnavailableError(503, {"status": 503, "detail": "connection lost"})
                    r = f(*a, **k)
                    if self.armed and attr == name:
                        self.n += 1
                        self.down = self.n == nth
                    return r

                return call

        return Cut(client())

    def _lost_connection(self, after, nth):
        # OliviaDB/oliviadb#535: the connection drops after the event was appended (or after the
        # session document took it); the caller retries the same event on a working connection.
        # The retry completes the write: the event once, the state delta applied.
        import oliviadb_google_adk.sessions as mod
        from google.adk.events.event import Event
        from google.adk.events.event_actions import EventActions
        from google.genai import types
        from oliviadb import UnavailableError
        from oliviadb_google_adk import OliviaDBSessionService

        mod.CLAIM_GRACE_S = 0.3
        cut = self._cut_after(after, nth)

        async def go():
            svc = OliviaDBSessionService(cut, root=self.root)
            s = await svc.create_session(app_name="a", user_id="u")
            e = Event(
                id="e535",
                author="user",
                content=types.Content(role="user", parts=[types.Part(text="paid")]),
                actions=EventActions(state_delta={"paid": True}),
            )
            cut.armed = True
            with self.assertRaises(UnavailableError):
                await svc.append_event(s, e)
            fresh = OliviaDBSessionService(client(), root=self.root)
            g = await fresh.get_session(app_name="a", user_id="u", session_id=s.id)
            await fresh.append_event(g, e)  # the retry
            g = await fresh.get_session(app_name="a", user_id="u", session_id=s.id)
            await fresh.append_event(g, e.model_copy(deep=True))  # and a re-delivery after it
            return await fresh.get_session(app_name="a", user_id="u", session_id=s.id)

        g = run(go())
        self.assertEqual((len(g.events), g.state.get("paid")), (1, True))

    def test_a_connection_lost_after_the_event_append_is_finished_by_the_retry(self):
        self._lost_connection("state_append", 1)

    def test_a_connection_lost_after_the_session_write_is_not_applied_twice(self):
        self._lost_connection("state_put", 2)

    def test_state_delta_that_is_not_json_keeps_the_state_change(self):
        # OliviaDB/oliviadb#389: ADK's persistent services store str(value) for such a value.
        import datetime

        from google.adk.events.event import Event
        from google.adk.events.event_actions import EventActions
        from google.genai import types

        async def go():
            s = await self.svc.create_session(app_name="a", user_id="u", state={"made": datetime.date(2026, 1, 2)})
            e = Event(
                author="user",
                content=types.Content(role="user", parts=[types.Part(text="x")]),
                actions=EventActions(state_delta={"when": datetime.date(2026, 1, 3), "n": 1}),
            )
            await self.svc.append_event(s, e)
            return await self.svc.get_session(app_name="a", user_id="u", session_id=s.id)

        got = run(go())
        self.assertEqual((got.state["n"], got.state["when"], got.state["made"]), (1, "2026-01-03", "2026-01-02"))
        self.assertEqual(len(got.events), 1)

    def test_a_refused_event_does_not_stay_in_the_callers_session(self):
        # OliviaDB/oliviadb#390: an event over the body limit (413) was already in session.events.
        from google.adk.events.event import Event
        from google.genai import types
        from oliviadb import OliviaDbError

        async def go():
            s = await self.svc.create_session(app_name="a", user_id="u")
            big = Event(author="user", content=types.Content(role="user", parts=[types.Part(text="x" * 2_000_000)]))
            with self.assertRaises(OliviaDbError):
                await self.svc.append_event(s, big)
            return s

        self.assertEqual(run(go()).events, [])

    def test_concurrent_appends_keep_state_in_step_with_the_event_log(self):
        # Refs OliviaDB/oliviadb#390: two writers on one session. A writer whose session object is
        # behind storage gets StaleSessionError (as ADK's persistent services raise), its event is
        # not stored, and the state is the last stored event's.
        from google.adk.events.event import Event
        from google.adk.events.event_actions import EventActions
        from google.genai import types
        from oliviadb_google_adk import OliviaDBSessionService

        try:
            from google.adk.errors._stale_session_error import StaleSessionError
        except ImportError:  # pragma: no cover
            StaleSessionError = ValueError

        def mk(i):
            return Event(
                author="user",
                content=types.Content(role="user", parts=[types.Part(text=str(i))]),
                actions=EventActions(state_delta={"n": i}),
            )

        async def go():
            for _ in range(5):
                s1 = OliviaDBSessionService(client(), root=self.root)
                s2 = OliviaDBSessionService(client(), root=self.root)
                s = await s1.create_session(app_name="app", user_id="ann")
                a = await s1.get_session(app_name="app", user_id="ann", session_id=s.id)
                b = await s2.get_session(app_name="app", user_id="ann", session_id=s.id)
                out = await asyncio.gather(
                    *[s1.append_event(a, mk(i)) for i in range(5)],
                    *[s2.append_event(b, mk(i)) for i in range(10, 15)],
                    return_exceptions=True,
                )
                g = await s1.get_session(app_name="app", user_id="ann", session_id=s.id)
                ok = [x for x in out if not isinstance(x, BaseException)]
                self.assertTrue(all(isinstance(x, StaleSessionError) for x in out if isinstance(x, BaseException)))
                self.assertEqual(len(g.events), len(ok))
                self.assertGreaterEqual(len(ok), 1)
                self.assertEqual(g.state["n"], g.events[-1].actions.state_delta["n"])

        run(go())

    def test_concurrent_appends_on_one_session_object_all_succeed(self):
        # Refs OliviaDB/oliviadb#536: the appends of one Session object take turns, as with
        # InMemorySessionService: all are stored, the caller's object holds exactly what is stored.
        from google.adk.events.event import Event
        from google.adk.events.event_actions import EventActions
        from google.genai import types

        def mk(i):
            return Event(
                author="user",
                content=types.Content(role="user", parts=[types.Part(text=f"m{i}")]),
                actions=EventActions(state_delta={f"k{i}": i}),
            )

        async def go():
            s = await self.svc.create_session(app_name="a", user_id="u")
            out = await asyncio.gather(*[self.svc.append_event(s, mk(i)) for i in range(10)], return_exceptions=True)
            g = await self.svc.get_session(app_name="a", user_id="u", session_id=s.id)
            return out, s, g

        out, s, g = run(go())
        self.assertEqual([x for x in out if isinstance(x, BaseException)], [])
        self.assertEqual(len(g.events), 10)
        self.assertEqual(len(s.events), 10)
        self.assertEqual({e.id for e in s.events}, {e.id for e in g.events})
        self.assertEqual(g.state, {f"k{i}": i for i in range(10)})

    def test_a_session_object_behind_storage_is_stale_and_a_reload_continues(self):
        from google.adk.events.event import Event
        from google.genai import types

        try:
            from google.adk.errors._stale_session_error import StaleSessionError
        except ImportError:  # pragma: no cover
            StaleSessionError = ValueError

        def ev(t):
            return Event(author="user", content=types.Content(role="user", parts=[types.Part(text=t)]))

        async def go():
            s = await self.svc.create_session(app_name="a", user_id="u")
            other = await self.svc.get_session(app_name="a", user_id="u", session_id=s.id)
            await self.svc.append_event(s, ev("one"))
            await self.svc.append_event(s, ev("two"))  # the caller's own object stays current
            with self.assertRaises(StaleSessionError):
                await self.svc.append_event(other, ev("late"))
            other = await self.svc.get_session(app_name="a", user_id="u", session_id=s.id)
            await self.svc.append_event(other, ev("three"))
            return await self.svc.get_session(app_name="a", user_id="u", session_id=s.id)

        self.assertEqual([e.content.parts[0].text for e in run(go()).events], ["one", "two", "three"])

    def test_list_sessions_reads_app_and_user_state_once(self):
        # Refs OliviaDB/oliviadb#397: two requests per session (200 sessions: 401 requests).
        async def go():
            for i in range(6):
                await self.svc.create_session(
                    app_name="a", user_id="u", state={"app:theme": "dark", "user:name": "Ann", "k": i}
                )
            calls = []
            real = self.svc.c.state_get
            self.svc.c.state_get = lambda *a, **k: (calls.append(a), real(*a, **k))[1]
            r = await self.svc.list_sessions(app_name="a", user_id="u")
            return r, calls

        r, calls = run(go())
        self.assertEqual(len(r.sessions), 6)
        self.assertTrue(all(s.state["app:theme"] == "dark" and s.state["user:name"] == "Ann" for s in r.sessions))
        self.assertLessEqual(len(calls), 2)

    def test_sessions_of_more_than_a_page_of_users(self):
        # More users than a page of the server holds (1000, spec server-limits.md 9).
        users = [f"u{i:04}" for i in range(1050)]

        async def go():
            for u in users:
                await self.svc.create_session(app_name="many", user_id=u, session_id="s")
            listed = (await self.svc.list_sessions(app_name="many")).sessions
            self.assertEqual(sorted(s.user_id for s in listed), users)

        run(go())

    def test_empty_user_id(self):
        # Refs OliviaDB/oliviadb#397: InMemorySessionService accepts "" as a user id.
        async def go():
            await self.svc.create_session(app_name="app", user_id="", session_id="s", state={"user:k": 1})
            got = await self.svc.get_session(app_name="app", user_id="", session_id="s")
            self.assertEqual(got.state["user:k"], 1)
            listed = await self.svc.list_sessions(app_name="app")
            self.assertEqual([(s.user_id, s.id) for s in listed.sessions], [("", "s")])

        run(go())

    def test_state_written_by_0_5_5_under_a_user_id_that_begins_with_a_tilde_is_read(self):
        # Refs OliviaDB/oliviadb#537: 0.5.5 stored the user "~alice" as the component "~alice" (and as
        # the key of the users document); 0.6.0 names it "~~alice". Moved on first use.
        c = client()
        root = self.root
        c.state_put(
            [*root, "app", "sessions", "~alice"],
            "s1",
            {"state": {"k": 1}, "last_update_time": 1.0, "revision": 0},
            index=False,
        )
        c.state_put([*root, "app", "users"], "~alice", {"lang": "de"}, index=False)
        c.state_append([*root, "app", "events", "~alice", "s1"], {"id": "e1", "author": "user", "timestamp": 1.0})

        async def go():
            got = await self.svc.get_session(app_name="app", user_id="~alice", session_id="s1")
            self.assertEqual((got.state["k"], got.state["user:lang"], [e.id for e in got.events]), (1, "de", ["e1"]))
            listed = await self.svc.list_sessions(app_name="app")
            self.assertEqual([(s.user_id, s.id) for s in listed.sessions], [("~alice", "s1")])
            self.assertEqual(await self.svc.get_user_state(app_name="app", user_id="~alice"), {"lang": "de"})
            self.assertEqual(
                sorted(n[-1] for n in c.iter_state_namespaces(prefix=[*root, "app", "sessions"])), ["~~alice"]
            )

        run(go())

    def test_a_tilde_session_listing_moves_every_legacy_user(self):
        c = client()
        c.state_put(
            [*self.root, "app", "sessions", "~bob"],
            "s2",
            {"state": {}, "last_update_time": 1.0, "revision": 0},
            index=False,
        )

        async def go():
            listed = await self.svc.list_sessions(app_name="app")
            self.assertEqual([(s.user_id, s.id) for s in listed.sessions], [("~bob", "s2")])
            self.assertIsNotNone(await self.svc.get_session(app_name="app", user_id="~bob", session_id="s2"))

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

    def test_search_returns_only_memories_that_match_the_query(self):
        # Refs OliviaDB/oliviadb#395: ADK's BaseMemoryService.search_memory is documented as
        # "Searches for sessions that match the query"; InMemoryMemoryService returns only events
        # that share a word with it. A query that matches nothing returns nothing.
        from google.adk.events.event import Event
        from google.adk.sessions.session import Session
        from google.genai import types
        from oliviadb_google_adk import OliviaDBMemoryService

        root = ("adk-test", uuid.uuid4().hex)
        m = OliviaDBMemoryService(client(), root=root)
        texts = ["I am allergic to peanuts.", "My cat is called Tom.", "I live in Utrecht."]
        events = [
            Event(
                id=f"e{i}",
                author="user",
                timestamp=1700000000.0 + i,
                content=types.Content(role="user", parts=[types.Part(text=t)]),
            )
            for i, t in enumerate(texts)
        ]

        async def go():
            await m.add_session_to_memory(Session(app_name="app", user_id="ann", id="s", events=events))
            r = await m.search_memory(app_name="app", user_id="ann", query="peanuts")
            self.assertEqual([x.id for x in r.memories], ["e0"])
            r = await m.search_memory(app_name="app", user_id="ann", query="zebra xylophone")
            self.assertEqual(r.memories, [])
            # every memory of the user can still be asked for
            every = OliviaDBMemoryService(client(), root=root, only_matches=False)
            r = await every.search_memory(app_name="app", user_id="ann", query="zebra xylophone")
            self.assertEqual(len(r.memories), 3)
            # a score threshold (reciprocal rank fusion scale, about 0.01 to 0.05)
            hi = OliviaDBMemoryService(client(), root=root, min_score=10.0)
            r = await hi.search_memory(app_name="app", user_id="ann", query="peanuts")
            self.assertEqual(r.memories, [])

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
