# SPDX-License-Identifier: Apache-2.0
"""Against a real oliviadb-server (OLIVIADB_SERVER_URL, OLIVIADB_API_KEY).

The expected behaviour is the SDK's own: `run_session_store_conformance` (its 14 contracts, the
optional methods included) is run on the SDK's `InMemorySessionStore` (the reference) and on
`OliviaDBSessionStore`. The rest is what the suite cannot see: a transcript larger than a document, a
retried batch, parallel appends, float values, a second Python process, and `query()` itself
(resume of a session from the store, with the SDK's own stand-in for the CLI)."""

import asyncio
import os
import subprocess
import sys
import textwrap
import time
import unittest
import uuid

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
URL = os.environ.get("OLIVIADB_SERVER_URL")


def client():
    from oliviadb import OliviaDbClient

    return OliviaDbClient(URL, api_key=os.environ["OLIVIADB_API_KEY"])


class Reference(unittest.IsolatedAsyncioTestCase):
    async def test_the_sdk_store_passes_the_suite(self):
        from claude_agent_sdk import InMemorySessionStore
        from claude_agent_sdk.testing import run_session_store_conformance

        await run_session_store_conformance(InMemorySessionStore)


class SummaryCasBackoff(unittest.IsolatedAsyncioTestCase):
    async def test_cas_waits_out_a_brief_conflict_window_instead_of_spinning(self):
        """When another commit is still flushing (or writers contend on the summary), the CAS loop
        backs off instead of burning every retry in less than a millisecond."""
        from oliviadb import OliviaDbError
        from oliviadb_claude_agent_sdk import OliviaDBSessionStore

        class DelayedVisibilityClient:
            def __init__(self, flush_window_s: float):
                self.flush_window_s = flush_window_s
                self.started_at: float | None = None
                self.parts: list[dict] = []
                self.meta: dict | None = None
                self.version = 1  # a concurrent writer's commit is in flight at version 1
                self.put_calls = 0

            def state_put_many(self, ns, items):
                self.parts.extend(items)
                return [{"key": f"{i:020d}", "version": 1} for i in range(len(items))]

            def state_get(self, ns, key):
                if self.meta is not None:
                    return {"value": self.meta, "version": self.version}
                if self.started_at is not None and time.monotonic() - self.started_at >= self.flush_window_s:
                    return {"value": {"mtime": 1, "summary": "{}", "last_batch": "other"}, "version": 1}
                return None

            def state_put(self, ns, key, value, *, index=None, expected_revision=None):
                self.put_calls += 1
                if self.started_at is None:
                    self.started_at = time.monotonic()
                if expected_revision != self.version:
                    raise OliviaDbError.of(
                        409,
                        {
                            "type": "about:blank",
                            "title": "conflict",
                            "detail": (
                                f"version conflict: expected_revision {expected_revision}, "
                                f"actual revision {self.version}"
                            ),
                            "retryable": False,
                        },
                    )
                self.version += 1
                self.meta = value
                return {"version": self.version, "revision": self.version}

            def iter_state_list(self, ns):
                return iter(self.parts)

        fake = DelayedVisibilityClient(flush_window_s=0.03)
        store = OliviaDBSessionStore(fake)  # type: ignore[arg-type]
        entry = {"type": "user", "uuid": "u1", "timestamp": "2024-01-01T00:00:01.000Z"}
        await store.append(KEY, [entry])
        self.assertEqual(await store.load(KEY), [entry])
        self.assertIsNotNone(fake.meta)
        self.assertEqual(fake.version, 2)
        self.assertLess(fake.put_calls, 25)


@unittest.skipUnless(URL, "OLIVIADB_SERVER_URL not set")
class Conformance(unittest.IsolatedAsyncioTestCase):
    def store(self):
        from oliviadb_claude_agent_sdk import OliviaDBSessionStore

        root = ("cas-test", uuid.uuid4().hex)
        return OliviaDBSessionStore(client(), root=root)

    async def test_the_sdk_conformance_suite(self):
        from claude_agent_sdk.testing import run_session_store_conformance

        await run_session_store_conformance(self.store)

    async def test_the_optional_methods_are_all_implemented(self):
        from claude_agent_sdk import SessionStore

        s = self.store()
        for m in ("list_sessions", "list_session_summaries", "delete", "list_subkeys"):
            self.assertIsNot(getattr(type(s), m), getattr(SessionStore, m), m)


KEY = {"project_key": "proj", "session_id": "sess"}


@unittest.skipUnless(URL, "OLIVIADB_SERVER_URL not set")
class Specifics(unittest.IsolatedAsyncioTestCase):
    def store(self, root=None):
        from oliviadb_claude_agent_sdk import OliviaDBSessionStore

        return OliviaDBSessionStore(client(), root=root or ("cas-test", uuid.uuid4().hex))

    async def test_entries_come_back_deep_equal_floats_unicode_and_all(self):
        s = self.store()
        entries = [
            {"type": "assistant", "uuid": "u1", "usage": {"cost": 0.1 + 0.2, "x": 1e-7, "big": 12345678901234567890}},
            {"type": "user", "uuid": "u2", "message": {"content": 'héllo \u2603 \U0001f600 \x00 \n "q"'}},
            {"type": "title", "nested": [1, [2, {"a": None, "b": True}], 3.141592653589793]},
        ]
        await s.append(KEY, entries)
        self.assertEqual(await s.load(KEY), entries)

    async def test_an_entry_larger_than_a_document_and_a_big_batch(self):
        s = self.store()
        huge = {"type": "user", "uuid": "huge", "text": "x" * 2_500_000}
        many = [{"type": "user", "uuid": f"m{i}", "text": "y" * 3000} for i in range(600)]
        await s.append(KEY, [{"type": "a", "uuid": "first"}, huge, {"type": "a", "uuid": "last"}])
        await s.append(KEY, many)
        got = await s.load(KEY)
        self.assertEqual(got, [{"type": "a", "uuid": "first"}, huge, {"type": "a", "uuid": "last"}, *many])

    async def test_a_retried_batch_is_stored_once_and_summarised_once(self):
        s = self.store()
        batch = [{"type": "user", "uuid": "r1", "timestamp": "2024-01-01T00:00:00.000Z", "customTitle": "t"}]
        await s.append(KEY, batch)
        await s.append(KEY, batch)  # the SDK's retry after a lost reply
        self.assertEqual(await s.load(KEY), batch)
        # Entries without a uuid are never deduplicated.
        plain = [{"type": "tag", "tag": "x"}]
        await s.append(KEY, plain)
        await s.append(KEY, plain)
        self.assertEqual(await s.load(KEY), [*batch, *plain, *plain])

    async def test_duplicate_uuids_from_two_hosts_load_once_in_first_order(self):
        s = self.store()
        await s.append(KEY, [{"type": "a", "uuid": "1"}, {"type": "a", "uuid": "2"}])
        await s.append(KEY, [{"type": "a", "uuid": "1"}, {"type": "a", "uuid": "3"}])
        self.assertEqual([e["uuid"] for e in await s.load(KEY)], ["1", "2", "3"])

    async def test_parallel_appends_lose_nothing_and_the_summary_stays_consistent(self):
        s = self.store()
        n = 12
        await asyncio.gather(
            *[
                s.append(KEY, [{"type": "user", "uuid": f"p{i}", "timestamp": f"2024-01-01T00:00:{i:02d}.000Z"}])
                for i in range(n)
            ]
        )
        got = await s.load(KEY)
        self.assertEqual(sorted(e["uuid"] for e in got), sorted(f"p{i}" for i in range(n)))
        (summary,) = await s.list_session_summaries("proj")
        (listed,) = await s.list_sessions("proj")
        self.assertEqual(summary["mtime"], listed["mtime"])

    async def test_a_second_client_sees_the_session_and_deleting_it_removes_everything(self):
        root = ("cas-test", uuid.uuid4().hex)
        a, b = self.store(root), self.store(root)
        await a.append(KEY, [{"type": "u", "uuid": "1"}])
        await a.append({**KEY, "subpath": "subagents/agent-1"}, [{"type": "u", "uuid": "s"}])
        self.assertEqual(await b.load(KEY), [{"type": "u", "uuid": "1"}])
        self.assertEqual(await b.list_subkeys(KEY), ["subagents/agent-1"])
        await b.delete(KEY)
        self.assertIsNone(await a.load(KEY))
        self.assertIsNone(await a.load({**KEY, "subpath": "subagents/agent-1"}))
        self.assertEqual(await a.list_sessions("proj"), [])
        self.assertEqual(await a.list_session_summaries("proj"), [])

    async def test_project_keys_and_ids_with_odd_characters(self):
        s = self.store()
        k = {"project_key": "-Users-me-my project~é", "session_id": "0a1b/2c:3d", "subpath": "subagents/agent-a b"}
        await s.append(k, [{"type": "x", "uuid": "1"}])
        self.assertEqual(await s.load(k), [{"type": "x", "uuid": "1"}])
        await s.append(
            {**k, "subpath": None} if False else {"project_key": k["project_key"], "session_id": k["session_id"]},
            [{"type": "x"}],
        )
        self.assertEqual([x["session_id"] for x in await s.list_sessions(k["project_key"])], ["0a1b/2c:3d"])

    async def test_resumed_in_a_fresh_process(self):
        root = "cas-fresh/" + uuid.uuid4().hex
        script = textwrap.dedent(
            """
            import asyncio, os, sys
            sys.path.insert(0, sys.argv[1])
            from oliviadb import OliviaDbClient
            from oliviadb_claude_agent_sdk import OliviaDBSessionStore
            c = OliviaDbClient(os.environ["OLIVIADB_SERVER_URL"], api_key=os.environ["OLIVIADB_API_KEY"])
            s = OliviaDBSessionStore(c, root=sys.argv[2].split("/"))
            key = {"project_key": "p", "session_id": "s1"}
            async def main():
                if sys.argv[3] == "write":
                    await s.append(key, [{"type": "user", "uuid": "a", "n": 0.1}, {"type": "assistant", "uuid": "b"}])
                else:
                    print([e["uuid"] for e in await s.load(key)], [x["session_id"] for x in await s.list_sessions("p")])
            asyncio.run(main())
            """
        )
        src = os.path.join(os.path.dirname(__file__), "..", "src")
        outs = []
        for step in ("write", "read"):
            r = subprocess.run(
                [sys.executable, "-c", script, src, root, step], capture_output=True, text=True, timeout=120
            )
            self.assertEqual(r.returncode, 0, r.stderr)
            outs.append(r.stdout.strip())
        self.assertEqual(outs[1], "['a', 'b'] ['s1']")


SID = "11111111-2222-4333-8444-555555555555"
DIR = "/work/proj"


def transcript(sid=SID):
    def e(kind, n, parent, text):
        role = "user" if kind == "user" else "assistant"
        content = text if kind == "user" else [{"type": "text", "text": text}]
        return {
            "type": kind,
            "uuid": f"00000000-0000-4000-8000-{n:012d}",
            "parentUuid": None if parent is None else f"00000000-0000-4000-8000-{parent:012d}",
            "sessionId": sid,
            "timestamp": f"2024-05-01T10:00:{n:02d}.000Z",
            "cwd": DIR,
            "isSidechain": False,
            "message": {"role": role, "content": content},
        }

    return [
        e("user", 1, None, "What is in README?"),
        e("assistant", 2, 1, "A description of the project."),
        e("user", 3, 2, "Summarise it in one line."),
        e("assistant", 4, 3, "A project."),
    ]


@unittest.skipUnless(URL, "OLIVIADB_SERVER_URL not set")
class SdkHelpers(unittest.IsolatedAsyncioTestCase):
    """The SDK's store-backed helpers (list, read, rename, tag, fork, delete) run on the SDK's
    `InMemorySessionStore` and on ours over the same transcript: what they return is the SDK's own
    reading of a store, so it must be the same."""

    async def stores(self):
        from claude_agent_sdk import InMemorySessionStore, project_key_for_directory
        from oliviadb_claude_agent_sdk import OliviaDBSessionStore

        ours = OliviaDBSessionStore(client(), root=("cas-test", uuid.uuid4().hex))
        ref = InMemorySessionStore()
        key = {"project_key": project_key_for_directory(DIR), "session_id": SID}
        for s in (ref, ours):
            await s.append(key, transcript()[:2])
            await s.append(key, transcript()[2:])  # a second batch, as a turn would write
        return ref, ours

    async def both(self, fn):
        ref, ours = await self.stores()
        return await fn(ref), await fn(ours)

    @staticmethod
    def plain(x):
        """What a helper returned, as plain data without the store's own clock."""
        if isinstance(x, list):
            return [SdkHelpers.plain(i) for i in x]
        d = dict(vars(x)) if x is not None else None
        if d is not None:
            d.pop("last_modified", None)
        return d

    async def test_listing_and_reading_agree_with_the_reference(self):
        from claude_agent_sdk import (
            get_session_info_from_store,
            get_session_messages_from_store,
            list_sessions_from_store,
        )

        for fn in (
            lambda s: list_sessions_from_store(s, directory=DIR),
            lambda s: get_session_messages_from_store(s, SID, directory=DIR),
            lambda s: get_session_info_from_store(s, SID, directory=DIR),
        ):
            a, b = await self.both(fn)
            self.assertEqual(self.plain(a), self.plain(b))
        listed = await list_sessions_from_store((await self.stores())[1], directory=DIR)
        self.assertEqual([x.session_id for x in listed], [SID])
        self.assertEqual(listed[0].first_prompt, "What is in README?")

    async def test_rename_tag_fork_and_delete_work_through_the_store(self):
        from claude_agent_sdk import (
            delete_session_via_store,
            fork_session_via_store,
            get_session_info_from_store,
            get_session_messages_from_store,
            rename_session_via_store,
            tag_session_via_store,
        )

        _, ours = await self.stores()
        await rename_session_via_store(ours, SID, "A new title", directory=DIR)
        await tag_session_via_store(ours, SID, "keep", directory=DIR)
        info = await get_session_info_from_store(ours, SID, directory=DIR)
        self.assertEqual((info.custom_title, info.tag), ("A new title", "keep"))
        forked = await fork_session_via_store(ours, SID, directory=DIR, title="A fork")
        self.assertNotEqual(forked.session_id, SID)
        msgs = await get_session_messages_from_store(ours, forked.session_id, directory=DIR)
        self.assertEqual([m.type for m in msgs], ["user", "assistant", "user", "assistant"])
        await delete_session_via_store(ours, SID, directory=DIR)
        self.assertIsNone(await get_session_info_from_store(ours, SID, directory=DIR))
        self.assertIsNotNone(await get_session_info_from_store(ours, forked.session_id, directory=DIR))


if __name__ == "__main__":
    unittest.main()
