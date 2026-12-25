# SPDX-License-Identifier: Apache-2.0
"""Against a real oliviadb-server (OLIVIADB_SERVER_URL, OLIVIADB_API_KEY).

Expected behaviour is the framework's own: every scenario of `StorageContract` runs on the SDK's
`InMemoryStorage` (the reference of the `Storage` interface, no server) and on `OliviaDBStorage`,
and the results must be the same. Sessions run through the SDK's `SnapshotSessionManager`; memory
through its `MemoryManager`. The agents use a stand-in model that counts what it was given."""

import os
import subprocess
import sys
import textwrap
import unittest
import uuid
from typing import Any

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "examples"))
URL = os.environ.get("OLIVIADB_SERVER_URL")


def client():
    from oliviadb import OliviaDbClient

    return OliviaDbClient(URL, api_key=os.environ["OLIVIADB_API_KEY"])


KEYS = {
    "a": b"1",
    "a/b": b"2",
    "a/b/c": b"3",
    "a/bb/c": b"4",
    "ab/c": b"5",
    "session/s1/scopes/agent/x/snapshots/snapshot_latest.json": b'{"k": 1}',
    "session/s1/scopes/agent/x/snapshots/immutable_history/snapshot_1.json": b"6",
    "session/s2/scopes/agent/x/snapshots/snapshot_latest.json": b"7",
    "~tilde/~x": b"8",
    "~~tilde/x": b"9",
    "sp ace/é:ü": bytes(range(256)),
}
PREFIXES = [
    "",
    "a",
    "a/",
    "a/b",
    "a/b/",
    "ab",
    "b",
    "session/",
    "session/s1/",
    "session/s",
    "session/s1/scopes/agent/x/snapshots/",
    "~",
    "~tilde/",
    "~~",
    "sp",
    "nothing/",
]


class StorageContract:
    def storage(self) -> Any:
        raise NotImplementedError

    async def scenario_write_read_delete(self):
        s = self.storage()
        out = [await s.read("a/b")]
        for k, v in KEYS.items():
            await s.write(k, v)
        out += [await s.read(k) for k in KEYS]
        await s.write("a/b", b"replaced")
        out.append(await s.read("a/b"))
        await s.delete("a/b")
        await s.delete("a/b")  # a no-op for a missing key
        await s.delete("never/was")
        out += [await s.read("a/b"), await s.read("a"), await s.read("a/b/c")]
        return out

    async def scenario_list(self):
        s = self.storage()
        for k, v in KEYS.items():
            await s.write(k, v)
        return {p: await s.list(p) for p in PREFIXES}

    async def scenario_list_after_deletes(self):
        s = self.storage()
        for k, v in KEYS.items():
            await s.write(k, v)
        for k in ("a/b/c", "session/s1/scopes/agent/x/snapshots/snapshot_latest.json"):
            await s.delete(k)
        return [await s.list(p) for p in ("", "a", "a/b", "session/s1/")]

    async def scenario_key_forms(self):
        s = self.storage()
        await s.write("/lead//ing/slashes/", b"x")  # normalised as the SDK's backends do
        return [await s.read("lead/ing/slashes"), await s.list(""), await s.list("/lead")]

    async def scenario_refusals(self):
        from strands.types.exceptions import StorageError

        s = self.storage()
        out = []
        for op in (
            lambda: s.write("", b"x"),
            lambda: s.write("/", b"x"),
            lambda: s.write("a/../b", b"x"),
            lambda: s.read("a\\b"),
            lambda: s.delete(".."),
            lambda: s.list("a/../b"),
        ):
            try:
                await op()
                out.append("accepted")
            except StorageError:
                out.append("StorageError")
        return out

    async def scenario_search(self):
        s = self.storage()
        for k in ("notes/printer-manual.txt", "notes/cat-photos.txt", "other/printer.txt"):
            await s.write(k, b"x")
        got = await s.search("printer")
        return sorted((r.key, round(r.score, 6)) for r in got)


class Reference(StorageContract):
    def storage(self):
        from strands.storage import InMemoryStorage

        return InMemoryStorage()


@unittest.skipUnless(URL, "OLIVIADB_SERVER_URL not set")
class Same(unittest.IsolatedAsyncioTestCase):
    """What the SDK's reference storage gives, `OliviaDBStorage` gives."""

    async def check(self, name):
        from oliviadb_strands import OliviaDBStorage

        class Ours(StorageContract):
            def storage(inner):
                return OliviaDBStorage(client(), root=("st-test", uuid.uuid4().hex))

        self.assertEqual(await getattr(Ours(), name)(), await getattr(Reference(), name)(), name)


def _make(name):
    async def t(self):
        await self.check(name)

    return t


for _n in [n for n in dir(StorageContract) if n.startswith("scenario_")]:
    setattr(Same, "test_" + _n, _make(_n))


@unittest.skipUnless(URL, "OLIVIADB_SERVER_URL not set")
class Sessions(unittest.TestCase):
    def test_a_session_continues_in_a_new_agent_and_roots_are_isolated(self):
        from assistant import agent

        root = ("st-s", uuid.uuid4().hex)
        thread = "t-" + uuid.uuid4().hex
        a = agent(client(), "s1", root, thread)("My printer does not print.")
        # A new agent object and a new client (a restarted process would do) resume the session by id.
        b = agent(client(), "s1", root, thread)("It shows error E42.")
        other = agent(client(), "s1", ("st-s", uuid.uuid4().hex), thread)("Hello.")
        self.assertTrue(str(a).startswith("1 user messages"), a)
        self.assertTrue(str(b).startswith("2 user messages"), b)
        self.assertTrue(str(other).startswith("1 user messages"), other)

    def test_resumed_in_a_fresh_process(self):
        # A second Python process runs the next turn of the session the first one started.
        root = "/".join(("st-fresh", uuid.uuid4().hex))
        script = textwrap.dedent(
            """
            import os, sys
            sys.path.insert(0, sys.argv[1]); sys.path.insert(0, sys.argv[2])
            from oliviadb import OliviaDbClient
            from assistant import agent
            c = OliviaDbClient(os.environ["OLIVIADB_SERVER_URL"], api_key=os.environ["OLIVIADB_API_KEY"])
            print(agent(c, "ticket", tuple(sys.argv[3].split("/")), "fresh-" + sys.argv[3])(sys.argv[4]))
            """
        )
        here = os.path.dirname(__file__)
        outs = []
        for text in ("first", "second"):
            r = subprocess.run(
                [
                    sys.executable,
                    "-c",
                    script,
                    os.path.join(here, "..", "src"),
                    os.path.join(here, "..", "examples"),
                    root,
                    text,
                ],
                capture_output=True,
                text=True,
                timeout=180,
            )
            self.assertEqual(r.returncode, 0, r.stderr)
            outs.append(r.stdout.strip())
        self.assertTrue(outs[0].startswith("1 user messages"), outs)
        self.assertTrue(outs[1].startswith("2 user messages"), outs)

    def test_a_large_snapshot_is_refused_by_name(self):
        import asyncio

        from oliviadb_strands import OliviaDBStorage
        from strands.types.exceptions import StorageError

        s = OliviaDBStorage(client(), root=("st-big", uuid.uuid4().hex))

        async def go():
            await s.write("ok", b"x" * 100_000)
            with self.assertRaises(StorageError):
                await s.write("big", b"x" * 3_000_000)
            self.assertIsNone(await s.read("big"))

        asyncio.run(go())


@unittest.skipUnless(URL, "OLIVIADB_SERVER_URL not set")
class Memory(unittest.IsolatedAsyncioTestCase):
    def store(self, **kw):
        from oliviadb_strands import OliviaDBMemoryStore

        return OliviaDBMemoryStore(client(), name="notes", thread="t-" + uuid.uuid4().hex, **kw)

    async def test_add_then_search_in_a_new_store_object(self):
        token = "zq" + uuid.uuid4().hex[:10]
        s = self.store()
        await s.add(f"The customer's printer is a {token}.")
        again = type(s)(client(), name="notes", thread=s.thread)
        got = await again.search(f"which printer {token}")
        self.assertTrue(any(token in e.content for e in got), got)
        e = next(e for e in got if token in e.content)
        self.assertEqual((e.store_name, set(e.metadata or {})), ("notes", {"ref", "kind", "score", "notice"}))

    async def test_max_search_results_and_thread_only(self):
        token = "yk" + uuid.uuid4().hex[:10]
        s = self.store()
        for i in range(4):
            await s.add(f"note {i} about {token}")
        self.assertLessEqual(len(await s.search(token, {"max_search_results": 2})), 2)
        mine = self.store(thread_only=True)
        self.assertEqual([e for e in await mine.search(token) if token in e.content], [])  # another thread

    async def test_add_messages_remembers_an_episode_of_the_conversation(self):
        from strands.memory.types import AddMessagesContext

        token = "wj" + uuid.uuid4().hex[:10]
        s = self.store()
        msgs = [
            {"role": "user", "content": [{"text": f"My cat is called {token}."}]},
            {"role": "assistant", "content": [{"text": "Noted."}]},
        ]
        await s.add_messages(msgs, AddMessagesContext(sequence_numbers=[0, 1]))
        got = [e for e in await s.search(f"cat {token}") if token in e.content]
        self.assertEqual(len(got), 1)
        self.assertIn("user: My cat is called", got[0].content)
        self.assertIn("assistant: Noted.", got[0].content)
        self.assertIsNone(await s.add_messages([{"role": "user", "content": [{"image": {}}]}]))

    async def test_refusals(self):
        from oliviadb_strands import OliviaDBMemoryStore

        with self.assertRaises(ValueError):
            OliviaDBMemoryStore(client(), name=" ")
        with self.assertRaises(ValueError):
            OliviaDBMemoryStore(client(), name="n", max_search_results=0)
        with self.assertRaises(ValueError):
            await self.store().add("  ")

    async def test_the_memory_manager_injects_what_the_store_recalls(self):
        from assistant import CountingModel
        from oliviadb_strands import OliviaDBMemoryStore
        from strands import Agent
        from strands.memory import MemoryManager

        token = "vh" + uuid.uuid4().hex[:10]
        thread = "t-" + uuid.uuid4().hex
        store = OliviaDBMemoryStore(client(), name="notes", thread=thread)
        await store.add(f"The customer's printer is a {token}.")
        agent = Agent(model=CountingModel(), memory_manager=MemoryManager(stores=[store]), callback_handler=None)
        result = await agent.invoke_async(f"What is my printer {token}?")
        self.assertIn(token, str(result))  # the entry the manager injected into the user message


class StepIds(unittest.IsolatedAsyncioTestCase):
    """OliviaDB/oliviadb#539: the same exchange in two runs is two episodes (two step ids). The context's
    sequence numbers restart with every agent run, so they cannot make a step id. A recorder stands in
    for the client: no server is needed."""

    async def test_the_same_messages_in_two_runs_have_two_step_ids(self):
        from oliviadb_strands import OliviaDBMemoryStore
        from strands.memory.types import AddMessagesContext

        class Rec:
            def __init__(self):
                self.calls = []

            def remember(self, thread, text, step):
                self.calls.append((thread, text, step))

        rec = Rec()
        s = OliviaDBMemoryStore(rec, name="notes")  # type: ignore[arg-type]
        msgs = [{"role": "user", "content": [{"text": "yes"}]}]
        for _ in range(2):
            await s.add_messages(msgs, AddMessagesContext(sequence_numbers=[0]))
        await s.add("yes")
        self.assertEqual(len(rec.calls), 3)
        self.assertEqual(len({c[2] for c in rec.calls}), 3)
        self.assertEqual(rec.calls[0][:2], ("notes", "user: yes"))


if __name__ == "__main__":
    unittest.main()
