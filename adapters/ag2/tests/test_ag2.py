# SPDX-License-Identifier: Apache-2.0
"""Against a real oliviadb-server (OLIVIADB_SERVER_URL, OLIVIADB_API_KEY).

The expected behaviour is ag2's own: every scenario of the knowledge store runs on ag2's
`MemoryKnowledgeStore` (the reference of the `KnowledgeStore` protocol) and on
`OliviaDBKnowledgeStore`, and the results must be the same; agent runs on `MemoryStorage` and on
`OliviaDBStorage` leave the same history. The rest is what memory cannot show: a second process,
concurrent appenders, content larger than a document, an interrupted append."""

import asyncio
import os
import subprocess
import sys
import tempfile
import textwrap
import unittest
import uuid

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
URL = os.environ.get("OLIVIADB_SERVER_URL")


def client():
    from oliviadb import OliviaDbClient

    return OliviaDbClient(URL, api_key=os.environ["OLIVIADB_API_KEY"])


class KnowledgeScenarios:
    """Each scenario returns what it observed; the store is a parameter."""

    @staticmethod
    async def files(store):
        out = []
        out.append(await store.read("/nothing"))
        await store.write("/a/b/c.txt", "one")
        await store.write("a//b/d.txt", "two")  # normalised
        await store.write("/top.md", "top \u2603 \U0001f600")
        out += [await store.read("/a/b/c.txt"), await store.read("a/b/d.txt/"), await store.read("/top.md")]
        await store.write("/a/b/c.txt", "replaced")
        out.append(await store.read("/a/b/c.txt"))
        out += [await store.list("/"), await store.list("/a"), await store.list("/a/b/"), await store.list("/zzz")]
        out += [
            await store.exists("/a"),
            await store.exists("/a/b/c.txt"),
            await store.exists("/a/b/x"),
            await store.exists("/"),
        ]
        return out

    @staticmethod
    async def file_and_directory_of_one_name(store):
        await store.write("/x", "file")
        await store.write("/x/y", "inside")
        return [await store.read("/x"), await store.read("/x/y"), await store.list("/"), await store.exists("/x")]

    @staticmethod
    async def delete(store):
        for p in ("/d/1.txt", "/d/sub/2.txt", "/d/sub/deeper/3.txt", "/keep/4.txt", "/d.txt"):
            await store.write(p, p)
        await store.delete("/nothing")
        await store.delete("/d/sub/")
        out = [await store.list("/d"), await store.exists("/d/sub"), await store.read("/d/sub/2.txt")]
        await store.delete("/d")
        out += [await store.list("/"), await store.read("/keep/4.txt"), await store.read("/d.txt")]
        await store.delete("/")
        out.append(await store.list("/"))
        return out

    @staticmethod
    async def append_and_ranges(store):
        out = [
            await store.append("/log/s.jsonl", "abc"),
            await store.append("/log/s.jsonl", "d\u00e9f"),
            await store.append("/log/s.jsonl", "\u2603x"),
        ]
        out += [await store.read("/log/s.jsonl")]
        out += [
            await store.read_range("/log/s.jsonl", 0),
            await store.read_range("/log/s.jsonl", 3, 6),
            await store.read_range("/log/s.jsonl", 6),
            await store.read_range("/log/s.jsonl", 100),
        ]
        out += [await store.read_range("/log/missing", 0), await store.read_range("/log/s.jsonl", 3, 3)]
        await store.write("/log/s.jsonl", "fresh")  # write replaces what was appended
        out += [await store.read("/log/s.jsonl"), await store.append("/log/s.jsonl", "!")]
        out += [await store.append("/new.txt", ""), await store.read("/new.txt"), await store.exists("/new.txt")]
        return out

    @staticmethod
    async def odd_paths(store):
        for p in ("/a/./b", "/a/../c", "/sp ace/\u00e9.txt", "/~tilde/~x", "/UPPER/Case", "/upper/case"):
            await store.write(p, p)
        return [
            await store.read(p)
            for p in ("/a/./b", "/a/../c", "/sp ace/\u00e9.txt", "/~tilde/~x", "/UPPER/Case", "/upper/case")
        ] + [
            await store.list("/a"),
            await store.list("/"),
        ]

    @staticmethod
    async def scoped(store):
        from ag2.knowledge import KnowledgeMutationScope

        scope = KnowledgeMutationScope("/log")
        out = []
        await store.write_scoped("/work/a.txt", "ok", scope=scope)
        out.append(await store.read("/work/a.txt"))
        for op in (
            lambda: store.write_scoped("/log/x", "no", scope=scope),
            lambda: store.write_scoped("/LOG/x", "no", scope=scope),
            lambda: store.delete_scoped("/log", scope=scope),
            lambda: store.delete_scoped("/", scope=scope),
        ):
            try:
                await op()
                out.append("allowed")
            except PermissionError:
                out.append("PermissionError")
        await store.delete_scoped("/work", scope=scope)
        out.append(await store.list("/"))
        return out

    @staticmethod
    async def versions(store):
        await store.write("/v/a", "1")
        await store.write("/v/sub/b", "1")
        await store.write("/other/c", "1")
        before = await store.list_versions_under("/v")
        await store.write("/v/a", "2")
        await store.append("/v/sub/b", "x")
        after = await store.list_versions_under("/v")
        return [
            sorted(before),
            sorted(after),
            [after[p] != before[p] for p in sorted(after)],  # a changed file has a different version
            sorted(await store.list_versions_under("/")),
            await store.list_versions_under("/v/a") == {"/v/a": (await store.list_versions_under("/v"))["/v/a"]},
        ]


SCENARIOS = [n for n in vars(KnowledgeScenarios) if not n.startswith("_")]


class Reference(unittest.IsolatedAsyncioTestCase):
    async def test_the_scenarios_run_on_the_reference_store(self):
        from ag2.knowledge import MemoryKnowledgeStore

        for n in SCENARIOS:
            if n != "versions":
                self.assertTrue(await getattr(KnowledgeScenarios, n)(MemoryKnowledgeStore()), n)


@unittest.skipUnless(URL, "OLIVIADB_SERVER_URL not set")
class Same(unittest.IsolatedAsyncioTestCase):
    """What ag2's memory store returns, `OliviaDBKnowledgeStore` returns."""

    async def check(self, name):
        from ag2.knowledge import MemoryKnowledgeStore, SqliteKnowledgeStore
        from oliviadb_ag2 import OliviaDBKnowledgeStore

        scenario = getattr(KnowledgeScenarios, name)
        if name == "versions":  # the memory store has no versions: the SQLite one is the reference
            with tempfile.TemporaryDirectory() as d:
                expected = await scenario(SqliteKnowledgeStore(os.path.join(d, "k.db")))
        else:
            expected = await scenario(MemoryKnowledgeStore())
        got = await scenario(OliviaDBKnowledgeStore(client(), root=("ag2-test", uuid.uuid4().hex)))
        self.assertEqual(got, expected)


def _make(name):
    async def t(self):
        await self.check(name)

    return t


for _n in SCENARIOS:
    setattr(Same, "test_" + _n, _make(_n))


@unittest.skipUnless(URL, "OLIVIADB_SERVER_URL not set")
class Knowledge(unittest.IsolatedAsyncioTestCase):
    def store(self, root=None, **kw):
        from oliviadb_ag2 import OliviaDBKnowledgeStore

        return OliviaDBKnowledgeStore(client(), root=root or ("ag2-test", uuid.uuid4().hex), **kw)

    async def test_it_is_a_knowledge_store_with_the_optional_parts(self):
        from ag2.knowledge import KnowledgeStore
        from ag2.knowledge._mutation import ScopedKnowledgeStore, _require_scoped_store

        s = self.store()
        self.assertIsInstance(s, KnowledgeStore)
        self.assertIsInstance(s, ScopedKnowledgeStore)
        self.assertIs(_require_scoped_store(s), s)  # the knowledge tool accepts it for writes and deletes

    async def test_a_second_store_object_and_a_second_client_see_the_files(self):
        root = ("ag2-test", uuid.uuid4().hex)
        a, b = self.store(root), self.store(root)
        await a.write("/shared/f.txt", "hello")
        self.assertEqual(await b.read("/shared/f.txt"), "hello")
        self.assertEqual(await b.append("/shared/f.txt", " world"), 5)
        self.assertEqual(await a.read("/shared/f.txt"), "hello world")
        self.assertEqual(await self.store().read("/shared/f.txt"), None)  # another root shares nothing

    async def test_parallel_appends_never_overlap(self):
        s = self.store()
        n = 24
        offsets = await asyncio.gather(*[s.append("/log/p.jsonl", f"line-{i:02d}\n") for i in range(n)])
        text = await s.read("/log/p.jsonl")
        lines = text.splitlines()
        self.assertEqual(sorted(lines), [f"line-{i:02d}" for i in range(n)])
        self.assertEqual(sorted(offsets), [i * 8 for i in range(n)])  # every append at its own place
        for off in offsets:
            self.assertEqual(await s.read_range("/log/p.jsonl", off, off + 7), text[off : off + 7])

    async def test_large_content_is_stored_in_parts_and_read_back_exactly(self):
        s = self.store()
        big = ("0123456789\u00e9\u2603" * 200_000)[:2_300_000]
        await s.write("/big.txt", big)
        self.assertEqual(await s.read("/big.txt"), big)
        off = await s.append("/big.txt", "TAIL")
        self.assertEqual(off, len(big.encode()))
        self.assertTrue((await s.read("/big.txt")).endswith("TAIL"))
        self.assertEqual(await s.read_range("/big.txt", off), "TAIL")
        await s.append("/log.jsonl", "x" * 1_500_000)  # one append of many parts
        self.assertEqual(len(await s.read("/log.jsonl")), 1_500_000)

    async def test_an_interrupted_append_is_reported_not_skipped(self):
        import oliviadb_ag2

        s = self.store()
        await s.append("/log/i.jsonl", "first\n")
        # An append that reserved its place and died before it wrote the part: simulate it.
        head = s._head(["log", "i.jsonl"])
        v = head["value"]
        s.c.state_put(
            s._dir_ns(["log"]),
            "i.jsonl",
            {**v, "seq": v["seq"] + 1, "size": v["size"] + 5},
            index=False,
            expected_revision=head["version"],
        )
        saved = oliviadb_ag2._GAP_WAIT_S
        oliviadb_ag2._GAP_WAIT_S = 0.3
        try:
            with self.assertRaisesRegex(RuntimeError, "interrupted"):
                await s.read("/log/i.jsonl")
        finally:
            oliviadb_ag2._GAP_WAIT_S = saved
        await s.write("/log/i.jsonl", "replaced")  # writing the file again repairs it
        self.assertEqual(await s.read("/log/i.jsonl"), "replaced")

    async def test_on_change_reports_writes_and_deletes_under_the_path(self):
        s = self.store(poll_interval_s=0.05)
        seen: list[str] = []

        async def cb(path):
            seen.append(path)

        sub = await s.on_change("/watched", cb)
        try:
            await s.write("/elsewhere/x", "1")
            await s.write("/watched/a.txt", "1")
            await asyncio.sleep(0.4)
            await s.delete("/watched/a.txt")
            await asyncio.sleep(0.4)
        finally:
            await sub.close()
        self.assertEqual(seen, ["/watched/a.txt", "/watched/a.txt"])

    async def test_the_knowledge_plugin_keeps_an_agents_log_in_the_store(self):
        from ag2 import Agent
        from ag2.knowledge import KnowledgePlugin, MemoryKnowledgeStore
        from ag2.stream import MemoryStream
        from ag2.testing import TestConfig

        async def run(store):
            agent = Agent("helpdesk", config=TestConfig("It ships Monday."), plugins=[KnowledgePlugin(store=store)])
            r = await agent.ask("Where is my order?", stream=MemoryStream(id="ticket-1"))
            tree = {}
            for top in await store.list("/"):
                tree[top] = await store.list("/" + top) if top.endswith("/") else None
            return r.body, tree

        ref = await run(MemoryKnowledgeStore())
        got = await run(self.store())
        norm = lambda t: (t[0], {k: ([x.split("-")[0] for x in v] if v else v) for k, v in t[1].items()})  # noqa: E731
        self.assertEqual(norm(got), norm(ref))


@unittest.skipUnless(URL, "OLIVIADB_SERVER_URL not set")
class History(unittest.IsolatedAsyncioTestCase):
    def storage(self, root=None):
        from oliviadb_ag2 import OliviaDBStorage

        return OliviaDBStorage(client(), root=root or ("ag2-test", uuid.uuid4().hex))

    @staticmethod
    def kinds(events):
        return [getattr(e, "type_name", type(e).__name__).rsplit(".", 1)[-1] for e in events]

    async def test_an_agent_conversation_resumes_from_a_new_storage_object(self):
        from ag2 import Agent
        from ag2.stream import MemoryStream
        from ag2.testing import TestConfig
        from oliviadb_ag2 import events_decoder

        root = ("ag2-test", uuid.uuid4().hex)
        agent = Agent("helpdesk", config=TestConfig("first answer", "second answer"))

        def stream():
            return MemoryStream(self.storage(root), id="ticket-1", decode_history=events_decoder())

        r1 = await agent.ask("one", stream=stream())
        self.assertEqual(r1.body, "first answer")
        self.assertEqual(
            self.kinds(await self.storage(root).get_history("ticket-1")), ["ModelRequest", "ModelResponse"]
        )
        # a new stream and storage object: the history is replayed, so the model is called with it
        from ag2.testing import TrackingConfig

        cfg = TrackingConfig(TestConfig("second answer"))
        r2 = await Agent("helpdesk", config=cfg).ask("two", stream=stream())
        self.assertEqual(r2.body, "second answer")
        sent = [type(m).__name__ for m in cfg.calls[0].messages]
        self.assertEqual(sent, ["ModelRequest", "ModelResponse", "ModelRequest"])
        self.assertEqual(
            self.kinds(await self.storage(root).get_history("ticket-1")),
            ["ModelRequest", "ModelResponse", "ModelRequest", "ModelResponse"],
        )

    async def test_the_history_equals_the_memory_storage_history(self):
        from ag2 import Agent
        from ag2.events._serialization import serialize_value
        from ag2.history import MemoryStorage
        from ag2.stream import MemoryStream
        from ag2.testing import TestConfig
        from oliviadb_ag2 import events_decoder

        def strip(x):
            """A record without what differs between two runs (ids and clocks)."""
            if isinstance(x, dict):
                return {
                    k: strip(v) for k, v in x.items() if k not in ("id", "timestamp", "created_at", "event_id", "uuid")
                }
            return [strip(i) for i in x] if isinstance(x, list) else x

        async def run(storage, **kw):
            agent = Agent("a", config=TestConfig("answer \u2603 0.1", "again"))
            await agent.ask("question \u2603 0.1", stream=MemoryStream(storage, id="s", **kw))
            await agent.ask("more", stream=MemoryStream(storage, id="s", **kw))
            out = []
            for e in await storage.get_history("s"):
                out.append(
                    strip({"__event__": e.type_name, **e.data})
                    if hasattr(e, "type_name")
                    else strip(serialize_value(e))
                )
            return out

        self.assertEqual(await run(self.storage(), decode_history=events_decoder()), await run(MemoryStorage()))

    async def test_set_history_drop_and_large_events(self):
        from ag2.events import ModelRequest, TextInput

        st = self.storage()
        big = "x" * 1_700_000
        events = [ModelRequest([TextInput(big)]), ModelRequest([TextInput("small")])]
        await st.set_history("s", events)
        got = list(await st.get_history("s"))
        self.assertEqual(len(got), 2)
        self.assertEqual(got[0].data["parts"][0]["content"], big)  # an event of several parts, whole
        await st.set_history("s", events[1:])  # replaced as a whole
        self.assertEqual([e.data["parts"][0]["content"] for e in await st.get_history("s")], ["small"])
        await st.drop_history("s")
        self.assertEqual(list(await st.get_history("s")), [])
        self.assertEqual(list(await st.get_history("never")), [])
        await st.drop_history("never")  # nothing to drop is not an error

    async def test_resumed_in_a_fresh_process(self):
        root = "ag2-fresh/" + uuid.uuid4().hex
        script = textwrap.dedent(
            """
            import asyncio, os, sys
            sys.path.insert(0, sys.argv[1])
            from ag2 import Agent
            from ag2.stream import MemoryStream
            from ag2.testing import TrackingConfig, TestConfig
            from oliviadb import OliviaDbClient
            from oliviadb_ag2 import OliviaDBStorage, events_decoder
            c = OliviaDbClient(os.environ["OLIVIADB_SERVER_URL"], api_key=os.environ["OLIVIADB_API_KEY"])
            cfg = TrackingConfig(TestConfig("reply"))
            async def main():
                st = OliviaDBStorage(c, root=sys.argv[2].split("/"))
                stream = MemoryStream(st, id="t", decode_history=events_decoder())
                await Agent("a", config=cfg).ask(sys.argv[3], stream=stream)
                print(len(cfg.calls[0].messages))
            asyncio.run(main())
            """
        )
        src = os.path.join(os.path.dirname(__file__), "..", "src")
        outs = []
        for text in ("first", "second", "third"):
            r = subprocess.run(
                [sys.executable, "-W", "ignore", "-c", script, src, root, text],
                capture_output=True,
                text=True,
                timeout=180,
            )
            self.assertEqual(r.returncode, 0, r.stderr)
            outs.append(r.stdout.strip())
        self.assertEqual(outs, ["1", "3", "5"])  # each process saw the whole conversation so far


if __name__ == "__main__":
    unittest.main()
