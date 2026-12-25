# SPDX-License-Identifier: Apache-2.0
"""Against a real oliviadb-server (OLIVIADB_SERVER_URL, OLIVIADB_API_KEY): the chat store's operations
(as llama-index-core's SQL chat store defines them), and Memory with the OliviaDB block: old
messages flushed to OliviaDB come back through recall, and a new Memory object continues the
session."""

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


def msg(role, text):
    from llama_index.core.base.llms.types import ChatMessage

    return ChatMessage(role=role, content=text)


@unittest.skipUnless(URL, "OLIVIADB_SERVER_URL not set")
class ChatStore(unittest.TestCase):
    def test_operations(self):
        from llama_index.core.storage.chat_store.base_db import MessageStatus
        from oliviadb_llamaindex import OliviaDBChatStore

        s = OliviaDBChatStore(client(), root=("li-test", uuid.uuid4().hex))

        async def go():
            await s.add_messages("k", [msg("user", f"m{i}") for i in range(5)])
            self.assertEqual(await s.count_messages("k"), 5)
            self.assertEqual([m.content for m in await s.get_messages("k", limit=2, offset=1)], ["m1", "m2"])
            self.assertEqual([m.content for m in await s.archive_oldest_messages("k", 2)], ["m0", "m1"])
            self.assertEqual(await s.count_messages("k"), 3)
            self.assertEqual(await s.count_messages("k", status=MessageStatus.ARCHIVED), 2)
            self.assertEqual(len(await s.get_messages("k", status=None)), 5)
            self.assertEqual([m.content for m in await s.delete_oldest_messages("k", 1)], ["m2"])
            self.assertEqual((await s.delete_message("k", 0)).content, "m0")
            await s.delete_messages("k", status=MessageStatus.ARCHIVED)
            self.assertEqual([m.content for m in await s.get_messages("k", status=None)], ["m3", "m4"])
            await s.set_messages("j", [msg("user", "x")])
            self.assertEqual(sorted(await s.get_keys()), ["j", "k"])
            await s.delete_messages("k")
            self.assertEqual(await s.get_messages("k", status=None), [])

        asyncio.run(go())

    def test_stores_under_nested_roots_stay_apart(self):
        # Refs OliviaDB/oliviadb#397: keys are listed one level below the root, and deleting a
        # key's messages never reaches a store whose root is nested under this one.
        from oliviadb_llamaindex import OliviaDBChatStore

        base = ("li-test", uuid.uuid4().hex)
        a = OliviaDBChatStore(client(), root=base)
        b = OliviaDBChatStore(client(), root=(*base, "x"))

        async def go():
            await b.add_message("session-of-b", msg("user", "hi"))
            await a.add_message("a", msg("user", "hi"))
            self.assertEqual(await a.get_keys(), ["a"])
            await a.add_message("x", msg("user", "outer"))
            await a.delete_messages("x")
            self.assertEqual(await b.count_messages("session-of-b"), 1)
            await a.set_messages("x", [msg("user", "again")])
            self.assertEqual(await b.count_messages("session-of-b"), 1)

        asyncio.run(go())

    def test_more_than_a_page_of_keys_and_messages(self):
        # More than one page of the server (at most 1000 a page, spec server-limits.md 9): every
        # key and message comes back once, through the server's cursors.
        from oliviadb_llamaindex import OliviaDBChatStore

        s = OliviaDBChatStore(client(), root=("li-many", uuid.uuid4().hex))
        n = 2500

        async def go():
            await s.add_messages("big", [msg("user", f"m{i}") for i in range(n)])
            for i in range(1, 1100):
                await s.add_message(f"k{i:04}", msg("user", "x"))
            got = await s.get_messages("big")
            self.assertEqual([m.content for m in got], [f"m{i}" for i in range(n)])
            self.assertEqual(sorted(await s.get_keys()), sorted(["big", *(f"k{i:04}" for i in range(1, 1100))]))

        asyncio.run(go())

    def test_empty_key(self):
        # Refs OliviaDB/oliviadb#397: SQLAlchemyChatStore accepts "" as a key.
        from oliviadb_llamaindex import OliviaDBChatStore

        s = OliviaDBChatStore(client(), root=("li-empty", uuid.uuid4().hex))

        async def go():
            await s.add_message("", msg("user", "e"))
            await s.add_message("~", msg("user", "t"))
            await s.add_message("~~", msg("user", "tt"))
            self.assertEqual([m.content for m in await s.get_messages("")], ["e"])
            self.assertEqual([m.content for m in await s.get_messages("~")], ["t"])
            self.assertEqual(sorted(await s.get_keys()), ["", "~", "~~"])

        asyncio.run(go())

    def test_messages_written_by_0_5_5_under_a_key_that_begins_with_a_tilde_are_read(self):
        # Refs OliviaDB/oliviadb#537: get_keys() listed "~legacy" while get_messages() of it gave [].
        from oliviadb_llamaindex import OliviaDBChatStore

        c = client()
        root = ("li-up", uuid.uuid4().hex)
        for text in ("a", "b"):  # what 0.5.5 wrote
            c.state_append(
                [*root, "~legacy"], {"status": "active", "message": msg("user", text).model_dump(mode="json")}
            )
        s = OliviaDBChatStore(c, root=root)

        async def go():
            keys = await s.get_keys()
            self.assertEqual(keys, ["~legacy"])
            self.assertEqual([m.content for m in await s.get_messages("~legacy")], ["a", "b"])
            await s.add_message("~legacy", msg("user", "c"))
            self.assertEqual([m.content for m in await s.get_messages("~legacy")], ["a", "b", "c"])
            self.assertEqual(await s.get_keys(), ["~legacy"])

        asyncio.run(go())


@unittest.skipUnless(URL, "OLIVIADB_SERVER_URL not set")
class MemoryWithOliviaDB(unittest.TestCase):
    def test_flush_to_long_term_and_recall(self):
        from assistant import memory

        root = ("li-ex", uuid.uuid4().hex)
        thread = "t-" + uuid.uuid4().hex

        async def go():
            m = memory(client(), "u1", root, thread)
            for t in [
                "My favourite composer is Arvo Part.",
                "I play the cello on Sundays.",
                "We met at the conservatory in Tallinn.",
                "Tell me what you know about my music.",
            ]:
                await m.aput(msg("user", t))
            out = await m.aget()
            from oliviadb_llamaindex import OliviaDBChatStore

            active = [x.content for x in await OliviaDBChatStore(client(), root=root).get_messages("u1")]
            self.assertNotIn("My favourite composer is Arvo Part.", active)  # flushed out of short-term memory
            # A new Memory object (a restarted process) continues the session.
            m2 = memory(client(), "u1", root, thread)
            out2 = await m2.aget()
            return out, out2

        out, out2 = asyncio.run(go())
        text = "\n".join(str(x.content) for x in out)
        self.assertIn("Arvo Part", text)  # flushed to OliviaDB, recalled into the memory block
        self.assertIn("Tell me what you know about my music.", text)  # still short-term
        self.assertEqual(
            [str(x.content) for x in out if x.role.value == "user"][-1:],
            [str(x.content) for x in out2 if x.role.value == "user"][-1:],
        )


@unittest.skipUnless(URL, "OLIVIADB_SERVER_URL not set")
class ThreadOnly(unittest.TestCase):
    def test_another_threads_episode_is_not_recalled(self):
        # OliviaDB/oliviadb#399: recall with a thread alone only favours it.
        from oliviadb_llamaindex import OliviaDBMemoryBlock

        c = client()
        try:  # a server older than 0.6.0 ignores thread_only; the new one refuses it without a thread
            c.recall("probe", thread_only=True)
            self.skipTest("the server does not know recall thread_only (before 0.6.0)")
        except Exception as e:
            if isinstance(e, unittest.SkipTest):
                raise
        word = "quokka" + uuid.uuid4().hex[:8]
        a, b = "a-" + uuid.uuid4().hex, "b-" + uuid.uuid4().hex
        c.remember(a, f"The secret pet is {word}.", uuid.uuid4().hex)
        c.remember(b, "Something unrelated about tea.", uuid.uuid4().hex)
        ask = [msg("user", f"What is {word}?")]
        loose = OliviaDBMemoryBlock(client=c, thread=b, thread_only=False)
        self.assertIn(word, asyncio.run(loose._aget(ask)))
        # A thread given: only it, unless asked otherwise.
        strict = OliviaDBMemoryBlock(client=c, thread=b)
        self.assertIn("<memory-data>", asyncio.run(loose._aget(ask)))  # recalled text is marked as data
        self.assertNotIn(word, asyncio.run(strict._aget(ask)))
        # No thread given: the block has none of its own to keep to.
        self.assertIn(word, asyncio.run(OliviaDBMemoryBlock(client=c)._aget(ask)))


class StepIds(unittest.TestCase):
    """OliviaDB/oliviadb#539: the same text flushed in two turns is two episodes (two step ids), as
    the server records one episode per step id. No server is needed: the client is a recorder."""

    def test_the_same_text_in_two_flushes_has_two_step_ids(self):
        from oliviadb_llamaindex import OliviaDBMemoryBlock

        class Rec:
            def __init__(self):
                self.calls = []

            def remember(self, thread, text, step):
                self.calls.append((thread, text, step))

        rec = Rec()
        block = OliviaDBMemoryBlock(client=rec, thread="t1")
        asyncio.run(block._aput([msg("user", "yes")]))
        asyncio.run(block._aput([msg("user", "yes")]))
        self.assertEqual(len(rec.calls), 2)
        self.assertNotEqual(rec.calls[0][2], rec.calls[1][2])
        self.assertEqual(len(rec.calls[0][2]), 32)


if __name__ == "__main__":
    unittest.main()
