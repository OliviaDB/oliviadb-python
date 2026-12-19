# SPDX-License-Identifier: Apache-2.0
"""The checkpointer operations of langgraph-checkpoint 4.4 on the synchronous path (the published
conformance suite runs the asynchronous one), what the suite does not reach (pruning of a
DeltaChannel's ancestors, the pieces of large values), and that the asynchronous path starts no
thread. Against a real oliviadb-server (OLIVIADB_SERVER_URL, OLIVIADB_API_KEY)."""

import asyncio
import os
import sys
import threading
import unittest
import uuid
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

URL = os.environ.get("OLIVIADB_SERVER_URL")


def saver(**kw):
    from oliviadb import OliviaDbClient
    from oliviadb_langgraph import OliviaDBSaver

    c = OliviaDbClient(URL, api_key=os.environ["OLIVIADB_API_KEY"])
    return OliviaDBSaver(c, root=("lgops", uuid.uuid4().hex), **kw)


def ckpt(i, values=None, versions=None):
    from langgraph.checkpoint.base import Checkpoint
    from langgraph.checkpoint.base.id import uuid6

    return Checkpoint(
        v=1,
        id=str(uuid6(clock_seq=-1)),
        ts="",
        channel_values=values or {},
        channel_versions=versions or {},
        versions_seen={},
        updated_channels=None,
    )


def put_chain(s, tid, n, run_ids=None, ns=""):
    cfgs = []
    parent = None
    for i in range(n):
        cfg = {"configurable": {"thread_id": tid, "checkpoint_ns": ns}}
        if parent:
            cfg["configurable"]["checkpoint_id"] = parent["configurable"]["checkpoint_id"]
        md = {"source": "loop", "step": i, "parents": {}}
        if run_ids:
            md["run_id"] = run_ids[i]
        parent = s.put(cfg, ckpt(i, {"step": i}, {"step": i + 1}), md, {"step": i + 1})
        cfgs.append(parent)
    return cfgs


def ids(s, tid, ns=None):
    cfg = {"configurable": {"thread_id": tid}}
    if ns is not None:
        cfg["configurable"]["checkpoint_ns"] = ns
    return [t.config["configurable"]["checkpoint_id"] for t in s.list(cfg)]


@unittest.skipUnless(URL, "OLIVIADB_SERVER_URL not set")
class SyncOps(unittest.TestCase):
    def test_delete_for_runs_removes_the_runs_checkpoints_and_writes(self):
        s = saver()
        tid = uuid.uuid4().hex
        a, b = uuid.uuid4().hex, uuid.uuid4().hex
        cfgs = put_chain(s, tid, 3, [a, b, b])
        s.put_writes(cfgs[1], [("ch", "v")], "t1")
        s.delete_for_runs([b])
        left = ids(s, tid)
        self.assertEqual(left, [cfgs[0]["configurable"]["checkpoint_id"]])
        self.assertIsNone(s.get_tuple(cfgs[1]))
        # the writes of the deleted checkpoint are gone with it
        self.assertEqual(s.c.state_list([*s.root, "writes", tid, "-", cfgs[1]["configurable"]["checkpoint_id"]]), [])
        s.delete_for_runs(["no-such-run"])

    def test_copy_thread_copies_the_whole_chain_and_the_writes(self):
        s = saver()
        src, dst = uuid.uuid4().hex, uuid.uuid4().hex
        cfgs = put_chain(s, src, 3)
        put_chain(s, src, 2, ns="child|1")
        s.put_writes(cfgs[2], [("ch", {"x": 1})], "t1")
        s.copy_thread(src, dst)
        self.assertEqual(ids(s, dst, ""), ids(s, src, ""))
        self.assertEqual(len(ids(s, dst, "child|1")), 2)
        cid = cfgs[2]["configurable"]["checkpoint_id"]
        t = s.get_tuple({"configurable": {"thread_id": dst, "checkpoint_ns": "", "checkpoint_id": cid}})
        self.assertEqual(t.pending_writes, [("t1", "ch", {"x": 1})])
        self.assertEqual(t.checkpoint["channel_values"], {"step": 2})
        self.assertEqual(len(ids(s, src)), 5)  # the source is untouched

    def test_prune_keep_latest_and_delete(self):
        s = saver()
        tid, other = uuid.uuid4().hex, uuid.uuid4().hex
        cfgs = put_chain(s, tid, 4)
        put_chain(s, other, 2)
        s.put_writes(cfgs[0], [("ch", 1)], "t1")
        s.put_writes(cfgs[3], [("ch", 2)], "t2")
        s.prune([tid], strategy="keep_latest")
        self.assertEqual(ids(s, tid), [cfgs[3]["configurable"]["checkpoint_id"]])
        self.assertEqual(len(ids(s, other)), 2)
        t = s.get_tuple({"configurable": {"thread_id": tid}})
        self.assertEqual(t.pending_writes, [("t2", "ch", 2)])
        self.assertEqual(t.checkpoint["channel_values"], {"step": 3})
        # the values of the dropped checkpoints and the writes of the dropped ones are gone
        blobs = [i["key"] for i in s.c.state_list([*s.root, "blobs", tid, "-"], limit=100)]
        self.assertEqual(len(blobs), 1)
        s.prune([tid], strategy="delete")
        self.assertEqual(ids(s, tid), [])
        self.assertEqual(s.c.state_list([*s.root, "blobs", tid, "-"]), [])
        with self.assertRaises(ValueError):
            s.prune([tid], strategy="keep_oldest")

    def test_prune_keeps_the_ancestors_a_delta_channel_is_rebuilt_from(self):
        from langgraph.checkpoint.serde.types import _DeltaSnapshot

        s = saver()
        tid = uuid.uuid4().hex
        parent, cfgs = None, []
        for step in range(5):
            cfg = {"configurable": {"thread_id": tid, "checkpoint_ns": ""}}
            if parent:
                cfg["configurable"]["checkpoint_id"] = parent["configurable"]["checkpoint_id"]
            snap = step == 1
            vals = {"messages": _DeltaSnapshot(["m1"])} if snap else {}
            new = {"messages": step + 1}
            md = {
                "source": "loop",
                "step": step,
                "parents": {},
                "counters_since_delta_snapshot": {"messages": [step, step]},
            }
            parent = s.put(cfg, ckpt(step, vals, {"messages": step + 1}), md, new)
            cfgs.append(parent)
            if not snap:
                s.put_writes(parent, [("messages", f"w{step}")], f"task{step}")
        before = s.get_delta_channel_history(config=cfgs[4], channels=["messages"])["messages"]
        self.assertEqual(before["seed"], _DeltaSnapshot(["m1"]))
        self.assertEqual([w[2] for w in before["writes"]], ["w2", "w3"])
        s.prune([tid], strategy="keep_latest")
        # checkpoints 1 (the snapshot) to 4 stay; 0 goes
        self.assertEqual(ids(s, tid), [c["configurable"]["checkpoint_id"] for c in reversed(cfgs[1:])])
        after = s.get_delta_channel_history(config=cfgs[4], channels=["messages"])["messages"]
        self.assertEqual(after, before)

    def test_values_in_pieces_survive_copy_and_prune(self):
        s = saver()
        s.chunk = 64
        tid, dst = uuid.uuid4().hex, uuid.uuid4().hex
        cfgs = []
        parent = None
        for i in range(3):
            cfg = {"configurable": {"thread_id": tid, "checkpoint_ns": ""}}
            if parent:
                cfg["configurable"]["checkpoint_id"] = parent["configurable"]["checkpoint_id"]
            v = {"i": i, "text": "x" * 500}
            parent = s.put(
                cfg, ckpt(i, {"big": v}, {"big": i + 1}), {"source": "loop", "step": i, "parents": {}}, {"big": i + 1}
            )
            cfgs.append(parent)
        s.copy_thread(tid, dst)
        self.assertEqual(s.get_tuple({"configurable": {"thread_id": dst}}).checkpoint["channel_values"]["big"]["i"], 2)
        n_before = len(s.c.state_list([*s.root, "parts", tid, "-"], limit=500))
        s.prune([tid])
        n_after = len(s.c.state_list([*s.root, "parts", tid, "-"], limit=500))
        self.assertLess(n_after, n_before)
        t = s.get_tuple({"configurable": {"thread_id": tid}})
        self.assertEqual(t.checkpoint["channel_values"]["big"], {"i": 2, "text": "x" * 500})


@unittest.skipUnless(URL, "OLIVIADB_SERVER_URL not set")
class ThreadIdChecks(unittest.TestCase):
    """get_tuple, list and put refuse a thread id the server could not keep (#431); so do the operations that take
    thread ids directly: an empty one would reach the namespace of every thread."""

    BAD = ("", "a\x00b", "a\x01b")

    def test_delete_copy_and_prune_refuse_bad_thread_ids(self):
        s = saver()
        good = uuid.uuid4().hex
        put_chain(s, good, 1)
        for bad in self.BAD:
            with self.assertRaisesRegex(ValueError, "thread_id must be a non-empty string"):
                s.delete_thread(bad)
            with self.assertRaisesRegex(ValueError, "thread_id must be a non-empty string"):
                s.copy_thread(bad, good)
            with self.assertRaisesRegex(ValueError, "thread_id must be a non-empty string"):
                s.copy_thread(good, bad)
            for strategy in ("keep_latest", "delete"):
                with self.assertRaisesRegex(ValueError, "thread_id must be a non-empty string"):
                    s.prune([good, bad], strategy=strategy)
            with self.assertRaisesRegex(ValueError, "thread_id must be a non-empty string"):
                asyncio.run(s.adelete_thread(bad))
        self.assertEqual(len(ids(s, good)), 1)  # nothing was deleted on the way


class Transcripts(unittest.TestCase):
    def test_write_read_fork_and_conflicts(self):
        from langgraph.checkpoint.base import TranscriptConflictError
        from langgraph.checkpoint.serde.types import _TranscriptEntry, _TranscriptRef, _TranscriptWrite

        s = saver()
        tid = uuid.uuid4().hex
        cfg = {"configurable": {"thread_id": tid, "checkpoint_ns": ""}}
        w1 = _TranscriptWrite("T", 0, 2, [_TranscriptEntry(1, "m1", {"a": 1}), _TranscriptEntry(2, "m2", {"a": 2})])
        c1 = ckpt(0, {"msgs": w1}, {"msgs": 1})
        r1 = s.put(cfg, c1, {"source": "loop", "step": 0, "parents": {}}, {"msgs": 1})
        got = s.get_tuple(r1).checkpoint["channel_values"]["msgs"]
        self.assertEqual(got, _TranscriptRef("T", 2))
        tr = s.get_transcript(config=r1, ref=got)
        self.assertEqual(
            [(e.seq, e.message_id, e.value) for e in tr.entries], [(1, "m1", {"a": 1}), (2, "m2", {"a": 2})]
        )
        self.assertFalse(tr.has_later_entries)
        # append after the parent's head
        w2 = _TranscriptWrite("T", 2, 3, [_TranscriptEntry(3, "m3", "c")])
        r2 = s.put(r1, ckpt(1, {"msgs": w2}, {"msgs": 2}), {"source": "loop", "step": 1, "parents": {}}, {"msgs": 2})
        # the older head now has later entries; a fork shares the prefix
        old = s.get_transcript(config=r1, ref=_TranscriptRef("T", 2))
        self.assertTrue(old.has_later_entries)
        wf = _TranscriptWrite("F", 2, 3, [_TranscriptEntry(3, "m3b", "d")], "T", 2)
        rf = s.put(r1, ckpt(2, {"msgs": wf}, {"msgs": 3}), {"source": "update", "step": 2, "parents": {}}, {"msgs": 3})
        tf = s.get_transcript(config=rf, ref=_TranscriptRef("F", 3))
        self.assertEqual([e.message_id for e in tf.entries], ["m1", "m2", "m3b"])
        # an entry at a seq the transcript holds, a base that is not the parent's head
        with self.assertRaises(TranscriptConflictError):
            s.put(
                r1,
                ckpt(3, {"msgs": _TranscriptWrite("T", 2, 3, [_TranscriptEntry(3, "zz", 0)])}, {"msgs": 4}),
                {"source": "loop", "step": 3, "parents": {}},
                {"msgs": 4},
            )
        with self.assertRaises(ValueError):
            s.put(
                r2,
                ckpt(
                    4,
                    {"msgs": _TranscriptWrite("T", 2, 4, [_TranscriptEntry(3, "a", 0), _TranscriptEntry(4, "b", 0)])},
                    {"msgs": 5},
                ),
                {"source": "loop", "step": 4, "parents": {}},
                {"msgs": 5},
            )
        with self.assertRaises(ValueError):
            s.get_transcript(config=r2, ref=_TranscriptRef("T", 9))
        # delete_thread removes the entries
        s.delete_thread(tid)
        self.assertEqual(s.c.state_namespaces(prefix=[*s.root, "te", tid]), [])


@unittest.skipUnless(URL, "OLIVIADB_SERVER_URL not set")
class AsyncPath(unittest.TestCase):
    def test_no_thread_is_started_and_calls_overlap(self):
        s = saver()
        tid = uuid.uuid4().hex

        async def go():
            with mock.patch("asyncio.to_thread", side_effect=AssertionError("to_thread")):
                cfg = {"configurable": {"thread_id": tid, "checkpoint_ns": ""}}
                n0 = threading.active_count()
                r = await s.aput(
                    cfg, ckpt(0, {"a": 1}, {"a": 1}), {"source": "loop", "step": 0, "parents": {}}, {"a": 1}
                )
                await s.aput_writes(r, [("a", 2)], "t")
                # a hundred reads in flight at once on one event loop, no worker threads
                ts = await asyncio.gather(*[s.aget_tuple(r) for _ in range(100)])
                self.assertTrue(all(t.pending_writes == [("t", "a", 2)] for t in ts))
                # No thread per call: the only threads are asyncio's default executor, which resolves
                # host names (at most min(32, cpus + 4) workers), not one per request (that would be 100).
                self.assertLessEqual(threading.active_count(), n0 + 32)
                self.assertEqual(len([t async for t in s.alist({"configurable": {"thread_id": tid}})]), 1)
                await s.aprune([tid])
                await s.adelete_for_runs(["x"])
                await s.acopy_thread(tid, tid + "c")
                await s.adelete_thread(tid)
                self.assertIsNone(await s.aget_tuple({"configurable": {"thread_id": tid}}))

        asyncio.run(go())

    def test_async_and_sync_agree_on_the_data(self):
        s = saver()
        tid = uuid.uuid4().hex
        cfg = {"configurable": {"thread_id": tid, "checkpoint_ns": ""}}
        r = asyncio.run(
            s.aput(cfg, ckpt(0, {"a": 7}, {"a": 1}), {"source": "loop", "step": 0, "parents": {}}, {"a": 1})
        )
        self.assertEqual(s.get_tuple(r).checkpoint["channel_values"], {"a": 7})

    def test_sync_methods_work_inside_a_running_loop(self):
        s = saver()
        tid = uuid.uuid4().hex

        async def go():
            put_chain(s, tid, 2)
            self.assertEqual(len(ids(s, tid)), 2)

        asyncio.run(go())


if __name__ == "__main__":
    unittest.main()
