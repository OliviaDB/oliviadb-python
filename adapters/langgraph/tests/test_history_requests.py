# SPDX-License-Identifier: Apache-2.0
"""Requests the checkpointer sends to read a thread's history and to write a step
(OliviaDB/oliviadb#430). The stand-in is a dict behind the state routes (list pages with cursors,
get_many, prefix search, compare-and-set put), so the counts are what the adapter sends, not what
any server does. Before this change a history of N checkpoints with C channels took about N * 5
requests; now the checkpoints come in pages, the blobs of fifty checkpoints in one get_many per 100
distinct keys, and the pending writes in one prefix listing."""

import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from test_get_many_requests import problem


class FakeServer:
    def __init__(self):
        self.docs = {}  # (namespace tuple, key) -> value
        self.version = {}
        self.calls = []

    def count(self, path):
        return self.calls.count(path)

    def _item(self, ns, k):
        return {"namespace": list(ns), "key": k, "value": self.docs[ns, k], "version": self.version[ns, k]}

    def _page(self, entries, body, limit_key="limit"):
        after = body.get("after")
        if after is not None:
            entries = (
                [e for e in entries if e[0] > after]
                if not body.get("reverse")
                else [e for e in entries if e[0] < after]
            )
        limit = body.get(limit_key, 100)
        page = entries[:limit]
        nxt = page[-1][0] if len(entries) > limit else None
        return page, nxt

    def _post(self, path, body):
        self.calls.append(path)
        ns = tuple(body.get("namespace", []))
        if path == "/v1/state/put":
            key = (ns, body["key"])
            if body.get("expected_version") == 0 and key in self.docs:
                raise problem(409)
            self.docs[key] = body["value"]
            self.version[key] = self.version.get(key, 0) + 1
            return {"revision": self.version[key], "version": self.version[key]}
        if path == "/v1/state/get":
            if (ns, body["key"]) not in self.docs:
                raise problem(404)
            return self._item(ns, body["key"])
        if path == "/v1/state/get_many":
            assert 1 <= len(body["keys"]) <= 100, body
            return {"items": [self._item(ns, k) if (ns, k) in self.docs else None for k in body["keys"]]}
        if path == "/v1/state/list":
            keys = sorted(k for (n, k) in self.docs if n == ns)
            if body.get("reverse"):
                keys.reverse()
            page, nxt = self._page([(k,) for k in keys], body)
            return {"items": [self._item(ns, k) for (k,) in page], "next": nxt}
        if path == "/v1/state/search":
            pre = tuple(body["namespace_prefix"])
            entries = sorted((n, k) for (n, k) in self.docs if n[: len(pre)] == pre)
            flat = [(f"{'/'.join(n)}\x00{k}", n, k) for n, k in entries]
            page, nxt = self._page(flat, body)
            return {"items": [self._item(n, k) for _, n, k in page], "next": nxt}
        if path == "/v1/state/namespaces":
            pre = body.get("prefix") or []
            out = sorted(
                {
                    n[: body["max_depth"]] if body.get("max_depth") else n
                    for (n, _) in self.docs
                    if list(n[: len(pre)]) == pre
                }
            )
            return {"namespaces": [list(n) for n in out], "next": None}
        raise AssertionError(path)


def run_steps(srv, steps, channels):
    """A thread of `steps` checkpoints, each changing one of `channels` channels (the others keep
    the version they had), with one pending write on each."""
    from langgraph.checkpoint.base import empty_checkpoint
    from oliviadb_langgraph import OliviaDBSaver

    s = OliviaDBSaver(srv, root=("t",))
    cfg = {"configurable": {"thread_id": "th", "checkpoint_ns": ""}}
    versions = {f"c{i}": f"{1:032}.0" for i in range(channels)}
    marks = []
    for n in range(steps):
        ck = empty_checkpoint()
        ch = f"c{n % channels}"
        versions = {**versions, ch: f"{n + 2:032}.0"}
        ck["channel_versions"] = dict(versions)
        ck["channel_values"] = {c: f"{c}-{v}" for c, v in versions.items()}
        before = len(srv.calls)
        cfg = s.put(cfg, ck, {"source": "loop", "step": n, "parents": {}}, {ch: versions[ch]} if n else dict(versions))
        s.put_writes(cfg, [("c0", f"w{n}")], f"task{n}")
        marks.append(len(srv.calls) - before)
    return s, cfg, marks


class History(unittest.TestCase):
    N, C = 120, 4

    def test_history_requests_do_not_grow_with_checkpoints_times_channels(self):
        srv = FakeServer()
        s, _cfg, _ = run_steps(srv, self.N, self.C)
        srv.calls.clear()
        got = list(s.list({"configurable": {"thread_id": "th", "checkpoint_ns": ""}}))
        self.assertEqual(len(got), self.N)
        # Newest first, complete, each with its channel values and its one pending write.
        self.assertEqual([t.checkpoint["id"] for t in got], sorted((t.checkpoint["id"] for t in got), reverse=True))
        for t in got:
            self.assertEqual(len(t.checkpoint["channel_values"]), self.C)
            self.assertEqual(len(t.pending_writes), 1)
        # 120 checkpoints, 4 channels: 4 + 119 distinct blobs (a blob is stored once per version).
        # 1 listing of the checkpoints, 3 get_many pages per 50 checkpoints at most, 1 search.
        self.assertEqual(srv.count("/v1/state/get"), 0)
        self.assertEqual(srv.count("/v1/state/search"), 1)
        self.assertLessEqual(len(srv.calls), 12, srv.calls)
        print(f"history of {self.N} checkpoints, {self.C} channels: {len(srv.calls)} requests")

    def test_a_limited_listing_reads_one_page_and_the_writes_per_checkpoint(self):
        srv = FakeServer()
        s, _, _ = run_steps(srv, self.N, self.C)
        srv.calls.clear()
        got = list(s.list({"configurable": {"thread_id": "th", "checkpoint_ns": ""}}, limit=10))
        self.assertEqual(len(got), 10)
        self.assertEqual(srv.count("/v1/state/list"), 1 + 10)  # the page, then each checkpoint's writes
        self.assertEqual(srv.count("/v1/state/search"), 0)
        self.assertLessEqual(srv.count("/v1/state/get_many"), 1, srv.calls)
        print(f"list(limit=10): {len(srv.calls)} requests")

    def test_filter_and_before_still_apply(self):
        srv = FakeServer()
        s, _, _ = run_steps(srv, 30, 2)
        cfg = {"configurable": {"thread_id": "th", "checkpoint_ns": ""}}
        every = list(s.list(cfg))
        self.assertEqual(len(every), 30)
        before = every[10].config
        older = list(s.list(cfg, before=before))
        self.assertEqual([t.checkpoint["id"] for t in older], [t.checkpoint["id"] for t in every[11:]])
        evens = list(s.list(cfg, filter={"step": 4}))
        self.assertEqual([t.metadata["step"] for t in evens], [4])

    def test_before_with_a_limit_does_not_read_the_newer_checkpoints(self):
        """The owner's re-check of 430: `list(before=X, limit=1)` cost one request per checkpoint
        newer than X; the listing now starts at X, so the cost does not depend on where X is."""
        srv = FakeServer()
        s, _, _ = run_steps(srv, self.N, self.C)
        cfg = {"configurable": {"thread_id": "th", "checkpoint_ns": ""}}
        every = list(s.list(cfg))
        costs = []
        for i in (1, 60, 119):
            srv.calls.clear()
            got = list(s.list(cfg, before=every[i].config, limit=1))
            self.assertEqual([t.checkpoint["id"] for t in got], [every[i + 1].checkpoint["id"]] if i < 119 else [])
            costs.append(len(srv.calls))
        self.assertLessEqual(max(costs), 6, costs)
        self.assertEqual(costs[0], costs[1], costs)
        print(f"list(before=..., limit=1) at three depths: {costs} requests")

    def test_step_write_requests(self):
        srv = FakeServer()
        _, _, marks = run_steps(srv, 20, 4)
        # One put per changed channel and one for the checkpoint, one put for the pending write:
        # no read before it. The server has no multi-document put, so this is the floor of the
        # routes that exist (see CHANGELOG).
        self.assertEqual(marks[5], 1 + 1 + 1, marks)
        print(f"one step: {marks[5]} requests")

    def test_filtered_listing_on_long_thread_does_not_scan_all_writes_or_single_pages(self):
        """OliviaDB/oliviadb#883: on a 1,000-step thread, `list(cfg, filter={'step': 500})` must
        not pull every pending write of the thread via state_search (matching 0.6.0's <= 5
        requests), and `list(cfg, filter={'step': 500}, limit=1)` must not read one checkpoint
        per page; results must equal MemorySaver."""
        from langgraph.checkpoint.base import empty_checkpoint
        from langgraph.checkpoint.memory import MemorySaver
        from oliviadb_langgraph import OliviaDBSaver

        srv = FakeServer()
        s = OliviaDBSaver(srv, root=("t",))
        ref = MemorySaver()
        cfg_s = {"configurable": {"thread_id": "th", "checkpoint_ns": ""}}
        cfg_r = {"configurable": {"thread_id": "th", "checkpoint_ns": ""}}
        versions = {f"c{i}": f"{1:032}.0" for i in range(4)}
        for n in range(1002):
            ck = empty_checkpoint()
            ch = f"c{n % 4}"
            versions = {**versions, ch: f"{n + 2:032}.0"}
            ck["channel_versions"] = dict(versions)
            ck["channel_values"] = {k: f"{k}-{v}" for k, v in versions.items()}
            md = {"source": "loop", "step": n, "parents": {}}
            nv = {ch: versions[ch]} if n else dict(versions)
            cfg_s = s.put(cfg_s, ck, md, nv)
            cfg_r = ref.put(cfg_r, ck, md, nv)
            ws = [("c0", f"w{n}"), ("c1", n), ("c2", n * 2)]
            s.put_writes(cfg_s, ws, f"task{n}")
            ref.put_writes(cfg_r, ws, f"task{n}")

        def plain(tuples):
            return [(t.config, t.checkpoint, t.metadata, t.parent_config, t.pending_writes) for t in tuples]

        # Without checkpoint_ns and without limit (the exact #883 call): 1 namespaces + 2 list
        # pages + 1 get_many + 1 writes list = 5 requests (0.6.5 sent 8 via 4 state_search pages).
        srv.calls.clear()
        got = list(s.list({"configurable": {"thread_id": "th"}}, filter={"step": 500}))
        want = list(ref.list({"configurable": {"thread_id": "th"}}, filter={"step": 500}))
        self.assertEqual(plain(got), plain(want))
        self.assertEqual(srv.count("/v1/state/search"), 0, srv.calls)
        self.assertLessEqual(len(srv.calls), 5, srv.calls)

        # With checkpoint_ns and without limit: 2 list pages + 1 get_many + 1 writes list = 4.
        srv.calls.clear()
        got_ns = list(s.list({"configurable": {"thread_id": "th", "checkpoint_ns": ""}}, filter={"step": 500}))
        want_ns = list(ref.list({"configurable": {"thread_id": "th", "checkpoint_ns": ""}}, filter={"step": 500}))
        self.assertEqual(plain(got_ns), plain(want_ns))
        self.assertLessEqual(len(srv.calls), 4, srv.calls)

        # With filter AND limit=1: must use full checkpoint pages, not limit=1 pages (was 504).
        srv.calls.clear()
        got_lim = list(
            s.list({"configurable": {"thread_id": "th", "checkpoint_ns": ""}}, filter={"step": 500}, limit=1)
        )
        want_lim = list(
            ref.list({"configurable": {"thread_id": "th", "checkpoint_ns": ""}}, filter={"step": 500}, limit=1)
        )
        self.assertEqual(plain(got_lim), plain(want_lim))
        self.assertLessEqual(len(srv.calls), 4, srv.calls)

        # A filter that matches the whole thread still uses the batched search for writes.
        srv.calls.clear()
        got_all = list(s.list({"configurable": {"thread_id": "th", "checkpoint_ns": ""}}, filter={"source": "loop"}))
        self.assertEqual(len(got_all), 1002)
        self.assertEqual(srv.count("/v1/state/search"), 4, srv.calls)
        self.assertEqual(srv.count("/v1/state/list"), 2, srv.calls)


@unittest.skipUnless(
    os.environ.get("OLIVIADB_SERVER_URL"), "needs a live server (OLIVIADB_SERVER_URL, OLIVIADB_API_KEY)"
)
class LiveServer(unittest.TestCase):
    """The batched reads on a real server: the prefix listing of the writes reaches documents stored
    without an index, and the pages and cursors are the server's own."""

    def test_history_equals_one_get_tuple_per_checkpoint(self):
        import uuid

        from oliviadb import OliviaDbClient
        from oliviadb_langgraph import OliviaDBSaver

        c = OliviaDbClient(os.environ["OLIVIADB_SERVER_URL"], api_key=os.environ["OLIVIADB_API_KEY"])
        counted = []
        post = c._post

        def counting(path, body):
            counted.append(path)
            return post(path, body)

        c._post = counting
        saver = OliviaDBSaver(c, root=("lghist", uuid.uuid4().hex))
        cfg = {"configurable": {"thread_id": "th", "checkpoint_ns": ""}}
        from langgraph.checkpoint.base import empty_checkpoint

        versions = {f"c{i}": f"{1:032}.0" for i in range(3)}
        for n in range(25):
            ck = empty_checkpoint()
            ch = f"c{n % 3}"
            versions = {**versions, ch: f"{n + 2:032}.0"}
            ck["channel_versions"] = dict(versions)
            ck["channel_values"] = {k: f"{k}-{v}" for k, v in versions.items()}
            cfg = saver.put(cfg, ck, {"source": "loop", "step": n, "parents": {}}, {ch: versions[ch]})
            if n % 2:
                saver.put_writes(cfg, [("c0", f"w{n}"), ("c1", n)], f"task{n}")
        base = {"configurable": {"thread_id": "th", "checkpoint_ns": ""}}
        counted.clear()
        got = list(saver.list(base))
        requests = len(counted)
        self.assertEqual(len(got), 25)
        for t in got:
            one = saver.get_tuple(t.config)
            self.assertEqual(t.checkpoint, one.checkpoint)
            self.assertEqual(t.pending_writes, one.pending_writes)
            self.assertEqual(t.metadata, one.metadata)
        self.assertEqual(sum(1 for t in got if t.pending_writes), 12)
        self.assertLessEqual(requests, 8, counted)
        print(f"live: history of 25 checkpoints: {requests} requests")
        saver.delete_thread("th")


if __name__ == "__main__":
    unittest.main()
