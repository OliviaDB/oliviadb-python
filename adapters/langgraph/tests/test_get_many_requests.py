# SPDX-License-Identifier: Apache-2.0
"""Requests the checkpointer sends to read one checkpoint (OliviaDB/oliviadb#430): the blobs of all its
channels are read with one /v1/state/get_many; a server without that route is read key by key, and the
refusal is paid once per client. The stand-in below is a dict behind the state routes, so the counts
are what the adapter sends, not what any server does."""

import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))


def problem(status):
    from oliviadb import OliviaDbError

    return OliviaDbError.of(status, {"type": "about:blank", "title": "x", "detail": "x", "retryable": False})


class FakeServer:
    """The state routes over a dict; ``many`` turns /v1/state/get_many on (else 404, as an older server)."""

    def __init__(self, many=True):
        self.docs = {}
        self.many = many
        self.calls = []

    def _post(self, path, body):
        self.calls.append(path)
        ns = tuple(body.get("namespace", []))
        if path == "/v1/state/put":
            self.docs[ns, body["key"]] = body["value"]
            return {"version": 1}
        item = lambda k: {"namespace": list(ns), "key": k, "value": self.docs[ns, k], "version": 1}  # noqa: E731
        if path == "/v1/state/get":
            if (ns, body["key"]) not in self.docs:
                raise problem(404)
            return item(body["key"])
        if path == "/v1/state/get_many":
            if not self.many:
                raise problem(404)
            assert 1 <= len(body["keys"]) <= 100, body
            return {"items": [item(k) if (ns, k) in self.docs else None for k in body["keys"]]}
        if path == "/v1/state/list":
            keys = sorted(k for (n, k) in self.docs if n == ns)
            if body.get("reverse"):
                keys.reverse()
            return {"items": [item(k) for k in keys[: body.get("limit", 100)]], "next": None}
        raise AssertionError(path)

    def count(self, path):
        return self.calls.count(path)


def saver_with(server, channels):
    from langgraph.checkpoint.base import empty_checkpoint
    from oliviadb_langgraph import OliviaDBSaver

    s = OliviaDBSaver(server, root=("t",))
    ck = empty_checkpoint()
    ck["channel_values"] = {f"c{i}": f"v{i}" for i in range(channels)}
    ck["channel_versions"] = {f"c{i}": f"{i + 1:032}.0" for i in range(channels)}
    cfg = {"configurable": {"thread_id": "th", "checkpoint_ns": ""}}
    s.put(cfg, ck, {"source": "input", "step": 0, "parents": {}}, ck["channel_versions"])
    return s, cfg, ck


class ReadOneCheckpoint(unittest.TestCase):
    def test_all_channels_in_one_request(self):
        srv = FakeServer()
        s, cfg, ck = saver_with(srv, 12)
        srv.calls.clear()
        tup = s.get_tuple(cfg)
        self.assertEqual(tup.checkpoint["channel_values"], ck["channel_values"])
        self.assertEqual(srv.count("/v1/state/get_many"), 1)
        # Not one get per channel: the newest checkpoint is found by one listing, the writes by another.
        self.assertEqual(srv.count("/v1/state/get"), 0)
        self.assertLessEqual(len(srv.calls), 3, srv.calls)

    def test_request_count_does_not_grow_with_channels(self):
        counts = []
        for n in (2, 40):
            srv = FakeServer()
            s, cfg, _ = saver_with(srv, n)
            srv.calls.clear()
            s.get_tuple(cfg)
            counts.append(len(srv.calls))
        self.assertEqual(counts[0], counts[1], counts)

    def test_server_without_the_route_is_read_key_by_key_and_remembered(self):
        srv = FakeServer(many=False)
        s, cfg, ck = saver_with(srv, 5)
        srv.calls.clear()
        self.assertEqual(s.get_tuple(cfg).checkpoint["channel_values"], ck["channel_values"])
        self.assertEqual(srv.count("/v1/state/get"), 5)
        self.assertEqual(srv.count("/v1/state/get_many"), 1)  # the refusal, once
        srv.calls.clear()
        s.get_tuple(cfg)
        self.assertEqual(srv.count("/v1/state/get_many"), 0)  # not tried again
        self.assertEqual(srv.count("/v1/state/get"), 5)

    def test_more_than_100_channels_go_in_pages_of_100(self):
        srv = FakeServer()
        s, cfg, _ = saver_with(srv, 230)
        srv.calls.clear()
        self.assertEqual(len(s.get_tuple(cfg).checkpoint["channel_values"]), 230)
        self.assertEqual(srv.count("/v1/state/get_many"), 3)

    def test_other_errors_are_not_a_missing_route(self):
        from oliviadb import OliviaDbError

        srv = FakeServer()
        s, cfg, _ = saver_with(srv, 3)
        orig = srv._post

        def boom(path, body):
            if path == "/v1/state/get_many":
                raise problem(403)
            return orig(path, body)

        srv._post = boom
        with self.assertRaises(OliviaDbError):
            s.get_tuple(cfg)


if __name__ == "__main__":
    unittest.main()
