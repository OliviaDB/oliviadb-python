# SPDX-License-Identifier: Apache-2.0
"""Tracing hooks (OliviaDB/oliviadb#111): a ``traceparent`` per request (a fixed one, a source asked for each
request, or none) and an ``on_request`` event when each request ends, over HTTP and over the native protocol.
The header form is W3C Trace Context 3.2 (https://www.w3.org/TR/trace-context/#traceparent-header)."""

from __future__ import annotations

import logging
import os
import re
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
sys.path.insert(0, os.path.dirname(__file__))

from oliviadb import NotFoundError, RequestEvent, new_traceparent, path_template
from oliviadb.native import NativeClient
from test_robustness import NativeServer, Node, client, connect, problem

TP = re.compile(r"^00-[0-9a-f]{32}-[0-9a-f]{16}-0[01]$")


class TracingTest(unittest.TestCase):
    def test_a_generated_traceparent_has_the_w3c_form_and_is_new_each_time(self) -> None:
        a, b = new_traceparent(), new_traceparent(sampled=True)
        self.assertRegex(a, TP)
        self.assertTrue(a.endswith("-00") and b.endswith("-01"))
        self.assertNotEqual(a[3:35], b[3:35])

    def test_http_sends_the_source_s_traceparent_per_request_and_reports_each_request(self) -> None:
        seen: list[str | None] = []

        def handler(n, req):
            seen.append(req.headers.get("traceparent"))
            return (404, problem(404, "not-found")) if n == 1 else (200, {"ok": True})

        node = Node(handler)
        self.addCleanup(node.close)
        events: list[RequestEvent] = []
        c = client(node.url, traceparent=lambda: new_traceparent(sampled=True), on_request=events.append)
        self.addCleanup(c.close)
        c.request("GET", "/v1/x")
        with self.assertRaises(NotFoundError):
            c.request("GET", "/v1/y")
        self.assertEqual(len(seen), 2)
        self.assertRegex(seen[0] or "", TP)
        self.assertNotEqual(seen[0], seen[1], "a traceparent for each request")
        self.assertEqual(
            [(e.protocol, e.method, e.path, e.status) for e in events],
            [("http", "GET", "/v1/x", 200), ("http", "GET", "/v1/y", 404)],
        )
        self.assertEqual([e.traceparent for e in events], seen)
        self.assertIsInstance(events[1].error, NotFoundError)
        self.assertGreaterEqual(events[0].duration, 0.0)

    def test_several_listeners_each_hear_every_request_and_one_that_raises_does_not_silence_the_rest(self) -> None:
        node = Node(lambda n, req: (200, {"ok": True}))
        self.addCleanup(node.close)
        a: list[RequestEvent] = []
        b: list[RequestEvent] = []

        def boom(e: RequestEvent) -> None:
            raise RuntimeError("listener")

        hear_a = a.append  # a bound method is a new object at each access: keep the one added
        c = client(node.url).add_listener(boom).add_listener(hear_a).add_listener(b.append)
        self.addCleanup(c.close)
        c.request("GET", "/v1/x")
        c.remove_listener(hear_a)
        c.request("GET", "/v1/y")
        self.assertEqual([e.path for e in a], ["/v1/x"])
        self.assertEqual([e.path for e in b], ["/v1/x", "/v1/y"])
        self.assertEqual(b[0].attempts, 1)

    def test_attempts_count_the_retries_inside_one_call(self) -> None:
        def handler(n, req):
            return (503, problem(503, "unavailable", retryable=True)) if n < 2 else (200, {"ok": True})

        node = Node(handler)
        self.addCleanup(node.close)
        events: list[RequestEvent] = []
        c = client(node.url, on_request=events.append)
        self.addCleanup(c.close)
        c.request("GET", "/v1/x")
        self.assertEqual([(e.status, e.attempts) for e in events], [(200, 3)])

    def test_a_path_template_has_no_keys(self) -> None:
        # Types stay and keys go: odd segments of an aggregate path are keys (twins add ~NN to one).
        self.assertEqual(
            path_template("/v1/aggregates/Customer/C1/Account/A2~02"), "/v1/aggregates/Customer/{key}/Account/{key}"
        )
        self.assertEqual(path_template("/Customer/C1?limit=5"), "/Customer/{key}")
        self.assertEqual(path_template("/v1/aggregates/Customer"), "/v1/aggregates/Customer")
        self.assertEqual(path_template("/v1/memory/threads/t-42/facts"), "/v1/memory/{...}")
        self.assertEqual(path_template("/v1/lookup/by_email/ann@example.com"), "/v1/lookup/by_email/{...}")
        ev = RequestEvent("http", "GET", "/Customer/C1", 200, 0.0, None)
        self.assertEqual(ev.path_template, "/Customer/{key}")
        self.assertFalse(ev.outcome_unknown)

    def test_a_fixed_traceparent_is_sent_as_before_and_a_failing_hook_does_not_fail_the_request(self) -> None:
        seen: list[str | None] = []
        node = Node(lambda n, req: (seen.append(req.headers.get("traceparent")), (200, {"ok": True}))[1])
        self.addCleanup(node.close)
        fixed = "00-" + "ab" * 16 + "-" + "cd" * 8 + "-01"

        def boom(e: RequestEvent) -> None:
            raise RuntimeError("hook")

        c = client(node.url, traceparent=fixed, on_request=boom)
        self.addCleanup(c.close)
        self.assertEqual(c.request("GET", "/v1/x"), {"ok": True})
        self.assertEqual(seen, [fixed])

    def test_native_requests_carry_the_traceparent_parameter_and_are_reported(self) -> None:
        srv = NativeServer(lambda _n: "ok")
        self.addCleanup(srv.close)
        c: NativeClient = connect(srv)
        self.addCleanup(c.close)
        params: list[dict[str, str]] = []
        real = c._send
        c._send = lambda route, path, p, body: (params.append(dict(p)), real(route, path, p, body))[1]  # type: ignore[method-assign]
        events: list[RequestEvent] = []
        c.observe(events.append, new_traceparent)
        c.write("POST", "Shelf/x", {})
        c.txn({})
        self.assertEqual(len(params), 2)
        self.assertRegex(params[0]["traceparent"], TP)
        self.assertEqual(params[0]["method"], "POST")
        self.assertEqual(
            [(e.protocol, e.method, e.status) for e in events], [("native", "WRITE", 200), ("native", "TXN", 200)]
        )
        self.assertEqual([e.traceparent for e in events], [p["traceparent"] for p in params])

    def test_without_hooks_a_native_request_has_no_traceparent(self) -> None:
        srv = NativeServer(lambda _n: "ok")
        self.addCleanup(srv.close)
        c = connect(srv)
        self.addCleanup(c.close)
        params: list[dict[str, str]] = []
        real = c._send
        c._send = lambda route, path, p, body: (params.append(dict(p)), real(route, path, p, body))[1]  # type: ignore[method-assign]
        c.write("POST", "Shelf/x", {})
        self.assertNotIn("traceparent", params[0])


class LoggingTest(unittest.TestCase):
    """OliviaDB/oliviadb#111: the ``oliviadb`` logger gets one record per request, with no hook set."""

    def test_a_native_request_is_a_debug_record_carrying_the_event(self) -> None:
        srv = NativeServer(lambda _n: "ok")
        self.addCleanup(srv.close)
        c: NativeClient = connect(srv)
        self.addCleanup(c.close)
        with self.assertLogs("oliviadb", level="DEBUG") as cm:
            c.txn({})
        self.assertEqual(len(cm.records), 1)
        rec = cm.records[0]
        self.assertEqual(rec.levelname, "DEBUG")
        ev = rec.oliviadb  # type: ignore[attr-defined]
        self.assertEqual((ev.protocol, ev.method, ev.status), ("native", "TXN", 200))

    def test_nothing_is_logged_or_timed_when_the_logger_is_off(self) -> None:
        srv = NativeServer(lambda _n: "ok")
        self.addCleanup(srv.close)
        c: NativeClient = connect(srv)
        self.addCleanup(c.close)
        log = logging.getLogger("oliviadb")
        seen: list[logging.LogRecord] = []

        class Keep(logging.Handler):
            def emit(self, record: logging.LogRecord) -> None:
                seen.append(record)

        h = Keep()
        old = log.level
        log.addHandler(h)
        log.setLevel(logging.WARNING)
        self.addCleanup(lambda: (log.removeHandler(h), log.setLevel(old)))
        c.txn({})
        self.assertEqual(seen, [])


if __name__ == "__main__":
    unittest.main()
