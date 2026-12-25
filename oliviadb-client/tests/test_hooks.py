# SPDX-License-Identifier: Apache-2.0
"""Retry and reconnect hooks and the OpenTelemetry context source (OliviaDB/oliviadb#111). The expected
values are the ones the client's own retry contract states (a retryable answer is sent again, a
refused connection is tried again) and W3C Trace Context 3.2 for the header an OpenTelemetry
propagator writes (https://www.w3.org/TR/trace-context/#traceparent-header)."""

from __future__ import annotations

import os
import sys
import time
import types
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
sys.path.insert(0, os.path.dirname(__file__))

from oliviadb import OliviaDbError, ReconnectEvent, RetryEvent, UnavailableError, otel_traceparent
from oliviadb.native import ReconnectingNativeClient
from test_robustness import NativeServer, Node, client, connect, dead_url, problem

TP = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"


class HooksTest(unittest.TestCase):
    def test_on_retry_hears_each_retry_with_its_cause_and_the_wait(self) -> None:
        def handler(n, req):
            return (503, problem(503, "unavailable", retryable=True), {"Retry-After": "0"}) if n < 2 else (200, {})

        node = Node(handler)
        self.addCleanup(node.close)
        seen: list[RetryEvent] = []

        def boom(e: RetryEvent) -> None:
            raise RuntimeError("hook")

        c = client(node.url, on_retry=boom).add_retry_listener(seen.append)
        self.addCleanup(c.close)
        c.request("GET", "/v1/aggregates/Customer/C1")
        # Two attempts failed with a retryable 503, the third was answered; a hook that raises is no failure.
        self.assertEqual([(e.protocol, e.method, e.attempt) for e in seen], [("http", "GET", 1), ("http", "GET", 2)])
        self.assertTrue(all(isinstance(e.error, UnavailableError) for e in seen))
        self.assertEqual(seen[0].path_template, "/v1/aggregates/Customer/{key}")
        self.assertEqual(seen[0].wait, 0.0)

    def test_a_429_waits_the_exact_retry_after_ms_and_the_first_is_logged(self) -> None:
        """OliviaDB/oliviadb#319: ``Retry-After`` is whole seconds (at least 1); ``retry-after-ms`` is the wait."""

        def handler(n, req):
            if n < 2:
                return (
                    429,
                    problem(429, "rate-limited", retryable=True),
                    {"Retry-After": "1", "retry-after-ms": "30"},
                )
            return 200, {}

        node = Node(handler)
        self.addCleanup(node.close)
        seen: list[RetryEvent] = []
        c = client(node.url, on_retry=seen.append)
        self.addCleanup(c.close)
        t0 = time.monotonic()
        with self.assertLogs("oliviadb", "WARNING") as logs:
            c.request("GET", "/v1/aggregates/Customer/C1")
        self.assertLess(time.monotonic() - t0, 0.9, "slept the whole second")
        self.assertEqual([e.wait for e in seen], [0.03, 0.03])
        self.assertEqual(len([r for r in logs.records if "429" in r.getMessage()]), 1, "only the first is logged")

    def test_a_node_that_does_not_connect_is_a_retry_on_the_next_one(self) -> None:
        good = Node(lambda n, req: (200, {}))
        self.addCleanup(good.close)
        seen: list[RetryEvent] = []
        c = client([dead_url(), good.url], on_retry=seen.append)
        self.addCleanup(c.close)
        c.request("GET", "/v1/x")
        self.assertEqual(len(seen), 1)
        self.assertIsInstance(seen[0].error, OSError | OliviaDbError)

    def test_on_reconnect_hears_the_connects_and_the_failures(self) -> None:
        srv = NativeServer(lambda _n: "ok")
        self.addCleanup(srv.close)
        calls: list[int] = []

        def connector():
            calls.append(1)
            if len(calls) == 2:
                raise ConnectionRefusedError("down")
            return connect(srv)

        seen: list[ReconnectEvent] = []
        c = ReconnectingNativeClient(connector).add_reconnect_listener(seen.append)
        self.addCleanup(c.close)
        c.retry_for, c.retries = 0, 0  # one attempt per call: the hook hears each connect
        c.write("POST", "Shelf/x", {})
        srv.drop_connections()
        time.sleep(0.3)
        with self.assertRaises(UnavailableError):
            c.write("POST", "Shelf/y", {})
        c.write("POST", "Shelf/z", {})
        self.assertEqual([(e.failures, e.error is None) for e in seen], [(0, True), (0, False), (1, True)])


class OtelTest(unittest.TestCase):
    def test_the_current_context_is_written_by_the_propagator(self) -> None:
        def inject(carrier):
            carrier["traceparent"] = TP

        pkg = types.ModuleType("opentelemetry")
        prop = types.ModuleType("opentelemetry.propagate")
        prop.inject = inject  # type: ignore[attr-defined]
        pkg.propagate = prop  # type: ignore[attr-defined]
        old = {k: sys.modules.get(k) for k in ("opentelemetry", "opentelemetry.propagate")}
        sys.modules["opentelemetry"], sys.modules["opentelemetry.propagate"] = pkg, prop

        def restore() -> None:
            for k, v in old.items():
                if v is None:
                    sys.modules.pop(k, None)
                else:
                    sys.modules[k] = v

        self.addCleanup(restore)
        self.assertEqual(otel_traceparent(), TP)

    def test_without_opentelemetry_there_is_no_header(self) -> None:
        saved = {k: sys.modules.pop(k) for k in list(sys.modules) if k.startswith("opentelemetry")}
        sys.modules["opentelemetry"] = None  # type: ignore[assignment]  # an import of it fails
        self.addCleanup(lambda: (sys.modules.pop("opentelemetry", None), sys.modules.update(saved)))
        self.assertIsNone(otel_traceparent())


if __name__ == "__main__":
    unittest.main()
