# SPDX-License-Identifier: Apache-2.0
# ruff: noqa: E402
"""The table of the spec's ``transport-errors.md`` (``conformance/transport-errors.json``), every row
over every transport against ``faultserver.py`` (OliviaDB/oliviadb#1009, #1013, #1014, #1015)."""

from __future__ import annotations

import asyncio
import json
import os
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path
from typing import Any

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
sys.path.insert(0, os.path.join(HERE, "..", "src"))

from faultserver import DETAIL, FaultServer, certificate, closed_port
from oliviadb import (
    AuthenticationError,
    OliviaDbClient,
    OliviaDbError,
    OutcomeUnknownError,
    UnavailableError,
)
from oliviadb.native import ReconnectingNativeClient
from oliviadb.native_async import ReconnectingAsyncNativeClient

TABLE = json.loads(Path(HERE, "conformance", "transport-errors.json").read_text())
RETRY_FOR, TIMEOUT = 1.2, 0.5
_TLS_HTTP = {"closed-in-setup", "setup-timeout", "untrusted-cert", "wrong-name", "missing-ca-file", "tls-to-plain"}
_TLS_NATIVE = {"untrusted-cert", "wrong-name", "missing-ca-file", "tls-to-plain"}
_AT_REQUEST = {"reset-after-send", "timeout-after-send", "refused-credential", "503-retry-after", "503-bare",
               "503-final"}  # fmt: skip
_NO_LISTENER = {"refused", "unknown-host"}
MISSING = "/nonexistent/oliviadb-ca.pem"

_dir = tempfile.TemporaryDirectory()
_certs: dict[str, tuple[str, str]] = {}


def cert(name: str) -> tuple[str, str]:
    if not _certs:
        _certs["server"] = certificate(_dir.name, "server", "localhost")
        _certs["other"] = certificate(_dir.name, "other", "localhost")
        _certs["name"] = certificate(_dir.name, "name", "other.example")
    return _certs[name]


class Setup:
    """The servers and addresses of one cell."""

    def __init__(self, fault: str, transport: str, pair: bool) -> None:
        protocol = "native" if transport.startswith("native") else "http"
        self.tls = fault in (_TLS_HTTP if protocol == "http" else _TLS_NATIVE)
        self.ca: str | None = None
        server_tls = None
        if self.tls:
            server_tls = cert("name" if fault == "wrong-name" else "server")
            self.ca = cert("other")[0] if fault == "untrusted-cert" else server_tls[0]
            if fault == "missing-ca-file":
                self.ca = MISSING
        elif fault == "plain-to-tls":
            server_tls = cert("server")
        self.host = "localhost" if self.tls else "127.0.0.1"
        self.bad: FaultServer | None = None
        if fault == "unknown-host":
            self.host, self.port = "nonexistent.invalid", 1
        elif fault == "refused":
            self.port = closed_port()
        else:
            self.bad = FaultServer(fault, protocol, server_tls)
            self.port = self.bad.port
        self.nodes = [(self.host, self.port)]
        self.good: FaultServer | None = None
        if pair:
            good_tls = cert("server") if self.tls else None
            if self.tls and fault in ("untrusted-cert", "wrong-name"):
                good_tls = None  # never reached: an error of the certificate is final
            self.good = FaultServer("ok", protocol, good_tls)
            self.nodes.append((self.host, self.good.port))

    def close(self) -> None:
        for s in (self.bad, self.good):
            if s:
                s.close()

    def client(self, transport: str) -> Any:
        if transport in ("http", "stream"):
            scheme = "https" if self.tls else "http"
            urls = [f"{scheme}://{h}:{p}" for h, p in self.nodes]
            return OliviaDbClient(urls, api_key="k", ca_file=self.ca, retry_for=RETRY_FOR, retries=1, timeout=TIMEOUT)
        cls: Any = ReconnectingNativeClient if transport == "native" else ReconnectingAsyncNativeClient
        nodes = [f"{h}:{p}" for h, p in self.nodes]
        options: dict[str, Any] = {"timeout": TIMEOUT, "retry_for": RETRY_FOR, "retries": 1}
        if self.tls:
            options["ca_file"] = self.ca
        make = cls.tls if self.tls else cls.tcp
        try:
            c = make(nodes, "token", "k", **options)
        except TypeError:  # a client without the retry options: its behaviour fails the cell
            del options["retry_for"], options["retries"]
            c = make(nodes, "token", "k", **options)
        if hasattr(c, "timeout"):
            c.timeout(TIMEOUT)
        return c


def call(client: Any, transport: str, request: str) -> BaseException | None:
    """One request of the kind; what it raised."""
    body = {"fields": {"a": 1}}
    key = "k1" if request == "keyed-write" else None
    try:
        if transport == "stream":
            client.change_stream(["Note/*"]).close()
        elif transport == "http":
            if request == "read":
                client._request("GET", "/v1/aggregates/Note/n1")
            else:
                headers = {"Idempotency-Key": key} if key else None
                client._request("POST", "/v1/aggregates/Note/n1", body, headers=headers, resend=bool(key))
        elif transport == "native":
            if request == "read":
                client.get("Note/n1")
            else:
                client.write("POST", "Note/n1", body, idempotency_key=key)
        else:

            async def go() -> None:
                try:
                    if request == "read":
                        await client.get("Note/n1")
                    else:
                        await client.write("POST", "Note/n1", body, idempotency_key=key)
                finally:
                    await client.aclose()

            asyncio.run(go())
    except BaseException as e:
        return e
    return None


_CLASSES: dict[str, tuple[type[BaseException], ...]] = {
    "unavailable": (UnavailableError,),
    "outcome-unknown": (OutcomeUnknownError,),
    "authentication": (AuthenticationError,),
    "configuration": (OSError,),
}


class TransportErrors(unittest.TestCase):
    def cell(self, row: dict[str, Any], transport: str, request: str, pair: bool) -> None:
        fault = row["id"]
        want = row.get("by_request", {}).get(request) or row
        s = Setup(fault, transport, pair)
        self.addCleanup(s.close)
        t = time.monotonic()
        try:
            client = s.client(transport)
            e = bounded(lambda: call(client, transport, request))
        except AssertionError:
            raise
        except BaseException as caught:
            e = caught
        elapsed = time.monotonic() - t
        self.assertLess(elapsed, 8, f"took {elapsed:.1f} s: {e!r}")
        if pair:
            assert s.good
            if want["retried"]:
                self.assertGreater(s.good.requests, 0, f"the second address was not asked: {e!r}")
            elif (fault in _AT_REQUEST and fault != "refused-credential") or request == "plain-write":
                self.assertEqual(s.good.requests, 0, f"the second address was asked: {e!r}")
            else:  # a final failure of the connection: the others may be tried once, never waited for
                self.assertLess(elapsed, RETRY_FOR + TIMEOUT, f"not at once: {e!r}")
            if not want["retried"] and fault in _TLS_HTTP | _TLS_NATIVE and fault != "closed-in-setup":
                # Spec 2.1: each address once at most, no second round, and the failure stays final.
                for server in (s.bad, s.good):
                    if server:
                        self.assertLessEqual(server.connections, 1, f"a second round: {e!r}")
                if s.bad and fault in ("untrusted-cert", "wrong-name"):
                    self.assertFalse(getattr(e, "retryable", False), f"{e!r}")
                    self.assertIn("certificate", str(e))
            return
        self.assertIsNotNone(e, "no error")
        assert e is not None
        if s.bad:
            tried = s.bad.requests if fault in _AT_REQUEST else s.bad.connections
            if want["retried"]:
                self.assertGreater(tried, 1, f"not retried ({elapsed:.2f} s): {e!r}")
            else:
                self.assertLessEqual(tried, 1, f"retried: {e!r}")
        elif want["retried"]:
            self.assertGreater(elapsed, RETRY_FOR * 0.6, f"not retried: {e!r}")
        if not want["retried"]:
            self.assertLess(elapsed, RETRY_FOR + TIMEOUT, f"not at once: {e!r}")
        kind = want["error"]
        self.assertIsInstance(e, _CLASSES[kind], repr(e))
        if kind == "configuration":
            self.assertNotIsInstance(e, UnavailableError, repr(e))
        else:
            self.assertIsInstance(e, OliviaDbError)
            self.assertEqual(bool(getattr(e, "retryable", False)), want["retryable"], f"retryable: {e}")
        text = str(e)
        values = {"host": s.host, "port": s.port, "path": MISSING, "detail": DETAIL, "ca_option": "ca_file"}
        for piece in row["text"]:
            wanted = piece.format(**values)
            self.assertIn(wanted.lower(), text.lower(), f"the text: {text}")
            if piece == "{host}:{port}":
                self.assertEqual(text.count(wanted), 1, f"the address is there once: {text}")
        self.assertFalse(text.rstrip().endswith(":"), text)

    def come_back(self, transport: str) -> None:
        """An address that refuses for a moment (a restart, a failover behind one address)."""
        protocol = "native" if transport.startswith("native") else "http"
        port = closed_port()
        servers: list[FaultServer] = []
        timer = threading.Timer(0.4, lambda: servers.append(FaultServer("ok", protocol, port=port)))
        timer.start()
        s = Setup("refused", transport, False)
        s.port, s.nodes = port, [("127.0.0.1", port)]
        client = s.client(transport)
        e = bounded(lambda: call(client, transport, "read"))
        timer.join()
        self.addCleanup(servers[0].close)
        self.assertGreater(servers[0].requests, 0, f"not ridden out: {e!r}")

    def stream_end(self, retryable: bool) -> None:
        s = FaultServer("stream-error-retryable" if retryable else "stream-error-final", "http")
        self.addCleanup(s.close)
        c = OliviaDbClient(f"http://127.0.0.1:{s.port}", api_key="k", retry_for=RETRY_FOR, timeout=TIMEOUT)
        stream = bounded(lambda: c.change_stream(["Note/*"]))
        with self.assertRaises(OliviaDbError) as r:
            bounded(lambda: next(stream))
        self.assertEqual(r.exception.retryable, retryable)
        if not retryable:
            self.assertEqual(bounded(lambda: list(stream)), [])
            self.assertEqual(s.requests, 1)


def bounded(call: Any, seconds: float = 20.0) -> Any:
    """What ``call`` returns or raises. A client that waits for ever fails the test instead of
    hanging the run."""
    done: list[tuple[bool, Any]] = []

    def run() -> None:
        try:
            done.append((True, call()))
        except BaseException as e:
            done.append((False, e))

    thread = threading.Thread(target=run, daemon=True)
    thread.start()
    thread.join(seconds)
    if not done:
        raise AssertionError(f"no answer after {seconds:.0f} s")
    ok, value = done[0]
    if ok:
        return value
    raise value


def _cells() -> None:
    def add(name: str, f: Any) -> None:
        setattr(TransportErrors, "test_" + name.replace("-", "_").replace("/", "__"), f)

    for row in TABLE["rows"]:
        for transport in row["transports"]:
            requests = list(row.get("by_request", {"read": None}))
            if transport == "stream":
                requests = ["read"]
            for request in requests:
                for pair in (False, True):
                    if pair and row["id"] in ("unknown-host", "missing-ca-file", "plain-to-tls"):
                        continue
                    add(
                        f"{row['id']}/{transport}/{request}{'/pair' if pair else ''}",
                        lambda self, r=row, t=transport, q=request, p=pair: self.cell(r, t, q, p),
                    )
    for transport in ("http", "native", "native-async", "stream"):
        add(f"come-back/{transport}", lambda self, t=transport: self.come_back(t))
    for retryable in (True, False):
        add(
            f"stream-end/{'retryable' if retryable else 'final'}",
            lambda self, r=retryable: self.stream_end(r),
        )


_cells()

if __name__ == "__main__":
    unittest.main()
