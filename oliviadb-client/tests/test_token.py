# SPDX-License-Identifier: Apache-2.0
"""A token given as a function (OliviaDB/oliviadb#1153), with tokens that expire, against a server with
an OAuth issuer of the test's own (keys made by openssl for the run). The server refuses a token from
``exp`` plus the 60 s of clock leeway it documents (``guide-agent-access.md``), so a token made with
``exp = now - 57`` is accepted for two to three seconds more."""

from __future__ import annotations

import asyncio
import base64
import json
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import time
import unittest
import uuid
from typing import Any

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
sys.path.insert(0, os.path.dirname(__file__))

from modelserver import Server
from oliviadb import AuthenticationError, OliviaDbClient
from oliviadb.aio import AsyncDb
from oliviadb.dsl import Db, Path, Pattern
from oliviadb.native import NativeClient, ReconnectingNativeClient
from oliviadb.native_async import AsyncNativeClient, ReconnectingAsyncNativeClient

ISSUER = "https://idp.test"
AUDIENCE = "urn:oliviadb:test"
#: ``exp`` relative to now of a token the server still takes, for 2 to 3 seconds.
ENDING = -57
LAPSE = 4.0


def b64u(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode()


class Issuer:
    def __init__(self, directory: str) -> None:
        self.pem = os.path.join(directory, "idp.pem")
        self.openssl(["genrsa", "-out", self.pem, "2048"])
        modulus = self.openssl(["rsa", "-in", self.pem, "-noout", "-modulus"]).decode().strip().split("=")[1]
        key = {"kty": "RSA", "kid": "k1", "alg": "RS256", "n": b64u(bytes.fromhex(modulus)), "e": "AQAB"}
        self.jwks = os.path.join(directory, "jwks.json")
        with open(self.jwks, "w") as f:
            json.dump({"keys": [key]}, f)

    @staticmethod
    def openssl(args: list[str], data: bytes | None = None) -> bytes:
        return subprocess.run(["openssl", *args], input=data, capture_output=True, check=True, timeout=60).stdout

    def token(self, lives: float) -> str:
        now = int(time.time())
        claims = {
            "iss": ISSUER,
            "aud": AUDIENCE,
            "sub": "sdk-agent",
            "azp": "sdk-agent",
            "oliviadb_tenant": "t",
            "scope": "oliviadb.read oliviadb.write",
            "exp": now + int(lives),
            "jti": uuid.uuid4().hex,
        }
        head = b64u(json.dumps({"alg": "RS256", "typ": "JWT", "kid": "k1"}).encode())
        body = head + "." + b64u(json.dumps(claims).encode())
        return body + "." + b64u(self.openssl(["dgst", "-sha256", "-sign", self.pem], body.encode()))


class Tokens:
    """A token function: the lifetimes in turn, then an hour; it counts what was asked."""

    def __init__(self, issuer: Issuer, *lives: float) -> None:
        self.issuer, self.lives, self.asked = issuer, list(lives), 0
        self.lock = threading.Lock()

    def __call__(self) -> str:
        with self.lock:
            self.asked += 1
            lives = self.lives.pop(0) if self.lives else 3600
        return self.issuer.token(lives)


class ShelfPattern(Pattern):
    def watch_types(self) -> dict[str, Any]:
        return {"Shelf": lambda node: node["fields"]}


def shelves() -> Any:
    return ShelfPattern(Path.root("Shelf").level("*"))


class Live(unittest.TestCase):
    server: Server
    issuer: Issuer
    native: str
    dir: tempfile.TemporaryDirectory[str]

    @classmethod
    def setUpClass(cls) -> None:
        if not shutil.which("openssl"):
            raise unittest.SkipTest("no openssl")
        cls.dir = tempfile.TemporaryDirectory()
        cls.addClassCleanup(cls.dir.cleanup)
        cls.issuer = Issuer(cls.dir.name)
        with socket.socket() as s:
            s.bind(("127.0.0.1", 0))
            cls.native = f"127.0.0.1:{s.getsockname()[1]}"
        with open(os.path.join(os.path.dirname(__file__), "fixtures", "v2.olv")) as f:
            schema = f.read()
        jwt: dict[str, object] = {"issuer": ISSUER, "audience": AUDIENCE, "jwks_file": cls.issuer.jwks}
        cls.server = Server(schema, "sdk-agent", {"jwt": jwt, "native_listen": cls.native})
        cls.addClassCleanup(cls.server.close)

    def setUp(self) -> None:
        self.other = OliviaDbClient(self.server.url, api_key="k-rw")

    def key(self) -> str:
        return uuid.uuid4().hex[:12]

    def put(self, client: Any, key: str) -> None:
        body = {"fields": {"label": "a", "count": 1}}
        if isinstance(client, OliviaDbClient):
            client.request("POST", f"/v1/aggregates/Shelf/{key}", body)
        else:
            client.write("POST", f"Shelf/{key}", body)


class Http(Live):
    def test_a_write_after_the_token_ran_out_is_done_once_with_the_next(self) -> None:
        tokens = Tokens(self.issuer, ENDING)
        client = OliviaDbClient(self.server.url, token=tokens)
        first, second = self.key(), self.key()
        self.put(client, first)
        self.assertEqual(tokens.asked, 1)
        time.sleep(LAPSE)
        self.put(client, second)  # 401, asked again, sent once more: an insert that ran twice would be refused
        self.assertEqual(tokens.asked, 2)

    def test_the_token_is_asked_again_before_its_exp(self) -> None:
        tokens = Tokens(self.issuer, 3)
        retried: list[Any] = []
        client = OliviaDbClient(self.server.url, token=tokens, on_retry=retried.append)
        self.put(client, self.key())
        self.put(client, self.key())
        self.assertEqual(tokens.asked, 1)
        time.sleep(3.1)
        self.put(client, self.key())
        self.assertEqual((tokens.asked, retried), (2, []))

    def test_one_refresh_for_parallel_callers(self) -> None:
        tokens = Tokens(self.issuer, ENDING)
        client = OliviaDbClient(self.server.url, token=tokens)
        self.put(client, self.key())
        time.sleep(LAPSE)
        failed: list[BaseException] = []

        def work() -> None:
            try:
                self.put(client, self.key())
            except BaseException as e:
                failed.append(e)

        threads = [threading.Thread(target=work) for _ in range(16)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(60)
        self.assertEqual((failed, tokens.asked), ([], 2))

    def test_a_function_that_gives_the_same_token_ends_in_the_401(self) -> None:
        old = self.issuer.token(-120)
        asked: list[int] = []

        def same() -> str:
            asked.append(1)
            return old

        client = OliviaDbClient(self.server.url, token=same)
        with self.assertRaises(AuthenticationError):
            client.request("GET", f"/v1/aggregates/Shelf/{self.key()}")
        self.assertEqual(len(asked), 2)

    def test_the_functions_own_error_reaches_the_caller(self) -> None:
        def broken() -> str:
            raise LookupError("the identity provider is away")

        with self.assertRaisesRegex(LookupError, "identity provider"):
            self.put(OliviaDbClient(self.server.url, token=broken), self.key())

    def test_an_async_function_is_refused_by_a_blocking_client(self) -> None:
        async def later() -> str:
            return ""

        with self.assertRaisesRegex(TypeError, "async"):
            OliviaDbClient(self.server.url, token=later)

    def test_a_typed_stream_outlives_the_token(self) -> None:
        tokens = Tokens(self.issuer, ENDING)
        db = Db(OliviaDbClient(self.server.url, token=tokens))
        with db.watch_started(shelves(), poll=0.2) as w:
            time.sleep(LAPSE)
            key = self.key()
            self.put(self.other, key)
            self.assertIn(key, str(next(w).path))
        self.assertEqual(tokens.asked, 2)


class Native(Live):
    def client(self, tokens: Any) -> ReconnectingNativeClient:
        c = ReconnectingNativeClient.tcp([self.native], "bearer", tokens)
        self.addCleanup(c.close)
        return c

    def test_a_write_after_the_token_ran_out_is_done_once_on_a_new_connection(self) -> None:
        tokens = Tokens(self.issuer, ENDING)
        client = self.client(tokens)
        self.put(client, self.key())
        time.sleep(LAPSE)
        self.put(client, self.key())
        self.assertEqual(tokens.asked, 2)

    def test_the_connection_is_replaced_before_exp(self) -> None:
        tokens = Tokens(self.issuer, 3)
        client = self.client(tokens)
        self.put(client, self.key())
        first = client.connection()
        time.sleep(3.1)
        self.put(client, self.key())
        self.assertIsNot(client.connection(), first)
        self.assertEqual(tokens.asked, 2)
        self.assertFalse(first.closed, "what is in flight on it goes on")

    def test_one_connection_takes_a_function(self) -> None:
        host, port = self.native.split(":")
        tokens = Tokens(self.issuer)
        with NativeClient.connect_tcp(host, int(port), "bearer", tokens) as c:
            self.put(c, self.key())
        self.assertEqual(tokens.asked, 1)

    def test_a_typed_stream_outlives_the_token(self) -> None:
        tokens = Tokens(self.issuer, ENDING)
        with Db(self.client(tokens)).watch_started(shelves()) as w:
            time.sleep(LAPSE)  # the server ends the stream with 401
            key = self.key()
            self.put(self.other, key)
            self.assertIn(key, str(next(w).path))
        self.assertEqual(tokens.asked, 2)


class AsyncNative(Live):
    def test_async_and_plain_functions_and_one_refresh_for_parallel_tasks(self) -> None:
        tokens = Tokens(self.issuer, 3)

        async def later() -> str:
            await asyncio.sleep(0.05)
            return tokens()

        async def run(function: Any) -> None:
            async with ReconnectingAsyncNativeClient.tcp([self.native], "bearer", function) as c:

                async def put() -> None:
                    await c.write("POST", f"Shelf/{self.key()}", {"fields": {"label": "a", "count": 1}})

                await put()
                await asyncio.sleep(3.1)
                await asyncio.gather(*(put() for _ in range(16)))

        asyncio.run(run(later))
        self.assertEqual(tokens.asked, 2)
        tokens = Tokens(self.issuer, 3)
        asyncio.run(run(tokens))
        self.assertEqual(tokens.asked, 2)

    def test_one_connection_takes_an_async_function(self) -> None:
        host, port = self.native.split(":")

        async def later() -> str:
            return self.issuer.token(3600)

        async def run() -> None:
            async with await AsyncNativeClient.connect_tcp(host, int(port), "bearer", later) as c:
                await c.write("POST", f"Shelf/{self.key()}", {"fields": {"label": "a", "count": 1}})

        asyncio.run(run())

    def test_an_async_typed_stream_outlives_the_token(self) -> None:
        tokens = Tokens(self.issuer, ENDING)

        async def run() -> None:
            async with (
                ReconnectingAsyncNativeClient.tcp([self.native], "bearer", tokens) as c,
                await AsyncDb(c).watch_started(shelves()) as w,
            ):
                await asyncio.sleep(LAPSE)
                key = self.key()
                await asyncio.to_thread(self.put, self.other, key)
                change = await asyncio.wait_for(w.__anext__(), 30)
                self.assertIn(key, str(change.path))

        asyncio.run(run())
        self.assertEqual(tokens.asked, 2)


if __name__ == "__main__":
    unittest.main()
