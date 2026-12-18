# SPDX-License-Identifier: Apache-2.0
"""``AsyncNativeClient`` (OliviaDB/oliviadb#105) against an in-process asyncio server that speaks the
framing of spec ``native-protocol.md`` section 3 (HELLO and AUTH, READY and AUTH_OK, REQUEST, JSON
0x13, CHANGE 0x15, END 0x16, CANCEL 0x20): requests share one connection and are answered in any
order, a cancelled request sends CANCEL for its stream, a change stream is read with ``async for``
and cancels when closed, and a peer that stops reading ends the connection. With a live server
(OLIVIADB_NATIVE_ADDR) the reads are those of the blocking client. Every wait is bounded."""

import asyncio
import json
import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
from oliviadb import OutcomeUnknownError, UnavailableError
from oliviadb.native import NativeClient, NativeConnectError
from oliviadb.native_async import AsyncNativeClient

REQUEST, JSON, CHANGE, END, CANCEL = 0x10, 0x13, 0x15, 0x16, 0x20


def frame(op: int, stream: int, body: bytes) -> bytes:
    return (6 + len(body)).to_bytes(4, "big") + bytes([op, 0]) + stream.to_bytes(4, "big") + body


async def read_frame(r: asyncio.StreamReader):
    try:
        n = int.from_bytes(await r.readexactly(4), "big")
        f = await r.readexactly(n)
    except (asyncio.IncompleteReadError, ConnectionError):
        return None
    return f[0], int.from_bytes(f[2:6], "big"), f[6:]


async def handshake(r, w, max_frame=1 << 20):
    await read_frame(r)
    await read_frame(r)
    ready = b"\x00\x01\x04test" + max_frame.to_bytes(4, "big") + b"\x00"
    w.write(frame(0x02, 1, ready) + frame(0x04, 1, b"\x01t\x01p"))
    await w.drain()


def answer(obj) -> bytes:
    text = json.dumps(obj).encode()
    assert len(text) < 128
    return (200).to_bytes(2, "big") + bytes([len(text)]) + text


async def serve(handler):
    """A server for connections: `handler(reader, writer)` after the handshake."""
    seen: asyncio.Queue = asyncio.Queue()

    async def on(r, w):
        await handshake(r, w)
        await handler(r, w, seen)

    srv = await asyncio.start_server(on, "127.0.0.1", 0)
    return srv, srv.sockets[0].getsockname()[1], seen


async def within(coro, secs=10):
    return await asyncio.wait_for(coro, secs)


class AsyncNative(unittest.IsolatedAsyncioTestCase):
    async def test_a_request_is_answered(self):
        async def h(r, w, seen):
            while (f := await read_frame(r)) is not None:
                if f[0] == REQUEST:
                    w.write(frame(JSON, f[1], answer({"ok": True})))
                    await w.drain()

        srv, port, _ = await serve(h)
        async with await AsyncNativeClient.connect_tcp("127.0.0.1", port, "token", "k") as c:
            self.assertEqual(await within(c.txn({})), (200, {"ok": True}))
        srv.close()

    async def test_find_is_route_0x15_with_by_and_key(self):
        # OliviaDB/oliviadb#114: the FIND route, the type as the path, `by` and `key` as parameters.
        async def h(r, w, seen):
            while (f := await read_frame(r)) is not None:
                if f[0] == REQUEST:
                    seen.put_nowait(f)
                    w.write(frame(JSON, f[1], answer({"index": "i", "results": []})))
                    await w.drain()

        srv, port, seen = await serve(h)
        async with await AsyncNativeClient.connect_tcp("127.0.0.1", port, "token", "k") as c:
            self.assertEqual(
                await within(c.find("Shelf/Book", ["isbn"], ["a,b"], {"limit": "5"})),
                (200, {"index": "i", "results": []}),
            )
            with self.assertRaises(ValueError):
                await c.find("Shelf", ["a", "b"], ["1"])
            body = (await within(seen.get()))[2]
            self.assertEqual(body[:2], bytes([0x15, len("Shelf/Book")]))
            self.assertIn(b"a%2Cb", body)
        srv.close()

    async def test_requests_are_answered_in_any_order_on_one_connection(self):
        async def h(r, w, seen):
            a = await read_frame(r)
            b = await read_frame(r)
            w.write(frame(JSON, b[1], answer({"which": "second"})) + frame(JSON, a[1], answer({"which": "first"})))
            await w.drain()
            while await read_frame(r) is not None:
                pass

        srv, port, _ = await serve(h)
        async with await AsyncNativeClient.connect_tcp("127.0.0.1", port, "token", "k") as c:
            first = asyncio.create_task(c.txn({"a": 1}))
            await asyncio.sleep(0.1)
            second = await within(c.txn({"b": 2}))
            self.assertEqual(second[1], {"which": "second"})
            self.assertEqual((await within(first))[1], {"which": "first"})
        srv.close()

    async def test_a_cancelled_request_sends_cancel_for_its_stream(self):
        async def h(r, w, seen):
            while (f := await read_frame(r)) is not None:
                seen.put_nowait(f)

        srv, port, seen = await serve(h)
        async with await AsyncNativeClient.connect_tcp("127.0.0.1", port, "token", "k") as c:
            t = asyncio.create_task(c.txn({}))
            op, stream, _ = await within(seen.get())
            self.assertEqual(op, REQUEST)
            t.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await t
            op2, _, body = await within(seen.get())
            self.assertEqual(op2, CANCEL)
            self.assertEqual(int.from_bytes(body, "big"), stream)
        srv.close()

    async def test_a_request_that_waits_too_long_is_cancelled_and_a_write_is_outcome_unknown(self):
        async def h(r, w, seen):
            while (f := await read_frame(r)) is not None:
                seen.put_nowait(f)

        srv, port, seen = await serve(h)
        async with await AsyncNativeClient.connect_tcp("127.0.0.1", port, "token", "k") as c:
            c.timeout(0.2)
            with self.assertRaises(OutcomeUnknownError):
                await within(c.txn({}))
            self.assertEqual((await within(seen.get()))[0], REQUEST)
            self.assertEqual((await within(seen.get()))[0], CANCEL)
        srv.close()

    async def test_a_request_waiting_for_a_stream_slot_ends_at_the_timeout(self):
        # Issue 296: the wait for a max_streams slot had no limit.
        async def h(r, w, seen):
            while (f := await read_frame(r)) is not None:
                seen.put_nowait(f)

        srv, port, seen = await serve(h)
        async with await AsyncNativeClient.connect_tcp("127.0.0.1", port, "token", "k") as c:
            c._slots = asyncio.Semaphore(0)  # the one slot is taken by a request that never ends
            c.timeout(0.3)
            t0 = asyncio.get_running_loop().time()
            with self.assertRaises(UnavailableError) as e:
                await within(c.txn({}), 5)
            self.assertIn("no free stream within 0.3 s", str(e.exception))
            self.assertLess(asyncio.get_running_loop().time() - t0, 3.0)
            self.assertTrue(seen.empty(), "nothing was sent")
            self.assertFalse(c.closed)
        srv.close()

    async def test_a_503_busy_is_sent_again_for_a_write_too(self):
        # Issue 296: seeding processes died on the first 503 busy (retryable, not carried out).
        busy = json.dumps(
            {"type": "https://olivia-db.com/problems/busy", "status": 503, "detail": "d", "retryable": True}
        ).encode()

        async def h(r, w, seen):
            n = 0
            while (f := await read_frame(r)) is not None:
                if f[0] == REQUEST:
                    n += 1
                    seen.put_nowait(f)
                    if n <= 2:
                        w.write(frame(0x14, f[1], (503).to_bytes(2, "big") + bytes([len(busy)]) + busy))
                    else:
                        w.write(frame(JSON, f[1], answer({"ok": True})))
                    await w.drain()

        srv, port, seen = await serve(h)
        async with await AsyncNativeClient.connect_tcp("127.0.0.1", port, "token", "k") as c:
            self.assertEqual(await within(c.txn({})), (200, {"ok": True}))
            self.assertEqual(seen.qsize(), 3)
            c.busy_retry(0)
        srv.close()

    async def test_a_503_busy_is_not_sent_again_at_busy_retry_zero(self):
        busy = json.dumps(
            {"type": "https://olivia-db.com/problems/busy", "status": 503, "detail": "d", "retryable": True}
        ).encode()

        async def h(r, w, seen):
            while (f := await read_frame(r)) is not None:
                if f[0] == REQUEST:
                    seen.put_nowait(f)
                    w.write(frame(0x14, f[1], (503).to_bytes(2, "big") + bytes([len(busy)]) + busy))
                    await w.drain()

        srv, port, seen = await serve(h)
        async with await AsyncNativeClient.connect_tcp("127.0.0.1", port, "token", "k") as c:
            c.busy_retry(0)
            with self.assertRaises(UnavailableError):
                await within(c.txn({}))
            self.assertEqual(seen.qsize(), 1)
        srv.close()

    async def test_a_change_stream_is_read_with_async_for_and_ends_at_end(self):
        async def h(r, w, seen):
            f = await read_frame(r)
            seen.put_nowait(f)
            w.write(frame(CHANGE, f[1], b"\x00") + frame(END, f[1], b""))
            await w.drain()
            while (g := await read_frame(r)) is not None:
                seen.put_nowait(g)

        srv, port, seen = await serve(h)
        async with await AsyncNativeClient.connect_tcp("127.0.0.1", port, "token", "k") as c:
            records = [x async for x in c.changes(["Note/**"], "now")]
            self.assertEqual(len(records), 1)  # one CHANGE, then END ends the loop (the body is not decoded here)
            self.assertEqual((await within(seen.get()))[0], REQUEST)
            await asyncio.sleep(0.2)
            self.assertTrue(seen.empty(), "a stream the server ended needs no CANCEL")
        srv.close()

    async def test_closing_a_waiting_change_stream_sends_cancel(self):
        async def h(r, w, seen):
            while (f := await read_frame(r)) is not None:
                seen.put_nowait(f)

        srv, port, seen = await serve(h)
        async with await AsyncNativeClient.connect_tcp("127.0.0.1", port, "token", "k") as c:
            async with c.changes(["Note/**"], "now"):
                op, stream, _ = await within(seen.get())
                self.assertEqual(op, REQUEST)
            op2, _, body = await within(seen.get())
            self.assertEqual(op2, CANCEL)
            self.assertEqual(int.from_bytes(body, "big"), stream)
        srv.close()

    async def test_a_write_to_a_peer_that_stopped_reading_ends_the_connection(self):
        release = asyncio.Event()

        async def on(r, w):
            await handshake(r, w, 64 << 20)
            w.transport.pause_reading()  # the socket is no longer read: the client's sends back up
            await release.wait()

        srv = await asyncio.start_server(on, "127.0.0.1", 0)
        port = srv.sockets[0].getsockname()[1]
        c = await AsyncNativeClient.connect_tcp("127.0.0.1", port, "token", "k", timeout=0.5)
        with self.assertRaises(OutcomeUnknownError):
            await within(c.write("POST", "Note/N1", {"text": "x" * (24 << 20)}), 20)
        self.assertTrue(c.closed)
        await c.aclose()
        release.set()
        srv.close()

    async def test_a_server_that_never_answers_the_handshake_is_given_up(self):
        async def on(r, w):
            await r.read()

        srv = await asyncio.start_server(on, "127.0.0.1", 0)
        port = srv.sockets[0].getsockname()[1]
        with self.assertRaises(NativeConnectError):
            await within(AsyncNativeClient.connect_tcp("127.0.0.1", port, "token", "k", timeout=0.3))
        srv.close()


ADDR = os.environ.get("OLIVIADB_NATIVE_ADDR")


class Live(unittest.IsolatedAsyncioTestCase):
    async def test_reads_and_writes_are_the_blocking_clients(self):
        if not ADDR:
            self.assertNotEqual(os.environ.get("OLIVIADB_REQUIRE_SERVER"), "1", "OLIVIADB_NATIVE_ADDR is not set")
            self.skipTest("OLIVIADB_NATIVE_ADDR not set")
        host, _, port = ADDR.rpartition(":")
        key = os.environ["OLIVIADB_API_KEY"]
        tls = os.environ.get("OLIVIADB_NATIVE_TLS") == "1"
        ca = os.environ.get("OLIVIADB_CA_FILE")
        if tls:
            c = await AsyncNativeClient.connect_tls(host, int(port), "token", key, ca_file=ca)
            blocking = NativeClient.connect_tls(host, int(port), "token", key, ca_file=ca)
        else:
            c = await AsyncNativeClient.connect_tcp(host, int(port), "token", key)
            blocking = NativeClient.connect_tcp(host, int(port), "token", key)
        path = f"Shelf/a{os.getpid()}"
        async with c:
            changes = c.changes(["Shelf/*"], "now")
            async with changes:
                st, _ = await c.write("POST", path, {"fields": {"label": "Async shelf", "count": 1}})
                self.assertEqual(st, 201)
                rec = await within(changes.__anext__())
                self.assertTrue(rec.to_json())
            want = blocking.get(path).to_json(False)
            got = await asyncio.gather(*[c.get(path) for _ in range(200)])
            self.assertTrue(all(g.to_json(False) == want for g in got))
            with self.assertRaises(Exception) as cm:
                await c.get("Shelf/does-not-exist")
            self.assertEqual(getattr(cm.exception, "status", None), 404)
        blocking.close()


ERROR = 0x14


class AsyncNativeTyped(unittest.IsolatedAsyncioTestCase):
    """The typed ``Db`` over ``AsyncNativeClient`` (``AsyncDb``), reconnecting and tracing
    (OliviaDB/oliviadb#105, #111). The expected frames are those of the spec's section 3."""

    async def test_a_cancelled_typed_call_sends_cancel_for_its_request(self):
        sys.path.insert(0, os.path.dirname(__file__))
        from oliviadb.aio import AsyncDb
        from oliviadb.dsl import Path
        from test_aio import COLL

        async def h(r, w, seen):
            while (f := await read_frame(r)) is not None:
                seen.put_nowait(f)

        srv, port, seen = await serve(h)
        async with await AsyncNativeClient.connect_tcp("127.0.0.1", port, "token", "k") as c:
            adb = AsyncDb.native(c)
            with self.assertRaises(asyncio.TimeoutError):
                await asyncio.wait_for(adb.list(COLL), 0.3)
            self.assertEqual((await within(seen.get()))[0], REQUEST)
            self.assertEqual((await within(seen.get()))[0], CANCEL, "the typed request was cancelled on the server")
        srv.close()
        del Path

    async def test_a_typed_error_answer_is_the_clients_error(self):
        sys.path.insert(0, os.path.dirname(__file__))
        from oliviadb import OliviaDbError
        from oliviadb.aio import AsyncDb
        from test_aio import COLL

        async def h(r, w, seen):
            while (f := await read_frame(r)) is not None:
                if f[0] == REQUEST:
                    text = b'{"title":"not found","status":404,"detail":"no such node"}'
                    w.write(frame(ERROR, f[1], (404).to_bytes(2, "big") + bytes([len(text)]) + text))
                    await w.drain()

        srv, port, _ = await serve(h)
        async with await AsyncNativeClient.connect_tcp("127.0.0.1", port, "token", "k") as c:
            with self.assertRaises(OliviaDbError) as cm:
                await within(AsyncDb.native(c).list(COLL))
            self.assertEqual(cm.exception.status, 404)
        srv.close()

    async def test_the_hooks_see_each_request_and_send_the_traceparent(self):
        got = []

        async def h(r, w, seen):
            while (f := await read_frame(r)) is not None:
                if f[0] == REQUEST:
                    seen.put_nowait(f)
                    w.write(frame(JSON, f[1], answer({"ok": True})))
                    await w.drain()

        srv, port, seen = await serve(h)
        tp = "00-" + "ab" * 16 + "-" + "cd" * 8 + "-01"
        async with await AsyncNativeClient.connect_tcp("127.0.0.1", port, "token", "k") as c:
            c.observe(on_request=got.append, traceparent=lambda: tp)
            await within(c.txn({}))
            _, _, body = await within(seen.get())
            self.assertIn(tp.encode(), body, "the traceparent parameter was sent")
            self.assertEqual(
                [(e.protocol, e.method, e.status, e.traceparent) for e in got], [("native", "TXN", 200, tp)]
            )
            c.observe()
            await within(c.txn({}))
            self.assertEqual(len(got), 1, "no hook, no event")
        srv.close()

    async def test_a_reconnecting_client_sends_a_read_again_and_not_a_write(self):
        from oliviadb.native_async import ReconnectingAsyncNativeClient

        conns = []

        async def on(r, w):
            await handshake(r, w)
            conns.append(1)
            if len(conns) == 1:
                # The first connection takes one request and ends without answering it.
                await read_frame(r)
                w.close()
                return
            while (f := await read_frame(r)) is not None:
                if f[0] == REQUEST:
                    w.write(frame(JSON, f[1], answer({"ok": len(conns)})))
                    await w.drain()

        srv = await asyncio.start_server(on, "127.0.0.1", 0)
        port = srv.sockets[0].getsockname()[1]
        c = ReconnectingAsyncNativeClient.tcp([f"127.0.0.1:{port}"], "token", "k")
        try:
            # A read that got no answer is sent on a new connection ...
            self.assertEqual(await within(c._json(0x01, "Shelf", {}, None)), (200, {"ok": 2}))
            self.assertEqual(len(conns), 2)
            # ... a write that got no answer is not: close the connection under it.
            srv2_conn = c._cur
            assert srv2_conn is not None
            srv2_conn._writer.close()
            await asyncio.sleep(0.1)
            self.assertEqual(await within(c.txn({})), (200, {"ok": 3}), "a write that never left is sent")
        finally:
            await c.aclose()
            srv.close()
        with self.assertRaises(UnavailableError):
            await c.txn({})

    async def test_a_write_that_was_sent_and_got_no_answer_is_outcome_unknown_and_not_repeated(self):
        from oliviadb.native_async import ReconnectingAsyncNativeClient

        conns = []

        async def on(r, w):
            await handshake(r, w)
            conns.append(1)
            await read_frame(r)
            w.close()

        srv = await asyncio.start_server(on, "127.0.0.1", 0)
        port = srv.sockets[0].getsockname()[1]
        c = ReconnectingAsyncNativeClient.tcp([f"127.0.0.1:{port}"], "token", "k")
        try:
            with self.assertRaises(OutcomeUnknownError):
                await within(c.txn({}))
            self.assertEqual(len(conns), 1, "the write was not sent again")
        finally:
            await c.aclose()
            srv.close()


if __name__ == "__main__":
    unittest.main()
