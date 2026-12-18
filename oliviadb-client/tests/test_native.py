# SPDX-License-Identifier: Apache-2.0
"""The native protocol client against a server built from the core (tools/test-server.sh:
OLIVIADB_NATIVE_ADDR, OLIVIADB_API_KEY, and the HTTP server for the comparison, with the schema
tools/sdk.olv). The rows, given as JSON by Rows.to_json, must be the HTTP answer to the same
read; the typed accessors read the values the fixture wrote."""

import json
import os
import socket
import struct
import sys
import threading
import unittest
import urllib.request
from decimal import Decimal

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
from oliviadb import OliviaDbError
from oliviadb.native import Desc, Field, NativeClient, NativeProtocolError, Node, parse_type, trimmed

ADDR = os.environ.get("OLIVIADB_NATIVE_ADDR")
TLS = os.environ.get("OLIVIADB_NATIVE_TLS") == "1"


def connect(host, port):
    """Over TLS with the server's certificate when the server serves it (test-server.sh)."""
    key = os.environ["OLIVIADB_API_KEY"]
    if TLS:
        return NativeClient.connect_tls(host, int(port), "token", key, ca_file=os.environ["OLIVIADB_CA_FILE"])
    return NativeClient.connect_tcp(host, int(port), "token", key)


def alpn_server(protocols):
    """A TLS server for one connection with the wrong certificate and the given ALPN list."""
    import socket
    import ssl

    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    ctx.load_cert_chain(os.environ["OLIVIADB_WRONG_CA_FILE"], os.environ["OLIVIADB_WRONG_KEY_FILE"])
    if protocols:
        ctx.set_alpn_protocols(protocols)
    ls = socket.create_server(("127.0.0.1", 0))

    def serve():
        c, _ = ls.accept()
        try:
            with ctx.wrap_socket(c, server_side=True) as t:
                t.recv(16)
        except OSError:
            pass
        ls.close()

    threading.Thread(target=serve, daemon=True).start()
    return ls.getsockname()[1]


class TlsTest(unittest.TestCase):
    @unittest.skipUnless(ADDR and TLS, "the native protocol is not TLS here")
    def test_the_chain_and_the_name_are_checked(self):
        host, port = ADDR.rsplit(":", 1)
        key = os.environ["OLIVIADB_API_KEY"]
        connect(host, port).close()
        # A CA that did not sign the server's certificate: the handshake fails.
        with self.assertRaisesRegex(ConnectionError, "TLS handshake"):
            NativeClient.connect_tls(host, int(port), "token", key, ca_file=os.environ["OLIVIADB_WRONG_CA_FILE"])
        # The right CA, another name than the certificate's: refused.
        with self.assertRaisesRegex(ConnectionError, "TLS handshake"):
            NativeClient.connect_tls(
                host, int(port), "token", key, ca_file=os.environ["OLIVIADB_CA_FILE"], server_name="other.example"
            )

    @unittest.skipUnless(os.environ.get("OLIVIADB_WRONG_KEY_FILE"), "no test key")
    def test_alpn_oliviadb_1_is_offered_and_required(self):
        ca = os.environ["OLIVIADB_WRONG_CA_FILE"]
        port = alpn_server([])
        with self.assertRaisesRegex(ConnectionError, "ALPN"):
            NativeClient.connect_tls("localhost", port, "token", "k", ca_file=ca)
        # A server that takes only oliviadb/1: the handshake succeeds, then it closes.
        port = alpn_server(["oliviadb/1"])
        with self.assertRaises(Exception) as cm:
            NativeClient.connect_tls("localhost", port, "token", "k", ca_file=ca)
        self.assertNotRegex(str(cm.exception), "ALPN|TLS handshake")


def http(method, path, body=None):
    req = urllib.request.Request(
        os.environ["OLIVIADB_SERVER_URL"] + path,
        method=method,
        data=None if body is None else json.dumps(body).encode(),
        headers={
            "authorization": "Token " + os.environ["OLIVIADB_API_KEY"],
            "accept": "application/json",
            **({"content-type": "application/json"} if body is not None else {}),
        },
    )
    with urllib.request.urlopen(req) as r:
        return json.loads(r.read())


class FindWireTest(unittest.TestCase):
    def test_find_is_route_0x15_with_by_and_key(self):
        """FIND (spec native-protocol.md, route 0x15): the type is the path, `by` and `key`
        are parameters, the key parts percent-encoded, the answer the HTTP route's JSON."""

        def frame(op, stream, body):
            return struct.pack(">IBBI", 6 + len(body), op, 0, stream) + body

        sent = []
        client, server = socket.socketpair()
        server.settimeout(5)

        def reply():
            with server, server.makefile("rb") as r:

                def read():
                    size = struct.unpack(">I", r.read(4))[0]
                    return r.read(size)

                read()  # HELLO
                read()  # AUTH
                server.sendall(frame(2, 1, b"\x00\x01\x04test\x00\x10\x00\x00\x00"))
                server.sendall(frame(4, 1, b"\x01t\x01p"))
                f = read()
                sent.append(f[6:])
                stream = struct.unpack(">I", f[2:6])[0]
                server.sendall(frame(0x13, stream, b'\x00\xc8\x1a{"index":"i","results":[]}'))

        thread = threading.Thread(target=reply, daemon=True)
        thread.start()
        with NativeClient(client, "token", "test") as n:
            self.assertEqual(
                n.find("Shelf/Book", ["isbn"], ["a,b"], {"limit": "5"}), (200, {"index": "i", "results": []})
            )
            with self.assertRaises(ValueError):
                n.find("Shelf", ["a", "b"], ["1"])
        thread.join(timeout=5)
        payload = sent[0]
        self.assertEqual(payload[:2], bytes([0x15, len("Shelf/Book")]))
        self.assertEqual(payload[2 : 2 + len("Shelf/Book")], b"Shelf/Book")
        rest = payload[2 + len("Shelf/Book") :]
        self.assertEqual(rest[0], 3)  # three parameters
        for want in (b"by", b"isbn", b"key", b"a%2Cb", b"limit", b"5"):
            self.assertIn(want, rest)


class AdminWireTest(unittest.TestCase):
    def test_native_admin_routes(self):
        def frame(op, stream, body):
            return struct.pack(">IBBI", 6 + len(body), op, 0, stream) + body

        sent = []
        client, server = socket.socketpair()
        server.settimeout(5)

        def reply():
            with server, server.makefile("rb") as r:

                def read():
                    size = struct.unpack(">I", r.read(4))[0]
                    return r.read(size)

                read()  # HELLO
                read()  # AUTH
                server.sendall(frame(2, 1, b"\x00\x01\x04test\x00\x10\x00\x00\x00"))
                server.sendall(frame(4, 1, b"\x01t\x01p"))
                for _ in range(8):
                    f = read()
                    sent.append(f[6:])
                    stream = struct.unpack(">I", f[2:6])[0]
                    server.sendall(frame(0x13, stream, b'\x00\xc8\x0b{"ok":true}'))

        thread = threading.Thread(target=reply, daemon=True)
        thread.start()
        ident = "sha256:example"
        with NativeClient(client, "token", "test") as n:
            self.assertEqual(
                [
                    n.layout_get(ident),
                    n.admin_layouts(),
                    n.admin_layouts(ident),
                    n.agg_erase_subject("Shelf", "S1"),
                    n.agg_erase_subject("Shelf", "S1", "ae_state"),
                    n.admin_report("stats"),
                    n.admin_report("check"),
                    n.memory_index_purge(),
                ],
                [(200, {"ok": True})] * 8,
            )
            with self.assertRaises(ValueError):
                n.admin_report("typo")
        thread.join(timeout=5)
        self.assertFalse(thread.is_alive())
        self.assertEqual(len(sent), 8)
        for payload, route, path, expected in zip(
            sent,
            [10, 11, 11, 12, 12, 13, 14, 15],
            [ident, "", ident, "", "", "", "", ""],
            [
                None,
                None,
                None,
                {"aggregate": "Shelf", "subject": "S1"},
                # The request_state of a confirmed erasure (the first call only asks).
                {"aggregate": "Shelf", "subject": "S1", "request_state": "ae_state"},
                None,
                None,
                {},
            ],
            strict=True,
        ):
            self.assertEqual(payload[: 2 + len(path)], bytes([route, len(path)]) + path.encode())
            params, size = payload[2 + len(path) : 4 + len(path)]
            data = payload[4 + len(path) :]
            self.assertEqual((params, size), (0, len(data)))
            self.assertEqual(json.loads(data) if data else None, expected)


class NativeTest(unittest.TestCase):
    @unittest.skipUnless(ADDR, "OLIVIADB_NATIVE_ADDR not set")
    def test_a_tree_read_that_each_cuts_is_the_http_answer_with_its_next(self):
        # Core issue 84: the last ROWS frame sets flag bit 5 and carries the cut listings (spec
        # native-protocol.md section 6); a client that did not read it failed with P13.
        host, port = ADDR.rsplit(":", 1)
        with connect(host, port) as n:
            shelf = f"Shelf/c{os.getpid()}"
            http("POST", f"/v1/aggregates/{shelf}", {"fields": {"label": "Cut shelf", "count": 1}})
            for i in range(1, 4):
                http("POST", f"/v1/aggregates/{shelf}/Log", {"fields": {"note": f"note {i}"}})
            http("POST", f"/v1/aggregates/{shelf}/Book/1", {"fields": {"title": "Book", "price": "1.00"}})
            rows = n.get(shelf, {"tree": "true", "each": "2"})
            via_http = http("GET", f"/v1/aggregates/{shelf}?tree=true&each=2")
            self.assertEqual(set(rows.cuts), {f"{shelf}/Log"})
            self.assertEqual(rows.to_json(False)["next"], via_http["next"])
            self.assertEqual(rows.to_json(False), via_http)
            self.assertEqual(len(rows.to_json(False)["children"]["Log"]), 2)
            # No cut: the bit is clear and there is no next.
            whole = n.get(shelf, {"tree": "true", "each": "3"})
            self.assertEqual(whole.cuts, {})
            self.assertNotIn("next", whole.to_json(False))

    @unittest.skipUnless(ADDR, "OLIVIADB_NATIVE_ADDR not set")
    def test_rows_are_the_http_answer_and_fields_read_without_json(self):
        host, port = ADDR.rsplit(":", 1)
        with connect(host, port) as n:
            s = f"p{os.getpid()}"
            shelf = f"Shelf/{s}"
            http("POST", f"/v1/aggregates/{shelf}", {"fields": {"label": "Native  shelf", "count": 3}})
            for isbn, price in ((f"1{s}", "12.50"), (f"2{s}", "-0.07")):
                http(
                    "POST", f"/v1/aggregates/{shelf}/Book/{isbn}", {"fields": {"title": f"Book {isbn}", "price": price}}
                )
            http("POST", f"/v1/aggregates/{shelf}/Log", {"fields": {"note": "first note"}})
            # A tree read: the rows are the HTTP answer.
            rows = n.get(shelf, {"tree": "true"})
            self.assertEqual(rows.to_json(False), http("GET", f"/v1/aggregates/{shelf}?tree=true"))
            # Typed accessors, from the frame's bytes.
            prices = []
            for node in rows.nodes():
                d = node.desc
                if d.type_name == "Shelf":
                    self.assertEqual(node.str(d.field("label")), "Native  shelf")
                    self.assertEqual(node.int(d.field("count")), 3)
                    self.assertEqual((node.depth, node.segment()), (0, s))
                elif d.type_name == "Book":
                    prices.append(node.decimal(d.field("price")))
                elif d.type_name == "Log":
                    self.assertEqual(node.str(d.field("note")), "first note")
                else:
                    self.fail(d.type_name)
            self.assertEqual(prices, [Decimal("12.50"), Decimal("-0.07")])
            # A listing page with its next page, and the listing as the HTTP answer.
            p1 = n.get(f"{shelf}/Book", {"limit": "1"})
            self.assertEqual(p1.to_json(True), http("GET", f"/v1/aggregates/{shelf}/Book?limit=1"))
            self.assertEqual(len(p1.nodes()), 1)
            p2 = n.get(f"{shelf}/Book", {"limit": "1", "after": p1.next})
            self.assertEqual(p2.nodes()[0].segment(), f"2{s}")
            # Many requests at once from several threads on one connection.
            counts = []

            def work():
                counts.append(sum(len(n.get(shelf).nodes()) for _ in range(20)))

            ts = [threading.Thread(target=work) for _ in range(8)]
            for t in ts:
                t.start()
            for t in ts:
                t.join()
            self.assertEqual(sum(counts), 160)
            # An error: the HTTP status.
            with self.assertRaises(OliviaDbError) as e:
                n.get("Shelf/does-not-exist")
            self.assertEqual(e.exception.status, 404)
            # A lookup: the record's root node and the indexed node's path.
            root = n.lookup("book_by_isbn", {"key": f"1{s}"}).nodes()[0]
            self.assertEqual((root.desc.type_name, root.hit), ("Shelf", f"{shelf}/Book/1{s}"))
            # A write over the native protocol (acknowledged in JSON), read back.
            st, _ = n.write("POST", f"{shelf}/Book/3{s}", {"fields": {"title": "Third", "price": "1"}})
            self.assertEqual(st, 201)
            self.assertEqual(len(n.get(f"{shelf}/Book").nodes()), 3)

    @unittest.skipUnless(ADDR and TLS, "the native protocol is not TLS here")
    def test_one_transaction_writes_two_records(self):
        """spec/schema.md 6.2: under txn scope cross (profile sdk of tools/sdk.olv) one ``txn``
        writes two shelves, all or none; the typed layer's ``Db.txn`` sends exactly this."""
        host, port = ADDR.rsplit(":", 1)
        with connect(host, port) as n:
            a, b = f"Shelf/x{os.getpid()}", f"Shelf/y{os.getpid()}"
            for s in (a, b):
                http("POST", f"/v1/aggregates/{s}", {"fields": {"label": "Cross", "count": 1}})
            st, r = n.txn(
                {
                    "ops": [
                        {"op": "update", "path": a, "add": {"count": -1}},
                        {"op": "update", "path": b, "add": {"count": 1}},
                    ]
                }
            )
            self.assertEqual(st, 200, r)
            counts = [http("GET", f"/v1/aggregates/{s}")["fields"]["count"] for s in (a, b)]
            self.assertEqual(counts, [0, 2])
            # The second shelf has no such book (404): the first shelf is not changed either.
            with self.assertRaises(OliviaDbError) as e:
                n.txn(
                    {
                        "ops": [
                            {"op": "update", "path": a, "add": {"count": 5}},
                            {"op": "update", "path": f"{b}/Book/0000000000000", "fields": {"price": "1"}},
                        ]
                    }
                )
            self.assertEqual(e.exception.status, 404)
            self.assertEqual(http("GET", f"/v1/aggregates/{a}")["fields"]["count"], 0)

    def test_trimmed_fixed_strings_read_as_their_text(self):
        """Spec native-protocol.md section 6.3: fixed strings arrive trimmed; the rest follows them."""

        def f(number, t, tail, offset, length, shown):
            return Field(number, f"f{number}", parse_type(t), tail, offset, length, 0, shown)

        fields = [
            f(1, "string(6)", False, 0, 6, 1),
            f(2, "int32", False, 6, 4, 1),
            f(3, "string(6)", False, 10, 6, 0),
            f(4, "text", True, 0, 0, 1),
        ]
        d = Desc("", "A", 0, False, [], 16, fields, [], {})
        # "ab" (stored "ab    "), the int -2, a hidden string (length 0), the text "xyz".
        data = bytes([2, 97, 98]) + (-2).to_bytes(4, "big", signed=True) + bytes([0, 3, 120, 121, 122])
        n = Node(d, 0, b"", data, trimmed(d, data), [], None, None, None, None)
        self.assertEqual(n.str(fields[0]), "ab")
        self.assertEqual(n.int(fields[1]), -2)
        self.assertIsNone(n.str(fields[2]))
        self.assertEqual(n.str(fields[3]), "xyz")
        # P13: a length above n, a value cut inside the fixed area.
        with self.assertRaises(NativeProtocolError):
            trimmed(d, bytes([7, 97]))
        with self.assertRaises(NativeProtocolError):
            trimmed(d, bytes([2, 97, 98, 0, 0]))


if __name__ == "__main__":
    unittest.main()
