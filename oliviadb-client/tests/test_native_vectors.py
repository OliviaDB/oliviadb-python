# SPDX-License-Identifier: Apache-2.0
"""The byte-level vectors of the native protocol (OliviaDB/oliviadb#437): `conformance/native-frames.json`,
kept here as a copy because CI has no checkout of the specification. The bytes were written from the
specification by an encoder of its own (conformance/native_frame_vectors.py in oliviadb-spec). The copy's
hash is pinned: change the file and the hash together when the specification's file changes. DL/I frames
are not read here: the Python DL/I binding speaks to the C library, not to these frames."""

import hashlib
import json
import os
import sys
import unittest
from decimal import Decimal

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
from oliviadb import native as n

FILE = os.path.join(os.path.dirname(__file__), "conformance", "native-frames.json")
# SHA-256 of conformance/native-frames.json in oliviadb-spec.
PINNED = "b616bddf8dd83edb98dc04c323bfb6e9f2f798be87ead12cdad34ed2466d305c"


def hexb(s: str) -> bytes:
    return bytes.fromhex(s)


class NativeVectors(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        with open(FILE, "rb") as f:
            raw = f.read()
        assert hashlib.sha256(raw).hexdigest() == PINNED, "the copy differs from the specification's file: update both"
        cls.doc = json.loads(raw)
        assert cls.doc["version"] == 1, "a conformance version this client does not know"
        cls.msgs = {m["name"]: m for m in cls.doc["messages"]}

    def body(self, name):
        return hexb(self.msgs[name]["body"])

    def descs(self):
        i, d = n._describe(self.body("describe"))
        return {i: d}

    def rows(self, name):
        return n.Rows(frames=[(self.body(name), self.descs())])

    def test_varints_and_frames(self):
        for c in self.doc["varints"]:
            v = int(c["value"])
            self.assertEqual(n._varint(v), hexb(c["hex"]), c)
            r = n._Rd(hexb(c["hex"]))
            self.assertEqual(r.varint(), v, c)
            self.assertTrue(r.done(), c)
        for c in self.doc["frames"] + self.doc["messages"]:
            if c["flags"] == 0:
                self.assertEqual(n._frame(c["op"], c["stream"], hexb(c["body"])), hexb(c["bytes"]), c["name"])
            # the frame as bytes: length, op, flags, stream, then the body
            b = hexb(c["bytes"])
            self.assertEqual(int.from_bytes(b[:4], "big"), len(b) - 4, c["name"])
            self.assertEqual(
                (b[4], b[5], int.from_bytes(b[6:10], "big"), b[10:]),
                (c["op"], c["flags"], c["stream"], hexb(c["body"])),
                c["name"],
            )

    def test_descriptors(self):
        layout = bytes(range(32)).hex()
        for name, did, presence in (("describe", 1, None), ("describe-with-presence", 2, (18, 0))):
            i, d = n._describe(self.body(name))
            self.assertEqual((i, d.layout, d.type_path), (did, "sha256:" + layout, "Account"), name)
            self.assertEqual([k.name for k in d.key], ["id"], name)
            got = [
                (f.number, f.name, f.type_text, f.tail, f.offset, f.length, f.scale, f.shown, f.presence)
                for f in d.fields
            ]
            want = [
                (1, "name", "string(4)", False, 0, 4, 0, 1, None),
                (2, "ssn", "string(4)", False, 4, 4, 0, 2, None),
                (3, "balance", "decimal(18,2)", False, 8, 10, 2, 1, presence),
            ]
            self.assertEqual(got, want, name)

    def test_rows(self):
        r = self.rows("rows-first")
        _, version, nxt, base, applied, tokens, cuts = n._head(r.frames[0][0])
        self.assertEqual((version, nxt, base, applied, tokens, cuts), (None, None, "", None, None, {}))
        (node,) = r.nodes()
        d = node.desc
        self.assertEqual((node.depth, node.key), (0, hexb("010041310001")))
        self.assertEqual(node.str(d.field("name")), "Ann")
        self.assertEqual(node.decimal(d.field("balance")), Decimal("12345.67"))
        self.assertEqual(node.key_parts(), ["A1"])
        r = self.rows("rows-last")
        _, version, nxt, base, _, _, cuts = n._head(r.frames[0][0])
        self.assertEqual((version, nxt, base, cuts), (100, "A2", None, {"Account/A1/Entry": "7"}))
        (node,) = r.nodes()
        self.assertEqual(node.lists, ["Entry"])
        self.assertEqual(node.json(node.desc.field("ssn")), "***")
        r = self.rows("rows-search")
        self.assertEqual(n._head(r.frames[0][0])[5], 42)
        (node,) = r.nodes()
        self.assertEqual((node.parent, node.score), ("Account/A1", 1.5))
        r = self.rows("rows-lookup")
        self.assertEqual(n._head(r.frames[0][0])[4], (55, True))
        a, b = list(r.entries())
        self.assertEqual(a.hit, "Account/A1/Entry/1")
        self.assertEqual((b.path, b.hit_path), ("Account/A9", "Account/A9/Entry/2"))

    def test_changes(self):
        key = "a0a1a2a3a4a5a6a7a8a9aaabacadaeaf"
        for name, pos, op, version, sides in (
            ("change-insert", "p1", "insert", 7, (False, True)),
            ("change-replace", "p2", "replace", 8, (True, True)),
        ):
            j = n.Change(self.body(name), self.descs()).to_json()
            self.assertEqual((j["position"], j["op"], j["key"], j["version"]), (pos, op, key, version), name)
            self.assertEqual(("before" in j, "after" in j), sides, name)
            self.assertEqual(j["after"]["name"], "Ann", name)
        j = n.Change(self.body("change-erased"), self.descs()).to_json()
        self.assertEqual(
            (j["erased"], j["op"], j["path"], j["type"], j["node_key"]),
            (True, "delete", "Account/A1", "Account", {"id": "A1"}),
        )


if __name__ == "__main__":
    unittest.main()
