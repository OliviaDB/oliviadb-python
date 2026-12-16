# SPDX-License-Identifier: Apache-2.0
"""OliviaDB/oliviadb#308: the CHANGE frame of an erased data subject has no node (spec
native-protocol.md 6.2: the erased flag, then the node's path, type and key after the parent). It
decodes as the HTTP stream's record with ``"erased": True``; it used to raise "a change without a
node" at the same frame at every resubscribe."""

import unittest
from typing import Any

from oliviadb.dsl import change_of
from oliviadb.native import Change, NativeProtocolError


def _lp(s: str) -> bytes:
    b = s.encode()
    assert len(b) < 128  # a one-byte varint
    return bytes([len(b)]) + b


def _frame(cflags: int, identity: bool) -> bytes:
    body = bytes([cflags]) + _lp("agg_77_0") + (77).to_bytes(8, "big") + bytes([3]) + bytes(16) + _lp("")
    if identity:
        body += _lp("Person/P1") + _lp("Person") + _lp('{"id":"P1"}')
    return body


class ErasedChangeTest(unittest.TestCase):
    def test_an_erased_change_decodes_with_its_identity_and_no_sides(self) -> None:
        j = Change(_frame(4, True), {}).to_json()
        self.assertEqual(
            (j["op"], j["erased"], j["path"], j["type"], j["collection"]),
            ("delete", True, "Person/P1", "Person", "Person"),
        )
        self.assertEqual((j["node_key"], j["position"]), ({"id": "P1"}, "agg_77_0"))
        self.assertNotIn("before", j)
        self.assertNotIn("after", j)

    def test_the_old_frame_that_ends_at_the_parent_means_erased(self) -> None:
        """The 0.5.2 server's frame: no node, no identity (0.5.4 raised "a frame shorter than its fields")."""
        for flags in (0, 4):
            j = Change(_frame(flags, False), {}).to_json()
            self.assertEqual((j["op"], j["erased"], j["path"], j["position"]), ("delete", True, "", "agg_77_0"))
            self.assertNotIn("before", j)

    def test_a_truncated_erased_frame_is_still_an_error(self) -> None:
        with self.assertRaises(NativeProtocolError):
            Change(_frame(4, True)[:-3], {}).to_json()

    def test_the_typed_change_carries_erased(self) -> None:
        c = change_of(Change(_frame(4, False), {}).to_json(), {})
        self.assertTrue(c.erased)
        self.assertEqual((c.op, c.before, c.after), ("delete", None, None))
        known: Any = {"A": object()}
        plain = change_of(
            {"key": "k", "position": "p", "path": "A/1", "type": "A", "op": "delete", "version": 3}, known
        )
        self.assertFalse(plain.erased)


if __name__ == "__main__":
    unittest.main()
