# SPDX-License-Identifier: Apache-2.0
"""``to_json(False)`` is for a node read; of a listing's answer it is the caller's mistake and says
so (OliviaDB/oliviadb#952). The answers are built from the "valid" case of
conformance/native-refusals.json: a head of 14 bytes (flags, version, base) and one node."""

import json
import pathlib
import unittest

from oliviadb.native import Rows, _describe

RAW = (pathlib.Path(__file__).parent / "conformance" / "native-refusals.json").read_bytes()
VALID = next(c for c in json.loads(RAW)["cases"] if c["name"] == "valid")
ID, DESC = _describe(bytes.fromhex(VALID["describe"]))
ONE = bytes.fromhex(VALID["rows"])
HEAD, NODE = ONE[:14], ONE[14:]


def answer(body: bytes) -> Rows:
    return Rows(frames=[(body, {ID: DESC})])


class ListingJson(unittest.TestCase):
    def test_a_node_read_gives_its_node(self):
        self.assertEqual(answer(HEAD + NODE).to_json(False)["path"], "Acct/A00001")

    def test_a_listing_is_not_a_node_read(self):
        for count in (0, 2):
            with self.subTest(nodes=count):
                r = answer(HEAD + NODE * count)
                with self.assertRaisesRegex(ValueError, "pass true to to_json"):
                    r.to_json(False)
                self.assertEqual(len(r.to_json(True)["nodes"]), count)

    def test_a_listing_with_a_next_page_is_not_a_node_read(self):
        r = answer(HEAD + NODE)
        r.next = "A00001"
        with self.assertRaises(ValueError):
            r.to_json(False)


if __name__ == "__main__":
    unittest.main()
