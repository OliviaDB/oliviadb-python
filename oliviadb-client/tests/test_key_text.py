# SPDX-License-Identifier: Apache-2.0
"""The text of a key: ``conformance/key-text.json``, the specification's cases, which the server
and every client read."""

from __future__ import annotations

import hashlib
import json
import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from oliviadb import v2

PATH = os.path.join(os.path.dirname(__file__), "conformance", "key-text.json")
HASH = "89c4bec1c28cec1bfb09cf58946ff389f19add63c4a930e5aeb44746f30639c7"


class KeyTextCases(unittest.TestCase):
    def test_the_shared_cases(self) -> None:
        with open(PATH, "rb") as f:
            raw = f.read()
        self.assertEqual(hashlib.sha256(raw).hexdigest(), HASH)
        cases = json.loads(raw)
        self.assertEqual(cases["version"], 1)
        for case in cases["write"]:
            self.assertEqual(v2.encode_key(case["levels"]), case["text"])
        for case in cases["write"] + cases["read"]:
            self.assertEqual(v2.parse_key(case["text"]), case["levels"])
        for text in cases["refuse"]:
            with self.assertRaises(v2.V2Error, msg=text):
                v2.parse_key(text)


if __name__ == "__main__":
    unittest.main()
