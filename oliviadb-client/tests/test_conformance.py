# SPDX-License-Identifier: Apache-2.0
"""The cross-language conformance cases of the specification (OliviaDB/oliviadb#150):
`conformance/value-text.json`, kept here as a copy because CI has no checkout of the specification.
The expected texts were computed outside OliviaDB (Python's decimal and datetime; see the specification's
conformance/README.md). The copy's hash is pinned: change the file and the hash together when the
specification's file changes."""

import hashlib
import json
import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
from oliviadb.native import date_text, decimal_text, timestamp_text

FILE = os.path.join(os.path.dirname(__file__), "conformance", "value-text.json")
# SHA-256 of conformance/value-text.json in oliviadb-spec.
PINNED = "a5f3a98c3e850844ebdcadcb2f57cc93e31169f68e330550d53745d89b77b8b8"


class ValueText(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        with open(FILE, "rb") as f:
            raw = f.read()
        assert hashlib.sha256(raw).hexdigest() == PINNED, "the copy differs from the specification's file: update both"
        cls.doc = json.loads(raw)
        assert cls.doc["version"] == 1, "a conformance version this client does not know"

    def test_decimal_text(self):
        for c in self.doc["decimal"]:
            self.assertEqual(decimal_text(int(c["unscaled"]), c["scale"]), c["text"], c)

    def test_date_text(self):
        for c in self.doc["date"]:
            self.assertEqual(date_text(c["days"]), c["text"], c)

    def test_timestamp_text(self):
        for c in self.doc["timestamp"]:
            self.assertEqual(timestamp_text(int(c["micros"])), c["text"], c)


if __name__ == "__main__":
    unittest.main()
