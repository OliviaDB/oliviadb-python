# SPDX-License-Identifier: Apache-2.0
"""What the parsers of dates, timestamps and decimals take and refuse (OliviaDB/oliviadb#341):
`conformance/value-parse.json` of the specification, kept here as a copy with its hash pinned."""

import datetime as dt
import hashlib
import json
import os
import sys
import unittest
from decimal import Decimal

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
from oliviadb import dsl, v2

FILE = os.path.join(os.path.dirname(__file__), "conformance", "value-parse.json")
# SHA-256 of conformance/value-parse.json in oliviadb-spec.
PINNED = "d3c909e50457a058f500776ce8fd69a3ec6a146e6788740dcd88679f499e9e12"
EPOCH = dt.datetime(1970, 1, 1, tzinfo=dt.timezone.utc)


def micros(t: dt.datetime) -> str:
    return str((t - EPOCH) // dt.timedelta(microseconds=1))


class ValueParse(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        with open(FILE, "rb") as f:
            raw = f.read()
        assert hashlib.sha256(raw).hexdigest() == PINNED, "the copy differs from the specification's file: update both"
        cls.doc = json.loads(raw)
        assert cls.doc["version"] == 1, "a conformance version this client does not know"

    def refused(self, parse, text):
        with self.subTest(parser=parse.__name__, text=text):
            try:
                got = parse(text)
            except (v2.V2Error, ValueError):
                return
            self.assertIsNone(got)

    def test_date(self):
        for c in self.doc["date"]["accept"]:
            want = dt.date(1970, 1, 1) + dt.timedelta(days=c["days"])
            self.assertEqual(dsl.c_date(c["text"]), want, c)
            self.assertEqual(v2._date(c["text"]), want, c)
        for text in self.doc["date"]["refuse"]:
            self.refused(dsl.c_date, text)
            self.refused(v2._date, text)

    def test_timestamp(self):
        for c in self.doc["timestamp"]["accept"]:
            self.assertEqual(micros(dsl.c_ts(c["text"])), c["micros"], c)
            self.assertEqual(micros(v2._timestamp(c["text"])), c["micros"], c)
        for text in self.doc["timestamp"]["refuse"]:
            self.refused(dsl.c_ts, text)
            self.refused(v2._timestamp, text)
        # A `datetime` has no year 0 and ends with 9999, so these cannot be read either; none may
        # escape as another error.
        for text in self.doc["timestamp"]["refuse_outside_range"]:
            self.refused(dsl.c_ts, text)
            self.refused(v2._timestamp, text)

    def test_decimal(self):
        for c in self.doc["decimal"]["accept"]:
            want = Decimal(f"{c['unscaled']}E-{c['scale']}")
            self.assertEqual(dsl.c_dec(c["text"]), want, c)
            self.assertEqual(v2.dec_parse(c["text"]), want, c)
        for text in self.doc["decimal"]["refuse"]:
            self.refused(dsl.c_dec, text)
            self.refused(v2.dec_parse, text)

    def test_integer_text_is_ascii(self):
        self.refused(dsl.c_int, "\u0661\u0662")
        self.refused(v2.int_codec(64, True).decode, "\u0661\u0662")


if __name__ == "__main__":
    unittest.main()
