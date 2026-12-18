# SPDX-License-Identifier: Apache-2.0
"""OliviaDB/oliviadb#325: ``as_of`` takes a time as well as a version. The network API reads
``as_of=2026-11-30T23:59:59Z`` (docs/network-api.md, "Native aggregates": RFC 3339 with ``Z`` or an
offset) as the newest state at that instant, so the client sends the instant in UTC and never the
text ``str(datetime)`` gives (a space, no ``Z``). A time without a zone is refused before a request."""

from __future__ import annotations

import datetime as dt
import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
sys.path.insert(0, os.path.dirname(__file__))

from oliviadb.dsl import Db, Path, as_of_text
from test_typed_grants import SHELF, FakeNative, Shelves

COLL = Shelves(Path.root("Shelf"), SHELF)
UTC = dt.timezone.utc


class AsOfTimeTest(unittest.TestCase):
    def test_text_of_a_version_and_of_times(self) -> None:
        self.assertEqual(as_of_text(7), "7")
        self.assertEqual(as_of_text(dt.datetime(2026, 11, 30, 23, 59, 59, tzinfo=UTC)), "2026-11-30T23:59:59.000000Z")
        plus1 = dt.timezone(dt.timedelta(hours=1))
        self.assertEqual(
            as_of_text(dt.datetime(2026, 12, 1, 0, 59, 59, 5, tzinfo=plus1)), "2026-11-30T23:59:59.000005Z"
        )

    def test_refused_values(self) -> None:
        for bad in (dt.datetime(2026, 1, 1), True, -1, "2026-01-01T00:00:00Z", 1.5):
            with self.assertRaises(ValueError, msg=repr(bad)):
                as_of_text(bad)  # type: ignore[arg-type]

    def test_reads_and_listings_send_the_instant(self) -> None:
        t = dt.datetime(2026, 11, 30, 23, 59, 59, tzinfo=UTC)
        want = "2026-11-30T23:59:59.000000Z"
        n = FakeNative()
        db = Db(n)
        db.list(COLL, limit=5, as_of=t)
        self.assertEqual(n.gets[-1][1]["as_of"], want)
        with self.assertRaises(ValueError):
            db.list(COLL, as_of=dt.datetime(2026, 1, 1))
        self.assertEqual(len(n.gets), 1)


if __name__ == "__main__":
    unittest.main()
