# SPDX-License-Identifier: Apache-2.0
"""OliviaDB/oliviadb#341: RFC 3339 5.6 timestamps in the typed DSL. Unix time:
2000-02-29T00:00:00Z is 951782400 seconds."""

import datetime as dt
import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from oliviadb.dsl import _ts_parse, c_date
from oliviadb.v2 import V2Error, dec_parse, dec_rescale

BASE = dt.datetime(2000, 2, 29, tzinfo=dt.timezone.utc)


class TimestampParseTest(unittest.TestCase):
    def test_offset_is_normalised_to_utc(self) -> None:
        self.assertEqual(_ts_parse("2000-02-29T02:00:00+02:00"), BASE)
        self.assertEqual(_ts_parse("2000-02-28T18:30:00-05:30"), BASE)

    def test_lower_case_t_and_z(self) -> None:
        self.assertEqual(_ts_parse("2000-02-29t00:00:00z"), BASE)

    def test_long_fraction_is_truncated_to_microseconds(self) -> None:
        self.assertEqual(_ts_parse("2000-02-29T00:00:00.123456789Z"), BASE.replace(microsecond=123456))

    def test_refused(self) -> None:
        for bad in (
            "2026-02-31T00:00:00Z",
            "2000-02-29T00:00:00",
            "2000-02-29T00:00:00+24:00",
            "2000-02-29T00:00:00Z\n",
            "2000-02-29T00:00:00.Z",
        ):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                _ts_parse(bad)

    def test_date_accepts_only_yyyy_mm_dd(self) -> None:
        self.assertEqual(c_date("2024-02-29"), dt.date(2024, 2, 29))
        # Python 3.11+ `date.fromisoformat` accepts 10-character ISO week dates like `2026-W01-1`;
        # the wire form is `YYYY-MM-DD` only (RFC 3339 5.6; OliviaDB/oliviadb#341).
        for bad in ("2026-02-31", "2026-W01-1", "2026-W01-7"):
            with self.subTest(bad=bad):
                self.assertIsNone(c_date(bad))

    def test_dec_rescale_rejects_bad_scale(self) -> None:
        d = dec_parse("1.20")
        for bad_scale in (-1, 64, True, 1.5):
            with self.subTest(scale=bad_scale), self.assertRaises((V2Error, TypeError)):
                dec_rescale(d, bad_scale, "exact")  # type: ignore[arg-type]
        with self.assertRaises(ValueError):
            dec_rescale(d, 1, "nearest")  # type: ignore[arg-type]
