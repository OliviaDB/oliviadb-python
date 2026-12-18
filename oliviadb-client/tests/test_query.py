# SPDX-License-Identifier: Apache-2.0
"""OliviaDB/oliviadb#114: ``where`` on a listing, ``count`` and index ranges are the parameters of
the read routes (core spec/native-protocol.md 4.4 and 4.5). The server answers are written out here
as the spec defines them; the tests check what the client sends and how it adds the pages up."""

from __future__ import annotations

import os
import sys
import unittest
from dataclasses import dataclass
from datetime import date
from decimal import Decimal
from typing import Any

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from oliviadb.dsl import (
    Db,
    DecodeError,
    F,
    Field,
    Listable,
    Many,
    ModelType,
    Path,
    SumField,
    c_date,
    c_dec,
    c_int,
    c_str,
    where_text,
)


@dataclass(frozen=True, kw_only=True)
class Note:
    id: str
    path: str | None = None


NOTE: ModelType[Note] = ModelType(
    tpath="Note",
    layout="sha256:00",
    cls=Note,
    numbered=(),
    key={"id": F("id", c_str)},
    twin=False,
    fields={},
    children={},
    decl={},
    writable=(),
)


class Notes(Listable[Note, Any]):
    pass


class FakeNative:
    """Answers `count` with the next of a script and records every request."""

    def __init__(self, counts: list[dict[str, Any]]) -> None:
        self.counts = counts
        self.sent: list[tuple[int, str, dict[str, str]]] = []

    def _json(self, route: int, path: str, params: dict[str, str], body: Any) -> tuple[int, Any]:
        self.sent.append((route, path, dict(params)))
        return 200, self.counts.pop(0)


class QueryTest(unittest.TestCase):
    def test_where_is_json_with_exact_values(self) -> None:
        self.assertEqual(
            where_text(
                {"pinned": True, "amount": {"ge": Decimal("1.00"), "lt": Decimal("5.5")}, "on": date(2026, 1, 2)}
            ),
            '{"pinned":true,"amount":{"ge":"1.00","lt":"5.5"},"on":"2026-01-02"}',
        )
        with self.assertRaises(TypeError):
            where_text({"x": object()})

    def test_where_takes_references_comparisons_and_enum_members(self) -> None:
        import enum

        from oliviadb.dsl import Cmp, Ref

        class Status(enum.Enum):
            OPEN = "open"

        self.assertEqual(
            where_text({"merchant": Ref("M1"), "other": Cmp(ne=Ref("M2")), "status": Status.OPEN}),
            '{"merchant":"M1","other":{"ne":"M2"},"status":"open"}',
        )

    def test_where_encodes_an_instant_and_a_decimal_as_check_and_writes_do(self) -> None:
        # OliviaDB/oliviadb#342. The network API's timestamp is RFC 3339 UTC with six fraction
        # digits and ``Z`` (docs/network-api.md), as ``Cmp`` and ``check`` send it; the server
        # compares timestamps as instants, so the one value must be one text. A decimal is plain
        # notation, never an exponent.
        from datetime import datetime, timedelta, timezone

        from oliviadb.dsl import Cmp

        t = datetime(2026, 1, 1, 12, tzinfo=timezone.utc)
        want = '{"posted":"2026-01-01T12:00:00.000000Z"}'
        self.assertEqual(where_text({"posted": t}), want)
        self.assertEqual(where_text({"posted": Cmp(eq=t)}), '{"posted":{"eq":"2026-01-01T12:00:00.000000Z"}}')
        # An offset instant is the same instant in UTC.
        self.assertEqual(where_text({"posted": t.astimezone(timezone(timedelta(hours=2)))}), want)
        self.assertEqual(where_text({"amount": Decimal("1E+2")}), '{"amount":"100"}')
        # A naive datetime has no instant: refused, as a write refuses it.
        with self.assertRaises(ValueError):
            where_text({"posted": datetime(2026, 1, 1, 12)})

    def test_count_follows_next_at_one_version(self) -> None:
        n = FakeNative(
            [
                {"count": 4, "scanned": 10, "next": "k10", "version": 7},
                {"count": 3, "scanned": 10, "next": "k20", "version": 7},
                {"count": 1, "scanned": 2, "next": None, "version": 7},
            ]
        )
        total = Db(n).count(Notes(Path.root("Note"), NOTE), where={"pinned": True}, limit=10)  # type: ignore[arg-type]
        self.assertEqual(total, 8)
        self.assertEqual([s[0] for s in n.sent], [1, 1, 1])
        self.assertEqual(n.sent[0][2], {"where": '{"pinned":true}', "limit": "10", "count": "true"})
        # The first page's version pins the others.
        self.assertEqual([s[2].get("as_of") for s in n.sent], [None, "7", "7"])
        self.assertEqual([s[2].get("after") for s in n.sent], [None, "k10", "k20"])

    def test_aggregates_send_the_range_of_the_listing(self) -> None:
        """``count``, ``sum``, ``min`` and ``max`` take ``to`` and ``prefix`` as ``list`` does, and send
        them on every page (OliviaDB/oliviadb#114, #262; core spec/native-protocol.md 4.4, 4.7)."""
        notes = Notes(Path.root("Note"), NOTE)
        want = {"to": "2026-03", "prefix": "2026", "count": "true"}
        c = FakeNative([{"count": 2, "next": "k", "version": 1}, {"count": 1, "next": None, "version": 1}])
        self.assertEqual(Db(c).count(notes, to="2026-03", prefix="2026"), 3)  # type: ignore[arg-type]
        for _, _, q in c.sent:
            self.assertEqual({k: q.get(k) for k in want}, want)
        for op in ("sum", "min", "max"):
            n = FakeNative([AggregateTest.page(op, "qty", "4", None)])
            db = Db(n)
            f = SumField("qty", c_int)
            if op == "sum":
                db.sum(notes, f, to="b", prefix="a")  # type: ignore[arg-type]
            else:
                getattr(db, op)(notes, f, to="b", prefix="a")
            q = n.sent[0][2]
            self.assertEqual((q.get("to"), q.get("prefix"), q.get("aggregate")), ("b", "a", f"{op}:qty"))

    def test_decode_and_schema_errors_are_oliviadb_errors(self) -> None:
        from oliviadb import OliviaDbError
        from oliviadb.dsl import SchemaMismatchError

        for cls in (DecodeError, SchemaMismatchError):
            e = cls("what went wrong")
            self.assertIsInstance(e, OliviaDbError)
            self.assertEqual((e.status, str(e)), (0, "what went wrong"))
            self.assertFalse(e.retryable)

    def test_lookup_count_sends_the_range(self) -> None:
        n = FakeNative([{"index": "ix", "count": 2, "scanned": 2, "next": None, "version": 3}])
        k: Many[Note] = Many("note_by_tag", ["T:1"], NOTE)
        self.assertEqual(Db(n).lookup_count(k, from_=["2026-02-01"], to=["2026-03-01"], limit=50), 2)
        self.assertEqual(
            n.sent,
            [
                (
                    2,
                    "note_by_tag",
                    {"key": "T:1", "from": "2026-02-01", "to": "2026-03-01", "limit": "50", "count": "true"},
                )
            ],
        )


if __name__ == "__main__":
    unittest.main()


class AggregateTest(unittest.TestCase):
    """OliviaDB/oliviadb#114: ``sum``, ``min`` and ``max`` send ``aggregate=OP:FIELD`` and combine the
    pages (core spec/native-protocol.md 4.7: the sum of the pages' sums, the least of their minimums)."""

    @staticmethod
    def page(op: str, field: str, value: Any, nxt: str | None, values: int = 1) -> dict[str, Any]:
        return {
            "count": 2,
            "scanned": 2,
            "next": nxt,
            "version": 9,
            "aggregate": {"op": op, "field": field, "value": value, "values": values},
        }

    def test_decimal_sum_is_exact_across_pages_at_one_version(self) -> None:
        n = FakeNative(
            [
                self.page("sum", "amount", "0.10", "k2"),
                self.page("sum", "amount", "0.20", "k4"),
                self.page("sum", "amount", None, None, 0),
            ]
        )
        total = Db(n).sum(Notes(Path.root("Note"), NOTE), SumField("amount", c_dec), limit=2)  # type: ignore[arg-type]
        self.assertEqual(total, Decimal("0.30"))
        self.assertEqual(n.sent[0][2], {"limit": "2", "aggregate": "sum:amount", "count": "true"})
        self.assertEqual([s[2].get("as_of") for s in n.sent], [None, "9", "9"])
        self.assertEqual([s[2].get("after") for s in n.sent], [None, "k2", "k4"])

    def test_a_38_digit_total_is_not_rounded(self) -> None:
        big = "9" * 36 + ".75"
        n = FakeNative([self.page("sum", "amount", big, "k"), self.page("sum", "amount", "0.50", None)])
        total = Db(n).sum(Notes(Path.root("Note"), NOTE), SumField("amount", c_dec), limit=1)  # type: ignore[arg-type]
        self.assertEqual(total, Decimal("1" + "0" * 36 + ".25"))

    def test_integer_sum_is_an_int_and_none_is_none(self) -> None:
        n = FakeNative(
            [
                self.page("sum", "qty", "170141183460469231731687303715884105727", "k"),
                self.page("sum", "qty", "1", None),
            ]
        )
        total = Db(n).sum(Notes(Path.root("Note"), NOTE), SumField("qty", c_int))  # type: ignore[arg-type]
        self.assertEqual(total, 170141183460469231731687303715884105728)
        empty = FakeNative([self.page("sum", "qty", None, None, 0)])
        self.assertIsNone(Db(empty).sum(Notes(Path.root("Note"), NOTE), SumField("qty", c_int)))  # type: ignore[arg-type]

    def test_min_and_max_take_the_field_own_type(self) -> None:
        d = Field("booked", c_date)
        lo = FakeNative([self.page("min", "booked", "2026-03-01", "k"), self.page("min", "booked", "2026-02-01", None)])
        self.assertEqual(Db(lo).min(Notes(Path.root("Note"), NOTE), d), date(2026, 2, 1))  # type: ignore[arg-type]
        hi = FakeNative([self.page("max", "booked", "2026-03-01", "k"), self.page("max", "booked", "2026-02-01", None)])
        self.assertEqual(Db(hi).max(Notes(Path.root("Note"), NOTE), d), date(2026, 3, 1))  # type: ignore[arg-type]
        self.assertEqual(hi.sent[0][2]["aggregate"], "max:booked")

    def test_an_answer_without_the_aggregate_is_a_decode_error(self) -> None:
        n = FakeNative([{"count": 1, "scanned": 1, "next": None, "version": 1}])
        with self.assertRaises(DecodeError):
            Db(n).min(Notes(Path.root("Note"), NOTE), Field("booked", c_date))  # type: ignore[arg-type]


class _Val(str):
    """A page's aggregate value that counts how many are alive at once."""

    live = 0
    peak = 0

    def __new__(cls, s: str) -> _Val:
        o = super().__new__(cls, s)
        cls.live += 1
        cls.peak = max(cls.peak, cls.live)
        return o

    def __del__(self) -> None:
        type(self).live -= 1


class StreamingNative:
    """Makes the pages one by one (nothing is kept here) so that what the client retains shows."""

    def __init__(self, pages: int, value: Any, fail_at: int | None = None) -> None:
        self.pages, self.value, self.fail_at = pages, value, fail_at
        self.sent = 0

    def _json(self, route: int, path: str, params: dict[str, str], body: Any) -> tuple[int, Any]:
        i = self.sent
        self.sent += 1
        if i == self.fail_at:
            raise RuntimeError("transport failed")
        v = self.value(i)
        return 200, {
            "count": 1,
            "scanned": 1,
            "next": f"k{i + 1}" if i + 1 < self.pages else None,
            "version": 9,
            "aggregate": {"op": "x", "field": "f", "value": None if v is None else _Val(v), "values": 1},
        }


class FoldedAggregateTest(unittest.TestCase):
    """OliviaDB/oliviadb#233: the pages are folded as they arrive; the results are the same."""

    notes = Notes(Path.root("Note"), NOTE)  # type: ignore[arg-type]

    def setUp(self) -> None:
        _Val.live = _Val.peak = 0

    def test_a_many_page_sum_keeps_no_page_value(self) -> None:
        n = StreamingNative(2000, lambda i: None if i % 7 == 0 else f"{i}.25")
        total = Db(n).sum(self.notes, SumField("amount", c_dec), limit=1)  # type: ignore[arg-type]
        self.assertEqual(total, sum((Decimal(f"{i}.25") for i in range(2000) if i % 7), Decimal(0)))
        self.assertEqual(n.sent, 2000)
        self.assertLessEqual(_Val.peak, 3)

    def test_a_many_page_integer_sum_keeps_no_page_value(self) -> None:
        n = StreamingNative(2000, lambda i: str(i))
        self.assertEqual(Db(n).sum(self.notes, SumField("qty", c_int)), sum(range(2000)))  # type: ignore[arg-type]
        self.assertLessEqual(_Val.peak, 3)

    def test_min_and_max_over_many_pages_keep_no_page_value(self) -> None:
        d = Field("booked", c_date)
        days = lambda i: date.fromordinal(739000 + (i * 37) % 1999).isoformat()  # noqa: E731
        lo = StreamingNative(2000, days)
        self.assertEqual(Db(lo).min(self.notes, d), min(date.fromisoformat(days(i)) for i in range(2000)))  # type: ignore[arg-type]
        self.assertLessEqual(_Val.peak, 3)
        hi = StreamingNative(2000, days)
        self.assertEqual(Db(hi).max(self.notes, d), max(date.fromisoformat(days(i)) for i in range(2000)))  # type: ignore[arg-type]
        self.assertLessEqual(_Val.peak, 3)

    def test_text_extremes_are_in_utf8_byte_order(self) -> None:
        # U+FF5E (UTF-8 EF BD 9E) sorts before U+1F600 (F0 9F 98 80) by bytes and by code point,
        # while UTF-16 order would put the emoji first.
        words = ["\U0001f600", chr(0xFF5E)]
        t = Field("title", lambda v: v if isinstance(v, str) else None)
        lo = StreamingNative(2, lambda i: words[i])
        self.assertEqual(Db(lo).min(self.notes, t), chr(0xFF5E))  # type: ignore[arg-type]
        hi = StreamingNative(2, lambda i: words[i])
        self.assertEqual(Db(hi).max(self.notes, t), "\U0001f600")  # type: ignore[arg-type]

    def test_a_failure_in_the_middle_is_the_failure(self) -> None:
        n = StreamingNative(10, lambda i: str(i), fail_at=5)
        with self.assertRaisesRegex(RuntimeError, "transport failed"):
            Db(n).sum(self.notes, SumField("qty", c_int))  # type: ignore[arg-type]

    def test_a_wrong_typed_page_is_still_an_error_and_a_later_failure_still_wins(self) -> None:
        bad = StreamingNative(3, lambda i: "oops" if i == 1 else "1")
        with self.assertRaisesRegex(DecodeError, "wrong type"):
            Db(bad).sum(self.notes, SumField("qty", c_int))  # type: ignore[arg-type]
        later = StreamingNative(3, lambda i: "oops" if i == 0 else "1", fail_at=2)
        with self.assertRaisesRegex(RuntimeError, "transport failed"):
            Db(later).sum(self.notes, SumField("qty", c_int))  # type: ignore[arg-type]

    def test_a_next_that_does_not_advance_is_still_an_error(self) -> None:
        class Stuck(StreamingNative):
            def _json(self, route: int, path: str, params: dict[str, str], body: Any) -> tuple[int, Any]:
                code, v = super()._json(route, path, params, body)
                v["next"] = "same"
                return code, v

        with self.assertRaisesRegex(DecodeError, "did not advance"):
            Db(Stuck(10, lambda i: "1")).sum(self.notes, SumField("qty", c_int))  # type: ignore[arg-type]
