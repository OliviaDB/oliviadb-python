# SPDX-License-Identifier: Apache-2.0
"""OliviaDB/oliviadb#324: a descending listing (``order=desc``), a listing from a key (``from``) and
``group_by`` with ``count`` or ``aggregate``. The parameters and the shape of the answer
(``groups: [{key, count, aggregate}]``) are those of ``GET /v1/aggregates/{path}`` in the server's
OpenAPI description (parameters ``order``, ``from``, ``group_by``, ``count``, ``aggregate``)."""

from __future__ import annotations

import os
import sys
import unittest
from decimal import Decimal
from typing import Any

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
sys.path.insert(0, os.path.dirname(__file__))

from oliviadb.dsl import Db, Field, Path, SumField, c_dec, c_str
from test_typed_grants import NODE, SHELF, FakeNative, Rows, Shelves

COLL = Shelves(Path.root("Shelf"), SHELF)


def grouped(pages: list[dict[str, Any]]) -> FakeNative:
    n = FakeNative()
    n.json_calls = []  # type: ignore[attr-defined]
    it = iter(pages)

    def _json(kind: int, name: str, params: Any, body: Any) -> Any:
        n.json_calls.append((name, dict(params)))  # type: ignore[attr-defined]
        return 200, next(it)

    n._json = _json  # type: ignore[attr-defined]
    return n


class ReadsTest(unittest.TestCase):
    def test_list_sends_order_and_from(self) -> None:
        n = FakeNative()
        db = Db(n)
        db.list(COLL, limit=20, order="desc", from_="a")
        self.assertEqual(n.gets[-1][1]["order"], "desc")
        self.assertEqual(n.gets[-1][1]["from"], "a")
        db.list(COLL)
        self.assertNotIn("order", n.gets[-1][1])
        self.assertNotIn("from", n.gets[-1][1])

    def test_a_wrong_order_is_refused_before_a_request(self) -> None:
        n = FakeNative()
        with self.assertRaises(ValueError):
            Db(n).list(COLL, order="sideways")
        self.assertEqual(n.gets, [])

    def test_the_next_page_keeps_the_direction(self) -> None:
        n = FakeNative()
        pages = [{"nodes": [NODE], "next": "a", "version": 7}, {"nodes": [NODE], "version": 7}]

        def get(path: str, params: Any) -> Rows:
            n.gets.append((path, dict(params)))
            return Rows(pages[len(n.gets) - 1])

        n.get = get  # type: ignore[method-assign]
        got = list(Db(n).list_all(COLL, limit=1, order="desc"))
        self.assertEqual(len(got), 2)
        self.assertEqual([p["order"] for _, p in n.gets], ["desc", "desc"])
        self.assertEqual(n.gets[1][1]["after"], "a")

    def test_group_by_merges_the_pages(self) -> None:
        n = grouped(
            [
                {
                    "count": 3,
                    "next": "x",
                    "version": 5,
                    "groups": [
                        {"key": {"kind": "debit"}, "count": 2, "aggregate": {"value": "10.50"}},
                        {"key": {"kind": "fee"}, "count": 1, "aggregate": {"value": "1.00"}},
                    ],
                },
                {
                    "count": 2,
                    "version": 5,
                    "groups": [
                        {"key": {"kind": "credit"}, "count": 1, "aggregate": {"value": "7.00"}},
                        {"key": {"kind": "debit"}, "count": 1, "aggregate": {"value": "0.25"}},
                    ],
                },
            ]
        )
        kind: Field[Any, str] = Field("kind", c_str)
        amount: SumField[Any, Decimal] = SumField("amount", c_dec)
        got = Db(n).group_by(COLL, kind, sum=amount, where={"posted": {"ge": "1", "lt": "9"}}, limit=3)
        self.assertEqual(
            [(g.key["kind"], g.count, g.sum) for g in got],
            [("debit", 3, Decimal("10.75")), ("fee", 1, Decimal("1.00")), ("credit", 1, Decimal("7.00"))],
        )
        first, second = (p for _, p in n.json_calls)  # type: ignore[attr-defined]
        self.assertEqual((first["group_by"], first["aggregate"], first["count"]), ("kind", "sum:amount", "true"))
        self.assertEqual(first["where"], '{"posted":{"ge":"1","lt":"9"}}')
        self.assertEqual(second["after"], "x")
        self.assertEqual(second["as_of"], "5")

    def test_group_by_without_sum_and_with_names(self) -> None:
        n = grouped([{"count": 2, "version": 1, "groups": [{"key": {"a": "x", "b": 1}, "count": 2}]}])
        got = Db(n).group_by(COLL, ["a", "b"])
        self.assertEqual((got[0].key, got[0].count, got[0].sum), ({"a": "x", "b": 1}, 2, None))
        self.assertEqual(n.json_calls[0][1]["group_by"], "a,b")  # type: ignore[attr-defined]
        self.assertNotIn("aggregate", n.json_calls[0][1])  # type: ignore[attr-defined]

    def test_group_by_fields_are_one_to_four_distinct(self) -> None:
        db = Db(grouped([]))
        for bad in ([], ["a", "b", "c", "d", "e"], ["a", "a"]):
            with self.assertRaises(ValueError, msg=repr(bad)):
                db.group_by(COLL, bad)


if __name__ == "__main__":
    unittest.main()
