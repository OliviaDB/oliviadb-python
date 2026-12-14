# SPDX-License-Identifier: Apache-2.0
"""OliviaDB/oliviadb#116: ``Db.list_include`` reads a page and the distinct targets of a reference
field in one listing and one ``get_many`` at the listing's version (spec native-protocol.md 4.4);
a target that fails fails alone and the page is returned."""

from __future__ import annotations

import os
import sys
import unittest
from typing import Any

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from oliviadb import NotFoundError
from oliviadb.dsl import Db, Listable, NodePath, Path, Ref
from test_batch_get import FakeNative as BatchNative
from test_put import SHELF

OWNER = {"a": "x", "b": "x", "c": "", "d": "gone"}


def node(k: str) -> dict[str, Any]:
    return {"path": f"Shelf/{k}", "type": "Shelf", "key": {"id": k}, "fields": {"count": 1}, "layout": "sha256:00"}


class Rows:
    def __init__(self, v: Any) -> None:
        self.v = v

    def to_json(self, listing: bool = False) -> Any:
        return self.v


class FakeNative(BatchNative):
    def __init__(self) -> None:
        super().__init__()
        self.gets: list[Any] = []

    def get(self, path: str, params: Any) -> Rows:
        self.gets.append((path, dict(params)))
        return Rows({"nodes": [node(k) for k in OWNER], "version": 7, "next": None})


class Shelves(Listable[Any, Any]):
    pass


class IncludeTest(unittest.TestCase):
    def test_the_distinct_targets_come_in_one_batch_at_the_listings_version(self) -> None:
        n = FakeNative()
        got = Db(n).list_include(
            Shelves(Path.root("Shelf"), SHELF),
            lambda m: Ref(OWNER[m.id]),
            lambda r: NodePath(Path.root("Shelf").level(r.text), SHELF),
        )
        self.assertEqual(len(n.gets), 1)
        self.assertEqual(len(n.bodies), 1, "one batch, not a read per node")
        self.assertEqual(n.bodies[0], {"paths": ["Shelf/x", "Shelf/gone"], "as_of": "7"})
        self.assertEqual(len(got.page.nodes), 4)
        self.assertEqual(got.get(Ref("x")).id, "x")  # type: ignore[union-attr]
        self.assertIsNone(got.get(Ref("gone")))
        self.assertIsNone(got.get(Ref("")))
        self.assertIsInstance(got.failed["gone"], NotFoundError)


if __name__ == "__main__":
    unittest.main()
