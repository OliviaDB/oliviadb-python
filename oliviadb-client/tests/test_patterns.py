# SPDX-License-Identifier: Apache-2.0
"""A wildcard path is a pattern (OliviaDB/oliviadb#311, #345): only a watch takes it. ``delete``,
``update`` and ``get`` refuse one, and a watch refuses the key ``"*"`` encoded as a literal
(``%2A``), which no wildcard grant matches."""

from __future__ import annotations

import os
import sys
import unittest
from typing import Any

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
sys.path.insert(0, os.path.dirname(__file__))

from oliviadb.dsl import Db, Path, Pattern
from test_typed_grants import SHELF, FakeNative


class ShelfPattern(Pattern):
    """What generated code makes of ``Shelf.any()``."""

    def watch_types(self) -> dict[str, Any]:
        return {"Shelf": SHELF}


class ShelfNode:
    def __init__(self, path: Path) -> None:
        self.path = path
        self.type = SHELF


class PatternsTest(unittest.TestCase):
    def test_a_pattern_is_not_a_node_for_delete_update_and_get(self) -> None:
        db = Db(FakeNative())
        p: Any = ShelfPattern(Path.root("Shelf").level("*"))
        with self.assertRaisesRegex(TypeError, "wildcard pattern"):
            db.delete(p)
        with self.assertRaisesRegex(TypeError, "wildcard pattern"):
            db.get(p)
        with self.assertRaisesRegex(TypeError, "wildcard pattern"):
            db.update(p, None)
        with self.assertRaisesRegex(TypeError, "wildcard pattern"), db.txn() as t:
            t.delete(p)
        # A path of a node whose key is `*` literally is a node, as before.
        self.assertEqual(str(ShelfNode(Path.root("Shelf").level("%2A")).path), "Shelf/%2A")

    def test_a_watch_of_a_star_key_encoded_as_a_literal_is_refused(self) -> None:
        db = Db(FakeNative())
        with self.assertRaisesRegex(ValueError, "pattern"):
            db.watch(ShelfPattern(Path.root("Shelf").level("%2A")))  # type: ignore[arg-type]
        with self.assertRaisesRegex(ValueError, "pattern"):
            next(db.watch_stream(ShelfPattern(Path.root("Shelf").level("%2A"))))  # type: ignore[arg-type]


if __name__ == "__main__":
    unittest.main()
