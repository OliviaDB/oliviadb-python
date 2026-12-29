# SPDX-License-Identifier: Apache-2.0
"""A broken page cursor is an invalid request, and a key part that is empty is not sent: ``Product/`` is
the listing of all products, so a read of ``""`` answered 403 about listing."""

from __future__ import annotations

import unittest
from dataclasses import dataclass
from typing import Any

from oliviadb import InvalidRequestError
from oliviadb import schema as olv
from oliviadb.dsl import Path
from oliviadb.model import EntityDb, InvalidCursorError
from oliviadb.v2 import Cursor, Db, Listing, V2Error


@olv.aggregate()
@dataclass
class Product:
    id: str = olv.key("string(8)")


class Client:
    """Fails the test when anything is sent."""

    def __getattr__(self, name: str) -> Any:
        raise AssertionError(f"sent: {name}")


class RefusedBeforeSendingTest(unittest.TestCase):
    def test_a_broken_cursor_is_an_invalid_request(self) -> None:
        with self.assertRaises(InvalidCursorError) as refused:
            Db(Client()).list(Listing("Shelf", str, None, False).after(Cursor("not a cursor")))
        self.assertEqual(refused.exception.status, 400)
        for handled in (InvalidRequestError, V2Error, ValueError):
            self.assertIsInstance(refused.exception, handled)

    def test_an_empty_key_part_is_refused(self) -> None:
        db = EntityDb(Client(), olv.Schema("shop", 1, Product))
        with self.assertRaises(InvalidRequestError):
            db.ref(Product, "")
        with self.assertRaises(InvalidRequestError):
            Path.root("Product").key("")
        self.assertEqual(db.ref(Product, "p").path, "Product/p")


if __name__ == "__main__":
    unittest.main()
