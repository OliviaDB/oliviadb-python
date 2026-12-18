# SPDX-License-Identifier: Apache-2.0
"""OliviaDB/oliviadb#306: ``lookup`` on an index that is not unique returns every hit: the server
answers a page and a ``next`` cursor (spec native-protocol.md 4.5) and the client follows it
(150 hits came back as 100). The answers are written here as the spec shows them; the transport is
a fake."""

import unittest
from typing import Any

from oliviadb import OliviaDbClient
from oliviadb.dsl import DecodeError, _Conn


class _Fake(OliviaDbClient):
    def __init__(self, pages: list[dict[str, Any]]) -> None:  # no connection
        self.pages = pages
        self.seen: list[str] = []

    def request(self, method: str, path: str, body: Any = None) -> Any:  # type: ignore[override]
        self.seen.append(path)
        return self.pages[min(len(self.seen) - 1, len(self.pages) - 1)]


def _page(first: int, n: int, nxt: str | None) -> dict[str, Any]:
    return {
        "results": [{"path": f"C/{i}", "record": f"C/{i}"} for i in range(first, first + n)],
        "next": nxt,
        "version": 9,
    }


class LookupPagingTest(unittest.TestCase):
    def test_a_lookup_follows_next_to_the_last_page(self) -> None:
        f = _Fake([_page(0, 100, "k100"), _page(100, 50, None)])
        hits = _Conn(f).lookup("by_branch", "B1")
        self.assertEqual(len(hits), 150)
        self.assertEqual(hits[149][0], "C/149")
        self.assertEqual(len(f.seen), 2)
        self.assertNotIn("after=", f.seen[0])
        self.assertIn("after=k100", f.seen[1])

    def test_a_next_that_does_not_advance_is_an_error_not_a_loop(self) -> None:
        f = _Fake([_page(0, 1, "k"), _page(1, 1, "k")])
        with self.assertRaises(DecodeError):
            _Conn(f).lookup("by_branch", "B1")
        self.assertEqual(len(f.seen), 2)


class FindTest(unittest.TestCase):
    def test_the_http_client_asks_a_type_by_fields(self) -> None:
        """OliviaDB/oliviadb#114: ``GET /v1/find/{type}?by=..&key=..``; key parts are percent-encoded
        to be joined, and the value once more as a query value."""
        f = _Fake([{"index": "i", "results": []}])
        self.assertEqual(
            f.find("Shelf/Book", ["isbn", "ed"], ["a,b", "2"], {"limit": "5"}), {"index": "i", "results": []}
        )
        self.assertEqual(f.seen, ["/v1/find/Shelf/Book?limit=5&by=isbn%2Ced&key=a%252Cb%2C2"])
        with self.assertRaises(ValueError):
            f.find("Shelf", ["a", "b"], ["1"])

    def test_a_find_is_a_read_for_the_retry_rules(self) -> None:
        from oliviadb.native import _mutating

        self.assertFalse(_mutating(0x15, {"by": "a", "key": "b"}))


if __name__ == "__main__":
    unittest.main()
