# SPDX-License-Identifier: Apache-2.0
"""OliviaDB/oliviadb#1011: a string given as a namespace is refused before anything is sent, the
Mem0-compatible reads count as reads, and an embedded library's error has no status in its text."""

import os
import sys
import unittest
from typing import Any

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
from oliviadb import OliviaDbClient, _is_read
from oliviadb.embedded import EmbeddedError


class NamespaceType(unittest.TestCase):
    def test_a_string_is_not_a_namespace(self) -> None:
        sent: list[Any] = []
        c = OliviaDbClient("http://127.0.0.1:9", api_key="k")
        c._post = lambda *a, **k: sent.append(a)  # type: ignore[assignment,method-assign]
        s: Any = "nsx"
        for call in (
            lambda: c.state_put(s, "k", {}),
            lambda: c.state_put_many(s, []),
            lambda: c.state_update(s, "k", []),
            lambda: c.state_append(s, 1),
            lambda: c.state_get(s, "k"),
            lambda: c.state_get_many(s, ["k"]),
            lambda: c.state_delete(s),
            lambda: c.state_clear(s),
            lambda: c.state_list(s),
            lambda: c.state_namespaces(prefix=s),
            lambda: c.state_namespaces(suffix=s),
            lambda: c.state_search(s),
        ):
            with self.assertRaisesRegex(TypeError, "list of strings"):
                call()
        self.assertEqual(sent, [])

    def test_mem0_reads(self) -> None:
        for path in ("/v3/memories/search/", "/v2/memories/search/", "/v3/memories/?page=2", "/v2/memories/"):
            self.assertTrue(_is_read("POST", path), path)
        for path in ("/v3/memories/add/", "/v1/memories/"):
            self.assertFalse(_is_read("POST", path), path)

    def test_an_embedded_error_is_its_message(self) -> None:
        self.assertEqual(str(EmbeddedError("no library found")), "no library found")


if __name__ == "__main__":
    unittest.main()
