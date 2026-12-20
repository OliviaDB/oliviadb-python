# SPDX-License-Identifier: Apache-2.0
"""connect() passes the client settings as connect options (OliviaDB/oliviadb#687)."""

import json
import unittest
from unittest import mock

import oliviadb_dli as d


class ConnectOptions(unittest.TestCase):
    def _options(self, **kw: object) -> dict[str, str]:
        lib = d.Library.__new__(d.Library)
        lib._client = True
        lib._dll = mock.Mock()
        lib._dll.oliviadb_connect.return_value = 1
        lib.connect("unix:/s", key_file="k", **kw)  # type: ignore[arg-type]
        opts: dict[str, str] = json.loads(lib._dll.oliviadb_connect.call_args[0][1])
        return opts

    def test_settings_are_options(self) -> None:
        self.assertEqual(self._options(), {"key_file": "k"})
        self.assertEqual(
            self._options(compact=True, read_ahead=8, record_prefetch=False, pattern=False),
            {"key_file": "k", "compact": "1", "read_ahead": "8", "record_prefetch": "0", "pattern": "0"},
        )


if __name__ == "__main__":
    unittest.main()
