# SPDX-License-Identifier: Apache-2.0
"""A 401 is its own error (spec sdk-dsl.md 4, OliviaDB/oliviadb#262): the status and the type
``unauthenticated`` are the network API's (spec oliviadb-api.openapi.json)."""

from __future__ import annotations

import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from oliviadb import AuthenticationError, ForbiddenError, OliviaDbError


class AuthErrorTest(unittest.TestCase):
    def test_a_401_is_an_authentication_error(self) -> None:
        e = OliviaDbError.of(401, {"type": "unauthenticated", "status": 401})
        self.assertIsInstance(e, AuthenticationError)
        self.assertNotIsInstance(e, ForbiddenError)
        self.assertEqual(e.status, 401)


if __name__ == "__main__":
    unittest.main()
