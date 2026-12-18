# SPDX-License-Identifier: Apache-2.0
"""OliviaDB/oliviadb#399: recall with a thread only favours it; thread_only keeps that thread's
episodes. Against OLIVIADB_SERVER_URL; skipped on a server older than 0.6.0 (it ignores thread_only,
the new one refuses it without a thread)."""

from __future__ import annotations

import os
import sys
import unittest
import uuid

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from oliviadb import OliviaDbClient, OliviaDbError

URL = os.environ.get("OLIVIADB_SERVER_URL")


def supported(c: OliviaDbClient) -> bool:
    try:
        c.recall("probe", thread_only=True)
    except OliviaDbError:
        return True
    return False


@unittest.skipUnless(URL, "OLIVIADB_SERVER_URL not set")
class RecallThread(unittest.TestCase):
    def test_thread_only_leaves_out_the_other_threads_episodes(self) -> None:
        c = OliviaDbClient(URL, api_key=os.environ["OLIVIADB_API_KEY"])
        if not supported(c):
            self.skipTest("the server does not know recall thread_only (before 0.6.0)")
        word = "quokka" + uuid.uuid4().hex[:8]
        a, b = "a-" + uuid.uuid4().hex, "b-" + uuid.uuid4().hex
        c.remember(a, f"The secret pet is {word}.", uuid.uuid4().hex)
        c.remember(b, "Something unrelated about tea.", uuid.uuid4().hex)
        self.assertIn(word, c.recall(f"What is {word}?", thread=b)["text"])
        self.assertNotIn(word, c.recall(f"What is {word}?", thread=b, thread_only=True)["text"])
        self.assertIn(word, c.recall(f"What is {word}?", thread=a, thread_only=True)["text"])


if __name__ == "__main__":
    unittest.main()
