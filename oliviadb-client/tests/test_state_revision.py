# SPDX-License-Identifier: Apache-2.0
"""OliviaDB/oliviadb#257: the state document's counter is the ``revision``. ``state_put`` sends
``expected_revision`` (``expected_version`` is the deprecated name of the same argument)."""

from __future__ import annotations

import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from oliviadb import OliviaDbClient


class StateRevisionTest(unittest.TestCase):
    def client(self) -> tuple[OliviaDbClient, list]:
        c = OliviaDbClient.__new__(OliviaDbClient)
        sent: list = []

        def post(path, body):
            sent.append((path, body))
            return {"version": 2, "revision": 2}

        c._post = post  # type: ignore[method-assign]
        return c, sent

    def test_expected_revision_is_sent_and_the_old_name_maps_to_it(self) -> None:
        c, sent = self.client()
        c.state_put(["n"], "k", {}, expected_revision=1)
        with self.assertWarns(DeprecationWarning):
            c.state_put(["n"], "k", {}, expected_version=0)
        self.assertEqual([b["expected_revision"] for _, b in sent], [1, 0])
        self.assertTrue(all("expected_version" not in b for _, b in sent))

    def test_the_old_name_warns_and_the_new_one_does_not(self) -> None:
        # The release notes and the upgrade page call expected_version deprecated; PEP 702 / the warnings module's
        # convention for that is a DeprecationWarning at the caller's line.
        import warnings

        c, _ = self.client()
        with warnings.catch_warnings(record=True) as w:
            warnings.simplefilter("always")
            c.state_put(["n"], "k", {}, expected_revision=1)
            self.assertEqual(w, [])
            c.state_put(["n"], "k", {}, expected_version=1)
        self.assertEqual([x.category for x in w], [DeprecationWarning])
        self.assertIn("expected_revision", str(w[0].message))
        self.assertEqual(w[0].filename, __file__)  # stacklevel: the caller's line

    def test_both_names_are_refused(self) -> None:
        c, sent = self.client()
        with self.assertRaises(ValueError):
            c.state_put(["n"], "k", {}, expected_revision=1, expected_version=1)
        self.assertEqual(sent, [])


if __name__ == "__main__":
    unittest.main()
