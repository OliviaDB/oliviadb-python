# SPDX-License-Identifier: Apache-2.0
"""A node with a masked field (tools/sdk.olv: Account.secret) is not put back as it was read: the
server answers 422 `masked-value` naming the field, whether the replacement sends the mask or
leaves the field out; a PATCH of the other fields is the way out. Needs OLIVIADB_SERVER_URL."""

import os
import sys
import unittest
import uuid

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
from oliviadb import OliviaDbClient, OliviaDbError

URL = os.environ.get("OLIVIADB_SERVER_URL")


@unittest.skipUnless(URL, "OLIVIADB_SERVER_URL not set")
class MaskedWriteBackTest(unittest.TestCase):
    def test_a_masked_field_is_not_written_back(self):
        c = OliviaDbClient(URL, api_key=os.environ["OLIVIADB_API_KEY"])
        path = "/v1/aggregates/Account/p" + uuid.uuid4().hex[:8]
        c.request("POST", path, {"fields": {"label": "one", "secret": "s3cret-123"}})
        read = c.request("GET", path)["fields"]
        self.assertNotEqual(read["secret"], "s3cret-123")

        for replacement in ({"label": "two", "secret": read["secret"]}, {"label": "two"}):
            with self.assertRaises(OliviaDbError) as e:
                c.request("PUT", path, {"fields": replacement})
            self.assertEqual(e.exception.status, 422)
            self.assertEqual(e.exception.problem["reason"], "masked-value")
            self.assertEqual(e.exception.problem["field"], "secret")

        c.request("PATCH", path, {"fields": {"label": "three"}})
        after = c.request("GET", path)["fields"]
        self.assertEqual(after["label"], "three")
        self.assertEqual(after["secret"], read["secret"])


if __name__ == "__main__":
    unittest.main()
