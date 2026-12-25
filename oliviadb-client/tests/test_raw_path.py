"""A raw path that a URL would carry differently from how it is written is not sent."""

import unittest

from oliviadb import OliviaDbClient, OliviaDbError


class RawPath(unittest.TestCase):
    def test_what_would_reach_another_node_is_refused(self):
        for kw in ({}, {"pool_size": 0}):
            c = OliviaDbClient("http://127.0.0.1:1", token="t", retries=0, retry_for=0, **kw)
            for p in ("C/A#1", "C/A?x=1#y", "C/A\t1", "C/A\r1", "C/A\n1", "C/A "):
                with self.assertRaises(ValueError, msg=repr(p)):
                    c.request("GET", "/v1/aggregates/Customer/" + p)
            # Encoded, such a key is carried: this one fails only for want of a server.
            with self.assertRaises(OliviaDbError):
                c.request("GET", "/v1/aggregates/Customer/A%231%09%20")


if __name__ == "__main__":
    unittest.main()
