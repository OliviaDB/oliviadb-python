"""What the client writes to its log and into its errors: no record key and no looked up value, and
one warning when the key goes unencrypted to another host (OliviaDB/oliviadb#1096)."""

import unittest

from oliviadb import OliviaDbClient, OliviaDbError


class Warnings(unittest.TestCase):
    def test_a_failed_request_is_logged_without_keys(self):
        c = OliviaDbClient("http://127.0.0.1:1", token="t", retries=0, retry_for=0)
        with self.assertLogs("oliviadb", "DEBUG") as log, self.assertRaises(OliviaDbError) as e:
            c.request("GET", "/v1/Customer/secret-key/Account/A1?email=someone%40example.org")
        warnings = [line for line in log.output if line.startswith("WARNING")]
        for text in (str(e.exception), *warnings):
            self.assertNotIn("secret-key", text)
            self.assertNotIn("example.org", text)
        self.assertIn("/v1/Customer/{...}", warnings[0])

    def test_clear_text_to_another_host_is_said_once(self):
        with self.assertLogs("oliviadb", "WARNING") as log:
            OliviaDbClient("http://db.example.invalid:8080", token="t")
            OliviaDbClient("http://db.example.invalid:8080", token="t")
        self.assertEqual(len(log.output), 1, log.output)
        self.assertIn("not encrypted", log.output[0])

    def test_loopback_and_tls_are_quiet(self):
        with self.assertNoLogs("oliviadb", "WARNING"):
            for url in (
                "http://127.0.0.1:8080",
                "http://localhost:8080",
                "http://[::1]:8080",
                "https://db.example.invalid",
            ):
                OliviaDbClient(url, token="t")


if __name__ == "__main__":
    unittest.main()
