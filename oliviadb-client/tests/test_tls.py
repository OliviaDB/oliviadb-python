# SPDX-License-Identifier: Apache-2.0
"""The clients' TLS contexts accept TLS 1.2 and 1.3 only, whatever floor the Python build and
the OpenSSL configuration give ``ssl.create_default_context`` (CodeQL py/insecure-protocol;
RFC 8996 deprecates TLS 1.0 and 1.1)."""

from __future__ import annotations

import ssl
import unittest
from typing import Any
from unittest import mock

from oliviadb import OliviaDbClient
from oliviadb._tls import client_context


def permissive_default(*args: Any, **kwargs: Any) -> ssl.SSLContext:
    """``create_default_context`` as an older system configures it: TLS 1.0 allowed."""
    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    ctx.minimum_version = ssl.TLSVersion.TLSv1
    return ctx


class TlsFloor(unittest.TestCase):
    def test_the_floor_is_tls_1_2_even_when_the_platform_allows_less(self) -> None:
        with mock.patch.object(ssl, "create_default_context", permissive_default):
            ctx = client_context()
        self.assertEqual(ctx.minimum_version, ssl.TLSVersion.TLSv1_2)
        self.assertEqual(ctx.verify_mode, ssl.CERT_REQUIRED)
        self.assertTrue(ctx.check_hostname)

    def test_the_http_client_uses_it(self) -> None:
        with mock.patch.object(ssl, "create_default_context", permissive_default):
            client = OliviaDbClient("https://localhost:1", api_key="k", ca_file="unused.pem")
        self.assertIsNotNone(client.ctx)
        assert client.ctx is not None
        self.assertEqual(client.ctx.minimum_version, ssl.TLSVersion.TLSv1_2)


if __name__ == "__main__":
    unittest.main()
