# SPDX-License-Identifier: Apache-2.0
"""OliviaDB/oliviadb#400: a certificate the client does not trust means the request never reached
the server. The error says so and is not retryable (it was retryable overload "503 unavailable")."""

import os
import ssl
import subprocess
import sys
import tempfile
import threading
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
from oliviadb import OliviaDbClient, UnavailableError


class TlsFailure(unittest.TestCase):
    def test_untrusted_certificate_is_not_retryable_overload(self):
        with tempfile.TemporaryDirectory() as d:
            key, pem = f"{d}/k.pem", f"{d}/c.pem"
            subprocess.run(
                [
                    "openssl",
                    "req",
                    "-x509",
                    "-newkey",
                    "ec",
                    "-pkeyopt",
                    "ec_paramgen_curve:P-256",
                    "-nodes",
                    "-keyout",
                    key,
                    "-out",
                    pem,
                    "-subj",
                    "/CN=localhost",
                    "-days",
                    "1",
                    "-addext",
                    "subjectAltName=DNS:localhost",
                ],
                check=True,
                capture_output=True,
            )
            ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
            ctx.load_cert_chain(pem, key)
            import socket

            srv = socket.socket()
            srv.bind(("127.0.0.1", 0))
            srv.listen(4)

            def serve():
                while True:
                    try:
                        c, _ = srv.accept()
                        ctx.wrap_socket(c, server_side=True).close()
                    except (OSError, ssl.SSLError):
                        pass

            threading.Thread(target=serve, daemon=True).start()
            c = OliviaDbClient(f"https://localhost:{srv.getsockname()[1]}", api_key="k")
            with self.assertRaises(UnavailableError) as r:
                c.state_get(["x"], "k")
            self.assertFalse(r.exception.retryable)
            self.assertIn("did not reach the server", str(r.exception))
            srv.close()


if __name__ == "__main__":
    unittest.main()
