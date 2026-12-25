"""A redirect is an error that names the status and the Location: it is never followed and never
taken as success, so a write that did not reach the server does not look done."""

import http.server
import threading
import typing
import unittest

from oliviadb import OliviaDbClient, OliviaDbError


class _Redirects(http.server.BaseHTTPRequestHandler):
    status = 302
    hits: typing.ClassVar[list[str]] = []

    def do_POST(self) -> None:
        self._answer()

    def do_GET(self) -> None:
        self._answer()

    def _answer(self) -> None:
        self.rfile.read(int(self.headers.get("content-length") or 0))
        if self.path.startswith("/elsewhere"):
            type(self).hits.append(self.path)
            self.send_response(200)
        else:
            self.send_response(type(self).status)
            self.send_header("location", "/elsewhere")
        self.send_header("content-length", "0")
        self.end_headers()

    def log_message(self, *args: object) -> None:
        pass


class RedirectTest(unittest.TestCase):
    def test_a_redirect_is_an_error(self) -> None:
        server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _Redirects)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        url = f"http://127.0.0.1:{server.server_address[1]}"
        for status in (301, 302, 303, 307, 308):
            _Redirects.status = status
            for proxied in (False, True):
                with OliviaDbClient(url, api_key="k", retries=0, retry_for=0) as c:
                    if proxied:  # the path through ``urllib``
                        c._pools[0] = None
                    for method, path in (("POST", "/v1/state/put"), ("GET", "/v1/capabilities")):
                        with self.assertRaises(OliviaDbError) as e:
                            c.request(method, path, {} if method == "POST" else None)
                        self.assertEqual(e.exception.status, status)
                        self.assertIn("/elsewhere", str(e.exception))
        self.assertEqual(_Redirects.hits, [])
