# SPDX-License-Identifier: Apache-2.0
"""The model tests' server starts although its first port is taken before it binds."""

import os
import socket
import sys
import unittest
from unittest import mock

sys.path.insert(0, os.path.dirname(__file__))
from modelserver import Server


class ModelServerTest(unittest.TestCase):
    def test_a_port_taken_before_the_server_binds_is_not_the_end(self):
        with socket.socket() as taken:
            taken.bind(("127.0.0.1", 0))
            taken.listen()
            busy = taken.getsockname()[1]
            ports = iter([busy])
            free = Server.free_port
            with mock.patch.object(Server, "free_port", lambda *_: next(ports, None) or free()):
                server = Server("schema s version 1\n")
            try:
                self.assertFalse(server.url.endswith(f":{busy}"), server.url)
            finally:
                server.close()


if __name__ == "__main__":
    unittest.main()
