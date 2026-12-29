# SPDX-License-Identifier: Apache-2.0
"""A development server for the model tests: OLIVIADB_SERVER_BIN, as the other live tests."""

from __future__ import annotations

import json
import os
import socket
import subprocess
import tempfile
import time
import unittest
import urllib.request

BIN = os.environ.get("OLIVIADB_SERVER_BIN")


class Server:
    def __init__(
        self, schema: str, principal: str = "app", extra: dict[str, str | dict[str, object]] | None = None
    ) -> None:
        if not BIN:
            raise unittest.SkipTest("OLIVIADB_SERVER_BIN not set")
        self.dir = tempfile.TemporaryDirectory()
        keys = []
        for text, scopes in (("k-rw", ["read", "write"]), ("k-read", ["read"])):
            digest = subprocess.run(
                [BIN, "--hash-key", "-"], input=text, capture_output=True, text=True, check=True, timeout=60
            ).stdout.strip()
            keys.append({"sha256": digest, "tenant": "t", "principal": principal, "scopes": scopes})
        with open(os.path.join(self.dir.name, "schema.olv"), "w") as f:
            f.write(schema)
        # A port can be taken between its choice and the server's bind: then another one, three times in all.
        for attempt in range(1, 4):
            port = self.free_port()
            config = {
                "listen": f"127.0.0.1:{port}",
                "dir": "data",
                "schema": "schema.olv",
                "api_keys": keys,
                **(extra or {}),
            }
            with open(os.path.join(self.dir.name, "config.json"), "w") as f:
                json.dump(config, f)
            self.log = open(os.path.join(self.dir.name, "server.log"), "w+")  # noqa: SIM115
            self.process = subprocess.Popen(
                [BIN, "--config", "config.json"], cwd=self.dir.name, stdout=self.log, stderr=subprocess.STDOUT
            )
            self.url = f"http://127.0.0.1:{port}"
            for _ in range(300):
                try:
                    urllib.request.urlopen(self.url + "/readyz", timeout=1).close()
                    return
                except OSError:
                    if self.process.poll() is not None:
                        break
                    time.sleep(0.1)
            self.log.seek(0)
            text = self.log.read()
            if attempt == 3 or "Address already in use" not in text:
                break
            self.process.wait(timeout=30)
            self.log.close()
        self.close()
        raise RuntimeError(f"the server did not start: {text}")

    @staticmethod
    def free_port() -> int:
        with socket.socket() as s:
            s.bind(("127.0.0.1", 0))
            return int(s.getsockname()[1])

    def close(self) -> None:
        self.process.terminate()
        try:
            self.process.wait(timeout=30)
        except subprocess.TimeoutExpired:
            self.process.kill()
            self.process.wait(timeout=30)
        self.log.close()
        self.dir.cleanup()
