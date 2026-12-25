# SPDX-License-Identifier: Apache-2.0
"""A small server that fails on purpose, one way per instance: the faults of the spec's
``transport-errors.md``, over HTTP and the native protocol."""

from __future__ import annotations

import json
import socket
import ssl
import struct
import subprocess
import threading
import time
from typing import Any

DETAIL = "fault server says no"


def certificate(directory: str, name: str, san: str) -> tuple[str, str]:
    """A throwaway self-signed certificate and its key, for one test run."""
    key, pem = f"{directory}/{name}.key", f"{directory}/{name}.pem"
    subprocess.run(
        ["openssl", "req", "-x509", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:P-256", "-nodes",
         "-keyout", key, "-out", pem, "-subj", f"/CN={san}", "-days", "1", "-addext", f"subjectAltName=DNS:{san}"],
        check=True, capture_output=True,
    )  # fmt: skip
    return pem, key


def closed_port() -> int:
    with socket.create_server(("127.0.0.1", 0)) as s:
        return int(s.getsockname()[1])


def _problem(status: int, retryable: bool, kind: str) -> dict[str, Any]:
    return {
        "type": f"https://olivia-db.com/problems/{kind}",
        "status": status,
        "detail": DETAIL,
        "retryable": retryable,
    }


#: name -> (status, retryable, problem kind, Retry-After)
_ANSWERS = {
    "refused-credential": (401, False, "unauthorized", None),
    "503-retry-after": (503, True, "unavailable", "1"),
    "503-bare": (503, True, "unavailable", None),
    "503-final": (503, False, "unavailable", None),
    "ok": (404, False, "not-found", None),
}


def _str(s: str) -> bytes:
    b = s.encode()
    assert len(b) < 128
    return bytes([len(b)]) + b


def _frame(op: int, stream: int, body: bytes) -> bytes:
    return struct.pack(">IBBI", 6 + len(body), op, 0, stream) + body


def _error(stream: int, status: int, retryable: bool, kind: str) -> bytes:
    p = json.dumps(_problem(status, retryable, kind)).encode()
    n = len(p)
    size = bytes([n & 0x7F | 0x80, n >> 7]) if n >= 128 else bytes([n])
    return _frame(0x14, stream, struct.pack(">H", status) + size + p)


def _reset(c: socket.socket) -> None:
    c.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
    c.close()


def _exactly(c: socket.socket, n: int) -> bytes:
    b = b""
    while len(b) < n:
        more = c.recv(n - len(b))
        if not more:
            raise OSError("closed")
        b += more
    return b


class FaultServer:
    """``fault`` is a row id of the fixture, or ``ok``. ``protocol`` is ``http`` or ``native``.
    ``connections`` counts the connections accepted, ``requests`` the requests read."""

    def __init__(self, fault: str, protocol: str, tls: tuple[str, str] | None = None, port: int = 0) -> None:
        self.fault, self.protocol = fault, protocol
        self.connections = 0
        self.requests = 0
        self._ctx = None
        if tls:
            self._ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
            self._ctx.load_cert_chain(*tls)
            if protocol == "native":
                self._ctx.set_alpn_protocols(["oliviadb/1"])
        self._held: list[socket.socket] = []
        self._sock = socket.create_server(("127.0.0.1", port))
        self.port = int(self._sock.getsockname()[1])
        threading.Thread(target=self._accept, daemon=True).start()

    def close(self) -> None:
        self._sock.close()
        for c in self._held:
            c.close()

    def _accept(self) -> None:
        while True:
            try:
                c, _ = self._sock.accept()
            except OSError:
                return
            self.connections += 1
            self._held.append(c)
            threading.Thread(target=self._serve, args=(c,), daemon=True).start()

    def _serve(self, c: socket.socket) -> None:
        try:
            if self.fault == "closed-in-setup":
                c.recv(1)
                _reset(c)
            elif self.fault == "setup-timeout":
                time.sleep(30)
            elif self.fault == "plain-to-tls":
                c.recv(4096)
                c.sendall(b"\x15\x03\x03\x00\x02\x02\x32")  # a TLS alert record
                c.shutdown(socket.SHUT_WR)
                while c.recv(4096):
                    pass
                c.close()
            elif self.fault == "tls-to-plain":
                c.recv(4096)
                c.sendall(b"HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                c.close()
            else:
                if self._ctx:
                    c = self._ctx.wrap_socket(c, server_side=True)
                    self._held.append(c)
                if self.protocol == "http":
                    self._http(c)
                else:
                    self._native(c)
        except (OSError, ValueError):
            c.close()

    def _http(self, c: socket.socket) -> None:
        f = c.makefile("rb")
        while True:
            line = f.readline()
            if not line:
                return
            length = 0
            while True:
                h = f.readline()
                if h in (b"\r\n", b""):
                    break
                k, _, v = h.partition(b":")
                if k.lower() == b"content-length":
                    length = int(v)
            f.read(length)
            if line.split()[1:2] == [b"/v1/capabilities"]:
                self._answer(c, 200, {"features": []}, None)
                continue
            self.requests += 1
            if self.fault.startswith("stream-error"):
                retry = self.fault.endswith("retryable")
                status, kind = (503, "shutting-down") if retry else (401, "unauthorized")
                event = json.dumps(_problem(status, retry, kind))
                c.sendall(
                    b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\n\r\n"
                    b'event: started\ndata: {"position":"1"}\n\n' + f"event: error\ndata: {event}\n\n".encode()
                )
                c.shutdown(socket.SHUT_RDWR)
                return
            if self.fault == "reset-after-send":
                c.close()
                f.close()
                return
            if self.fault == "timeout-after-send":
                time.sleep(4)
                c.close()
                return
            status, retryable, kind, after = _ANSWERS[self.fault]
            self._answer(c, status, _problem(status, retryable, kind), after)

    def _answer(self, c: socket.socket, status: int, body: dict[str, Any], after: str | None) -> None:
        b = json.dumps(body).encode()
        head = f"HTTP/1.1 {status} X\r\nContent-Type: application/json\r\nContent-Length: {len(b)}\r\n"
        if after:
            head += f"Retry-After: {after}\r\n"
        c.sendall(head.encode() + b"\r\n" + b)

    def _read(self, c: socket.socket) -> tuple[int, int]:
        n = int.from_bytes(_exactly(c, 4), "big")
        if not 6 <= n < 1 << 20:
            raise ValueError("not a frame")
        f = _exactly(c, n)
        return f[0], int.from_bytes(f[2:6], "big")

    def _native(self, c: socket.socket) -> None:
        self._read(c)  # HELLO
        self._read(c)  # AUTH
        if self.fault == "refused-credential":
            c.sendall(_error(1, 401, False, "unauthorized"))
            c.close()
            return
        ready = struct.pack(">H", 1) + _str("fault") + struct.pack(">I", 1 << 20) + b"\x00"
        c.sendall(_frame(0x02, 1, ready) + _frame(0x04, 1, _str("t") + _str("p")))
        while True:
            op, stream = self._read(c)
            if op != 0x10:  # not a REQUEST (PING, CANCEL)
                continue
            self.requests += 1
            if self.fault == "reset-after-send":
                _reset(c)
                return
            if self.fault == "timeout-after-send":
                time.sleep(4)
                c.close()
                return
            status, retryable, kind, _ = _ANSWERS[self.fault]
            c.sendall(_error(stream, status, retryable, kind))
