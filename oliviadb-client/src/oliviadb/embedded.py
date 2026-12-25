# SPDX-License-Identifier: Apache-2.0
"""The OliviaDB aggregate engine in this Python process, as SQLite is for relational code: for tests and
tools, one store per ``Embedded``, one tenant per ``fresh_tenant``, no socket, no container, no server
process, no TLS, never a network listener (core ``docs/embedded-aggregates.md``).

    from oliviadb.embedded import Embedded
    from oliviadb.dsl import Db

    with Embedded(open("ledger.olv").read()) as store:
        client = store.fresh_tenant("svc")        # a tenant no other client sees
        client.load_ndjson(open("seed.ndjson").read())
        db = Db(client)                            # the generated typed code runs unchanged

The engine is the C library ``liboliviadb_embedded_ffi`` (C ABI version 1, header
``oliviadb_embedded.h``), called with ``ctypes``. It is found at ``OLIVIADB_EMBEDDED_LIB`` (a file), else in
``oliviadb/_native/`` (the wheel of ``oliviadb-embedded`` puts it there), else in
``OLIVIADB_EMBEDDED_TARGET`` (a cargo target directory of the core: ``release/``). A refusal of a request
raises the ``OliviaDbError`` subclass the HTTP client raises; a failure of the library itself (not found,
another ABI version, a refused schema, a closed store) is an :class:`EmbeddedError`, a client-side
``OliviaDbError`` with status 0. The change stream (``watch``; raises ``NotImplementedError``) and
the agent memory and state routes (404 ``not-found``, ``NotFoundError``) are not available in
process."""

from __future__ import annotations

import contextlib
import ctypes
import json
import os
import pathlib
import sys
import threading
from collections.abc import Callable
from typing import Any, cast

from . import NotSupportedError, OliviaDbClient, OliviaDbError, _Handle
from . import _Stream as _HttpStream

__all__ = ["ABI_VERSION", "Embedded", "EmbeddedClient", "EmbeddedError", "available", "library_path"]

#: The C ABI version of the library this binding was written for.
ABI_VERSION = 1

_LIBNAMES = {"darwin": "liboliviadb_embedded_ffi.dylib", "win32": "oliviadb_embedded_ffi.dll"}


class EmbeddedError(OliviaDbError):
    """A failure of the embedded library itself (not found, another ABI version, a refused schema, a closed
    store): a client-side error with status 0. A refusal of a request is the ``OliviaDbError`` subclass the HTTP
    client raises."""

    def __init__(self, message: str) -> None:
        super().__init__(0, {"type": "about:blank", "detail": message, "retryable": False})
        self.args = (message,)  # no "0 about:blank:" in front: there was no request


_NO_STREAM = "the change stream (watch) is not available in process: use OliviaDbServer or the container"


def _libname() -> str:
    return _LIBNAMES.get(sys.platform, "liboliviadb_embedded_ffi.so")


def library_path() -> pathlib.Path:
    """The file the library is loaded from: ``OLIVIADB_EMBEDDED_LIB``, else ``oliviadb/_native/``, else
    ``release/`` of ``OLIVIADB_EMBEDDED_TARGET``. ``EmbeddedError`` when none is there."""
    env = os.environ.get("OLIVIADB_EMBEDDED_LIB")
    if env:
        return pathlib.Path(env)
    packaged = pathlib.Path(__file__).resolve().parent / "_native" / _libname()
    if packaged.is_file():
        return packaged
    target = os.environ.get("OLIVIADB_EMBEDDED_TARGET")
    if target and (pathlib.Path(target) / "release" / _libname()).is_file():
        return pathlib.Path(target) / "release" / _libname()
    raise EmbeddedError(
        f"oliviadb embedded: no {_libname()} found. `pip install oliviadb-embedded` brings it on Linux x86_64 "
        "and aarch64 with glibc 2.28 or later and on macOS; there is no wheel for other platforms, musl (Alpine) "
        "among them: use a glibc-based image (Debian, Ubuntu, UBI), or run the OliviaDB server (container "
        "image ghcr.io/oliviadb/oliviadb) and reach it with a network client. Elsewhere set "
        "OLIVIADB_EMBEDDED_LIB to the file, or OLIVIADB_EMBEDDED_TARGET to a cargo target directory of the core "
        "built with `cargo build --release -p oliviadb-embedded-ffi`"
    )


_lib: ctypes.CDLL | None = None
_lib_lock = threading.Lock()
_u8p = ctypes.POINTER(ctypes.c_uint8)


def _load() -> ctypes.CDLL:
    global _lib
    with _lib_lock:
        if _lib is not None:
            return _lib
        path = library_path()
        try:
            lib = ctypes.CDLL(str(path))
        except OSError as e:
            raise EmbeddedError(f"oliviadb embedded: cannot load {path}: {e}") from e
        try:
            lib.oliviadb_embedded_abi_version.restype = ctypes.c_uint32
            lib.oliviadb_embedded_abi_version.argtypes = []
            lib.oliviadb_embedded_open.restype = ctypes.c_void_p
            lib.oliviadb_embedded_open.argtypes = [
                ctypes.c_char_p,
                ctypes.c_size_t,
                ctypes.POINTER(_u8p),
                ctypes.POINTER(ctypes.c_size_t),
            ]
            lib.oliviadb_embedded_fresh_tenant.restype = ctypes.c_int32
            lib.oliviadb_embedded_fresh_tenant.argtypes = [
                ctypes.c_void_p,
                ctypes.POINTER(_u8p),
                ctypes.POINTER(ctypes.c_size_t),
            ]
            lib.oliviadb_embedded_request.restype = ctypes.c_int32
            lib.oliviadb_embedded_request.argtypes = [
                ctypes.c_void_p,
                ctypes.c_char_p,
                ctypes.c_size_t,
                ctypes.c_char_p,
                ctypes.c_size_t,
                ctypes.c_char_p,
                ctypes.c_size_t,
                ctypes.c_char_p,
                ctypes.c_size_t,
                ctypes.c_char_p,
                ctypes.c_size_t,
                ctypes.POINTER(ctypes.c_uint16),
                ctypes.POINTER(_u8p),
                ctypes.POINTER(ctypes.c_size_t),
            ]
            lib.oliviadb_embedded_load_ndjson.restype = ctypes.c_int64
            lib.oliviadb_embedded_load_ndjson.argtypes = [
                ctypes.c_void_p,
                ctypes.c_char_p,
                ctypes.c_size_t,
                ctypes.c_char_p,
                ctypes.c_size_t,
                ctypes.c_char_p,
                ctypes.c_size_t,
                ctypes.POINTER(_u8p),
                ctypes.POINTER(ctypes.c_size_t),
            ]
            lib.oliviadb_embedded_free.restype = None
            lib.oliviadb_embedded_free.argtypes = [_u8p, ctypes.c_size_t]
            lib.oliviadb_embedded_close.restype = None
            lib.oliviadb_embedded_close.argtypes = [ctypes.c_void_p]
            v = lib.oliviadb_embedded_abi_version()
        except AttributeError as e:
            raise EmbeddedError(f"oliviadb embedded: {path} is not the embedded library ({e})") from e
        if v != ABI_VERSION:
            raise EmbeddedError(f"oliviadb embedded: {path} has C ABI version {v}, this package wants {ABI_VERSION}")
        _lib = lib
        return lib


def available() -> bool:
    """Whether the library can be loaded here (for tests that skip without it)."""
    try:
        _load()
        return True
    except EmbeddedError:
        return False


def _take(lib: ctypes.CDLL, p: Any, n: ctypes.c_size_t) -> str:
    """The text of a buffer the library returned, which is freed."""
    if not p:
        return ""
    try:
        return ctypes.string_at(p, n.value).decode("utf-8", errors="replace")
    finally:
        lib.oliviadb_embedded_free(p, n.value)


def _b(s: str) -> bytes:
    return s.encode("utf-8")


class Embedded:
    """A store: the engine with the schema it was opened with. ``close()`` (or leaving a ``with`` block)
    removes its files; closing twice does nothing. A call after close is an ``EmbeddedError``. Thread-safe: a
    close waits for the calls in progress."""

    def __init__(self, schema: str) -> None:
        self._lib = _load()
        err, n = _u8p(), ctypes.c_size_t(0)
        data = _b(schema)
        h = self._lib.oliviadb_embedded_open(data, len(data), ctypes.byref(err), ctypes.byref(n))
        if not h:
            raise EmbeddedError(_take(self._lib, err, n) or "oliviadb embedded: the schema was refused")
        self._h: int | None = h
        # Calls hold the read side; close takes the write side, so it waits for the calls in progress.
        self._lock = threading.Condition()
        self._active = 0

    def _enter(self) -> int:
        with self._lock:
            if self._h is None:
                raise EmbeddedError("the embedded store is closed")
            self._active += 1
            return self._h

    def _leave(self) -> None:
        with self._lock:
            self._active -= 1
            self._lock.notify_all()

    def _call(self, f: Callable[[int], Any]) -> Any:
        h = self._enter()
        try:
            return f(h)
        finally:
            self._leave()

    def client(self, tenant: str, principal: str) -> EmbeddedClient:
        """A client of ``tenant`` acting as ``principal`` (a service of the schema's profiles)."""
        return EmbeddedClient(self, tenant, principal)

    def fresh_tenant(self, principal: str) -> EmbeddedClient:
        """A client of a tenant no request has used."""

        def go(h: int) -> str:
            out, n = _u8p(), ctypes.c_size_t(0)
            rc = self._lib.oliviadb_embedded_fresh_tenant(h, ctypes.byref(out), ctypes.byref(n))
            text = _take(self._lib, out, n)
            if rc != 0:
                raise EmbeddedError(text or "oliviadb embedded: fresh_tenant failed")
            return text

        return self.client(self._call(go), principal)

    def close(self) -> None:
        with self._lock:
            if self._h is None:
                return
            h, self._h = self._h, None
            while self._active:
                self._lock.wait()
        self._lib.oliviadb_embedded_close(h)

    def __enter__(self) -> Embedded:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    def __del__(self) -> None:
        with contextlib.suppress(Exception):
            self.close()


class EmbeddedClient(OliviaDbClient):
    """A tenant of a store as one principal. It answers the network API's native routes as the server does
    (status, body, version), so ``Db(client)`` runs the typed code unchanged: it is an ``OliviaDbClient`` whose
    requests go to the library in process. Routes outside the native aggregate routes are the server's, so
    what the engine does not serve answers as it does (a 404 or 405 problem)."""

    def __init__(self, store: Embedded, tenant: str, principal: str) -> None:
        super().__init__("http://embedded.invalid", api_key="embedded", pool_size=0, retries=0, retry_for=0)
        self._store = store
        self.tenant = tenant
        self.principal = principal

    def exchange(self, method: str, path: str, body: dict[str, Any] | None = None) -> tuple[int, dict[str, Any]]:
        """One request as the answer: the HTTP status (a refusal too) and the parsed JSON body."""
        lib = self._store._lib
        data = None if body is None else json.dumps(body, ensure_ascii=False).encode("utf-8")
        t, p, m, pa = _b(self.tenant), _b(self.principal), _b(method), _b(path)

        def go(h: int) -> tuple[int, str]:
            status, out, n = ctypes.c_uint16(0), _u8p(), ctypes.c_size_t(0)
            rc = lib.oliviadb_embedded_request(
                h, t, len(t), p, len(p), m, len(m), pa, len(pa), data, len(data or b""),
                ctypes.byref(status), ctypes.byref(out), ctypes.byref(n),
            )  # fmt: skip
            text = _take(lib, out, n)
            if rc != 0:
                raise EmbeddedError(text or "oliviadb embedded: the call failed")
            return status.value, text

        st, text = self._store._call(go)
        try:
            doc = json.loads(text) if text else {}
        except ValueError as e:
            raise EmbeddedError(f"{method} {path}: the library answered {st} with a body that is not JSON") from e
        return st, doc if isinstance(doc, dict) else {"value": doc}

    def _request_inner(
        self,
        method: str,
        path: str,
        body: dict[str, Any] | None = None,
        headers: dict[str, str] | None = None,
        stream: bool = False,
        resend: bool | None = None,
        txn: _Handle | None = None,
    ) -> tuple[int, dict[str, Any]] | _HttpStream:
        # No answer is lost in process: no handle is made. A transaction's own is in its body; the
        # header of a one-node write cannot be passed on.
        if txn is not None and txn.given and txn.one_node is not None:
            raise NotSupportedError(422, {"type": "not-supported", "detail": "give the handle to a transaction"})
        if stream or path.startswith("/v1/changes"):
            raise NotImplementedError(_NO_STREAM)
        if self._closed:
            raise EmbeddedError("the client is closed")
        status, doc = self.exchange(method, path, body)
        if status < 200 or status >= 300:
            raise OliviaDbError.of(status, doc)
        return status, doc

    def load_ndjson(self, text: str) -> int:
        """Loads NDJSON operations (one JSON object per line, as the testkit fixtures); their number."""
        lib = self._store._lib
        t, p, d = _b(self.tenant), _b(self.principal), _b(text)

        def go(h: int) -> int:
            out, n = _u8p(), ctypes.c_size_t(0)
            rc = lib.oliviadb_embedded_load_ndjson(
                h, t, len(t), p, len(p), d, len(d), ctypes.byref(out), ctypes.byref(n)
            )
            msg = _take(lib, out, n)
            if rc < 0:
                raise EmbeddedError(msg or "oliviadb embedded: load_ndjson failed")
            return cast(int, rc)

        return cast(int, self._store._call(go))

    def change_stream(self, *a: Any, **k: Any) -> Any:
        raise NotImplementedError(_NO_STREAM)
