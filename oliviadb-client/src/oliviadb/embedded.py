# SPDX-License-Identifier: Apache-2.0
"""OliviaDB in this Python process, as SQLite is for relational code: no socket, no container, no server
process, never a network listener (core ``docs/embedded-database.md``).

A database on disk, which stays, in the layout of a server's data directory::

    from oliviadb.embedded import Embedded

    with Embedded.open_at("ledger.db", open("ledger.olv").read()) as db:
        client = db.client("acme", "svc")  # tenant, principal
        client.request("POST", "/v1/aggregates/Account/A1", {"balance": "10.50"})

A temporary database for tests, one tenant per ``fresh_tenant``, removed when it is closed::

    with Embedded(open("ledger.olv").read()) as store:
        client = store.fresh_tenant("svc")        # a tenant no other client sees
        client.load_ndjson(open("seed.ndjson").read())
        db = Db(client)                            # the generated typed code runs unchanged

The engine is the C library ``liboliviadb_embedded_ffi`` (C ABI version 2, header
``oliviadb_embedded.h``), called with ``ctypes``, which releases the global interpreter lock for each call.
It is found at ``OLIVIADB_EMBEDDED_LIB`` (a file), else in ``oliviadb/_native/`` (the wheel of
``oliviadb-embedded`` puts it there), else in ``OLIVIADB_EMBEDDED_TARGET`` (a cargo target directory of the
core: ``release/``). A refusal of a request raises the ``OliviaDbError`` subclass the HTTP client raises; a
failure of the library itself (not found, another ABI version, a refused schema or directory, a closed
database, a forked child) is an :class:`EmbeddedError`, a client-side ``OliviaDbError`` with status 0. There
are no event streams in process (``watch`` raises ``NotImplementedError``); ``GET /v1/changes`` answers one
batch.

A process made by ``fork`` must not use its parent's database: every call raises there. With
``multiprocessing`` use the ``spawn`` start method."""

from __future__ import annotations

import contextlib
import ctypes
import json
import os
import pathlib
import sys
import threading
import urllib.parse
from collections.abc import Callable
from typing import Any, cast

from . import NotSupportedError, OliviaDbClient, OliviaDbError, _Handle
from . import _Stream as _HttpStream

__all__ = ["ABI_VERSION", "Admin", "Embedded", "EmbeddedClient", "EmbeddedError", "available", "library_path"]

#: The C ABI version of the library this binding was written for.
ABI_VERSION = 2

_MODES = {"create": 0, "open": 1, "open_or_create": 2}
_DURABILITY = {"synced": 0, "may_lose_data_on_power_failure": 1}

_LIBNAMES = {"darwin": "liboliviadb_embedded_ffi.dylib", "win32": "oliviadb_embedded_ffi.dll"}


class EmbeddedError(OliviaDbError):
    """A failure of the embedded library itself (not found, another ABI version, a refused schema, a closed
    store): a client-side error with status 0. A refusal of a request is the ``OliviaDbError`` subclass the HTTP
    client raises."""

    def __init__(self, message: str) -> None:
        super().__init__(0, {"type": "about:blank", "detail": message, "retryable": False})
        self.args = (message,)  # no "0 about:blank:" in front: there was no request


_NO_STREAM = "there are no event streams in process: ask GET /v1/changes for a batch, or use a server"
_FORKED = "this process was made by fork: the embedded database belongs to its parent (use spawn)"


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
            v = lib.oliviadb_embedded_abi_version()
            if v != ABI_VERSION:  # before the rest: another version lacks functions, and this says why
                raise EmbeddedError(
                    f"oliviadb embedded: {path} has C ABI version {v}, this package wants {ABI_VERSION}"
                )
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
            text: list[type[Any]] = [ctypes.c_char_p, ctypes.c_size_t]
            out_args: list[type[Any]] = [ctypes.POINTER(_u8p), ctypes.POINTER(ctypes.c_size_t)]
            lib.oliviadb_embedded_admin_request.restype = ctypes.c_int32
            lib.oliviadb_embedded_admin_request.argtypes = lib.oliviadb_embedded_request.argtypes
            lib.oliviadb_embedded_open_at.restype = ctypes.c_void_p
            lib.oliviadb_embedded_open_at.argtypes = [*text, *text, ctypes.c_uint32, ctypes.c_uint32, *out_args]
            lib.oliviadb_embedded_shutdown.restype = ctypes.c_int32
            lib.oliviadb_embedded_shutdown.argtypes = [ctypes.c_void_p, *out_args]
            lib.oliviadb_embedded_backup.restype = ctypes.c_int32
            lib.oliviadb_embedded_backup.argtypes = [ctypes.c_void_p, *text, *out_args]
            lib.oliviadb_embedded_restore.restype = ctypes.c_int32
            lib.oliviadb_embedded_restore.argtypes = [*text, *text, *out_args]
            lib.oliviadb_embedded_release_history.restype = ctypes.c_int32
            lib.oliviadb_embedded_release_history.argtypes = [ctypes.c_void_p, *out_args]
        except AttributeError as e:
            raise EmbeddedError(f"oliviadb embedded: {path} is not the embedded library ({e})") from e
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


def _path(p: str | os.PathLike[str]) -> bytes:
    try:
        return _b(os.fspath(p))
    except UnicodeEncodeError as e:
        raise EmbeddedError(f"oliviadb embedded: the path {os.fspath(p)!r} is not Unicode text") from e


class Embedded:
    """A database: the engine with the schema it was opened with. ``Embedded(schema)`` is a temporary one,
    whose files ``close()`` removes; :meth:`open_at` is one on disk. ``close()`` (or leaving a ``with``
    block) waits for the calls in progress; closing twice does nothing, and a call after close is an
    ``EmbeddedError``. Thread-safe."""

    def __init__(self, schema: str) -> None:
        lib = _load()
        err, n = _u8p(), ctypes.c_size_t(0)
        data = _b(schema)
        h = lib.oliviadb_embedded_open(data, len(data), ctypes.byref(err), ctypes.byref(n))
        if not h:
            raise EmbeddedError(_take(lib, err, n) or "oliviadb embedded: the schema was refused")
        self._start(lib, h)

    def _start(self, lib: ctypes.CDLL, h: int) -> None:
        self._lib = lib
        self._h: int | None = h
        self._pid = os.getpid()
        # Calls hold the read side; close takes the write side, so it waits for the calls in progress.
        self._lock = threading.Condition()
        self._active = 0

    @classmethod
    def open_at(
        cls,
        path: str | os.PathLike[str],
        schema: str,
        *,
        mode: str = "open_or_create",
        durability: str = "synced",
    ) -> Embedded:
        """Opens the database in the directory ``path``, the data directory of ``oliviadb-server``.

        ``mode``: ``"create"`` (the directory is missing or empty), ``"open"`` (an existing database) or
        ``"open_or_create"``. ``durability``: ``"synced"`` (a commit is on disk before the call returns) or
        ``"may_lose_data_on_power_failure"`` (no sync: a crash of the system or a power failure can lose
        acknowledged writes and can leave a database that does not open). A refusal (another schema, a newer
        format, a damaged store, a database in use) is an ``EmbeddedError`` and changes no file."""
        if mode not in _MODES:
            raise ValueError(f"mode {mode!r}: one of {', '.join(map(repr, _MODES))}")
        if durability not in _DURABILITY:
            raise ValueError(f"durability {durability!r}: one of {', '.join(map(repr, _DURABILITY))}")
        lib = _load()
        err, n = _u8p(), ctypes.c_size_t(0)
        d, src = _path(path), _b(schema)
        h = lib.oliviadb_embedded_open_at(
            d, len(d), src, len(src), _MODES[mode], _DURABILITY[durability], ctypes.byref(err), ctypes.byref(n)
        )
        if not h:
            raise EmbeddedError(_take(lib, err, n) or "oliviadb embedded: the database was not opened")
        db = cls.__new__(cls)
        db._start(lib, h)
        return db

    @staticmethod
    def restore_backup(backup: str | os.PathLike[str], path: str | os.PathLike[str]) -> None:
        """Makes the new data directory ``path`` from the backup in ``backup``."""
        lib = _load()
        err, n = _u8p(), ctypes.c_size_t(0)
        b, d = _path(backup), _path(path)
        if lib.oliviadb_embedded_restore(b, len(b), d, len(d), ctypes.byref(err), ctypes.byref(n)) != 0:
            raise EmbeddedError(_take(lib, err, n) or "oliviadb embedded: restore failed")

    def admin(self) -> Admin:
        """The administrator of this database: erasure of a data subject, backup, release of history.
        A client of :meth:`client` has no such rights."""
        return Admin(self)

    def _enter(self) -> int:
        # Before the lock: a forked child can inherit it held.
        if os.getpid() != self._pid:
            raise EmbeddedError(_FORKED)
        with self._lock:
            if self._h is None:
                raise EmbeddedError("the database is closed")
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
        """A client of a tenant no request has used.

        >>> schema = (
        ...     'schema demo version 1\\n'
        ...     'aggregate Item { key id: string(16) 1 name: string(40) }\\n'
        ...     'profile app for service "svc" { get Item/{id} insert Item }\\n'
        ... )
        >>> with Embedded(schema) as store:
        ...     c = store.fresh_tenant("svc")
        ...     _ = c.request("POST", "/v1/aggregates/Item/I1", {"fields": {"name": "Bolt"}})
        ...     c.request("GET", "/v1/aggregates/Item/I1")["fields"]["name"]
        'Bolt'
        """

        def go(h: int) -> str:
            out, n = _u8p(), ctypes.c_size_t(0)
            rc = self._lib.oliviadb_embedded_fresh_tenant(h, ctypes.byref(out), ctypes.byref(n))
            text = _take(self._lib, out, n)
            if rc != 0:
                raise EmbeddedError(text or "oliviadb embedded: fresh_tenant failed")
            return text

        return self.client(self._call(go), principal)

    def close(self) -> None:
        """Waits for the calls in progress and closes. A database on disk keeps its files; a temporary one
        is removed. In a forked child it does nothing: the database is the parent's."""
        if os.getpid() != self._pid:
            return
        with self._lock:
            if self._h is None:
                return
            h, self._h = self._h, None
            while self._active:
                self._lock.wait()
        err, n = _u8p(), ctypes.c_size_t(0)
        rc = self._lib.oliviadb_embedded_shutdown(h, ctypes.byref(err), ctypes.byref(n))
        msg = _take(self._lib, err, n)
        self._lib.oliviadb_embedded_close(h)
        if rc != 0:
            raise EmbeddedError(msg or "oliviadb embedded: close failed")

    def __enter__(self) -> Embedded:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    def __del__(self) -> None:
        with contextlib.suppress(Exception):
            self.close()


class Admin:
    """The administrator of an :class:`Embedded` database (``db.admin()``).

    >>> import tempfile
    >>> schema = (
    ...     'schema demo version 1\\n'
    ...     'aggregate Item { key id: string(16) 1 name: string(40) }\\n'
    ...     'profile app for service "svc" { get Item/{id} insert Item }\\n'
    ... )
    >>> with tempfile.TemporaryDirectory() as d, Embedded.open_at(d + "/db", schema) as store:
    ...     store.admin().backup(d + "/bak")
    ...     available()
    True
    """

    def __init__(self, db: Embedded) -> None:
        self._db = db

    def client(self, tenant: str, principal: str) -> EmbeddedClient:
        """A client of ``tenant`` with the admin scope, acting as ``principal``. The erasure of a data
        subject is confirmed by a second administrator, as on a server."""
        return EmbeddedClient(self._db, tenant, principal, admin=True)

    def backup(self, path: str | os.PathLike[str]) -> None:
        """Copies the open database to the directory ``path``, which must not exist."""
        lib, out = self._db._lib, _path(path)

        def go(h: int) -> None:
            err, n = _u8p(), ctypes.c_size_t(0)
            if lib.oliviadb_embedded_backup(h, out, len(out), ctypes.byref(err), ctypes.byref(n)) != 0:
                raise EmbeddedError(_take(lib, err, n) or "oliviadb embedded: backup failed")

        self._db._call(go)

    def release_history(self) -> str | None:
        """Releases old history now. ``None`` when done, else why nothing may be released yet."""
        lib = self._db._lib

        def go(h: int) -> str | None:
            out, n = _u8p(), ctypes.c_size_t(0)
            rc = lib.oliviadb_embedded_release_history(h, ctypes.byref(out), ctypes.byref(n))
            text = _take(lib, out, n)
            if rc < 0:
                raise EmbeddedError(text or "oliviadb embedded: release_history failed")
            return text if rc == 1 else None

        return cast("str | None", self._db._call(go))


#: The request headers the server also takes as parameters of the path, and the parameter of each.
_AS_PARAMETER = {"idempotency-key": "idempotency-key", "oliviadb-txn-id": "txn-id", "traceparent": "traceparent"}


def _with_headers(method: str, path: str, headers: dict[str, str] | None) -> str:
    """``path`` with what ``headers`` say. A call in process has no headers: what the server takes as a
    parameter goes into the path, and anything else is refused, never left out."""
    for name, value in (headers or {}).items():
        parameter = _AS_PARAMETER.get(name.lower())
        if parameter is None:
            detail = f"the embedded engine cannot take the header {name}: {method} {path.split('?')[0]} was not sent"
            raise NotSupportedError(422, {"type": "not-supported", "detail": detail})
        value = value.strip(" \t")  # as a server reads a header's value
        path += f"{'&' if '?' in path else '?'}{parameter}={urllib.parse.quote(value, safe='')}"
    return path


class EmbeddedClient(OliviaDbClient):
    """A tenant of a database as one principal. It answers the network API's routes as the server does
    (status, body, version), so ``Db(client)`` runs the typed code unchanged: it is an ``OliviaDbClient`` whose
    requests go to the library in process. Event streams are the only routes that are not there."""

    def __init__(self, store: Embedded, tenant: str, principal: str, *, admin: bool = False) -> None:
        super().__init__("http://embedded.invalid", api_key="embedded", pool_size=0, retries=0, retry_for=0)
        self._store = store
        self.tenant = tenant
        self.principal = principal
        self._admin = admin

    def exchange(self, method: str, path: str, body: dict[str, Any] | None = None) -> tuple[int, dict[str, Any]]:
        """One request as the answer: the HTTP status (a refusal too) and the parsed JSON body."""
        lib = self._store._lib
        data = None if body is None else json.dumps(body, ensure_ascii=False).encode("utf-8")
        t, p, m, pa = _b(self.tenant), _b(self.principal), _b(method), _b(path)

        def go(h: int) -> tuple[int, str]:
            status, out, n = ctypes.c_uint16(0), _u8p(), ctypes.c_size_t(0)
            call = lib.oliviadb_embedded_admin_request if self._admin else lib.oliviadb_embedded_request
            rc = call(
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
            raise EmbeddedError(
                f"{method} {path.split('?')[0]}: the library answered {st} with a body that is not JSON"
            ) from e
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
        # No answer is lost in process: no handle is made (``txn``). The caller's own is in the body of
        # a transaction, or a header of a one-node write, which is carried as below.
        if stream:
            raise NotImplementedError(_NO_STREAM)
        if self._closed:
            raise EmbeddedError("the client is closed")
        if path == "/v1/memory/remember" and headers:
            # this route takes the key as the step id of its body
            key = next((v for n, v in headers.items() if n.lower() == "idempotency-key"), None)
            if key is not None:
                if (body or {}).get("step_id", key) != key:
                    detail = "Idempotency-Key: the header and the body's step_id name two keys"
                    raise NotSupportedError(422, {"type": "invalid-request", "detail": detail})
                body = {**(body or {}), "step_id": key}
                headers = {n: v for n, v in headers.items() if n.lower() != "idempotency-key"}
        status, doc = self.exchange(method, _with_headers(method, path, headers), body)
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
        """Not supported in the embedded engine; always raises ``NotImplementedError``."""
        raise NotImplementedError(_NO_STREAM)
