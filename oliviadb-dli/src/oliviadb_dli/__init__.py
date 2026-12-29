# SPDX-License-Identifier: Apache-2.0
"""DL/I calls from Python on OliviaDB's DL/I library (``liboliviadb_dli``, C ABI 13 or later).

Open a store, import DBDGEN and PSBGEN source, schedule a program on a PSB and make its calls
with I/O areas and segment search arguments, as an IMS program does through its PCBs::

    from oliviadb_dli import Library, Runtime, Ssa

    lib = Library.load()
    with lib.open("store") as sys:
        sys.load_library("dli")                      # PARTDB.dbd, PARTPSB.psb
        prog = sys.schedule("PARTPSB", Runtime.ASCII_BE)
        io = bytearray(prog.io_size(1))
        status = prog.call(1, "GU", io, [Ssa("PART").qual("PARTNO", "=", b"P001").build()])
        prog.terminate()                             # commit; abort() backs out

The library is loaded from the file ``OLIVIADB_DLI_LIB`` names, else from the copy the wheel
carries (``oliviadb_dli/lib/``), else through the system's library search path. The Python code
and the library are both Apache-2.0.
"""

from __future__ import annotations

import contextlib
import ctypes
import ctypes.util
import enum
import json
import os
import pathlib
import re
import sys
import weakref
from collections.abc import Iterable, Sequence
from typing import Any, ClassVar

__all__ = [
    "MIN_ABI_VERSION",
    "AbendError",
    "ArgumentError",
    "DliError",
    "ForbiddenError",
    "Library",
    "LibraryError",
    "LoadError",
    "LockWaitError",
    "Pcb",
    "Program",
    "Runtime",
    "Ssa",
    "Status",
    "StoreDamagedError",
    "System",
    "library_file_name",
]

#: The lowest C ABI version this package works with: 13, OliviaDB 0.1.0 (client mode needs 14, 0.1.1).
MIN_ABI_VERSION = 13


class DliError(Exception):
    """An error of this package."""


class LoadError(DliError):
    """The library could not be loaded, or is older than MIN_ABI_VERSION."""


class LibraryError(DliError):
    """A call of the library failed (its oliviadb_last_error text; a DL/I call's -1). ``status`` is the
    HTTP status a DL/I server refused with (client mode), else None."""

    def __init__(self, message: str, status: int | None = None) -> None:
        super().__init__(message)
        self.status = status


class StoreDamagedError(LibraryError):
    """The store's directory is damaged or incomplete (``corruption:`` in the library's text, which
    names the directory or file): nothing was changed. Do not try again; restore the store.
    ``path`` is the directory or file the text names, else None."""

    def __init__(self, message: str) -> None:
        super().__init__(message)
        found = re.search(r"corruption: (.*?): ", message)
        self.path: str | None = found.group(1) if found and re.search(r"[/\\]", found.group(1)) else None


class ForbiddenError(LibraryError):
    """A DL/I server refused with 403: the key or token may not do this. ``scope`` is the scope the
    server says is missing (``oliviadb.read``, ``oliviadb.write``), else None."""

    def __init__(self, message: str, status: int | None = 403, scope: str | None = None) -> None:
        super().__init__(message, status)
        self.scope = scope


def _library_error(message: str) -> LibraryError:
    """The class of a library error, by the parts of its text the server and the engine write."""
    if "corruption: " in message:
        return StoreDamagedError(message)
    found = re.search(r" \((\d{3})\)$", message)
    status = int(found.group(1)) if found else None
    if status == 403:
        scope = re.search(r"\((oliviadb\.[a-z_]+)\)", message)
        return ForbiddenError(message, status, scope.group(1) if scope else None)
    return LibraryError(message, status)


class AbendError(DliError):
    """The DL/I call ended the program abnormally (-2); ``code`` is the abend code (U0778, U0777).
    The unit of work was backed out; end the program with Program.abort."""

    def __init__(self, code: str) -> None:
        super().__init__(f"the program ended abnormally: {code}")
        self.code = code


class LostError(DliError):
    """Client mode (C ABI 14): the connection to the DL/I server ended during the call (-5).
    The unit of work since the last commit point is backed out in the server; after a commit
    point, System.outcome() says whether it committed."""


class LockWaitError(DliError):
    """The call needs a lock another program holds (-3); nothing was done, call again later.

    holders names who blocks the call, as of when it was refused (Program.waiting_for() asks
    again later): each entry is the owner given to System.schedule, or else the Program."""

    def __init__(self, message: str, holders: list[Any] | None = None, unknown: str = "") -> None:
        super().__init__(message)
        self._holders = holders
        self._unknown = unknown

    @property
    def holders(self) -> list[Any]:
        """Empty: nothing blocks the call any more, make it again. Raises LibraryError when the
        holders are not known (client mode, or a library older than C ABI 23), never an empty
        list for that."""
        if self._holders is None:
            raise LibraryError(self._unknown or "who holds the lock is not known")
        return list(self._holders)


class ArgumentError(DliError):
    """An argument this package cannot pass."""


class Runtime(enum.IntEnum):
    """How the program's storage represents characters and binary numbers."""

    EBCDIC = 0  #: EBCDIC (code page 037), big-endian binary
    ASCII_BE = 1  #: ASCII, big-endian binary
    ASCII_LE = 2  #: ASCII, little-endian binary


class Status:
    """A DL/I status code: two blanks on success, else two characters (GE, GB, II, ...)."""

    __slots__ = ("code",)

    def __init__(self, code: str) -> None:
        self.code = code

    @classmethod
    def _of(cls, rc: int) -> Status:
        return cls("  " if rc == 0 else chr((rc >> 8) & 0xFF) + chr(rc & 0xFF))

    @property
    def blank(self) -> bool:
        """``True`` when the status code is two blanks (``"  "``), indicating a successful DL/I call.

        >>> Status("  ").blank
        True
        >>> Status("GE").blank
        False
        """
        return self.code == "  "

    def __eq__(self, other: object) -> bool:
        if isinstance(other, Status):
            return self.code == other.code
        if isinstance(other, str):
            return self.code == other
        return NotImplemented

    def __hash__(self) -> int:
        return hash(self.code)

    def __str__(self) -> str:
        return self.code

    def __repr__(self) -> str:
        return f"Status({self.code!r})"


class _Arg(ctypes.Structure):
    _fields_ = [("ptr", ctypes.c_void_p), ("len", ctypes.c_size_t)]


class _GroupCall(ctypes.Structure):
    """``oliviadb_group_call`` (C ABI 17)."""

    _fields_ = [
        ("func", ctypes.c_ubyte * 4),
        ("args", ctypes.POINTER(_Arg)),
        ("nargs", ctypes.c_size_t),
        ("result_mask", ctypes.c_void_p),
        ("status", ctypes.c_int),
    ]


class _ReadCall(ctypes.Structure):
    """``oliviadb_read_call`` (C ABI 19)."""

    _fields_ = [
        ("pcb", ctypes.c_int),
        ("func", ctypes.c_ubyte * 4),
        ("mask", ctypes.c_void_p),
        ("mask_len", ctypes.c_size_t),
        ("args", ctypes.POINTER(_Arg)),
        ("nargs", ctypes.c_size_t),
        ("status", ctypes.c_int),
    ]


def library_file_name() -> str:
    """The library's file name on this platform."""
    if sys.platform == "darwin":
        return "liboliviadb_dli.dylib"
    if sys.platform == "win32":
        return "oliviadb_dli.dll"
    return "liboliviadb_dli.so"


_P = ctypes.c_void_p
_SIGS: dict[str, tuple[Any, list[Any]]] = {
    "oliviadb_abi_version": (ctypes.c_int, []),
    "oliviadb_last_error": (ctypes.c_char_p, []),
    "oliviadb_open": (_P, [ctypes.c_char_p, ctypes.c_int]),
    "oliviadb_close": (None, [_P]),
    "oliviadb_define": (ctypes.c_int, [_P, ctypes.c_char_p, ctypes.c_size_t]),
    "oliviadb_load_library": (ctypes.c_int, [_P, ctypes.c_char_p]),
    "oliviadb_map_database": (ctypes.c_int, [_P, ctypes.c_char_p, ctypes.c_char_p]),
    "oliviadb_set_dd": (ctypes.c_int, [_P, ctypes.c_char_p, ctypes.c_char_p]),
    "oliviadb_schedule": (_P, [_P, ctypes.c_char_p, ctypes.c_int]),
    "oliviadb_pcb_count": (ctypes.c_int, [_P]),
    "oliviadb_pcb_address": (_P, [_P, ctypes.c_int]),
    "oliviadb_mask_len": (ctypes.c_size_t, [_P, ctypes.c_int]),
    "oliviadb_io_size": (ctypes.c_size_t, [_P, ctypes.c_int]),
    "oliviadb_call": (
        ctypes.c_int,
        [_P, ctypes.c_int, ctypes.c_char_p, _P, ctypes.c_size_t, ctypes.POINTER(_Arg), ctypes.c_int],
    ),
    "oliviadb_abend_code": (ctypes.c_char_p, [_P]),
    "oliviadb_sync": (ctypes.c_int, [_P]),
    "oliviadb_backout": (ctypes.c_int, [_P]),
    "oliviadb_terminate": (ctypes.c_int, [_P]),
    "oliviadb_abort": (None, [_P]),
}


def _path(p: str | os.PathLike[str]) -> bytes:
    s = os.fspath(p)
    if "\0" in s:
        raise ArgumentError(f"{s!r} contains a NUL character")
    return s.encode()


def _name(s: str) -> bytes:
    if "\0" in s:
        raise ArgumentError(f"{s!r} contains a NUL character")
    return s.encode()


# int (*)(void *ctx, const char *segment, const unsigned char *image, size_t len): C ABI 20.
_RECORD_FN = ctypes.CFUNCTYPE(ctypes.c_int, ctypes.c_void_p, ctypes.c_char_p, ctypes.c_void_p, ctypes.c_size_t)


class Library:
    """The loaded liboliviadb_dli."""

    def __init__(self, path: str) -> None:
        try:
            self._dll = ctypes.CDLL(path)
        except OSError as e:
            raise LoadError(f"{path}: {e}") from e
        for name, (res, args) in _SIGS.items():
            try:
                f = getattr(self._dll, name)
            except AttributeError as e:
                raise LoadError(f"{path}: no {name}") from e
            f.restype = res
            f.argtypes = args
        self.path = path
        # C ABI 14 (client mode): absent from older libraries.
        names = ("oliviadb_connect", "oliviadb_is_remote", "oliviadb_outcome")
        self._client = all(hasattr(self._dll, n) for n in names)
        if self._client:
            self._dll.oliviadb_connect.restype = ctypes.c_void_p
            self._dll.oliviadb_connect.argtypes = [ctypes.c_char_p, ctypes.c_char_p]
            for n in ("oliviadb_is_remote", "oliviadb_outcome"):
                getattr(self._dll, n).restype = ctypes.c_int
                getattr(self._dll, n).argtypes = [ctypes.c_void_p]
        # C ABI 15 (OliviaDB's own randomizing module chosen by the host): absent from older libraries.
        self._olvhash1 = hasattr(self._dll, "oliviadb_register_olvhash1")
        if self._olvhash1:
            self._dll.oliviadb_register_olvhash1.restype = ctypes.c_int
            self._dll.oliviadb_register_olvhash1.argtypes = [ctypes.c_void_p, ctypes.c_char_p]
        # C ABI 16 (a call site's layout): absent from older libraries.
        self._call_layout = hasattr(self._dll, "oliviadb_call_layout")
        if self._call_layout:
            self._dll.oliviadb_call_layout.restype = ctypes.c_int64
            self._dll.oliviadb_call_layout.argtypes = [
                ctypes.c_void_p,
                ctypes.c_int,
                ctypes.c_char_p,
                ctypes.c_size_t,
                ctypes.c_int32,
            ]
        # C ABI 20 (a whole database's segments in one call): absent from older libraries.
        self._records = hasattr(self._dll, "oliviadb_replace_records") and hasattr(self._dll, "oliviadb_export_records")
        if self._records:
            self._dll.oliviadb_replace_records.restype = ctypes.c_int64
            self._dll.oliviadb_replace_records.argtypes = [
                ctypes.c_void_p,
                ctypes.c_char_p,
                ctypes.c_size_t,
                ctypes.POINTER(ctypes.c_char_p),
                ctypes.POINTER(ctypes.c_void_p),
                ctypes.POINTER(ctypes.c_size_t),
                ctypes.c_int,
                ctypes.c_int,
            ]
            self._dll.oliviadb_export_records.restype = ctypes.c_int64
            self._dll.oliviadb_export_records.argtypes = [ctypes.c_void_p, ctypes.c_char_p, _RECORD_FN, ctypes.c_void_p]
        # C ABI 17 to 19 (client mode: calls grouped in one request): absent from older libraries.
        self._group = hasattr(self._dll, "oliviadb_call_group")
        if self._group:
            self._dll.oliviadb_call_group.restype = ctypes.c_int
            self._dll.oliviadb_call_group.argtypes = [
                ctypes.c_void_p,
                ctypes.c_int,
                ctypes.c_void_p,
                ctypes.c_size_t,
                ctypes.POINTER(_GroupCall),
                ctypes.c_size_t,
            ]
        self._group_sync = hasattr(self._dll, "oliviadb_call_group_sync")
        if self._group_sync:
            self._dll.oliviadb_call_group_sync.restype = ctypes.c_int
            self._dll.oliviadb_call_group_sync.argtypes = [
                ctypes.c_void_p,
                ctypes.c_int,
                ctypes.c_void_p,
                ctypes.c_size_t,
                ctypes.POINTER(_GroupCall),
                ctypes.c_size_t,
                ctypes.POINTER(ctypes.c_int),
            ]
        self._reads = hasattr(self._dll, "oliviadb_call_reads")
        if self._reads:
            self._dll.oliviadb_call_reads.restype = ctypes.c_int
            self._dll.oliviadb_call_reads.argtypes = [ctypes.c_void_p, ctypes.POINTER(_ReadCall), ctypes.c_size_t]
        # C ABI 23 (who blocks a call that waits): absent from older libraries.
        self._waiting = hasattr(self._dll, "oliviadb_waiting_for")
        if self._waiting:
            self._dll.oliviadb_program_id.restype = ctypes.c_uint64
            self._dll.oliviadb_program_id.argtypes = [ctypes.c_void_p]
            self._dll.oliviadb_waiting_for.restype = ctypes.c_int
            self._dll.oliviadb_waiting_for.argtypes = [ctypes.c_void_p, ctypes.POINTER(ctypes.c_uint64), ctypes.c_int]
        # C ABI 24 (the commit point of one program): absent from older libraries.
        self._program_outcome = hasattr(self._dll, "oliviadb_program_outcome")
        if self._program_outcome:
            self._dll.oliviadb_program_outcome.restype = ctypes.c_int
            self._dll.oliviadb_program_outcome.argtypes = [ctypes.c_void_p, ctypes.c_uint64]
        v = self.abi_version()
        if v < MIN_ABI_VERSION:
            raise LoadError(f"{path} has C ABI version {v}; this package needs {MIN_ABI_VERSION} or later")

    @classmethod
    def load(cls) -> Library:
        """From OLIVIADB_DLI_LIB, else the wheel's copy, else the system's library search path."""
        env = os.environ.get("OLIVIADB_DLI_LIB")
        if env:
            return cls(env)
        bundled = pathlib.Path(__file__).parent / "lib" / library_file_name()
        if bundled.is_file():
            return cls(str(bundled))
        found = ctypes.util.find_library("oliviadb_dli")
        if not found:
            raise LoadError(
                f"no {library_file_name()}: this installation carries none for {sys.platform}. Wheels with "
                "the library exist for Linux x86_64 and aarch64 with glibc 2.28 or later and for macOS arm64 "
                "and x86_64, none for musl (Alpine): there use a glibc-based image (Debian, Ubuntu, UBI), or "
                "run the OliviaDB server (container image ghcr.io/oliviadb/oliviadb) and reach it with a "
                "network client. Elsewhere build it (cargo build --release -p oliviadb-dli-lib) and set "
                "OLIVIADB_DLI_LIB to the file"
            )
        return cls(found)

    def abi_version(self) -> int:
        """Return the C ABI version reported by the loaded ``liboliviadb_dli`` shared library."""
        return int(self._dll.oliviadb_abi_version())

    def _error(self, what: str) -> LibraryError:
        m = self._dll.oliviadb_last_error()
        text = m.decode(errors="replace") if m else ""
        return _library_error(f"{what}: {text}" if text else what)

    def connect(
        self,
        address: str,
        *,
        key: str | None = None,
        key_file: str | None = None,
        ca_file: str | None = None,
        server_name: str | None = None,
        store: str | None = None,
        compact: bool | None = None,
        read_ahead: int | None = None,
        record_prefetch: bool | None = None,
        pattern: bool | None = None,
    ) -> System:
        """A system bound to the DL/I server at address (host:port, the native protocol over TLS;
        or unix:/path): its programs' calls run in the server (client mode, C ABI 14).

        compact, record_prefetch and pattern turn the setting on or off, read_ahead is the most
        calls the server may run ahead (0: none). A setting left out is taken from its
        OLIVIADB_DLI_* variable, else the default; one given wins over the variable."""
        if not self._client:
            raise LoadError(f"{self.path} has C ABI version {self.abi_version()}; client mode needs 14")
        given: dict[str, str | None] = {
            "key": key,
            "key_file": key_file,
            "ca_file": ca_file,
            "server_name": server_name,
            "store": store,
        }
        for name, flag in (("compact", compact), ("record_prefetch", record_prefetch), ("pattern", pattern)):
            if flag is not None:
                given[name] = "1" if flag else "0"
        if read_ahead is not None:
            given["read_ahead"] = str(int(read_ahead))
        opts = {k: v for k, v in given.items() if v is not None}
        h = self._dll.oliviadb_connect(_name(address), json.dumps(opts).encode())
        if not h:
            raise self._error(f"connect {address}")
        return System(self, h)

    def open(self, directory: str | os.PathLike[str], sync: bool = True) -> System:
        """Open (or create) the databases stored in a directory; sync: commits are durable on return.
        With OLIVIADB_DLI_SERVER set the system is bound to that DL/I server instead (client mode)."""
        h = self._dll.oliviadb_open(_path(directory), int(sync))
        if not h:
            raise self._error("open")
        return System(self, h)


class System:
    """The databases of one store directory with their DBD and PSB definitions.

    Thread-safe: open one system per store (or per DL/I server) and share it; it serves programs
    scheduled on several threads at once, each call holding the system's lock for its duration
    (``oliviadb_dli.h``, "Online use"; the calls release the GIL, so programs on different
    threads run in parallel). Close it when the application stops, after its programs ended."""

    def __init__(self, lib: Library, handle: int) -> None:
        self._lib = lib
        self._h: int | None = handle
        # The programs by their library id (C ABI 23), for waiting_for. Weak: a program the host
        # drops is still backed out by its __del__.
        self._programs: weakref.WeakValueDictionary[int, Program] = weakref.WeakValueDictionary()

    def _handle(self) -> int:
        if self._h is None:
            raise ArgumentError("the system is closed")
        return self._h

    def _check(self, rc: int, what: str) -> None:
        if rc != 0:
            raise self._lib._error(what)

    def is_remote(self) -> bool:
        """Whether the system is bound to a DL/I server (client mode)."""
        return bool(self._lib._client and self._lib._dll.oliviadb_is_remote(self._handle()) == 1)

    def outcome(self) -> bool:
        """Client mode, after LostError: whether the last commit point asked for committed. With
        several programs ask ``Program.outcome()``: since C ABI 24 this one raises LibraryError
        rather than choose between two programs' commit points."""
        if not self._lib._client:
            raise LoadError("client mode needs C ABI 14")
        rc = int(self._lib._dll.oliviadb_outcome(self._handle()))
        if rc == 1:
            return True
        if rc == 0:
            return False
        if rc == -5:
            raise LostError(str(self._lib._error("outcome")))
        raise self._lib._error("outcome")

    def define(self, source: str) -> None:
        """Import DBDGEN or PSBGEN source text."""
        b = source.encode("latin-1")
        self._check(self._lib._dll.oliviadb_define(self._handle(), b, len(b)), "define")

    def load_library(self, directory: str | os.PathLike[str]) -> None:
        """Import every *.dbd and *.psb file of a directory."""
        self._check(self._lib._dll.oliviadb_load_library(self._handle(), _path(directory)), "load library")

    def map_database(self, dbd: str, path: str | os.PathLike[str]) -> None:
        """Keep database dbd (and its secondary indexes) in the store at path, before its first use."""
        self._check(self._lib._dll.oliviadb_map_database(self._handle(), _name(dbd), _path(path)), "map database")

    def register_olvhash1(self, module: str = "*") -> None:
        """OliviaDB's own randomizing module, OLVHASH1, for HDAM and PHDAM databases whose DBD
        names module in RMNAME= ("*": every module not registered by its own name). IMS places
        the roots with the module the DBD names; the library includes no vendor module, so a
        database whose module is registered neither way is refused when first used, naming it.
        Registering OLVHASH1 is the choice of OliviaDB's order of roots; the data are the same.
        C ABI 15; not in client mode (the server's randomizers decide there)."""
        if not self._lib._olvhash1:
            raise LoadError(f"{self._lib.path} has C ABI version {self._lib.abi_version()}; register_olvhash1 needs 15")
        rc = self._lib._dll.oliviadb_register_olvhash1(self._handle(), _name(module))
        self._check(rc, f"register OLVHASH1 as {module}")

    def set_dd(self, dd: str, dataset: str | os.PathLike[str] | None) -> None:
        """The data set of a GSAM or HSAM DD for programs scheduled afterwards; None: a dummy."""
        ds = None if dataset is None else _path(dataset)
        self._check(self._lib._dll.oliviadb_set_dd(self._handle(), _name(dd), ds), "set DD")

    def _need_records(self, what: str) -> None:
        if not self._lib._records:
            raise LoadError(f"{self._lib.path} has C ABI version {self._lib.abi_version()}; {what} needs 20")

    def _replace(
        self, dbd: str, records: Iterable[tuple[str, bytes | bytearray]], runtime: Runtime, check: bool
    ) -> int:
        what = "check_records" if check else "replace_records"
        self._need_records(what)
        recs = [(_name(seg), bytes(image)) for seg, image in records]
        n = len(recs)
        names = (ctypes.c_char_p * max(n, 1))(*(r[0] for r in recs))
        images = (ctypes.c_void_p * max(n, 1))(*(ctypes.cast(ctypes.c_char_p(r[1]), ctypes.c_void_p) for r in recs))
        lens = (ctypes.c_size_t * max(n, 1))(*(len(r[1]) for r in recs))
        rc = int(
            self._lib._dll.oliviadb_replace_records(
                self._handle(), _name(dbd), n, names, images, lens, int(runtime), int(check)
            )
        )
        if rc < 0:
            raise self._lib._error(f"{what} {dbd}")
        return rc

    def replace_records(
        self, dbd: str, records: Iterable[tuple[str, bytes | bytearray]], runtime: Runtime = Runtime.ASCII_BE
    ) -> int:
        """Replace the whole content of database dbd with records, as one unit of work (C ABI 20,
        ``oliviadb_replace_records``). Each record is (segment name, segment image), in hierarchic
        sequence: every segment follows its parent, twins are in the order they are given (or by
        their sequence field), and the keys are the images' sequence fields. The records are
        validated first (segment names, parent types, duplicate keys, secondary index entries) with the
        database untouched; then the old segments and the index entries they own are removed and
        the new ones written in one atomic commit. Any error leaves the old content, and a crash
        leaves the old or the new content, never a mixture. Programs scheduled on the store may go
        on: their next call sees the new content. Returns the number of segments. Not in client
        mode. runtime says the character set of the images (the null value of index entries)."""
        return self._replace(dbd, records, runtime, False)

    def check_records(
        self, dbd: str, records: Iterable[tuple[str, bytes | bytearray]], runtime: Runtime = Runtime.ASCII_BE
    ) -> int:
        """Validate what replace_records would load, writing nothing; the same errors, else the
        number of segments."""
        return self._replace(dbd, records, runtime, True)

    def export_records(self, dbd: str) -> list[tuple[str, bytes]]:
        """The committed segments of database dbd in hierarchic sequence as (segment name,
        segment image): what replace_records takes, so ``replace_records(d, export_records(d))``
        leaves the database as it is. C ABI 20; not in client mode."""
        self._need_records("export_records")
        out: list[tuple[str, bytes]] = []
        failure: list[BaseException] = []

        def take(_ctx: int | None, seg: bytes, image: int | None, n: int) -> int:
            try:
                out.append((seg.decode("latin-1"), ctypes.string_at(image or 0, n) if n else b""))
            except BaseException as e:  # a callback must not raise into C
                failure.append(e)
                return 1
            return 0

        rc = int(self._lib._dll.oliviadb_export_records(self._handle(), _name(dbd), _RECORD_FN(take), None))
        if failure:
            raise failure[0]
        if rc < 0:
            raise self._lib._error(f"export_records {dbd}")
        return out

    def schedule(self, psb: str, runtime: Runtime, owner: object = None) -> Program:
        """Schedule a program with PSB psb; end it with terminate (commit) or abort (backout).
        owner is whatever the host knows the program by: LockWaitError.holders and
        Program.waiting_for() answer with it."""
        h = self._lib._dll.oliviadb_schedule(self._handle(), _name(psb), int(runtime))
        if not h:
            raise self._lib._error(f"schedule {psb}")
        program = Program(self, h, Runtime(runtime), owner)
        if program.id is not None:
            self._programs[program.id] = program
        return program

    def close(self) -> None:
        """Close the DL/I system handle and release its store or network connection. Safe to call twice."""
        if self._h is not None:
            self._lib._dll.oliviadb_close(self._h)
            self._h = None

    def __enter__(self) -> System:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()


class Pcb:
    """A copy of a PCB mask as the last call left it. Offsets: IMS 15.5 Application Programming,
    "Specifying the I/O PCB mask", Table 34 (page 208), and "Specifying the DB PCB mask",
    Table 35 (page 212). Character fields are in the program's character set."""

    def __init__(self, data: bytes, io: bool, big_endian: bool) -> None:
        self.bytes = data
        self.is_io_pcb = io
        self._order: Any = "big" if big_endian else "little"

    @property
    def status(self) -> bytes:
        """Status code, bytes 11-12 of both masks (note 3)."""
        return self.bytes[10:12]

    def _db(self) -> bytes:
        if self.is_io_pcb:
            raise ArgumentError("the I/O PCB has no database fields")
        return self.bytes

    @property
    def dbd_name(self) -> bytes:
        """DBD name (bytes 1-8 of the DB PCB mask). Raises :class:`ArgumentError` on an I/O PCB."""
        return self._db()[0:8]

    @property
    def level(self) -> bytes:
        """Segment hierarchy level number (bytes 9-10 of the DB PCB mask). Raises :class:`ArgumentError`
        on an I/O PCB."""
        return self._db()[8:10]

    @property
    def processing_options(self) -> bytes:
        """Processing options (``PROCOPT``, bytes 13-16 of the DB PCB mask). Raises :class:`ArgumentError`
        on an I/O PCB."""
        return self._db()[12:16]

    @property
    def segment_name(self) -> bytes:
        """Name of the last retrieved segment (bytes 21-28 of the DB PCB mask). Raises
        :class:`ArgumentError` on an I/O PCB."""
        return self._db()[20:28]

    @property
    def key_feedback_len(self) -> int:
        """Length in bytes of the current key feedback area (bytes 29-32 of the DB PCB mask).
        Raises :class:`ArgumentError` on an I/O PCB."""
        return int.from_bytes(self._db()[28:32], self._order)

    @property
    def sensitive_segments(self) -> int:
        """Number of sensitive segments defined for this PCB (bytes 33-36 of the DB PCB mask).
        Raises :class:`ArgumentError` on an I/O PCB."""
        return int.from_bytes(self._db()[32:36], self._order)

    @property
    def key_feedback(self) -> bytes:
        """Concatenated key feedback bytes from the root to the current segment (bytes 37+).
        Raises :class:`ArgumentError` on an I/O PCB."""
        n = min(self.key_feedback_len, max(len(self.bytes) - 36, 0))
        return self._db()[36 : 36 + n]


class Program:
    """A scheduled program: its PCBs, its DL/I calls, its unit of work. One thread at a time.

    Not thread-safe: schedule one program per thread or per unit of work and never call one from
    two threads at once, as one IMS region runs one program. A call that needs a lock another
    program holds raises ``LockWaitError`` (nothing was done): make it again."""

    def __init__(self, system: System, handle: int, runtime: Runtime, owner: object = None) -> None:
        self._system = system
        self._dll = system._lib._dll
        self._h: int | None = handle
        #: What the host gave System.schedule to know this program by.
        self.owner = owner
        #: The library's number of this program, not reused within the process; None with a
        #: library older than C ABI 23.
        self.id: int | None = int(self._dll.oliviadb_program_id(handle)) if system._lib._waiting else None
        self.runtime = runtime

    def _handle(self) -> int:
        if self._h is None:
            raise ArgumentError("the program has ended")
        return self._h

    def pcb_count(self) -> int:
        """The I/O PCB (0) and the PSB's PCBs (1..)."""
        return max(int(self._dll.oliviadb_pcb_count(self._handle())), 0)

    def io_size(self, pcb: int) -> int:
        """Bytes of the I/O area the library may read or write for calls on PCB pcb."""
        return int(self._dll.oliviadb_io_size(self._handle(), pcb))

    def pcb(self, pcb: int) -> Pcb:
        """A copy of PCB pcb's mask."""
        self._pcb_index(pcb)
        n = int(self._dll.oliviadb_mask_len(self._h, pcb))
        addr = self._dll.oliviadb_pcb_address(self._h, pcb)
        if not addr:
            raise self._system._lib._error("PCB address")
        return Pcb(ctypes.string_at(addr, n), pcb == 0, self.runtime != Runtime.ASCII_LE)

    def _pcb_index(self, pcb: int) -> None:
        n = self.pcb_count()
        if not 0 <= pcb < n:
            raise ArgumentError(f"PCB {pcb}: the program has {n} PCBs")

    def call(self, pcb: int, func: str, io: bytearray, ssas: Sequence[bytes] = ()) -> Status:
        """A database call on PCB pcb: function (GU, GN, ISRT, ...; padded to 4), the I/O area
        (written in place) and the SSAs. Names and function codes are ASCII: an EBCDIC program
        uses call_bytes."""
        if self.runtime == Runtime.EBCDIC:
            raise ArgumentError("the function code of an EBCDIC program is EBCDIC bytes: use call_bytes")
        if not (1 <= len(func) <= 4) or not func.isascii() or not func.isprintable() or " " in func:
            raise ArgumentError(f"function code {func!r}: 1 to 4 ASCII characters")
        return self.call_bytes(pcb, func.ljust(4).encode(), [io, *(bytearray(s) for s in ssas)])

    def call_bytes(self, pcb: int, func: bytes, args: Sequence[bytearray]) -> Status:
        """A call with the function code as the program's 4 bytes and every argument after the
        PCB: database calls the I/O area then the SSAs; system service calls on the I/O PCB (0)
        their argument areas. The library writes into the areas it returns data in."""
        self._pcb_index(pcb)
        if len(func) != 4:
            raise ArgumentError("the function code is 4 bytes")
        bufs = [
            (ctypes.c_char * max(len(a), 1)).from_buffer(a) if len(a) else ctypes.create_string_buffer(1) for a in args
        ]
        arr = (_Arg * max(len(args), 1))()
        for i, (a, b) in enumerate(zip(args, bufs, strict=True)):
            arr[i].ptr = ctypes.addressof(b)
            arr[i].len = len(a)
        rc = int(self._dll.oliviadb_call(self._h, pcb, func, None, 0, arr, len(args)))
        if rc == -1:
            raise self._system._lib._error("call")
        if rc == -2:
            raise AbendError(self.abend_code())
        if rc == -3:
            raise self._lock_wait()
        if rc == -5:
            raise LostError(str(self._system._lib._error("call")))
        return Status._of(rc)

    def _func4(self, func: bytes | str) -> bytes:
        """A function code as the 4 bytes the library takes: ASCII text padded to 4, or (an
        EBCDIC program's) the 4 bytes."""
        if isinstance(func, bytes):
            if len(func) != 4:
                raise ArgumentError("the function code is 4 bytes")
            return func
        if self.runtime == Runtime.EBCDIC:
            raise ArgumentError("the function code of an EBCDIC program is EBCDIC bytes")
        if not (1 <= len(func) <= 4) or not func.isascii() or not func.isprintable() or " " in func:
            raise ArgumentError(f"function code {func!r}: 1 to 4 ASCII characters")
        return func.ljust(4).encode()

    def _areas(self, args: Sequence[bytearray], keep: list[Any]) -> tuple[Any, int]:
        """The argument areas of one member as the library's array (the buffers stay in keep)."""
        arr = (_Arg * max(len(args), 1))()
        for i, a in enumerate(args):
            b = (ctypes.c_char * len(a)).from_buffer(a) if len(a) else ctypes.create_string_buffer(1)
            keep.append(b)
            arr[i].ptr = ctypes.addressof(b)
            arr[i].len = len(a)
        keep.append(arr)
        return arr, len(args)

    def _member_status(self, rc: int, what: str) -> Status:
        if rc == -2:
            raise AbendError(self.abend_code())
        if rc == -3:
            raise self._lock_wait()
        if rc == -5:
            raise LostError(str(self._system._lib._error(what)))
        if rc < 0:
            raise self._system._lib._error(what)
        return Status._of(rc)

    def _group(
        self, pcb: int, members: Sequence[tuple[bytes | str, Sequence[bytearray]]], sync: bool
    ) -> tuple[list[Status], bool]:
        lib = self._system._lib
        if not (lib._group_sync if sync else lib._group):
            raise LoadError(
                f"{lib.path} has C ABI version {lib.abi_version()}; call_group needs 17, call_group_sync 18"
            )
        what = "call group sync" if sync else "call group"
        if not 1 <= len(members) <= 4096:
            raise ArgumentError("a group has 1 to 4096 members")
        self._pcb_index(pcb)
        if pcb < 1:
            raise ArgumentError("a group runs on a database PCB (1..)")
        keep: list[Any] = []
        calls = (_GroupCall * len(members))()
        for i, (func, args) in enumerate(members):
            if not 1 <= len(args) <= 64:
                raise ArgumentError(f"member {i}: 1 to 64 argument areas (the I/O area, then the SSAs)")
            calls[i].func[:] = list(self._func4(func))
            arr, n = self._areas([a if isinstance(a, bytearray) else bytearray(a) for a in args], keep)
            calls[i].args = arr
            calls[i].nargs = n
            calls[i].status = -99
        n = int(self._dll.oliviadb_mask_len(self._handle(), pcb))
        addr = self._dll.oliviadb_pcb_address(self._h, pcb)
        committed = ctypes.c_int(0)
        if sync:
            rc = int(
                self._dll.oliviadb_call_group_sync(self._h, pcb, addr, n, calls, len(members), ctypes.byref(committed))
            )
        else:
            rc = int(self._dll.oliviadb_call_group(self._h, pcb, addr, n, calls, len(members)))
        if rc == -5:
            raise LostError(str(lib._error(what)))
        if rc < 0:
            raise lib._error(what)
        return [self._member_status(calls[i].status, what) for i in range(rc)], bool(committed.value)

    def call_group(self, pcb: int, members: Sequence[tuple[bytes | str, Sequence[bytearray]]]) -> list[Status]:
        """An ordered group of calls on database PCB pcb in one request (C ABI 17,
        ``oliviadb_call_group``; spec ``dli-programs.md`` 3.6; through a DL/I server only). Each
        member is the function code and its argument areas (the I/O area, then the SSAs): either
        all ISRTs, or REPL or DLET followed by GHU, GHN or GHNP. The calls run until the first
        nonblank status; the result is one status for each call that ran (fewer than the members
        when one stopped the group). Nothing is committed. A group that was lost (``LostError``)
        is never repeated: ask ``System.outcome()``."""
        return self._group(pcb, members, False)[0]

    def call_group_sync(
        self, pcb: int, members: Sequence[tuple[bytes | str, Sequence[bytearray]]]
    ) -> tuple[list[Status], bool]:
        """``call_group`` of ISRTs, or one REPL or one DLET, closed by a commit point in the same
        request (C ABI 18, ``oliviadb_call_group_sync``). Returns the statuses and whether the
        commit point was made: it is when every member had a blank status, and not when a
        member stopped the group (nothing was committed then)."""
        return self._group(pcb, members, True)

    def call_reads(self, members: Sequence[tuple[int, bytes | str, Sequence[bytearray]]]) -> list[Status]:
        """Independent retrievals through distinct database PCBs in one request (C ABI 19,
        ``oliviadb_call_reads``; spec ``dli-programs.md`` 3.8; through a DL/I server only). Each
        member is (PCB number, GU, GN or GNP, its argument areas: the I/O area, then the SSAs);
        2 to 64 members, each PCB once. They run in member order as the same calls made one by
        one would: a nonblank status of one stops no other. Returns each member's status, with
        its I/O area and its PCB's mask written."""
        lib = self._system._lib
        if not lib._reads:
            raise LoadError(f"{lib.path} has C ABI version {lib.abi_version()}; call_reads needs 19")
        if not 2 <= len(members) <= 64:
            raise ArgumentError("call_reads takes 2 to 64 members")
        keep: list[Any] = []
        calls = (_ReadCall * len(members))()
        for i, (pcb, func, args) in enumerate(members):
            self._pcb_index(pcb)
            if pcb < 1:
                raise ArgumentError("a read runs on a database PCB (1..)")
            if len(args) > 64:
                raise ArgumentError(f"member {i}: at most 64 argument areas")
            calls[i].pcb = pcb
            calls[i].func[:] = list(self._func4(func))
            calls[i].mask = self._dll.oliviadb_pcb_address(self._handle(), pcb)
            calls[i].mask_len = int(self._dll.oliviadb_mask_len(self._h, pcb))
            arr, n = self._areas([a if isinstance(a, bytearray) else bytearray(a) for a in args], keep)
            calls[i].args = arr
            calls[i].nargs = n
            calls[i].status = -99
        rc = int(self._dll.oliviadb_call_reads(self._h, calls, len(members)))
        if rc == -5:
            raise LostError(str(lib._error("call reads")))
        if rc < 0:
            raise lib._error("call reads")
        return [self._member_status(calls[i].status, "call reads") for i in range(rc)]

    def call_layout(self, pcb: int, layout: str, variant: int = -1) -> int:
        """A call site's layout (C ABI 16, ``oliviadb_call_layout``; spec ``dli-programs.md`` 3.5):
        the layout of the I/O area of this program's next call through database PCB pcb (1: the
        PSB's first), as JSON of spec ``schema.md`` 4.1 with its ``source`` (``kind``, ``name``,
        and ``text``: the copybook the I/O area was compiled from); variant the REDEFINES variant
        the writes record (1-based, -1: none). The layout is registered in the PCB's database (the
        same layout keeps its number) and the next call's writes of its segment record it, in
        process and through a DL/I server alike. Returns the layout's local number."""
        lib = self._system._lib
        if not lib._call_layout:
            raise LoadError(f"{lib.path} has C ABI version {lib.abi_version()}; call_layout needs 16")
        if "\0" in layout:
            raise ArgumentError("the layout contains a NUL character")
        b = layout.encode()
        n = int(self._dll.oliviadb_call_layout(self._handle(), pcb, b, len(b), variant))
        if n == -5:
            raise LostError(str(lib._error("call layout")))
        if n < 0:
            raise lib._error("call layout")
        return n

    def outcome(self) -> bool:
        """Client mode: whether this program's last commit point committed, False also when it
        asked for none. Ask after LostError from a call, sync or terminate of this program; it
        answers for this program alone, also after the program has ended. Needs C ABI 24."""
        lib = self._system._lib
        if not lib._program_outcome or self.id is None:
            raise LoadError(f"{lib.path} has C ABI version {lib.abi_version()}; Program.outcome needs 24")
        rc = int(self._dll.oliviadb_program_outcome(self._system._handle(), self.id))
        if rc == 1:
            return True
        if rc == 0:
            return False
        if rc == -5:
            raise LostError(str(lib._error("outcome")))
        raise lib._error("outcome")

    def waiting_for(self) -> list[Any]:
        """Who blocks this program's call that raised LockWaitError, as of now: the programs
        that hold a lock it needs and the programs queued before it, each as its owner (else
        the Program). Empty when nothing blocks it any more (make the call again) or its last
        call did not wait. Raises LibraryError with a library older than C ABI 23, and in client
        mode, where a call waits in the server and never raises LockWaitError. Call it from the
        thread that uses the program, or while no thread is in one of its calls."""
        h = self._handle()
        if not self._system._lib._waiting:
            raise LibraryError(f"{self._system._lib.path} cannot say who holds a lock: it needs C ABI 23")
        cap = 8
        while True:
            ids = (ctypes.c_uint64 * cap)()
            n = int(self._dll.oliviadb_waiting_for(h, ids, cap))
            if n < 0:
                raise self._system._lib._error("waiting_for")
            if n <= cap:
                break
            cap = n
        out: list[Any] = []
        for i in ids[:n]:
            # A program that ended since the library answered holds nothing any more.
            holder = self._system._programs.get(i)
            if holder is not None and holder._h is not None:
                out.append(holder.owner if holder.owner is not None else holder)
        return out

    def _lock_wait(self) -> LockWaitError:
        message = "the call waits for a lock another program holds"
        try:
            return LockWaitError(message, self.waiting_for())
        except LibraryError as e:
            return LockWaitError(message, unknown=str(e))

    def abend_code(self) -> str:
        """Return the abend code recorded for the last call on this program, or ``""`` when none."""
        c = self._dll.oliviadb_abend_code(self._handle())
        return c.decode(errors="replace") if c else ""

    def sync(self) -> None:
        """Sync point for a program that goes on: commit, release locks, positions reset."""
        rc = self._dll.oliviadb_sync(self._handle())
        if rc == -5:
            raise LostError(str(self._system._lib._error("sync")))
        if rc != 0:
            raise self._system._lib._error("sync")

    def backout(self) -> None:
        """Back out the updates since the last sync point and go on."""
        rc = self._dll.oliviadb_backout(self._handle())
        if rc == -5:
            raise LostError(str(self._system._lib._error("backout")))
        if rc != 0:
            raise self._system._lib._error("backout")

    def terminate(self) -> None:
        """End the program normally: its updates are committed."""
        h = self._handle()
        self._h = None
        rc = self._dll.oliviadb_terminate(h)
        if rc == -5:
            raise LostError(str(self._system._lib._error("terminate")))
        if rc != 0:
            raise self._system._lib._error("terminate")

    def abort(self) -> None:
        """End the program abnormally: its uncommitted updates are discarded."""
        if self._h is not None:
            h, self._h = self._h, None
            self._dll.oliviadb_abort(h)

    def __del__(self) -> None:
        # A program that was not ended backs out, as an abnormal end does (at interpreter
        # shutdown the library may be gone already).
        with contextlib.suppress(Exception):
            self.abort()


class Ssa:
    """A segment search argument, by IMS 15.5 Application Programming, "SSA coding rules"
    (page 222): the segment name in 8 bytes; byte 9 a blank when nothing follows, ``*`` before
    command codes (the last followed by a blank or the qualification's left parenthesis); a
    qualification in parentheses of statements (field name in 8 bytes, a 2-byte relational
    operator of Table 38, the value as long as the field) joined by ``*`` (dependent AND),
    ``+`` (OR) or ``#`` (independent AND). Names are ASCII; values are the program's bytes."""

    _OPS: ClassVar[dict[str, bytes]] = {
        "=": b" =",
        ">": b" >",
        "<": b" <",
        "¬=": b"\xac=",
        "=¬": b"=\xac",
        **{o: o.encode() for o in (">=", "=>", "<=", "=<", "EQ", "GE", "LE", "GT", "LT", "NE")},
    }

    def __init__(self, segment: str) -> None:
        self._segment = segment
        self._codes = ""
        self._quals: list[tuple[bytes, str, str, bytes]] = []

    def command_codes(self, codes: str) -> Ssa:
        """Append SSA command codes (uppercase ASCII letters A-Z and ``-``, such as ``"D"`` or ``"L"``).
        Returns ``self`` for chaining."""
        self._codes += codes
        return self

    def qual(self, field: str, op: str, value: bytes) -> Ssa:
        """Add the first qualification statement ``(field op value)``. Returns ``self``."""
        return self._push(b"", field, op, value)

    def and_(self, field: str, op: str, value: bytes) -> Ssa:
        """Append a dependent-AND (``*``) qualification statement. Returns ``self``."""
        return self._push(b"*", field, op, value)

    def or_(self, field: str, op: str, value: bytes) -> Ssa:
        """Append an OR (``+``) qualification statement. Returns ``self``."""
        return self._push(b"+", field, op, value)

    def independent_and(self, field: str, op: str, value: bytes) -> Ssa:
        """Append an independent-AND (``#``) qualification statement. Returns ``self``."""
        return self._push(b"#", field, op, value)

    def _push(self, join: bytes, field: str, op: str, value: bytes) -> Ssa:
        self._quals.append((join, field, op, bytes(value)))
        return self

    @staticmethod
    def _name8(name: str, what: str) -> bytes:
        ok = 1 <= len(name) <= 8 and all(c.isascii() and (c.isalnum() or c in "@#$") for c in name)
        if not ok:
            raise ArgumentError(f"{what} {name!r}: 1 to 8 letters, digits, @, # or $")
        return name.ljust(8).encode()

    def build(self) -> bytes:
        """Encode the SSA to its wire byte string.

        Raises :class:`ArgumentError` if a segment or field name, command code, operator, or
        qualification order is invalid.

        >>> Ssa("CUST").qual("CUSTID", "=", b"C001").build()
        b'CUST    (CUSTID   =C001)'
        """
        out = bytearray(self._name8(self._segment, "segment name"))
        if self._codes:
            if not all(c.isascii() and (c.isupper() or c == "-") for c in self._codes):
                raise ArgumentError(f"command codes {self._codes!r}: letters A-Z and -")
            out += b"*" + self._codes.encode()
        if not self._quals:
            return bytes(out + b" ")
        out += b"("
        for i, (join, field, op, value) in enumerate(self._quals):
            if i == 0 and join:
                raise ArgumentError("the first qualification statement comes from qual")
            if i > 0 and not join:
                raise ArgumentError("a further qualification statement takes and_, or_ or independent_and")
            if op not in self._OPS:
                raise ArgumentError(f"relational operator {op!r} is not one of Table 38")
            out += join + self._name8(field, "field name") + self._OPS[op] + value
        return bytes(out + b")")
