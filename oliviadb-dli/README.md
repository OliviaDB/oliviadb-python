<!-- SPDX-License-Identifier: Apache-2.0 -->
# oliviadb-dli

DL/I calls from Python on OliviaDB: open a store, import DBDGEN and PSBGEN source, schedule a
program on a PSB and make its calls (GU, GN, GNP, the hold forms, ISRT, REPL, DLET and the system
service calls) with I/O areas and segment search arguments, as an IMS program does through its PCBs.

```python
from oliviadb_dli import Library, Runtime, Ssa

with Library.load().open("store") as system:
    system.load_library("dli")  # PARTDB.dbd, PARTPSB.psb
    prog = system.schedule("PARTPSB", Runtime.ASCII_BE)
    io = bytearray(prog.io_size(1))
    status = prog.call(1, "GU", io, [Ssa("PART").qual("PARTNO", "=", b"P00001").build()])
    print(status, bytes(io), prog.pcb(1).key_feedback)
    prog.terminate()  # commit; abort() backs out
```

## Through a server (client mode)

With OliviaDB 0.1.1 (C ABI 14) a program can run its calls in an `oliviadb-server` that holds the
store, beside other programs and network clients, isolated from them by the server's locks:

```python
system = Library.load().connect("dli.example.com:7655", key=api_key, ca_file="ca.pem")
system.load_library("dli")  # checked against the server's library
prog = system.schedule("PARTPSB", Runtime.ASCII_BE)
# calls as above; a lost connection raises LostError, then prog.outcome() for that program's
# last commit point (system.outcome() raises rather than choose between several programs)
```

`Library.open` binds to a server too when `OLIVIADB_DLI_SERVER` is set (`unix:/path` for a socket
on the server's host). See <https://docs.olivia-db.com/> ("DL/I programs").

## Errors

A refusal of the library is `LibraryError`; its `status` is the HTTP status a DL/I server refused
with, else `None`. Two have a class of their own: `StoreDamagedError` (the store's directory is
damaged or incomplete: restore it, do not try again; `path` is the directory or file the library names) and `ForbiddenError` (403), whose `scope` is the
missing one, `oliviadb.read` or `oliviadb.write`. A database mapped with `map_database` whose directory holds a store's files but no `CURRENT` is refused by the
mapping (a library of 0.7.1 or later; an earlier one refuses the first `schedule` that uses it). A
mapped directory that does not exist is a new, empty database: check the path before you map it.

## Who holds the lock

A call that needs a lock another program holds raises `LockWaitError`. A host with locks of its
own (rows, files, named resources) needs to know who holds it, to see a deadlock that goes
through both kinds of lock (C ABI 23):

```python
a = system.schedule("CUSTPSB", Runtime.ASCII_BE, owner="A")
b = system.schedule("CUSTPSB", Runtime.ASCII_BE, owner="B")
# ... a changes customer 0001 ...
try:
    b.call(1, "GHU", io, [b"CUSTOMER(CUSTNO   =0001)"])
except LockWaitError as e:
    e.holders  # ["A"]: the owners, or the Program objects when none was given
b.waiting_for()  # the same question at any later time: the holder can change
```

The answer is taken from the lock table at the moment of asking. It names the programs that hold
a lock the call needs and the programs queued before it (as PostgreSQL's `pg_blocking_pids`
does); both really keep the call waiting. An empty list: nothing blocks it any more, make the
call again. A program that makes another call instead of repeating the refused one gives up its
place in the queue; one that neither calls again nor ends keeps it and is named. Cycles among
DL/I programs alone need none of this: the call that would close one ends with `U0777`.

In client mode a call waits in the server and never raises `LockWaitError`, so the host cannot
see such a cycle there; the server's lock wait limit (`dli.programs.lock_timeout_s`) is the way
out, and `waiting_for()` raises `LibraryError`. With a library older than C ABI 23 it raises too,
and so does `holders`.

## HDAM databases

IMS places the roots of an HDAM or PHDAM database with the randomizing module its DBD names in
`RMNAME=`. The library includes no vendor module: a database whose module is not registered is
refused when first used, and the error names the module. `system.register_olvhash1("*")` (or the
module's name instead of `*`) chooses OliviaDB's own module, `OLVHASH1`: the data are the same,
an unqualified `GN` visits the roots in another order than IMS. Needs C ABI 15; in client mode
the server's `randomizers` setting decides.

## Call-site layouts

A host that compiled a program knows the record layout of the I/O area at each call (the
copybook of `CALL 'CBLTDLI' USING ... IO-AREA`). It gives that layout, with the copybook's text,
before the call:

```python
n = prog.call_layout(1, layout_json)  # PCB 1; JSON of spec schema.md 4.1 with "source": {"kind", "name", "text"}
prog.call(1, "ISRT", io, [b"CUST     "])  # the insert records layout n with the stored segment
```

The database's layout registry keeps the layout (the same layout keeps its number) and its text;
the next call's inserts and replacements record it. `variant=` names the REDEFINES variant
(1-based; -1, the default, for none). It works the same in client mode, where the server
registers it. Needs C ABI 16. Without it, a write records the program's layout binding or the
segment's default layout.

## Replace a whole database in one call

A host that sets a database to a given content before a program runs (a test harness seeding it
for each case, a reorganisation reloading it) gives the segments in hierarchic sequence, as
(segment name, segment image):

```python
records = [("CUST", b"C00001ALPHA     XXXX"), ("ACCT", b"A001\x00\x01\x23\x4c    ")]
system.check_records("BANKDB", records)  # validates, writes nothing; returns the segment count
system.replace_records("BANKDB", records)  # the same checks, then one atomic swap
rows = system.export_records("BANKDB")  # the committed segments, hierarchic sequence
```

The records are validated first (segment names, parent types, duplicate keys, secondary
index entries) with the database untouched. Then the old segments, with the index entries they
own, are removed and the new ones written in one commit: an error leaves the old content, and a
crash leaves the old or the new content, never a mixture. Programs scheduled on the store may go
on; their next call sees the new content. The keys are the sequence fields of the images, so no
key is given apart from them. The commit batch holds the old keys and the new segments in memory.
The three calls work on the library's own store, not in client mode. They need C ABI 20
(OliviaDB 0.5.5); an older library raises `LoadError` naming the version.

## Several calls in one request (through a server)

Through a DL/I server (`Library.connect`), a program can send calls that depend on each other,
or that do not, in one request:

```python
# An ordered group on one database PCB: ISRTs, or REPL/DLET then GHU/GHN/GHNP. It stops at the
# first nonblank status and commits nothing; one status for each call that ran.
statuses = prog.call_group(1, [("ISRT", [bytearray(row1), ssa]), ("ISRT", [bytearray(row2), ssa])])
# The same, closed by a commit point when every call was blank (ISRTs, or one REPL, or one DLET).
statuses, committed = prog.call_group_sync(1, members)
# Independent GU/GN/GNP through distinct database PCBs (2 to 64): one member's GE or GB
# stops no other. (PCB number, function, [I/O area, SSAs...]); the areas and masks are written.
statuses = prog.call_reads([(1, "GU", [io_a, ssa_a]), (2, "GU", [io_b, ssa_b])])
```

A group that was lost (`LostError`) is never repeated: ask `System.outcome()`. In process they
raise `LibraryError` ("requires a DL/I server"). They need C ABI 17, 18 and 19.

## Release notes

The package's Python code changes rarely; what DL/I does is the native library's, so the notes
of the OliviaDB core releases (<https://github.com/OliviaDB/oliviadb/releases>) apply to the
wheel's library. The binding's own changes are in
[CHANGELOG.md](https://github.com/OliviaDB/oliviadb-python/blob/main/CHANGELOG.md). Both are
linked from the package's project URLs (`Changelog`, `Binding changes`).

## Licence

The package is Apache-2.0 (`LICENSE`). The wheels for Linux (x86_64, aarch64) and macOS (arm64,
x86_64) also contain OliviaDB's DL/I library `liboliviadb_dli`, built from the OliviaDB core,
which is Apache-2.0 too (`NOTICE-native.md`). The source distribution contains no library.

## The library

The wheels carry the library for Linux x86_64 and aarch64 (glibc 2.28 or later) and macOS arm64 and
x86_64. Elsewhere `pip install` stops and says so: build the library (`cargo build --release -p
oliviadb-dli-lib` in the server repository), install with `OLIVIADB_DLI_WITHOUT_LIBRARY=1` set and point
`OLIVIADB_DLI_LIB` at the file.

Loaded from the file `OLIVIADB_DLI_LIB` names, else the wheel's copy, else the system's library
search path. It needs C ABI version 13 or later (OliviaDB 0.1.0); client mode needs 14 (OliviaDB 0.1.1); `replace_records`, `check_records` and `export_records` need 20; `call_group`, `call_group_sync` and `call_reads` need 17, 18 and 19.

## Character sets

`Program.call` and `Ssa` write names, function codes and operators in ASCII, for programs
scheduled with `Runtime.ASCII_BE` or `Runtime.ASCII_LE`. A program scheduled with
`Runtime.EBCDIC` makes its calls with `Program.call_bytes` and SSAs in EBCDIC bytes of its own.
