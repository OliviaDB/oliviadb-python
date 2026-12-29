# Changelog

Notable changes of the distributions of this repository (`oliviadb` and the
`oliviadb-*` framework adapters), in the format of
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/); versions follow
[Semantic Versioning](https://semver.org/) (`oliviadb-spec` `COMPATIBILITY.md` maps them to
server releases).

## [Unreleased]

## [0.7.1] - 2026-12-29

`oliviadb-embedded` and `oliviadb-dli` of this release carry the 0.7.1 core: see the
[release notes](https://docs.olivia-db.com/latest/release-notes/)
and [upgrading to 0.7.1](https://docs.olivia-db.com/latest/upgrade-0.7.1/).

### Fixed

- A write answered 2xx with a body that cannot be read is an `OutcomeUnknownError`, not a
  `ValueError`.
- A write the server committed is no longer reported as failed when a value it returned cannot be
  read (an enum value this build does not know): `run_txn`, `save`, `update`, `insert` and `delete`
  return normally, every receipt is filled, `receipt.value` raises the decode error and says that the
  change is committed and must not be repeated, and the object is stale. A repeat under your own
  `key` answers `AlreadyCommitted` as usual. Before, a caller who tried again made the change twice.
- Every read of a reference to a node whose key holds `:` (`urn:isbn:1`, a time) failed with
  "key text has the raw character ':'", and so did the replay of a keyed `run_txn` that wrote such
  a key. Key text now keeps `:` as the server writes it; `%3A`, which earlier clients wrote, is
  still read, and text you stored compares unequal to the new form. Refs OliviaDB/oliviadb#344
- A 504 the server marks retryable (`remember` with `step_id`) is now `OutcomeUnknownError` with
  `retryable` true; it was `UnavailableError`. Code that catches `UnavailableError` around such a
  call catches `OutcomeUnknownError` too. Refs OliviaDB/oliviadb#1230.
- Once a copy of a write was answered 504 `outcome-unknown` or got no answer, retries that
  subsequently give up on 503/429/401 or transport failures now end as `OutcomeUnknownError` with
  the last refusal in its text (including `remember` with `step_id`, transactions with an
  `idempotency_key`, and asynchronous clients). Refs OliviaDB/oliviadb#1230.
- An operation added after the transaction was sent is refused with `TxnClosedError`, as in API 1
  (`oliviadb.v2` and `EntityDb`). Refs OliviaDB/oliviadb#107
- `state_put` of the client and of `oliviadb-langgraph` and `langchain-oliviadb` sends the revision
  guard as `expected_version`, the name every server release reads; the argument stays
  `expected_revision`.

### Deprecated

- `oliviadb.dsl.Db` and `oliviadb.aio.AsyncDb` (API 1 entry points) emit a `DeprecationWarning`
  at the caller's line (kept working through 0.7): use your classes as the model (`EntityDb` /
  `AsyncEntityDb` in `oliviadb.model`) or `oliviadb codegen --api 2` (`oliviadb.v2.Db` /
  `oliviadb.v2.AsyncDb`). Refs OliviaDB/oliviadb#975
- `OliviaDbContainer.add_key(profiles=...)` and `OliviaDbServer(profiles=...)` emit a
  `DeprecationWarning` at the caller's line naming `scopes=`. Refs OliviaDB/oliviadb#975

### Refused in words: a broken page cursor, an empty key

- `oliviadb.dsl.Db.__init__` and `oliviadb.aio.AsyncDb.__init__` now annotate `client` / `db` with
  the supported OliviaDB client types (`OliviaDbClient`, `NativeClient`, `ReconnectingNativeClient`,
  `SyncBridge`, and on `AsyncDb` also `Db`, `AsyncNativeClient`, `ReconnectingAsyncNativeClient`)
  instead of `Any`, so `mypy --strict` catches passing a URL string or other wrong object.
  `Db(...)` with a test double now needs a `cast` for type checkers; nothing changes at run time. Refs OliviaDB/oliviadb#362

- A profile's `settings` are checked when the schema is written: a statement the schema language
  does not have (`txn scope cross max 100` without `records`) is refused by the program that declares
  it, not by the server at its start.
- A grant whose path ends wrong for its verb (`update Customer/{id}/Order`, `list Customer/{id}`) is
  refused when the schema is written, in the words the server uses at its start.
- A page cursor belongs to its listing. Its text carries a mark (`ol1.`) and a checksum of the listing
  (parent, node, index and its values, `from` and `to`, order, condition) and of itself. A cursor of
  another listing, and a text that was cut, changed or made up, is refused before anything is sent:
  `InvalidCursorError` (also a `V2Error` and a `ValueError`). A web service answers 400. API 2 listings still take the cursors 0.7.0
  gave out. A 0.7.0 client does not read a new cursor: during a rolling upgrade, send the pages of one
  walk to one version. The checksum is no signature.
- A key part that is empty is refused before anything is sent. A read with an empty key was answered
  as a listing (403 about listing).

### Fixed: the embedded engine ignored the idempotency key of a one-node write

`Db.insert`, `put`, `update` and `delete` with `idempotency_key=` on an embedded database did not send
the key, so a repeat of the call wrote again (0.7.0 too; a write inside `db.txn` was not affected).
The key now reaches the engine and a repeat answers the stored result, as over HTTP. A request header
the engine cannot take is now refused by name instead of being left out.

### Deprecated: a keyed child that says neither unique nor duplicate

0.7 declares such a child `duplicate` and now says so when the schema is emitted; 0.8 will declare it
`unique`. Write the one you mean (`unique=True` or `duplicate=True`).

A child below a node that is not unique can no longer be sent with an unclear path: inside one
transaction, inserting it below a node inserted in that transaction is refused with a message that
says what to do.

### Fixed: a case class declared as a dataclass twice

A `@olv.case` class that also had `@dataclass` was declared with no fields, and its values were not
stored. It is now refused with a message that says to leave `@dataclass` out.

### Fixed: children that share a key

A node of a child that is not `unique` (the default), or has no key, has an address of its own: it is read, listed,
looked up, changed and deleted at that address. Before, a hit of an index failed to parse, and reading,
saving or deleting such a node was refused (422), and so was inserting a child without a key.
### API 2 `Find.answer` and code-first schema validation

- `oliviadb.v2.Find.answer` reads both the canonical `shape=v2` answer (`items`/`node`) and the
  deprecated v1 shape (`results`/`root`). Refs OliviaDB/oliviadb#565
- `oliviadb.schema.Schema.olv()` raises `SchemaError` naming the missing parent when a `@child`
  class is listed without its parent class, instead of emitting an empty schema. Refs
  OliviaDB/oliviadb#627

### Fixed: a test server whose port was taken

- `OliviaDbServer` starts again on other ports, up to three times, when a port it chose was taken before the
  server bound it; with a range of just two ports it fails at once and says so.

### `state_delete` of one visibility

- Deleting a state document takes an optional `visibility` (`private` or `tenant`), for a key that has
  a document of each. A server before 0.7.1 refuses it with a 422 and deletes nothing. Refs
  OliviaDB/oliviadb#1195

- `Embedded.client(...)` no longer warns of an unencrypted connection: it sends nothing over a
  network. Refs OliviaDB/oliviadb#980.

### Adapter README examples run as written

- The install line of each adapter README now brings what its first example needs (the model
  client of agno, memori, pydantic-ai, strands, ag2 and agent-framework), and the examples of
  agent-framework, claude-agent-sdk, google-adk and langchain are complete programs. CI installs
  each adapter into a clean environment and runs the example against a stand-in model.
  Refs OliviaDB/oliviadb#1187

### A refused resend keeps the outcome unknown

- A transaction under an idempotency key whose first copy got no answer, and whose second copy a
  reconnecting native client is refused (a 503 that is not retryable, say), raises
  `OutcomeUnknownError`, not the refusal: the first copy may have been applied.
  Refs OliviaDB/oliviadb#659

### Typed key bounds

- `after`, `to` and `prefix` of listings, counts and aggregates of `Db` and `AsyncDb` are
  `KeyBound` (a key part, or a list or tuple of them; `oliviadb.dsl.KeyPart`), so
  `db.list(c, prefix=3.14)` is a `mypy` error instead of a late failure.
  Refs OliviaDB/oliviadb#362

### A lost change stream

- A change stream whose connection is lost raises a retryable `UnavailableError` over HTTP
  (`OliviaDbClient.change_stream`); it ended like a finished loop. Watch events
  (`OliviaDbClient.events`) raise the same when the connection is cut. Refs OliviaDB/oliviadb#1167

### `txn_result` against an older server

- A server before 0.7 is `NotSupportedError` whatever its refusal says: the client reads the
  capability `txn.idempotency-lookup` instead of the answer's text. A 0.6.13 server answered a
  plain 422. `NativeClient.features()` gives the handshake's capabilities. Refs OliviaDB/oliviadb#1193

### Variants in the class model

- The cases of a `variant on` as subclasses: `olv.aggregate(discriminator=)`, `olv.case`,
  `olv.unknown_case`, `olv.discriminator`, repositories of a case, `change_case`, `OtherCase`.
  Refs OliviaDB/oliviadb#634

### The release's SBOM

- The SPDX document of a release describes the packages of the release: each with its checksums,
  the runtime dependencies it declares, and the native libraries it holds with the crates linked
  into them. It no longer lists what is in the repository checkout (test pins, workflows). Refs
  OliviaDB/oliviadb#1123

### Generated code newer than the library

- A name of `oliviadb.v2` that the installed library does not have is an `AttributeError` that names
  the library's version and says what to update. Refs OliviaDB/oliviadb#1140

### Results and change records

- `Twin(at=n)` is deprecated (`DeprecationWarning`): a position names another node after a concurrent insert or delete.
  Name the child by its ordinal. Refs OliviaDB/oliviadb#352
- Typed node keys: `result.node_key(Note.Key)` and `change.node_key(Note.Key)`, and `last_step()`
  of a version 2 transaction for the place of a step's result. Refs OliviaDB/oliviadb#356
- `outcome` on a result of a version 2 write and on a change record: `inserted`, `updated`,
  `deleted`, `checked`, `read`, `moved`, `copied`, or the word of a newer server. A change's
  `replace` is `updated`. `op` is unchanged. Refs OliviaDB/oliviadb#356

### The typed layer of API 2 in async code

- `oliviadb.v2.AsyncDb`: the methods of `v2.Db` under the same names, awaited, `all` as an
  `async for`, `changes` as the asynchronous stream, and `Txn.read_async`, `peek_async`,
  `update_checked_async`. A cancelled call sends no further request; a write in flight has an
  unknown outcome. Refs OliviaDB/oliviadb#354
- `v2.Db.transaction` and `run_txn` given an `async def` raise `TypeError` instead of dropping it.
  Refs OliviaDB/oliviadb#354

### Many inserts with the typed layer

- `oliviadb.v2.Db.insert_many` and `insert_many_auto`: rows cut into transactions, an outcome for
  each row and each transaction, and with `idempotency_key` a repeat that stores every row once.
  Refs OliviaDB/oliviadb#354

### The model and the key's profile

- `EntityDb.open` refuses a class with a field that the key's profile neither reads nor writes, or
  cannot hold the mask it shows, naming the fields; a field the answer does not have raises
  `NotLoaded` and is no longer read as `None` when it is optional. A `NotFoundError` under row
  rules says so. Refs OliviaDB/oliviadb#626
- Native clients: `catalog()`, the data catalog over the native protocol (`catalog.native`).

### The commit point of one program

- `oliviadb-dli`: `Program.outcome()` says whether that program's last commit point committed, for
  a host with several programs on one system bound to a DL/I server (C ABI 24). With such a
  library `System.outcome()` raises rather than choose between two programs' commit points.

### Added (- `save`, `update` and `delete` of the typed model take `if_version`: the write happens only if the node was not
  written since a version the caller read earlier, such as the `ETag` of a former request. A node
  written since it, deleted and made again, or a version older than the server keeps is a
  concurrent update; a transaction run again keeps the caller's version. The version is that of
  the read, not a counter of the node: hand it back as it came. Refs OliviaDB/oliviadb#332.
embedded database on disk)

- `oliviadb.embedded.Embedded.open_at(path, schema, mode=..., durability=...)` opens a database that stays
  on disk; `db.admin()` erases data subjects, backs up and releases history; `Embedded.restore_backup`.
  A forked child is refused. `GET /v1/changes` answers a batch in process, and agent memory and state
  routes answer as on a server. Refs OliviaDB/oliviadb#980

### Documentation (classes as the model)

- The READMEs link the guides for the model. Refs OliviaDB/oliviadb#975.

### Fixed (keywords of `AsyncDb`, `UNSET`)

- `AsyncDb.insert`, `put`, `update`, `delete`, `list_all`, `get_untyped` and `list_untyped` name their
  keywords: a misspelled one is a type error, not an accepted `**kw: Any`. `from oliviadb import UNSET`
  works. Refs OliviaDB/oliviadb#362, OliviaDB/oliviadb#329

### Added (typed DL/I errors)

- `oliviadb_dli.StoreDamagedError` and `ForbiddenError` (with `scope`), subclasses of `LibraryError`,
  which now has `status`; `StoreDamagedError.path` is the directory or file the library names.
  Refs OliviaDB/oliviadb#1053.

### Added (a token function)

- `token=` of `OliviaDbClient`, and the credential of the native clients, may be a function that gives
  the token (also an `async def` for the asyncio native clients). It is asked again shortly before
  the JWT's `exp` and after a 401, once for all threads or tasks; a refused request is sent once more
  with the new token (a 401 is before any work). `ReconnectingNativeClient.tcp()`/`tls()` and their
  asyncio forms connect again before `exp`, and `watch_started` streams go on across tokens.
  Refs OliviaDB/oliviadb#1153.

### Added (the application's classes as the model, preview)

- `oliviadb.model`: `EntityDb` reads and writes the classes marked with `oliviadb.schema` (now also
  `children`, `version`, `value`, `condition`, and `not_found=`, `already_exists=`, `Index(raises=)`):
  repositories, tracked objects, `save`/`update`/`delete` guarded by the version read, transactions
  (`run_txn`), declared refusals as the application's exceptions. Refs OliviaDB/oliviadb#626,
  OliviaDB/oliviadb#629, OliviaDB/oliviadb#630, OliviaDB/oliviadb#631

## [0.7.0] - 2026-12-25
`oliviadb-embedded` and `oliviadb-dli` of this release carry the 0.7.0 core: see the
[release notes](https://docs.olivia-db.com/latest/release-notes/).

### A refused event stream is reported on Python 3.10 and 3.11

- On Python 3.10 and 3.11 an error answer to `events` (since 0.5.0) or `change_stream` (since 0.6.0) on a
  connection the server keeps open was not reported: the call waited for the server to close the
  connection.

### No library for musl is said so

The messages of `oliviadb-dli` and `oliviadb-embedded` for a platform without the library (their sdists,
the load errors) name musl (Alpine) and where to go: a glibc-based image, or the server
(OliviaDB/oliviadb#943).

- A release is published only from a tag of a commit on main, also when it is run by hand;
  the core's libraries are used only with the core release's build attestation.
### Fixed (the type of `Db.sum`)

- `Db.sum` and `AsyncDb.sum` have the field's type (`int | None` or `Decimal | None`), as `min` and
  `max` do; they were typed `Any`. Refs OliviaDB/oliviadb#262
### Transactions: what `read` guards

- `read` in a transaction guards the node it returns, not what is under it. The documentation said
  "or anything under it", which was not so. New: `unchanged_since_aggregate` (the node and everything under it; refused
  under `rows` rules and above 100,000 nodes).
- API 2, inside a transaction: the read the commit does not check is `peek` (it was `get` before the
  release). `read` is checked. The same word no longer means opposite things in two APIs; API 1 keeps
  `get`, unchecked, as released.

### Added (locks of in-process DL/I)

- `oliviadb-dli`: `LockWaitError.holders` and `Program.waiting_for()` say which programs keep a call
  waiting; `System.schedule` takes an `owner` to know them by (C ABI 23). Refs OliviaDB/oliviadb#1078
### A batch above the request size limit is halved

- `insert_many` sends a batch the server refuses with 413 `body-too-large` again in halves, as it
  does for `txn-too-large`; only a node that is too large alone gets the error.
  Refs OliviaDB/oliviadb#1122

### A path a URL would rewrite is refused

- A raw path with `#`, a tab, a line break or a space at the end raises `ValueError` and is not sent: the request could reach another node. Percent-encode such a key, as the typed calls do.

### Less in logs, and a warning for clear text

- The warning logged for a failed request, and the client's own error texts, name the route without
  record keys and looked up values.
- A connection without TLS to a host other than this machine logs one warning: the key and the data
  go unencrypted.

### Breaking: memory recall keeps to the thread

- The LlamaIndex memory block (when `thread` is given) and the Microsoft Agent Framework memory provider recall only the episodes of their thread by default (`thread_only=True`); facts, which carry no thread, are then not recalled. Pass `thread_only=False` to recall as before.

### Code-first schemas

- A line break or a tab in a `label` or `description` is written as `\n` or `\t`; before, `oliviadb schema check` refused the emitted file. Refs OliviaDB/oliviadb#1096

### Redirects are errors

- An answer of 300 to 399 was returned as a success with an empty body, so a write that never reached the server looked done; through a proxy of the environment `urllib` followed it instead. It is now an error that names the status and the `Location`, and nothing is followed. The same in the async stores of the LangChain and LangGraph adapters. Refs OliviaDB/oliviadb#1096

### Changed (checks)

- `check.sh` builds, installs and tests a copy of the tree and leaves the checkout as it found it: the `egg-info` it used to leave made two pytest plugin tests fail where pytest was installed. Refs OliviaDB/oliviadb#1082
- `OLIVIADB_REQUIRE_LIVE=1 ./check.sh`: a test skipped for want of a server, an image or a library makes the run red; `tools/allowed-skips.txt` names the skips that stay, each with its reason.
### Changed (memory and namespaces in adapters)

- `oliviadb-crewai`: a scope with an empty level (`users/`, `users//x`) raises `ValueError`; the level was
  dropped, so the call covered more than the scope named.
- `oliviadb-strands`: the metadata of a recalled `MemoryEntry` has a `notice` that the text is data.
- `oliviadb-llamaindex`: `OliviaDBMemoryBlock` returns recalled text marked as data; the example passes
  `insert_method="user"`, without which LlamaIndex puts memory blocks into the system message.
- `oliviadb-pydantic-ai`: what `OliviaDBMemory` recalls goes to the model in a user message marked as data, not
  into the instructions; it is not kept in the conversation history.
- `oliviadb-agent-framework`: what is recalled goes to the model in a user message between `<memory-data>`
  markers, not into the instructions.

### Licences

- The wheels with a native library carry the licence texts and copyright notices of what is
  linked into that library, and Rust's standard library notices, in place of the list of every
  component of the release. Refs OliviaDB/oliviadb#1010

### Fixed

- A plain string where a namespace (a list of strings) is meant raises `TypeError`; it was split into
  one level per character and stored there. A lost answer to a Mem0-compatible search or listing
  (`POST /v3/memories/search/` and the like) is sent again like other reads, not reported as an
  unknown outcome. `EmbeddedError` no longer starts with `0 about:blank:`. Refs OliviaDB/oliviadb#1011
- `oliviadb-dli` where no wheel fits (an older glibc, another platform): the install fails and says which
  platforms have wheels, as `oliviadb-embedded` does; it installed a package without its library, and
  `LoadError` now names the platforms. With a library of your own, install with
  `OLIVIADB_DLI_WITHOUT_LIBRARY=1`. Refs OliviaDB/oliviadb#943
- `Rows.to_json(False)` of a listing's answer is a `ValueError` that says to pass `True`: it gave the last node and dropped the others, and an empty listing was reported as a protocol error. Refs OliviaDB/oliviadb#952
- The native clients refuse a malformed descriptor or key as `NativeProtocolError`: a presence bit outside a byte, an offset or length above 2^31 - 1, a decimal scale outside 0..255, a `bytes(n)` or number key part that does not fit, no other error and no allocation from such a number. Refs OliviaDB/oliviadb#967
- The native clients refuse a frame longer than `max_frame` (at least 1 MiB; four times that for a CHANGE and a result's last ROWS frame) at its header and close the connection. Refs OliviaDB/oliviadb#968
- `Node.decimal` keeps every digit of a decimal of more than 28 digits (it rounded to the context's precision).
- One table for a request that fails on the way (spec `transport-errors.md`), for HTTP, the native clients and change streams:
  - a client with one address retries for `retry_for` what was not sent, and reads (OliviaDB/oliviadb#1009); `ReconnectingNativeClient` and `ReconnectingAsyncNativeClient` take `retry_for` and `retries` and do the same;
  - a certificate, or a port that does not speak TLS (or does, for a plain connection), is final: not retried, not `retryable`;
  - a CA file that cannot be read is an `OSError` that names it, not an unavailable server (OliviaDB/oliviadb#944);
  - the error of a connection names `host:port` once and says what happened (OliviaDB/oliviadb#1015);
  - `ReconnectingNativeClient.timeout()`; opening a change stream over HTTP has the request timeout.
- The native client's pauses after a 503 `busy` are drawn from their upper half, so that callers refused together do not come back together. Refs OliviaDB/oliviadb#262
- `where={"currency": fld("currency", of=path)}` (an operand with no `Cmp`) is sent as `eq`; before, the server refused it with 422. Refs OliviaDB/oliviadb#321
- `oliviadb-langgraph`: `OliviaDBSaver.list(config, filter=...)` reads pending writes per matched checkpoint (instead of scanning every write of the thread via `state_search`) when a filter matches only a small fraction of a thread, uses full checkpoint pages when `filter` is combined with `limit`, and reads a named `checkpoint_id` directly via `state_get`. On a 1,000-step thread `list(cfg, filter={"step": 500})` drops from 8 requests back to 5 (4 with `checkpoint_ns`), and `list(cfg, filter={"step": 500}, limit=1)` drops from 504 to 3; results match `MemorySaver`. Test: `adapters/langgraph/tests/test_history_requests.py` (failed before). Refs OliviaDB/oliviadb#883
- `oliviadb-claude-agent-sdk`: `OliviaDBSessionStore.append` backs off with jitter on 409/412 compare-and-swap conflicts while updating the summary sidecar instead of spinning through every retry inside a single server flush window. Test: `adapters/claude-agent-sdk/tests/test_session_store.py` (`SummaryCasBackoff`, failed before).
- Docs: `oliviadb.embedded` module docstring notes that `watch` raises `NotImplementedError` and that the agent memory and state routes answer 404 `not-found` (`NotFoundError`) in process. Refs OliviaDB/oliviadb#543
- `string(n chars)` fields (`spec/schema.md` 4.17): the check before a write counts code points, not bytes, and a node written as `string(n)` is read by code whose type is `string(m chars)` (and the other way round) instead of `SchemaMismatchError`. A `string(n,ebcdic(37))` limit, which was not checked, is. Test: `tests/test_v2_db.py`, `tests/test_v2_live.py`. Refs OliviaDB/oliviadb#647
- v2 `TIMESTAMP` refuses `24:00:00` (it was rolled over to the next day), a time without seconds, a space in place of `T` and the basic format; it reads what RFC 3339 5.6 allows, like `oliviadb.dsl`. Test: `tests/test_v2_db.py`. Refs OliviaDB/oliviadb#341
- `AsyncDb.watch_started` is typed like `Db.watch_started` (paths `Watchable[C]`, a stream of `Change[C]`, not `Any`) and its stream is an async context manager: leaving `async with` ends the stream. Test: `tests/test_watch_started.py`. Refs OliviaDB/oliviadb#354
- `oliviadb.dsl` timestamps: RFC 3339 offsets (`+02:00`, normalised to UTC), lower-case `t`/`z` and more than six fraction digits (truncated) are read; they were refused. Test: `tests/test_timestamp_parse.py`. Refs OliviaDB/oliviadb#341

### Changed

- Docs, tools, and testing polish: fixed `README.md` Quick start container/volume names, native TLS/pattern examples, LangChain listing, and embedded-mode note; fixed `/latest/` documentation links across READMEs and `pyproject.toml` files; aligned `OliviaDbContainer(port_range=(low, high))` to include both bounds like `OliviaDbServer`; documented `examples/backfill.py` and updated `RELEASING.md`; `tools/test-server.sh` fails promptly when `oliviadb-server` exits; `tools/check_install_docs.py` checks all `*.md` files and all repo packages (including quoted extras); `tools/check_publish_list.py` checks `publish: true` and `embedded_wheels.py`; `check.sh` runs `test_connect_options` and `test_ops_scenarios`; `tools/dli-lib.sh` and `tools/embedded-lib.sh` remove downloaded temp directories on exit; CLI tools print usage (exit 2) instead of tracebacks and wheel builders check version against `pyproject.toml`; `oliviadb-schema --plan` names the output/module instead of the temp `new.olv` path. Refs OliviaDB/oliviadb#947
- A request on a connection or client that is closed for good raises the new `ConnectionClosedError` (an `UnavailableError`) with `retryable` false, so a retry loop stops, and the native clients' message names `ReconnectingNativeClient` / `ReconnectingAsyncNativeClient`. The reconnecting clients and the typed change streams go on over a new connection as before. Refs OliviaDB/oliviadb#957
- The parsers of dates, timestamps, decimals and integers take ASCII digits only (a timestamp whose hour was written
  in another script's digits was read), and a timestamp that an offset carries outside what `datetime` holds is not a
  value instead of an `OverflowError`. The cases are the specification's `conformance/value-parse.json`. Refs
  OliviaDB/oliviadb#341
- API 2: `txn_result(key)` of `v2.Db`, the stored result of the transaction sent under an idempotency key, or nothing when none has committed, without writing (needs a server of 0.7). Refs OliviaDB/oliviadb#351
- API 2: transactions that read: `t.peek`, `t.read`, `t.unchanged_since`, `t.update_checked`, `t.check`, `t.update_as` with `t.insert_bound`, and `db.run_txn`, which runs the function again after a 412 for a version the run read itself. Refs OliviaDB/oliviadb#351
- API 2: a write type-checks only for what the profile grants (`spec/sdk-dsl.md` 3). `Txn` and `Db` `insert`,
  `insert_auto`, `put`, `update` and `delete` ask for the `CanInsert`, `CanUpdate`, `CanDelete` or `CanPut` base of
  the last key, which the generated key classes carry; code generated earlier is generated again. Refs
  OliviaDB/oliviadb#355
- API 2: watching without API 1 code: the generated `watch_...` functions give what `v2.Db.changes` takes, with typed changes (needs `oliviadb` 0.7 codegen). Refs OliviaDB/oliviadb#335
- API 2: `include` reads the records a page's reference field names (generated `...Include` values; needs `oliviadb` 0.7 codegen). Refs OliviaDB/oliviadb#335
- Code-first schema emitter (`oliviadb.schema` / `oliviadb-schema`): quote non-ASCII identifiers in backquotes, refuse duplicate or non-positive field numbers before invoking `oliviadb`, align emitted layout with `oliviadb schema fmt` (`history` before `subject`, no blank line between indexes, profile defaults), catch missing `OLIVIADB_CLI` and module/model errors cleanly without tracebacks (`0` ok, `1` failure, `2` usage, `3` schema/plan refused), and pass the shared `conformance.olv` fixture. Refs OliviaDB/oliviadb#923
- `check.sh`: fail on git-tracked files above 2 MiB (`tools/check_large_files.py`, with a short `ALLOW` list and unit test `tools/test_check_large_files.py`).
- The adapters `oliviadb-pydantic-ai`, `-haystack`, `-strands`, `-claude-agent-sdk`, `-agno`, `-ag2`, `-mem0` and `-memori` are published on PyPI from 0.7.0. The release asks PyPI for every project's trusted publisher before anything is built, so a missing one stops it at the start. Refs OliviaDB/oliviadb#735
- `TooLargeError` (413) and `RateLimitedError` (429, a subclass of `UnavailableError`), as in the other SDKs. Refs OliviaDB/oliviadb#326
- `run_txn` waits 1 ms to min(20 * 2^(k-1), 200) ms, drawn at random, before the k-th further run after a 412, so writers of one record no longer use up their runs against each other. Refs OliviaDB/oliviadb#351
- `json.dumps(model, default=json_default)` keeps the case of a variant: `"kind": {"kind": "corporate", "reg_no": ...}` (the discriminator's member was left out). Refs OliviaDB/oliviadb#262
- A 401 is an error of its own, `AuthenticationError`, apart from the 403 of a grant. Refs OliviaDB/oliviadb#262
- **API 2 `Masked`** prints and serialises to JSON as the text the server sent (`str`, `to_json`) (OliviaDB/oliviadb#357).
- `dsl.c_date` now requires `YYYY-MM-DD` (refusing 10-character ISO week dates like `2026-W01-1` that Python 3.11+ `date.fromisoformat` accepts) and `v2.dec_rescale` refuses `bool`, non-integer, negative or `> 63` scales and unknown rounding modes. Test: `tests/test_timestamp_parse.py`. Refs OliviaDB/oliviadb#341
- Documentation of listings with `where`: from the next server release `limit` is the most matches a page holds (before, the nodes examined). Paging is unchanged: follow `next` until there is none. Refs OliviaDB/oliviadb#340
- Idempotency keys on one-node writes: `idempotency_key=` on `insert`, `put`, `update` and `delete` (`Db` and `AsyncDb`) and on the native clients' `write`; a write without an answer is sent again under it, as a keyed transaction is. Over HTTP the key is a header (printable ASCII). Test: `tests/test_keyed_writes.py`. Refs OliviaDB/oliviadb#322 <!-- gitleaks:allow -->
- **Behaviour change**, code generated by `oliviadb codegen` 0.7.0: `X.node()` refuses a model whose `path` is the path of another node that was read (`dataclasses.replace(mine, path=theirs.path)`, or a model built by the program with such a path); 0.6.5 wrote to the other record. `dataclasses.replace` of other fields keeps working: the model carries the path it was read with in a hidden `_origin` (not in `repr`, `==` or `asdict`). A model rebuilt from `dataclasses.asdict(model)` is refused; name the node by its typed key or the parent's handle. Regenerate the code and update the client together. `require_server_path` takes `origin` and `handle`. Refs OliviaDB/oliviadb#557
- **A stale version the caller gave no longer runs the transaction function again**: `run_txn` (sync and async) runs it again after a 412 only when the run read the refused version itself (`t.read`, `t.update_checked`, or `t.get` with the version given to `unchanged_since`); a version from outside the run is refused at once, so the function's side effects do not happen twice. Tests changed because they expected the second run: `tests/test_typed_grants.py`, `tests/test_aio.py`, `tests/test_write_conditions.py`. `txn_result` on a server before 0.7 is `NotSupportedError`. Refs OliviaDB/oliviadb#351
- `t.read(..)` (`read_async`) in a typed transaction: a `get` that the commit checks (`unchanged_since`);
  `Db.txn_result(key)` (also `AsyncDb`), the stored result of an idempotency key without writing (spec
  `sdk-dsl.md` 3). Test: `tests/test_txn_reads.py`. Refs OliviaDB/oliviadb#351, OliviaDB/oliviadb#322.
- Code-first schemas need no field numbers: `olv.field()`, with `renamed_from=` and `removed=` for renames and removals; `oliviadb` keeps the numbers in the schema's `.lock` file. Refs OliviaDB/oliviadb#877, OliviaDB/oliviadb#627.
- Typed reads: a field name that the server numbers differently from the generated code, under a layout the server never had, is a `SchemaMismatchError` instead of being read by number. Refs OliviaDB/oliviadb#877.
- One change stream on both transports (spec `sdk-dsl.md` 8): `Db.watch_stream` and `watch_started` (also `AsyncDb`, and the new `v2.Db.changes`) give a `WatchStream` that is credit-controlled (the loop's pace is the flow control, `buffer=`), has `position`, resumes by itself after `stream-paused`, a lost connection or a busy server, and ends with `PositionExpired` (a `GoneError`) when the history is gone. Over HTTP it is a paged pull (`GET /v1/changes`) instead of server-sent events; `watch_started(wait=)` is not used any more. `NativeClient.changes(paths, start, buffer)` grants credit to a server that does it, and bounds its queue against an older one. Tests: `tests/test_v2_live.py`, `tests/test_change_stream.py`. Refs OliviaDB/oliviadb#333, OliviaDB/oliviadb#354

### Added

- `ConflictError.expected_revision` and `actual_revision`: the two revisions of a state write's version conflict as `int` (the problem document has them as decimal strings). Refs OliviaDB/oliviadb#984
- **A node with what is under it, API 2** (`sdk-dsl.md` 3.6): `Db.get_tree` reads the generated subtree type from one state as a `Tree` (`value`, `version`, `cuts`, `complete`); `rest` goes on with a cut listing. Refs OliviaDB/oliviadb#353
- **API 2 totals** (`sdk-dsl.md` 3.5): `count`, `sum`, `min`, `max`, `avg` and `group_by` of a listing of the version 2 handle, with the generated field handles (`...Fields`); exact, folded page by page in one state unless the listing says `snapshot("any")`. Refs OliviaDB/oliviadb#335
- **API 2 reads give the version** (`sdk-dsl.md` 3.4): `get_versioned` of the version 2 handle returns the node and its version (`Versioned`), which `if_version` of a later write takes. Refs OliviaDB/oliviadb#335
- **API 2 listings** (`sdk-dsl.md` 3.2): `Db.list`, `Db.next` and `Db.all` of the listing a generated `list_...` function returns, with `from_`/`to` bounds of the key, a cursor bound to its listing and pinned to one state where the profile has `as_of`, `snapshot("required")`. Test: `tests/test_v2_db.py`. Refs OliviaDB/oliviadb#353
- **One state or a sign** (both APIs): `snapshot="required"` on `list`, `list_pages`, `list_all`, `count`, `sum`, `min`, `max` and `group_by` keeps the server's `ForbiddenError` of a profile without `as_of allowed`; `Page.one_state` and `one_state` of the iteration say whether everything read came from one state. Without the option the behaviour is as before. Refs OliviaDB/oliviadb#324
- Declared conditions of code generated by `oliviadb codegen` 0.7.0: `require=` on writes (both APIs), `Account.Condition.of(e)`; `fld(field, of=path)` compares with a field of another node; `ConflictError.conflicts`. Refs OliviaDB/oliviadb#321, OliviaDB/oliviadb#326
- `Written.twin_id()`, and a `Twin` in `position=("before", id)`. Refs OliviaDB/oliviadb#352.
- `XPath.from_text(text)` of code generated by `oliviadb codegen` 0.7.0 makes the typed path from the text a refusal (`existing`) or a lookup hit gives; it checks the type with the new `Path.require_type`. Refs OliviaDB/oliviadb#356
- `oliviadb.dsl.PRESENT`, and `None` on an optional field of a `check`: typed conditions for "has a value" and "has no value" (`check` refused `None` before; a required field still does). Refs OliviaDB/oliviadb#280.
- The version 2 handle (`v2.Db`) has `get_many`, `lookup`, `search` and `vector_search`; `vector_search` on the native clients. Test: `tests/test_v2_live.py` (scenario "reads").
- `dsl.year`, `month` and `day`: the computed keys of `Db.group_by` without a string. Test: `tests/test_v2_live.py` (against a server). Refs OliviaDB/oliviadb#324
- v2 `ConditionFailedError.failed(condition)`: a 412 `condition-failed` of a version 2 write is matched to the condition of the request by value, named or not. Test: `tests/test_v2_live.py` (against a server). Refs OliviaDB/oliviadb#321
- `v2.idempotency_key(LedgerOp.POST, ref)`: the wire key `post:ref`, the same in every SDK; and a transaction under an idempotency key whose outcome is unknown (504, no answer) is sent again under it, three times at most (also `Db.txn` and `run_txn` of `oliviadb.dsl`). Tests: `tests/test_v2_db.py`, `tests/test_v2_live.py`. Refs OliviaDB/oliviadb#322
- `v2.Db.get_as_of(read, version_or_datetime, *keys)`. Test: `tests/test_v2_live.py`. Refs OliviaDB/oliviadb#325
- `oliviadb-mem0` (new): `OliviaDBVectorStore`, a Mem0 OSS vector store, registered as the provider `"oliviadb"` by `register()`. Tests compare it with Mem0's Qdrant store, directly and through `Memory`, and continue in a second process. Refs OliviaDB/oliviadb#735
- `oliviadb-memori` (new): Memori bring-your-own-database storage, `Memori(conn=OliviaDBConnection(client))`. Tests compare the driver with Memori's SQLite driver and resume a conversation in a second process. Refs OliviaDB/oliviadb#735
- `oliviadb-ag2` (new): `OliviaDBKnowledgeStore` (an AG2 `KnowledgeStore`, atomic appends across processes) and `OliviaDBStorage` (an AG2 history `Storage`, resumable in another process), with `events_decoder`. Tests: `adapters/ag2/tests/test_ag2.py` (every scenario gives the results of ag2's own stores). Refs OliviaDB/oliviadb#732
- `oliviadb-agno` (new): `OliviaDb`, an Agno database (sessions, runs, memories, metrics, evals, knowledge, traces) on OliviaDB for `Agent(db=...)`, built on Agno's `JsonDb`. Tests: `adapters/agno/tests/test_agno.py` (every scenario gives the results of `JsonDb`). Refs OliviaDB/oliviadb#732
- `oliviadb-claude-agent-sdk` (new): `OliviaDBSessionStore`, a Claude Agent SDK `SessionStore` (transcripts mirrored to OliviaDB and resumed on another host; subagents, summaries and deletion included). Tests: the SDK's own conformance suite and store helpers against `adapters/claude-agent-sdk/tests/test_session_store.py`. Refs OliviaDB/oliviadb#732
- `oliviadb-strands` (new): `OliviaDBStorage`, a Strands `Storage` for `SnapshotSessionManager` (a conversation resumed by session id, also in a second process), and `OliviaDBMemoryStore`, a `MemoryStore` for `MemoryManager`. Tests: `adapters/strands/tests/test_strands.py` (every scenario gives the results of the SDK's `InMemoryStorage`). Refs OliviaDB/oliviadb#732
- `oliviadb-haystack` (new): `OliviaDBDocumentStore` (the document store protocol and the extended operations, sync and async) and the retrievers `OliviaDBEmbeddingRetriever` and `OliviaDBBM25Retriever`. Tests: `adapters/haystack/tests/test_standard.py` runs Haystack's own document store suite (`haystack.testing.document_store`, 123 tests pass, 4 skipped as not applicable: they need `recreate_index`), `test_retrieval.py` the retrievers, serialization and a second process. Refs OliviaDB/oliviadb#732
- `oliviadb-pydantic-ai` (new): `OliviaDBConversationStore`, a Pydantic AI `ConversationStore` (a conversation as a log of message entries and a compare-and-set record; resumed by id in a fresh process), and `OliviaDBMemory`, a capability that recalls into the instructions and remembers the exchange. Tests: `adapters/pydantic-ai/tests/test_pydantic_ai.py` (every scenario gives the results of the framework's `InMemoryConversationStore`). Refs OliviaDB/oliviadb#732
- v2 `Db.put`, `Db.insert_auto` (an insert at `Type/+` whose key the server assigns) and `returning` on `insert`: the typed read takes its key from the answer's path (`Txn.put`, `Txn.insert_auto`). Test: `tests/test_v2_db.py`. Refs OliviaDB/oliviadb#565
- `v2.Cmp`, `v2.cond_value` and `v2.cond`: the typed `XCond` objects of `--api 2` code (`v2.cond(AccountCond(balance=v2.Cmp(ge=Decimal(0))), "funded")`) give a `Condition` for `where` and `after`. Test: `tests/test_v2_db.py`. Refs OliviaDB/oliviadb#565
- `v2.Db.update` and `Txn.update` send `to_add()` of a generated patch as `add` (numeric fields: `add_balance=...`); an update may be only an add. Test: `tests/test_v2_db.py`. Refs OliviaDB/oliviadb#565
- `oliviadb.v2.Db`, the database handle of `--api 2` code: `get`, `insert`, `update` (conditions, `if_version`, `returning=<read class>` gives the typed node), `delete`, `transaction` (handles read with `Written.get`, idempotency key) and `find`, on an HTTP or native client. Test: `tests/test_v2_db.py`. Refs OliviaDB/oliviadb#565
- A test of the native codec against the specification's byte-level vectors (`conformance/native-frames.json`, a copy with its hash pinned in `tests/test_native_vectors.py`): varints, frames, DESCRIBE, ROWS and CHANGE; the DL/I frames are not read (the DL/I binding calls the C library). Refs OliviaDB/oliviadb#437
- `Txn.update(...)` returns a `Returning[M]` handle, and `Written.get(handle)` (after the commit: `t.written` of `Db.txn`, or what `run_txn` returns) is the node as `returning=True` showed it, as the generated model: no named bound value and no JSON by position. Test: `tests/test_returning_handle.py`. Open under #320: `returning` on `insert`, a typed result for field names, `Committed<T>`. Refs OliviaDB/oliviadb#320
- `Written.paths`: the path each operation of a write answered (the key a `+` insert took inside a transaction), and `Written.ops` holds `WriteOp` members (a `str` enum, so `== "insert"` still holds; an op the client does not know stays a string). Test: `PerOperationAnswersTest` (`tests/test_written_path.py`, failed before). Refs OliviaDB/oliviadb#356
- A type whose last key part is `auto per_parent` (`ModelType(auto_key=True)`, set by `oliviadb codegen` from 0.7.0): the new-node class has no such key part and `insert` (also in a transaction, `insert_many`) goes to `.../+`; the answer's path has the assigned value. Test: `tests/test_auto_key_insert.py` (failed before). Refs OliviaDB/oliviadb#560

### Deprecated

- `oliviadb.v2.run_retry` and `run_retry_async` (the v2 retry controller): no client call uses it (a v2 call is sent once, a keyed one again under its key); it goes in 0.8. No replacement is needed.
## [0.6.13] - 2026-12-25
`oliviadb-embedded` and `oliviadb-dli` of this release carry the 0.6.13 core: see the
[release notes](https://docs.olivia-db.com/latest/release-notes/). The client code does not change.

### Security

The server and the embedded engine of 0.6.13 fix security problems; the advisories are on the
[advisories page](https://github.com/OliviaDB/oliviadb/security/advisories). The client code has no security fix.
Some requests that 0.6.12 answered are refused now; read
[Upgrading to 0.6](https://docs.olivia-db.com/latest/upgrade-0.6/) before you upgrade the server.

## [0.6.12] - 2026-12-24
`oliviadb-embedded` and `oliviadb-dli` of this release carry the 0.6.12 core: see the
[release notes](https://docs.olivia-db.com/latest/release-notes/). No change in the client code.

### Security

The server and the embedded engine of 0.6.12 fix security problems; the advisories are on the
[advisories page](https://github.com/OliviaDB/oliviadb/security/advisories). The client code has no security fix.

## [0.6.11] - 2026-12-24
`oliviadb-embedded` and `oliviadb-dli` of this release carry the 0.6.11 core: see the
[release notes](https://docs.olivia-db.com/latest/release-notes/). No change in the client code.

### Security

The server and the embedded engine of 0.6.11 fix security problems; the advisories are on the
[advisories page](https://github.com/OliviaDB/oliviadb/security/advisories). The client code has no security fix.

## [0.6.10] - 2026-12-24
`oliviadb-embedded` and `oliviadb-dli` of this release carry the 0.6.10 core: see the
[release notes](https://docs.olivia-db.com/latest/release-notes/). No change in the client code.

### Fixed

- Every wheel and sdist carries `LICENSE` and `NOTICE`. Refs OliviaDB/oliviadb#953

### Security

The server and the embedded engine of 0.6.10 fix security problems; the advisories are on the
[advisories page](https://github.com/OliviaDB/oliviadb/security/advisories). The client code has no security fix.

## [0.6.9] - 2026-12-23

`oliviadb-embedded` and `oliviadb-dli` of this release carry the 0.6.9 core: what it refuses and
does differently is in the [release notes](https://docs.olivia-db.com/latest/release-notes/) and
[upgrade notes](https://docs.olivia-db.com/latest/upgrade-0.6/). No change in the client code.

### Security

The server and the embedded engine of 0.6.9 fix security problems; the advisories are on the
[advisories page](https://github.com/OliviaDB/oliviadb/security/advisories). The client code has no security fix.

## [0.6.8] - 2026-12-23

`oliviadb-embedded` and `oliviadb-dli` of this release carry the 0.6.8 core: what it refuses and
does differently is in the [core's notes](https://github.com/OliviaDB/oliviadb/blob/v0.6.8/CHANGELOG.md) and
[upgrade notes](https://docs.olivia-db.com/latest/upgrade-0.6/).

### Fixed (high availability behind one address)

- A request that a standby, or a node that is shutting down, refused (503) is sent again on a new
  connection. Behind one address for both nodes of a pair (a Kubernetes Service, a TCP load
  balancer) it was sent on the kept connection, which stays with the node that refused, until the
  retries ran out.

### Fixed

- A read sent as `POST` (recall, expand, the agent state reads, memory search, read and query, aggregate search, also
  through `request()`) that got no answer raised `OutcomeUnknownError` ("may have been applied"). It is sent
  again like a `GET`, to another node when there is one, else it is a retryable `UnavailableError`. Refs OliviaDB/oliviadb#969
- A manual run of the release workflow uses the tag given to it in every step (the embedded engine's step used the branch name, so publishing one project by hand failed), and skips that step for a tag without `oliviadb-embedded`. Refs OliviaDB/oliviadb#945
- Package metadata: `oliviadb-langgraph` requires Python 3.11 (its dependencies never installed on 3.10); `oliviadb-openai-agents` allows `openai-agents<1`; `oliviadb-agent-framework` excludes only `opentelemetry-api` 1.46.0 instead of everything from 1.46; every distribution has Python and operating system classifiers; the adapters ship `py.typed`; the wheels of `oliviadb-dli` and `oliviadb-embedded` are platform wheels (`Root-Is-Purelib: false`). Refs OliviaDB/oliviadb#946
- The native clients (`NativeClient`, `ReconnectingNativeClient`, `AsyncNativeClient`): a refused or reset connection is a `NativeConnectError` (an `OliviaDbError`, still an `OSError`) with `retryable=True`, and an untrusted certificate is `retryable=False` and names `ca_file`; before, the synchronous client raised plain `OSError`s and a certificate failure was retryable. Refs OliviaDB/oliviadb#944
- `Ref.key_parts` and `v2.Ref.key` refuse a bad percent escape and escaped bytes that are not UTF-8 (`DecodeError`, `V2Error`); before, they read as another key. Refs OliviaDB/oliviadb#572
- `change_stream` and `events` raise the server's `error` event (a drain at SIGTERM, a lost credential) as an `OliviaDbError`; before, it was handed out as a change. Refs OliviaDB/oliviadb#939
- `oliviadb-embedded` where no wheel fits (an older glibc, another platform): the install fails and says
  which platforms have wheels; it installed a package without its library. The error of
  `oliviadb.embedded` says the same. The Linux wheels of the release built with the 0.6.8 server need
  glibc 2.28 instead of 2.38. Refs OliviaDB/oliviadb#943

## [0.6.7] - 2026-12-22

No functional change. Released with the 0.6.7 server, whose `oliviadb codegen` and documentation name client version
0.6.7.

## [0.6.6] - 2026-12-22

No functional change. Released with the 0.6.6 server, whose `oliviadb codegen` and documentation name client version
0.6.6.

## [0.6.5] - 2026-12-22

No functional change since 0.6.4. Released so that code generated by the 0.6.5 server (`oliviadb codegen`) and the
0.6.5 documentation, which name client version 0.6.5, resolve from the registry. Refs OliviaDB/oliviadb#860

## [0.6.4] - 2026-12-21

0.6.4 is the release of 0.6.2, 0.6.3 and 0.6.4 together: their changes are listed below.

### Fixed

- `oliviadb_dli.Library.connect()` takes `compact`, `read_ahead`, `record_prefetch` and `pattern` like `key_file`; a setting left out is taken from its `OLIVIADB_DLI_*` variable by the library (core: the variables were ignored whenever options were passed, which `connect()` always does). Test: `oliviadb-dli/tests/test_connect_options.py`. Refs OliviaDB/oliviadb#687
- `OliviaDBSaver.list(before=X, limit=N)` starts the reverse listing of checkpoints at X instead of reading and dropping every newer page (one request per N checkpoints between the newest and X on 0.6.1; now the cost does not depend on where X is: 3 requests at depth 1 and at depth 60 of 120). Refs OliviaDB/oliviadb#430
- `oliviadb.dsl.ServerPath` can no longer be made by a program (`ServerPath("...")` is refused); only reading a node makes one. A model whose path was replaced with the path of another model read from the server still passes `node()` (a copy that changes other fields must keep working): see the issue for the design question. Refs OliviaDB/oliviadb#557
- `OliviaDbClient` over HTTP: a keyed transaction written on a reused pooled connection that was then reset, whose resend on a new connection could not connect, raises `OutcomeUnknownError` (the first copy may have committed), not `UnavailableError` ("not done"). The test failed before. Refs OliviaDB/oliviadb#659

## [0.6.1] - 2026-12-20

### Changed

- The repository is REUSE 3.3 compliant (`REUSE.toml`, `LICENSES/`, a `reuse lint` step in `check.sh` and CI) and has a REUSE badge.

### Added

- `OliviaDbClient.state_get_many(namespace, keys)` (`POST /v1/state/get_many`, 100 keys per request, key by key on a server without the route, as `stateGetMany` of the TypeScript client), `lexical=` on `state_search`, `state_search_page` and `iter_state_search`, and `add_alias` / `remove_alias` (`POST /v1/admin/memory/aliases`, `/remove`): the 0.6.0 server routes the Python client did not have; the `recall` docstring says a server older than 0.6.0 refuses `thread_only` (412), it did not ignore it. Test: `oliviadb-client/tests/test_state_get_many.py`. Refs OliviaDB/oliviadb#609
- `OliviaDbClient.state_put_many(namespace, items)` (OliviaDB/oliviadb#550): up to 1,000 documents of one namespace in one `state_put` with `items`, one transaction on a 0.6.2 server (all stored or none; an item without `key` is appended under a fresh increasing key). `langchain-oliviadb` `add_texts` / `add_documents` and `add_messages` / `aadd_messages` send their batch so (one request, a replaced document included); against an earlier server (422 `unknown argument`) they keep the client-side check and cleanup. Tests: `oliviadb-client/tests/test_state_put_many.py`, `adapters/langchain/tests/test_batch_writes.py` (`NewServer*`).
- `oliviadb.testing`: the keys of `OliviaDbServer` and `OliviaDbContainer.add_key` are written with the 0.6 member `scopes` and default to `("read", "write")` (they were `profiles: ["read", "memory"]`, the deprecated names); `scopes=` is the argument, `profiles=` stays as its deprecated alias. `OliviaDbServer(ready_timeout=)` (seconds, default 20, was fixed) sets how long `start()` waits for the ports, and the message says it. The ephemeral server and container now say they need OliviaDB 0.6.0 (the member `scopes`). Refs OliviaDB/oliviadb#571
- `release.yml` has a manual run (`workflow_dispatch`, inputs `tag` and `project`) that builds a release that is out from its tag and publishes one PyPI project of it, without touching the GitHub Release: how `langchain-oliviadb` 0.6.0 reaches PyPI after its pending publisher was registered. Refs OliviaDB/oliviadb#534
- `langchain-oliviadb`: `max_marginal_relevance_search`, `amax_marginal_relevance_search` (and the `_by_vector` forms, so `as_retriever(search_type="mmr")` works): `fetch_k` candidates from the server, their text embedded again with the store's `Embeddings` (the server returns no stored vectors), selected with langchain-core's `maximal_marginal_relevance`; `numpy` is a dependency. `OliviaDBVectorStore.aclose()` and `async with store:` close the httpx client of the running event loop (a script that ran many concurrent searches printed `ResourceWarning: unclosed transport`). Refs OliviaDB/oliviadb#552

### Fixed

- `Db.group_by` docstring: the example named an enum field as `Posting.Fields.kind`, which `Fields` does not have; it names it as a string. Refs OliviaDB/oliviadb#577
- `oliviadb-llamaindex` (`OliviaDBMemoryBlock`) and `oliviadb-agent-framework` (`OliviaDBMemoryProvider`): the `step_id` of a remember was `sha256(thread + text)`, so the same text in two turns of one thread (`user: yes`) was taken for a retry and recorded once; it now also holds the object's own run id and a count of its flushes, so each flush is an episode (the client's own retries of one flush reuse its step id). Tests: `adapters/llamaindex/tests/test_llamaindex.py` and `adapters/agent-framework/tests/test_agent_framework.py` (`StepIds`; they need no server and failed before). Refs OliviaDB/oliviadb#539
- `oliviadb-langgraph` (#546, found by running the issue's cross-language graphs against a 0.6.2 server): a thread that LangGraph.js interrupted (`interrupt()`) was read with the pending write `__interrupt__` as plain dicts, so `Command(resume=...)` in Python failed with `AttributeError: 'dict' object has no attribute 'id'`; the saver now turns them back into `Interrupt` objects. Test: `adapters/langgraph/tests/test_json_serde.py` (`test_an_interrupt_that_javascript_wrote_is_an_interrupt_again`).
- `oliviadb` (Python, #566 rows of the issue that need no schema change): `order` of every listing is `Literal["asc", "desc"]` (`oliviadb.dsl.Order`) on `Db` and `AsyncDb`, so `order="descending"` fails the type check (it was `str`, a `ValueError` at run time), and `update_as` takes a generated field (`Account.Fields.next_seq`) as its `field` as well as a name. Test: `oliviadb-client/tests/typecheck_aio.py` (mypy `--strict`; it failed with an unused `type: ignore` before). Not done: the rest of #566 needs a design decision (schema-declared conditions and their generated enum, typed `Guards`/`returning`/`group_by` results, enum fields in `Fields`, `Where` typed to the path, typed refusal members); see the report. Refs OliviaDB/oliviadb#566
- `oliviadb-langgraph` (#546, items a to c of four): (a) a thread whose channel versions are integers (written by `@olivia-db/langgraph` 0.6.0, which the JavaScript package fixed after the release) is continued by Python with integers (`get_next_version` returned a string and `get_new_channel_versions` failed with `'>' not supported between instances of 'str' and 'int'`); (b) `JsonSerde` writes `None` as the type `json` (`null`), which LangGraph.js reads (it did not read the type `null`); (c) `JsonSerde` writes an `Interrupt` as LangChain's constructor envelope and the exception of a failed node (`__error__` pending write) as `{"error", "message"}`, so a graph that calls `interrupt()` is checkpointed and resumed (it failed with `TypeError: Object of type Interrupt is not JSON serializable`) and a failing node's write is kept. Tests: `adapters/langgraph/tests/test_json_serde.py` (the graph test needs a server). Not verified: a run of the issue's cross-language scripts with LangGraph.js (only the Python side was run, against a server). Refs OliviaDB/oliviadb#546
- `OliviaDbClient.state_clear` (and the clients of `langchain-oliviadb` and so `oliviadb-openai-agents` `clear_session`, the LangChain store's `delete()` and the chat history's `clear()`) is one request that deletes exactly the namespace, all or nothing, on a 0.6.2 server (`state_delete` with `all`); it sent one request per document (1,001 requests for 1,000 items). A server that answers 422 `unknown argument` gets the per-document delete as before. Tests: `oliviadb-client/tests/test_state_clear.py`, `adapters/openai-agents/tests/test_clear_requests.py` (fail on the old code). Refs OliviaDB/oliviadb#538
- `langchain-oliviadb`: `add_texts` / `add_documents` and `add_messages` / `aadd_messages` check every item against the request limit before the first is written, and delete the items of the call that were stored (new documents; messages) when a write fails, so a batch with an item over 1 MiB or a dropped connection leaves nothing of itself; the messages of one `add_messages` call are stored under a per-session lock of the process, so two calls of one process do not interleave. Not covered, the server having no batch write: a document the call replaced is not restored, another process can add messages between a call's messages, and a connection that drops during the cleanup can leave items. Test: `adapters/langchain/tests/test_batch_writes.py` (6 of 7 fail on the old code). Refs OliviaDB/oliviadb#550
- The test server helper `tools/spawn-server.py` wrote `instance.json` in place, so a test that read it under load could see half of it; it is now written to a temporary file and renamed (a test in `tools/test_spawn_server.py` stops the writer half way and looks at the file).
- `langchain-oliviadb`: `OliviaDBVectorStore` searched with a namespace prefix and deleted with `prefix=True`, so a store saw and removed the documents of every store whose namespace lies under its own, and `OliviaDBChatMessageHistory.clear()` deleted the messages of nested histories. A store now searches and clears only its own namespace: hits of namespaces below it are dropped from each page (the server's cursors are followed until `k` own documents are found) and `delete()` / `clear()` remove the namespace's own documents one by one. Refs OliviaDB/oliviadb#548
- A transaction under an `idempotency_key` that was sent and whose answer was lost (the connection ended after the request) raises `OutcomeUnknownError` in `NativeClient`, `AsyncNativeClient`, `ReconnectingNativeClient`, `ReconnectingAsyncNativeClient` and `OliviaDbClient`, as a request without a key already did. It was `UnavailableError` ("not done") or, when the resend on a new connection failed too, `NativeConnectError` ("nothing was sent"), for requests that had committed: a caller that trusted the class told the user the payment failed or paid again under a new key. The reconnecting clients still send the transaction again once under its key (the server replays the stored result); when that cannot be done either, the first copy may have committed and the error is `OutcomeUnknownError`. A request that never left stays `UnavailableError`. Refs OliviaDB/oliviadb#659
- `oliviadb-google-adk`: concurrent `append_event` calls on one `Session` object no longer fail with `StaleSessionError` and no longer remove each other's events from the caller's session. The appends of one `Session` object take turns (an `asyncio.Lock` on the object), as with `InMemorySessionService`; two `Session` objects of one stored session still conflict: the one that is behind gets `StaleSessionError`. Refs OliviaDB/oliviadb#536
- `oliviadb.testing.OliviaDbServer`: `port_range=(from, to)` includes `to`, as the error message read: `(18594, 18595)`, two ports, starts a server (the pick was from `[from, to)`; the range of two ports had one candidate and failed with `no free port in 18594-18594`); `to` may be 65535. A relative `OLIVIADB_SERVER_BIN` / `binary=` path is made absolute (the server starts in its own temporary directory, so it was not found). The module's pytest note no longer lists `keys` for `OliviaDbServer` (it has none). `OliviaDbContainer(port_range=...)` stays `[from, to)`, as its docstring says. Refs OliviaDB/oliviadb#571
- `langchain-oliviadb` is built into the GitHub Release and published to PyPI by the release workflow: it was in neither list for 0.6.0, though its changelog entry announced it. `tools/check_publish_list.py` (in `check.sh`) fails when a package directory with a `pyproject.toml` is missing from the build or the publish list, unless it says `# not-published`. RELEASING.md says a new PyPI project needs a pending publisher first. Refs OliviaDB/oliviadb#534
### Performance

- `OliviaDBSaver.list` / `alist` (`get_state_history`) reads a history in pages and in batches instead of per checkpoint: the checkpoints come a page at a time (a listing with `limit` stops at its last checkpoint and names no namespaces when `checkpoint_ns` is given), the channel values of up to 50 checkpoints in one `state_get_many` per 100 distinct blobs (a blob is stored once per channel version, so neighbouring checkpoints share most of theirs and each is read once per listing), and, for a listing without `limit`, the pending writes of every checkpoint of the thread with one prefix `state_search` instead of one listing per checkpoint. Measured with a counting stand-in for the state routes, a thread of 120 checkpoints with 4 channels: `get_state_history` 242 requests before, 5 now; `list(limit=10)` 22 before, 12 now (the pending writes of a limited listing stay one listing per checkpoint, because the prefix listing would read the whole thread); on a live server a history of 25 checkpoints takes 3 requests. Tests: `adapters/langgraph/tests/test_history_requests.py`. Writing a step already costs one `state_put` per changed channel, one for the checkpoint and one per pending write (3 for one changed channel and one write, measured; the get before each compare-and-set was dropped earlier): the server has no multi-document put (`/v1/state/put` writes one document), so a step cannot be batched further from the client; a `state_put_many` route is the missing piece. Needs the server's `/v1/state/get_many` (0.6.1) for the blob batching; an older server is read key by key. Refs OliviaDB/oliviadb#430
- `oliviadb.embedded` (`Embedded`, `EmbeddedClient`, `EmbeddedError`) and the distribution `oliviadb-embedded`: the aggregate engine in the Python process, over `liboliviadb_embedded_ffi` (C ABI version 1) with `ctypes`, as the core's embedded-aggregates page describes (it was documented for 0.6.0 and not shipped). `EmbeddedClient` is an `OliviaDbClient`, so `Db(client)` runs the typed code unchanged; refusals raise the HTTP client's `OliviaDbError` subclasses; the change stream raises `NotImplementedError`. The library is `OLIVIADB_EMBEDDED_LIB`, else `oliviadb/_native/` (the wheels of `oliviadb-embedded` for Linux x86_64 and aarch64 and macOS arm64 and x86_64, built by `tools/embedded_wheels.py` from the core release), else `OLIVIADB_EMBEDDED_TARGET`. The extra `oliviadb[embedded]` installs the wheel; `check.sh` builds the library from the core (`tools/embedded-lib.sh`), runs `tests/test_embedded.py` against it, and again against the installed wheel. Refs OliviaDB/oliviadb#620
- `oliviadb` (Python client): the write conditions and typed refusals that the 0.6.0 documentation describes and the 0.6.0 package did not have. `Db.update`, `AsyncDb.update`, `Txn.update` and `Txn.update_as` take `where=`, `after=`, `if_version=`, `scope=` and `returning=`; `Db.delete` and `Txn.delete` take `where=`, `if_version=` and `scope=`; `oliviadb.dsl` has `Named`, `fld`, `neg`, `plus`, `minus` and `coalesce`. A write with a condition, `if_version` or `returning` is sent as one operation of a transaction (its answer holds `values`; the answer of a single PATCH does not, and a body of an HTTP DELETE is not read for conditions). `OliviaDbError` has the subclasses `ConditionFailedError`, `StaleRecordError`, `NotYetVisibleError`, `DuplicateKeyError`, `UniqueViolationError`, `ReferencedError`, `IdempotencyConflictError` and `GoneError`, each also the class its status gave, `IntegrityError` as the base of the ones about the data, and the members `path`, `phase`, `condition_name`, `condition_index`, `since` and `scope`. `run_txn` (`Db` and `AsyncDb`) does not run its function again after a `ConditionFailedError`. Refs OliviaDB/oliviadb#556

### Fixed

- `langchain-oliviadb`: `add_texts`/`aadd_texts` with a `metadatas` or `ids` list of another length than `texts` raise `ValueError` naming the lengths (as InMemoryVectorStore does) instead of `IndexError`; an id or a chat history session id with NUL or U+0001, metadata that is not JSON and a NaN or infinity in a vector raise `ValueError` before any request (they gave a raw 422, `TypeError` and 400); `similarity_search_with_relevance_scores` maps the cosine to 0 to 1 (`(1 + cosine) / 2`; it gave values from -1 and LangChain warned). A metadata key with a dot cannot be filtered on (it is read as a path), which stays as it is. Refs OliviaDB/oliviadb#552
- `oliviadb-google-adk`: `append_event` after a connection loss. The event was stored without its state delta when the connection dropped after the event append (the clean-up went over the dead connection), and the caller's retry was taken for a re-delivery and returned without error. The session document now records the claims it has applied, and a retry that finds a claim whose write was cut off finishes it: it finds the event in the log (or appends it) and writes the session document with the state delta. A claim younger than `CLAIM_GRACE_S` (10 s) may belong to a delivery still in flight, so the retry waits for it to end before it takes the claim over (one recovery wins the claim document). A re-delivery of a finished event is still ignored. Refs OliviaDB/oliviadb#535
- `oliviadb-openai-agents`, `oliviadb-llamaindex`, `oliviadb-google-adk`: data that 0.5.5 wrote under an id that begins with exactly one `~` (a session id, chat key, ADK app name, user id or session id such as `~legacy`) was invisible after the upgrade to 0.6.0, which names that id `~~legacy` (LlamaIndex `get_keys()` listed the key while `get_messages()` of it gave `[]`). The adapters now move the documents (and, for ADK, the users document's key and the memory entries) to the new name the first time the id is used: each is put if absent under the new name and then deleted, so a stop part way is finished by the next use, and a document in the way with another value is an error that deletes nothing. LlamaIndex `get_keys()` moves them too, so every key it lists can be read. A component of that shape was written by 0.5.5 and by nothing else; an id `~~x` or `~` has the same stored name in both versions as another id of 0.6.0 (`~x`, ``) and cannot be told apart, so it is not moved. Refs OliviaDB/oliviadb#537
- `oliviadb` (Python client): generated `X.node()` checked only the last level of the model's `path` against the model's own key, so a model whose `path` named another parent (`dataclasses.replace(account, path="Customer/B/Account/A1")`, or a twin suffix) was accepted and a typed write went to another customer's node, and an unkeyed (ordered) type was not checked at all. `decode` now gives every model read from the server a `ServerPath` (a `str` subclass), `dataclasses.replace` of other fields keeps it, and `oliviadb.dsl.require_server_path(path, type_name)`, which code generated by `oliviadb codegen` of 0.6.1 calls first in `node()`, refuses a path that is not one (replaced after the read, a model built by the program or made from JSON) at every level and for every type. The typed path classes keep their public constructors. Refs OliviaDB/oliviadb#557
- `oliviadb-langgraph`: `delete_thread("")` (and with a thread id holding NUL or U+0001) did nothing and returned `None`; `delete_thread`, `adelete_thread`, `copy_thread` (both ids) and `prune` (every id, before any is touched) now raise the `ValueError` that `get_tuple`, `list` and `put` raise, before any request. Refs OliviaDB/oliviadb#551

### Changed

- Every Python adapter's tests run on exact, hashed framework versions (`requirements-test.in` and `requirements-test.txt` per adapter, `tools/refresh_pins.py` recompiles them), and a kept test environment is rebuilt when its pins change; the nightly `adapters-latest` workflow reports when a newer framework release breaks an adapter.
- `oliviadb` (Python client): `state_put(expected_version=)`, documented as deprecated since 0.6.0, now emits a `DeprecationWarning` (at the caller's line) that names `expected_revision=`. The adapters `oliviadb-crewai`, `-google-adk`, `-llamaindex` and `-openai-agents` pass `expected_revision=` themselves, so they do not warn. Refs OliviaDB/oliviadb#539

## [0.6.0] - 2026-12-18

### Added

- `Ref.key()` is the typed key of the target (`MerchantKey`, the typed path `Merchant.key("M1")`) of the generated code for a type with no parent and no twins, which `db.get` takes; mypy refuses `key()` on a reference to another type and it raises `ValueError` for a reference built from text; `Ref.to(path).key()` is that path. The decoded parts, `Ref.key` before, are `Ref.key_parts`. Upgrade: rename `ref.key` to `ref.key_parts`. Needs code generated by the matching `oliviadb codegen`. Refs OliviaDB/oliviadb#344
- `Ref.to(node_path)` and `Ref.key` (also on the v2 `Ref`): a reference built from a typed node path, whose key parts are percent-encoded so it equals the reference read back, and the target's key parts decoded, to compare with the target's own key. No reference is `None` on an optional field (the server writes null); a required reference is never `""` (the server refuses it), and an empty text is still read. Upgrade: replace `Ref("")` and a test for an empty `ref.text` by `None`. Refs OliviaDB/oliviadb#344
- Adapters accept an empty id (OpenAI Agents session id, ADK `app_name` and `user_id`, LlamaIndex chat key) as the in-memory and SQL stores do: the server refuses an empty namespace component, so `""` is stored as `~` and an id that begins with `~` gets one more `~` in front (an existing id that begins with `~` moves to the new name). `OliviaDBSession` implements the `Session` protocol instead of subclassing `SessionABC`, and the ADK adapter no longer imports ADK's private `_rewind_events`, `_utils` and `_session_util`. Refs OliviaDB/oliviadb#397
- `OliviaDbClient.state_put` takes `expected_revision` and sends it (`expected_version` is the deprecated name; both is an error); state answers carry `revision` beside `version`. Refs OliviaDB/oliviadb#257
- `oliviadb.v2.Find`, `FindAnswer`, `FindHit`: the runtime of the typed `find` that generated v2 code (`oliviadb codegen --api 2`) builds for each index a profile may use; reads the answer of `GET /v1/find/{type}` into the generated model. Refs OliviaDB/oliviadb#114
- `OliviaDbClient.find`, `AsyncNativeClient.find` (also reconnecting and sync-bridge): `GET /v1/find/{type}` over HTTP and the async native protocol. A FIND request is a read for the retry rules (route 0x15 was counted as a possible write). Refs OliviaDB/oliviadb#114
- `NativeClient.find(type, by, key, params)`: ask a node type by the value of its fields (native route `FIND`, `GET /v1/find/{type}`); the server chooses the index. Refs OliviaDB/oliviadb#114.

### Fixed

- Google ADK `append_event`: a re-delivered event is recognised by a document keyed by the event's content and put only if absent (kept 24 hours, removed with the session), no longer by reading the newest stored events back, which could miss the first delivery and store the event twice (two deliveries at once as well). Refs OliviaDB/oliviadb#388

### Added

- `oliviadb-langgraph`: `JsonSerde`, a serde that writes the type `json`, so that a thread can be shared with `@olivia-db/langgraph` (LangGraph.js reads `json`, not the default MessagePack); the documents' layout is the same in both. Refs OliviaDB/oliviadb#383
- `list`, `list_pages` and `list_all` (sync and async) take `order="desc"` (reverse key order, the direction kept by `next`) and `from_` (start at these first key parts); `Db.group_by` / `AsyncDb.group_by` count, and with `sum=` add exactly, per value of one to four fields in one read, merging the pages into `Group(key, count, sum)`. Refs OliviaDB/oliviadb#324
- `as_of` of every typed read, listing, `get_many`, aggregate and `get_cuts` (sync and async) takes a `datetime` with a time zone as well as a version: it is sent as RFC 3339 in UTC (`as_of_text`), and a naive `datetime`, a bool, a negative number or text is refused with `ValueError` before a request. Refs OliviaDB/oliviadb#325
- `Db.txn`, `Db.run_txn` and `AsyncDb.txn`/`run_txn` take `idempotency_key` (1 to 255 characters, refused with `ValueError` otherwise): it is sent in the body (and as the native parameter `idempotency-key`), a request that got no answer is sent again under it, and `Written.replayed` says whether the server answered with the stored result. Refs OliviaDB/oliviadb#322
- `oliviadb.pytest_plugin` (registered with pytest through the `pytest11` entry point): session fixtures `oliviadb_container` (image in `OLIVIADB_IMAGE`) and `oliviadb_server` (binary in `OLIVIADB_SERVER_BIN`, no Docker), skipped when their environment is missing, with the constructor arguments from the overridable fixtures `oliviadb_container_options` and `oliviadb_server_options`; `connect_async()` on `OliviaDbContainer`, `OliviaDbServer` and `TenantSession` returns the asyncio native client. Container `ports=`, `port_range=` and `name=` were already there. Refs OliviaDB/oliviadb#119
- `oliviadb-langgraph`: `OliviaDBStore(ttl={"default_ttl": minutes})` sets the TTL of a put that gives none (as `PostgresStore` takes it; a value of 0 or less is a `ValueError`; assigning `store.ttl_config` does the same, and only `default_ttl` is read); `OliviaDBSaver.list(None, limit=n)` merges the threads by checkpoint id, so it returns the n newest checkpoints overall as `PostgresSaver` does, not the newest of the first thread by name. Refs OliviaDB/oliviadb#431
- `OliviaDbError.op_index` and `.reason`: the place of the refused operation in a transaction and the server's stable word for why (`exists`, `unique-index`, `referenced`, `changed`, ...), the members `op_index` and `reason` of a problem (spec `native-protocol.md` 4.11). Refs OliviaDB/oliviadb#326, Refs OliviaDB/oliviadb#330
- `oliviadb-langgraph`: `OliviaDBSaver` reads the blobs of a checkpoint's channels with one `POST /v1/state/get_many` (servers from 0.6; 100 keys a request) instead of one request per channel, so reading a checkpoint is 3 requests whatever its channel count; a server without the route (404 or 405) is read key by key and the refusal is paid once per client. Refs OliviaDB/oliviadb#430
- `oliviadb-langgraph`: `search_mode="lexical"` sends `lexical: true`: BM25 alone on the server (scores are BM25 scores, `min_score` cuts on them); a server before 0.6 refuses the member with 422. Refs OliviaDB/oliviadb#429
- `oliviadb-langgraph`: `ttl_config={"refresh_on_read": ...}` sets whether a get or search without `refresh_ttl` refreshes the TTL of the items read (LangGraph's own default: it does); a test pins it. Refs OliviaDB/oliviadb#382
- `oliviadb-langgraph`: `OliviaDBStore(search_mode="hybrid" | "semantic" | "lexical", min_score=None)`: "semantic" ranks a query by the server embedder's cosine only (scores are cosines, as in InMemoryStore and PostgresStore), "lexical" returns only the items that share a word with the query, "hybrid" (the default, unchanged) fuses BM25 and the embedder; `min_score` cuts hits on the scale of the mode. Refs OliviaDB/oliviadb#429
- `oliviadb-langgraph`: a `thread_id`, a store key or a namespace component that is empty or holds NUL or U+0001, and a `ttl` of 0 or less, are refused with `ValueError` before any request (the server answered 422 on write only, and a negative TTL meant "never expires"). Refs OliviaDB/oliviadb#431
- `oliviadb-langgraph`: `put_writes` sends one compare-and-set per pending write, not a read and a write; a value in pieces is still read first. Refs OliviaDB/oliviadb#430
- `oliviadb-langgraph`: `OliviaDBSaver` implements the operations of langgraph-checkpoint 4.4 (`delete_for_runs`, `copy_thread`, `prune` with `keep_latest` and `delete` that keeps the ancestors a DeltaChannel is rebuilt from, `get_transcript` with `_TranscriptWrite` rules in `put`, `get_delta_channel_history`; each also async) and passes all ten capabilities of the checkpointer conformance suite 0.0.3; tested against langgraph 1.3.4 and langgraph-checkpoint 4.4.1. Refs OliviaDB/oliviadb#380
- New package `langchain-oliviadb` (LangChain's `langchain-<provider>` naming): `OliviaDBVectorStore` (documents with their embeddings in agent state, cosine search with metadata filters run by the server in the search, sync and async without threads, `from_texts`, `get_by_ids`, `delete`) passing the `langchain-tests` vector store suite, and `OliviaDBChatMessageHistory` (a session's messages under increasing keys). Refs OliviaDB/oliviadb#384
- `oliviadb-langgraph`: `OliviaDBStore` honours `refresh_ttl` on get and search (the item is written again with its first put's index choice and vector, compare-and-set on the version read), and takes `index={"embed", "dims", "fields"}`: the item's fields are embedded on the client with the application's function, the vector is stored with it, and a search query is embedded the same way and ranked by cosine (a batch of puts is one embedding call; a dimension mismatch is an error). Refs OliviaDB/oliviadb#382
- `oliviadb-langgraph`: `OliviaDBStore` async methods (`abatch` and the operations on it) run on the same httpx client, no thread per call. Refs OliviaDB/oliviadb#381
- `oliviadb-langgraph`: the asynchronous methods of the checkpointer no longer run on a worker thread: they are coroutines on an httpx client of the agent state routes (same nodes, credentials, trust and retry contract as `OliviaDbClient`); the synchronous methods are the same code. Refs OliviaDB/oliviadb#381

- `oliviadb.testing.OliviaDbServer`: an `oliviadb-server` process in its ephemeral mode with the connection side of `OliviaDbContainer` (`http()`, `connect()`, `ca_file`, `key`), `port_range=` and `name=`, no Docker; `stop()` removes its directory. Refs OliviaDB/oliviadb#119
- `recall(..., thread_only=True)` keeps only the episodes of `thread` in the pack (server 0.6.0; facts carry no thread and are left out); `OliviaDBMemoryProvider(thread_only=)` (Agent Framework) and `OliviaDBMemoryBlock(thread_only=)` (LlamaIndex) pass it, default False as before: `thread` alone only favours its episodes. Refs OliviaDB/oliviadb#399.
- `oliviadb-dli` tests: the IMS operational scenarios (load with lookups, walk, delete of a key range and insert into the gap, at two sizes) through the binding, with the times printed. Refs OliviaDB/oliviadb#370
- `Db(...)` and `AsyncDb(...)` refuse a URL, bytes or `None` where the client goes with a `TypeError` that says what to give (it was an `AttributeError` at the first request). Refs OliviaDB/oliviadb#362

- `oliviadb.schema`: a field is declared `optional` with `olv.field(..., optional=True)` or by its type hint `Optional[X]` / `X | None`; a key part that is optional is refused. Refs OliviaDB/oliviadb#272.
- Typed `Db.watch_started(*paths)` (and `AsyncDb.watch_started`): the change stream opened now on either transport, returning when the server has fixed its start; `start_position` (`None`, `start_confirmed` false, against a server older than 0.6). Refs OliviaDB/oliviadb#379
- Change streams wait for the server's acknowledgement: HELLO offers `change_started=1`; `NativeClient.changes`, `AsyncNativeClient.changes` (`async with`, or `await changes.started()`) and `OliviaDbClient.change_stream` (the event stream's `started` event; waits `wait`, 3 s, for a server that sends none) return after it with `start_position` and `start_confirmed`. A write made after the call returns is on the stream; against a server without the acknowledgement the start is unconfirmed and the behaviour is as before. Refs OliviaDB/oliviadb#379
- `oliviadb.v2`, the 0.6 typed facade beside the frozen v1 surface: `Version` (unsigned 64-bit, canonical text, no `__int__`), exact decimals (`dec_parse`, `dec_add`, `dec_rescale` with an explicit mode, up to 63 digits, independent of the ambient context, a float refused), key text (RFC 3986 encoding, `~` encoded), the retry controller (`run_retry`, `run_retry_async`: one send by default, writes with an unknown outcome never sent again), `Reported`, `Masked`, `Ref`, `Change`, and the wire codecs of generated types (a naive `datetime` refused). Refs OliviaDB/oliviadb#344, OliviaDB/oliviadb#349

### Fixed

- `Written.path` of a write of one operation (a `put`) is the path of its result instead of `None`. Refs OliviaDB/oliviadb#275.
- `oliviadb` (client): `insert_many` (sync and asyncio) and the fixture loader send a chunk that the server refuses with 413 `txn-too-large` (above `txn scope ... max N records`, nothing applied) again in halves, down to one node, as the Rust client does; the chunk was failed whole before. Refs OliviaDB/oliviadb#269

- `oliviadb-google-adk`: `append_event` stores the event and moves the session document (state, time, a new `revision`) with one compare-and-set; a `Session` object that is behind storage (another writer appended since it was loaded) gets ADK's `StaleSessionError` and its event is not stored, so the state is always the last stored event's; `list_sessions` reads the app state once and each user's state once instead of two requests per session. Refs OliviaDB/oliviadb#390, Refs OliviaDB/oliviadb#397
- `oliviadb-openai-agents`: `add_items` leaves nothing of a batch when one item is refused, two `add_items` calls in one process do not interleave, and `clear_session` deletes only the session's own namespace (not a session under a root nested in this one). `oliviadb-llamaindex`: the chat store's deletes and `get_keys` stay within the store's own root. New `OliviaDbClient.state_clear(namespace)`. Refs OliviaDB/oliviadb#397
- `oliviadb-google-adk`: `search_memory` returns only memories that share a word with the query, as ADK's in-memory service does (`OliviaDBMemoryService(only_matches=False)` ranks every memory of the user; `min_score=` drops low scores); `state_search`, `state_search_page` and `iter_state_search` take `min_score` and `only_matches` (server 0.6.0). Refs OliviaDB/oliviadb#395
- `oliviadb-crewai`: a record read back keeps its embedding (so `Memory.update()` no longer erases the vector), search scores are on the scale of CrewAI's own storage (1 / (1 + squared distance)), and a storage object follows another object's reset of the vector length. Refs OliviaDB/oliviadb#385, Refs OliviaDB/oliviadb#396
- `oliviadb-openai-agents`: two concurrent `pop_item()` calls return two different items. Refs OliviaDB/oliviadb#386
- `oliviadb-agent-framework`: a replayed transcript is not stored again (`filter_new_messages`, as the framework's own history providers do). Refs OliviaDB/oliviadb#387
- `oliviadb-google-adk`: a re-delivered event is stored once; a state value that is not JSON is stored as its string form; a refused event does not stay in the caller's session; requires Python 3.11 as google-adk does. Refs OliviaDB/oliviadb#388, Refs OliviaDB/oliviadb#389, Refs OliviaDB/oliviadb#390
- `oliviadb-llamaindex`: requires `llama-index-core` 0.14.24 or later, the first version with `Memory.from_defaults(chat_store=...)`. Refs OliviaDB/oliviadb#391
- Python client: request bodies carry non-ASCII text as UTF-8, not as 6-byte (emoji 12-byte) `\uXXXX` escapes. Refs OliviaDB/oliviadb#394
- Python client: an untrusted server certificate is reported as "the request did not reach the server" and is not retryable. Refs OliviaDB/oliviadb#400
- `AsyncDb` has the overloads and result types of `Db` (`list -> Page[M]`, `get(tree=True)`, `lookup`, `lookup_page`, `search`, `list_all`, `count`, `sum`, `min`, `max`), checked by `mypy --strict` in `check.sh`. Refs OliviaDB/oliviadb#262
- `Db.count`, `sum`, `min`, `max` (and `AsyncDb`) take `to` and `prefix` as `list` does. Refs OliviaDB/oliviadb#114, OliviaDB/oliviadb#262
- `run_txn` (also async) does not send again a request it just had refused: a function that builds the same operations (a version the caller gave `unchanged_since`) raises the 412 after one request, not four. Refs OliviaDB/oliviadb#262
- `DecodeError` and `SchemaMismatchError` extend `OliviaDbError` (status 0), as the other SDKs' errors do. Refs OliviaDB/oliviadb#262
- `update_checked` (also async) refuses a field the profile's update grant does not list, before anything is sent, when the code was generated for 0.6 (`ModelType.granted`); older generated code still leaves it to the server's 403. Refs OliviaDB/oliviadb#339

## [0.5.5] - 2026-12-16

### Added

- `oliviadb-dli`: `Program.call_group`, `call_group_sync` and `call_reads` send an ordered group of calls on one database PCB (also closed by a commit point) and independent reads through several PCBs in one request through a DL/I server (C ABI 17, 18 and 19: `oliviadb_call_group`, `oliviadb_call_group_sync`, `oliviadb_call_reads`; the Java binding has had them). The test server also serves a `READ2PSB` (two database PCBs).
- `oliviadb-dli`: `System.replace_records`, `check_records` and `export_records` set a whole database to a given content in one call, validated first and then swapped atomically (core's `System::replace_records` and `check_records`, C ABI 20), and read the segments back in hierarchic sequence. Refs OliviaDB/oliviadb#366

### Fixed

- A native change stream decodes the erased CHANGE frame of a server older than 0.5.4 (it ends at `parent`, with no node and no identity) as an erasure with an empty path and type, so a mixed deployment does not raise at it; the typed `Change` has an `erased` member (`before` and `after` are `None` for it). The 0.5.4 entry for #308 below needs server 0.5.4 for the node identity. Refs OliviaDB/oliviadb#308
- The refusal of a watch on a `%2A` level names `oliviadb codegen` 0.5.4 or later for `.any()` below the root. Refs OliviaDB/oliviadb#311
- `Patch` with the same field both set and added is refused with `ValueError` before anything is sent (it reached the server's 422), as the Rust and Java clients do. Refs OliviaDB/oliviadb#338
- `list_all`, `list_pages`, `Page.following()`, `AsyncDb.list_all`, `count`, `sum`, `min` and `max` read the pages after the first at the first page's version only while the profile allows `as_of`: on the 403 of a profile without `as_of allowed` they read that page again without it, as the Java client does, and the following pages are not pinned. `list_all(snapshot=False)` does not pin from the start (as `list_pages` had). `OliviaDbError.refuses_as_of` tells that 403. Refs OliviaDB/oliviadb#252, OliviaDB/oliviadb#266
- The HTTP client waits the exact `retry-after-ms` a 429 carries (`Retry-After` is whole seconds, at least 1) and logs the first 429 at WARNING (logger `oliviadb`). Refs OliviaDB/oliviadb#319
- A test pins that code generated for a newer schema version reads an optional field a server on the older version does not have as `None`, not `""` (the Python decoder already did; the Rust and Java clients did not). Refs OliviaDB/oliviadb#316
- A listing's `where` encodes a timestamp and a decimal as `check`, `Cmp` and writes do (`2026-01-01T12:00:00.000000Z`, `100` for `Decimal("1E+2")`), not as `isoformat()` and `str()`, and refuses a naive `datetime` (`ValueError`) as a write does; the server compares timestamps as instants, so the `+00:00` form and a naive value returned wrong rows. Refs OliviaDB/oliviadb#342
- `NodePath` and `CollPath` refuse a path that does not name their type (`ValueError`), so a path taken from a request body with `Path.from_text` cannot steer a typed get, update or delete to another type or level. Refs OliviaDB/oliviadb#343
- `Db.run_txn` and `AsyncDb.run_txn` refuse a function that returns a coroutine (`lambda t: async_post(t)`) with `TypeError` before anything is sent; it committed `{"ops": []}`. A blocking `t.get` on the event loop's own thread (`async with adb.txn()`) raises `RuntimeError` naming `get_async` instead of deadlocking. Refs OliviaDB/oliviadb#347
- `run_txn` takes `retries=` and `AsyncDb` reads `dsl.TXN_RETRIES` at each call like `Db` (it kept an import-time copy, so setting it to 0 left `AsyncDb` retrying); the transaction exposes `t.attempt`; the docs say the function may run again, that `t.get` is not part of the transaction and that `with db.txn()` never retries. Refs OliviaDB/oliviadb#351
- An update, delete, `update_as` or `update_checked` of a path addressed by position (`Twin(at=n)`, `@n`) is refused with `RequestRefusedError`: it names whichever child is n-th when the write arrives, so two concurrent "delete the first note" deleted two notes. Address the child by its ordinal. Refs OliviaDB/oliviadb#352

## [0.5.4] - 2026-12-16

Not published as a whole: the core release, the engine crates, Maven Central and PyPI were not built (the macOS release runners were unavailable). Everything listed here ships in 0.5.5.

### Fixed

- Typed paths name a wildcard below the root with a pattern (`Customer.any().accounts().any().postings()`, generated; `oliviadb.dsl.Pattern`): `Customer.any()` is a `CustomerPattern`, which only `watch` and `watch_stream` take; `get`, `update` and `delete` (also in a transaction) of a pattern raise `TypeError` and a type checker refuses it, and a watch of the key `"*"` encoded as a literal (`%2A`) raises `ValueError` instead of delivering nothing. Needs code generated by the matching `oliviadb codegen`. Refs OliviaDB/oliviadb#311, OliviaDB/oliviadb#345
- `update_checked` clears an optional field its function sets to `None` (it was dropped from the diff and the transaction committed with only its guard), and refuses to set a required one to `None`; `check` refuses a `None` condition and `Cmp()` with no comparison (each used to send nothing: the transaction committed without its guard). Refs OliviaDB/oliviadb#338
- `update_checked` raises `RequestRefusedError` for a change to a key, a path or a child listing instead of dropping it. Refs OliviaDB/oliviadb#339
- An empty filtered page with a `next` is not the end: `list_all` and `list_pages` are tested to follow it, and the docstrings say `limit` is the nodes examined with `where` and a page size for `count`/`sum`/`min`/`max`. The `Page` redesign (items returned, opaque cursor) follows in 0.6.0. Refs OliviaDB/oliviadb#340
- Impossible dates, timestamps (hour 24, second 60) and decimals are not values of `c_date`, `c_ts` and `c_dec`; tests pin it (the standard `datetime` already refuses `2026-02-31`). Refs OliviaDB/oliviadb#341
- A required field given as `None` in an insert, a `put` or a transaction's `insert` raises `TypeError` instead of being left out of the body, and a hand-built `Patch` with a name that is no field raises `RequestRefusedError` instead of dropping it. Refs OliviaDB/oliviadb#350
- Every distribution has `Project-URL` entries for its change notes: `Changelog` (`oliviadb-dli`: the core's release notes, which carry the library's changes, and `Binding changes`: this file), `Source`, `Documentation` and `Issues`; the `oliviadb-dli` README says that the core's notes apply to the wheel's library. Refs OliviaDB/oliviadb#366
- `OliviaDbContainer` takes its host ports and a Docker container name (`ports=`, `port_range=`, `name=`); the docstring of `oliviadb.testing` no longer points at an `oliviadb.pytest_plugin` that the package does not ship, and shows the conftest fixture to write instead. Refs OliviaDB/oliviadb#119
- `db.lookup(...)` on an index that is not unique returns every hit, over HTTP, the native protocol and `aio`: it follows the server's `next` page by page (150 hits were 100: the cursor was dropped); a `next` that does not advance is a `DecodeError`. Refs OliviaDB/oliviadb#306
- A native change stream does not fail on the change of an erased data subject: the CHANGE frame has no node (the erased flag, then the node's path, type and key after `parent`, `native-protocol.md` 6.2), and `Change.to_json()` gives the HTTP record with `"erased": true`, no `before` or `after`; it raised "a change without a node" at the same frame at every resubscribe. Needs server 0.5.4 for the node identity: a server before 0.5.4 sends the frame without it, which 0.5.4 of this client did not decode (corrected in 0.5.5). Refs OliviaDB/oliviadb#308
- A typed tree read that the server cut (`each`, or the 1000 nodes of a tree) leaves `is_tree` false, so an empty child list of a cut tree is no longer read as "no children"; `get_cuts` returns the cut listings and where each goes on. Refs OliviaDB/oliviadb#266
- `load_ndjson` (also the container's and a fresh tenant's) and `insert_many` (also `AsyncDb`'s): a batch that the default `txn scope aggregate` refuses because it writes several aggregate records (403, nothing applied) is sent again as one transaction for each run of the same root, so a fixture or a bulk insert of several roots loads instead of failing whole. Refs OliviaDB/oliviadb#269
- `python -m oliviadb.schema MODULE` works (it answered "no Schema object SCHEMA" for every module). Refs OliviaDB/oliviadb#272
- `NativeClient`: a request waiting for a `max_streams` slot waits its turn (first come, first served) and ends with `UnavailableError` at the request timeout instead of waiting without limit, and a 503 `busy` answer (the request was not run) is sent again for up to 10 s (`busy_retry(seconds)`), writes included. Refs OliviaDB/oliviadb#296
- `AsyncNativeClient` (and the clients built on it): the wait for a `max_streams` slot ends with `UnavailableError` at the request timeout, and a 503 `busy` answer is sent again for up to 10 s (`busy_retry(seconds)`), writes included, as `NativeClient` does. Refs OliviaDB/oliviadb#296

## [0.5.2] - 2026-12-15

### Changed

- `sum`, `min` and `max` fold each page's value into one accumulator as the page arrives instead
  of keeping one value per page, so memory stays constant over a long listing; results, errors
  (including a `next` that does not advance) and text order are unchanged.
  Refs OliviaDB/oliviadb#233

## [0.5.1] - 2026-12-15

### Changed

- The version follows the OliviaDB 0.5.1 release; the client has no other change.

## [0.5.0] - 2026-12-14

### Breaking

- Generated `Patch` fields default to `UNSET` (exported from `oliviadb.dsl`) instead of `None`; passing `None`
  for a required field raises `ValueError` naming the field (`Patch(x=None)` clears only an `optional` field;
  an empty `Patch` raises `ValueError` instead of sending a no-op update). Migration: omit fields that are not
  being updated instead of passing `None`. Refs OliviaDB/oliviadb#110.
- A unique `lookup` returns `LookupHit[R] | None` (`path`, `record`, `root`) instead of `R | None`. Migration:
  read `hit.root` (or `hit.record`). Refs OliviaDB/oliviadb#150.
- `NativeClient.agg_erase_subject` takes `request_state` for second-admin confirmation (the first call answers
  202 with the `request_state` to send back). Migration: pass `None` first, then send the returned state after
  another admin confirms.
- Regenerate typed code with the 0.5.0 generator (`oliviadb codegen --lang python`).

### Added

- Typed listing aggregates `db.sum`, `db.min`, and `db.max` (and `AsyncDb` equivalents;
  `db.sum(Note.all(), Note.Fields.amount)`): `Field` and `SumField` handles generated per stored field the
  profile shows (`sum` only for integer `int` and exact `Decimal` fields, `None` when empty, pages combined at
  one `as_of` version). Refs OliviaDB/oliviadb#114.
- Asyncio native protocol and thread-free typed `AsyncDb` (Refs OliviaDB/oliviadb#105, #104):
  - `oliviadb.native_async.AsyncNativeClient`, `AsyncChanges`, and `ReconnectingAsyncNativeClient` (`.tcp(...)`,
    `.tls(...)`, `asyncio.sleep` back-off, `observe(...)`, `CANCEL` on task cancellation or stream close).
  - `oliviadb.aio.AsyncDb.native(client)`: every typed method (`get`, `list`, `insert`, `put`, `update`,
    `delete`, `lookup`, `search`, `get_many`, `count`, `insert_many`, `list_include`, `list_all`,
    `watch_stream`, `txn` with `Txn.get_async` / `update_checked_async`, and `run_txn` with `async def`) runs
    directly on the event loop without executor threads, cancelling in-flight server requests when the task is
    cancelled (`AsyncDb(blocking_db)` remains available for HTTP on worker threads).
- Observability, OpenTelemetry, logging, and lifecycle hooks (Refs OliviaDB/oliviadb#111):
  - `OliviaDbClient(traceparent=...)` callback, `new_traceparent()`, `oliviadb.otel_traceparent` reading the
    active `opentelemetry-api` context, `on_request(RequestEvent)` and `add_listener` / `remove_listener` across
    `OliviaDbClient`, `NativeClient`, `AsyncNativeClient`, and reconnecting clients, `RequestEvent.attempts`,
    `.outcome_unknown`, and `.path_template` / `path_template(path)`.
  - `OliviaDbClient(on_retry=fn)` / `add_retry_listener` (`RetryEvent`) and `add_reconnect_listener`
    (`ReconnectEvent`) on `ReconnectingNativeClient` and `ReconnectingAsyncNativeClient`.
  - `logging.getLogger("oliviadb")` (`oliviadb.LOG`): logs each completed request at `DEBUG` (`WARNING` on
    failure) with `record.oliviadb` when enabled (keep `DEBUG` logs restricted where record keys are sensitive).
- Schema constraints as `typing.Annotated` metadata (`oliviadb.constraints`: `MaxLen`, `MinLen`, `Ge`, `Le`
  using `annotated-types` when installed for Pydantic support, and `Digits`) and client-side write validation in
  `encode_fields` (`F.limit`, `check_limit`, raising `InvalidRequestError`). Refs OliviaDB/oliviadb#120.
- Optional fields: native protocol descriptor `presence` section (absent fields decode as `None`), `T | None`
  models, and `Patch(x=None)` clearing optional fields. Refs OliviaDB/oliviadb#148.
- Code-first schemas: `oliviadb.schema` (dataclasses with metadata) emits `.olv` text; `oliviadb-schema` and
  `python -m oliviadb.schema` write and plan it with `oliviadb schema plan`; `Schema.deploy_dev` provides opt-in
  (`OLIVIADB_DEV_AUTO_DEPLOY=1`) development-only deploy refusing incompatible changes.
- Typed queries beyond keys (`native-protocol.md` 4.5, 4.6): `Filterable`, typed `where` and `count` on `Db.list`
  and `Db.count`, and `Index.name_range(..)` with `lookup_page` and `lookup_count` (sync and `AsyncDb`). Refs
  OliviaDB/oliviadb#114.
- `db.get_many(paths, tree=, each=, as_of=)` (`POST /v1/aggregates:batchGet`, native `BATCH_GET`, returning
  `Batch` / `BatchItem`) and `db.list_include(Account.all(), lambda a: a.customer, Customer.of)` (`Included`:
  `page`, `targets`, `failed`, `get(ref)`, with generated `of(ref)`). Refs OliviaDB/oliviadb#116.
- `db.insert_many(coll, items, chunk=100, concurrency=1)` (and `AsyncDb.insert_many`): chunked inserts (one
  transaction per chunk) with per-node outcomes (`InsertedMany`, `ItemOutcome`). Refs OliviaDB/oliviadb#117.
- Paging and resumable backfills: `Db.list_all`, `db.next(page)` / `Page.following()` at one snapshot (Refs
  OliviaDB/oliviadb#104); `Db.list_pages(..., resume=token, snapshot=False)` and `examples/backfill.py` for
  unpinned resumable backfills (Refs OliviaDB/oliviadb#118).
- `oliviadb.testing.OliviaDbContainer` for tests (schema, keys, TLS, `restart_with`, `cli`). Refs
  OliviaDB/oliviadb#119.
- `OliviaDbContainer.fresh_tenant()` (a tenant of its own per test: a bearer JWT of the container's test issuer, no
  restart or new key) and an NDJSON fixture loader (`load_ndjson`, atomic batches through `POST /v1/txn`). Refs
  OliviaDB/oliviadb#119.
- `db.put(coll, new)` and `t.put`: upsert in one transaction gated by `Puttable`, with `Written.op` and
  `Written.ops` reporting `insert` or `update`. Refs OliviaDB/oliviadb#115.
- `json_default` for `json.dumps(model, default=json_default)` (models, pages, decimals, timestamps, enums,
  references, large integers; works out of the box with FastAPI and Flask). Refs OliviaDB/oliviadb#112.
- `Written.results_omitted` for committed writes whose native reply exceeded `max_frame`. Refs
  OliviaDB/oliviadb#171.
- Typed tree reads (`Db.get_cuts`, `Cut`, `cuts_of`, empty `after` continuation). Refs OliviaDB/oliviadb#15.
- Typed DSL parity and conformance: model `path` and `model.node()`, `CollPath.grant_limit` client-side check,
  `Txn.check`, `Txn.update_as` / `Txn.insert_bound`, `Bound.value_in(written)`, `Written.values`, and the
  specification's cross-language conformance cases (`conformance/value-text.json`). Refs OliviaDB/oliviadb#150.
- `ReconnectingNativeClient.tls(...)` next to `.tcp(...)`, exponential reconnect back-off (50 ms doubling to
  2 s) without holding the lock while connecting, and send timeouts (`SO_SNDTIMEO`) inherited from
  `connect_tcp` / `connect_tls`. Refs OliviaDB/oliviadb#106.
- Adapters: LangGraph `OliviaDBSaver` splits values/writes/checkpoints/metadata over 256 K characters into
  pieces and adds opt-in `single_writer=True` raising `ConcurrentRunError` on concurrent thread runs from the
  same checkpoint; CrewAI `OliviaDBStorage` enforces a consistent embedding length per memory (checking before
  moving records on update); documented separate installation of `crewai` and `openai-agents`. Refs
  OliviaDB/oliviadb#167.
- Python 3.13 added to the CI matrix.

### Changed

- `OliviaDbClient` reuses HTTP keep-alive connections (up to `pool_size = 8` idle per node via `http.client`,
  discarding connections idle over 30 s or closed by the server; proxied nodes continue to use `urllib`,
  redirects not followed). Refs OliviaDB/oliviadb#110, #152.
- `SchemaMismatchError` on a node read with older generated code names the node
  (`node Customer/C1/Account/A2: ...`), not only the type. Refs OliviaDB/oliviadb#85.
- Dependency updates: updated `setuptools` requirement in `adapters/mem0-compat` to permit `84.2.1`.

### Fixed

- `where` conditions passed as a `Ref`, `Cmp`, or enum member serialise correctly (previously `Ref`/`Cmp` raised
  `TypeError` and enums used their Python name instead of schema name). Refs OliviaDB/oliviadb#114.
- Oversized HTTP bodies refused with 413 raise `OliviaDbError` (status 413) instead of `OutcomeUnknownError`,
  reading the server response even after `EPIPE` or reset on multi-MiB bodies. Refs OliviaDB/oliviadb#175.
- `ReconnectingNativeClient` retries on a new connection whenever the server returns a retryable refusal
  (instead of waiting for the reader to observe EOF) and no longer retries non-retryable 503 writes when the
  server closes the connection.
- Native connection failures (handshake timeout, TLS failure, missing `oliviadb/1` ALPN) raise
  `NativeConnectError` (an `UnavailableError` / `OliviaDbError` subclass and still a `ConnectionError`). Refs
  OliviaDB/oliviadb#106, #110.
- `Changes.close()` wakes a blocked `next()` in another thread (`StopIteration`) instead of hanging;
  `NativeProtocolError` inherits from `OliviaDbError`; `events()` is typed as a generator and documents that it
  does not reconnect; module docs clarify masked text fields and empty child lists on non-tree reads. Refs
  OliviaDB/oliviadb#110, #153.
- Transactions are sealed when sent (`with db.txn()`, `run_txn`): operations added afterwards raise
  `TxnClosedError`. Refs OliviaDB/oliviadb#107.
- Native tree reads cut by `each` or tree limit no longer fail with protocol error P13 (`Rows.cuts` reads flag
  bit 5 and populates tree JSON `next`). Refs OliviaDB/oliviadb#15, #84.
- Code generated before an enum was widened reads known members and raises `SchemaMismatchError` (naming node,
  field, member, and layout) only on nodes holding a new member. Refs OliviaDB/oliviadb#85.
- `NativeClient.connect_tcp`, `connect_tls`, and `ReconnectingNativeClient.tcp` enforce a connect/handshake
  timeout (default `CONNECT_TIMEOUT`, 30 s) so silent nodes fail over instead of hanging. Refs
  OliviaDB/oliviadb#106, #159.
- `NativeClient` honours `max_frame` (local 413 without closing the shared connection) and `max_streams` (queues
  in-flight requests instead of receiving 429) from `READY`. Refs OliviaDB/oliviadb#175, #176.
- `OliviaDbClient` retries unfinished requests for `retry_for` seconds (default 15) as well as `retries` rounds,
  whichever ends later, to cover failovers. Refs OliviaDB/oliviadb#158.

## [0.4.0] - 2026-12-10

### Breaking

- A JSON frame of the native protocol with an error status raises like an ERROR frame instead of returning `(status, body)`.
- A native request on an ended connection raises `UnavailableError` (not sent: nothing was applied). Failures are `OliviaDbError` subclasses.
- A write that was sent and got no answer raises `OutcomeUnknownError` and is not sent to another node.

### Changed

- Failures are `OliviaDbError` subclasses (`NotFoundError`, `ConflictError`, `PreconditionFailedError`, `ForbiddenError`, `InvalidRequestError`, `UnavailableError`, `OutcomeUnknownError`) with the problem's members `index`, `existing`, `grant`, `limit`, `field`, `target`. Transport failures of `OliviaDbClient` and `NativeClient` are these errors, not `OSError` (the `OSError` is their `__cause__`) (OliviaDB/oliviadb#39).
- `OliviaDbClient` no longer sends a write to the next node after it was sent and got no answer: it raises `OutcomeUnknownError`. Reads and `remember` with a `step_id` (sent with an `Idempotency-Key`) still are.
- A JSON frame of the native protocol with an error status raises like an ERROR frame instead of returning `(status, body)`.

### Added

- `NativeClient.timeout(seconds)` (30 s default): a request that gets no answer raises instead of waiting for ever.
- `ReconnectingNativeClient`: a native connection that connects again after a restart or failover (OliviaDB/oliviadb#51).
- `OliviaDbClient.close()` and `with`.
- Proposals (core `docs/proposals.md`): submit, list, inspect, approve, reject and withdraw an agent's proposed change set (`proposal_submit`, `proposals`, `proposal`... in the native protocol client, route `0x08`).

## [0.3.0] - 2026-12-09

### Changed

- The bundled `liboliviadb_dli` library is now licensed under Apache-2.0, like the Python SDK.

## [0.2.3] - 2026-12-07

Version alignment with OliviaDB 0.2.3. No client API changes.

## [0.2.2] - 2026-12-06

Version alignment with OliviaDB 0.2.2. No client API changes.

## [0.2.1] - 2026-12-06

Version alignment with OliviaDB 0.2.1. No client API changes.

## [0.2.0] - 2026-12-06

### Added
- Agent state read whole through the server's cursors (spec `server-limits.md` 9):
  `iter_state_list`, `iter_state_namespaces`, `iter_state_search` follow each page's `next`;
  `state_list_page`, `state_namespaces_page`, `state_search_page` return one page with it;
  `state_namespaces` and `state_search` take `after`. Every adapter that lists or searches
  (llamaindex, langgraph, crewai, google-adk, agent-framework, openai-agents) reads through
  them: those that asked for 100 000 namespaces or items at once (refused with 422 by servers
  with the page limits) or for more than 1000 hits (a LangGraph search, a CrewAI search, an
  OpenAI Agents session's latest items) now read any number.
- `oliviadb-dli`: `Program.call_layout(pcb, layout, variant=-1)`, a call site's layout with
  its source text (C ABI 16, `oliviadb_call_layout`), in process and through a DL/I server.
- `oliviadb-dli`: `System.register_olvhash1(module="*")`, OliviaDB's own randomizing module for
  HDAM and PHDAM databases whose `RMNAME=` module is not registered (the library refuses them
  otherwise, from C ABI 15).
- `NativeClient.keepalive(seconds)` and `closed`: a quiet connection sends PING every 60 s
  (`oliviadb.native.KEEPALIVE`), as spec `native-protocol.md` section 3 asks of clients, so
  that the server's `idle_timeout` (300 s by default) does not close a shared connection.
- Threads and lifecycle of every object (`OliviaDbClient`, `NativeClient`, `Db` and its
  `Txn`, `Changes`, `oliviadb_dli` `System` and `Program`), in the README and the docstrings.

### Changed
- The adapters require `oliviadb>=0.2.0` (they read through the cursors).
- `oliviadb-google-adk` and `oliviadb-openai-agents` are published on PyPI (their trusted
  publishers are registered); their READMEs say `pip install` again.
- This release works with OliviaDB server and native library 0.2.0 (C ABI 16); `call_layout`
  needs C ABI 16 and `register_olvhash1` 15, and an older library is refused with an error
  naming the version.

### Fixed
- A `NativeClient` nobody held any more stayed connected (its reader thread held it): it is now
  closed when it is garbage-collected.
- A request whose frame could not be sent left its stream registered on the connection.
- `close()` told requests in flight "the server closed the connection"; they now say "closed
  by the client".
- `oliviadb-agent-framework`: requires opentelemetry-api below 1.46 (agent-framework-core
  1.26, its newest release, calls `get_logger` in the form 1.46 dropped, so importing
  `agent_framework` failed with a TypeError) and Python 3.11 or later (as agent-framework-core
  does); its tests run on hashed pins (`requirements-test.txt`, installed with
  `--require-hashes` by `adapters/run_tests.py`).

### Security
- TLS: the client's context verifies as `ssl.create_default_context` does and sets a minimum
  of TLS 1.2 whatever the platform allows (CodeQL `py/insecure-protocol`).
- Native client: the DESCRIBE and ROWS decoders are fuzzed with Hypothesis (a nightly
  workflow). Found and fixed: a date outside `datetime`'s years raised `OverflowError` (dates
  are now computed with the civil-from-days algorithm), a node deeper than its parent allows
  raised `IndexError`, overlapping fixed strings were read from the wrong end; each is now a
  protocol error or a correctly formatted date.
- The build tools' requirements are pinned by hash and installed with `--require-hashes`;
  `SECURITY.md` names the private reporting link, response times and supported versions.

## [0.1.3] - 2026-12-04

No changes; released in lockstep with the Java client fix.

## [0.1.2] - 2026-12-04

### Added
- `oliviadb.dsl` reads a node written with an older layout of its type by field number
  (`adapt`, the table's `numbered`): the writer layout's fields from the native descriptor
  (`NativeClient.layout_fields`) or `GET /v1/layouts/{id}`; `SchemaMismatchError` only for a
  field whose type conflicts, naming it and both types.
- `oliviadb.dsl`: the runtime of typed models and queries (`oliviadb codegen --lang python`, the
  specification's `sdk-dsl.md`): `Db` over `OliviaDbClient` or `NativeClient`, `get`, `list`,
  `lookup`, `search`, `insert`, `update`, `delete`, transactions (`with db.txn()`, and
  `run_txn` with `update_checked` and retries on 412), `get_untyped` and `list_untyped`; `Ref`,
  `Path`, `Twin`, the grant classes; `SchemaMismatchError` for a node written with a layout the
  generated code does not know.
- `oliviadb.dsl` watch: `db.watch(*paths, from_=, limit=)` (a batch over HTTP) and
  `db.watch_stream(*paths, from_=)` (the native protocol's stream), each change's sides decoded
  into the models of the watched type and the types under it; `Written.path`.
- `OliviaDbClient.request`: any route of the network API, with the client's retries and failover.

### Fixed
- The READMEs of `oliviadb-google-adk` and `oliviadb-openai-agents` said `pip install`, but
  neither is on PyPI: they install the wheel of the GitHub Release. `tools/check_install_docs.py`
  (in `check.sh`) fails on a README that pip-installs a project the release does not publish.

## [0.1.1] - 2026-12-04

### Added
- `oliviadb-dli` client mode (C ABI 14, OliviaDB 0.1.1): `Library.connect`, `System.is_remote`,
  `System.outcome`, `LostError`: a program's calls run in an `oliviadb-server` that holds the
  store, beside other programs. Libraries of C ABI 13 still load.
- A README for the client and each adapter, shown as the project description on PyPI.

### Changed
- The test server's certificates are end-entity certificates.

## [0.1.0] - 2026-12-03

### Added
- `oliviadb-dli`: DL/I calls from Python on OliviaDB's DL/I library (ctypes; C ABI 13 or later):
  open a store, import DBD and PSB source, schedule a program, calls with I/O areas and SSAs
  (`Ssa`), PCB masks (`Pcb`), sync point, backout, terminate. Wheels for Linux x86_64/aarch64 and
  macOS arm64/x86_64 carry `liboliviadb_dli` (AGPL-3.0-only or commercial), so a wheel is
  `Apache-2.0 AND (AGPL-3.0-only OR LicenseRef-OliviaDB-Commercial)`; the Python code is Apache-2.0.
- `oliviadb.native`: the native protocol (reads in rows, writes acknowledged in JSON); over TLS with
  `connect_tls` (the platform's roots or a CA file, the server name checked, ALPN `oliviadb/1` required).
- `oliviadb`: the client of OliviaDB's network API (agent memory, paths, agent state,
  change streams; failover over a list of nodes), typed (`py.typed`, checked with
  `mypy --strict`).
- Adapters: LangGraph (checkpointer and store), LlamaIndex, CrewAI, Google ADK, OpenAI
  Agents, Microsoft Agent Framework; compatibility tests of the Mem0-compatible API.

### Changed
- Python 3.10 or newer (3.9 is past its end of life).
