# Changelog

Notable changes of the distributions of this repository (`oliviadb` and the
`oliviadb-*` framework adapters), in the format of
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/); versions follow
[Semantic Versioning](https://semver.org/) (`oliviadb-spec` `COMPATIBILITY.md` maps them to
server releases).

## [Unreleased]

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
