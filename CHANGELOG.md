# Changelog

Notable changes of the distributions of this repository (`oliviadb` and the
`oliviadb-*` framework adapters), in the format of
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/); versions follow
[Semantic Versioning](https://semver.org/) (`oliviadb-spec` `COMPATIBILITY.md` maps them to
server releases).

## [Unreleased]

### Fixed

- `ReconnectingNativeClient` sent a write again when the server refused it (503, `retryable` false)
  and then closed the connection. It now sends again only what the client itself reports as not
  sent, or a refusal the server marks `retryable`.

### Changed

- `NativeClient.agg_erase_subject` takes `request_state`: erasing a data subject needs another
  admin principal's confirmation (the first call answers 202 with the state to send back).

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
