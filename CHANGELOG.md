# Changelog

Notable changes of the distributions of this repository (`oliviadb` and the
`oliviadb-*` framework adapters), in the format of
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/); versions follow
[Semantic Versioning](https://semver.org/) (`oliviadb-spec` `COMPATIBILITY.md` maps them to
server releases).

## [Unreleased]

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
