<!-- SPDX-License-Identifier: Apache-2.0 -->
<p align="center"><img src="docs/assets/logo.png" alt="OliviaDB" width="200"></p>

<h1 align="center">OliviaDB for Python</h1>

<p align="center">
  <a href="https://github.com/OliviaDB/oliviadb-python/actions/workflows/ci.yml"><img alt="CI" src="https://github.com/OliviaDB/oliviadb-python/actions/workflows/ci.yml/badge.svg"></a>
  <a href="https://github.com/OliviaDB/oliviadb-python/releases"><img alt="Release" src="https://img.shields.io/github/v/release/OliviaDB/oliviadb-python?include_prereleases&sort=semver"></a>
  <a href="LICENSE"><img alt="Licence: Apache-2.0" src="https://img.shields.io/badge/licence-Apache--2.0-blue"></a>
  <a href="https://docs.olivia-db.com/"><img alt="Docs" src="https://img.shields.io/badge/docs-docs.olivia--db.com-informational"></a>
  <img alt="Python 3.10+" src="https://img.shields.io/badge/python-3.10%2B-orange">
</p>

<p align="center">
  <a href="https://olivia-db.com/">Website</a> ·
  <a href="https://docs.olivia-db.com/">Docs</a> ·
  <a href="CHANGELOG.md">Changelog</a> ·
  <a href="SECURITY.md">Security</a> ·
  <a href="CONTRIBUTING.md">Contributing</a>
</p>

The Python client of OliviaDB's network API and the adapters that connect agent frameworks
to OliviaDB's agent memory. Apache-2.0 (`LICENSE`).

## Quick start

A server from the core image, its generated API key and certificate, and the client
(standard library only) from PyPI:

```sh
docker run -d --name oliviadb -p 8443:8443 -v oliviadb-data:/data ghcr.io/oliviadb/oliviadb:0.4.0
until curl -fsk https://localhost:8443/readyz; do sleep 1; done
docker cp oliviadb:/data/tls/server.pem oliviadb-ca.pem
export OLIVIADB_API_KEY=$(docker exec oliviadb cat /data/api-key)
python3 -m venv .venv && . .venv/bin/activate
pip install oliviadb
```

```python
import os

from oliviadb import OliviaDbClient

db = OliviaDbClient("https://localhost:8443", api_key=os.environ["OLIVIADB_API_KEY"], ca_file="oliviadb-ca.pem")
db.remember(
    thread="t1",
    step_id="ann-1",
    text="Ann works at Acme.",
    facts=[{"entity": "Ann", "attr": "employer", "value": "Acme"}],
)
print(db.recall("Where does Ann work?", budget=300)["text"])  # the memory pack, Ann's fact first
print(db.path("ENTITY=Ann")["facts"][0]["value"])  # Acme
```

`OliviaDbClient([url_a, url_b], ...)` takes every node of a high-availability pair and
follows the primary. Errors are `OliviaDbError` (an RFC 9457 problem document); retryable
ones are retried as the network API defines.

## Native protocol

`oliviadb.native` speaks OliviaDB's native protocol: one long-lived connection (TCP, TLS or a
Unix socket) carrying many requests at once, from several threads. Reads come back in rows
(each node's key and value bytes, decoded only when a field is read); writes are acknowledged
in JSON (the HTTP route's status and answer); agent memory and state stay on HTTP
(`OliviaDbClient`).

```python
from oliviadb.native import NativeClient

# TLS (the image's native port, OLIVIADB_NATIVE=1); ca_file for its self-signed certificate.
with NativeClient.connect_tls("localhost", 7655, "token", api_key, ca_file="oliviadb-ca.pem") as db:
    for n in db.get("Shelf/s1", {"tree": "true"}).nodes():
        print(n.desc.type_name, n.str(n.desc.field("label")))
```

## Threads and lifecycle

| Object | Share across threads? | How many | Closing, reconnecting |
|---|---|---|---|
| `OliviaDbClient` (HTTP) | yes | one per process | `close()` or `with` ends the client (one HTTPS connection per request, nothing else to close); the next request after a server restart connects again; with several nodes it fails over |
| `NativeClient` | yes: each request travels on its own stream and gets its own answer | one per process (per server); a few when many threads issue small reads in a tight loop | `close()` or `with` (a client nobody holds is closed when collected); a PING every 60 s keeps it open through quiet periods (`keepalive(seconds)`); one that ended is not reconnected by `NativeClient` (requests raise `UnavailableError`, `closed` is true); `ReconnectingNativeClient` connects again by itself, trying the nodes in order (`ReconnectingNativeClient.tcp(["db1:7000", "db2:7000"], "token", key)`): it sends again a request that never left and a read, never a write that was sent (`OutcomeUnknownError`: read before you write again); a request waits 30 s (`timeout(seconds)`) |
| `Db` (typed) | yes | one per process, over one of the two clients | its client's |
| the `Txn` of `Db.txn` | no: one function call collects it and it is sent when the function returns | one per transaction | sent with the transaction |
| `Changes`, `watch_stream` | one thread reads it | one per watch | `close()` cancels it |
| `oliviadb_dli.System` | yes | one per store or DL/I server | `close()` or `with`, after its programs ended |
| `oliviadb_dli.Program` | no: one thread at a time | one per thread or unit of work | `terminate()` commits, `abort()` backs out |

Calls block the calling thread; from asyncio run them with `asyncio.to_thread`. Do not pool
clients. `oliviadb-client/tests/test_concurrency.py` runs transactions and reads from many
threads on one client of each kind and checks that every answer is its own request's.

## Typed models and queries

`oliviadb.dsl` is the runtime of the package `oliviadb codegen --lang python` generates from a
schema (the specification's `sdk-dsl.md`): the schema's types as frozen dataclasses, paths built
from keys, and operations that take them, over HTTP or the native protocol. An operation the
profile does not grant is rejected by mypy.

```python
from decimal import Decimal
from oliviadb import OliviaDbClient
from bank import Account, Customer, Db, Index  # oliviadb codegen bank.olv --lang python --out .

db = Db(OliviaDbClient(url, api_key=key))  # or a NativeClient
c = db.get(Customer.key("42"), tree=True)
with db.txn() as t:
    t.update(Customer.key("42").account("1001"), Account.Patch(add_balance=Decimal("-10.00")))
    t.update(Customer.key("42").account("1002"), Account.Patch(add_balance=Decimal("10.00")))
owner = db.lookup(Index.card_by_pan("5500000000000004"))  # Customer | None
```

## What is here

| Directory | What |
|---|---|
| `oliviadb-client/` | distribution `oliviadb`, `import oliviadb` (`oliviadb.OliviaDbClient`): memory (remember, recall, feedback), paths, agent state, native aggregates, change streams; a list of node URLs with failover to the primary |
| `oliviadb-dli/` | distribution `oliviadb-dli`, `import oliviadb_dli`: DL/I calls on OliviaDB's DL/I library (schedule a PSB, GU/GN/ISRT/REPL/DLET with SSAs, PCB masks). Its wheels carry `liboliviadb_dli`; wheel and library are Apache-2.0 ([its README](oliviadb-dli/README.md)) |
| `adapters/` | LangGraph, LlamaIndex, CrewAI, Google ADK, OpenAI Agents, Microsoft Agent Framework, a Mem0-compatible API; `bench/paths.py` compares the adapter paths with the direct API |
| `docs/adapters.md` | what each adapter maps and how it was measured |

The contract is the network API of the specification repository (`oliviadb-spec`,
`oliviadb-api.openapi.json`); `COMPATIBILITY.md` there lists which server versions each
release of this client works with.

## Checks

`./check.sh` runs ruff (lint and format), mypy (`--strict` on the client), the client's
tests and every adapter's tests against a live server (`tools/test-server.sh`):

* `OLIVIADB_SERVER_URL` with `OLIVIADB_API_KEY` (and `OLIVIADB_ADMIN_KEY`): a server you run;
* `OLIVIADB_IMAGE=<image>`: a Docker image of OliviaDB, given a certificate made by the script;
* otherwise `OLIVIADB_CORE` (default `../oliviadb`, a clone beside this repository): `oliviadb-server` is built
  from the core repository with cargo.

The DL/I binding's tests run on a wheel built here around `liboliviadb_dli` (`tools/dli-lib.sh`:
`OLIVIADB_DLI_LIB`, else built from `OLIVIADB_CORE`, else the core's GitHub Release).

Adapters get one virtual environment each under `.venvs` (`OLIVIADB_VENVS`), with their
pinned framework versions; frameworks that need another Python are installed with `uv`.

## Licence

Apache-2.0 (`LICENSE`, `NOTICE`). The OliviaDB core is Apache-2.0 too; OliviaDB Enterprise is a
separate commercial product. The Apache License does not give rights to the name or the logo
"OliviaDB" (its section 6): see `TRADEMARKS.md` of the core repository.
