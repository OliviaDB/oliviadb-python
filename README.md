<!-- SPDX-License-Identifier: Apache-2.0 -->
<p align="center"><img src="docs/assets/logo.png" alt="OliviaDB" width="200"></p>

<h1 align="center">OliviaDB for Python</h1>

<p align="center">
  <a href="https://github.com/OliviaDB/oliviadb-python/actions/workflows/ci.yml"><img alt="CI" src="https://github.com/OliviaDB/oliviadb-python/actions/workflows/ci.yml/badge.svg"></a>
  <a href="https://github.com/OliviaDB/oliviadb-python/releases"><img alt="Release" src="https://img.shields.io/github/v/release/OliviaDB/oliviadb-python?include_prereleases&sort=semver"></a>
  <a href="LICENSE"><img alt="Licence: Apache-2.0" src="https://img.shields.io/badge/licence-Apache--2.0-blue"></a>
  <a href="https://api.reuse.software/info/github.com/OliviaDB/oliviadb-python"><img alt="REUSE status" src="https://api.reuse.software/badge/github.com/OliviaDB/oliviadb-python"></a>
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

[OliviaDB](https://olivia-db.com) is the next-generation database for the agentic enterprise, where business
applications and AI agents operate on the same transactional data. This is its Python client: your own classes
as business records, ACID transactions, queries, history and change streams, together with memory and
state for AI agents and adapters for the agent frameworks. Apache-2.0 (`LICENSE`).

## Quick start

You write two classes and a program that saves an account, withdraws money in a transaction and is
refused when the balance would go below zero. You need Python 3.10 or later and Docker.

```sh
python3 -m venv .venv && . .venv/bin/activate
pip install "oliviadb>=0.7.1"
```

`bank.py`. An aggregate is a root object with its key; a child belongs to one parent and is stored with
it. `funds` is a condition the server checks on every write that asks for it. The profile says what the
program may do.

```python
from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal

from oliviadb import schema as olv
from oliviadb.model import Children, Refusal


class InsufficientFunds(Exception):
    """What the condition `funds` raises when it refuses a write."""

    def __init__(self, refusal: Refusal) -> None:
        super().__init__("insufficient funds")


@olv.aggregate()
@dataclass
class Account:
    number: str = olv.key("string(12)")
    owner: str = olv.field("string(80)")
    balance: Decimal = olv.field("decimal(12,2)")
    postings: Children[Posting] = olv.children()

    funds = olv.condition("funds", "after balance >= 0", raises=InsufficientFunds)


@olv.child(Account, unique=True)
@dataclass
class Posting:
    ref: str = olv.key("string(36)")
    amount: Decimal = olv.field("decimal(12,2)")


SCHEMA = olv.Schema(
    "bank",
    1,
    Account,
    Posting,
    profiles=[
        olv.Profile(
            "app",
            ["get Account/{id}/**", "insert Account", "update Account/{id}", "insert Account/{id}/Posting"],
            service="dev",
            settings=["consistency strong", "idempotency keep 1d"],
        )
    ],
)
```

`app.py`:

```python
import os
from decimal import Decimal

from bank import SCHEMA, Account, InsufficientFunds, Posting
from oliviadb import OliviaDbClient
from oliviadb.model import EntityDb, Tx

client = OliviaDbClient("https://localhost:8443", api_key=os.environ["OLIVIADB_API_KEY"], ca_file="server.pem")
db = EntityDb.open(client, SCHEMA)  # fails here if the classes and the server's schema differ
accounts = db.repository(Account)
ann = db.ref(Account, "A-1")  # an address: nothing is read yet

db.insert(Account("A-1", "Ann", Decimal("100.00")))

account = accounts.get(ann)
account.owner = "Ann Baker"
db.save(account)  # refused if somebody else changed the account since it was read


def withdraw(tx: Tx, amount: Decimal, ref: str) -> None:
    tx.increment(ann, lambda a: a.balance, -amount)
    tx.require(ann, lambda a: a.funds)  # balance >= 0 after the transaction, or nothing is written
    tx.insert_under(ann, Posting(ref, -amount))


db.run_txn(lambda tx: withdraw(tx, Decimal("30.00"), "p-1"))
try:
    db.run_txn(lambda tx: withdraw(tx, Decimal("500.00"), "p-2"))
except InsufficientFunds as refused:
    print("refused:", refused)

account = accounts.get(ann, fetch=lambda a: [a.postings])
print(account.owner, account.balance, [(p.ref, str(p.amount)) for p in account.postings])
```

Write the schema from the classes, start a server that has it (with a new key for the principal `dev`),
take the certificate it made and run the program. `docker rm -f oliviadb` removes the server with its data.

```sh
python3 -m oliviadb.schema bank:SCHEMA --out schema.olv
export OLIVIADB_API_KEY=$(openssl rand -hex 24)
docker run -d --name oliviadb -p 127.0.0.1:8443:8443 \
  -e OLIVIADB_API_KEY -e OLIVIADB_PRINCIPAL=dev -e OLIVIADB_DEMO=0 \
  -e OLIVIADB_SCHEMA=/schema.olv -v "$PWD/schema.olv:/schema.olv:ro" \
  ghcr.io/oliviadb/oliviadb:0.7.1
until docker cp oliviadb:/data/tls/server.pem server.pem 2>/dev/null &&
  curl -fs --cacert server.pem -o /dev/null https://localhost:8443/readyz; do sleep 0.5; done
python3 app.py
```

It prints:

```text
refused: insufficient funds
Ann Baker 70.00 [('p-1', '-30.00')]
```

The classes of your model go over HTTPS (`OliviaDbClient`).
[Ten minutes to a first object](https://docs.olivia-db.com/latest/sdk2/python/start/) explains every
step and shows the server without Docker (`oliviadb dev`).

## Memory and state for agents

The same server and client keep what an agent learns, beside the business data. It needs no schema;
this program uses the key and the certificate of the server above (or of any server).

```python
import os

from oliviadb import OliviaDbClient

db = OliviaDbClient("https://localhost:8443", api_key=os.environ["OLIVIADB_API_KEY"], ca_file="server.pem")
db.remember(
    thread="t1",
    step_id="ann-1",
    text="Ann works at Acme.",
    facts=[{"entity": "Ann", "attr": "employer", "value": "Acme"}],
)
print(db.recall("Where does Ann work?", budget=300)["text"])  # the memory pack, Ann's fact first
print(db.path("ENTITY=Ann")["facts"][0]["value"])  # Acme
```

## Failures, retries and certificates

`OliviaDbClient([url_a, url_b], ...)` takes every node of a high-availability pair and
follows the primary. Errors are `OliviaDbError` (an RFC 9457 problem document); retryable
ones are retried. Give `ca_file` the certificate of a server that signed its own.

## Native protocol

`oliviadb.native` speaks OliviaDB's native protocol: one long-lived connection (TCP, TLS or a
Unix socket) carrying many requests at once, from several threads. Reads come back in rows
(each node's key and value bytes, decoded only when a field is read); writes are acknowledged
in JSON (the HTTP route's status and answer); agent memory and state stay on HTTP
(`OliviaDbClient`).

```python
from oliviadb.native import NativeClient

# Requires a server started with OLIVIADB_NATIVE=1, -p 7655:7655, and a schema declaring Shelf
# (for example, tools/sdk.olv). Pass ca_file for the image's self-signed certificate.
with NativeClient.connect_tls("localhost", 7655, "token", api_key, ca_file="oliviadb-ca.pem") as db:
    for n in db.get("Shelf/s1", {"tree": "true"}).nodes():
        print(n.desc.type_name, n.str(n.desc.field("label")))
```

## Threads and lifecycle

| Object | Share across threads? | How many | Closing, reconnecting |
|---|---|---|---|
| `OliviaDbClient` (HTTP) | yes | one per process | `close()` or `with` ends the client and closes its idle connections; it keeps up to 8 per node alive (HTTP keep-alive, `pool_size`; 0: a connection per request; a node reached through the environment's proxy uses `urllib`, one connection per request), so a request does not pay a TCP and TLS handshake; the next request after a server restart connects again; with several nodes it fails over; a write that was sent and got no answer is sent again only under an idempotency key (else `OutcomeUnknownError`) |
| `NativeClient` | yes: each request travels on its own stream and gets its own answer | one per process (per server); a few when many threads issue small reads in a tight loop | `close()` or `with` (a client nobody holds is closed when collected); a PING every 60 s keeps it open through quiet periods (`keepalive(seconds)`); one that ended is not reconnected by `NativeClient` (requests raise `UnavailableError`, `closed` is true); `ReconnectingNativeClient` connects again by itself, trying the nodes in order (`ReconnectingNativeClient.tcp(["db1:7000", "db2:7000"], "token", key)`): it sends again a request that never left and a read, never a write that was sent without an idempotency key (`OutcomeUnknownError`: read before you write again); a request waits 30 s (`timeout(seconds)`) |
| `Db` (typed) | yes | one per process, over one of the two clients | its client's |
| the `Txn` of `Db.txn` | no: one function call collects it and it is sent when the function returns | one per transaction | sent with the transaction |
| `Changes`, `watch_stream` | one thread reads it | one per watch | `close()` cancels it, from any thread, and wakes a `next()` that is waiting |
| `oliviadb_dli.System` | yes | one per store or DL/I server | `close()` or `with`, after its programs ended |
| `oliviadb_dli.Program` | no: one thread at a time | one per thread or unit of work | `terminate()` commits, `abort()` backs out |

Calls block the calling thread; from asyncio use `AsyncNativeClient` and `AsyncDb.native(client)` (below): typed calls are coroutines on the loop, no thread per call. Do not pool
clients. `oliviadb-client/tests/test_concurrency.py` runs transactions and reads from many
threads on one client of each kind and checks that every answer is its own request's.

## asyncio: `AsyncNativeClient`

The native protocol on `asyncio.open_connection`: one reader task, every request a coroutine on the
one connection, no worker thread.

```python
from oliviadb.native_async import AsyncNativeClient

async with await AsyncNativeClient.connect_tls("localhost", 7655, "token", api_key, ca_file="oliviadb-ca.pem") as db:
    rows = await db.get("Shelf/s1", {"tree": "true"})  # the same Rows as NativeClient
    async with db.changes(["Shelf/*"], "now") as changes:  # cancelled on the server when left
        async for change in changes:
            print(change.to_json())
```

* **Cancellation.** A task cancelled while it waits for a request (`asyncio.timeout`, `Task.cancel`)
  sends CANCEL for the request's stream, so the server stops the work. A write cancelled after it
  was sent may have been applied: read before you write again.
* **Limits.** `connect_tcp(..., timeout=30)` bounds the connection and the handshake and each later
  write; a write that does not finish closes the connection. A request waits 30 s (`timeout(seconds)`).
* **Reconnecting.** `ReconnectingAsyncNativeClient.tcp(["host:7655", ...], "token", key)` (or `.tls`)
  connects again by itself with the blocking client's rules: a request that never left and a read are
  sent again on a new connection, a write that was sent and got no answer is `OutcomeUnknownError`
  and is not sent again; back-off 50 ms doubling to 2 s (`asyncio.sleep`).
* **Tracing.** `db.observe(on_request=..., traceparent=...)` as `NativeClient.observe`: a `RequestEvent`
  for each request, the `traceparent` parameter sent with it.
* **The typed `Db`.** `AsyncDb.native(db)` (or `AsyncDb(db)`) takes the typed requests over this
  connection: the transport work is on the loop, and cancelling the task that awaits a call
  sends CANCEL for the requests of that call. (The typed builders are blocking code, so each call
  still occupies a worker thread while it waits.)

> **Ask your agent:** "Find the `asyncio.to_thread(client.get, ...)` calls in my service and move them to `AsyncNativeClient`."

## Your classes as the model

Read and write objects of your own classes, with no generated code. Guides: [ten minutes to a first object](https://docs.olivia-db.com/latest/sdk2/python/start/), and FastAPI, Django and Flask, on [the model's pages](https://docs.olivia-db.com/latest/sdk2/).

## Typed models and queries

`oliviadb codegen --lang python --api 2` writes one module from a schema and a profile: a read
class, a draft, a patch, a condition and a key for each node type, used with `oliviadb.v2.Db` over
HTTP or the native protocol. A write takes only the keys the profile grants it on, so mypy rejects
an operation the profile does not grant.

```python
from decimal import Decimal

from oliviadb import OliviaDbClient
from oliviadb.v2 import Db, Txn

# oliviadb codegen bank.olv --lang python --profile app --api 2 --out .
from bank_app_v2 import AccountKey, AccountPatch, CustomerKey, CustomerSubtree, find_account_by_number

db = Db(OliviaDbClient(url, api_key=key))  # or a NativeClient
customer = CustomerKey(id="42")
tree = db.get_tree(CustomerSubtree, customer).value  # the customer and everything under it


def move(t: Txn) -> None:
    t.update(AccountPatch(add_balance=Decimal("-10.00")), customer, AccountKey(number="1001"))
    t.update(AccountPatch(add_balance=Decimal("10.00")), customer, AccountKey(number="1002"))


db.run_txn(move)
hits = db.find(find_account_by_number("1001")).hits  # hits[0].root is the Customer
```

### Transactions, conditions and errors: what to know

- `db.run_txn(f)` runs `f` again on a 412 for a version `f` read with `t.read`, so `f` **may run
  several times** (`t.attempt` is the number of the run, from 1; `retries=` sets how often): do not
  send mail, write files or count metrics inside it. `db.transaction(f)` runs `f` once. `t.read`
  makes the commit depend on the node; `t.peek` is a plain read.
- Conditions stated in the write (a 0.6 server): `update` takes `where=`, `after=`, `if_version=` and
  `returning=`; a condition is made with `oliviadb.v2.cond`, with a name the refusal repeats:
  `db.update(patch, customer, account, after=[cond(AccountCond(balance=Cmp(ge=Decimal("0.00"))), "funds")])`.
  A refusal is a subclass of the error its
  status gave: `ConditionFailedError`, `StaleRecordError`, `DuplicateKeyError`,
  `UniqueViolationError`, `ReferencedError`, `IdempotencyConflictError`, `NotYetVisibleError`,
  `GoneError`; `IntegrityError` is the base of the ones about the data. `run_txn` does not run `f`
  again after a `ConditionFailedError`.
- `oliviadb.v2.AsyncDb` is the same surface for `asyncio`.

Listings, totals, includes and watching: [typed clients](https://docs.olivia-db.com/latest/typed-clients/).

A change stream waits for the server's acknowledgement: `NativeClient.changes`, `AsyncNativeClient.changes` and `OliviaDbClient.change_stream` return after it, and the stream of the typed `db.changes(..)` (also `AsyncDb`) has `start_position` and `start_confirmed`. Against a server older than 0.6.0 the start is unconfirmed (no position, `start_confirmed` false) and the stream behaves as before; the [typed clients page](https://docs.olivia-db.com/latest/typed-clients/) has the same for the four clients.

A listing takes `.descending()` and `.from_(..)`; `db.group_by(..)` counts (and, with `sum=`, adds exactly) per value of one to four fields in one read. A server certificate the client does not trust is reported as a request that did not reach the server, and is not retried. Request bodies carry non-ASCII text as UTF-8, not as `\uXXXX` escapes.

## What is here

| Directory | What |
|---|---|
| `oliviadb-client/` | distribution `oliviadb`, `import oliviadb` (`oliviadb.OliviaDbClient`): memory (remember, recall, feedback), paths, agent state, native aggregates, change streams; a list of node URLs with failover to the primary |
| `oliviadb-embedded/` | distribution `oliviadb-embedded`: the wheels carry `liboliviadb_embedded_ffi`, which `oliviadb.embedded` (`Embedded`, `EmbeddedClient`) loads: the aggregate engine in the process for tests and tools, no server; `pip install "oliviadb[embedded]"` ([its README](oliviadb-embedded/README.md)) |
| `oliviadb-dli/` | distribution `oliviadb-dli`, `import oliviadb_dli`: DL/I calls on OliviaDB's DL/I library (schedule a PSB, GU/GN/ISRT/REPL/DLET with SSAs, PCB masks). Its wheels carry `liboliviadb_dli`; wheel and library are Apache-2.0 ([its README](oliviadb-dli/README.md)) |
| `adapters/` | LangChain (`langchain-oliviadb`), LangGraph, LlamaIndex, CrewAI, Google ADK, OpenAI Agents, Microsoft Agent Framework, PydanticAI, Haystack, Strands, Claude Agent SDK, Agno, AG2, Memori, and a Mem0-compatible API; `bench/paths.py` compares the adapter paths with the direct API |
| `docs/adapters.md` | what each adapter maps and how it was measured |

The contract is the network API of the specification repository (`oliviadb-spec`,
`oliviadb-api.openapi.json`); `COMPATIBILITY.md` there lists which server versions each
release of this client works with.

## Embedded aggregates

`oliviadb.embedded` runs the aggregate engine in the Python process (the core's `docs/embedded-aggregates.md`):
`pip install "oliviadb[embedded]"`, then

```python
from oliviadb.embedded import Embedded
from oliviadb.v2 import Db

with Embedded(open("ledger.olv").read()) as store:
    client = store.fresh_tenant("svc")  # a tenant no other client sees
    client.load_ndjson(open("seed.ndjson").read())
    db = Db(client)  # generated code (--api 2) runs unchanged
```

`EmbeddedClient` is an `OliviaDbClient` whose requests go to the library, so a refusal raises the same
`OliviaDbError` subclass as over HTTP; a failure of the library itself is an `EmbeddedError` (status 0). The
library is `OLIVIADB_EMBEDDED_LIB`, else `oliviadb/_native/` (the wheel), else `OLIVIADB_EMBEDDED_TARGET`. The
change stream (`watch`) is not available in process (`NotImplementedError`): use `OliviaDbServer`.

## Testing

`oliviadb.testing.OliviaDbContainer` runs the server with your schema and keys in a Docker container (the
`docker` command, no other package): a client of each protocol per principal, `restart_with`, `cli`,
restart-free `fresh_tenant` and NDJSON fixtures. Three ways to a server in a test (the core's
[testing page](https://docs.olivia-db.com/latest/testing/) has the details):

```python
from oliviadb.testing import OliviaDbContainer

# 1. A container: data survives restart_with(...), for tests of a schema's evolution.
db = OliviaDbContainer("ghcr.io/oliviadb/oliviadb:0.7.1", schema="ledger.olv", keys={"teller": {}}).start()

# 2. An ephemeral container (server 0.6.0 or newer): the store is a temporary directory, no syncs,
#    thrown away when the server ends. restart_with is refused.
fast = OliviaDbContainer(
    "ghcr.io/oliviadb/oliviadb:0.7.1", schema="ledger.olv", keys={"teller": {}}, ephemeral=True
).start()
```

Host ports are random (20000-29999) and the Docker container has no name unless you give them: `ports=(21100, 21101)`
(HTTP, native; on 127.0.0.1) or `port_range=(21100, 21200)`, and `name="ledger-it-1"` (`docker create --name`). The
package registers a pytest plugin (the `pytest11` entry point; `pytest -p no:oliviadb` turns it off) with the
session fixtures `oliviadb_container` (the image in `OLIVIADB_IMAGE`; skipped without it or without Docker) and
`oliviadb_server` (the binary in `OLIVIADB_SERVER_BIN`; skipped without it). Constructor arguments (`schema`,
`keys`, `name`, `port_range`, ...) come from the fixtures `oliviadb_container_options` and
`oliviadb_server_options`, which return `{}`: override them in your `conftest.py`. `connect_async(...)` of
`OliviaDbContainer`, `OliviaDbServer` and the tenant sessions gives an `AsyncNativeClient`.

3. **A process, no Docker:** `OliviaDbServer` runs the release's `oliviadb-server` binary in its ephemeral mode (the
   file is `binary=` or `OLIVIADB_SERVER_BIN`; `openssl` makes the test certificate). It starts in a fraction of a
   second, has the connection side of the container (`http()`, `connect()`, `ca_file`, `key`), a port range and a name,
   and `stop()` (or the `with` block) stops it and removes its directory:

   ```python
   from oliviadb.testing import OliviaDbServer

   with OliviaDbServer(name="ledger-it-1", port_range=(21100, 21200), schema="ledger.olv", principal="teller") as srv:
       with srv.http() as http:
           ...
   ```

   For in-process aggregates with no server process at all, use `oliviadb.embedded` (see [Embedded aggregates](#embedded-aggregates) above).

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
