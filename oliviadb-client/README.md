<!-- SPDX-License-Identifier: Apache-2.0 -->
# oliviadb

The Python client of [OliviaDB](https://olivia-db.com/), the next-generation database for the agentic
enterprise, where business applications and AI agents operate on the same transactional data. Your own
classes are business records, saved and read as a whole, changed in ACID transactions, queried, with
history and change streams; the same server keeps memory and state for AI agents. Standard library
only. The native protocol is `oliviadb.native` (one connection, many requests from several threads). A
list of node URLs follows the primary of a high-availability pair.

## Install

```sh
pip install oliviadb
```

Python 3.10 or later.

## Example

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

## Your classes as the model

`oliviadb.model` reads and writes objects of your own dataclasses, with no generated code, as in the
[example](#example) above.

### What the key may read and write

`EntityDb.open` compares each class with what the server's data catalog says of the key's profile
(a server with the capability `catalog.fields`, 0.7.1):

* A field that the profile neither reads nor writes, or a masked field whose type is not a string,
  is a `SchemaError` that names it. A field the profile does not show is never read as `None`.
* A key that may only read part of a node uses a projection (`@olv.projection(Account)`), a class
  with the fields it reads. A class that has a projection is checked when it is first used, so the
  projection opens.
* A field that one grant shows and another leaves out raises `NotLoaded` where a read did not give
  it. Where row rules apply, `NotFoundError` says that the node may be hidden.
* Idempotency keys are made only where the profile declares `idempotency keep`.

Against an older server, or with a key without the read scope, the fields are not checked and `open`
says so in one warning of the `oliviadb` logger. Over the native protocol the catalog itself is
`client.catalog()` (capability `catalog.native`).

### Cases of a `variant on` as subclasses

A node type with a discriminator is declared by a base class and one subclass for each case; the
application writes no discriminator field:

```python
@olv.aggregate(discriminator="kind")
@dataclass
class Party:
    id: str = olv.key("string(32)")
    name: str = olv.field("string(80)")


@olv.case(Party, person="P")
class Person(Party):
    born: datetime.date = olv.field()


@olv.case(Party, company="C", trust="T")  # one class, two members: it declares `kind`
class Organisation(Party):
    kind: Literal["company", "trust"] = olv.discriminator()
    reg_no: str = olv.field("string(20)")


@olv.unknown_case(Party)  # a member a newer schema added
class OtherParty(Party):
    kind: str = olv.discriminator()
```

The classes emit `kind: enum { person = "P", ... }` and `variant on kind { ... }`. Fields of a case
are keyword arguments of its class. `db.repository(Party)` reads each node as its case's class;
`db.repository(Person)` lists people only, and its `get` of a company raises `OtherCase`. A case
field cannot be optional or be used in `where`. Without `unknown_case`, reading a member with no
class is a `SchemaError` naming the node; with it the node can be saved in its common fields and
deleted. Deploy `unknown_case` in a service that is released separately from the schema.

A save never changes the case. `db.change_case(party, Person(party.id, party.name, born=...))` (also
`tx.change_case`) sends one update guarded by what `party` was read at: the old case's fields and
their index entries are removed with it, `party` is stale and the new object is the node.

## Queries, retries and errors

`count`, `sum`, `min` and `max` take `where`, `to` and `prefix` like `list`, on `Db` and `AsyncDb`
(which has the same overloads, so `page: Page[Account] = await adb.list(Account.all())` type-checks).
`run_txn` runs its function again on a stale precondition, `retries` times (`retries=0`: once), after
a random pause (1 to 20 ms before the second run, the upper end doubling up to 200 ms), and
raises the 412 at once when the function builds the same operations as the run that was refused
(a version the caller supplied cannot become fresh). `DecodeError` and `SchemaMismatchError` are
`OliviaDbError`s with status 0.

A result of a version 2 write and a change record say what happened in one set of words
(`oliviadb.model.Outcome`, a `str`): `result.outcome`, `change.outcome` is `inserted`, `updated`,
`deleted`, `checked`, `read`, `moved` or `copied`; a word of a newer server keeps its text.

A result and a change record give the node's key as the generated key class, so no code takes a
path apart: `step = t.last_step()` after a step of the transaction, then
`written.results[step].node_key(Note.Key)`, also for a key the server assigned and for a twin's
identity; `change.node_key(Note.Key)` likewise.

## Reading as of a time

`as_of` of a typed read, listing, `get_many` and aggregate takes a version (the `version` of an
earlier answer) or a `datetime` with a time zone. The client sends the instant as RFC 3339 in UTC;
the server answers with the newest state at that time, also for a time after the last commit. A
`datetime` without a zone is refused with `ValueError` before a request (the profile must say
`as_of allowed`).

```python
import datetime as dt

then = dt.datetime(2026, 11, 30, 23, 59, 59, tzinfo=dt.timezone.utc)
before = db.get(Customer.key("C1"), as_of=then)
page = db.list(Customer.all(), as_of=then)
```

## Idempotency keys

`db.txn(idempotency_key="pay-42")` (also `run_txn`, and `AsyncDb`) sends the transaction under a key of 1
to 255 characters; the profile must say `idempotency keep <duration>`. A repeat of the same request within
that time answers the stored result with `Written.replayed` true and writes nothing; the same key with
another request is 409 `idempotency-conflict`. A request that got no answer (a lost connection, a timeout)
is sent again under the key, on HTTP and on the native protocol; without a key a write is never sent again.

```python
with db.txn(idempotency_key="pay-42") as t:
    t.update(account, patch)
assert t.written is not None and t.written.replayed is False
```

`db.txn_result("pay-42")` asks for the stored result without writing (None: nothing committed under the key);
ask it before building a transaction from data you read. `t.read(path)` is `t.get` whose node the commit
checks: it fails with a 412, and `run_txn` runs the function again, when the node changed after the read.
A child added under it is not such a change: `t.unchanged_since_aggregate(path, version)` covers the subtree.

## Loading many rows with the typed layer

`db.insert_many(rows)` of `oliviadb.v2.Db` takes rows of a draft and the keys of its node, and
`db.insert_many_auto(drafts, EntryKey, customer)` nodes whose last key part the server assigns.
**It is not one transaction**: the rows are cut into transactions of at most `chunk` (default 100),
each all or none, and the first that fails stops the rest. For all or nothing use
`db.transaction`.

```python
answer = db.insert_many(rows, idempotency_key="load-2026-12-25")
if not answer.all_inserted:
    for part in answer.transactions:  # committed, replayed, refused, unknown or not sent
        print(part.first, part.last, part.state, part.error)
```

With `idempotency_key` the call can be run again after a lost connection: with the same key, rows
and `chunk`, what committed is replayed and the rest runs, so no row is stored twice, also not
with assigned keys. Other rows or another `chunk` under the key are refused (409
`idempotency-conflict`). The rows are then also cut where the root changes. If the server still
refuses a transaction as too large, the call stops and `answer.advice` says how to go on. The
profile must say `idempotency keep`, and a repeat is safe only within that time. Without a key a
repeat after a failure inserts again.

## Newest first, ranges and totals per group

`db.list(c, order="desc", limit=20)` lists in reverse key order (also `list_all`, `list_pages`; `after` and
`next` continue in that direction), `from_=` starts at these first key parts (inclusive; the lower end of a
descending listing). `db.group_by(c, Posting.Fields.kind, sum=Posting.Fields.amount, where={...})` answers
the counts and exact sums per value of one to four fields in one read; the pages of a big listing are merged,
so a group is never cut. A server lists `list.desc` and `list.from` in `GET /v1/capabilities`; an older one
refuses the parameter. Several comparisons on one field are one condition: `{"posted": {"ge": a, "lt": b}}`.

```python
newest = db.list(Posting.of(account), order="desc", limit=20).nodes
for g in db.group_by(Posting.of(account), Posting.Fields.kind, sum=Posting.Fields.amount):
    print(g.key["kind"], g.count, g.sum)
```

## Change streams

`Db.watch_stream(*paths)` (also `watch_started`, `v2.Db.changes`, and `AsyncDb`) opens one stream, the same over
HTTP and the native protocol. It returns once the server has fixed its start, so a write made after it is on the
stream. The loop's pace is the flow control: at most `buffer` changes (default 256) are held, a slow loop slows
the stream and nothing is dropped. `position` is where to open it again with `from_`. The stream resumes by itself
after the server's `stream-paused`, a lost connection and a busy or stopping server; `PositionExpired` says the
changes after the position are gone (read the data again, then open from `now`).

A wildcard below the root is a pattern of the generated code
(`Customer.any().accounts().any().postings()`): only `db.watch` and `db.watch_stream` take one;
`get`, `update` and `delete` refuse it (`TypeError`, and a type checker).

```python
with db.watch_stream(Customer.any().accounts(), from_=stored or "now") as stream:
    for change in stream:
        publish(change)
        store(stream.position)
```

Over HTTP it is a paged pull of `GET /v1/changes` (`poll`, 0.5 s, is the wait after an empty batch); the server
holds nothing for it. `NativeClient.changes(paths, from, buffer)` and the asyncio client's are the raw streams:
credit-controlled, not resumed. A server older than 0.6 does no credit; a raw or typed native stream then keeps
at most 65,536 frames and fails with `change-buffer-full`.

### The typed layer of API 2 in async code

`oliviadb.v2.AsyncDb(client)` has the methods of `v2.Db` under the same names, with the same
arguments and results, awaited. `client` is an `OliviaDbClient`, a `NativeClient` or an asyncio
native client (then make the `AsyncDb` inside the running loop).

```python
db = v2.AsyncDb(client)
customer = await db.get(Customer, key)
async for order in db.all(listing):
    ...


async def pay(t: v2.Txn) -> None:
    account = await t.read_async(Account, customer_key, account_key)
    t.update(AccountPatch(balance=account.model.balance - 10), customer_key, account_key)


await db.run_txn(pay)

async with await db.changes(watch) as stream:
    async for change in stream:
        ...
```

A cancelled call raises `CancelledError` and sends no further request: `insert_many` stops after
the transaction in flight, and `run_txn` does not run its function again. **A write already sent
has an unknown outcome**: it may be committed. Under an idempotency key `await db.txn_result(key)`
says whether it is, and the same call again cannot write it twice. `v2.Db.transaction` and
`run_txn` refuse an `async def` with a `TypeError`.

## Tokens that expire

With OAuth, give the client a function instead of the string:

```python
def token() -> str:
    return credentials.get_token("api://oliviadb/.default").token  # your identity provider


db = OliviaDbClient("https://localhost:8443", token=token, ca_file="oliviadb-ca.pem")
```

The token is kept and the function is asked again when a fifth of its lifetime (30 s at most) is left
before the JWT's `exp`, and after a 401; threads that wait share one call. The server answers 401
before any work, so the refused request is sent once more with the new token, a write too.
`ReconnectingNativeClient.tcp()` and `tls()` take the function as their credential (`"bearer"`,
`token`) and connect again before `exp`; `ReconnectingAsyncNativeClient` also takes an `async def`.
A blocking client refuses an `async def`. `watch_started` and `watch_stream` go on across tokens; a
raw stream (`change_stream`, `changes`, `events`) ends with the 401 and is opened again by the
caller from the last position or event id.

## Busy servers

`NativeClient` sends a request again while the server answers 503 `busy` (no worker was free, so the request
was not run and a write is safe to send again), for at most 10 s, pausing 50 ms growing to 1 s.
`NativeClient.busy_retry(seconds)` changes the wait; 0 turns it off.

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

## Links

* Moving to 0.6 (what to change, the typed API): <https://docs.olivia-db.com/latest/upgrade-0.6/#client-libraries>, <https://docs.olivia-db.com/latest/migration-0.6/>
* Documentation: <https://docs.olivia-db.com/>
* Repository: <https://github.com/OliviaDB/oliviadb-python> (`oliviadb-client`)

Licence: Apache-2.0.
