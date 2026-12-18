<!-- SPDX-License-Identifier: Apache-2.0 -->
# oliviadb

The Python client of [OliviaDB](https://olivia-db.com/)'s network API: agent memory
(remember, recall), agent state, paths, layer-1 reads and writes of aggregates, change
streams, and the native protocol (`oliviadb.native`: one connection, many requests from
several threads, rows decoded only when a field is read). Standard library only. A list of
node URLs follows the primary of a high-availability pair.

## Install

```sh
pip install oliviadb
```

Python 3.10 or later.

## Example

A server from the core image (`docker run -d -p 8443:8443 -v oliviadb-data:/data
ghcr.io/oliviadb/oliviadb`), its API key in `OLIVIADB_API_KEY` and its certificate in
`oliviadb-ca.pem` (`docker cp <container>:/data/tls/server.pem oliviadb-ca.pem`):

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
print(db.recall("Where does Ann work?", budget=300)["text"])
print(db.path("ENTITY=Ann")["facts"][0]["value"])  # Acme
```

A wildcard below the root is a pattern of the generated code
(`Customer.any().accounts().any().postings()`): only `db.watch` and `db.watch_stream` take one;
`get`, `update` and `delete` refuse it (`TypeError`, and a type checker).

## Queries, retries and errors

`count`, `sum`, `min` and `max` take `where`, `to` and `prefix` like `list`, on `Db` and `AsyncDb`
(which has the same overloads, so `page: Page[Account] = await adb.list(Account.all())` type-checks).
`run_txn` runs its function again on a stale precondition, `retries` times (`retries=0`: once), and
raises the 412 at once when the function builds the same operations as the run that was refused
(a version the caller supplied cannot become fresh). `DecodeError` and `SchemaMismatchError` are
`OliviaDbError`s with status 0.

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

## Change streams: where the stream starts

`Db.watch_started(*paths)` (and `AsyncDb.watch_started`) opens the stream now, on either transport, and returns
once the server has fixed its start, so a write made after it returns is on the stream. `start_position` is that
position (`None` against a server older than 0.6) and `start_confirmed` says whether the server acknowledged it.
Below it, `NativeClient.changes`, `AsyncNativeClient.changes` (`async with`, or `await changes.started()`) and
`OliviaDbClient.change_stream` do the same; the HTTP one waits `wait` seconds (3 by default) for a server that
sends no `started` event and then goes on unconfirmed.

```python
with db.watch_started(Customer.any().accounts()) as stream:
    since = stream.start_position  # None before 0.6
    # a write made now is on the stream
```

## Busy servers

`NativeClient` sends a request again while the server answers 503 `busy` (no worker was free, so the request
was not run and a write is safe to send again), for at most 10 s, pausing 50 ms growing to 1 s.
`NativeClient.busy_retry(seconds)` changes the wait; 0 turns it off.

## Links

* Moving to 0.6 (what to change, the typed API): <https://docs.olivia-db.com/upgrade-0.6/#client-libraries>, <https://docs.olivia-db.com/migration-0.6/>
* Documentation: <https://docs.olivia-db.com/>
* Repository: <https://github.com/OliviaDB/oliviadb-python> (`oliviadb-client`)

Licence: Apache-2.0.
