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
`run_txn` runs its function again on a stale precondition, `retries` times (`retries=0`: once), after
a random pause (1 to 20 ms before the second run, the upper end doubling up to 200 ms), and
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

`db.txn_result("pay-42")` asks for the stored result without writing (None: nothing committed under the key);
ask it before building a transaction from data you read. `t.read(path)` is `t.get` whose node the commit
checks: it fails with a 412, and `run_txn` runs the function again, when the node changed after the read.
A child added under it is not such a change: `t.unchanged_since_aggregate(path, version)` covers the subtree.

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

## Busy servers

`NativeClient` sends a request again while the server answers 503 `busy` (no worker was free, so the request
was not run and a write is safe to send again), for at most 10 s, pausing 50 ms growing to 1 s.
`NativeClient.busy_retry(seconds)` changes the wait; 0 turns it off.

## Links

* Moving to 0.6 (what to change, the typed API): <https://docs.olivia-db.com/latest/upgrade-0.6/#client-libraries>, <https://docs.olivia-db.com/latest/migration-0.6/>
* Documentation: <https://docs.olivia-db.com/>
* Repository: <https://github.com/OliviaDB/oliviadb-python> (`oliviadb-client`)

Licence: Apache-2.0.
