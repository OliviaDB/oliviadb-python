<!-- SPDX-License-Identifier: Apache-2.0 -->
# Python examples

## `native_shelf.py`

[Native shelf](native_shelf.py) inserts, reads and deletes one record of the SDK
test server's `Shelf` aggregate. From a checkout (or omit `PYTHONPATH` if you
installed the client):

```sh
PYTHONPATH=oliviadb-client/src python3 examples/native_shelf.py
```

Set `OLIVIADB_NATIVE_ADDR` and `OLIVIADB_API_KEY` for a profile that grants reads
and writes on the shelf. With TLS set `OLIVIADB_NATIVE_TLS=1` and, for a test CA,
`OLIVIADB_CA_FILE`. The repository's `check.sh` starts the test server and runs
the example in CI.

## `backfill.py`

[Backfill](backfill.py) is a resumable paged backfill copying `Shelf.label` into a
new `Shelf.title` field with compare-and-set checks (`check` + `update`) and a
checkpoint stored in agent state. It needs a schema where `Shelf` declares `title`
and the caller's profile grants `update Shelf/{id} fields(label, count, title)`
(`tools/sdk.olv` does not have the field), and the classes generated from that
schema on the import path:

```sh
oliviadb codegen shop.olv --lang python --profile sdk --api 2 --out gen
PYTHONPATH=gen python3 -c 'from oliviadb import OliviaDbClient; from backfill import backfill; \
  print(backfill(OliviaDbClient("https://localhost:8443", api_key="...")))'
```

The module `codegen` writes is named after the schema and the profile (`schema sdk`,
`--profile sdk` give `sdk_sdk_v2`); change the import to yours.

> **Ask your agent:** Adapt the native shelf example to our schema and verify
> that the client closes its connection when the script ends.
