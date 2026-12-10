<!-- SPDX-License-Identifier: Apache-2.0 -->
# Python examples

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

> **Ask your agent:** Adapt the native shelf example to our schema and verify
> that the client closes its connection when the script ends.
