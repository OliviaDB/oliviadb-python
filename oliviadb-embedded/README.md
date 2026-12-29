<!-- SPDX-License-Identifier: Apache-2.0 -->
# oliviadb-embedded

The native library of `oliviadb.embedded`: OliviaDB in the Python process, with no socket, no container and
no server process. A database on disk that stays, or a temporary one for tests.

```sh
pip install oliviadb-embedded     # or: pip install "oliviadb[embedded]"
```

A database on disk. The directory is the data directory of `oliviadb-server`, and a commit is on disk when
the call returns:

```python
from oliviadb.embedded import Embedded

with Embedded.open_at("ledger.db", open("ledger.olv").read()) as db:  # create it, or open it
    client = db.client("acme", "svc")  # tenant, principal
    client.request("POST", "/v1/aggregates/Account/A1", {"fields": {"balance": "10.50", "owner": "Ada"}})
```

`mode="create"` or `"open"` narrows what the call may do. `db.admin()` erases data subjects, backs up and
releases history. A process made by `fork` is refused: with `multiprocessing` use the `spawn` start method.
One handle serves any number of threads, and each call releases the global interpreter lock.

A temporary database for tests, removed when it is closed:

```python
from oliviadb.embedded import Embedded
from oliviadb.v2 import Db

with Embedded(open("ledger.olv").read()) as store:
    client = store.fresh_tenant("svc")  # a tenant no other client sees
    client.load_ndjson(open("seed.ndjson").read())
    db = Db(client)  # generated code (--api 2) runs unchanged
```

The wheel holds `liboliviadb_embedded_ffi` (C ABI version 2) for Linux x86_64 and aarch64 and macOS arm64
and x86_64, in `oliviadb/_native/`; `OLIVIADB_EMBEDDED_LIB` names another file. The Linux wheels need glibc
2.28 or later (from 0.6.8; 2.38 before). Where no wheel fits, installing `oliviadb-embedded` fails and says so. The page that describes the
database, its guarantees and limits and the other languages is
https://docs.olivia-db.com/latest/embedded-database/.
