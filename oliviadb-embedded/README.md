<!-- SPDX-License-Identifier: Apache-2.0 -->
# oliviadb-embedded

The native library of `oliviadb.embedded`: the OliviaDB aggregate engine in the Python process, for tests and
tools (one store per `Embedded`, one tenant per `fresh_tenant`, no socket, no container, no server process).

```sh
pip install oliviadb-embedded     # or: pip install "oliviadb[embedded]"
```

```python
from oliviadb.embedded import Embedded
from oliviadb.dsl import Db

with Embedded(open("ledger.olv").read()) as store:
    client = store.fresh_tenant("svc")  # a tenant no other client sees
    client.load_ndjson(open("seed.ndjson").read())
    db = Db(client)  # the generated typed code runs unchanged
```

The wheel holds `liboliviadb_embedded_ffi` (C ABI version 1) for Linux x86_64 and aarch64 and macOS arm64
and x86_64, in `oliviadb/_native/`; `OLIVIADB_EMBEDDED_LIB` names another file. The Linux wheels need glibc
2.28 or later (from 0.6.8; 2.38 before). Where no wheel fits, installing `oliviadb-embedded` fails and says so. The page that describes the
mode, its limits and the other languages is https://docs.olivia-db.com/latest/embedded-aggregates/.
