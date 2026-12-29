<!-- SPDX-License-Identifier: Apache-2.0 -->
# oliviadb-agno

[Agno](https://www.agno.com/) on [OliviaDB](https://olivia-db.com/): `OliviaDb`, an Agno
[database](https://docs.agno.com/database/overview) for the sessions, runs, user memories, metrics,
evals, knowledge content and traces of agents, teams and workflows: `Agent(db=OliviaDb(client))`.

`OliviaDb` is Agno's own `JsonDb` with its table files replaced by OliviaDB documents, so every
`BaseDb` method (all 82 abstract ones) is Agno's code and behaves as the file database does; the
tests run each scenario on `JsonDb` and on `OliviaDb` and compare. Tested with agno 3.3.5.

## Install

Python 3.10 or later. On PyPI from 0.7.0:

```sh
pip install oliviadb-agno openai
```

The adapter pulls `oliviadb` and `agno`; `openai` is for the model of the example below.

## Example

A server from the core image (`docker run -d -p 8443:8443 -v oliviadb-data:/data
ghcr.io/oliviadb/oliviadb`), its API key in `OLIVIADB_API_KEY` and its certificate in
`oliviadb-ca.pem` (`docker cp <container>:/data/tls/server.pem oliviadb-ca.pem`):

```python
import os

from agno.agent import Agent
from agno.models.openai import OpenAIChat
from oliviadb import OliviaDbClient
from oliviadb_agno import OliviaDb

client = OliviaDbClient("https://localhost:8443", api_key=os.environ["OLIVIADB_API_KEY"], ca_file="oliviadb-ca.pem")
agent = Agent(
    model=OpenAIChat(id="gpt-4o-mini"),
    db=OliviaDb(client),
    session_id="ticket-1",
    add_history_to_context=True,
)
agent.print_response("Where is my order?")
```

`examples/assistant.py` runs the same with a local stand-in model (no API key).

## How it is stored

* A row of an Agno table is one document of the namespace `(<root>, "t", <table>)` (default root
  `("agno",)`; two roots share nothing), keyed by the row's identity (`session_id`, `run_id`,
  `memory_id`, `id`, ... as Agno's own tables key them; a hash for the metrics tables). The row is
  JSON text, because the server's JSON round trip of a float is not exact to the last digit.
* Like `JsonDb`, Agno hands the adapter a whole table to write. The adapter writes the rows that
  changed and deletes the rows that the table it read last had and this one does not, so two
  processes that change different rows both keep their changes (the same row: the last write wins,
  as in a database). Rows keep their position. A row larger than a document (about 1 MiB) is stored
  as chunks, switched in by one write of its head.
* Every call reads the whole table it works on, as `JsonDb` does: it suits the sessions of a
  service of moderate size, not a table of millions of rows (use a database made for that).
* The metrics calculation of `JsonDb` takes a lock file; here the file is in a local directory
  (`lock_dir`, default under the system's temporary files) and only keeps two calculations of one
  host from doing the same work. Its table writes are compare-and-swap in the server, so
  calculations on two hosts cannot overwrite each other.
* `from_dict` is refused (a database needs its client; credentials are not serialised): build
  `OliviaDb(client, root=...)` from your own configuration.

## Links

* Documentation: <https://docs.olivia-db.com/>
* Repository: <https://github.com/OliviaDB/oliviadb-python> (`adapters/agno`)

Licence: Apache-2.0.
