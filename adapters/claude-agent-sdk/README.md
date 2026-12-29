<!-- SPDX-License-Identifier: Apache-2.0 -->
# oliviadb-claude-agent-sdk

The [Claude Agent SDK](https://code.claude.com/docs/en/agent-sdk) on
[OliviaDB](https://olivia-db.com/): `OliviaDBSessionStore`, a
[`SessionStore`](https://code.claude.com/docs/en/agent-sdk/session-storage) that mirrors the
transcripts of a session to OliviaDB, so a session started on one host is resumed on another
(`ClaudeAgentOptions(session_store=store, resume=session_id)`). `append`, `load` and the four
optional methods (`list_sessions`, `list_session_summaries`, `delete`, `list_subkeys`) are
implemented; the SDK's own conformance suite passes.

Tested with claude-agent-sdk 0.2.200.

## Install

Python 3.10 or later. On PyPI from 0.7.0:

```sh
pip install oliviadb-claude-agent-sdk
```

It pulls `oliviadb` and `claude-agent-sdk`.

## Example

A server from the core image (`docker run -d -p 8443:8443 -v oliviadb-data:/data
ghcr.io/oliviadb/oliviadb`), its API key in `OLIVIADB_API_KEY` and its certificate in
`oliviadb-ca.pem` (`docker cp <container>:/data/tls/server.pem oliviadb-ca.pem`):

```python
import asyncio
import os

from claude_agent_sdk import ClaudeAgentOptions, ResultMessage, query
from oliviadb import OliviaDbClient
from oliviadb_claude_agent_sdk import OliviaDBSessionStore

client = OliviaDbClient("https://localhost:8443", api_key=os.environ["OLIVIADB_API_KEY"], ca_file="oliviadb-ca.pem")
store = OliviaDBSessionStore(client)


async def main():
    session_id = None
    options = ClaudeAgentOptions(session_store=store)
    async for message in query(prompt="List the Python files under src/", options=options):
        if isinstance(message, ResultMessage):
            session_id = message.session_id

    # Later, on another host (the working directory must match: it is part of the project key):
    resumed = ClaudeAgentOptions(session_store=store, resume=session_id)
    async for message in query(prompt="Summarise what those files do", options=resumed):
        if isinstance(message, ResultMessage):
            print(message.result)


asyncio.run(main())
```

The example calls Claude: it needs a logged-in Claude Code or `ANTHROPIC_API_KEY`.
`examples/sessions.py` runs without an Anthropic key: it writes a transcript and reads it back with
the SDK's store helpers (`list_sessions_from_store`, `get_session_messages_from_store`,
`rename_session_via_store`, `fork_session_via_store`, `delete_session_via_store`).

## How it is stored

Under `root` (default `("claude-agent-sdk",)`), `s/<project_key>/<session_id>/`:

* `e`: the main transcript, one document per part (a batch of entries as JSON text, written with a
  fresh increasing key, so parts load in commit order). An entry larger than a part is several
  parts that `load` joins. Entries are JSON text because the server's own JSON round trip of a
  float is not exact to the last digit, and `load` must return entries deep-equal to what was
  appended.
* `x/<subpath>`: a subagent transcript (`subagents/agent-<id>`), the same way. `list_subkeys` and
  the resume of subagents work from it.
* `m`: a document with the storage write time (`mtime`), the summary sidecar kept with the SDK's
  `fold_session_summary`, and the fingerprint of the last batch; changed by compare-and-swap, so
  concurrent appends do not lose a summary update.
* The SDK retries a failed `append`: a batch with `uuid` entries that is the last one stored is
  not stored again, and `load` returns an entry whose `uuid` it has already returned once only.
  Entries without a `uuid` are never deduplicated.
* `delete` of a main key removes its subagent transcripts and the summary, as the contract says;
  with a `subpath` it removes that one. `project_key` isolates tenants and projects.

The SDK still writes the transcript to the local disk first: the store is a mirror, and a run resumed
from the store leaves no local copy (see the session-storage page). The store does not delete by
itself; retention is yours (`delete`).

## Links

* Documentation: <https://docs.olivia-db.com/>
* Repository: <https://github.com/OliviaDB/oliviadb-python> (`adapters/claude-agent-sdk`)

Licence: Apache-2.0.
