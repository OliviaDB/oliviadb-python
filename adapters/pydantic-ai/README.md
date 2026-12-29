<!-- SPDX-License-Identifier: Apache-2.0 -->
# oliviadb-pydantic-ai

[Pydantic AI](https://pydantic.dev/docs/ai/) on [OliviaDB](https://olivia-db.com/):

* `OliviaDBConversationStore`, a
  [`ConversationStore`](https://pydantic.dev/docs/ai/api/pydantic-ai/conversation-store/): a
  conversation is a log of messages, each stored once, and a record that points at the newest
  one. It survives the process and is resumed by its id from any worker that reaches the server.
  Saving appends only the new messages; a conversation that changed since it was loaded is a
  `ConversationConflict`, as the framework's own stores report it.
* `OliviaDBMemory`, a capability: what OliviaDB recalls for the prompt goes to the model in
  a user message marked as data, and the exchange is remembered as an episode after the run.

Tested with pydantic-ai-slim 2.83.0.

## Install

Python 3.11 or later. On PyPI from 0.7.0:

```sh
pip install oliviadb-pydantic-ai "pydantic-ai-slim[openai]"
```

The adapter pulls `oliviadb` and `pydantic-ai-slim`; the `openai` extra is for the model of the example
below, which reads `OPENAI_API_KEY`.

## Example

A server from the core image (`docker run -d -p 8443:8443 -v oliviadb-data:/data
ghcr.io/oliviadb/oliviadb`), its API key in `OLIVIADB_API_KEY` and its certificate in
`oliviadb-ca.pem` (`docker cp <container>:/data/tls/server.pem oliviadb-ca.pem`):

```python
import asyncio
import os

from oliviadb import OliviaDbClient
from oliviadb_pydantic_ai import OliviaDBConversationStore, OliviaDBMemory
from pydantic_ai import Agent
from pydantic_ai.conversation import Conversation

client = OliviaDbClient("https://localhost:8443", api_key=os.environ["OLIVIADB_API_KEY"], ca_file="oliviadb-ca.pem")
store = OliviaDBConversationStore(client)
agent = Agent("openai:gpt-4o-mini", capabilities=[OliviaDBMemory(client)])


async def main():
    conversation = await store.load("ticket-1") or Conversation(conversation_id="ticket-1")
    result = await agent.run("Where is my order?", conversation=conversation)
    await store.save(result)
    print(result.output)


asyncio.run(main())
```

**One key for several people shares their memory: each of them can get the facts the others told
the agent.** `thread` only ranks recall. Give each person a key with a `principal` of its own:

```python
ann = OliviaDbClient("https://localhost:8443", api_key=os.environ["OLIVIADB_KEY_ANN"], ca_file="oliviadb-ca.pem")
ben = OliviaDbClient("https://localhost:8443", api_key=os.environ["OLIVIADB_KEY_BEN"], ca_file="oliviadb-ca.pem")
```

`examples/helpdesk.py` runs the same turns with a local stand-in model.

## Layout and limits

* Records are the documents of `("pydantic-ai", "conversations", "records")` and entries those of
  `(..., "entries")`; `root=` moves both. Any string is a conversation id (`""` is stored as `~`).
* A save writes its new entries in one transaction and then the record, compared and set on the
  server's revision; a conflict removes the entries again.
* The server has no delete that compares a revision, so `delete_record` first replaces the record
  with a tombstone by compare-and-set and then deletes it.
* `delete_record` keeps the entries (forks and branches share them, and no call can tell that no
  concurrent save is about to use one): `await store.purge_entries()` deletes the entries no record
  reaches, when nothing saves at the time.
* Reading a history costs one request per message; listing conversations reads every record.

## Recalled text is data

What is recalled can hold words that other people wrote. It goes to the model in a user message, between `<memory-data>` markers after a line saying that it is data, and never into the instructions or a system message. It is not kept in the conversation history. This lowers the weight of an instruction hidden in such text; it does not stop a model from following it, so do not give an agent that reads memory more rights than you would give its users.

By default a recall can bring episodes and facts of every thread of the API key: the thread only favours its own. Where one key serves several people, set `thread_only=True` (facts carry no thread and are then not recalled), or give each person a key with a `principal` of its own, which is the only full separation.

## Links

* Documentation: <https://docs.olivia-db.com/>
* Repository: <https://github.com/OliviaDB/oliviadb-python> (`adapters/pydantic-ai`)

Licence: Apache-2.0.
