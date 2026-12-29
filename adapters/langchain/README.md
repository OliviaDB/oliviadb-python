<!-- SPDX-License-Identifier: Apache-2.0 -->
# langchain-oliviadb

[LangChain](https://www.langchain.com/) components on [OliviaDB](https://olivia-db.com/) agent state:

- `OliviaDBVectorStore`: a `VectorStore`. A document is stored with its embedding; a search embeds the
  query and ranks by cosine similarity in OliviaDB, with a metadata `filter` applied by the server inside
  the search (`{"kind": "pet"}`, `{"n": {"$gt": 1}}`, `{"$or": [...]}`), so a selective filter still returns
  `k` results. Sync and async (the async methods run on an httpx client, no thread per call), `from_texts`,
  `get_by_ids`, `delete`. It passes the `langchain-tests` vector store suite.
  `similarity_search_with_score` returns the cosine similarity (-1 to 1); `similarity_search_with_relevance_scores`
  maps it to 0 to 1 as `(1 + cosine) / 2`, so `similarity_score_threshold` retrievers compare on that scale.
  `max_marginal_relevance_search` (and `as_retriever(search_type="mmr")`) takes `fetch_k` nearest candidates and
  embeds their text again with your `Embeddings`, because the server does not return stored vectors; it costs one
  `embed_documents` call per search. `add_texts` refuses lists of different lengths, ids with NUL or U+0001,
  metadata that is not JSON (a `datetime`: convert it first) and a NaN or infinity in a vector with a
  `ValueError` before any request. Each event loop gets its own httpx client: close it with
  `await store.aclose()` or `async with store:` when the loop is about to end.
- `OliviaDBChatMessageHistory`: a `BaseChatMessageHistory`; the messages of a session read back in the
  order they were added. `clear()` is one request (0.6.4 server). `add_messages` checks the request limit first and stores a call's messages in one transaction (`state_put` with `items`, 0.6.4 server: all or none, one run of keys); `add_texts` does the same for its documents, a document it replaces included. Against an earlier server both write one by one, delete what they stored when a write fails (a replaced document is not restored) and `add_messages` does not interleave with another call of the same process; a second process can still add messages between a call's messages.

The store works on agent-state documents (`/v1/state/search`), not on the vector indexes a schema declares
for typed aggregates; use those through the SDK's typed queries.

```sh
pip install langchain-oliviadb
```

A server from the core image (`docker run -d -p 8443:8443 -v oliviadb-data:/data
ghcr.io/oliviadb/oliviadb`), its API key in `OLIVIADB_API_KEY` and its certificate in
`oliviadb-ca.pem` (`docker cp <container>:/data/tls/server.pem oliviadb-ca.pem`):

```python
import os

from langchain_core.embeddings import DeterministicFakeEmbedding
from oliviadb import OliviaDbClient
from langchain_oliviadb import OliviaDBChatMessageHistory, OliviaDBVectorStore

oliviadb = OliviaDbClient("https://localhost:8443", api_key=os.environ["OLIVIADB_API_KEY"], ca_file="oliviadb-ca.pem")
embeddings = DeterministicFakeEmbedding(size=64)  # offline; use any langchain Embeddings
store = OliviaDBVectorStore(oliviadb, embeddings)
store.add_texts(["peanut allergy"], [{"kind": "health"}])
store.similarity_search("allergies", k=3, filter={"kind": "health"})
history = OliviaDBChatMessageHistory(oliviadb, session_id="user-1")
```

Python 3.10 or later. Tested with langchain-core 1.9.5 and langchain-tests 1.2.0.
