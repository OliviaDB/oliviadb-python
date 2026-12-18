<!-- SPDX-License-Identifier: Apache-2.0 -->
# langchain-oliviadb

[LangChain](https://www.langchain.com/) components on [OliviaDB](https://olivia-db.com/) agent state:

- `OliviaDBVectorStore`: a `VectorStore`. A document is stored with its embedding; a search embeds the
  query and ranks by cosine similarity in OliviaDB, with a metadata `filter` applied by the server inside
  the search (`{"kind": "pet"}`, `{"n": {"$gt": 1}}`, `{"$or": [...]}`), so a selective filter still returns
  `k` results. Sync and async (the async methods run on an httpx client, no thread per call), `from_texts`,
  `get_by_ids`, `delete`. It passes the `langchain-tests` vector store suite.
- `OliviaDBChatMessageHistory`: a `BaseChatMessageHistory`; the messages of a session read back in the
  order they were added.

The store works on agent-state documents (`/v1/state/search`), not on the vector indexes a schema declares
for typed aggregates; use those through the SDK's typed queries.

```sh
pip install langchain-oliviadb
```

```python
from oliviadb import OliviaDbClient
from langchain_oliviadb import OliviaDBChatMessageHistory, OliviaDBVectorStore

oliviadb = OliviaDbClient("https://oliviadb.example:8443", api_key="...")
store = OliviaDBVectorStore(oliviadb, embeddings)  # any langchain Embeddings
store.add_texts(["peanut allergy"], [{"kind": "health"}])
store.similarity_search("allergies", k=3, filter={"kind": "health"})
history = OliviaDBChatMessageHistory(oliviadb, session_id="user-1")
```

Python 3.10 or later. Tested with langchain-core 1.9.5 and langchain-tests 1.2.0.
