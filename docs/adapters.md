<!-- SPDX-License-Identifier: Apache-2.0 -->
# Framework adapters

Small packages under `sdk/adapters/` (Apache-2.0) that plug OliviaDB into agent frameworks
through each framework's published interface, over the network API and its clients. Each
has an example agent and tests that run against a real `oliviadb-server`:

A framework that needs another Python than the default says so in `[tool.oliviadb] python = "3.13"`
of its `pyproject.toml`; the runner then makes its environment with `uv`.

```sh
OLIVIADB_SERVER_URL=http://127.0.0.1:8080 OLIVIADB_API_KEY=... OLIVIADB_ADMIN_KEY=... python3 sdk/adapters/run_tests.py [adapter ...]
```

| adapter | framework interface (version tested) | OliviaDB primitives | evidence |
|---|---|---|---|
| `langgraph` (`oliviadb-langgraph`) | `BaseCheckpointSaver` (langgraph-checkpoint 4.4.1), `BaseStore` (langgraph 1.3.4) | agent state: checkpoints, channel blobs and pending writes per thread and namespace; store items with TTL, filters and ranked search | langgraph-checkpoint-conformance 0.0.3: all 10 capabilities (including delete_for_runs, copy_thread, prune, transcripts and delta channel history); store operations; example agent across processes and threads, time travel |
| `openai-agents` (`oliviadb-openai-agents`) | `agents.memory.Session` protocol (openai-agents 0.26.0) | agent state: ordered appends per session | the protocol's documented behaviour (latest N in order, pop, clear, settings limit); example agent continuing a conversation across session objects |
| `google-adk` (`oliviadb-google-adk`) | `BaseSessionService`, `BaseMemoryService` (google-adk 2.15.1) | agent state: sessions, events, session/user/app state scopes (compare-and-set); memory documents per app and user with ranked search | the behaviour of ADK's `InMemorySessionService` (scoped and temp state, event filters, listing order, errors); memory strictly per user, deletions kept; example agent across runners and sessions |
| `llamaindex` (`oliviadb-llamaindex`) | `AsyncDBChatStore`, `BaseMemoryBlock` (llama-index-core 0.14.26) | agent state: chat history (active, archived); agent memory: flushed messages remembered as episodes, recalled for the latest message | the SQL chat store's operations; `Memory` flushing old messages to OliviaDB and recalling them, continued by a new `Memory` object |
| `agent-framework` (`oliviadb-agent-framework`) | `HistoryProvider`, `ContextProvider` (agent-framework-core 1.26.0) | agent state: session history; agent memory: recall into the instructions before a run, remember the exchange after it | provider round trip; an agent resumed by session id from a new agent object, with an earlier fact recalled into its instructions |
| `pydantic-ai` (`oliviadb-pydantic-ai`) | `ConversationStore` (pydantic-ai-slim 2.83.0), capabilities | agent state: conversation records and a log of message entries (compare-and-set records); agent memory: recall into the instructions, remember the exchange after the run | every scenario of the framework's `InMemoryConversationStore` (turns, limit and scope, stale and duplicate saves, update, list, delete, fork, branch) with the same results; a conversation continued by a second Python process; example agent with recall |
| `haystack` (`oliviadb-haystack`) | `DocumentStore` protocol and its extended operations, retriever components (haystack-ai 3.6.0) | agent state: one document per Haystack document, embeddings as vectors per length; text search for the BM25 retriever | Haystack's own document store test suite (`haystack.testing.document_store` and its async form: write, count, delete, filter, delete all, delete and update by filter, count and metadata queries); retrievers against the in-memory retriever's filter policy; an indexing pipeline run by a second process |
| `strands` (`oliviadb-strands`) | `Storage` for `SnapshotSessionManager`, `MemoryStore` for `MemoryManager` (strands-agents 1.70.0) | agent state: a key as a document of a namespace path, bytes as base64; agent memory: recall for search, remember for add and add_messages | every scenario of the SDK's `InMemoryStorage` (write, read, delete, list by prefix, key forms, refusals, search) with the same results; agent session continued by a new agent object and by a second Python process; the `MemoryManager` injecting what the store recalls |
| `claude-agent-sdk` (`oliviadb-claude-agent-sdk`) | `SessionStore` for `ClaudeAgentOptions(session_store=...)` (claude-agent-sdk 0.2.200) | agent state: transcript parts as documents of a namespace path, summary sidecar by compare-and-swap | the SDK's own conformance suite (14 contracts, all optional methods) and its store helpers (list, read, rename, tag, fork, delete) with the same results as `InMemorySessionStore`; entries above the document size; retried batches; parallel appends; a second Python process |
| `agno` (`oliviadb-agno`) | `BaseDb` for `Agent(db=...)` (agno 3.3.5), built on Agno's `JsonDb` | agent state: one document per table row (namespace per table), generation document by compare-and-swap | every scenario (sessions, runs, memories, knowledge, evals, traces, metrics) with the results of Agno's own `JsonDb`; an agent's session continued by a new agent and by a second Python process; rows above the document size; two writers of different rows |
| `ag2` (`oliviadb-ag2`) | `KnowledgeStore` for `KnowledgePlugin` and `Storage` for the history of a stream (ag2 1.4.4) | agent state: files as head documents with parts, events as documents with increasing keys | every scenario of ag2's `MemoryKnowledgeStore` (and `SqliteKnowledgeStore` for versions) with the same results; the agent histories equal `MemoryStorage`'s; a conversation resumed by a new storage object and by second and third Python processes; parallel appends; interrupted append reported |
| `mem0` (`oliviadb-mem0`) | `VectorStoreBase` of Mem0 OSS `Memory`, registered as provider `oliviadb` (mem0ai 2.2.1) | agent state: one document per memory and per entity (namespace per collection); Mem0's history stays in its local SQLite file | search, list and filter results (ids, order, scores, payloads) equal Mem0's Qdrant store for every filter operator; `Memory` add, search, update, delete, delete all and history with the same results; a second Python process; Mem0 ships mock tests per provider, no suite to run a new store through |
| `memori` (`oliviadb-memori`) | storage adapter and driver for `Memori(conn=...)` bring your own database (memori 3.3.6) | agent state: documents per record (conversations, messages, facts with embeddings, graph triples, attributes), ids from server counters | every driver call with the results of Memori's SQLite driver; parallel writers; a conversation resumed and a fact recalled by `Memori` in a second process (stand-in model); Memori ships mock tests per driver, no suite to run a new driver through |
| `crewai` (`oliviadb-crewai`) | `StorageBackend` protocol of the unified `Memory` (crewai 1.15.47, Python 3.13) | agent state: one document per memory record with CrewAI's embedding, scopes as namespace paths, vector search | the protocol's operations as the LanceDB backend defines them (scope prefixes, categories, metadata, min score, newest first, scope info); `Memory.remember`/`recall`/`forget` across Memory objects |
| `spring-ai` (`com.olivia-db:oliviadb-spring-ai`) | `ChatMemoryRepository`, `VectorStore` (Spring AI 2.1.0, Java 17) | agent state: conversations in order; documents with the application's `EmbeddingModel` vectors (or OliviaDB's text ranking), Spring AI filter expressions translated (AND, OR, NOT, EQ, NE, GT, GTE, LT, LTE, IN, NIN, ISNULL, ISNOTNULL) | repository contract and `MessageWindowChatMemory` across objects; vector store search, every filter operator kind, thresholds, deletes by id and by filter; example assistant across processes |
| `langchain4j` (`com.olivia-db:oliviadb-langchain4j`) | `ChatMemoryStore`, `EmbeddingStore<TextSegment>` (LangChain4j 1.24.1, Java 17) | agent state: a memory id's messages in LangChain4j's JSON form; embeddings with segment, typed metadata and vector, LangChain4j relevance scores | LangChain4j's own embedding store suite from `langchain4j-core-1.24.1-tests.jar` (`EmbeddingStoreWithFilteringIT`: 108 tests, 107 pass, 1 skipped as not applicable: the "contains not supported" check, since substring filters are supported); `MessageWindowChatMemory` across objects; example RAG assistant with the local all-MiniLM-L6-v2 model |
| `mastra` (`@olivia-db/mastra`) | `MemoryStorage` domain (@mastra/core 1.86.0, @mastra/memory 1.41.3) | agent state: Mastra's thread, message and resource tables, one document per row, written back with compare-and-set; Mastra's own `InMemoryMemory` logic runs over them | Mastra `Memory` across storage objects, paging compared with Mastra's own in-memory store, includes with context, working memory, a concurrent change reported (`OliviaDbConflictError`) instead of lost |
| `ai-sdk` (`@olivia-db/ai-sdk`) | AI SDK 7.0.185: tools (`tool`), language model middleware v4 (`wrapLanguageModel`), chat persistence (the SDK has no memory interface; its "Memory" docs describe tools and model wrappers) | agent memory: recall and remember as tools and around every call; agent state: UI messages per chat | with the SDK's `MockLanguageModelV4`: a fact remembered through a tool and recalled through another; an earlier exchange recalled into the system prompt; chats saved and loaded |
| `mem0-compat` (tests only) | Mem0's REST API as its own client `mem0ai` 2.2.1 calls it (no package: applications point `MemoryClient(host=...)` at OliviaDB) | `oliviadb-server`'s Mem0 routes over agent state | the official client's calls with Mem0's response shapes (see `docs/network-api.md`) |

The adapters are installed one per environment: `crewai` (crewai 1.15 requires `openai<3`) and
`openai-agents` (0.26 requires `openai>=3`) cannot be resolved by pip together.

Interfaces are read from the installed packages of the versions named (signatures and the
reference implementations they ship, such as LangGraph's `InMemorySaver`), not from memory;
the packages pin the tested major versions.

## Same numbers through the adapters

`sdk/adapters/bench/paths.py` ingests a public benchmark once per path into one running
`oliviadb-server` and asks every question once per path (top 20 results): OliviaDB's network API
directly, LangGraph's store (`oliviadb-langgraph`), and Mem0's own client against OliviaDB's
Mem0-compatible API. Each adapter path is compared with the direct call it maps to
(the store's search is the fused BM25 and embedder ranking; Mem0's search is the embedder's
cosine). The server here runs with OliviaDB's default lexical embedder (no model), so the
absolute numbers are not OliviaDB RECALL's (see `docs/benchmarks.md`); the point is equality.

LoCoMo (10 conversations, 5882 turns, 1536 questions of categories 1-4), evidence recall /
all evidence present:

| path | top 5 | top 10 | top 20 |
|---|---|---|---|
| direct, fused | 0.403 / 0.367 | 0.484 / 0.437 | 0.579 / 0.520 |
| LangGraph store | 0.403 / 0.367 | 0.484 / 0.437 | 0.579 / 0.520 |
| direct, cosine | 0.299 / 0.272 | 0.373 / 0.336 | 0.456 / 0.409 |
| Mem0 client | 0.299 / 0.272 | 0.373 / 0.336 | 0.456 / 0.409 |

Per question, the results of each adapter path equal its direct path's. Ingest (23,528
writes, groups written by 8 clients at once) takes 189 s; the state store commits in
groups (concurrent writes share one log sync, `oliviadb-memory/src/gsync.rs`), where one sync
per write took 504 s for the same writes one at a time.


LongMemEval-S (470 questions without the abstention ones, 116,715 rounds of their
haystacks), recall_any / recall_all of the answer sessions:

| path | top 5 | top 10 | top 20 |
|---|---|---|---|
| direct, fused | 0.911 / 0.681 | 0.953 / 0.821 | 0.977 / 0.900 |
| LangGraph store | 0.911 / 0.681 | 0.953 / 0.821 | 0.977 / 0.900 |
| direct, cosine | 0.796 / 0.521 | 0.853 / 0.638 | 0.926 / 0.753 |
| Mem0 client | 0.796 / 0.521 | 0.853 / 0.638 | 0.926 / 0.753 |

Again identical per question in each pair (ingest of 466,860 writes by 16 clients: 1226 s).