<!-- SPDX-License-Identifier: Apache-2.0 -->
# oliviadb-haystack

[Haystack](https://haystack.deepset.ai/) on [OliviaDB](https://olivia-db.com/):

* `OliviaDBDocumentStore`, a
  [document store](https://docs.haystack.deepset.ai/docs/creating-custom-document-stores) with
  the protocol's operations and the extended ones Haystack's own test suite covers (delete all,
  delete and update by filter, counts and metadata queries, the `*_async` forms);
* `OliviaDBEmbeddingRetriever` and `OliviaDBBM25Retriever`, components for pipelines with the
  framework's filter policy.

Tested with haystack-ai 3.6.0 against Haystack's own document store test suite
(`haystack.testing.document_store`, sync and async).

## Install

Python 3.11 or later. On PyPI from 0.7.0:

```sh
pip install oliviadb-haystack
```

It pulls `oliviadb` and `haystack-ai`.

## Example

A server from the core image (`docker run -d -p 8443:8443 -v oliviadb-data:/data
ghcr.io/oliviadb/oliviadb`), its API key in `OLIVIADB_API_KEY` and its certificate in
`oliviadb-ca.pem` (`docker cp <container>:/data/tls/server.pem oliviadb-ca.pem`):

```python
from haystack import Document
from haystack.utils import Secret
from oliviadb_haystack import OliviaDBDocumentStore, OliviaDBEmbeddingRetriever

store = OliviaDBDocumentStore(
    url="https://localhost:8443", api_key=Secret.from_env_var("OLIVIADB_API_KEY"), ca_file="oliviadb-ca.pem"
)
store.write_documents([Document(content="Hiking in the Alps", embedding=[1.0, 0.0, 0.0])])
retriever = OliviaDBEmbeddingRetriever(document_store=store, top_k=3)
print(retriever.run(query_embedding=[1.0, 0.1, 0.0])["documents"])
```

`examples/pipeline.py` runs an indexing and a query pipeline with a local stand-in embedder. A
store made from `url` and `api_key` serializes in a pipeline's YAML; Haystack 3 loads a class from
another module only when it is allowed: `Pipeline.loads(text, allowed_modules=["oliviadb_haystack"])`.

## How it is stored

* A document is one agent-state document of `("haystack", "documents", <index>, "docs")` under its
  id, written in order (`filter_documents` returns them in the order written, as Haystack's
  in-memory store does); `root=` and `index=` move and name the collection.
* OliviaDB holds vectors of one length in a namespace, and indexes the server's own embedding of
  the text in the document namespace: an embedding is therefore also the vector of a document in
  `(..., <index>, "vectors", <length>)`, one namespace per length. A write puts the document and then
  its vector, so a reader can find a document a moment before an embedding query can.
* Embeddings, sparse embeddings and multi-vectors are stored as base64 of big-endian float64: the
  server's JSON reader does not return every double it was given (one in about nine differs in the last
  digit), and an embedding must come back as written. Floats in `meta` are stored as JSON and can
  differ in the last digit for that reason.
* Metadata filters are evaluated with `haystack.utils.filters.document_matches_filter`, the
  function the in-memory store uses. `filter_documents` and the by-filter operations read the
  collection (1000 documents a request). A retrieval takes the server's ranked hits in order and
  keeps the first `top_k` that match the filter.
* `OliviaDBBM25Retriever` ranks by the server's BM25 over `content` (word based; its scores are not
  those of Haystack's in-memory BM25). `DuplicatePolicy.FAIL` and `SKIP` create each document by
  compare-and-set, one request each; `OVERWRITE` writes 1000 documents to a transaction.

## Links

* Documentation: <https://docs.olivia-db.com/>
* Repository: <https://github.com/OliviaDB/oliviadb-python> (`adapters/haystack`)

Licence: Apache-2.0.
