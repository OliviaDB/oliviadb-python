# SPDX-License-Identifier: Apache-2.0
"""Haystack indexing and query pipelines over an OliviaDB document store. The embedder is a local
stand-in (one axis per topic word), so the example needs no model or API key; with a real embedder
only the two embedder components change.

    OLIVIADB_SERVER_URL=... OLIVIADB_API_KEY=... python examples/pipeline.py
"""

from __future__ import annotations

import os

from haystack import Document, Pipeline, component
from haystack.components.writers import DocumentWriter
from haystack.document_stores.types import DuplicatePolicy
from haystack.utils import Secret
from oliviadb_haystack import OliviaDBDocumentStore, OliviaDBEmbeddingRetriever

TOPICS = ("alps", "peanut", "cat")


def embed(text: str) -> list[float]:
    v = [float(w in text.lower()) for w in TOPICS]
    return v if any(v) else [0.01, 0.01, 0.01]


@component
class TopicDocumentEmbedder:
    @component.output_types(documents=list[Document])
    def run(self, documents: list[Document]) -> dict[str, list[Document]]:
        return {
            "documents": [
                Document(id=d.id, content=d.content, meta=d.meta, embedding=embed(d.content or "")) for d in documents
            ]
        }


@component
class TopicTextEmbedder:
    @component.output_types(embedding=list[float])
    def run(self, text: str) -> dict[str, list[float]]:
        return {"embedding": embed(text)}


def store(index: str = "example") -> OliviaDBDocumentStore:
    return OliviaDBDocumentStore(
        url=os.environ["OLIVIADB_SERVER_URL"], api_key=Secret.from_env_var("OLIVIADB_API_KEY"), index=index
    )


def indexing(s: OliviaDBDocumentStore) -> Pipeline:
    p = Pipeline()
    p.add_component("embedder", TopicDocumentEmbedder())
    p.add_component("writer", DocumentWriter(document_store=s, policy=DuplicatePolicy.OVERWRITE))
    p.connect("embedder.documents", "writer.documents")
    return p


def querying(s: OliviaDBDocumentStore) -> Pipeline:
    p = Pipeline()
    p.add_component("embedder", TopicTextEmbedder())
    p.add_component("retriever", OliviaDBEmbeddingRetriever(document_store=s, top_k=2))
    p.connect("embedder.embedding", "retriever.query_embedding")
    return p


if __name__ == "__main__":
    s = store()
    indexing(s).run(
        {
            "embedder": {
                "documents": [
                    Document(id="a", content="Hiking in the Alps", meta={"kind": "hobby"}),
                    Document(id="b", content="A peanut allergy", meta={"kind": "health"}),
                    Document(id="c", content="My cat in the Alps", meta={"kind": "pet"}),
                ]
            }
        }
    )
    # A new store object (a new process would do) finds the same documents.
    for d in querying(store()).run({"embedder": {"text": "alps"}})["retriever"]["documents"]:
        print(d.id, d.content, round(d.score or 0, 3))
