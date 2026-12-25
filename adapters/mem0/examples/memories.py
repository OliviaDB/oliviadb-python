# SPDX-License-Identifier: Apache-2.0
"""Mem0 with its memories in OliviaDB. Run it twice: the second run finds what the first stored.

No model or API key of a model: the embedder here is a stand-in that counts words, and
``infer=False`` stores the text as given. A real application keeps Mem0's own embedder and LLM.

    OLIVIADB_SERVER_URL=https://localhost:8443 OLIVIADB_API_KEY=... OLIVIADB_CA_FILE=oliviadb-ca.pem \
        python examples/memories.py
"""

import math
import os

os.environ.setdefault("MEM0_TELEMETRY", "False")

from mem0 import Memory
from oliviadb_mem0 import register

DIMS = 64


class WordEmbedder:
    def embed(self, text: str, memory_action: str | None = None) -> list[float]:
        v = [0.001] * DIMS
        for w in text.lower().split():
            v[sum(map(ord, w)) % DIMS] += 1.0
        n = math.sqrt(sum(x * x for x in v))
        return [x / n for x in v]

    def embed_batch(self, texts: list[str], memory_action: str = "add") -> list[list[float]]:
        return [self.embed(t) for t in texts]


def main() -> None:
    register()  # "oliviadb" becomes a vector store provider
    memory = Memory.from_config(
        {
            "vector_store": {
                "provider": "oliviadb",
                "config": {
                    "url": os.environ["OLIVIADB_SERVER_URL"],
                    "api_key": os.environ["OLIVIADB_API_KEY"],  # not an admin key
                    "ca_file": os.environ.get("OLIVIADB_CA_FILE"),
                    "embedding_model_dims": DIMS,
                },
            },
            # Never called with infer=False; an application configures its own.
            "llm": {"provider": "openai", "config": {"api_key": os.environ.get("OPENAI_API_KEY", "unused")}},
            "embedder": {"provider": "openai", "config": {"api_key": os.environ.get("OPENAI_API_KEY", "unused")}},
        }
    )
    memory.embedding_model = WordEmbedder()  # the stand-in; remove with a real embedder
    known = memory.get_all(filters={"user_id": "example-ann"})["results"]
    if not known:
        memory.add("Ann is allergic to peanuts", user_id="example-ann", infer=False)
        print("stored a memory")
    for hit in memory.search("allergic to what", filters={"user_id": "example-ann"}, threshold=0.0)["results"]:
        print("recalled:", hit["memory"])


if __name__ == "__main__":
    main()
