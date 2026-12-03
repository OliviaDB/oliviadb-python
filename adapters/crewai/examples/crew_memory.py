# SPDX-License-Identifier: Apache-2.0
"""CrewAI's unified Memory with OliviaDB as its storage. A small local embedder (hashed bag of
words) stands in for a model so the example runs offline; with a real embedder only
`embedder=` changes.

    OLIVIADB_SERVER_URL=... OLIVIADB_API_KEY=... python examples/crew_memory.py
"""

from __future__ import annotations

import hashlib
import math
import os
import re

from crewai.memory.unified_memory import Memory
from oliviadb import OliviaDbClient
from oliviadb_crewai import OliviaDBStorage


def embed(texts: list[str]) -> list[list[float]]:
    """Hashed bag of lower-cased words (and their first five letters), 256 dimensions, unit length."""
    out = []
    for t in texts:
        v = [0.0] * 256
        for w in re.findall(r"\w+", t.lower()):
            for f in {w, w[:5]}:
                v[int(hashlib.sha1(f.encode()).hexdigest(), 16) % 256] += 1.0
        n = math.sqrt(sum(x * x for x in v)) or 1.0
        out.append([x / n for x in v])
    return out


def memory(client: OliviaDbClient, root=("crewai", "example")) -> Memory:
    return Memory(storage=OliviaDBStorage(client, root=root), embedder=embed, llm="none")


if __name__ == "__main__":
    m = memory(OliviaDbClient(os.environ["OLIVIADB_SERVER_URL"], api_key=os.environ["OLIVIADB_API_KEY"]))
    m.remember(
        "The customer Acme prefers invoices in EUR.", scope="/customers/acme", categories=["billing"], importance=0.8
    )
    for match in m.recall("which currency for Acme invoices", depth="shallow"):
        print(round(match.score, 3), match.record.content)
