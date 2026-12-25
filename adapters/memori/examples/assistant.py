# SPDX-License-Identifier: Apache-2.0
"""Memori keeping an assistant's memory in OliviaDB. Run it twice: the second run is a new process
that gets the first one's conversation from the database.

The model is any OpenAI-compatible one (``OPENAI_API_KEY``, ``OPENAI_BASE_URL``, ``MODEL``).
Memori's own "advanced augmentation", which extracts facts, is a service of Memori: it receives
the conversation. Read Memori's terms before using this with real data.

    OLIVIADB_SERVER_URL=https://localhost:8443 OLIVIADB_API_KEY=... OLIVIADB_CA_FILE=oliviadb-ca.pem \
        OPENAI_API_KEY=... python examples/assistant.py
"""

import os

from memori import Memori
from oliviadb import OliviaDbClient
from oliviadb_memori import OliviaDBConnection
from openai import OpenAI


def main() -> None:
    db = OliviaDbClient(
        os.environ["OLIVIADB_SERVER_URL"],
        api_key=os.environ["OLIVIADB_API_KEY"],  # not an admin key
        ca_file=os.environ.get("OLIVIADB_CA_FILE"),
    )
    llm = OpenAI()
    mem = Memori(conn=OliviaDBConnection(db)).llm.register(llm)
    mem.attribution(entity_id="example-ann", process_id="example-assistant")
    mem.set_session("example-visit")
    mem.config.storage.build()
    known = mem.config.storage.driver.session.read("example-visit")
    text = "What did I say I cannot eat?" if known else "I am allergic to peanuts."
    answer = llm.chat.completions.create(
        model=os.environ.get("MODEL", "gpt-4o-mini"), messages=[{"role": "user", "content": text}]
    )
    print("user:", text)
    print("assistant:", answer.choices[0].message.content)
    mem.augmentation.wait()


if __name__ == "__main__":
    main()
