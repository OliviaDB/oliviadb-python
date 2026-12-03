#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""The same retrieval benchmark through OliviaDB's direct network API and through the
framework paths, to show that an adapter changes nothing: LoCoMo (snap-research/locomo
`locomo10.json`) and LongMemEval-S (xiaowu0162/longmemeval-cleaned `longmemeval_s.json`),
datasets in ~/.cache/oliviadb-eval.

Every LoCoMo turn ("speaker: text", with the shared image's caption) or LongMemEval round
("user: ... / assistant: ...") is ingested once per path, then every question is asked once
per path (top 20). Metric: evidence recall at 5, 10 and 20 results (LoCoMo: share of the
evidence turns among the results, and questions with all evidence; LongMemEval: recall_any
and recall_all of the answer sessions), LoCoMo category 5 and LongMemEval abstention
questions left out as the benchmarks define.

Paths, compared in pairs (same OliviaDB operation underneath, so the numbers must be equal):
  direct-fused   oliviadb.state_put / state_search (BM25 and embedder fused)
  langgraph      oliviadb_langgraph.OliviaDBStore put / search
  direct-cosine  oliviadb.state_search(semantic=True)
  mem0           mem0.MemoryClient(host=OliviaDB).add(infer=False) / search(threshold=0)

Needs oliviadb (the client), oliviadb-langgraph, mem0ai in the interpreter; OLIVIADB_SERVER_URL, OLIVIADB_API_KEY.
Groups are ingested by several workers at once (OLIVIADB_BENCH_WORKERS, default 8), each
group's items in order by one worker, as concurrent applications write.
Usage: paths.py locomo|lme [max_questions]
"""

import json
import os
import pathlib
import sys
import time
import uuid
from concurrent.futures import ThreadPoolExecutor

os.environ.setdefault("MEM0_TELEMETRY", "False")
from mem0 import MemoryClient
from oliviadb import OliviaDbClient
from oliviadb_langgraph import OliviaDBStore

DATA = pathlib.Path.home() / ".cache" / "oliviadb-eval"
KS = (5, 10, 20)


def locomo():
    """[(group id, [(item id, text)], [(question, set(evidence item ids))])]"""
    out = []
    for conv in json.loads((DATA / "locomo10.json").read_text()):
        c = conv["conversation"]
        items = []
        n = 1
        while f"session_{n}" in c:
            for t in c[f"session_{n}"]:
                text = f"{t['speaker']}: {t['text']}"
                if t.get("blip_caption"):
                    text += f" [shares a photo: {t['blip_caption']}]"
                items.append((t["dia_id"], text))
            n += 1
        qs = [(q["question"], set(q["evidence"])) for q in conv["qa"] if q.get("category") != 5 and q.get("evidence")]
        out.append((conv["sample_id"], items, qs))
    return out


def lme():
    """One group per question: its haystack rounds (item id = session id and round), the
    answer sessions as evidence (a round counts for its session)."""
    out = []
    for q in json.loads((DATA / "longmemeval_s.json").read_text()):
        if q["question_id"].endswith("_abs") or not q.get("answer_session_ids"):
            continue
        items = []
        for sid, sess in zip(q["haystack_session_ids"], q["haystack_sessions"], strict=False):
            for i in range(0, len(sess), 2):
                pair = sess[i : i + 2]
                items.append((f"{sid}#{i // 2}", "\n".join(f"{m['role']}: {m['content']}" for m in pair)))
        out.append((q["question_id"], items, [(q["question"], set(q["answer_session_ids"]))]))
    return out


def main():
    kind = sys.argv[1]
    limit = int(sys.argv[2]) if len(sys.argv) > 2 else None
    groups = locomo() if kind == "locomo" else lme()
    if limit:
        groups, n = [], 0
        for g in locomo() if kind == "locomo" else lme():
            if n >= limit:
                break
            groups.append(g)
            n += len(g[2])
    run = uuid.uuid4().hex[:12]
    oliviadb = OliviaDbClient(os.environ["OLIVIADB_SERVER_URL"], api_key=os.environ["OLIVIADB_API_KEY"])
    lg = OliviaDBStore(oliviadb, root=["bench-lg", run])
    m0 = MemoryClient(api_key=os.environ["OLIVIADB_API_KEY"], host=os.environ["OLIVIADB_SERVER_URL"])
    paths = ["direct-fused", "langgraph", "direct-cosine", "mem0"]
    # Ingest everything first, so every query sees the same corpus statistics.
    t0 = time.time()

    def ingest_group(g):
        gid, items, _ = g
        for n, (iid, text) in enumerate(items):
            key = f"{n:06d}"  # insertion order, as Mem0's time-ordered ids
            doc = {"text": text, "item": iid}
            oliviadb.state_put(["bench-df", run, gid], key, doc, index=["text"])
            lg.put((gid,), key, doc, index=["text"])
            oliviadb.state_put(["bench-dc", run, gid], key, doc, index=["text"])
            m0.add([{"role": "user", "content": text}], user_id=f"{run}-{gid}", metadata={"item": iid}, infer=False)

    with ThreadPoolExecutor(int(os.environ.get("OLIVIADB_BENCH_WORKERS", "8"))) as ex:
        list(ex.map(ingest_group, groups))
    ingest = time.time() - t0
    hits = {p: [] for p in paths}

    def score(p, ranked, evidence, by_session):
        got = [r.split("#")[0] if by_session else r for r in ranked]
        hits[p].append(
            tuple(
                (len(evidence & set(got[:k])) / len(evidence), evidence <= set(got[:k]), bool(evidence & set(got[:k])))
                for k in KS
            )
        )

    t0 = time.time()
    by_session = kind == "lme"
    for gid, _, qs in groups:
        for q, ev in qs:
            r = oliviadb.state_search(["bench-df", run, gid], query=q, limit=20)
            score("direct-fused", [x["value"]["item"] for x in r], ev, by_session)
            r = lg.search((gid,), query=q, limit=20)
            score("langgraph", [x.value["item"] for x in r], ev, by_session)
            r = oliviadb.state_search(["bench-dc", run, gid], query=q, limit=20, semantic=True)
            score("direct-cosine", [x["value"]["item"] for x in r], ev, by_session)
            r = m0.search(q, filters={"user_id": f"{run}-{gid}"}, top_k=20, threshold=0.0)
            score("mem0", [x["metadata"]["item"] for x in r["results"]], ev, by_session)
    query = time.time() - t0
    nq = len(hits[paths[0]])
    print(
        f"{kind}: {len(groups)} groups, {sum(len(g[1]) for g in groups)} items, {nq} questions; "
        f"ingest {ingest:.0f} s, queries {query:.0f} s (all paths)"
    )
    head = "evidence recall / all present" if kind == "locomo" else "recall_any / recall_all"
    print(f"| path | {' | '.join(f'top {k}' for k in KS)} |  ({head})")
    for p in paths:
        cells = []
        for i in range(len(KS)):
            a = sum(h[i][0] for h in hits[p]) / nq if kind == "locomo" else sum(h[i][2] for h in hits[p]) / nq
            b = sum(h[i][1] for h in hits[p]) / nq
            cells.append(f"{a:.3f} / {b:.3f}")
        print(f"| {p} | {' | '.join(cells)} |")
    same = hits["direct-fused"] == hits["langgraph"] and hits["direct-cosine"] == hits["mem0"]
    print("per-question results identical in each pair:", same)
    sys.exit(0 if same else 1)


if __name__ == "__main__":
    main()
