#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""A local stand-in for the model APIs the adapter README examples call: every question gets the
same short answer and every text a fixed embedding, so the examples run without a key.

It answers the request shapes of OpenAI (chat completions, responses, embeddings), Anthropic
(messages) and Gemini (generateContent), streamed or not. ``--port 0`` picks a free port; the
first line on standard output is the server's URL.
"""

import argparse
import base64
import json
import struct
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

ANSWER = "Your order is on its way."
VECTOR = [1.0] + [0.0] * 1535


def chat(model: str) -> dict[str, Any]:
    return {
        "id": "chatcmpl-1",
        "object": "chat.completion",
        "created": int(time.time()),
        "model": model,
        "choices": [
            {
                "index": 0,
                "finish_reason": "stop",
                "logprobs": None,
                "message": {"role": "assistant", "content": ANSWER, "refusal": None},
            }
        ],
        "usage": {"prompt_tokens": 1, "completion_tokens": 1, "total_tokens": 2},
    }


def chat_chunks(model: str) -> list[dict[str, Any]]:
    base = {"id": "chatcmpl-1", "object": "chat.completion.chunk", "created": int(time.time()), "model": model}
    deltas: list[tuple[dict[str, Any], str | None]] = [
        ({"role": "assistant", "content": ANSWER}, None),
        ({}, "stop"),
    ]
    return [{**base, "choices": [{"index": 0, "delta": d, "finish_reason": f}]} for d, f in deltas]


def response(model: str) -> dict[str, Any]:
    text = {"type": "output_text", "text": ANSWER, "annotations": [], "logprobs": []}
    return {
        "id": "resp_1",
        "object": "response",
        "created_at": int(time.time()),
        "status": "completed",
        "model": model,
        "output": [{"type": "message", "id": "msg_1", "status": "completed", "role": "assistant", "content": [text]}],
        "parallel_tool_calls": True,
        "tool_choice": "auto",
        "tools": [],
        "usage": {
            "input_tokens": 1,
            "output_tokens": 1,
            "total_tokens": 2,
            "input_tokens_details": {"cached_tokens": 0},
            "output_tokens_details": {"reasoning_tokens": 0},
        },
    }


def response_events(model: str) -> list[dict[str, Any]]:
    done = response(model)
    item = done["output"][0]
    at = {"output_index": 0}
    part = {**at, "content_index": 0, "item_id": "msg_1"}
    events: list[dict[str, Any]] = [
        {"type": "response.created", "response": {**done, "status": "in_progress", "output": []}},
        {"type": "response.output_item.added", **at, "item": {**item, "status": "in_progress", "content": []}},
        {"type": "response.content_part.added", **part, "part": {**item["content"][0], "text": ""}},
        {"type": "response.output_text.delta", **part, "delta": ANSWER, "logprobs": []},
        {"type": "response.output_text.done", **part, "text": ANSWER, "logprobs": []},
        {"type": "response.content_part.done", **part, "part": item["content"][0]},
        {"type": "response.output_item.done", **at, "item": item},
        {"type": "response.completed", "response": done},
    ]
    return [{**e, "sequence_number": i} for i, e in enumerate(events)]


def message(model: str) -> dict[str, Any]:
    return {
        "id": "msg_1",
        "type": "message",
        "role": "assistant",
        "model": model,
        "content": [{"type": "text", "text": ANSWER}],
        "stop_reason": "end_turn",
        "stop_sequence": None,
        "usage": {"input_tokens": 1, "output_tokens": 1},
    }


def message_events(model: str) -> list[dict[str, Any]]:
    start = {**message(model), "content": [], "stop_reason": None}
    return [
        {"type": "message_start", "message": start},
        {"type": "content_block_start", "index": 0, "content_block": {"type": "text", "text": ""}},
        {"type": "content_block_delta", "index": 0, "delta": {"type": "text_delta", "text": ANSWER}},
        {"type": "content_block_stop", "index": 0},
        {
            "type": "message_delta",
            "delta": {"stop_reason": "end_turn", "stop_sequence": None},
            "usage": {"output_tokens": 1},
        },
        {"type": "message_stop"},
    ]


def embeddings(body: dict[str, Any]) -> dict[str, Any]:
    given = body.get("input", "")
    # One text, one list of tokens, or a list of either.
    many = given if isinstance(given, list) and not all(isinstance(x, int) for x in given) else [given]
    size = int(body.get("dimensions") or len(VECTOR))
    vector = (VECTOR + [0.0] * size)[:size]
    value: Any = vector
    if body.get("encoding_format") == "base64":
        value = base64.b64encode(struct.pack(f"<{size}f", *vector)).decode()
    return {
        "object": "list",
        "model": body.get("model", "embedding"),
        "data": [{"object": "embedding", "index": i, "embedding": value} for i in range(len(many))],
        "usage": {"prompt_tokens": 1, "total_tokens": 1},
    }


def gemini() -> dict[str, Any]:
    return {
        "candidates": [{"index": 0, "finishReason": "STOP", "content": {"role": "model", "parts": [{"text": ANSWER}]}}],
        "usageMetadata": {"promptTokenCount": 1, "candidatesTokenCount": 1, "totalTokenCount": 2},
    }


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, format: str, *args: Any) -> None:
        pass

    def _json(self, value: dict[str, Any], status: int = 200) -> None:
        data = json.dumps(value).encode()
        self.send_response(status)
        self.send_header("content-type", "application/json")
        self.send_header("content-length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def _events(self, events: list[dict[str, Any]], named: bool, done: bool) -> None:
        text = "".join((f"event: {e['type']}\n" if named else "") + f"data: {json.dumps(e)}\n\n" for e in events)
        data = (text + ("data: [DONE]\n\n" if done else "")).encode()
        self.send_response(200)
        self.send_header("content-type", "text/event-stream")
        self.send_header("content-length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self) -> None:
        self._json({"object": "list", "data": []})

    def do_HEAD(self) -> None:
        self.send_response(200)
        self.send_header("content-length", "0")
        self.end_headers()

    def do_POST(self) -> None:
        raw = self.rfile.read(int(self.headers.get("content-length") or 0))
        body = json.loads(raw or b"{}")
        path = self.path.split("?")[0]
        model = str(body.get("model", "stand-in"))
        stream = bool(body.get("stream"))
        if path.endswith("/chat/completions"):
            self._events(chat_chunks(model), named=False, done=True) if stream else self._json(chat(model))
        elif path.endswith("/responses"):
            self._events(response_events(model), named=True, done=False) if stream else self._json(response(model))
        elif path.endswith("/embeddings"):
            self._json(embeddings(body))
        elif path.endswith("/messages/count_tokens"):
            self._json({"input_tokens": 1})
        elif path.endswith("/messages"):
            self._events(message_events(model), named=True, done=False) if stream else self._json(message(model))
        elif path.endswith(":generateContent"):
            self._json(gemini())
        elif path.endswith(":streamGenerateContent"):
            self._events([gemini()], named=False, done=False)
        else:
            self._json({"error": {"message": f"the stand-in has no {path}"}}, 404)


def main() -> None:
    args = argparse.ArgumentParser(description=__doc__)
    args.add_argument("--port", type=int, default=0)
    server = ThreadingHTTPServer(("127.0.0.1", args.parse_args().port), Handler)
    print(f"http://127.0.0.1:{server.server_address[1]}", flush=True)
    server.serve_forever()


if __name__ == "__main__":
    main()
