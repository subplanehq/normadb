"""Calls to the customer's own AI model.

The helpers take any function, so any model works. :class:`OpenAICompatible`
covers the servers that speak that API, among them vLLM, Ollama and llama.cpp.
Nothing here is ever called by the engine.
"""

from __future__ import annotations

import http.client
import json
import time
import urllib.error
import urllib.request
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from typing import Any

from .errors import ModelError

EmbedFunction = Callable[[list[str]], Sequence[Sequence[float]]]
"""Takes texts, and returns one vector for each."""


@dataclass(frozen=True)
class Prompt:
    """What an extraction model gets. ``schema`` is a JSON Schema for its answer."""

    system: str
    user: str
    schema: dict[str, Any]


CompleteFunction = Callable[[Prompt], str]
"""Takes a prompt, and returns the model's answer: JSON as text."""


class _NoRedirects(urllib.request.HTTPRedirectHandler):
    # A redirect would send the key to another address.
    def redirect_request(self, *_: Any, **__: Any) -> None:
        return None


class OpenAICompatible:
    """One model behind an OpenAI-compatible server.

    ``url`` ends before the endpoint, as in ``http://localhost:8000/v1``. If the
    server doesn't know ``response_format``, set ``json_schema=False``. The prompt
    describes the format too.
    """

    def __init__(
        self,
        url: str,
        *,
        model: str,
        key: str | None = None,
        timeout: float = 120.0,
        attempts: int = 4,
        json_schema: bool = True,
    ) -> None:
        if not url.startswith(("http://", "https://")):
            raise ValueError(f"not an http(s) address: {url!r}")
        self.url = url.rstrip("/")
        self.model = model
        self.json_schema = json_schema
        self._key = key
        self._timeout = timeout
        self._attempts = attempts
        self._opener = urllib.request.build_opener(_NoRedirects)

    def embed(self, texts: list[str]) -> list[list[float]]:
        answer = self._post("/embeddings", {"model": self.model, "input": texts})
        try:
            rows = sorted(answer["data"], key=lambda d: d["index"])
            if [r["index"] for r in rows] != list(range(len(texts))):
                raise ModelError(f"asked for {len(texts)} vectors, got {len(rows)}")
            return [r["embedding"] for r in rows]
        except (KeyError, TypeError) as e:
            raise ModelError("the embedding answer has an unknown shape") from e

    def complete(self, prompt: Prompt) -> str:
        body: dict[str, Any] = {
            "model": self.model,
            "temperature": 0,
            "messages": [
                {"role": "system", "content": prompt.system},
                {"role": "user", "content": prompt.user},
            ],
        }
        if self.json_schema:
            body["response_format"] = {
                "type": "json_schema",
                "json_schema": {"name": "facts", "schema": prompt.schema},
            }
        answer = self._post("/chat/completions", body)
        try:
            choice = answer["choices"][0]
            if choice.get("finish_reason") == "length":
                raise ModelError("the model's answer was cut off. Use shorter passages")
            content = choice["message"]["content"]
        except (KeyError, IndexError, TypeError, AttributeError) as e:
            raise ModelError("the model's answer has an unknown shape") from e
        if not isinstance(content, str):
            raise ModelError("the model gave no text")
        return content

    def _post(self, path: str, body: Any) -> Any:
        headers = {"Content-Type": "application/json"}
        if self._key:
            headers["Authorization"] = f"Bearer {self._key}"
        data = json.dumps(body).encode()
        for attempt in range(1, self._attempts + 1):
            request = urllib.request.Request(self.url + path, data, headers)
            wait = 0.5 * 2 ** (attempt - 1)
            try:
                with self._opener.open(request, timeout=self._timeout) as r:
                    return json.load(r)
            except urllib.error.HTTPError as e:
                text = e.read(500).decode("utf-8", "replace")
                error = ModelError(f"the model server answered {e.code}: {text}")
                if e.code not in (408, 429, 500, 502, 503, 504):
                    raise error from e
                after = e.headers.get("Retry-After", "")
                if after.isdigit():
                    wait = min(float(after), 60.0)
            except (OSError, http.client.HTTPException) as e:
                error = ModelError(f"no answer from the model server: {e}")
                error.__cause__ = e
            except ValueError as e:
                raise ModelError("the model server's answer is not JSON") from e
            if attempt == self._attempts:
                raise error
            time.sleep(wait)
        raise AssertionError("unreachable")
