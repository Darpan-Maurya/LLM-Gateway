"""Ollama chat API adapter."""

from __future__ import annotations

import json
from collections.abc import AsyncIterator
from typing import Any

import httpx

from app.config import RouteCandidate
from app.providers.base import ProviderAdapter
from app.providers.http import HTTPProviderMixin
from app.schemas import ChatCompletionRequest, NormalizedCompletion, Usage


class OllamaAdapter(HTTPProviderMixin, ProviderAdapter):
    name = "ollama"

    def __init__(
        self,
        base_url: str,
        timeout_seconds: float,
        max_connections: int = 256,
        max_keepalive_connections: int = 128,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.timeout_seconds = timeout_seconds
        self.max_connections = max_connections
        self.max_keepalive_connections = max_keepalive_connections

    @staticmethod
    def _payload(
        request: ChatCompletionRequest, candidate: RouteCandidate, stream: bool
    ) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "model": candidate.model,
            "messages": [message.model_dump(exclude_none=True) for message in request.messages],
            "stream": stream,
        }
        options = {
            key: value
            for key, value in {"temperature": request.temperature, "top_p": request.top_p}.items()
            if value is not None
        }
        if options:
            payload["options"] = options
        return payload

    async def complete(
        self, request: ChatCompletionRequest, candidate: RouteCandidate
    ) -> NormalizedCompletion:
        try:
            response = await self._client().post(
                "/api/chat", json=self._payload(request, candidate, False)
            )
            if response.is_error:
                raise self._error_from_response(response)
            data = response.json()
        except httpx.HTTPError as exc:
            raise self._transport_error(exc, self.name) from exc
        input_tokens = int(data.get("prompt_eval_count", 0))
        output_tokens = int(data.get("eval_count", 0))
        return NormalizedCompletion(
            model=data.get("model", candidate.model),
            provider=self.name,
            content=data.get("message", {}).get("content", ""),
            finish_reason="stop" if data.get("done", True) else "length",
            usage=Usage(
                prompt_tokens=input_tokens,
                completion_tokens=output_tokens,
                total_tokens=input_tokens + output_tokens,
            ),
        )

    async def stream(
        self, request: ChatCompletionRequest, candidate: RouteCandidate
    ) -> AsyncIterator[str]:
        try:
            async with self._client().stream(
                "POST", "/api/chat", json=self._payload(request, candidate, True)
            ) as response:
                if response.is_error:
                    raise self._error_from_response(response)
                async for line in response.aiter_lines():
                    if not line:
                        continue
                    try:
                        event: dict[str, Any] = json.loads(line)
                    except json.JSONDecodeError:
                        continue
                    delta = event.get("message", {}).get("content")
                    if delta:
                        yield str(delta)
        except httpx.HTTPError as exc:
            raise self._transport_error(exc, self.name) from exc

    async def health(self, model: str) -> bool:
        try:
            response = await self._client().post(
                "/api/chat",
                json={
                    "model": model,
                    "messages": [{"role": "user", "content": "health probe"}],
                    "stream": False,
                },
            )
            return not response.is_error
        except httpx.HTTPError:
            return False
