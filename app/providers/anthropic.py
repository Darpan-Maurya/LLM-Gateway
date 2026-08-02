"""Anthropic Messages API adapter."""

from __future__ import annotations

from collections.abc import AsyncIterator
from typing import Any

import httpx

from app.config import RouteCandidate
from app.providers.base import ProviderAdapter
from app.providers.http import HTTPProviderMixin
from app.schemas import ChatCompletionRequest, NormalizedCompletion, Usage


class AnthropicAdapter(HTTPProviderMixin, ProviderAdapter):
    name = "anthropic"

    def __init__(
        self,
        base_url: str,
        api_key: str | None,
        timeout_seconds: float,
        max_connections: int = 256,
        max_keepalive_connections: int = 128,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.api_key = api_key
        self.timeout_seconds = timeout_seconds
        self.max_connections = max_connections
        self.max_keepalive_connections = max_keepalive_connections

    def _headers(self) -> dict[str, str]:
        headers = {"anthropic-version": "2023-06-01"}
        if self.api_key:
            headers["x-api-key"] = self.api_key
        return headers

    @staticmethod
    def _payload(
        request: ChatCompletionRequest, candidate: RouteCandidate, stream: bool
    ) -> dict[str, Any]:
        system_parts: list[str] = []
        messages: list[dict[str, Any]] = []
        for message in request.messages:
            content = message.content
            if message.role == "system":
                system_parts.append(content if isinstance(content, str) else str(content))
            elif message.role != "tool":
                messages.append({"role": message.role, "content": content})
        payload: dict[str, Any] = {
            "model": candidate.model,
            "messages": messages,
            "max_tokens": request.max_tokens or 1024,
            "stream": stream,
        }
        if system_parts:
            payload["system"] = "\n\n".join(system_parts)
        if request.temperature is not None:
            payload["temperature"] = request.temperature
        if request.top_p is not None:
            payload["top_p"] = request.top_p
        return payload

    async def complete(
        self, request: ChatCompletionRequest, candidate: RouteCandidate
    ) -> NormalizedCompletion:
        try:
            response = await self._client().post(
                "/v1/messages",
                json=self._payload(request, candidate, False),
                headers=self._headers(),
            )
            if response.is_error:
                raise self._error_from_response(response)
            data = response.json()
        except httpx.HTTPError as exc:
            raise self._transport_error(exc, self.name) from exc
        content = "".join(
            str(block.get("text", ""))
            for block in data.get("content", [])
            if block.get("type") == "text"
        )
        usage = data.get("usage", {})
        input_tokens = usage.get("input_tokens", 0)
        output_tokens = usage.get("output_tokens", 0)
        return NormalizedCompletion(
            id=data.get("id", ""),
            created=0,
            model=data.get("model", candidate.model),
            provider=self.name,
            content=content,
            finish_reason=data.get("stop_reason") or "stop",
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
                "POST",
                "/v1/messages",
                json=self._payload(request, candidate, True),
                headers=self._headers(),
            ) as response:
                if response.is_error:
                    raise self._error_from_response(response)
                async for event in self._sse_data(response):
                    delta = event.get("delta", {}).get("text")
                    if event.get("type") == "content_block_delta" and delta:
                        yield str(delta)
        except httpx.HTTPError as exc:
            raise self._transport_error(exc, self.name) from exc

    async def health(self, model: str) -> bool:
        try:
            response = await self._client().post(
                "/v1/messages",
                json={
                    "model": model,
                    "messages": [{"role": "user", "content": "health probe"}],
                    "max_tokens": 1,
                    "stream": False,
                },
                headers=self._headers(),
            )
            return not response.is_error
        except httpx.HTTPError:
            return False
