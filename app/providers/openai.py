"""OpenAI-compatible provider adapter."""

from __future__ import annotations

from collections.abc import AsyncIterator
from typing import Any

import httpx

from app.config import RouteCandidate
from app.providers.base import ProviderAdapter
from app.providers.http import HTTPProviderMixin
from app.schemas import ChatCompletionRequest, NormalizedCompletion, Usage


class OpenAIAdapter(HTTPProviderMixin, ProviderAdapter):
    name = "openai"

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
        return {"Authorization": f"Bearer {self.api_key}"} if self.api_key else {}

    @staticmethod
    def _payload(
        request: ChatCompletionRequest, candidate: RouteCandidate, stream: bool
    ) -> dict[str, Any]:
        payload = request.model_dump(exclude={"model", "priority"}, exclude_none=True)
        payload.update({"model": candidate.model, "stream": stream})
        return payload

    async def complete(
        self, request: ChatCompletionRequest, candidate: RouteCandidate
    ) -> NormalizedCompletion:
        try:
            response = await self._client().post(
                "/v1/chat/completions",
                json=self._payload(request, candidate, False),
                headers=self._headers(),
            )
            if response.is_error:
                raise self._error_from_response(response)
            data = response.json()
        except httpx.HTTPError as exc:
            raise self._transport_error(exc, self.name) from exc
        choice = data["choices"][0]
        usage = data.get("usage", {})
        return NormalizedCompletion(
            id=data.get("id", ""),
            created=data.get("created") or 0,
            model=data.get("model", candidate.model),
            provider=self.name,
            content=choice.get("message", {}).get("content") or "",
            finish_reason=choice.get("finish_reason") or "stop",
            usage=Usage(
                prompt_tokens=usage.get("prompt_tokens", 0),
                completion_tokens=usage.get("completion_tokens", 0),
                total_tokens=usage.get("total_tokens", 0),
            ),
        )

    async def stream(
        self, request: ChatCompletionRequest, candidate: RouteCandidate
    ) -> AsyncIterator[str]:
        try:
            async with self._client().stream(
                "POST",
                "/v1/chat/completions",
                json=self._payload(request, candidate, True),
                headers=self._headers(),
            ) as response:
                if response.is_error:
                    raise self._error_from_response(response)
                async for event in self._sse_data(response):
                    choices = event.get("choices", [])
                    if choices:
                        delta = choices[0].get("delta", {}).get("content")
                        if delta:
                            yield str(delta)
        except httpx.HTTPError as exc:
            raise self._transport_error(exc, self.name) from exc

    async def health(self, model: str) -> bool:
        try:
            response = await self._client().post(
                "/v1/chat/completions",
                json={
                    "model": model,
                    "messages": [{"role": "user", "content": "health probe"}],
                    "max_tokens": 1,
                    "temperature": 0,
                    "stream": False,
                },
                headers=self._headers(),
            )
            return not response.is_error
        except httpx.HTTPError:
            return False
