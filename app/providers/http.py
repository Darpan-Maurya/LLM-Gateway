"""Shared HTTP adapter mechanics."""

from __future__ import annotations

import json
from collections.abc import AsyncIterator
from typing import Any

import httpx

from app.providers.base import ProviderError


class HTTPProviderMixin:
    name: str
    base_url: str
    timeout_seconds: float

    def _client(self) -> httpx.AsyncClient:
        return httpx.AsyncClient(base_url=self.base_url, timeout=self.timeout_seconds)

    def _error_from_response(self, response: httpx.Response) -> ProviderError:
        try:
            payload: Any = response.json()
            message = payload.get("error", {}).get("message") or payload.get("message") or response.text
        except (ValueError, AttributeError):
            message = response.text
        retryable = response.status_code == 429 or response.status_code >= 500
        return ProviderError(
            message=f"Upstream returned {response.status_code}: {message[:300]}",
            provider=self.name,
            status_code=response.status_code,
            retryable=retryable,
            error_type="upstream_http_error",
        )

    async def _sse_data(self, response: httpx.Response) -> AsyncIterator[dict[str, Any]]:
        async for line in response.aiter_lines():
            if not line.startswith("data:"):
                continue
            data = line[5:].strip()
            if data == "[DONE]":
                return
            try:
                yield json.loads(data)
            except json.JSONDecodeError:
                continue

    @staticmethod
    def _transport_error(exc: httpx.HTTPError, provider: str) -> ProviderError:
        return ProviderError(
            message=f"Upstream network failure: {type(exc).__name__}",
            provider=provider,
            status_code=503,
            retryable=True,
            error_type="upstream_network_error",
        )
